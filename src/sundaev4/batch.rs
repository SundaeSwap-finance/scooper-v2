//! Batch assembly for V4 scooping: groups orders by pool and applies greedy
//! selection to produce batches ready for the tx builder.
//!
//! This module is pure (no IO) — all functions work on immutable snapshots.

use std::collections::BTreeMap;
use std::sync::Arc;

use num_traits::Signed;

use crate::bigint::BigInt;
use crate::cardano_types::AssetClass;
use crate::sundaev3::Ident;
use crate::sundaev4::swap_math;
use crate::sundaev4::types::ScooperExecution;
use crate::sundaev4::types::*;

/// A resolved swap with precomputed math.
///
/// For routed orders, the *primary* entry hop split is stored as a
/// `ResolvedSwap` (because it owns the order input); other entry-hop splits
/// and all subsequent-hop splits are stored as `ContinuationSwap`. The
/// `route` field links a primary swap back to its route metadata — `None`
/// means a direct (non-routed) swap.
#[derive(Clone)]
pub struct ResolvedSwap {
    pub order: Arc<SundaeV4Order>,
    pub input_idx: usize,
    pub output_idx: usize,
    /// Router-recommended input amount; tx_builder uses this directly for
    /// entry-hop primary swaps (single-pool routes are entry-hop primaries
    /// with split_count=1).
    pub dx: BigInt,
    /// Router-recommended output amount. Kept as a fallback / sanity reference;
    /// tx_builder recomputes dy at tx-time against the actual running pool state.
    pub dy: BigInt,
    /// `Some(route_idx)` if this is the entry-hop primary split of a routed
    /// order — its fulfillment output comes from the route's accumulated
    /// final-hop dy (see `RouteInfo`). `None` for direct single-hop swaps.
    pub route: Option<RouteRef>,
}

/// Pointer into `ScoopPlan.routes` describing where in a route this op lives.
#[derive(Clone, Debug)]
pub struct RouteRef {
    pub route_idx: usize,
    pub hop_idx: usize,
    pub split_idx: usize,
}

/// Continuation swap from a routed order passing through this pool.
/// Generates a transcript entry but doesn't consume an order input.
#[derive(Clone)]
pub struct ContinuationSwap {
    pub input_idx: usize,
    pub output_idx: usize,
    /// Router-recommended dx. For *entry-hop* continuations this is taken
    /// verbatim at tx-time (the router's allocation across split pools is the
    /// authoritative split of the user's offer). For *later-hop* continuations
    /// this acts as the numerator of a proportional split — tx_builder rescales
    /// against the actual previous-hop output to handle dy drift from curved pools
    /// recompute and similar.
    pub dx: BigInt,
    pub route: RouteRef,
}

/// Per-route metadata, indexed by `RouteRef.route_idx`. Carries the
/// information the tx-time streaming walk needs to thread dy through hops
/// and produce a final fulfillment amount for the order.
#[derive(Clone, Debug)]
pub struct RouteInfo {
    /// The order that owns this route — its destination receives the
    /// `final_output_asset` totaling `final_output` (sum of last-hop dys).
    pub order: Arc<SundaeV4Order>,
    /// Per-hop structural info (split count, router's split proportions, etc).
    pub hops: Vec<RouteHopInfo>,
    pub final_output_asset: AssetClass,
}

#[derive(Clone, Debug)]
pub struct RouteHopInfo {
    /// Router-recommended input allocation per split. At route time this sums
    /// to either the user's offered amount (hop 0) or the previous hop's
    /// router-projected dy (later hops). At tx time, *later* hops rescale the
    /// actual incoming flow proportionally to these values; entry hop uses
    /// them verbatim.
    pub split_input_props: Vec<BigInt>,
    /// Sum of `split_input_props` (= router-time hop input). Used as the
    /// denominator for the proportional rescale on later hops.
    pub hop_total_at_route_time: BigInt,
}

/// A resolved proportional Deposit, precomputed against a snapshot of pool
/// reserves at the moment the order joined the batch. `dx[i]` is the amount
/// of pool asset `i` the user actually contributes; `surplus` is whatever
/// they offered above and beyond that, returned to them with their LP.
#[derive(Clone)]
pub struct ResolvedDeposit {
    pub order: Arc<SundaeV4Order>,
    /// Per pool asset, in pool-asset-order. Zero where the user offered
    /// nothing of that asset or where their offer fell below the minimum
    /// proportional unit (in which case the deposit can't be resolved at all).
    pub dx: Vec<BigInt>,
    /// LP tokens minted to the user.
    pub lp_minted: BigInt,
    /// Excess offered by the user that didn't fit the proportional unit and
    /// is returned alongside their LP tokens. Empty if exact-fit. Not read:
    /// the tx builder rebuilds it as `order.value - dx`.
    #[expect(dead_code)]
    pub surplus: Vec<(AssetClass, BigInt)>,
    /// CS pools: the declared value delta `t` for the target-pinned deposit
    /// (cs_check tag 6 reads it from the entry's operation_data). None for
    /// other curves, whose entries keep the void placeholder.
    pub target_delta_v: Option<BigInt>,
}

/// A resolved proportional Withdraw. The user offers an exact amount of LP
/// (`lp_burned`); the scooper returns it all to the pool's preminted reserve
/// — nothing is burned on chain — and the pool pays out per-asset
/// `dy[i] = floor(reserves[i] * lp_burned / total_lp)`. The pool keeps the
/// floor remainder, so there's no withdraw surplus (in contrast to deposit).
#[derive(Clone)]
pub struct ResolvedWithdraw {
    pub order: Arc<SundaeV4Order>,
    /// Amount of LP burned. At most what the user offered — for CS pools the
    /// target-pin can leave an un-burnable remainder, which stays in the
    /// fulfillment (returned to the user).
    pub lp_burned: BigInt,
    /// Per pool asset, in pool-asset-order. Amount paid out to the user.
    pub dy: Vec<BigInt>,
    /// CS pools: the declared (negative) value delta `t` for the
    /// target-pinned withdraw (cs_check tag 4 reads it from the entry's
    /// operation_data). None for other curves.
    pub target_delta_v: Option<BigInt>,
}

/// A resolved zap: one order that rebalances its offered basket through a
/// swap step and then deposits the result. It emits two transcript entries on
/// the same pool and settles into a single fulfillment.
///
/// Both vectors are per pool asset, in pool-asset order, and are applied to
/// the POOL's reserves. A negative `swap_deltas[i]` is an asset the pool pays
/// out to the order, which `deposit_dx` then puts back.
#[derive(Clone)]
pub struct ResolvedZap {
    pub order: Arc<SundaeV4Order>,
    pub swap_deltas: Vec<BigInt>,
    pub deposit_dx: Vec<BigInt>,
    /// LP tokens minted to the user by the deposit step.
    pub lp_minted: BigInt,
    /// CS pools: the deposit step's declared value delta `t` (cs_check tag 6
    /// reads it from the entry's operation_data). None for other curves.
    pub target_delta_v: Option<BigInt>,
}

/// Identifies an operation in the batch's interleaved order.
#[derive(Clone, Debug)]
pub enum BatchOp {
    Swap(usize),
    Continuation(usize),
    Deposit(usize),
    Withdraw(usize),
    /// The two entries a zap emits, both indexing `batch.zaps`. A zap's swap
    /// entry always precedes its deposit entry.
    ZapSwap(usize),
    ZapDeposit(usize),
    /// Index into `batch.claims`. Phase 1: a claim is always the only op in
    /// its batch (dedicated single-order batches, no transcript mixing).
    Claim(usize),
    /// Index into `batch.foreign`: a pool swap that serves an order held at
    /// a foreign order contract (a Cardano-Swaps limit order), not a Sundae
    /// order. The pool step is an ordinary swap; what differs is that its
    /// emission goes into the foreign order's continuing output and the
    /// lovelace the foreign order releases beyond the pool's price lands on
    /// the pool as protocol surplus.
    Foreign(usize),
}

/// Cross-batch pointer to an op for the global topological walk. `op_idx`
/// indexes into `batches[batch_idx].ops_order`.
#[derive(Clone, Copy, Debug)]
pub struct GlobalOp {
    pub batch_idx: usize,
    pub op_idx: usize,
}

/// Output of the accumulator: per-pool batches plus the cross-pool info
/// (routes + global op order) the tx builder needs to thread dy through
/// multi-hop routes at tx-build time. Walking `global_seq` in order respects
/// both intra-pool ordering (each pool's `ops_order` is a subsequence) and
/// inter-pool route ordering (a route's hop k always appears before hop k+1).
#[derive(Clone)]
pub struct ScoopPlan {
    pub batches: Vec<Batch>,
    pub routes: Vec<RouteInfo>,
    pub global_seq: Vec<GlobalOp>,
    /// Off-protocol conversion legs (Butane mints, …) the tx must compose
    /// alongside the pool ops. Empty for pool-only plans.
    pub conversions: Vec<PlannedConversion>,
    /// Liquidity movements: one order that burns pool X's LP and mints pool
    /// Y's. Each move also appears as a withdraw leg in X's batch and a
    /// deposit leg in Y's batch, so the pool walks need no new op kind; the
    /// order itself is fulfilled once, from this record.
    pub moves: Vec<ResolvedMove>,
}

/// One order that burns LP in any number of pools and mints LP in any
/// number of pools, in one transaction: a movement (one of each), a
/// multi-withdrawal (burns only, several pools), a multi-deposit (mints
/// only, several pools) or any mix. The order's plain offered assets join
/// the withdraw payouts as the deposit basket; whatever the ceil-pinned
/// deposits do not use returns to the user. Every leg is an ordinary
/// withdraw or deposit op in its pool's batch; the order is fulfilled once
/// from this record.
#[derive(Clone, Debug)]
pub struct ResolvedMove {
    pub order: Arc<SundaeV4Order>,
    pub burns: Vec<BurnLeg>,
    /// Swaps between the burns and the mints: basket assets no target
    /// needs, routed into assets the targets lack. Their pool ops are
    /// continuation swaps on routes owned by this order.
    pub swaps: Vec<SwapLeg>,
    pub mints: Vec<MintLeg>,
}

#[derive(Clone, Debug)]
pub struct SwapLeg {
    pub from: AssetClass,
    pub dx: BigInt,
    pub to: AssetClass,
    /// Output predicted at accumulate time; the walk's route state is the
    /// authority for the fulfillment, so nothing reads this (kept for
    /// `Debug`).
    #[allow(dead_code)]
    pub dy: BigInt,
    /// Indices into `ScoopPlan.routes` of the branches that carry it.
    pub route_idxs: Vec<usize>,
}

#[derive(Clone, Debug)]
pub struct BurnLeg {
    pub pool: Ident,
    /// Batch index, filled in by `into_plan`.
    pub batch: usize,
    pub lp_burned: BigInt,
    /// Withdraw payout, in the pool's asset order.
    pub withdrawn: Vec<(AssetClass, BigInt)>,
}

#[derive(Clone, Debug)]
pub struct MintLeg {
    pub pool: Ident,
    /// Batch index, filled in by `into_plan`.
    pub batch: usize,
    /// Deposit contribution, in the pool's asset order.
    pub deposited: Vec<(AssetClass, BigInt)>,
    pub lp_minted: BigInt,
}

impl ResolvedMove {
    /// Pool ops this order occupies across all batches.
    pub fn legs(&self) -> usize {
        self.burns.len() + self.mints.len()
    }
}

/// An order's LP-token legs: `(burns, mints)` as `(pool, amount)`.
pub type LpLegs = (Vec<(Ident, BigInt)>, Vec<(Ident, BigInt)>);

/// The LP legs an order asks for: `(burns, mints)` as `(pool, amount)`
/// pairs read from the LP tokens in its offered and min_received lists.
/// Plain assets are left to the caller. Works on any constraint tag: the
/// tag is a dispatch hint, the chain only checks consumption and floors.
pub fn lp_legs(order: &SundaeV4Order, pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>) -> LpLegs {
    type Amounts = [(AssetClass, BigInt)];
    let (offered, min_received): (Vec<(AssetClass, BigInt)>, &Amounts) = match &order.constraint {
        Constraint::Deposit {
            offered,
            min_received,
        }
        | Constraint::Withdraw {
            offered,
            min_received,
        }
        | Constraint::Claim {
            offered,
            min_received,
        } => (offered.clone(), min_received),
        Constraint::Swap {
            offered,
            remaining_offered,
            min_received,
            ..
        } => (
            vec![(offered.clone(), remaining_offered.clone())],
            min_received,
        ),
        _ => return (Vec::new(), Vec::new()),
    };
    let classify = |list: &[(AssetClass, BigInt)]| -> Vec<(Ident, BigInt)> {
        list.iter()
            .filter_map(|(a, q)| {
                let one = [(a.clone(), q.clone())];
                find_pool_by_lp_asset(&one, pools).map(|p| (p, q.clone()))
            })
            .collect()
    };
    (classify(&offered), classify(min_received))
}

/// Whether an order needs the multi-leg liquidity path: more than one LP
/// leg in total, or a burn and a mint together. A plain deposit (one mint),
/// a plain withdraw (one burn) and a plain swap (no LP legs) keep their
/// own paths.
pub fn is_liquidity_op(order: &SundaeV4Order, pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>) -> bool {
    let (burns, mints) = lp_legs(order, pools);
    burns.len() + mints.len() >= 2
}

/// The order's offered assets that are not LP tokens of indexed pools, in
/// the form the deposit basket uses.
pub fn plain_offered(
    order: &SundaeV4Order,
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
) -> Vec<(AssetClass, BigInt)> {
    let offered: Vec<(AssetClass, BigInt)> = match &order.constraint {
        Constraint::Deposit { offered, .. }
        | Constraint::Withdraw { offered, .. }
        | Constraint::Claim { offered, .. } => offered.clone(),
        Constraint::Swap {
            offered,
            remaining_offered,
            ..
        } => vec![(offered.clone(), remaining_offered.clone())],
        _ => Vec::new(),
    };
    offered
        .into_iter()
        .filter(|(a, q)| {
            let one = [(a.clone(), q.clone())];
            find_pool_by_lp_asset(&one, pools).is_none()
        })
        .collect()
}

/// The order's min_received floors on plain assets (not LP tokens of
/// indexed pools).
pub fn plain_floors(
    order: &SundaeV4Order,
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
) -> Vec<(AssetClass, BigInt)> {
    let mins: &[(AssetClass, BigInt)] = match &order.constraint {
        Constraint::Deposit { min_received, .. }
        | Constraint::Withdraw { min_received, .. }
        | Constraint::Claim { min_received, .. }
        | Constraint::Swap { min_received, .. } => min_received,
        _ => &[],
    };
    mins.iter()
        .filter(|(a, q)| {
            let one = [(a.clone(), q.clone())];
            find_pool_by_lp_asset(&one, pools).is_none()
        })
        .cloned()
        .collect()
}

/// One planned off-protocol conversion leg: `dx` of `from` becomes `out` of
/// `to` via the mechanism identified by `key` (e.g. "butane:ADAb:mint").
/// Which route/hop it belongs to is irrelevant to the tx builder — the leg
/// contributes tx-level pieces (outputs/mints/withdrawals/refs) and its
/// value flow is already threaded through the route's hop math.
#[derive(Clone, Debug)]
pub struct PlannedConversion {
    pub key: String,
    pub from: AssetClass,
    pub to: AssetClass,
    pub dx: BigInt,
    pub out: BigInt,
    /// The order this leg belongs to.
    pub order: Arc<SundaeV4Order>,
    /// Which order this leg belongs to (fee/attribution + tracing).
    pub order_input: crate::cardano_types::TransactionInput,
    /// True when this leg is the order's PRIMARY op — the order's spend,
    /// redeemers, fee share, and fulfillment hang off it. Set for routes
    /// with no pool split at all (pure-conversion orders); routes touching
    /// a pool put the primary on their first pool split instead.
    pub primary: bool,
    /// Route/hop attribution: the tx builder's streaming walk credits the
    /// leg's output to the NEXT hop's incoming flow (or the route's final
    /// output when the leg is last).
    pub route_idx: usize,
    pub hop_idx: usize,
}

/// A pool swap serving a foreign order: `dx` of the pool asset at
/// `input_idx` goes into the pool (it is what the foreign order offers and
/// we take), and the pool's emission of the asset at `output_idx` is what
/// the foreign order asks and we deposit. The tx builder recomputes the
/// emission against the live pool state, derives the foreign order's exact
/// amounts from it, and lands the lovelace left over as pool surplus.
#[derive(Clone, Debug)]
pub struct ResolvedForeign {
    /// Conversion-edge key naming the foreign order ("cswaps:<outref>").
    pub key: String,
    /// The foreign order's output reference — stamped into the transcript
    /// entry's operation_data so the indexer can attribute the step.
    pub attribution: crate::cardano_types::TransactionInput,
    pub input_idx: usize,
    pub output_idx: usize,
    pub dx: BigInt,
}

/// A complete batch for one pool, ready for the tx builder.
#[derive(Clone)]
pub struct Batch {
    pub pool: Arc<SundaeV4Pool>,
    pub pool_ident: Ident,
    pub swaps: Vec<ResolvedSwap>,
    pub continuations: Vec<ContinuationSwap>,
    pub deposits: Vec<ResolvedDeposit>,
    pub withdraws: Vec<ResolvedWithdraw>,
    pub zaps: Vec<ResolvedZap>,
    /// CS rebalance-bounty claims (tag 5, waived mode). Phase 1: at most one,
    /// and never mixed with other ops in the same batch.
    pub claims: Vec<ResolvedClaim>,
    /// Pool swaps serving foreign orders (see `ResolvedForeign`).
    pub foreign: Vec<ResolvedForeign>,
    /// The interleaved order of swaps, continuations, and deposits as they
    /// were accumulated. Used by the tx_builder to build transcript entries
    /// with correct intermediate reserve states.
    pub ops_order: Vec<BatchOp>,
    /// Reserves after the whole batch. Used in accumulator comparison tests.
    #[allow(dead_code)]
    pub final_assets: Vec<(AssetClass, BigInt)>,
    /// Total LP after applying protocol share. Used in accumulator comparison tests.
    #[allow(dead_code)]
    pub final_total_lp: BigInt,
}

/// A resolved CS rebalance-bounty claim (cs_check tag 5, waived-fee mode).
/// Covers both shapes: the pair-wise claim (dx of one asset in, dy + bounty
/// out) and the single-op multi-receive rebalance — both are just a vector
/// of reserve deltas plus a bounty on one asset, bounded by cap_b.
#[derive(Clone)]
pub struct ResolvedClaim {
    pub order: Arc<SundaeV4Order>,
    /// Per pool asset (pool asset order): delta applied to the POOL's
    /// reserve. Positive = the order pays in, negative = the pool pays out.
    /// Net of the claim. The order's fulfillment moves by the negation.
    pub pool_deltas: Vec<BigInt>,
    /// Index of the pool asset carrying the bounty claim, and the amount —
    /// the transcript entry's BountyClaim operation_data.
    pub claim_idx: usize,
    pub claim: BigInt,
}

/// Build a dedicated single-claim batch. The claim entry's `state_after`
/// comes from the claim plan; LP is untouched (waived mode).
pub fn build_claim_batch(
    pool: &Arc<SundaeV4Pool>,
    order: Arc<SundaeV4Order>,
    resolved: ResolvedClaim,
    final_assets: Vec<(AssetClass, BigInt)>,
) -> Batch {
    let _ = order; // the order also lives inside `resolved`
    Batch {
        pool: pool.clone(),
        pool_ident: pool.pool_datum.identifier.clone(),
        swaps: Vec::new(),
        continuations: Vec::new(),
        deposits: Vec::new(),
        withdraws: Vec::new(),
        zaps: Vec::new(),
        claims: vec![resolved],
        foreign: Vec::new(),
        ops_order: vec![BatchOp::Claim(0)],
        final_assets,
        final_total_lp: pool.pool_datum.total_lp.clone(),
    }
}

/// Safety cap on total orders per transaction.
///
/// With incremental accumulation, the natural constraint is execution unit
/// limits. This is a backstop to prevent runaway accumulation.
pub struct BatchLimits {
    pub max_orders: usize,
}

impl Default for BatchLimits {
    fn default() -> Self {
        Self { max_orders: 30 }
    }
}

/// Group pending orders by their target pool.
///
/// Orders are matched by finding a pool whose assets include both the order's
/// offer token and min_received token.
pub fn group_orders_by_pool(
    orders: &[Arc<SundaeV4Order>],
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
) -> BTreeMap<Ident, Vec<Arc<SundaeV4Order>>> {
    let mut groups: BTreeMap<Ident, Vec<Arc<SundaeV4Order>>> = BTreeMap::new();

    for order in orders {
        if let Some(ident) = find_pool_for_simple_order(order, pools) {
            groups.entry(ident).or_default().push(order.clone());
        }
    }

    groups
}

/// Find a pool whose assets match the order's offer AND min_received tokens.
///
/// Phase B stance: scooper executes Swap orders as **full-consume** only. The
/// `remaining_offered` quantity from the order's Swap constraint is taken as
/// `dx`; one fulfillment output is produced at the order's destination
/// (matching the contract's `output.address != input.address` branch in
/// `validate_swap_order`). Partial fills — re-outputting to the same script
/// with a reduced `remaining_offered` and an unchanged `original_offered` /
/// `min_received` — are not yet supported. TODO(phase-B+): add a partial-fill
/// path so large limit-style orders can stream across multiple scoops.
pub fn find_pool_for_simple_order(
    order: &SundaeV4Order,
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
) -> Option<Ident> {
    // Non-Swap constraints (Deposit/Withdraw/Claim/Strategy) simply don't
    // match a pool here — and must not panic: this runs over *unfiltered*
    // state orders from the server's listing endpoint.
    let (offer_asset, _) = order.constraint.swap_offered()?;
    let (ask_asset, _) = order.constraint.swap_min_received()?;

    for (ident, pool) in pools {
        let has_offer = pool.pool_datum.assets.iter().any(|(a, _)| a == offer_asset);
        let has_ask = pool.pool_datum.assets.iter().any(|(a, _)| a == ask_asset);

        if has_offer && has_ask {
            return Some(ident.clone());
        }
    }
    None
}

/// Match a Deposit order to a pool by looking at the order's `min_received`
/// list — the user names an LP token they want back, and Sundae's LP asset
/// name is `0014df10` + pool ident. Returns `None` if the LP asset doesn't
/// resolve to any indexed pool.
pub fn find_pool_for_deposit_order(
    order: &SundaeV4Order,
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
) -> Option<Ident> {
    let min_received = match &order.constraint {
        Constraint::Deposit { min_received, .. } => min_received,
        _ => return None,
    };
    find_pool_by_lp_asset(min_received, pools)
}

/// Find the pool a Withdraw order targets via the LP token in `offered`.
/// Mirrors `find_pool_for_deposit_order`, just reading from the other side.
pub fn find_pool_for_withdraw_order(
    order: &SundaeV4Order,
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
) -> Option<Ident> {
    let offered = match &order.constraint {
        Constraint::Withdraw { offered, .. } => offered,
        _ => return None,
    };
    find_pool_by_lp_asset(offered, pools)
}

#[cfg(test)]
/// A movement: exactly one burn leg and one mint leg in different pools.
pub fn movement_pools(
    order: &SundaeV4Order,
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
) -> Option<(Ident, Ident)> {
    let (burns, mints) = lp_legs(order, pools);
    match (burns.as_slice(), mints.as_slice()) {
        ([(from, _)], [(to, _)]) if from != to => Some((from.clone(), to.clone())),
        _ => None,
    }
}

/// Search a `(asset, qty)` list for a CIP-67 LP token (label `0014df10`) and
/// return the pool whose identifier matches the token's suffix.
pub fn find_pool_by_lp_asset(
    assets: &[(AssetClass, BigInt)],
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
) -> Option<Ident> {
    const LP_LABEL: &[u8] = &[0x00, 0x14, 0xdf, 0x10];
    for (asset, _) in assets {
        if asset.token.len() < LP_LABEL.len() {
            continue;
        }
        if &asset.token[..LP_LABEL.len()] != LP_LABEL {
            continue;
        }
        let ident_bytes = &asset.token[LP_LABEL.len()..];
        for ident in pools.keys() {
            if ident.to_bytes() == ident_bytes {
                return Some(ident.clone());
            }
        }
    }
    None
}

/// Greedy batch assembly: scan candidates in canonical (TxOutRef) order, try
/// to execute each against running pool state. If a swap succeeds and
/// satisfies min_received, include it and restart from the beginning (a sell
/// might enable an earlier buy) — but an order can only join if it sorts
/// after the last selected order: the route constraint's
/// `check_route_uniqueness` requires the pool's transcript sequencing to
/// match the canonical order of the orders it serves, so late joiners that
/// sort earlier must wait for the next tx.
///
/// Returns `None` if no orders can be executed.
/// Used by scoop_tests and accumulator comparison tests.
#[cfg(test)]
pub fn assemble_batch(
    pool: &Arc<SundaeV4Pool>,
    candidates: &[Arc<SundaeV4Order>],
    _fee: (u64, u64),
    protocol_share: (u64, u64),
    limits: &BatchLimits,
) -> Option<Batch> {
    if candidates.is_empty() {
        return None;
    }

    let mut candidates: Vec<Arc<SundaeV4Order>> = candidates.to_vec();
    candidates.sort_by(|a, b| a.input.cmp(&b.input));

    let mut running_assets = pool.pool_datum.assets.clone();
    let initial_total_lp = pool.pool_datum.total_lp.clone();

    let mut selected: Vec<ResolvedSwap> = Vec::new();
    let mut used: Vec<bool> = vec![false; candidates.len()];

    loop {
        let mut added_any = false;

        for (i, order) in candidates.iter().enumerate() {
            if used[i] || selected.len() >= limits.max_orders {
                continue;
            }
            // Canonical-append rule (see doc comment): retry passes may only
            // add orders that sort after everything already selected.
            if selected.last().is_some_and(|s| order.input < s.order.input) {
                continue;
            }

            if let Ok(swap) =
                try_execute_order(order, &running_assets, &initial_total_lp, &pool.pool_type)
            {
                // Update running reserves
                let in_idx = swap.input_idx;
                let out_idx = swap.output_idx;
                running_assets[in_idx].1 = &running_assets[in_idx].1 + &swap.dx;
                running_assets[out_idx].1 = &running_assets[out_idx].1 - &swap.dy;

                used[i] = true;
                selected.push(swap);
                added_any = true;
            }
        }

        // If nothing was added this pass, or we've hit the limit, stop
        if !added_any || selected.len() >= limits.max_orders {
            break;
        }
    }

    if selected.is_empty() {
        return None;
    }

    // Compute final_total_lp using per-order fee_budgets with constant LP
    // (matching the tx_builder's per-order transcript approach).
    let mut total_fee_budget = BigInt::from(0);
    let mut replay_assets = pool.pool_datum.assets.clone();
    for swap in &selected {
        let prev_assets = replay_assets.clone();
        replay_assets[swap.input_idx].1 = &replay_assets[swap.input_idx].1 + &swap.dx;
        replay_assets[swap.output_idx].1 = &replay_assets[swap.output_idx].1 - &swap.dy;
        let fb = swap_math::compute_fee_budget(
            &pool.pool_type,
            &prev_assets,
            &replay_assets,
            &initial_total_lp,
        );
        total_fee_budget = &total_fee_budget + &fb;
    }
    let total_protocol_lp =
        swap_math::compute_protocol_lp(&total_fee_budget, protocol_share.0, protocol_share.1);
    let final_total_lp = &initial_total_lp + &total_protocol_lp;

    let ops_order: Vec<BatchOp> = (0..selected.len()).map(BatchOp::Swap).collect();
    Some(Batch {
        pool: pool.clone(),
        pool_ident: pool.pool_datum.identifier.clone(),
        swaps: selected,
        continuations: Vec::new(),
        deposits: Vec::new(),
        withdraws: Vec::new(),
        zaps: Vec::new(),
        claims: Vec::new(),
        foreign: Vec::new(),
        ops_order,
        final_assets: running_assets,
        final_total_lp,
    })
}

/// Try to execute a single order against the current running pool state.
/// Returns a `ResolvedSwap` if the swap produces positive output and
/// satisfies min_received constraints, or `None` otherwise.
///
/// Used by the test-only `assemble_batch` and accumulator comparison tests.
#[cfg(test)]
pub fn try_execute_order(
    order: &Arc<SundaeV4Order>,
    running_assets: &[(AssetClass, BigInt)],
    running_total_lp: &BigInt,
    pool_type: &PoolType,
) -> Result<ResolvedSwap, String> {
    // Before the direction lookup, which reads the same list and would
    // report a pool mismatch.
    if order.swap_min_received().is_none() {
        return Err(crate::sundaev4::types::NO_MIN_RECEIVED.to_string());
    }
    let (input_idx, output_idx) = detect_swap_direction(order, running_assets)
        .ok_or_else(|| "no matching pool asset in order value".to_string())?;

    let dx = order.swap_executable();
    if !dx.is_positive() {
        return Err(format!("offered amount not positive: {dx}"));
    }

    let dy = compute_swap_result(
        pool_type,
        running_assets,
        running_total_lp,
        input_idx,
        output_idx,
        &dx,
    );
    if !dy.is_positive() {
        return Err(format!(
            "swap result not positive: dy={dy} dx={dx} reserves=[{}, {}] total_lp={running_total_lp}",
            running_assets[input_idx].1, running_assets[output_idx].1,
        ));
    }

    // Check min_received constraint
    let Some((_, min_qty)) = order.swap_min_received() else {
        return Err(crate::sundaev4::types::NO_MIN_RECEIVED.to_string());
    };
    if &dy < min_qty {
        return Err(format!(
            "computed dy={dy} below min_received={min_qty} (dx={dx}, reserves=[in={}, out={}])",
            running_assets[input_idx].1, running_assets[output_idx].1,
        ));
    }

    Ok(ResolvedSwap {
        order: order.clone(),
        input_idx,
        output_idx,
        dx,
        dy,
        route: None,
    })
}

/// Dispatch swap result computation based on pool type. `total_lp` is only
/// used by the banded ladder (CP/CS swap math doesn't depend on LP);
/// callers should pass the pool's current `total_lp` so the ladder math can
/// derive its counter.
///
/// A swap that cannot fill folds to `0` here. Callers that only price a
/// step want that; `check_order_executability` wants the reason, and takes
/// it from `explain_swap_result` instead.
pub fn compute_swap_result(
    pool_type: &PoolType,
    assets: &[(AssetClass, BigInt)],
    total_lp: &BigInt,
    input_idx: usize,
    output_idx: usize,
    dx: &BigInt,
) -> BigInt {
    explain_swap_result(pool_type, assets, total_lp, input_idx, output_idx, dx)
        .unwrap_or_else(|_| BigInt::from(0))
}

/// `compute_swap_result`, but a swap that cannot fill says why, with the
/// amounts: what it would take against what the pool holds, or that the
/// curve yields nothing for this `dx`. The dashboard shows these strings
/// per order, so an operator can tell an order that overshoots the reserve
/// from one that is merely dust without re-running the math.
pub fn explain_swap_result(
    pool_type: &PoolType,
    assets: &[(AssetClass, BigInt)],
    total_lp: &BigInt,
    input_idx: usize,
    output_idx: usize,
    dx: &BigInt,
) -> Result<BigInt, String> {
    let no_output = |dy: &BigInt| {
        format!(
            "swap of {dx} {} yields no output (dy={dy}; reserves in={}, out={} {})",
            assets[input_idx].0, assets[input_idx].1, assets[output_idx].1, assets[output_idx].0,
        )
    };
    match pool_type {
        PoolType::ConstantProduct { fee } => {
            use num_traits::ToPrimitive;
            let fee_num = fee.num.clone().unwrap().to_u64().unwrap_or(0);
            let fee_den = fee.den.clone().unwrap().to_u64().unwrap_or(1);
            let dy = swap_math::cp_swap_result(
                &assets[input_idx].1,
                &assets[output_idx].1,
                dx,
                fee_num,
                fee_den,
            );
            if !dy.is_positive() {
                return Err(no_output(&dy));
            }
            Ok(dy)
        }
        PoolType::ConstantSum { prices, fee, .. } => {
            let dy =
                swap_math::cs_swap_result(dx, prices, input_idx, output_idx, &fee.num, &fee.den);
            // A fill can never draw more of the output asset than the pool holds;
            // otherwise the on-chain constant_sum check fails `amt_after >= 0`
            // (reserve goes negative) and wedges the whole batch. Treat an
            // over-draining fill as unfillable so the order is skipped rather
            // than baked into an invalid tx. (`amt_after == 0` is allowed, so
            // only a strict overshoot is rejected.)
            let held = &assets[output_idx].1;
            if &dy > held {
                return Err(format!(
                    "swap would take {dy} {} but the pool holds only {held} (short by {})",
                    assets[output_idx].0,
                    &dy - held,
                ));
            }
            if !dy.is_positive() {
                return Err(no_output(&dy));
            }
            Ok(dy)
        }
        PoolType::StableSwap { config } => {
            // ss_check.check_swap: the gross output is the smallest scaled
            // y-solution of the curve at D_before, floored to token units;
            // the fee is ceil'd off it and stays in the out reserve. A step
            // the module's own two-sided checks refuse is unfillable.
            if assets.len() != 2 || input_idx > 1 || output_idx > 1 || input_idx == output_idx {
                return Err(format!(
                    "stableswap pool has {} assets; swap {input_idx} -> {output_idx} is not a pair",
                    assets.len()
                ));
            }
            let p = swap_math::ss_params(config);
            let reserves: Vec<BigInt> = assets.iter().map(|(_, q)| q.clone()).collect();
            match super::ss_math::swap_step(&p, &reserves, total_lp, input_idx, dx, None) {
                Ok(s) => Ok(s.dy),
                Err(e) => Err(format!("stableswap: {e}")),
            }
        }
        PoolType::BandedConcentratedLiquidity { config } => {
            // One ladder step inside the active band. A step the band cannot
            // hold (the output would exceed the band's residual) is
            // unfillable here: crossing into the next band is a second
            // transcript step, which this scooper does not build yet. The
            // message names the largest input the band does fill.
            if assets.len() != 2 || input_idx > 1 || output_idx > 1 || input_idx == output_idx {
                return Err(format!(
                    "banded pool has {} assets; swap {input_idx} -> {output_idx} is not a pair",
                    assets.len()
                ));
            }
            let _ = total_lp;
            match super::banded_math::swap_steps(
                config,
                &assets[0].1,
                &assets[1].1,
                input_idx == 0,
                dx,
            ) {
                Ok(steps) => Ok(steps.iter().fold(BigInt::from(0), |acc, s| &acc + &s.dy)),
                Err(e) => Err(format!("banded: {e}")),
            }
        }
    }
}

/// Check whether an order can execute against the given pool state.
/// Returns a `ResolvedSwap` on success, or a descriptive error string explaining
/// why the order cannot execute.
pub fn check_order_executability(
    order: &Arc<SundaeV4Order>,
    pool_assets: &[(AssetClass, BigInt)],
    total_lp: &BigInt,
    pool_type: &PoolType,
) -> Result<ResolvedSwap, String> {
    // Before the direction lookup, which reads the same list and would
    // report a pool mismatch.
    if order.swap_min_received().is_none() {
        return Err(crate::sundaev4::types::NO_MIN_RECEIVED.to_string());
    }
    let (input_idx, output_idx) = detect_swap_direction(order, pool_assets)
        .ok_or_else(|| "no matching pool asset in order value".to_string())?;

    let dx = order.swap_executable();
    if !dx.is_positive() {
        return Err("offered amount not positive".to_string());
    }

    // The reason carries the amounts (what the swap would take against what
    // the pool holds, or that the curve yields nothing for this dx); the
    // dashboard shows it per order.
    let dy = explain_swap_result(pool_type, pool_assets, total_lp, input_idx, output_idx, &dx)?;

    // Check min_received
    let output_asset = &pool_assets[output_idx].0;
    let Some((ask_asset, min_qty)) = order.swap_min_received() else {
        return Err(crate::sundaev4::types::NO_MIN_RECEIVED.to_string());
    };
    if ask_asset != output_asset {
        return Err("pool output asset doesn't match min_received token".to_string());
    }
    if &dy < min_qty {
        return Err(format!("below min_received: got {dy}, need {min_qty}"));
    }

    Ok(ResolvedSwap {
        order: order.clone(),
        input_idx,
        output_idx,
        dx,
        dy,
        route: None,
    })
}

/// Detect swap direction from the order's explicit offer and min_received assets.
///
/// Works for N-asset pools: looks up both offer and min_received in the pool's
/// asset list, returning their indices.
pub fn detect_swap_direction(
    order: &SundaeV4Order,
    assets: &[(AssetClass, BigInt)],
) -> Option<(usize, usize)> {
    let (offer_asset, _) = order.constraint.swap_offered()?;
    let (ask_asset, _) = order.constraint.swap_min_received()?;
    let input_idx = assets.iter().position(|(a, _)| a == offer_asset)?;
    let output_idx = assets.iter().position(|(a, _)| a == ask_asset)?;
    if input_idx == output_idx {
        return None;
    }
    Some((input_idx, output_idx))
}

/// Align an order's offered list to the pool's asset order, filling zero for
/// any pool asset the order doesn't name.
pub fn align_offered_to_pool(
    offered: &[(AssetClass, BigInt)],
    assets: &[(AssetClass, BigInt)],
) -> Vec<BigInt> {
    let by_asset: BTreeMap<&AssetClass, &BigInt> = offered.iter().map(|(a, q)| (a, q)).collect();
    assets
        .iter()
        .map(|(a, _)| by_asset.get(a).map(|q| (*q).clone()).unwrap_or_else(|| BigInt::from(0)))
        .collect()
}

/// The LP floor an order declares for `pool_ident`, found by the CIP-67 label
/// and pool-identifier suffix its min_received names. `None` when the order
/// sets no floor on this pool's LP.
pub fn declared_min_lp<'a>(
    min_received: &'a [(AssetClass, BigInt)],
    pool_ident: &Ident,
) -> Option<&'a BigInt> {
    const LP_LABEL: &[u8] = &[0x00, 0x14, 0xdf, 0x10];
    let ident_bytes: &[u8] = pool_ident.to_bytes();
    min_received.iter().find_map(|(a, q)| {
        if a.token.len() < LP_LABEL.len() {
            return None;
        }
        if &a.token[..LP_LABEL.len()] != LP_LABEL {
            return None;
        }
        if &a.token[LP_LABEL.len()..] != ident_bytes {
            return None;
        }
        Some(q)
    })
}

/// Plan the swap step of a zap: the reserve deltas that rebalance the order's
/// offered basket into one the pool's deposit pin can consume whole. Positive
/// entries are paid into the pool by the order; negative entries are paid out
/// to it and feed the deposit step that follows.
///
/// Fails when the basket is already proportional, which
/// [`resolve_deposit_basket`] fills on its own, and when no swap inside the
/// curve's fee window closes the gap.
pub fn plan_zap_swap(
    pool_type: &PoolType,
    assets: &[(AssetClass, BigInt)],
    total_lp: &BigInt,
    offered_per_pool: &[BigInt],
) -> Result<Vec<BigInt>, String> {
    use num_traits::Signed;

    let n = assets.len();
    let reserves: Vec<&BigInt> = assets.iter().map(|(_, q)| q).collect();
    if offered_per_pool.len() != n {
        return Err("zap basket not aligned with pool reserves".into());
    }

    match pool_type {
        PoolType::ConstantSum { prices, fee, .. } => {
            if prices.len() != n {
                return Err("CS pool prices not aligned with reserves".into());
            }
            let value_of = |v: &[BigInt]| -> BigInt {
                v.iter().zip(prices.iter()).fold(BigInt::from(0), |acc, (q, p)| &acc + &(q * p))
            };
            let v_pool = reserves
                .iter()
                .zip(prices.iter())
                .fold(BigInt::from(0), |acc, (r, p)| &acc + &(*r * p));
            if !v_pool.is_positive() {
                return Err("pool value is zero".into());
            }
            let offered_value = value_of(offered_per_pool);
            if !offered_value.is_positive() {
                return Err("zap offers no value".into());
            }
            // The rebalance below walks toward the reserves the swap leaves.
            // An offer worth as much as the pool itself moves them further each
            // pass than the pass corrects, and the walk runs away — so refuse
            // it here, where the cause still has a name.
            if offered_value >= v_pool {
                return Err(format!(
                    "zap offer is worth {offered_value} against a pool worth \
                     {v_pool}: too large to rebalance against"
                ));
            }

            // The deposit takes a basket proportional to the reserves the swap
            // LEAVES BEHIND, and the swap's own fee shrinks what is left to
            // deposit — so the target basket, the swap that reaches it, and the
            // post-swap reserves are mutually determined. Each pass re-aims at
            // the reserves and the fee the previous pass implies; aiming at the
            // pre-swap reserves instead strands whichever side the swap moved
            // furthest, because that basket is no longer proportional once the
            // swap lands.
            let mut depositable = offered_value.clone();
            let mut after: Vec<BigInt> = reserves.iter().map(|r| (*r).clone()).collect();
            let mut give: Vec<BigInt> = vec![BigInt::from(0); n];
            let mut short: Vec<BigInt> = vec![BigInt::from(0); n];
            for _ in 0..8 {
                let v_after = after
                    .iter()
                    .zip(prices.iter())
                    .fold(BigInt::from(0), |acc, (r, p)| &acc + &(r * p));
                if !v_after.is_positive() {
                    return Err("zap swap would drain the pool".into());
                }
                for i in 0..n {
                    let target = &after[i] * &depositable / &v_after;
                    if offered_per_pool[i] > target {
                        give[i] = &offered_per_pool[i] - &target;
                        short[i] = BigInt::from(0);
                    } else {
                        give[i] = BigInt::from(0);
                        short[i] = &target - &offered_per_pool[i];
                    }
                }
                let next_depositable = &offered_value - &(&value_of(&give) * &fee.num / &fee.den);
                let next_after: Vec<BigInt> =
                    (0..n).map(|i| reserves[i] + &give[i] - &short[i]).collect();
                if next_depositable == depositable && next_after == after {
                    break;
                }
                depositable = next_depositable;
                after = next_after;
            }

            for i in 0..n {
                if give[i] > offered_per_pool[i] {
                    return Err(format!(
                        "zap rebalance wants {} of asset {i} but the order offers {}",
                        give[i], offered_per_pool[i],
                    ));
                }
            }

            let input_value = value_of(&give);
            let short_value = value_of(&short);
            if !input_value.is_positive() || !short_value.is_positive() {
                return Err("zap basket is already proportional — a plain deposit fills it".into());
            }
            // check_swap admits a pool value gain anywhere in a window one
            // out-unit wide above `floor(input_value·fee)`. Pay out everything
            // the fee leaves, then land the rounding remainder in that window.
            let v_min = &input_value * &fee.num / &fee.den;
            let payable = &input_value - &v_min;
            if !payable.is_positive() {
                return Err("zap swap has nothing left to pay out after the pool fee".into());
            }

            let mut pay: Vec<BigInt> = (0..n)
                .map(|j| {
                    let want = &(&short[j] * &payable) / &short_value;
                    if &want > reserves[j] {
                        (*reserves[j]).clone()
                    } else {
                        want
                    }
                })
                .collect();
            // One unit of the cheapest short asset is exactly the window's
            // width, so closing the gap to within one of them lands inside it.
            let cheapest = (0..n)
                .filter(|&j| short[j].is_positive() && reserves[j].is_positive())
                .min_by_key(|&j| prices[j].clone());
            let Some(cheapest) = cheapest else {
                return Err("zap needs an asset the pool can pay out".into());
            };
            let headroom = &payable - &value_of(&pay);
            if headroom.is_positive() && prices[cheapest].is_positive() {
                let topped = &pay[cheapest] + &(&headroom / &prices[cheapest]);
                pay[cheapest] = if &topped > reserves[cheapest] {
                    (*reserves[cheapest]).clone()
                } else {
                    topped
                };
            }

            let payout_value = value_of(&pay);
            if !payout_value.is_positive() {
                return Err("zap swap pays out nothing".into());
            }
            let v_increase = &input_value - &payout_value;
            let p_out = (0..n)
                .filter(|&j| pay[j].is_positive())
                .map(|j| prices[j].clone())
                .min()
                .unwrap_or_else(|| BigInt::from(1));
            let window_end = &v_min + &p_out;
            if v_increase < v_min || v_increase >= window_end {
                return Err(format!(
                    "zap swap value gain {v_increase} outside the pool's fee window \
                     [{v_min}, {window_end})"
                ));
            }

            Ok((0..n).map(|i| &give[i] - &pay[i]).collect())
        }
        PoolType::ConstantProduct { .. }
        | PoolType::BandedConcentratedLiquidity { .. }
        | PoolType::StableSwap { .. } => {
            // Stableswap's deposit pin mints floor(lp · t / D) with
            // t = min_i floor(have_i · D / r_i), so the LP minted after a
            // swap of `s` peaks where the two per-asset caps cross — the same
            // shape as the LP-proportional caps below. The bisection finds
            // that crossing; `resolve_deposit_basket` then applies the exact
            // D-based pin to the post-swap reserves.
            if n != 2 {
                return Err("zap on this curve needs a two-asset pool".into());
            }
            // The over-weighted side funds the swap, compared as
            // `offered_0/r_0` against `offered_1/r_1`.
            let lhs = &offered_per_pool[0] * reserves[1];
            let rhs = &offered_per_pool[1] * reserves[0];
            if lhs == rhs {
                return Err("zap basket is already proportional — a plain deposit fills it".into());
            }
            let (i, j) = if lhs > rhs {
                (0usize, 1usize)
            } else {
                (1usize, 0usize)
            };
            if !offered_per_pool[i].is_positive() {
                return Err("zap basket is already proportional — a plain deposit fills it".into());
            }

            // `minted` is the LP the deposit pin would mint after swapping
            // `s`, and `side_i_rich` says the input side is still the scarcer
            // cap. `None` marks a swap the pool can't serve.
            struct Split {
                minted: BigInt,
                dy: BigInt,
                side_i_rich: bool,
            }
            let split = |s: &BigInt| -> Option<Split> {
                let dy = compute_swap_result(pool_type, assets, total_lp, i, j, s);
                if !dy.is_positive() || &dy >= reserves[j] {
                    return None;
                }
                let rem_i = &offered_per_pool[i] - s;
                let rem_j = &offered_per_pool[j] + &dy;
                let after_i = reserves[i] + s;
                let after_j = reserves[j] - &dy;
                let cap_i = &(&rem_i * total_lp) / &after_i;
                let cap_j = &(&rem_j * total_lp) / &after_j;
                Some(Split {
                    minted: if cap_i < cap_j {
                        cap_i.clone()
                    } else {
                        cap_j.clone()
                    },
                    dy,
                    side_i_rich: &rem_i * &after_j > &rem_j * &after_i,
                })
            };

            // The pin is capped by whichever side is scarcer, so LP minted
            // peaks where the two caps cross. Bisect for that crossing, then
            // take the better of the two integers bracketing it.
            let mut lo = BigInt::from(0);
            let mut hi = offered_per_pool[i].clone();
            let one = BigInt::from(1);
            let two = BigInt::from(2);
            while &hi - &lo > one {
                let mid = &(&lo + &hi) / &two;
                if split(&mid).is_some_and(|o| o.side_i_rich) {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }

            let mut best: Option<(BigInt, BigInt, BigInt)> = None;
            for s in [lo, hi] {
                if !s.is_positive() {
                    continue;
                }
                if let Some(o) = split(&s)
                    && o.minted.is_positive()
                    && best.as_ref().is_none_or(|(m, _, _)| &o.minted > m)
                {
                    best = Some((o.minted, s, o.dy));
                }
            }
            let Some((_, s, dy)) = best else {
                return Err("no zap swap on this pool mints LP".into());
            };
            let mut deltas = vec![BigInt::from(0); 2];
            deltas[i] = s;
            deltas[j] = -dy;
            Ok(deltas)
        }
    }
}

/// Resolve a proportional deposit from an explicit per-asset basket, in
/// pool-asset order. Returns the per-asset contribution, the LP minted, and
/// the declared value delta the CS deposit tag carries.
///
/// Every curve pins the deposit against the pool's own ratio, so a basket
/// that misses an asset — or holds one out of proportion — is capped by its
/// scarcest leg. [`plan_zap_swap`] is what turns such a basket into one this
/// can fill.
pub fn resolve_deposit_basket(
    pool_type: &PoolType,
    assets: &[(AssetClass, BigInt)],
    total_lp: &BigInt,
    offered_per_pool: &[BigInt],
) -> Result<(Vec<BigInt>, BigInt, Option<BigInt>), String> {
    use num_traits::{Signed, Zero};

    let reserves: Vec<&BigInt> = assets.iter().map(|(_, q)| q).collect();
    if offered_per_pool.len() != reserves.len() {
        return Err("deposit basket not aligned with pool reserves".into());
    }
    if !total_lp.is_positive() {
        return Err("pool total_lp is zero".into());
    }

    let resolved: (Vec<BigInt>, BigInt, Option<BigInt>) = match pool_type {
        // Target-pinned deposit (cs_check tag 6): the entry declares a
        // value delta t > 0; every asset's delta is ceil-pinned to
        // `ceil(r_i·t/V_b)` and total_lp is floor-pinned to
        // `floor(lp_b·(V_b+t)/V_b)`. We pick the largest t the offered
        // amounts cover: `ceil(r_i·t/V_b) <= offered_i  <=>
        // t <= offered_i·V_b/r_i`, so t = min_i floor(offered_i·V_b/r_i).
        // Exact integer proportionality is unsatisfiable on real pools —
        // post-trading reserves are coprime, making "one unit" the whole
        // pool — which is why the validator is target-pinned.
        crate::sundaev4::types::PoolType::ConstantSum { prices, .. } => {
            if prices.len() != reserves.len() {
                return Err("CS pool prices not aligned with reserves".into());
            }
            let mut v_b = BigInt::from(0);
            for (r, p) in reserves.iter().zip(prices.iter()) {
                v_b += *r * p;
            }
            if !v_b.is_positive() {
                return Err("pool value is zero".into());
            }

            let mut t: Option<BigInt> = None;
            for (off, r) in offered_per_pool.iter().zip(reserves.iter()) {
                if r.is_zero() {
                    continue;
                }
                let cap = off * &v_b / *r;
                t = Some(match t.take() {
                    None => cap,
                    Some(prev) => {
                        if cap < prev {
                            cap
                        } else {
                            prev
                        }
                    }
                });
            }
            let t = t.unwrap_or_else(|| BigInt::from(0));
            if !t.is_positive() {
                return Err("deposit can't be filled — a constant-sum deposit must \
                     offer every pool asset in proportion (asymmetric \
                     deposits are disallowed on-chain)"
                    .into());
            }

            let one = BigInt::from(1);
            let dx: Vec<BigInt> = reserves
                .iter()
                .map(|r| (*r * &t + &v_b - &one) / &v_b) // ceil(r·t/V_b)
                .collect();

            let after_lp = total_lp * (&v_b + &t) / &v_b; // floor
            let lp_minted = &after_lp - total_lp;
            (dx, lp_minted, Some(t))
        }
        // Target-pinned deposit (ss_check tag 6): same shape as constant
        // sum with D in place of V. `t = min_i floor(offered_i · D / r_i)`;
        // each reserve moves by ceil(r_i · t / D) and total_lp becomes
        // floor(lp · (D + t) / D). The declared `t` rides in the entry's
        // LiquidityStep operation_data.
        crate::sundaev4::types::PoolType::StableSwap { config } => {
            let p = swap_math::ss_params(config);
            let reserves_owned: Vec<BigInt> = reserves.iter().map(|r| (*r).clone()).collect();
            let t = super::ss_math::deposit_target_for_holdings(
                &p,
                &reserves_owned,
                offered_per_pool,
                None,
            )?;
            if !t.is_positive() {
                return Err("deposit can't be filled — a stableswap deposit must \
                     offer both pool assets in proportion (asymmetric \
                     deposits are disallowed on-chain)"
                    .into());
            }
            let step = super::ss_math::liquidity_step(&p, &reserves_owned, total_lp, &t, None)?;
            (step.deltas, step.lp_delta, Some(t))
        }
        // Constant product pins LP by per-asset proportionality
        // (`after_i·lp_b >= before_i·lp_a`). Ceil-pinning each reserve delta
        // to the worst offered ratio makes `a1·L0 >= a0·L1` hold PER ASSET:
        //   minted  = min_i floor(offered_i·L0/r_i)
        //   delta_i = ceil(r_i·minted/L0)
        // A banded ladder's non-swap step is `check_proportional` too
        // (banded_cl_check.banded_step_raw): every reserve must move at
        // least in proportion to total_lp, and `X` follows because the
        // prefix sums and `L_i` are degree-1 homogeneous in it.
        crate::sundaev4::types::PoolType::ConstantProduct { .. }
        | crate::sundaev4::types::PoolType::BandedConcentratedLiquidity { .. } => {
            let mut minted: Option<BigInt> = None;
            for (off, r) in offered_per_pool.iter().zip(reserves.iter()) {
                if r.is_zero() {
                    continue;
                }
                let cap = off * total_lp / *r;
                minted = Some(match minted.take() {
                    None => cap,
                    Some(prev) => {
                        if cap < prev {
                            cap
                        } else {
                            prev
                        }
                    }
                });
            }
            let minted = minted.unwrap_or_else(|| BigInt::from(0));
            if !minted.is_positive() {
                return Err("deposit can't be filled — a constant-product or \
                     banded deposit must offer every pool \
                     asset in proportion"
                    .into());
            }
            let one = BigInt::from(1);
            let dx: Vec<BigInt> =
                reserves.iter().map(|r| (*r * &minted + total_lp - &one) / total_lp).collect();
            (dx, minted, None)
        }
    };

    Ok(resolved)
}

/// Resolve a Deposit order against the current pool reserves. The order's
/// offered list is aligned to the pool's asset order (missing assets count as
/// zero) and handed to [`resolve_deposit_basket`]; whatever the pin doesn't
/// take comes back as `surplus`.
pub fn resolve_proportional_deposit(
    pool: &SundaeV4Pool,
    order: &Arc<SundaeV4Order>,
) -> Result<ResolvedDeposit, String> {
    use num_traits::Signed;

    let offered = match &order.constraint {
        Constraint::Deposit { offered, .. } => offered,
        _ => return Err("order is not a Deposit".into()),
    };

    let offered_per_pool = align_offered_to_pool(offered, &pool.pool_datum.assets);

    let (dx, lp_minted, target_delta_v) = resolve_deposit_basket(
        &pool.pool_type,
        &pool.pool_datum.assets,
        &pool.pool_datum.total_lp,
        &offered_per_pool,
    )?;

    if !lp_minted.is_positive() {
        return Err("deposit produces zero LP".into());
    }

    // The order's declared minimum (its min_received names this pool's LP
    // token — that's how the order matched the pool). Refuse to build a fill
    // the basic constraint would reject on-chain.
    if let Constraint::Deposit { min_received, .. } = &order.constraint
        && let Some(min_lp) = declared_min_lp(min_received, &pool.pool_datum.identifier)
        && &lp_minted < min_lp
    {
        return Err(format!(
            "deposit fill mints {lp_minted} LP, below the order's minimum {min_lp}"
        ));
    }

    // Surplus = offered - dx for each pool asset (skip zeros).
    let surplus: Vec<(AssetClass, BigInt)> = pool
        .pool_datum
        .assets
        .iter()
        .enumerate()
        .filter_map(|(i, (a, _))| {
            let s = &offered_per_pool[i] - &dx[i];
            if s.is_positive() {
                Some((a.clone(), s))
            } else {
                None
            }
        })
        .collect();

    Ok(ResolvedDeposit {
        order: order.clone(),
        dx,
        lp_minted,
        surplus,
        target_delta_v,
    })
}

/// Resolve a Withdraw order against a CP pool. The user offers a single LP
/// asset; we burn `lp_burned = offered_lp` and pay out
/// `dy[i] = floor(reserves[i] * lp_burned / total_lp)` per pool asset. The
/// pool keeps the floor remainder, so there is no surplus.
///
/// Works for any pool type that admits proportional reserve/LP changes:
/// CP's non-swap check, CS's `check_withdraw` (post-SUN-202 `tag_withdraw=4`)
/// constraint all hold for proportional
/// shrinkage by the same scale factor.
pub fn resolve_proportional_withdraw(
    pool: &SundaeV4Pool,
    order: &Arc<SundaeV4Order>,
) -> Result<ResolvedWithdraw, String> {
    use num_traits::Signed;

    let offered = match &order.constraint {
        Constraint::Withdraw { offered, .. } => offered,
        _ => return Err("order is not a Withdraw".into()),
    };
    // The basic-order constraint refuses any min_received entry that is not
    // positive (basic.ak: `expect list.all(min_received, fn((_, amount)) {
    // amount > 0 })`), so such an order can never be scooped. Say so here,
    // by name, instead of building a scoop that fails evaluation and gets
    // quarantined as a suspected scooper bug: that is what a 3-asset
    // withdraw with three zero minimums looked like on preview, 2026-11-07.
    if let Constraint::Withdraw { min_received, .. } = &order.constraint
        && let Some((asset, amount)) = min_received.iter().find(|(_, amount)| !amount.is_positive())
    {
        return Err(format!(
            "withdraw min_received for {} is {}; the basic-order constraint requires every minimum to be positive, so this order cannot be scooped (the order was built wrong; its owner must cancel it)",
            hex::encode(&asset.token),
            amount
        ));
    }
    let (lp_burned, dy, target_delta_v) = resolve_withdraw_of_offered(pool, offered)?;
    // The basic-order constraint measures what the order receives of each
    // min_received asset and requires at least the minimum
    // (check_min_received_gross). Refuse here, by name, a fill that pays
    // less: a CL pool at its ladder edge holds almost none of one asset, and
    // a withdraw with a minimum of 1 on both assets then pays 0 of it
    // (preview, 2026-11-27, order 4a15bbbd on pool 1f256c00). The order can
    // fill later, when the pool holds that asset again.
    if let Constraint::Withdraw { min_received, .. } = &order.constraint {
        let zero = BigInt::from(0);
        for (asset, minimum) in min_received {
            let paid = pool
                .pool_datum
                .assets
                .iter()
                .position(|(a, _)| a == asset)
                .map(|i| &dy[i])
                .unwrap_or(&zero);
            if paid < minimum {
                return Err(format!(
                    "withdraw pays {} of {}, below the order's minimum {}",
                    paid,
                    hex::encode(&asset.token),
                    minimum
                ));
            }
        }
    }
    Ok(ResolvedWithdraw {
        order: order.clone(),
        lp_burned,
        dy,
        target_delta_v,
    })
}

/// Resolve a proportional withdraw from an offered list that must name this
/// pool's LP token. Returns `(lp_burned, dy, target_delta_v)`; `lp_burned`
/// can fall short of the offered LP when the curve's pin leaves a remainder,
/// which the fulfillment returns to the user.
pub fn resolve_withdraw_of_offered(
    pool: &SundaeV4Pool,
    offered: &[(AssetClass, BigInt)],
) -> Result<(BigInt, Vec<BigInt>, Option<BigInt>), String> {
    use num_traits::Signed;

    // Withdrawals offer exactly one LP token; locate it via the CIP-67 label
    // and confirm it belongs to this pool.
    const LP_LABEL: &[u8] = &[0x00, 0x14, 0xdf, 0x10];
    let pool_ident_bytes: &[u8] = pool.pool_datum.identifier.to_bytes();
    let lp_burned = offered
        .iter()
        .find_map(|(a, q)| {
            if a.token.len() < LP_LABEL.len() {
                return None;
            }
            if &a.token[..LP_LABEL.len()] != LP_LABEL {
                return None;
            }
            if &a.token[LP_LABEL.len()..] != pool_ident_bytes {
                return None;
            }
            Some(q.clone())
        })
        .ok_or_else(|| "withdraw order doesn't offer this pool's LP token".to_string())?;

    if !lp_burned.is_positive() {
        return Err("withdraw offers zero LP".into());
    }

    let total_lp = &pool.pool_datum.total_lp;
    if !total_lp.is_positive() {
        return Err("pool total_lp is zero".into());
    }

    match &pool.pool_type {
        // Target-pinned withdraw (cs_check tag 4): the entry declares a
        // negative value delta t; payouts are pinned to `floor(r_i·|t|/V_b)`
        // and total_lp to `floor(lp_b·(V_b+t)/V_b)`. Pick the most negative t
        // the offered LP covers: t = -floor(lp_burned·V_b/lp_b). The pin can
        // leave a small un-burnable LP remainder, which stays with the user
        // via the fulfillment (we only burn lp_b - after_lp).
        crate::sundaev4::types::PoolType::ConstantSum { prices, .. } => {
            use num_traits::Zero;
            let reserves: Vec<&BigInt> = pool.pool_datum.assets.iter().map(|(_, q)| q).collect();
            if prices.len() != reserves.len() {
                return Err("CS pool prices not aligned with reserves".into());
            }
            let mut v_b = BigInt::from(0);
            for (r, p) in reserves.iter().zip(prices.iter()) {
                v_b += *r * p;
            }
            if !v_b.is_positive() {
                return Err("pool value is zero".into());
            }

            let t_abs = &lp_burned * &v_b / total_lp; // floor(lp_burned·V_b/lp_b)
            if t_abs.is_zero() {
                return Err("withdraw is too small to move the pool's value".into());
            }
            let t = -&t_abs;

            let after_lp = total_lp * (&v_b + &t) / &v_b; // floor
            let actual_burn = total_lp - &after_lp;
            if !actual_burn.is_positive() {
                return Err("withdraw burns zero LP".into());
            }
            if actual_burn > lp_burned {
                // Shouldn't happen with t = -floor(lp_burned·V_b/lp_b); guard
                // against burning LP the order didn't offer.
                return Err("withdraw pin exceeds the offered LP".into());
            }

            let dy: Vec<BigInt> = reserves
                .iter()
                .map(|r| *r * &t_abs / &v_b) // floor(r·|t|/V_b)
                .collect();
            if dy.iter().all(|q| !q.is_positive()) {
                return Err("withdraw pays out zero of every reserve".into());
            }

            Ok((actual_burn, dy, Some(t)))
        }
        // Target-pinned withdraw (ss_check tag 4): the entry declares a
        // negative D delta t; each reserve moves by ceil(r_i · t / D) (so
        // the user receives at most floor(r_i · |t| / D)) and total_lp
        // becomes floor(lp · (D + t) / D). `t` is chosen so the burn is
        // exactly the offered LP.
        crate::sundaev4::types::PoolType::StableSwap { config } => {
            let p = swap_math::ss_params(config);
            let reserves: Vec<BigInt> =
                pool.pool_datum.assets.iter().map(|(_, q)| q.clone()).collect();
            let d_before = p.d_of(&reserves)?;
            let t = super::ss_math::withdraw_target_for_lp(
                &p,
                &reserves,
                total_lp,
                &lp_burned,
                Some(&d_before),
            )?;
            let step =
                super::ss_math::liquidity_step(&p, &reserves, total_lp, &t, Some(&d_before))?;
            tracing::debug!(
                reserves = ?reserves.iter().map(|r| r.to_string()).collect::<Vec<_>>(),
                total_lp = %total_lp,
                lp_burned = %lp_burned,
                amp = %p.amp,
                rates = ?p.rates.iter().map(|r| r.to_string()).collect::<Vec<_>>(),
                d_before = %d_before,
                target_delta_d = %t,
                lp_delta = %step.lp_delta,
                "stableswap withdraw resolved",
            );
            let actual_burn = -&step.lp_delta;
            if !actual_burn.is_positive() || actual_burn > lp_burned {
                return Err("withdraw pin does not burn the offered LP".into());
            }
            let dy: Vec<BigInt> = step.deltas.iter().map(|d| -d).collect();
            if dy.iter().all(|q| !q.is_positive()) {
                return Err("withdraw pays out zero of every reserve".into());
            }
            Ok((actual_burn, dy, Some(t)))
        }
        _ => {
            let dy: Vec<BigInt> =
                pool.pool_datum.assets.iter().map(|(_, r)| r * &lp_burned / total_lp).collect();

            if dy.iter().all(|q| !q.is_positive()) {
                return Err("withdraw pays out zero of every reserve".into());
            }

            Ok((lp_burned, dy, None))
        }
    }
}

/// Size and ExUnits of a built and evaluated scoop tx, the ExUnits summed over
/// its scripts and padded with `budget_padding`. (Ported from scooper-v2
/// PR #108, where the block-capacity bench shares it with the scooper.)
#[derive(Clone, Copy, Debug)]
pub struct ScoopTxCost {
    pub bytes: usize,
    pub mem: u64,
    pub steps: u64,
}

impl ScoopTxCost {
    pub fn new(
        tx_size: usize,
        eval: &crate::sundaev4::evaluator::EvalResult,
        exec: &ScooperExecution,
    ) -> Self {
        let total_mem: u64 = eval.budgets.iter().map(|(_, eu)| eu.mem).sum();
        let total_steps: u64 = eval.budgets.iter().map(|(_, eu)| eu.steps).sum();
        let (pad_num, pad_den) = exec.budget_padding;
        Self {
            bytes: tx_size,
            mem: total_mem * pad_num / pad_den,
            steps: total_steps * pad_num / pad_den,
        }
    }

    /// The most pools to give a route that touched `pools` pools and came to
    /// this cost in a scoop of its own, when that scoop was over a limit.
    ///
    /// Each pool adds its own spend and its share of the batch scripts, so a
    /// lone order's cost grows with its pool count. The count is scaled by
    /// the tightest of the three limits, and is always at least one pool
    /// fewer, so a retry never repeats the route that failed. One pool is
    /// the floor: a direct swap that is over a limit cannot be made smaller.
    pub fn pools_within(
        &self,
        pools: usize,
        max_mem: u64,
        max_steps: u64,
        max_bytes: usize,
    ) -> usize {
        let share = |limit: f64, used: f64| if used > 0.0 { limit / used } else { 1.0 };
        let tightest = share(max_mem as f64, self.mem as f64)
            .min(share(max_steps as f64, self.steps as f64))
            .min(share(max_bytes as f64, self.bytes as f64));
        let scaled = (pools as f64 * tightest).floor() as usize;
        scaled.min(pools.saturating_sub(1)).max(1)
    }

    /// `Fits` within the per-tx limits of `exec`, `Overbudget` otherwise.
    pub fn fitness(&self, exec: &ScooperExecution) -> Fitness {
        let fits = self.mem <= exec.max_tx_ex_mem
            && self.steps <= exec.max_tx_ex_steps
            && self.bytes <= exec.max_tx_size;
        if fits {
            Fitness::Fits
        } else {
            Fitness::Overbudget
        }
    }
}

/// Three-state result of testing whether a candidate accumulator produces a
/// viable tx. We never submit txs we can't evaluate, so eval failure is
/// treated as a hard bail — not a "fall back to worst-case budget" hint. See
/// the failure taxonomy in `Scooper::scoop`.
#[derive(Debug)]
pub enum Fitness {
    Fits,
    Overbudget,
    Bail(String),
}

/// Find the largest checkpoint (prefix of accumulated orders) that builds
/// and evaluates within limits, among `checkpoint_count` checkpoints:
/// checkpoint `i` has `i + 1` orders, `probe(i)` tests it.
///
/// The full batch is probed first (common case), then the smaller prefixes
/// by binary search. Outcome handling per probe:
/// - Fits        → best = this index; try larger
/// - Overbudget  → too many ex-units / too big; try smaller
/// - Bail        → a build/eval failure was introduced by some order. Rather
///   than abort the whole cycle (which lets one bad order wedge the queue for
///   everyone), treat it like Overbudget and search downward: this still
///   scoops the valid prefix and isolates the failing suffix. If even the
///   smallest (1-order) batch bails, the caller quarantines that order so it
///   stops blocking the queue.
///
/// Returns the largest fitting checkpoint, if any, and the reason of the
/// last `Bail` seen, if any.
pub fn largest_fitting_checkpoint(
    checkpoint_count: usize,
    mut probe: impl FnMut(usize) -> Fitness,
) -> (Option<usize>, Option<String>) {
    let mut best: Option<usize> = None;
    let mut last_bail: Option<String> = None;
    let Some(top) = checkpoint_count.checked_sub(1) else {
        return (best, last_bail);
    };
    match probe(top) {
        Fitness::Fits => best = Some(top),
        outcome => {
            if let Fitness::Bail(reason) = outcome {
                last_bail = Some(reason);
            }
            // Full batch failed — binary search the smaller prefixes,
            // treating Overbudget and Bail alike as "go smaller".
            if top > 0 {
                let (mut lo, mut hi) = (0usize, top - 1);
                while lo <= hi {
                    let mid = lo + (hi - lo) / 2;
                    match probe(mid) {
                        Fitness::Fits => {
                            best = Some(mid);
                            lo = mid + 1;
                        }
                        Fitness::Overbudget => {
                            if mid == 0 {
                                break;
                            }
                            hi = mid - 1;
                        }
                        Fitness::Bail(reason) => {
                            last_bail = Some(reason);
                            if mid == 0 {
                                break;
                            }
                            hi = mid - 1;
                        }
                    }
                }
            }
        }
    }
    (best, last_bail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cardano_types::{TransactionInput, Value};

    #[test]
    fn a_route_over_a_limit_gets_fewer_pools() {
        // musashi, 2026-12-10: a 10 ADA swap split over 9 pools came to
        // 16,864,313 mem against 16,500,000.
        let cost = ScoopTxCost {
            bytes: 12_427,
            mem: 16_864_313,
            steps: 6_610_734_621,
        };
        assert_eq!(cost.pools_within(9, 16_500_000, 10_000_000_000, 16_384), 8);
    }

    #[test]
    fn a_route_far_over_a_limit_gets_far_fewer_pools() {
        let cost = ScoopTxCost {
            bytes: 10_000,
            mem: 33_000_000,
            steps: 1,
        };
        assert_eq!(cost.pools_within(8, 16_500_000, 10_000_000_000, 16_384), 4);
    }

    #[test]
    fn a_retry_always_takes_a_pool_off_and_keeps_one() {
        // Within every limit by the numbers (the padding pushed it over):
        // still one fewer.
        let cost = ScoopTxCost {
            bytes: 1,
            mem: 1,
            steps: 1,
        };
        assert_eq!(cost.pools_within(3, 16_500_000, 10_000_000_000, 16_384), 2);
        assert_eq!(cost.pools_within(1, 16_500_000, 10_000_000_000, 16_384), 1);
    }
    use crate::multisig::Multisig;

    fn ada() -> AssetClass {
        AssetClass {
            policy: vec![],
            token: vec![],
        }
    }

    fn token_a() -> AssetClass {
        AssetClass {
            policy: vec![0x01],
            token: vec![0x02],
        }
    }

    fn make_pool(ada_reserve: i64, token_reserve: i64) -> Arc<SundaeV4Pool> {
        let mut value = Value::default();
        value.insert(&ada(), BigInt::from(ada_reserve));
        value.insert(&token_a(), BigInt::from(token_reserve));

        Arc::new(SundaeV4Pool {
            input: TransactionInput::new([0xaa; 32].into(), 0),
            address: Vec::new(),
            value,
            pool_datum: PoolDatum {
                assets: vec![
                    (ada(), BigInt::from(ada_reserve)),
                    (token_a(), BigInt::from(token_reserve)),
                ],
                total_lp: BigInt::from(1_000_000),
                circulating_lp: BigInt::from(500_000),
                preminted_lp: BigInt::from(500_000),
                identifier: Ident::new(&[0xde, 0xad]),
                actions: vec![],
                module_state: vec![],
                min_surplus: BigInt::from(0),
                extension: crate::sundaev4::types::plutus_void(),
            },
            pool_type: PoolType::ConstantProduct {
                fee: Rational {
                    num: BigInt::from(3),
                    den: BigInt::from(1000),
                },
            },
            slot: 100,
            fee_split_config: None,
        })
    }

    fn make_buy_order(ada_amount: i64, min_token: i64, slot: u64) -> Arc<SundaeV4Order> {
        // ADA buy order: offering (ada_amount - 2M) ADA, want token_a
        let offer_amount = ada_amount - 2_000_000; // subtract min UTxO
        let mut value = Value::default();
        value.insert(&ada(), BigInt::from(ada_amount));

        Arc::new(SundaeV4Order::test_swap_order(
            TransactionInput::new([slot as u8; 32].into(), 0),
            value,
            Multisig::Signature(vec![0xaa; 28]),
            Destination::SelfDestination,
            (ada(), BigInt::from(offer_amount)),
            (token_a(), BigInt::from(min_token)),
            BigInt::from(1_500_000i64),
            slot,
        ))
    }

    fn make_sell_order(token_amount: i64, min_ada: i64, slot: u64) -> Arc<SundaeV4Order> {
        let mut value = Value::default();
        value.insert(&ada(), BigInt::from(2_000_000i64)); // min UTxO
        value.insert(&token_a(), BigInt::from(token_amount));

        Arc::new(SundaeV4Order::test_swap_order(
            TransactionInput::new([slot as u8; 32].into(), 0),
            value,
            Multisig::Signature(vec![0xaa; 28]),
            Destination::SelfDestination,
            (token_a(), BigInt::from(token_amount)),
            (ada(), BigInt::from(min_ada)),
            BigInt::from(1_500_000i64),
            slot,
        ))
    }

    #[test]
    fn test_single_order_batch() {
        let pool = make_pool(1_000_000_000, 1_000_000_000);
        let orders = vec![make_buy_order(10_000_000, 1, 1)];

        let batch = assemble_batch(&pool, &orders, (3, 1000), (1, 2), &BatchLimits::default());
        assert!(batch.is_some());
        let batch = batch.unwrap();
        assert_eq!(batch.swaps.len(), 1);
        assert!(batch.swaps[0].dy.is_positive());
    }

    #[test]
    fn test_multiple_orders_same_direction() {
        let pool = make_pool(1_000_000_000, 1_000_000_000);
        let orders = vec![
            make_buy_order(10_000_000, 1, 1),
            make_buy_order(20_000_000, 1, 2),
            make_buy_order(5_000_000, 1, 3),
        ];

        let batch = assemble_batch(&pool, &orders, (3, 1000), (1, 2), &BatchLimits::default());
        assert!(batch.is_some());
        let batch = batch.unwrap();
        assert_eq!(batch.swaps.len(), 3);
    }

    #[test]
    fn test_opposing_directions() {
        let pool = make_pool(1_000_000_000, 1_000_000_000);
        let orders = vec![
            make_buy_order(10_000_000, 1, 1),
            make_sell_order(5_000_000, 1, 2),
        ];

        let batch = assemble_batch(&pool, &orders, (3, 1000), (1, 2), &BatchLimits::default());
        assert!(batch.is_some());
        let batch = batch.unwrap();
        assert_eq!(batch.swaps.len(), 2);
    }

    #[test]
    fn test_min_received_filters_order() {
        let pool = make_pool(1_000_000_000, 1_000_000_000);
        // Order wants way more tokens than the swap would produce
        let orders = vec![make_buy_order(10_000_000, 999_999_999, 1)];

        let batch = assemble_batch(&pool, &orders, (3, 1000), (1, 2), &BatchLimits::default());
        assert!(batch.is_none());
    }

    #[test]
    fn test_max_orders_limit() {
        let pool = make_pool(1_000_000_000, 1_000_000_000);
        let orders: Vec<_> = (1..=20u64).map(|i| make_buy_order(10_000_000, 1, i)).collect();

        let limits = BatchLimits { max_orders: 5 };
        let batch = assemble_batch(&pool, &orders, (3, 1000), (1, 2), &limits);
        assert!(batch.is_some());
        assert_eq!(batch.unwrap().swaps.len(), 5);
    }

    #[test]
    fn test_empty_candidates() {
        let pool = make_pool(1_000_000, 1_000_000);
        let batch = assemble_batch(&pool, &[], (3, 1000), (1, 2), &BatchLimits::default());
        assert!(batch.is_none());
    }

    fn token_b() -> AssetClass {
        AssetClass {
            policy: vec![0x03],
            token: vec![0x04],
        }
    }

    fn token_c() -> AssetClass {
        AssetClass {
            policy: vec![0x05],
            token: vec![0x06],
        }
    }

    fn make_pool_3asset(
        ada_reserve: i64,
        token_a_reserve: i64,
        token_b_reserve: i64,
    ) -> Arc<SundaeV4Pool> {
        let mut value = Value::default();
        value.insert(&ada(), BigInt::from(ada_reserve));
        value.insert(&token_a(), BigInt::from(token_a_reserve));
        value.insert(&token_b(), BigInt::from(token_b_reserve));

        Arc::new(SundaeV4Pool {
            input: TransactionInput::new([0xbb; 32].into(), 0),
            address: Vec::new(),
            value,
            pool_datum: PoolDatum {
                assets: vec![
                    (ada(), BigInt::from(ada_reserve)),
                    (token_a(), BigInt::from(token_a_reserve)),
                    (token_b(), BigInt::from(token_b_reserve)),
                ],
                total_lp: BigInt::from(1_000_000),
                circulating_lp: BigInt::from(500_000),
                preminted_lp: BigInt::from(500_000),
                identifier: Ident::new(&[0xbe, 0xef]),
                actions: vec![],
                module_state: vec![],
                min_surplus: BigInt::from(0),
                extension: crate::sundaev4::types::plutus_void(),
            },
            pool_type: PoolType::ConstantProduct {
                fee: Rational {
                    num: BigInt::from(3),
                    den: BigInt::from(1000),
                },
            },
            slot: 100,
            fee_split_config: None,
        })
    }

    fn make_pool_4asset(r0: i64, r1: i64, r2: i64, r3: i64) -> Arc<SundaeV4Pool> {
        let mut value = Value::default();
        value.insert(&ada(), BigInt::from(r0));
        value.insert(&token_a(), BigInt::from(r1));
        value.insert(&token_b(), BigInt::from(r2));
        value.insert(&token_c(), BigInt::from(r3));

        Arc::new(SundaeV4Pool {
            input: TransactionInput::new([0xcc; 32].into(), 0),
            address: Vec::new(),
            value,
            pool_datum: PoolDatum {
                assets: vec![
                    (ada(), BigInt::from(r0)),
                    (token_a(), BigInt::from(r1)),
                    (token_b(), BigInt::from(r2)),
                    (token_c(), BigInt::from(r3)),
                ],
                total_lp: BigInt::from(1_000_000),
                circulating_lp: BigInt::from(500_000),
                preminted_lp: BigInt::from(500_000),
                identifier: Ident::new(&[0xca, 0xfe]),
                actions: vec![],
                module_state: vec![],
                min_surplus: BigInt::from(0),
                extension: crate::sundaev4::types::plutus_void(),
            },
            pool_type: PoolType::ConstantProduct {
                fee: Rational {
                    num: BigInt::from(3),
                    den: BigInt::from(1000),
                },
            },
            slot: 100,
            fee_split_config: None,
        })
    }

    /// Make an order swapping between arbitrary assets
    fn make_order(
        offer_asset: AssetClass,
        offer_amount: i64,
        ask_asset: AssetClass,
        min_ask: i64,
        slot: u64,
    ) -> Arc<SundaeV4Order> {
        let mut value = Value::default();
        value.insert(&ada(), BigInt::from(2_000_000i64));
        value.insert(&offer_asset, BigInt::from(offer_amount));

        Arc::new(SundaeV4Order::test_swap_order(
            TransactionInput::new([slot as u8; 32].into(), 0),
            value,
            Multisig::Signature(vec![0xaa; 28]),
            Destination::SelfDestination,
            (offer_asset, BigInt::from(offer_amount)),
            (ask_asset, BigInt::from(min_ask)),
            BigInt::from(1_500_000i64),
            slot,
        ))
    }

    #[test]
    fn test_detect_swap_direction_3asset() {
        let pool = make_pool_3asset(1_000_000, 1_000_000, 1_000_000);
        // ADA→token_b: input_idx=0, output_idx=2
        let order = make_order(ada(), 10_000, token_b(), 1, 1);
        let dir = detect_swap_direction(&order, &pool.pool_datum.assets);
        assert_eq!(dir, Some((0, 2)));

        // token_a→token_b: input_idx=1, output_idx=2
        let order2 = make_order(token_a(), 5_000, token_b(), 1, 2);
        let dir2 = detect_swap_direction(&order2, &pool.pool_datum.assets);
        assert_eq!(dir2, Some((1, 2)));
    }

    #[test]
    fn test_detect_swap_direction_4asset() {
        let pool = make_pool_4asset(1_000_000, 1_000_000, 1_000_000, 1_000_000);
        // token_b→token_c: input_idx=2, output_idx=3
        let order = make_order(token_b(), 5_000, token_c(), 1, 1);
        let dir = detect_swap_direction(&order, &pool.pool_datum.assets);
        assert_eq!(dir, Some((2, 3)));
    }

    #[test]
    fn test_batch_assembly_3asset_cp() {
        let pool = make_pool_3asset(1_000_000_000, 1_000_000_000, 1_000_000_000);
        // Swap ADA→token_b (indices 0→2, skipping asset 1)
        let orders = vec![make_order(ada(), 10_000_000, token_b(), 1, 1)];
        let batch = assemble_batch(&pool, &orders, (3, 1000), (1, 2), &BatchLimits::default());
        assert!(batch.is_some());
        let batch = batch.unwrap();
        assert_eq!(batch.swaps.len(), 1);
        assert_eq!(batch.swaps[0].input_idx, 0);
        assert_eq!(batch.swaps[0].output_idx, 2);
        assert!(batch.swaps[0].dy.is_positive());
        // Final assets: asset[1] unchanged
        assert_eq!(batch.final_assets[1].1, BigInt::from(1_000_000_000i64));
    }

    #[test]
    fn test_batch_assembly_4asset_cp_mixed() {
        let pool = make_pool_4asset(1_000_000_000, 1_000_000_000, 1_000_000_000, 1_000_000_000);
        // Two orders using different pairs within the same 4-asset pool
        let orders = vec![
            make_order(ada(), 5_000_000, token_a(), 1, 1), // 0→1
            make_order(token_b(), 5_000_000, token_c(), 1, 2), // 2→3
        ];
        let batch = assemble_batch(&pool, &orders, (3, 1000), (1, 2), &BatchLimits::default());
        assert!(batch.is_some());
        let batch = batch.unwrap();
        assert_eq!(batch.swaps.len(), 2);
        assert_eq!(batch.swaps[0].input_idx, 0);
        assert_eq!(batch.swaps[0].output_idx, 1);
        assert_eq!(batch.swaps[1].input_idx, 2);
        assert_eq!(batch.swaps[1].output_idx, 3);
    }

    #[test]
    fn test_group_orders_by_pool() {
        let pool = make_pool(1_000_000_000, 1_000_000_000);
        let ident = pool.pool_datum.identifier.clone();
        let mut pools = BTreeMap::new();
        pools.insert(ident.clone(), pool);

        let orders = vec![
            make_buy_order(10_000_000, 1, 1),
            make_sell_order(5_000_000, 1, 2),
        ];

        let groups = group_orders_by_pool(&orders, &pools);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[&ident].len(), 2);
    }

    /// A withdraw whose min_received carries a zero can never be scooped: the
    /// basic-order constraint requires every minimum to be positive. The
    /// scooper refuses it up front, by name, instead of building a scoop that
    /// fails evaluation and quarantining the order as its own bug (preview,
    /// 2026-11-07, a three-asset withdraw with three zero minimums).
    #[test]
    fn withdraw_with_a_zero_minimum_is_refused_by_name() {
        let pool = make_pool(1_000_000, 1_000_000);
        let mut value = Value::default();
        value.insert(&ada(), BigInt::from(2_000_000i64));
        value.insert(&token_a(), BigInt::from(100));
        let mut order = SundaeV4Order::test_swap_order(
            TransactionInput::new([7u8; 32].into(), 0),
            value,
            Multisig::Signature(vec![0xaa; 28]),
            Destination::SelfDestination,
            (token_a(), BigInt::from(100)),
            (ada(), BigInt::from(1)),
            BigInt::from(1_500_000i64),
            7,
        );
        order.constraint = Constraint::Withdraw {
            offered: vec![(token_a(), BigInt::from(100))],
            min_received: vec![(ada(), BigInt::from(0)), (token_a(), BigInt::from(5))],
        };
        let err = match resolve_proportional_withdraw(&pool, &Arc::new(order)) {
            Err(e) => e,
            Ok(_) => panic!("a zero minimum must be refused"),
        };
        assert!(
            err.contains("requires every minimum to be positive"),
            "{err}"
        );
        assert!(err.contains("cancel"), "{err}");
    }
    /// A withdraw whose payout of one asset is below that asset's minimum is
    /// refused by name. The pool here holds 1 unit of ADA, as a CL pool at
    /// its ladder edge does, so a withdraw of 10% of the LP pays 0 ADA.
    #[test]
    fn withdraw_that_pays_less_than_a_minimum_is_refused_by_name() {
        let pool = make_pool(1, 1_000_000);
        let lp = AssetClass {
            policy: vec![0xcc; 28],
            token: vec![0x00, 0x14, 0xdf, 0x10, 0xde, 0xad],
        };
        let burn = &pool.pool_datum.total_lp / BigInt::from(10);
        let order_with = |min_received: Vec<(AssetClass, BigInt)>| {
            let mut value = Value::default();
            value.insert(&ada(), BigInt::from(2_000_000i64));
            value.insert(&lp, burn.clone());
            let mut order = SundaeV4Order::test_swap_order(
                TransactionInput::new([8u8; 32].into(), 0),
                value,
                Multisig::Signature(vec![0xaa; 28]),
                Destination::SelfDestination,
                (lp.clone(), burn.clone()),
                (ada(), BigInt::from(1)),
                BigInt::from(1_500_000i64),
                7,
            );
            order.constraint = Constraint::Withdraw {
                offered: vec![(lp.clone(), burn.clone())],
                min_received,
            };
            Arc::new(order)
        };
        let both = order_with(vec![(ada(), BigInt::from(1)), (token_a(), BigInt::from(1))]);
        let err = match resolve_proportional_withdraw(&pool, &both) {
            Err(e) => e,
            Ok(_) => panic!("a payout below a minimum must be refused"),
        };
        assert!(err.contains("withdraw pays 0 of"), "{err}");
        assert!(err.contains("below the order's minimum 1"), "{err}");

        // The same order with a minimum only on the asset the pool can pay.
        let one = order_with(vec![(token_a(), BigInt::from(1))]);
        assert!(resolve_proportional_withdraw(&pool, &one).is_ok());
    }
    /// A swap order whose min_received list is empty. Nothing checks the
    /// list when an order is created, so such an order can be on chain. The
    /// scooper used to read the first entry with `expect`, and one such
    /// order stopped the preview scooper at every start from 2026-11-21
    /// (order 84df706e…#9). The accessor now returns `None`, and each path
    /// refuses the order by name.
    #[test]
    fn swap_with_an_empty_min_received_is_refused_by_name() {
        let pool = make_pool(1_000_000, 1_000_000);
        let mut value = Value::default();
        value.insert(&ada(), BigInt::from(6_000_000i64));
        let mut order = SundaeV4Order::test_swap_order(
            TransactionInput::new([9u8; 32].into(), 9),
            value,
            Multisig::Signature(vec![0xaa; 28]),
            Destination::SelfDestination,
            (ada(), BigInt::from(2_000_000i64)),
            (token_a(), BigInt::from(1)),
            BigInt::from(1_500_000i64),
            7,
        );
        let Constraint::Swap { min_received, .. } = &mut order.constraint else {
            panic!("test_swap_order builds a swap");
        };
        min_received.clear();
        assert!(order.swap_min_received().is_none());
        let order = Arc::new(order);
        for result in [
            try_execute_order(
                &order,
                &pool.pool_datum.assets,
                &pool.pool_datum.total_lp,
                &pool.pool_type,
            ),
            check_order_executability(
                &order,
                &pool.pool_datum.assets,
                &pool.pool_datum.total_lp,
                &pool.pool_type,
            ),
        ] {
            let err = match result {
                Err(e) => e,
                Ok(_) => panic!("an empty min_received must be refused"),
            };
            assert!(err.contains("min_received list is empty"), "{err}");
            assert!(err.contains("cancel"), "{err}");
        }
    }

    /// The datum of preview order 84df706e…#9 decodes to that order: a
    /// basic-order swap of 2 ADA with no minimum.
    #[test]
    fn the_preview_order_with_no_minimum_decodes_to_an_empty_list() {
        use plutus_parser::AsPlutus;
        let cbor = hex::decode(
            include_str!("../../test/fixtures/preview-order-empty-min-received-84df706e-9.hex")
                .trim(),
        )
        .unwrap();
        let data: pallas_primitives::PlutusData = minicbor::decode(&cbor).unwrap();
        let datum = crate::sundaev4::OrderDatum::from_plutus(data).unwrap();
        let hashes = crate::sundaev4::ConstraintHashes {
            basic: vec![
                hex::decode("4859acf5f46a50f383d16323a3c7eacf502ba732aa8874a7d3b7783e").unwrap(),
            ],
            ..Default::default()
        };
        match crate::sundaev4::decode_order_constraint(&datum, &hashes).unwrap() {
            Constraint::Swap {
                remaining_offered,
                min_received,
                ..
            } => {
                assert_eq!(remaining_offered, BigInt::from(2_000_000i64));
                assert!(min_received.is_empty());
            }
            other => panic!("expected a swap, got {other:?}"),
        }
    }
}
