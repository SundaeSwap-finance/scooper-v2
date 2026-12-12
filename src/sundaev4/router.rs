//! Auto-router: finds optimal multi-hop and split routes through the pool graph.
//!
//! Port of `sundae-v4/test/emulator/src/router.ts`.
//! Supports CP and CS pools. Pure module (no IO) — all functions work on
//! immutable data.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use num_traits::Signed;

use crate::bigint::BigInt;
use crate::cardano_types::AssetClass;
use crate::sundaev3::Ident;
use crate::sundaev4::swap_math;
use crate::sundaev4::types::SundaeV4Pool;

// ─── Types ───────────────────────────────────────────────────────────────────

/// Pool-type-specific parameters for the router.
// The banded variant is large; boxing it would change every construction
// site for no measured gain, so the size difference is accepted.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum PoolViewType {
    ConstantProduct,
    /// Off-protocol conversion edge (Butane ADAb mint, staking wrappers, …):
    /// a linear rate with no price impact — `out = in_eff·num/den`, where
    /// in_eff applies the edge's input-side fee via `fee_num/fee_den`.
    /// `reserve_out` on the view carries the edge's remaining output depth
    /// (u64::MAX-scale sentinel when unlimited); `reserve_in` is unused.
    Conversion {
        rate_num: BigInt,
        rate_den: BigInt,
        /// Config key of the edge ("butane:ADAb:mint") — identifies the
        /// mechanism for plan materialization and logging.
        key: String,
    },
    ConstantSum {
        /// Price of the input asset in this direction.
        price_in: BigInt,
        /// Price of the output asset in this direction.
        price_out: BigInt,
    },
    /// Curve-style stableswap, direction-oriented: `rate_in` / `rate_out`
    /// are the config rates of the view's in / out asset. `d` is the sum
    /// invariant for the view's reserves at those rates, computed once at
    /// graph build so the split solver's many probes skip one Newton each.
    StableSwap {
        amp: BigInt,
        rate_in: BigInt,
        rate_out: BigInt,
        d: BigInt,
    },
    /// One band of a banded concentrated-liquidity ladder, direction-
    /// oriented. The view's `reserve_in` / `reserve_out` are the band's
    /// RESIDUAL reserves (what the active band itself holds), its
    /// `fee_num/fee_den` the band's fee for this direction, and `band`
    /// carries the band's edges, liquidity and curve. A step that would pay
    /// out more than the residual leaves the band, which is a second
    /// transcript step this scooper does not build, so `reserve_out` is the
    /// edge's hard capacity.
    Banded {
        is_a_input: bool,
        /// The active band at the pool's current reserves: the cheap path
        /// for inputs the band can absorb.
        band: crate::sundaev4::banded_math::BandView,
        /// The whole ladder, for inputs that cross band edges.
        ladder: std::sync::Arc<BandedLadder>,
    },
}

/// The state after each input amount, keyed by (direction, input). Only the
/// ladder-walk reference (`output_walked`, tests) reads it.
#[cfg(test)]
type AfterCache = std::sync::Mutex<
    std::collections::BTreeMap<
        (bool, BigInt),
        Option<(BigInt, BigInt, crate::sundaev4::banded_math::BandView)>,
    >,
>;

/// A banded pool's ladder and reserves, enough to plan multi-band swaps.
/// Caches what the route search asks for repeatedly: the ladder capacity per
/// direction and the state after each input amount.
#[derive(Debug)]
pub struct BandedLadder {
    pub cfg: crate::sundaev4::types::BandedCLConfig,
    pub a: BigInt,
    pub b: BigInt,
    pub witness: crate::sundaev4::banded_math::Witness,
    capacity: [std::sync::OnceLock<BigInt>; 2],
    #[cfg(test)]
    after: AfterCache,
    fill: [std::sync::OnceLock<Vec<FillStep>>; 2],
}

/// One band of a pool's fill curve: what it costs to walk through it.
///
/// The lambda bisection in `optimize_split` used to rediscover this on
/// every iteration — 200 iterations x pools x bands calls to `view_after`,
/// each doing ladder math in bignums, with a cache keyed on the exact `dx`
/// that the bisection never probes twice. Measured on 12-band ladders:
/// 38.7ms for 4 pools, 809ms for 31, 1307ms for 48 — superlinear past
/// about 16 pools. Preview reached 31 banded pools and the scooper pegged
/// a core at 100%, dispatching one order every 16-63 seconds and starving
/// its own metrics listener.
///
/// The sequence of bands a fill walks through does NOT depend on lambda.
/// Lambda only decides where the walk STOPS. So the walk is done once per
/// pool per direction and shared through the `Arc<BandedLadder>` across
/// every order in the cycle.
#[derive(Debug, Clone)]
pub struct FillStep {
    /// The band's view at the point the fill reaches it.
    pub view: crate::sundaev4::banded_math::BandView,
    /// Input that fills this band completely.
    pub cap: BigInt,
    /// Marginal out-per-in at the band's OPENING: the best price it offers.
    /// A lambda above this takes nothing from the band.
    pub marginal_open: BigInt,
    /// Marginal once the band is full: its worst price. A lambda at or
    /// below this fills the band completely, with no partial solve.
    pub marginal_full: BigInt,
    /// Input the fill has taken before it reaches this band.
    pub before_in: BigInt,
    /// Output the fill has paid before it reaches this band.
    pub before_out: BigInt,
}

impl BandedLadder {
    pub fn new(
        cfg: crate::sundaev4::types::BandedCLConfig,
        a: BigInt,
        b: BigInt,
        witness: crate::sundaev4::banded_math::Witness,
    ) -> Self {
        Self {
            cfg,
            a,
            b,
            witness,
            capacity: [std::sync::OnceLock::new(), std::sync::OnceLock::new()],
            #[cfg(test)]
            after: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            fill: [std::sync::OnceLock::new(), std::sync::OnceLock::new()],
        }
    }

    /// The fill curve for one direction, built once and shared.
    ///
    /// Walks the ladder from the pool's current state, filling each band
    /// completely, and records what the band costs and what it is worth.
    /// `allocations_for_lambda` then answers any lambda from this table
    /// with comparisons and AT MOST ONE partial-band solve, instead of
    /// re-walking the ladder.
    pub fn fill_curve(&self, is_a_input: bool) -> &[FillStep] {
        self.fill[usize::from(is_a_input)].get_or_init(|| {
            let t0 = std::time::Instant::now();
            let out = self.build_fill_curve(is_a_input);
            bump(&ROUTER_PROFILE.fill_curve_builds, 1);
            bump(
                &ROUTER_PROFILE.fill_curve_ns,
                t0.elapsed().as_nanos() as u64,
            );
            if out.is_empty() {
                bump(&ROUTER_PROFILE.fill_curve_empty, 1);
            }
            out
        })
    }

    /// Walk the ladder band by band from the pool's state, one witness
    /// search per band seeded from the previous band's witness — the walk
    /// `ladder_capacity_from` makes. The first version asked `view_after`
    /// for the state after each cumulative cap, which re-walked the ladder
    /// from the start for every band: O(bands^2) witness searches, 167 ms
    /// per curve on preview, and 85% of all routing time once every order
    /// in a cycle saw the previous order's predicted pool states.
    fn build_fill_curve(&self, is_a_input: bool) -> Vec<FillStep> {
        use crate::sundaev4::banded_math as bm;
        let mut out: Vec<FillStep> = Vec::new();
        let cfg = &self.cfg;
        let n = cfg.bands.len();
        let w = if bm::is_witness(cfg, &self.a, &self.b, &self.witness.x, self.witness.k) {
            self.witness.clone()
        } else {
            match bm::find_witness(cfg, &self.a, &self.b) {
                Some(w) => w,
                None => return out,
            }
        };
        let (mut ca, mut cb) = (self.a.clone(), self.b.clone());
        let mut prefer = Some(w.k);
        let mut hint = w.x.clone();
        let mut known = Some(w);
        let mut cum = BigInt::from(0);
        let mut cum_out = BigInt::from(0);
        // One pass per band at most: a fill cannot re-enter a band it has
        // already emptied.
        for _ in 0..(2 * n + 2) {
            let Some(wk) = known.take().or_else(|| {
                prefer
                    .and_then(|k| bm::find_witness_in_band_from(cfg, &ca, &cb, k, 400, Some(&hint)))
                    .or_else(|| bm::find_witness(cfg, &ca, &cb))
            }) else {
                break;
            };
            hint = wk.x.clone();
            let Ok(view) = bm::band_view(cfg, &ca, &cb, &wk) else {
                break;
            };
            let cap = bm::max_dx_in_band(&view, is_a_input);
            let dy = if cap.is_positive() {
                bm::band_output(&view, is_a_input, &cap)
            } else {
                BigInt::from(0)
            };
            if cap.is_positive() && dy.is_positive() {
                out.push(FillStep {
                    marginal_open: banded_marginal(&view, is_a_input, &BigInt::from(0)),
                    marginal_full: banded_marginal(&view, is_a_input, &cap),
                    cap: cap.clone(),
                    view,
                    before_in: cum.clone(),
                    before_out: cum_out.clone(),
                });
                cum = &cum + &cap;
                cum_out = &cum_out + &dy;
                if is_a_input {
                    ca = &ca + &cap;
                    cb = &cb - &dy;
                } else {
                    cb = &cb + &cap;
                    ca = &ca - &dy;
                }
            }
            let Some(k_next) = bm::next_band(wk.k, is_a_input, n) else {
                break;
            };
            if !dy.is_positive() && prefer == Some(k_next) {
                break;
            }
            prefer = Some(k_next);
        }
        out
    }

    pub fn capacity(&self, is_a_input: bool) -> BigInt {
        self.capacity[usize::from(is_a_input)]
            .get_or_init(|| {
                crate::sundaev4::banded_math::ladder_capacity_from(
                    &self.cfg,
                    &self.a,
                    &self.b,
                    is_a_input,
                    Some(&self.witness),
                )
            })
            .clone()
    }

    /// Total output for `dx`, crossing bands as needed; zero when the ladder
    /// cannot absorb it.
    ///
    /// Read off the fill curve: the bands the fill passes through are
    /// known, so the answer is the output of the full bands before `dx`
    /// lands plus one in-band price. `output_walked` walks the ladder for
    /// the same answer; the split bisection asks this at ~80 distinct
    /// inputs per pool, so the walk was most of a split's cost.
    pub fn output(&self, is_a_input: bool, dx: &BigInt) -> BigInt {
        if !dx.is_positive() {
            return BigInt::from(0);
        }
        for step in self.fill_curve(is_a_input) {
            let end = &step.before_in + &step.cap;
            if dx <= &end {
                let within = dx - &step.before_in;
                let dy = crate::sundaev4::banded_math::band_output(&step.view, is_a_input, &within);
                // A remainder that pays nothing in its band fails the step
                // planner (it carries the remainder on and no later band
                // pays for it either), so the ladder cannot absorb `dx`.
                if within.is_positive() && !dy.is_positive() {
                    return BigInt::from(0);
                }
                return &step.before_out + &dy;
            }
        }
        BigInt::from(0)
    }

    /// `output`, by walking the ladder. Kept as the reference for the test
    /// that holds the fill curve to it.
    #[cfg(test)]
    pub fn output_walked(&self, is_a_input: bool, dx: &BigInt) -> BigInt {
        match self.view_after(is_a_input, dx) {
            Some((na, nb, _)) => {
                if is_a_input {
                    &self.b - &nb
                } else {
                    &self.a - &na
                }
            }
            None => BigInt::from(0),
        }
    }

    #[cfg(test)]
    pub fn view_after(
        &self,
        is_a_input: bool,
        dx: &BigInt,
    ) -> Option<(BigInt, BigInt, crate::sundaev4::banded_math::BandView)> {
        let key = (is_a_input, dx.clone());
        if let Some(v) = self.after.lock().unwrap().get(&key) {
            return v.clone();
        }
        let v = crate::sundaev4::banded_math::view_after_from(
            &self.cfg,
            &self.a,
            &self.b,
            is_a_input,
            dx,
            Some(&self.witness),
        );
        let mut m = self.after.lock().unwrap();
        if m.len() > 4096 {
            m.clear();
        }
        m.insert(key, v.clone());
        v
    }
}

/// Marginal output per unit input (scaled by `scale()`) on one band view
/// after `raw_allocated` has already gone in, with that band's own fee.
fn banded_marginal(
    band: &crate::sundaev4::banded_math::BandView,
    is_a_input: bool,
    raw_allocated: &BigInt,
) -> BigInt {
    let fee = crate::sundaev4::banded_math::fee_for(band, is_a_input);
    let fee_num = fee.num.clone();
    let fee_den = fee.den.clone();
    let fee_mult = &fee_den - &fee_num;
    let (spa_num, spa_den) = (&band.lo.num, &band.lo.den);
    let (spb_num, spb_den) = (&band.hi.num, &band.hi.den);
    if band.curve != 0 {
        let (pn, pd) = (spa_num * spb_num, spa_den * spb_den);
        return if is_a_input {
            &fee_mult * &pn * &scale() / &(&fee_den * &pd)
        } else {
            &fee_mult * &pd * &scale() / &(&fee_den * &pn)
        };
    }
    let va0 = &(&band.ra * spb_num) + &(&band.l * spb_den);
    let vb0 = &(&band.rb * spa_den) + &(&band.l * spa_num);
    let dx_eff = raw_allocated - &crate::sundaev4::banded_math::band_fee(raw_allocated, fee);
    if is_a_input {
        let va = &va0 + &(&dx_eff * spb_num);
        let denom = &fee_den * spa_den * &va * &va;
        if !denom.is_positive() {
            return BigInt::from(0);
        }
        &fee_mult * &vb0 * &va0 * spb_num * &scale() / &denom
    } else {
        let vb = &vb0 + &(&dx_eff * spa_den);
        let denom = &fee_den * spb_num * &vb * &vb;
        if !denom.is_positive() {
            return BigInt::from(0);
        }
        &fee_mult * &va0 * &vb0 * spa_den * &scale() / &denom
    }
}

/// The input one band view takes before its marginal falls to `lambda`,
/// capped at what the band can pay. Zero when the band's opening marginal
/// is already below `lambda`.
///
/// `cap` is the band's `max_dx_in_band`, passed in because it is a
/// bisection on `band_output` and the fill curve already holds it.
fn banded_alloc_in_band(
    band: &crate::sundaev4::banded_math::BandView,
    is_a_input: bool,
    lambda: &BigInt,
    cap: BigInt,
) -> (BigInt, BigInt) {
    let fee = crate::sundaev4::banded_math::fee_for(band, is_a_input);
    let fee_num = fee.num.clone();
    let fee_den = fee.den.clone();
    let fee_mult = &fee_den - &fee_num;
    let sc = scale();
    let (spa_num, spa_den) = (&band.lo.num, &band.lo.den);
    let (spb_num, spb_den) = (&band.hi.num, &band.hi.den);
    if band.curve != 0 {
        let (pn, pd) = (spa_num * spb_num, spa_den * spb_den);
        let marginal = if is_a_input {
            &fee_mult * &pn * &sc / &(&fee_den * &pd)
        } else {
            &fee_mult * &pd * &sc / &(&fee_den * &pn)
        };
        return if lambda <= &marginal {
            (cap.clone(), cap)
        } else {
            (BigInt::from(0), cap)
        };
    }
    let va0 = &(&band.ra * spb_num) + &(&band.l * spb_den);
    let vb0 = &(&band.rb * spa_den) + &(&band.l * spa_num);
    let (numerator, denom, v0, sp_input) = if is_a_input {
        (
            &fee_mult * &vb0 * &va0 * spb_num * &sc,
            &fee_den * spa_den * lambda,
            &va0,
            spb_num,
        )
    } else {
        (
            &fee_mult * &va0 * &vb0 * spa_den * &sc,
            &fee_den * spb_num * lambda,
            &vb0,
            spa_den,
        )
    };
    if !denom.is_positive() || !sp_input.is_positive() {
        return (BigInt::from(0), cap);
    }
    let v_target = swap_math::isqrt(&(&numerator / &denom));
    let dv_eff = &v_target - v0;
    if !dv_eff.is_positive() {
        return (BigInt::from(0), cap);
    }
    let dx_eff = &dv_eff / sp_input;
    if !dx_eff.is_positive() {
        return (BigInt::from(0), cap);
    }
    let raw = &dx_eff * &fee_den / &fee_mult;
    if raw > cap {
        (cap.clone(), cap)
    } else {
        (raw, cap)
    }
}

/// The stableswap swap for a view: `dx` of the in asset against the out
/// asset at the view's reserves. `None` when the module would refuse the
/// step (no output, or a self-check failure).
fn ss_view_swap(pool: &PoolView, dx: &BigInt) -> Option<crate::sundaev4::ss_math::SsSwapResult> {
    let PoolViewType::StableSwap {
        amp,
        rate_in,
        rate_out,
        d,
    } = &pool.view_type
    else {
        return None;
    };
    let p = crate::sundaev4::ss_math::SsParams {
        amp: amp.clone(),
        fee: crate::sundaev4::types::Rational {
            num: BigInt::from(pool.fee_num),
            den: BigInt::from(pool.fee_den),
        },
        rates: vec![rate_in.clone(), rate_out.clone()],
    };
    let reserves = [pool.reserve_in.clone(), pool.reserve_out.clone()];
    // total_lp only feeds the step's fee budget, which the router does not read.
    crate::sundaev4::ss_math::swap_step(&p, &reserves, &BigInt::from(0), 0, dx, Some(d)).ok()
}

/// Lightweight pool view for the router (direction-aware).
#[derive(Clone, Debug)]
pub struct PoolView {
    pub ident: Ident,
    pub reserve_in: BigInt,
    pub reserve_out: BigInt,
    pub fee_num: u64,
    pub fee_den: u64,
    pub view_type: PoolViewType,
}

/// A single pool's contribution to a split.
#[derive(Clone, Debug)]
pub struct SplitEntry {
    pub pool: PoolView,
    pub input_amount: BigInt,
    pub output_amount: BigInt,
}

/// Result of a single hop (one token pair, possibly split across pools).
#[derive(Clone, Debug)]
pub struct HopResult {
    pub input_token: AssetClass,
    pub output_token: AssetClass,
    pub splits: Vec<SplitEntry>,
    pub total_output: BigInt,
}

/// Per-order routing limits derived from the order's budget and the scooper's
/// `cost_per_pool_lovelace` / `cost_per_step_lovelace` config. Used to cap how
/// much fan-out an order can buy with its scooper fee: low-budget orders get
/// shorter paths and fewer splits; high-budget orders can take the maximally
/// optimal route.
#[derive(Clone, Copy, Debug, Default)]
pub struct RoutingLimits {
    /// Max distinct pools the route may touch. `usize::MAX` = unlimited.
    pub max_pools: usize,
    /// Max total split entries across all hops (count of `SplitEntry`s in the
    /// `RoutingPlan`). `usize::MAX` = unlimited.
    pub max_steps: usize,
}

impl RoutingLimits {
    /// Unlimited — preserves pre-fan-out-gating behaviour.
    pub fn unlimited() -> Self {
        Self {
            max_pools: usize::MAX,
            max_steps: usize::MAX,
        }
    }

    /// Compute limits from an order's lovelace budget and per-unit costs.
    /// `cost_per_pool == 0` or `cost_per_step == 0` means that axis is
    /// unlimited.
    ///
    /// This is the INVERSE of how the budget was built. A client sizes an
    /// order from the quote it was given:
    ///
    ///   budget = base_fee + (pools - 1)·cost_per_pool + (steps - 1)·cost_per_step
    ///
    /// because `base_fee` is what one pool and one step already costs, so the
    /// marginal terms pay only for fan-out ABOVE a direct swap. Inverting it
    /// means spending `base_fee` on that first pool and step, and letting what
    /// remains buy the extras.
    ///
    /// Dividing the whole budget by `cost_per_pool` instead — as this did —
    /// charges the first pool twice and silently caps what any order can
    /// reach. It imposed a ceiling that was an artifact rather than a policy:
    /// a two-pool plan was only routable while
    /// `cost_per_pool <= base_fee + cost_per_step`, so raising the per-pool
    /// cost past 1.78 ADA (at a 1.28 base fee) made two-pool routes
    /// unroutable at ANY budget, including budgets sized for them. With the
    /// inverse there is no such ceiling and the per-pool cost is free to be
    /// whatever policy wants.
    ///
    /// `base_fee` unknown (the fee-settings node is not indexed yet) falls
    /// back to 0, which is the old, conservative reading: the order is treated
    /// as if it had paid for no minimal route, so it buys strictly fewer
    /// pools, never more.
    pub fn from_budget(
        budget_lovelace: u64,
        base_fee: u64,
        cost_per_pool: u64,
        cost_per_step: u64,
    ) -> Self {
        // What is left after the minimal one-pool, one-step route the base fee
        // already bought. Saturating: an order budgeted below the base fee has
        // nothing to spend on fan-out, and still gets its one pool.
        let extra = budget_lovelace.saturating_sub(base_fee) as usize;
        let axis = |unit: u64| -> usize {
            match extra.checked_div(unit as usize) {
                // The one pool and one step the base fee covers, plus what the
                // remainder buys.
                Some(n) => n.saturating_add(1),
                None => usize::MAX,
            }
        };
        Self {
            max_pools: axis(cost_per_pool),
            max_steps: axis(cost_per_step),
        }
    }
}

/// Complete multi-hop routing plan.
#[derive(Clone, Debug)]
pub struct RoutingPlan {
    pub hops: Vec<HopResult>,
    /// Total input amount. Asserted in router tests.
    #[allow(dead_code)]
    pub total_input: BigInt,
    /// Total output across all hops. Asserted in router tests.
    #[allow(dead_code)]
    pub total_output: BigInt,
    /// Output from just using the single best direct pool (for comparison). Asserted in router tests.
    #[allow(dead_code)]
    pub naive_output: BigInt,
}

// ─── Swap Output ─────────────────────────────────────────────────────────────

/// Whether a pool can absorb a given dx without its dy exceeding actual
/// reserve_out. Always true for CP/CS (their dy is bounded by reserve_out
/// naturally — CP — or by the input value — CS). A banded band is capped at
/// its residual output reserve.
fn pool_can_absorb(pool: &PoolView, dx: &BigInt) -> bool {
    match pool_absorb_cap(pool) {
        // Unbounded (CP): always absorbs.
        None => true,
        // Bounded: dx must fit under the cap. `Some(0)`/negative cap ⇒ nothing
        // fits (a saturated CS or banded pool, or one whose max_dx solver bailed).
        Some(cap) => dx <= &cap,
    }
}

/// The largest `dx` a pool can absorb before its `dy` exceeds `reserve_out`
/// (which the on-chain `amt_after >= 0` check rejects). `None` means unbounded
/// (constant-product — its `dy` approaches but never reaches `reserve_out`).
/// A bounded pool whose solver can't produce a cap returns `Some(0)` so callers
/// treat it as unable to absorb anything, never as unbounded.
fn pool_absorb_cap(pool: &PoolView) -> Option<BigInt> {
    match &pool.view_type {
        PoolViewType::ConstantProduct => None,
        PoolViewType::Banded {
            is_a_input, ladder, ..
        } => Some(ladder.capacity(*is_a_input)),
        // The curve is asymptotic in the out reserve: the pinned output is
        // always below it, and a fee-bearing step never lowers D.
        PoolViewType::StableSwap { .. } => None,
        PoolViewType::Conversion {
            rate_num, rate_den, ..
        } => {
            // Depth-limited by the view's reserve_out (output units): solve the
            // largest dx whose post-fee, rate-converted output fits reserve_out.
            //   dx_eff · rate_num/rate_den ≤ reserve_out
            //   dx_eff ≤ reserve_out · rate_den / rate_num
            //   dx     = dx_eff · fee_den / fee_mult
            let fee_num = BigInt::from(pool.fee_num);
            let fee_den = BigInt::from(pool.fee_den);
            let fee_mult = &fee_den - &fee_num;
            if !fee_mult.is_positive() || !rate_num.is_positive() {
                return Some(BigInt::from(0));
            }
            let dx_eff_max = &pool.reserve_out * rate_den / rate_num;
            Some(&dx_eff_max * &fee_den / &fee_mult)
        }
        PoolViewType::ConstantSum {
            price_in,
            price_out,
        } => {
            let fee_num = BigInt::from(pool.fee_num);
            let fee_den = BigInt::from(pool.fee_den);
            let prices = [price_in.clone(), price_out.clone()];
            Some(
                swap_math::cs_max_dx_for_reserve(
                    &pool.reserve_out,
                    &prices,
                    0,
                    1,
                    &fee_num,
                    &fee_den,
                )
                .unwrap_or_else(|| BigInt::from(0)),
            )
        }
    }
}

/// Clamp an allocation to what the pool can actually absorb, so no emitted
/// split ever over-drains. Unbounded (CP) pools pass through unchanged.
fn clamp_to_absorb(pool: &PoolView, dx: &BigInt) -> BigInt {
    match pool_absorb_cap(pool) {
        Some(cap) if dx > &cap => cap,
        _ => dx.clone(),
    }
}

/// Compute swap output for any pool type, capped at available reserves.
fn pool_output(pool: &PoolView, dx: &BigInt) -> BigInt {
    bump(&ROUTER_PROFILE.pool_outputs, 1);
    let raw = match &pool.view_type {
        PoolViewType::Banded {
            is_a_input,
            band,
            ladder,
        } => {
            // The fill curve's first step is the active band, so this
            // covers the in-band case without a `max_dx_in_band` solve
            // (a bisection on `band_output`) per call.
            let _ = band;
            ladder.output(*is_a_input, dx)
        }
        PoolViewType::ConstantProduct => swap_math::cp_swap_result(
            &pool.reserve_in,
            &pool.reserve_out,
            dx,
            pool.fee_num,
            pool.fee_den,
        ),
        PoolViewType::Conversion {
            rate_num, rate_den, ..
        } => {
            let fee_num = BigInt::from(pool.fee_num);
            let fee_den = BigInt::from(pool.fee_den);
            let dx_eff = dx - &(dx * &fee_num / &fee_den);
            &dx_eff * rate_num / rate_den
        }
        PoolViewType::ConstantSum {
            price_in,
            price_out,
        } => {
            let fee_num = BigInt::from(pool.fee_num);
            let fee_den = BigInt::from(pool.fee_den);
            swap_math::cs_swap_result(
                dx,
                &[price_in.clone(), price_out.clone()],
                0,
                1,
                &fee_num,
                &fee_den,
            )
        }
        PoolViewType::StableSwap { .. } => {
            ss_view_swap(pool, dx).map(|s| s.dy).unwrap_or_else(|| BigInt::from(0))
        }
    };
    // Cap at reserve_out — can't withdraw more than the pool holds.
    // (CP naturally stays below reserves; CS can exceed them.)
    if raw > pool.reserve_out {
        pool.reserve_out.clone()
    } else {
        raw
    }
}

// ─── Marginal Price Functions ────────────────────────────────────────────────

fn scale() -> BigInt {
    // 10^18
    let mut s = BigInt::from(1i64);
    for _ in 0..18 {
        s = &s * &BigInt::from(10i64);
    }
    s
}

/// Marginal price at a given raw allocation for any pool type (scaled by SCALE).
///
/// CP: decreasing marginal — `fee_mult/fee_den * A * B * SCALE / (A + xEff)^2`
/// CS: constant marginal — `fee_mult * price_in * SCALE / (price_out * fee_den)`
fn marginal_at_allocation(pool: &PoolView, raw_allocated: &BigInt) -> BigInt {
    let fee_num = BigInt::from(pool.fee_num);
    let fee_den = BigInt::from(pool.fee_den);
    let fee_mult = &fee_den - &fee_num;

    match &pool.view_type {
        PoolViewType::ConstantProduct => {
            let x_eff = raw_allocated - &(raw_allocated * &fee_num / &fee_den);
            let denom = &pool.reserve_in + &x_eff;
            if !denom.is_positive() {
                return BigInt::from(0);
            }
            &fee_mult * &pool.reserve_in * &pool.reserve_out * &scale()
                / &(&fee_den * &denom * &denom)
        }
        PoolViewType::Banded {
            is_a_input,
            band,
            ladder,
        } => {
            // The marginal of the band the allocation ends in, at the point
            // it ends there, read off the fill curve.
            let curve = ladder.fill_curve(*is_a_input);
            if curve.is_empty() {
                return banded_marginal(band, *is_a_input, raw_allocated);
            }
            for step in curve {
                if raw_allocated <= &(&step.before_in + &step.cap) {
                    let within = raw_allocated - &step.before_in;
                    return banded_marginal(&step.view, *is_a_input, &within);
                }
            }
            BigInt::from(0)
        }
        PoolViewType::ConstantSum {
            price_in,
            price_out,
        } => {
            // CS marginal is constant: dy/dx = price_in * fee_mult / (price_out * fee_den)
            let _ = raw_allocated;
            &fee_mult * price_in * &scale() / &(price_out * &fee_den)
        }
        PoolViewType::Conversion {
            rate_num, rate_den, ..
        } => {
            // Linear edge: constant marginal, same shape as CS with the rate
            // in place of the price ratio.
            let _ = raw_allocated;
            &fee_mult * rate_num * &scale() / &(rate_den * &fee_den)
        }
        PoolViewType::StableSwap {
            amp,
            rate_in,
            rate_out,
            d,
        } => {
            // Implicit differentiation of 4A(x+y) + D = 4AD + D³/(4xy) on the
            // scaled reserves gives |dy/dx| = (16A·x²y² + D³·y) / (16A·x²y² + D³·x).
            // Evaluate at the curve point the allocation reaches (fee excluded,
            // as the exchange invariant sees it), then convert scaled units to
            // token units (× rate_in / rate_out) and apply the output-side fee.
            let p = BigInt::from(crate::sundaev4::ss_math::CALC_PRECISION);
            let x_before = &(&pool.reserve_in * rate_in) * &p;
            let y_before = &(&pool.reserve_out * rate_out) * &p;
            let (x, y) = if raw_allocated.is_positive() {
                let in_after = &pool.reserve_in + raw_allocated;
                match crate::sundaev4::ss_math::get_raw_swap_rated(
                    amp,
                    d,
                    &in_after,
                    rate_in,
                    &pool.reserve_out,
                    rate_out,
                ) {
                    Ok(raw) => (&(&in_after * rate_in) * &p, &y_before - &raw),
                    Err(_) => return BigInt::from(0),
                }
            } else {
                (x_before, y_before)
            };
            if !x.is_positive() || !y.is_positive() {
                return BigInt::from(0);
            }
            let sixteen_a_x2y2 = &(&(&BigInt::from(16) * amp) * &(&x * &x)) * &(&y * &y);
            let d3 = &(d * d) * d;
            let num = &sixteen_a_x2y2 + &(&d3 * &y);
            let den = &sixteen_a_x2y2 + &(&d3 * &x);
            let denom = &(&fee_den * rate_out) * &den;
            if !denom.is_positive() {
                return BigInt::from(0);
            }
            &(&(&fee_mult * rate_in) * &num) * &scale() / &denom
        }
    }
}

// ─── Optimal Split via Bisection ─────────────────────────────────────────────

/// For a target marginal λ, compute how much raw input each pool absorbs.
///
/// CP pools: solve for the allocation that gives marginal = λ.
/// CS pools: constant marginal — absorb up to reserve limit if λ <= marginal,
/// otherwise 0.
fn allocations_for_lambda(pools: &[PoolView], lambda: &BigInt) -> Vec<BigInt> {
    if !lambda.is_positive() {
        return pools.iter().map(|_| BigInt::from(0)).collect();
    }

    let sc = scale();
    pools
        .iter()
        .map(|pool| {
            let fee_num = BigInt::from(pool.fee_num);
            let fee_den = BigInt::from(pool.fee_den);
            let fee_mult = &fee_den - &fee_num;

            match &pool.view_type {
                PoolViewType::Banded {
                    is_a_input,
                    band,
                    ladder,
                } => {
                    // Fill band by band while the band's opening marginal
                    // clears lambda; stop inside the first band that does
                    // not fill completely.
                    // Answer from the precomputed fill curve. The walk
                    // through the bands is the same for every lambda, so
                    // it is done once per pool per direction and shared
                    // across every order in the cycle; lambda only picks
                    // where it stops.
                    //
                    // Comparisons settle all but one band: a lambda above
                    // the band's opening marginal takes nothing, one at or
                    // below its full marginal takes the lot. Only the band
                    // the fill stops inside needs the isqrt solve, so this
                    // is one partial solve per pool per lambda instead of
                    // one per BAND, on top of no ladder math at all.
                    let curve = ladder.fill_curve(*is_a_input);
                    if curve.is_empty() {
                        // No curve (a state off the ladder): fall back to
                        // the direct solve on the active band.
                        let cap = crate::sundaev4::banded_math::max_dx_in_band(band, *is_a_input);
                        return banded_alloc_in_band(band, *is_a_input, lambda, cap).0;
                    }
                    let mut total = BigInt::from(0);
                    for step in curve {
                        if lambda > &step.marginal_open {
                            break; // this band is already too dear
                        }
                        if lambda <= &step.marginal_full {
                            total = &total + &step.cap; // fills completely
                            continue;
                        }
                        let (alloc, _) =
                            banded_alloc_in_band(&step.view, *is_a_input, lambda, step.cap.clone());
                        if alloc.is_positive() {
                            total = &total + &alloc;
                        }
                        break; // the fill stops inside this band
                    }
                    total
                }
                PoolViewType::ConstantProduct => {
                    // x_eff = isqrt(fee_mult * A * B * SCALE / (fee_den * lambda)) - A
                    let numerator = &fee_mult * &pool.reserve_in * &pool.reserve_out * &sc;
                    let denominator = &fee_den * lambda;
                    let x_eff = swap_math::isqrt(&(&numerator / &denominator)) - &pool.reserve_in;
                    if !x_eff.is_positive() {
                        return BigInt::from(0);
                    }
                    // Convert effective back to raw: raw = x_eff * fee_den / fee_mult
                    &x_eff * &fee_den / &fee_mult
                }
                PoolViewType::ConstantSum {
                    price_in,
                    price_out,
                } => {
                    // CS marginal is constant. If lambda <= marginal, absorb
                    // everything up to what the reserve allows. Otherwise 0.
                    let cs_marginal = &fee_mult * price_in * &sc / &(price_out * &fee_den);
                    if lambda <= &cs_marginal {
                        // Can absorb up to the full output reserve
                        // max_raw = reserve_out * price_out * fee_den / (price_in * fee_mult)
                        &pool.reserve_out * price_out * &fee_den / &(price_in * &fee_mult)
                    } else {
                        BigInt::from(0)
                    }
                }
                PoolViewType::Conversion {
                    rate_num, rate_den, ..
                } => {
                    // Same all-or-nothing shape as CS: constant marginal,
                    // absorb up to the depth limit when the edge's rate beats
                    // lambda.
                    let marginal = &fee_mult * rate_num * &sc / &(rate_den * &fee_den);
                    if lambda <= &marginal {
                        &pool.reserve_out * rate_den * &fee_den / &(rate_num * &fee_mult)
                    } else {
                        BigInt::from(0)
                    }
                }
                PoolViewType::StableSwap {
                    rate_in, rate_out, ..
                } => {
                    // No closed form: the marginal falls monotonically in dx,
                    // so bisect for the largest dx whose marginal still meets
                    // λ. The bracket's top is well past any allocation that
                    // could matter (several times the pool's depth in input
                    // units); a marginal still above λ there means the pool
                    // takes everything the caller has.
                    if marginal_at_allocation(pool, &BigInt::from(0)) < *lambda {
                        return BigInt::from(0);
                    }
                    let depth_in_input_units = if rate_in.is_positive() {
                        &(&pool.reserve_out * rate_out) / rate_in
                    } else {
                        BigInt::from(0)
                    };
                    let mut hi = &(&(&pool.reserve_in + &depth_in_input_units) * &BigInt::from(4))
                        + &BigInt::from(1);
                    if marginal_at_allocation(pool, &hi) >= *lambda {
                        return hi;
                    }
                    let mut lo = BigInt::from(0);
                    let two = BigInt::from(2);
                    let one = BigInt::from(1);
                    for _ in 0..64 {
                        let width = &hi - &lo;
                        // Stop at one part per million of the bracket; the
                        // split solver only needs the allocation's scale.
                        let tol = &hi / &BigInt::from(1_000_000u64);
                        if width <= one || width <= tol {
                            break;
                        }
                        let mid = &(&lo + &hi) / &two;
                        if marginal_at_allocation(pool, &mid) >= *lambda {
                            lo = mid;
                        } else {
                            hi = mid;
                        }
                    }
                    lo
                }
            }
        })
        .collect()
}

/// Generic tie-break among pools that yield the *same* output for a swap.
///
/// When several pools quote an identical amount — e.g. equal-price constant-sum
/// pools, where splitting buys the trader nothing — the router is free to pick
/// any of them, so it picks whichever is best for the LPs. Higher score wins; a
/// pool type with no preference returns 0, so this is a no-op unless a pool type
/// opts in. It's a generic hook: new pool types can add their own tie-break
/// rationale here without touching the split solver.
///
/// Constant-sum: prefer the pool the swap rebalances the most. An imbalanced CS
/// pool otherwise has to *pay* a rebalance bounty (`balance_fee`, funded from LP
/// fees) to hire someone to fix it; steering equal-priced organic flow to the
/// more-imbalanced pool does that rebalancing for free, so less bounty is ever
/// paid out and being an LP is more lucrative. The score is the drop in the
/// traded pair's value gap `|p_in·r_in − p_out·r_out|` — exactly the reduction
/// in the contract's imbalance `Q = Σ(N·p_i·r_i − V)²` for a 2-asset pool
/// (`Q = 2·gap²`), a local proxy for N-asset pools (the swap only touches these
/// two legs). Positive = rebalances (preferred); negative = pushes further out
/// (so the abundant-side pool is de-preferred).
fn tiebreak_score(pool: &PoolView, dx: &BigInt) -> BigInt {
    match &pool.view_type {
        PoolViewType::ConstantSum {
            price_in,
            price_out,
        } => {
            let dy = pool_output(pool, dx);
            let v_in_before = price_in * &pool.reserve_in;
            let v_out_before = price_out * &pool.reserve_out;
            let gap_before = (&v_in_before - &v_out_before).abs();
            let v_in_after = price_in * &(&pool.reserve_in + dx);
            let v_out_after = price_out * &(&pool.reserve_out - &dy);
            let gap_after = (&v_in_after - &v_out_after).abs();
            gap_before - gap_after
        }
        _ => BigInt::from(0),
    }
}

/// Optimally split `total_input` across `pools` for the same token pair.
///
/// Returns `SplitEntry` for each pool with positive allocation.
pub fn optimize_split(pools: &[PoolView], total_input: &BigInt) -> Vec<SplitEntry> {
    let t0 = std::time::Instant::now();
    let r = optimize_split_inner(pools, total_input);
    bump(&ROUTER_PROFILE.split_calls, 1);
    bump(&ROUTER_PROFILE.split_ns, t0.elapsed().as_nanos() as u64);
    r
}

/// Read and reset the split profile counters:
/// (optimize_split calls, bisection rounds, pool_output calls, ns in optimize_split).
#[cfg(test)]
pub fn drain_split_profile() -> (u64, u64, u64, u64) {
    let p = &ROUTER_PROFILE;
    (
        p.split_calls.swap(0, AtomicOrdering::Relaxed),
        p.split_rounds.swap(0, AtomicOrdering::Relaxed),
        p.pool_outputs.swap(0, AtomicOrdering::Relaxed),
        p.split_ns.swap(0, AtomicOrdering::Relaxed),
    )
}

fn optimize_split_inner(pools: &[PoolView], total_input: &BigInt) -> Vec<SplitEntry> {
    // Drop pools that can't absorb ANY value-preserving input (absorb cap 0) —
    // e.g. a pool with no capacity in this direction. Leaving one in would
    // let the λ-search allocate to it, then `clamp_to_absorb` would zero that
    // allocation, dropping the routed sum below `total_input` and failing the
    // whole path. Excluding it up front lets the split fill via the real pools.
    let kept: Vec<PoolView> =
        pools.iter().filter(|p| pool_absorb_cap(p) != Some(BigInt::from(0))).cloned().collect();
    let pools = kept.as_slice();
    if pools.is_empty() {
        return vec![];
    }
    if pools.len() == 1 {
        // Clamp to the pool's absorb cap: a lone CS or banded pool can't take the full
        // input if that would drive its dy past reserve_out. An undersized
        // result lets `evaluate_path` reject the path (sum < input) rather than
        // handing the accumulator an over-draining leg.
        let alloc = clamp_to_absorb(&pools[0], total_input);
        if !alloc.is_positive() {
            return vec![];
        }
        let out = pool_output(&pools[0], &alloc);
        return vec![SplitEntry {
            pool: pools[0].clone(),
            input_amount: alloc,
            output_amount: out,
        }];
    }

    // Determine lambda search range
    let mut lambda_hi = BigInt::from(0);
    for pool in pools {
        let m = marginal_at_allocation(pool, &BigInt::from(0));
        if m > lambda_hi {
            lambda_hi = m;
        }
    }
    let mut lambda_lo = BigInt::from(1);

    // Evaluate single-pool baselines. Strictly-more output always wins; on an
    // exact output tie (e.g. equal-price constant-sum pools, where a split gains
    // nothing) the tie-break score decides — routing to whichever pool the swap
    // rebalances the most costs the trader nothing and spares the LPs a
    // rebalance bounty (see `tiebreak_score`).
    let mut best_allocs: Vec<BigInt> = vec![BigInt::from(0); pools.len()];
    let mut best_output = BigInt::from(0);
    let mut best_tiebreak = BigInt::from(0);

    for (i, pool) in pools.iter().enumerate() {
        // A single-pool route is only valid if the pool can actually ABSORB the
        // full input. `pool_output` caps the *output* at reserve_out, so an
        // over-capacity pool still looks like it yields `reserve_out` — but we'd
        // allocate the whole *input* to it, and the scoop then drains it past
        // zero. Pools that can't take it all are left to the water-fill split
        // below (which caps per-pool). If NO pool can solo it, the split path
        // fills what it can and `evaluate_path` rejects an under-routed sum.
        if !pool_can_absorb(pool, total_input) {
            continue;
        }
        let out = pool_output(pool, total_input);
        let tie = tiebreak_score(pool, total_input);
        if out > best_output || (out == best_output && out.is_positive() && tie > best_tiebreak) {
            best_output = out.clone();
            best_allocs = vec![BigInt::from(0); pools.len()];
            best_allocs[i] = total_input.clone();
            best_tiebreak = tie;
        }
    }

    const MAX_ITER: usize = 200;
    /// Over-allocations from the last rounds, priced after the search.
    const PRICED_TAIL: usize = 3;

    let mut candidates: Vec<Vec<BigInt>> = Vec::new();
    let mut under: Option<(BigInt, Vec<BigInt>)> = None;
    for _iter in 0..MAX_ITER {
        bump(&ROUTER_PROFILE.split_rounds, 1);
        let lambda_mid = &(&lambda_lo + &lambda_hi) / &BigInt::from(2);
        if !lambda_mid.is_positive() {
            break;
        }

        let mut allocs = allocations_for_lambda(pools, &lambda_mid);

        // Sum allocations
        let mut total_alloc: BigInt = allocs.iter().fold(BigInt::from(0), |a, b| &a + b);

        // Cap proportionally if exceeds total_input. Remember it: the rescale
        // brings total_alloc back under total_input, but the bisection must
        // still raise λ.
        let over = &total_alloc > total_input;
        if over {
            for a in allocs.iter_mut() {
                *a = &*a * total_input / &total_alloc;
            }
            total_alloc = allocs.iter().fold(BigInt::from(0), |a, b| &a + b);
        }

        // Keep the allocation; it is priced after the search. Pricing
        // every round cost one `pool_output` per pool per round, and the
        // bracket on λ only narrows, so the rounds worth pricing are the
        // last few (nearest λ*) and the largest under-allocation.
        if over {
            candidates.push(allocs);
        } else if under.as_ref().is_none_or(|(sum, _)| &total_alloc > sum) {
            under = Some((total_alloc.clone(), allocs));
        }

        // Stop once the allocation lands within a part in 2^20 of the
        // input. λ carries 18 decimals, so bisecting it to a width of 1
        // takes about 60 rounds; the sum converges to the input long
        // before that, and the normalisation below hands the last few
        // units to a pool that can take them. Each round is one partial
        // solve per pool, and every hop of every path evaluation runs
        // this loop. Only the under side may stop: an over-allocation was
        // rescaled to the input, so its sum says nothing about λ.
        //
        // Banded pools fill band by band, so their sum jumps at band edges
        // and may never land within tolerance; for them the bracket on λ
        // is the stop. 24 bits of relative width is ~6e-8, two orders of
        // magnitude under the 0.05% the blend tests hold the output to.
        let width = &lambda_hi - &lambda_lo;
        if (!over && &(total_input - &total_alloc) * &BigInt::from(1u64 << 20) <= *total_input)
            || &width * &BigInt::from(1u64 << 24) <= lambda_hi
            || width <= BigInt::from(1)
        {
            break;
        }

        if over {
            lambda_lo = lambda_mid;
        } else {
            lambda_hi = lambda_mid;
        }
    }

    let tail_start = candidates.len().saturating_sub(PRICED_TAIL);
    for allocs in candidates.drain(tail_start..).chain(under.map(|(_, a)| a)) {
        let mut candidate_output = BigInt::from(0);
        for (i, pool) in pools.iter().enumerate() {
            if allocs[i].is_positive() {
                candidate_output = &candidate_output + &pool_output(pool, &allocs[i]);
            }
        }
        if candidate_output > best_output {
            best_output = candidate_output;
            best_allocs = allocs;
        }
    }

    // Normalize allocations to sum exactly to total_input — but only when we
    // can do so without exceeding any per-pool absorb cap. Adjust the largest
    // allocation by the rounding remainder; if the result would push it past
    // its cap, leave the allocation undersized so the caller can detect
    // "can't fully route" via the sum-check in `evaluate_path`.
    let alloc_sum: BigInt = best_allocs.iter().fold(BigInt::from(0), |a, b| &a + b);
    if &alloc_sum < total_input && alloc_sum.is_positive() {
        let remainder = total_input - &alloc_sum;
        // Find a pool whose cap (or unbounded CP) can absorb the remainder.
        let mut absorber: Option<usize> = None;
        for (i, pool) in pools.iter().enumerate() {
            if !best_allocs[i].is_positive() {
                continue;
            }
            let proposed = &best_allocs[i] + &remainder;
            if !pool_can_absorb(pool, &proposed) {
                continue;
            }
            absorber = Some(i);
            break;
        }
        if let Some(i) = absorber {
            best_allocs[i] = &best_allocs[i] + &remainder;
        }
        // If no pool can absorb the remainder, the caller (evaluate_path)
        // detects sum < total_input and rejects the path.
    }

    // Build results. Clamp each allocation to the pool's absorb cap as a final
    // backstop: whatever the bisection/scaling produced, no SplitEntry may carry
    // an input whose dy would exceed reserve_out. `pool_output` masks over-drains
    // (it clamps the *output* at reserve_out), so an over-allocated banded pool would
    // otherwise slip through here looking optimal and over-drain at accumulate
    // time. An undersized sum is caught by `evaluate_path` (path rejected).
    let mut results = Vec::new();
    for (i, pool) in pools.iter().enumerate() {
        if best_allocs[i].is_positive() {
            let alloc = clamp_to_absorb(pool, &best_allocs[i]);
            if !alloc.is_positive() {
                continue;
            }
            let out = pool_output(pool, &alloc);
            results.push(SplitEntry {
                pool: pool.clone(),
                input_amount: alloc,
                output_amount: out,
            });
        }
    }
    results
}

// ─── Graph + Path Finding ────────────────────────────────────────────────────

type PoolGraph = BTreeMap<AssetClass, BTreeMap<AssetClass, Vec<PoolView>>>;

/// Build a directed pool graph from on-chain pool state.
///
/// For CP pools with assets [A, B]: creates edges A→B and B→A.
/// For CS pools with N assets: creates edges for all (i, j) pairs.
/// Synthetic router ident for a conversion edge — keeps SplitEntry/pool
/// counting uniform. Derived from the edge key, so it's stable across runs
/// and cannot collide with real 28-byte pool idents (different length).
pub fn conversion_ident(key: &str) -> Ident {
    Ident::new(format!("conv:{key}").as_bytes())
}

type ViewTypeFn = Box<dyn Fn(usize, usize) -> PoolViewType>;

/// A `BandedLadder` for one pool at one set of reserves, reused across
/// every order in the cycle.
///
/// `build_graph` runs once per ORDER, and used to construct a fresh
/// `Arc<BandedLadder>` for every banded pool each time. Every cache on it
/// — the band views, and now the fill curve — therefore started empty for
/// every order, was filled during that order's `optimize_split`, and was
/// then dropped. The scooper paid first-call cost on every pool on every
/// order, forever.
///
/// Measured on 12-band ladders, 31 banded pools: 809ms cold against 85ms
/// warm. That 9.5x was not an algorithmic problem, it was the same work
/// being redone. Preview reached 31 banded pools and the scooper pegged a
/// core, taking 16-63 seconds per order.
///
/// The key carries the RESERVES, so it cannot serve a stale ladder: a
/// scoop that moves a pool produces a different key, and the old entry
/// simply ages out. This is the same argument the witness memo rests on.
fn ladder_for(
    ident: &Ident,
    cfg: &crate::sundaev4::types::BandedCLConfig,
    a: &BigInt,
    b: &BigInt,
    w: &crate::sundaev4::banded_math::Witness,
) -> std::sync::Arc<BandedLadder> {
    type Key = (Ident, BigInt, BigInt);
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::BTreeMap<Key, std::sync::Arc<BandedLadder>>>,
    > = std::sync::OnceLock::new();
    // One live entry per pool: a new state for a pool supersedes its old
    // ones, which are dropped on insert (an in-flight route holds its own
    // Arc). The map then holds about as many entries as there are banded
    // pools, and MAX is a backstop that costs cold ladders, nothing else.
    // It was 512 with a wholesale clear, which past 512 pool-states would
    // have rebuilt every ladder on every order.
    const MAX: usize = 8192;

    let key = (ident.clone(), a.clone(), b.clone());
    let cache = CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::BTreeMap::new()));
    if let Ok(m) = cache.lock()
        && let Some(l) = m.get(&key)
    {
        return l.clone();
    }
    let t0 = std::time::Instant::now();
    let built = std::sync::Arc::new(BandedLadder::new(
        cfg.clone(),
        a.clone(),
        b.clone(),
        w.clone(),
    ));
    bump(&ROUTER_PROFILE.ladder_builds, 1);
    bump(
        &ROUTER_PROFILE.ladder_build_ns,
        t0.elapsed().as_nanos() as u64,
    );
    if let Ok(mut m) = cache.lock() {
        let stale: Vec<Key> = m
            .range((ident.clone(), BigInt::from(0), BigInt::from(0))..)
            .take_while(|(k, _)| k.0 == *ident)
            .map(|(k, _)| k.clone())
            .collect();
        for k in stale {
            m.remove(&k);
        }
        if m.len() >= MAX {
            m.clear();
        }
        m.insert(key, built.clone());
    }
    built
}

fn build_graph(
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
    conversions: &[crate::sundaev4::conversions::ConversionEdge],
) -> PoolGraph {
    use crate::sundaev4::types::PoolType;
    use num_traits::ToPrimitive;

    let mut graph: PoolGraph = BTreeMap::new();

    for (ident, pool) in pools {
        let assets = &pool.pool_datum.assets;

        // A banded ladder's two edges price on the ACTIVE band's residuals
        // with that band's direction fee, so they are built here rather than
        // through the shared single-fee closure below.
        if let PoolType::BandedConcentratedLiquidity { config } = &pool.pool_type {
            use crate::sundaev4::banded_math::{band_view, fee_for, find_witness};
            if assets.len() != 2 {
                tracing::warn!(pool = %ident, "banded pool skipped by the router: not two assets");
                continue;
            }
            let (a, b) = (&assets[0].1, &assets[1].1);
            let Some(w) = find_witness(config, a, b) else {
                tracing::warn!(pool = %ident, "banded pool skipped by the router: no ladder witness");
                continue;
            };
            let Ok(view) = band_view(config, a, b, &w) else {
                continue;
            };
            let ladder = ladder_for(ident, config, a, b, &w);
            for (i, j) in [(0usize, 1usize), (1, 0)] {
                let is_a_input = i == 0;
                let fee = fee_for(&view, is_a_input);
                // Full reserves, not the band residuals: `pool_output` clips
                // at `reserve_out`, and a crossing swap pays out of several
                // bands. The ladder itself bounds what each direction absorbs.
                let (reserve_in, reserve_out) = if is_a_input {
                    (a.clone(), b.clone())
                } else {
                    (b.clone(), a.clone())
                };
                graph
                    .entry(assets[i].0.clone())
                    .or_default()
                    .entry(assets[j].0.clone())
                    .or_default()
                    .push(PoolView {
                        ident: ident.clone(),
                        reserve_in,
                        reserve_out,
                        fee_num: fee.num.clone().unwrap().to_u64().unwrap_or(0),
                        fee_den: fee.den.clone().unwrap().to_u64().unwrap_or(1),
                        view_type: PoolViewType::Banded {
                            is_a_input,
                            band: view.clone(),
                            ladder: ladder.clone(),
                        },
                    });
            }
            continue;
        }

        let (fee_num, fee_den, view_type_fn): (u64, u64, ViewTypeFn) = match &pool.pool_type {
            PoolType::ConstantProduct { fee } => {
                let fn_num = fee.num.clone().unwrap().to_u64().unwrap_or(0);
                let fn_den = fee.den.clone().unwrap().to_u64().unwrap_or(1);
                (
                    fn_num,
                    fn_den,
                    Box::new(|_, _| PoolViewType::ConstantProduct),
                )
            }
            PoolType::ConstantSum { prices, fee, .. } => {
                let fn_num = fee.num.clone().unwrap().to_u64().unwrap_or(0);
                let fn_den = fee.den.clone().unwrap().to_u64().unwrap_or(1);
                let prices = prices.clone();
                (
                    fn_num,
                    fn_den,
                    Box::new(move |i, j| PoolViewType::ConstantSum {
                        price_in: prices[i].clone(),
                        price_out: prices[j].clone(),
                    }),
                )
            }
            PoolType::StableSwap { config } => {
                let fn_num = config.fee.num.clone().unwrap().to_u64().unwrap_or(0);
                let fn_den = config.fee.den.clone().unwrap().to_u64().unwrap_or(1);
                let params = swap_math::ss_params(config);
                let reserves: Vec<BigInt> = assets.iter().map(|(_, q)| q.clone()).collect();
                // A pool whose D cannot be derived (wrong shape, or a config
                // the module would reject) gets no edges.
                let Ok(d) = params.d_of(&reserves) else {
                    tracing::warn!(pool = %ident, "stableswap pool skipped by the router: D not derivable");
                    continue;
                };
                let amp = params.amp.clone();
                let rates = params.rates.clone();
                (
                    fn_num,
                    fn_den,
                    Box::new(move |i, j| PoolViewType::StableSwap {
                        amp: amp.clone(),
                        rate_in: rates[i].clone(),
                        rate_out: rates[j].clone(),
                        d: d.clone(),
                    }),
                )
            }
            // Handled above: a banded pool builds its own two edges.
            PoolType::BandedConcentratedLiquidity { .. } => continue,
        };

        // Create edges for all (i, j) pairs
        for i in 0..assets.len() {
            for j in 0..assets.len() {
                if i == j {
                    continue;
                }
                let (ref token_in, ref reserve_in) = assets[i];
                let (ref token_out, ref reserve_out) = assets[j];

                graph
                    .entry(token_in.clone())
                    .or_default()
                    .entry(token_out.clone())
                    .or_default()
                    .push(PoolView {
                        ident: ident.clone(),
                        reserve_in: reserve_in.clone(),
                        reserve_out: reserve_out.clone(),
                        fee_num,
                        fee_den,
                        view_type: view_type_fn(i, j),
                    });
            }
        }
    }

    for edge in conversions {
        // Unlimited depth = a sentinel big enough that no order hits it but
        // small enough to keep the bisection's integer math cheap.
        let depth = edge
            .max_input
            .as_ref()
            .map(|mi| {
                let fee_num = BigInt::from(edge.fee_bps);
                let fee_den = BigInt::from(10_000u64);
                let eff = mi - &(mi * &fee_num / &fee_den);
                &eff * &edge.rate_num / &edge.rate_den
            })
            .unwrap_or_else(|| BigInt::from(u64::MAX));
        graph.entry(edge.from.clone()).or_default().entry(edge.to.clone()).or_default().push(
            PoolView {
                ident: conversion_ident(&edge.key),
                reserve_in: BigInt::from(0),
                reserve_out: depth,
                fee_num: edge.fee_bps,
                fee_den: 10_000,
                view_type: PoolViewType::Conversion {
                    rate_num: edge.rate_num.clone(),
                    rate_den: edge.rate_den.clone(),
                    key: edge.key.clone(),
                },
            },
        );
    }

    graph
}

/// A hop in a path: from one token to another via one or more pools.
struct PathHop {
    token_in: AssetClass,
    token_out: AssetClass,
    pools: Vec<PoolView>,
}

/// Find all acyclic paths from source to dest (BFS, up to max_depth hops).
fn find_paths(
    graph: &PoolGraph,
    source: &AssetClass,
    dest: &AssetClass,
    max_depth: usize,
) -> Vec<Vec<PathHop>> {
    let mut results: Vec<Vec<PathHop>> = Vec::new();

    struct QueueEntry {
        current: AssetClass,
        path: Vec<(AssetClass, AssetClass, Vec<PoolView>)>,
        visited: Vec<AssetClass>,
    }

    let mut queue: VecDeque<QueueEntry> = VecDeque::new();
    queue.push_back(QueueEntry {
        current: source.clone(),
        path: vec![],
        visited: vec![source.clone()],
    });

    while let Some(entry) = queue.pop_front() {
        if entry.path.len() >= max_depth {
            continue;
        }

        if let Some(edges) = graph.get(&entry.current) {
            for (to_token, pools) in edges {
                if entry.visited.contains(to_token) {
                    continue;
                }

                let mut new_path = entry.path.clone();
                new_path.push((entry.current.clone(), to_token.clone(), pools.clone()));

                if to_token == dest {
                    let hops = new_path
                        .into_iter()
                        .map(|(tin, tout, p)| PathHop {
                            token_in: tin,
                            token_out: tout,
                            pools: p,
                        })
                        .collect();
                    results.push(hops);
                } else {
                    let mut new_visited = entry.visited.clone();
                    new_visited.push(to_token.clone());
                    queue.push_back(QueueEntry {
                        current: to_token.clone(),
                        path: new_path,
                        visited: new_visited,
                    });
                }
            }
        }
    }

    results
}

// ─── Path Evaluation ─────────────────────────────────────────────────────────

/// Evaluate a path: for each hop, split optimally among available pools.
/// Returns an empty Vec when any hop can't fully consume its input — e.g. all
/// the hop's capped pools are saturated and CP alternatives can't soak the
/// remainder, or the route's pool/step budget would be exceeded. Caller
/// treats empty as "this path is infeasible".
fn evaluate_path(
    path: &[PathHop],
    input_amount: &BigInt,
    limits: &RoutingLimits,
) -> Vec<HopResult> {
    EVAL_COUNT.with(|c| c.set(c.get() + 1));
    let mut results = Vec::new();
    let mut current_amount = input_amount.clone();
    // Reserve ≥1 step+pool for each remaining hop so we can't blow the budget
    // on the first hop and starve the rest.
    let mut steps_remaining = limits.max_steps;
    let mut pools_remaining = limits.max_pools;

    for (hop_idx, hop) in path.iter().enumerate() {
        let n_remaining_after = path.len() - hop_idx - 1;
        let max_splits_here = steps_remaining
            .saturating_sub(n_remaining_after)
            .min(pools_remaining.saturating_sub(n_remaining_after))
            .max(1);

        let splits = if hop.pools.len() == 1 || max_splits_here == 1 {
            // Single-pool hop OR budget allows only one split: pick the
            // best single pool for current_amount and route everything
            // through it. For a banded band, this guards against
            // overrun; CP/CS pass unconditionally.
            let candidates: Vec<&PoolView> =
                hop.pools.iter().filter(|p| pool_can_absorb(p, &current_amount)).collect();
            if candidates.is_empty() {
                return Vec::new();
            }
            let best = candidates
                .iter()
                .max_by_key(|p| pool_output(p, &current_amount))
                .copied()
                .expect("candidates non-empty");
            let out = pool_output(best, &current_amount);
            vec![SplitEntry {
                pool: best.clone(),
                input_amount: current_amount.clone(),
                output_amount: out,
            }]
        } else {
            let mut s = optimize_split(&hop.pools, &current_amount);
            // Cap by per-hop budget: if the unconstrained optimizer chose
            // more pools than this hop is allowed, keep only the largest
            // allocations and re-optimize over those.
            if s.len() > max_splits_here {
                s.sort_by(|a, b| b.input_amount.cmp(&a.input_amount));
                let kept_pools: Vec<PoolView> =
                    s.iter().take(max_splits_here).map(|e| e.pool.clone()).collect();
                s = optimize_split(&kept_pools, &current_amount);
            }
            // optimize_split may return undersized allocations when band caps
            // prevent fully absorbing current_amount. Reject the path in that
            // case — the order can't fill via this routing.
            let total_in: BigInt = s.iter().fold(BigInt::from(0), |a, e| &a + &e.input_amount);
            if total_in < current_amount {
                return Vec::new();
            }
            s
        };

        // Charge this hop's actual splits against the remaining budget.
        steps_remaining = steps_remaining.saturating_sub(splits.len());
        pools_remaining = pools_remaining.saturating_sub(splits.len());

        let total_out: BigInt = splits.iter().fold(BigInt::from(0), |a, s| &a + &s.output_amount);

        results.push(HopResult {
            input_token: hop.token_in.clone(),
            output_token: hop.token_out.clone(),
            splits,
            total_output: total_out.clone(),
        });

        current_amount = total_out;
    }

    results
}

// ─── Main Router ─────────────────────────────────────────────────────────────

/// Find the optimal route from input_token to output_token.
///
/// Tries all paths up to 4 hops, evaluates each with optimal splitting,
/// and returns the best one. Also computes "naive" output (best single
/// direct pool, no multi-hop, no split).
/// One path evaluated at a given input: the hops, the output, and whether
/// the result respects the route limits.
struct PathEval {
    idx: usize,
    hops: Vec<HopResult>,
    out: BigInt,
    within_limits: bool,
}

/// Evaluate every path at `amount`. This is the expensive pass — one
/// `optimize_split` per hop per path — and it is made ONCE per route call
/// and shared by the single-route pick and the blend's ranking.
fn evaluate_paths_at(
    paths: &[Vec<PathHop>],
    amount: &BigInt,
    limits: &RoutingLimits,
) -> Vec<PathEval> {
    paths
        .iter()
        .enumerate()
        .map(|(idx, path)| {
            let hops = evaluate_path(path, amount, limits);
            let out =
                hops.last().map(|h| h.total_output.clone()).unwrap_or_else(|| BigInt::from(0));
            // Final safety check (evaluate_path enforces budgets but pool count
            // is only known once every hop has split).
            let distinct_pools: std::collections::BTreeSet<_> =
                hops.iter().flat_map(|h| h.splits.iter().map(|s| s.pool.ident.clone())).collect();
            let total_steps: usize = hops.iter().map(|h| h.splits.len()).sum();
            let within_limits =
                distinct_pools.len() <= limits.max_pools && total_steps <= limits.max_steps;
            PathEval {
                idx,
                hops,
                out,
                within_limits,
            }
        })
        .collect()
}

/// The winner-take-all route: the path with the most output among those
/// within the limits, with the best direct single-pool output recorded as
/// the naive baseline. `None` when no path produces anything.
fn pick_single(
    graph: &PoolGraph,
    evals: &[PathEval],
    input_token: &AssetClass,
    output_token: &AssetClass,
    amount: &BigInt,
) -> Option<RoutingPlan> {
    let mut best: Option<&PathEval> = None;
    for e in evals {
        if !e.within_limits {
            continue;
        }
        if e.out > best.map(|b| b.out.clone()).unwrap_or_else(|| BigInt::from(0)) {
            best = Some(e);
        }
    }
    let best = best?;
    let mut plan = RoutingPlan {
        hops: best.hops.clone(),
        total_input: amount.clone(),
        total_output: best.out.clone(),
        naive_output: BigInt::from(0),
    };
    if let Some(edges) = graph.get(input_token)
        && let Some(direct_pools) = edges.get(output_token)
    {
        for pool in direct_pools {
            let out = pool_output(pool, amount);
            if out > plan.naive_output {
                plan.naive_output = out;
            }
        }
    }
    Some(plan)
}

pub fn find_optimal_route(
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
    conversions: &[crate::sundaev4::conversions::ConversionEdge],
    input_token: &AssetClass,
    output_token: &AssetClass,
    amount: &BigInt,
    limits: RoutingLimits,
) -> Option<RoutingPlan> {
    let graph = build_graph(pools, conversions);
    let max_depth = 4.min(limits.max_pools.max(1)).min(limits.max_steps.max(1));
    let paths = find_paths(&graph, input_token, output_token, max_depth);
    if paths.is_empty() {
        return None;
    }
    let evals = evaluate_paths_at(&paths, amount, &limits);
    pick_single(&graph, &evals, input_token, output_token, amount)
}

#[derive(Clone, Debug)]
pub struct BlendedRoute {
    /// Branches with positive allocation, best-output first.
    pub branches: Vec<RoutingPlan>,
    /// Not read: consumers take each branch's own `total_input`.
    #[expect(dead_code)]
    pub total_input: BigInt,
    pub total_output: BigInt,
}

impl BlendedRoute {
    /// The plan is a plain single path — the shape every downstream consumer
    /// already understands.
    pub fn as_single(&self) -> Option<&RoutingPlan> {
        match self.branches.as_slice() {
            [only] => Some(only),
            _ => None,
        }
    }
}

/// Collapse a routed plan to a strictly serial single-split chain: keep each
/// hop's largest split and send the full flow through it. The deployed route
/// constraint can only attest a serial pool chain, so route-module orders
/// need this shape whenever the optimizer split a hop across pools (e.g.
/// two pools on the same pair). Per-split output amounts become stale
/// estimates — the accumulator recomputes actual dys against running pool
/// state and enforces min_received on the result, so a collapse that
/// under-delivers simply fails admission. Returns `None` if any kept split
/// is a conversion edge (unrepresentable in the route redeemer).
pub fn collapse_to_serial(plan: &RoutingPlan, input: &BigInt) -> Option<RoutingPlan> {
    let mut hops = Vec::with_capacity(plan.hops.len());
    for (hop_idx, hop) in plan.hops.iter().enumerate() {
        let best = hop.splits.iter().max_by(|a, b| a.input_amount.cmp(&b.input_amount))?;
        if matches!(best.pool.view_type, PoolViewType::Conversion { .. }) {
            return None;
        }
        // Only the entry hop's input_amount is read downstream (later
        // single-split hops cascade the previous hop's actual output).
        let hop_input = if hop_idx == 0 {
            input.clone()
        } else {
            best.input_amount.clone()
        };
        // Collapsing routes the WHOLE hop flow through this one pool, which can
        // be far more than the split it was allocated (the optimizer split the
        // hop precisely because no single pool could absorb it all). If the
        // chosen pool can't take the collapsed input, there is no valid serial
        // single-split chain — reject so the caller skips the order rather than
        // handing the accumulator an over-draining leg (a route-module order
        // can't blend across pools, so it genuinely can't be served here).
        if !pool_can_absorb(&best.pool, &hop_input) {
            return None;
        }
        // The kept split's stored output is a stale estimate at its *original*
        // (smaller) allocation; recompute honestly at the collapsed input so
        // total_output isn't a lie the min_received check would rely on.
        let hop_output = pool_output(&best.pool, &hop_input);
        hops.push(HopResult {
            input_token: hop.input_token.clone(),
            output_token: hop.output_token.clone(),
            splits: vec![SplitEntry {
                pool: best.pool.clone(),
                input_amount: hop_input,
                output_amount: hop_output.clone(),
            }],
            total_output: hop_output,
        });
    }
    let total_output = hops.last()?.total_output.clone();
    Some(RoutingPlan {
        hops,
        total_input: input.clone(),
        total_output,
        naive_output: plan.naive_output.clone(),
    })
}

/// The distinct pool/edge idents a path's hops could touch (candidate set —
/// conservative: `optimize_split` may end up allocating 0 to some of them).
fn path_ident_set(path: &[PathHop]) -> std::collections::BTreeSet<Ident> {
    path.iter().flat_map(|h| h.pools.iter().map(|p| p.ident.clone())).collect()
}

// ── Route-cost instrumentation ──────────────────────────────────────────
//
// The scooper's per-order cost is dominated by this function, and NOTHING
// measured it: on 2026-10-07 preview sat at 100% CPU dispatching an order
// every 16-63s while three successive "fixes" targeted functions that
// looked hot and were not. A benchmark of the function in isolation gave
// 51ms per call at 48 pools, which is nowhere near what production paid,
// so the multiplier has to be either how many times it is called per
// order or how many `evaluate_path` probes one call makes. Both are
// recorded here, per call, and the scooper drains them into metrics.

/// Where routing spends its time, process-wide, for the benchmark and the
/// metrics endpoint. Cumulative; `drain_split_profile` resets the split
/// counters for the bench, the exporter reads them as counters.
pub struct RouterProfile {
    pub split_calls: AtomicU64,
    pub split_rounds: AtomicU64,
    pub pool_outputs: AtomicU64,
    pub split_ns: AtomicU64,
    /// Ladders built (cache misses in `ladder_for`) and the time it took,
    /// fill curves included once they are first read.
    pub ladder_builds: AtomicU64,
    pub ladder_build_ns: AtomicU64,
    pub fill_curve_builds: AtomicU64,
    pub fill_curve_ns: AtomicU64,
    /// Fill curves that came back EMPTY (a state off the ladder): every
    /// λ-round on such a pool falls back to a `max_dx_in_band` solve.
    pub fill_curve_empty: AtomicU64,
}
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
pub static ROUTER_PROFILE: RouterProfile = RouterProfile {
    split_calls: AtomicU64::new(0),
    split_rounds: AtomicU64::new(0),
    pool_outputs: AtomicU64::new(0),
    split_ns: AtomicU64::new(0),
    ladder_builds: AtomicU64::new(0),
    ladder_build_ns: AtomicU64::new(0),
    fill_curve_builds: AtomicU64::new(0),
    fill_curve_ns: AtomicU64::new(0),
    fill_curve_empty: AtomicU64::new(0),
};
fn bump(c: &AtomicU64, n: u64) {
    c.fetch_add(n, AtomicOrdering::Relaxed);
}
thread_local! {
    static EVAL_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ROUTE_STATS: std::cell::RefCell<Vec<RouteStat>> = const { std::cell::RefCell::new(Vec::new()) };
}
const ROUTE_STATS_CAP: usize = 4096;

/// One `find_blended_route` call: wall time, `evaluate_path` probes it
/// made, pools it was given, branches it returned.
#[derive(Debug, Clone, Copy)]
pub struct RouteStat {
    pub secs: f64,
    pub evals: u64,
    /// Kept for the `Debug` form of a stat; no metric reads it.
    #[allow(dead_code)]
    pub pools: usize,
    /// Kept for the `Debug` form of a stat; the router tests read it.
    #[cfg_attr(not(test), allow(dead_code))]
    pub branches: usize,
    /// Paths `find_paths` enumerated — every one is fully evaluated to be
    /// ranked, so this is the multiplier on the ranking pass.
    pub paths: usize,
}
thread_local! {
    static LAST_PATHS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The most pools `find_narrowest_route` caps a route to. Past it, the
/// caller takes the best split.
pub const NARROW_MAX_POOLS: usize = 3;

/// Route `amount` through as few pools as `accept` takes: a cap of 1 pool
/// and 1 split step, then 2, up to `NARROW_MAX_POOLS` and `limits`. Each
/// capped route found goes to `accept` (which checks the order's floor and
/// adds it); the first it takes ends the search. Returns the cap of that
/// route, or `None` if `accept` took none.
pub fn find_narrowest_route(
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
    conversions: &[crate::sundaev4::conversions::ConversionEdge],
    input_token: &AssetClass,
    output_token: &AssetClass,
    amount: &BigInt,
    limits: RoutingLimits,
    mut accept: impl FnMut(&BlendedRoute) -> bool,
) -> Option<usize> {
    let most = NARROW_MAX_POOLS.min(limits.max_pools).min(limits.max_steps);
    for cap in 1..=most {
        let capped = RoutingLimits {
            max_pools: cap,
            max_steps: cap,
        };
        if let Some(route) = find_blended_route(
            pools,
            conversions,
            input_token,
            output_token,
            amount,
            capped,
        ) && accept(&route)
        {
            return Some(cap);
        }
    }
    None
}

/// Take the route stats recorded since the last drain.
pub fn drain_route_stats() -> Vec<RouteStat> {
    ROUTE_STATS.with(|v| std::mem::take(&mut *v.borrow_mut()))
}

/// Find the optimal allocation of `amount` across parallel routes over the
/// whole edge graph (pools + conversion edges).
///
/// Path-level generalization of `optimize_split`: enumerate paths, keep a
/// pool-disjoint set of the strongest candidates, then water-fill the input
/// across them in chunks, always feeding the path with the best marginal
/// output. Path output curves are concave (compositions and sums of concave
/// hop curves), so chunked greedy is optimal to chunk granularity — and
/// all-in-one-path is itself a chunked allocation, so the blend can only
/// match or beat `find_optimal_route`'s winner-take-all answer. Falls back
/// to that single-path answer whenever blending is infeasible (shared
/// pools, budget limits) or doesn't help.
pub fn find_blended_route(
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
    conversions: &[crate::sundaev4::conversions::ConversionEdge],
    input_token: &AssetClass,
    output_token: &AssetClass,
    amount: &BigInt,
    limits: RoutingLimits,
) -> Option<BlendedRoute> {
    let before = EVAL_COUNT.with(|c| c.get());
    let t0 = std::time::Instant::now();
    let out = find_blended_route_inner(
        pools,
        conversions,
        input_token,
        output_token,
        amount,
        limits,
    );
    let stat = RouteStat {
        secs: t0.elapsed().as_secs_f64(),
        evals: EVAL_COUNT.with(|c| c.get()) - before,
        pools: pools.len(),
        branches: out.as_ref().map(|b| b.branches.len()).unwrap_or(0),
        paths: LAST_PATHS.with(|c| c.replace(0)),
    };
    ROUTE_STATS.with(|v| {
        let mut v = v.borrow_mut();
        if v.len() >= ROUTE_STATS_CAP {
            v.clear();
        }
        v.push(stat);
    });
    out
}

/// Water-fill `amount` across the chosen paths, then refine the split.
///
/// Returns one `RoutingPlan` per branch with a positive allocation, sorted
/// by output, or `None` when a branch that priced during allocation does
/// not evaluate at its final size.
fn water_fill(
    paths: &[Vec<PathHop>],
    chosen: &[usize],
    amount: &BigInt,
    chunk: &BigInt,
    chunks: u64,
    limits: &RoutingLimits,
) -> Option<Vec<RoutingPlan>> {
    // `out_at` is a pure function of (path, allocation), and both loops
    // below ask it the same questions over and over.
    //
    // The chunk loop re-prices EVERY path at `alloc + chunk` on all 64
    // steps, but only the winner's allocation changes, so the other P-1
    // trials are identical to the previous step's. The refinement loop
    // then probes `alloc +/- delta` across every ordered pair of paths,
    // restarting the whole scan on each improvement, so it re-prices
    // allocations it has already priced — up to 64 rounds x P^2 x 2
    // evaluations, which for four paths is ~2048 against the chunk loop's
    // 256.
    //
    // Each `evaluate_path` runs `optimize_split` per hop. Memoising here
    // collapses both loops to the distinct allocations actually tried.
    let memo: std::cell::RefCell<std::collections::BTreeMap<(usize, BigInt), BigInt>> =
        std::cell::RefCell::new(std::collections::BTreeMap::new());
    let out_at = |path_idx: usize, alloc: &BigInt| -> BigInt {
        if !alloc.is_positive() {
            return BigInt::from(0);
        }
        let key = (path_idx, alloc.clone());
        if let Some(v) = memo.borrow().get(&key) {
            return v.clone();
        }
        let v = evaluate_path(&paths[path_idx], alloc, limits)
            .last()
            .map(|h| h.total_output.clone())
            .unwrap_or_else(|| BigInt::from(0));
        memo.borrow_mut().insert(key, v.clone());
        v
    };
    let mut alloc: Vec<BigInt> = chosen.iter().map(|_| BigInt::from(0)).collect();
    let mut cur_out: Vec<BigInt> = alloc.clone();
    let mut remaining = amount.clone();
    for step in 0..chunks {
        // Last chunk absorbs the division remainder so value is conserved.
        let this_chunk = if step == chunks - 1 {
            remaining.clone()
        } else {
            chunk.clone()
        };
        let mut best: Option<(usize, BigInt, BigInt)> = None; // (idx, new_out, gain)
        for (ci, path_idx) in chosen.iter().enumerate() {
            let trial = &alloc[ci] + &this_chunk;
            let new_out = out_at(*path_idx, &trial);
            let gain = &new_out - &cur_out[ci];
            let better = match &best {
                Some((_, _, bg)) => &gain > bg,
                None => true,
            };
            if better {
                best = Some((ci, new_out, gain));
            }
        }
        let (ci, new_out, _) = best.expect("chosen is non-empty");
        alloc[ci] = &alloc[ci] + &this_chunk;
        cur_out[ci] = new_out;
        remaining = &remaining - &this_chunk;
    }

    // Refine the greedy split: move an eighth of a chunk between branches
    // while the total output improves. Bounded, so a flat optimum ends it.
    {
        let delta = chunk / &BigInt::from(8);
        if delta.is_positive() {
            let mut rounds = 0;
            'refine: while rounds < 64 {
                rounds += 1;
                for from in 0..alloc.len() {
                    if alloc[from] < delta {
                        continue;
                    }
                    for to in 0..alloc.len() {
                        if to == from {
                            continue;
                        }
                        let new_from = out_at(chosen[from], &(&alloc[from] - &delta));
                        let new_to = out_at(chosen[to], &(&alloc[to] + &delta));
                        let before = &cur_out[from] + &cur_out[to];
                        let after = &new_from + &new_to;
                        if after > before {
                            alloc[from] = &alloc[from] - &delta;
                            alloc[to] = &alloc[to] + &delta;
                            cur_out[from] = new_from;
                            cur_out[to] = new_to;
                            continue 'refine;
                        }
                    }
                }
                // No move improved the total: the split is at a local optimum.
                break;
            }
        }
    }

    // Materialize branches with positive allocation.
    let mut branches: Vec<RoutingPlan> = Vec::new();
    for (ci, path_idx) in chosen.iter().enumerate() {
        if !alloc[ci].is_positive() {
            continue;
        }
        let hops = evaluate_path(&paths[*path_idx], &alloc[ci], limits);
        // A branch that evaluated fine during allocation must still
        // evaluate at its final size; if not, play it safe.
        let out = hops.last().map(|h| h.total_output.clone())?;
        branches.push(RoutingPlan {
            hops,
            total_input: alloc[ci].clone(),
            total_output: out,
            naive_output: BigInt::from(0),
        });
    }
    branches.sort_by(|a, b| b.total_output.cmp(&a.total_output));
    Some(branches)
}

fn find_blended_route_inner(
    pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>,
    conversions: &[crate::sundaev4::conversions::ConversionEdge],
    input_token: &AssetClass,
    output_token: &AssetClass,
    amount: &BigInt,
    limits: RoutingLimits,
) -> Option<BlendedRoute> {
    /// Cap on parallel branches: each costs pool touches, transcript
    /// entries, and ex-units; past a few the marginal gain is noise.
    const MAX_BRANCHES: usize = 4;
    /// Allocation granularity. 64 chunks ≈ 1.6% resolution — comfortably
    /// finer than pool fees; doubling it doubles evaluate_path calls.
    const CHUNKS: u64 = 64;

    // The winner-take-all answer is both our fallback and our baseline.
    //
    // Enumerate and evaluate the paths ONCE. `find_optimal_route` used to
    // do all of this inside itself, and then this function built the graph
    // again, enumerated the same paths again, and fully evaluated every one
    // of them again to rank them: twice the `evaluate_path` work and twice
    // the `build_graph` per call, for identical answers. On preview with 48
    // pools that was 2.77s and 157 evaluations per call, and a cycle routes
    // every pending order before it builds anything.
    let graph = build_graph(pools, conversions);
    let max_depth = 4.min(limits.max_pools.max(1)).min(limits.max_steps.max(1));
    let paths = find_paths(&graph, input_token, output_token, max_depth);
    LAST_PATHS.with(|c| c.set(paths.len()));
    let evals = evaluate_paths_at(&paths, amount, &limits);
    let single = pick_single(&graph, &evals, input_token, output_token, amount);
    let single_plan = |plan: RoutingPlan| -> BlendedRoute {
        BlendedRoute {
            total_input: plan.total_input.clone(),
            total_output: plan.total_output.clone(),
            branches: vec![plan],
        }
    };

    if paths.len() < 2 {
        return single.map(single_plan);
    }

    // Rank paths by one chunk's output, the marginal the water-fill below
    // allocates on, then greedily keep the strongest pairwise pool-disjoint
    // ones. Disjointness is what makes branch evaluations independent (a
    // shared pool would let both branches count the same depth twice).
    // Output at the full amount is no rank: it puts a path that absorbs the
    // whole amount but loses most of it ahead of a better path that only
    // lacks depth, and the latter is then excluded for sharing a pool, or
    // for want of a branch slot, while the former gets no allocation
    // (ported from scooper-v2 PR #102).
    let mut ranked: Vec<(usize, BigInt)> = evals
        .iter()
        .filter_map(|e| {
            let out = evaluate_path(&paths[e.idx], &(amount / &BigInt::from(CHUNKS)), &limits)
                .last()
                .map(|h| h.total_output.clone())?;
            out.is_positive().then_some((e.idx, out))
        })
        .collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1));

    let mut chosen: Vec<usize> = Vec::new();
    let mut used_idents: std::collections::BTreeSet<Ident> = Default::default();
    for (i, _) in &ranked {
        if chosen.len() >= MAX_BRANCHES {
            break;
        }
        let idents = path_ident_set(&paths[*i]);
        if idents.is_disjoint(&used_idents) {
            used_idents.extend(idents);
            chosen.push(*i);
        }
    }
    if chosen.len() < 2 {
        return single.map(single_plan);
    }

    let chunk = amount / &BigInt::from(CHUNKS);
    if !chunk.is_positive() {
        return single.map(single_plan);
    }

    // Allocate across the chosen paths, then check the order's pool and
    // step budget. A blend that over-spends the budget is repaired IN
    // PLACE: drop the weakest pool from the chosen paths and allocate
    // again. This used to remove the pool from the whole pool set and call
    // `find_blended_route` recursively — a graph build, a path enumeration
    // and a full allocation per removed pool, which the benchmark showed as
    // 1.5–3.5 seconds per call at 200–400 pools and four hops. Only real
    // (map) pools are prunable; conversion edges are not, so they are
    // skipped. Each repair round removes one pool, so the loop is bounded
    // by the number of pools the first allocation touched.
    // The single route's path: the one that absorbs the whole amount on
    // its own. Ranked by one chunk's output it may have lost its slot to
    // cheaper paths that, together, lack the depth for the order.
    let single_idx =
        evals.iter().filter(|e| e.within_limits).max_by(|a, b| a.out.cmp(&b.out)).map(|e| e.idx);
    let mut paths = paths;
    let mut branches: Vec<RoutingPlan>;
    let mut gave_single_a_slot = false;
    loop {
        let filled = match water_fill(&paths, &chosen, amount, &chunk, CHUNKS, &limits) {
            Some(filled) => filled,
            None => {
                // The chosen paths cannot absorb the amount together. Rather
                // than fall back on the single route alone, give it a slot:
                // drop the chosen paths it shares a pool with (branches must
                // stay disjoint), append it, and fill again. Once; a second
                // failure falls back as before. (PR #102's depth fallback.)
                if let Some(si) = single_idx
                    && !gave_single_a_slot
                    && !chosen.contains(&si)
                {
                    gave_single_a_slot = true;
                    let single_idents = path_ident_set(&paths[si]);
                    chosen.retain(|i| path_ident_set(&paths[*i]).is_disjoint(&single_idents));
                    if chosen.len() >= MAX_BRANCHES {
                        chosen.pop();
                    }
                    chosen.push(si);
                    if chosen.len() >= 2 {
                        continue;
                    }
                }
                return single.map(single_plan);
            }
        };
        branches = filled;

        // Aggregate budget check across branches (disjoint ⇒ sums are exact).
        let distinct_pools: std::collections::BTreeSet<Ident> = branches
            .iter()
            .flat_map(|b| b.hops.iter())
            .flat_map(|h| h.splits.iter().map(|sp| sp.pool.ident.clone()))
            .collect();
        let total_steps: usize =
            branches.iter().flat_map(|b| b.hops.iter()).map(|h| h.splits.len()).sum();
        if distinct_pools.len() <= limits.max_pools && total_steps <= limits.max_steps {
            break;
        }

        // Over budget: the pool that contributed the least output goes.
        let mut contrib: std::collections::BTreeMap<Ident, BigInt> = Default::default();
        for b in &branches {
            for h in &b.hops {
                for sp in &h.splits {
                    if pools.contains_key(&sp.pool.ident) {
                        let e =
                            contrib.entry(sp.pool.ident.clone()).or_insert_with(|| BigInt::from(0));
                        *e = &*e + &sp.output_amount;
                    }
                }
            }
        }
        let Some((weakest, _)) = contrib.into_iter().min_by(|a, b| a.1.cmp(&b.1)) else {
            return single.map(single_plan);
        };
        for path in paths.iter_mut() {
            for hop in path.iter_mut() {
                hop.pools.retain(|p| p.ident != weakest);
            }
        }
        // A path with a hop left empty cannot carry anything any more.
        chosen.retain(|i| paths[*i].iter().all(|h| !h.pools.is_empty()));
        if chosen.len() < 2 {
            return single.map(single_plan);
        }
    }

    let total_output: BigInt = branches.iter().fold(BigInt::from(0), |a, b| &a + &b.total_output);
    // Paranoia: integer flooring at chunk boundaries could in principle land
    // a hair under the all-in answer; never return a worse blend.
    if branches.len() < 2 || single.as_ref().is_some_and(|s| total_output <= s.total_output) {
        return single.map(single_plan);
    }

    Some(BlendedRoute {
        total_input: amount.clone(),
        total_output,
        branches,
    })
}

/// Check whether a route is "interesting" (multi-hop or split).
/// Returns true if the route has >1 hop or any hop has >1 split.
/// Used in tests.
#[cfg(test)]
pub fn is_routed(plan: &RoutingPlan) -> bool {
    if plan.hops.len() > 1 {
        return true;
    }
    plan.hops.iter().any(|h| h.splits.len() > 1)
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cardano_types::{TransactionInput, Value};
    use crate::sundaev4::types::PoolDatum;

    fn ada() -> AssetClass {
        AssetClass {
            policy: vec![],
            token: vec![],
        }
    }

    fn token(id: u8) -> AssetClass {
        AssetClass {
            policy: vec![id],
            token: vec![id],
        }
    }

    fn make_pool(
        ident_byte: u8,
        asset_a: AssetClass,
        reserve_a: i64,
        asset_b: AssetClass,
        reserve_b: i64,
    ) -> (Ident, Arc<SundaeV4Pool>) {
        let mut value = Value::default();
        value.insert(&asset_a, BigInt::from(reserve_a));
        value.insert(&asset_b, BigInt::from(reserve_b));
        let ident = Ident::new(&[ident_byte]);

        let pool = Arc::new(SundaeV4Pool {
            input: TransactionInput::new([ident_byte; 32].into(), 0),
            address: Vec::new(),
            value,
            pool_datum: PoolDatum {
                assets: vec![
                    (asset_a, BigInt::from(reserve_a)),
                    (asset_b, BigInt::from(reserve_b)),
                ],
                total_lp: BigInt::from(1_000_000),
                circulating_lp: BigInt::from(500_000),
                preminted_lp: BigInt::from(500_000),
                identifier: ident.clone(),
                actions: vec![],
                module_state: vec![],
                min_surplus: BigInt::from(0),
                extension: crate::sundaev4::types::plutus_void(),
            },
            pool_type: crate::sundaev4::types::PoolType::ConstantProduct {
                fee: crate::sundaev4::types::Rational {
                    num: BigInt::from(3),
                    den: BigInt::from(1000),
                },
            },
            slot: 100,
            fee_split_config: None,
        });

        (ident, pool)
    }

    /// Test 1: Split across 2 CP pools (matching TS test 3)
    #[test]
    fn test_split_two_cp_pools_small() {
        let mut pools = BTreeMap::new();
        let (id1, pool1) = make_pool(0x01, token(0xAA), 10_000_000, token(0xBB), 10_000_000);
        let (id2, pool2) = make_pool(0x02, token(0xAA), 1_000_000, token(0xBB), 1_000_000);
        pools.insert(id1, pool1);
        pools.insert(id2, pool2);

        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xBB),
            &BigInt::from(1000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        // Small amount: split barely helps, expect ~996
        assert_eq!(plan.total_output, BigInt::from(996));
        assert_eq!(plan.naive_output, BigInt::from(996));
    }

    /// Test 2: Split across 2 CP pools with large amount (matching TS test 3)
    #[test]
    fn test_split_two_cp_pools_large() {
        let mut pools = BTreeMap::new();
        let (id1, pool1) = make_pool(0x01, token(0xAA), 10_000_000, token(0xBB), 10_000_000);
        let (id2, pool2) = make_pool(0x02, token(0xAA), 1_000_000, token(0xBB), 1_000_000);
        pools.insert(id1, pool1);
        pools.insert(id2, pool2);

        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xBB),
            &BigInt::from(1_000_000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        // Large amount: splitting helps significantly
        // TS: split=914145, naive=906610
        assert_eq!(plan.total_output, BigInt::from(914145));
        assert_eq!(plan.naive_output, BigInt::from(906610));
    }

    /// Test 3: Multi-hop A→ADA→B
    #[test]
    fn test_multi_hop() {
        let mut pools = BTreeMap::new();
        let (id1, pool1) = make_pool(0x01, ada(), 1_000_000, token(0xAA), 1_000_000);
        let (id2, pool2) = make_pool(0x02, ada(), 1_000_000, token(0xBB), 1_000_000);
        pools.insert(id1, pool1);
        pools.insert(id2, pool2);

        // Swap TOKENA → TOKENB (no direct pool, must go via ADA)
        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xBB),
            &BigInt::from(10_000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        assert_eq!(plan.hops.len(), 2);
        assert!(plan.total_output.is_positive());
        // No direct pool, so naive=0
        assert_eq!(plan.naive_output, BigInt::from(0));
        assert!(is_routed(&plan));
    }

    /// Test 4: Direct single pool — route should exist but not be "routed"
    #[test]
    fn test_direct_single_pool() {
        let mut pools = BTreeMap::new();
        let (id1, pool1) = make_pool(0x01, ada(), 1_000_000_000, token(0xAA), 1_000_000_000);
        pools.insert(id1, pool1);

        let route = find_optimal_route(
            &pools,
            &[],
            &ada(),
            &token(0xAA),
            &BigInt::from(10_000_000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        assert_eq!(plan.hops.len(), 1);
        assert_eq!(plan.hops[0].splits.len(), 1);
        assert!(!is_routed(&plan));
    }

    /// Test 5: Very large split (matching TS test 3: 5M input)
    #[test]
    fn test_split_very_large() {
        let mut pools = BTreeMap::new();
        let (id1, pool1) = make_pool(0x01, token(0xAA), 10_000_000, token(0xBB), 10_000_000);
        let (id2, pool2) = make_pool(0x02, token(0xAA), 1_000_000, token(0xBB), 1_000_000);
        pools.insert(id1, pool1);
        pools.insert(id2, pool2);

        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xBB),
            &BigInt::from(5_000_000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        // TS: split=3430403, naive=3326659
        assert_eq!(plan.total_output, BigInt::from(3430403));
        assert_eq!(plan.naive_output, BigInt::from(3326659));
    }

    /// Test 6: TS test 2 equivalent — multi-hop A→B→C (CP only)
    #[test]
    fn test_multi_hop_three_pools() {
        let mut pools = BTreeMap::new();
        let (id1, pool1) = make_pool(0x01, token(0xAA), 1_000_000, token(0xBB), 1_000_000);
        let (id2, pool2) = make_pool(0x02, token(0xBB), 1_000_000, token(0xCC), 1_000_000);
        let (id3, pool3) = make_pool(0x03, token(0xCC), 1_000_000, token(0xDD), 1_000_000);
        pools.insert(id1, pool1);
        pools.insert(id2, pool2);
        pools.insert(id3, pool3);

        // A → D through 3 hops
        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xDD),
            &BigInt::from(1000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        assert_eq!(plan.hops.len(), 3);
        // TS test 2 (all CP): A→B 1000→997, B→C 997→994, C→D 994→991
        // (TS uses CS for first hop which gives 997, our CP gives 996)
        // Verify positive output and 3 hops
        assert!(plan.total_output.is_positive());
        assert_eq!(plan.naive_output, BigInt::from(0)); // no direct pool
    }

    fn make_cs_pool(
        ident_byte: u8,
        assets: Vec<(AssetClass, i64)>,
        prices: Vec<i64>,
    ) -> (Ident, Arc<SundaeV4Pool>) {
        let mut value = Value::default();
        let mut datum_assets = Vec::new();
        for (asset, reserve) in &assets {
            value.insert(asset, BigInt::from(*reserve));
            datum_assets.push((asset.clone(), BigInt::from(*reserve)));
        }
        let ident = Ident::new(&[ident_byte]);

        let pool = Arc::new(SundaeV4Pool {
            input: TransactionInput::new([ident_byte; 32].into(), 0),
            address: Vec::new(),
            value,
            pool_datum: PoolDatum {
                assets: datum_assets,
                total_lp: BigInt::from(1_000_000),
                circulating_lp: BigInt::from(500_000),
                preminted_lp: BigInt::from(500_000),
                identifier: ident.clone(),
                actions: vec![],
                module_state: vec![],
                min_surplus: BigInt::from(0),
                extension: crate::sundaev4::types::plutus_void(),
            },
            pool_type: crate::sundaev4::types::PoolType::ConstantSum {
                prices: prices.iter().map(|&p| BigInt::from(p)).collect(),
                fee: crate::sundaev4::types::Rational {
                    num: BigInt::from(3),
                    den: BigInt::from(1000),
                },
                bounty_k: crate::sundaev4::types::Rational {
                    num: BigInt::from(0),
                    den: BigInt::from(1),
                },
                balance_fee: crate::sundaev4::types::Rational {
                    num: BigInt::from(0),
                    den: BigInt::from(1),
                },
            },
            slot: 100,
            fee_split_config: None,
        });

        (ident, pool)
    }

    /// Test 9: Direct CS pool swap
    #[test]
    fn test_cs_direct_swap() {
        let mut pools = BTreeMap::new();
        let (id, pool) = make_cs_pool(
            0x01,
            vec![(token(0xAA), 1_000_000), (token(0xBB), 1_000_000)],
            vec![1, 1],
        );
        pools.insert(id, pool);

        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xBB),
            &BigInt::from(10_000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        assert_eq!(plan.hops.len(), 1);
        // CS 1:1 with 3/1000 fee: dy = (10000*1 - floor(10000*1*3/1000)) / 1
        // = 10000 - 30 = 9970
        assert_eq!(plan.total_output, BigInt::from(9970));
    }

    /// Test 10: CS pool with asymmetric prices
    #[test]
    fn test_cs_asymmetric_prices() {
        let mut pools = BTreeMap::new();
        let (id, pool) = make_cs_pool(
            0x01,
            vec![(token(0xAA), 1_000_000), (token(0xBB), 2_000_000)],
            vec![2, 1],
        );
        pools.insert(id, pool);

        // Swap A→B: price_in=2, price_out=1
        // input_value = 1000 * 2 = 2000
        // v_increase = floor(2000 * 3 / 1000) = 6
        // dy = (2000 - 6) / 1 = 1994
        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xBB),
            &BigInt::from(1000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        assert_eq!(plan.total_output, BigInt::from(1994));
    }

    /// Test 11: Split between CS and CP pools (same pair).
    /// CS has a better rate (prices [3,1] → 3x output) but limited reserves,
    /// so the router should use CS first and overflow to CP.
    #[test]
    fn test_split_cs_and_cp() {
        let mut pools = BTreeMap::new();
        // CS pool: prices [3,1] (3x rate), 100k reserve of token BB
        let (id1, pool1) = make_cs_pool(
            0x01,
            vec![(token(0xAA), 1_000_000), (token(0xBB), 100_000)],
            vec![3, 1],
        );
        // CP pool: large reserves (10M each)
        let (id2, pool2) = make_pool(0x02, token(0xAA), 10_000_000, token(0xBB), 10_000_000);
        pools.insert(id1, pool1);
        pools.insert(id2, pool2);

        // 100k input. CS marginal ≈ 2.991 >> CP marginal ≈ 0.997.
        // CS should absorb ~33.4k (exhausting its 100k BB reserve at 3:1), rest to CP.
        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xBB),
            &BigInt::from(100_000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        assert_eq!(plan.hops.len(), 1);
        // The split should outperform CP-only.
        let cp_only = swap_math::cp_swap_result(
            &BigInt::from(10_000_000),
            &BigInt::from(10_000_000),
            &BigInt::from(100_000),
            3,
            1000,
        );
        assert!(
            plan.total_output > cp_only,
            "split should beat CP-only: {} vs {}",
            plan.total_output,
            cp_only
        );
        // Should actually split (use both pools)
        assert!(is_routed(&plan), "should split across CS and CP");
    }

    /// Test 12: CS multi-asset pool (3 assets) in router graph
    #[test]
    fn test_cs_3asset_routing() {
        let mut pools = BTreeMap::new();
        // 3-asset CS pool: A, B, C with prices [1, 2, 3]
        let (id, pool) = make_cs_pool(
            0x01,
            vec![
                (token(0xAA), 1_000_000),
                (token(0xBB), 1_000_000),
                (token(0xCC), 1_000_000),
            ],
            vec![1, 2, 3],
        );
        pools.insert(id, pool);

        // Swap A→C: price_in=1, price_out=3
        // input_value = 300 * 1 = 300
        // v_increase = floor(300 * 3 / 1000) = 0
        // dy = (300 - 0) / 3 = 100
        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xCC),
            &BigInt::from(300),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        assert_eq!(plan.total_output, BigInt::from(100));
    }

    /// Test 13: Multi-hop through CS pool
    #[test]
    fn test_multi_hop_via_cs() {
        let mut pools = BTreeMap::new();
        // CP: A→ADA
        let (id1, pool1) = make_pool(0x01, ada(), 1_000_000, token(0xAA), 1_000_000);
        // CS: ADA→B (1:1 stablecoin-like)
        let (id2, pool2) = make_cs_pool(
            0x02,
            vec![(ada(), 1_000_000), (token(0xBB), 1_000_000)],
            vec![1, 1],
        );
        pools.insert(id1, pool1);
        pools.insert(id2, pool2);

        // Swap A → B via ADA (CP then CS)
        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xBB),
            &BigInt::from(10_000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        assert_eq!(plan.hops.len(), 2);
        assert!(plan.total_output.is_positive());
        assert!(is_routed(&plan));
    }

    /// Test 14: CS marginal correctly prioritizes high-rate CS over CP
    #[test]
    fn test_cs_marginal_prioritization() {
        // CS pool with prices [2, 1]: marginal = 2 * 997/1000 ≈ 1.994
        // CP pool 1:1 with same reserves: marginal at 0 = 997/1000 ≈ 0.997
        // CS should be strongly preferred for small amounts.
        let mut pools = BTreeMap::new();
        let (id1, pool1) = make_cs_pool(
            0x01,
            vec![(token(0xAA), 1_000_000), (token(0xBB), 2_000_000)],
            vec![2, 1],
        );
        let (id2, pool2) = make_pool(0x02, token(0xAA), 1_000_000, token(0xBB), 1_000_000);
        pools.insert(id1, pool1);
        pools.insert(id2, pool2);

        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xAA),
            &token(0xBB),
            &BigInt::from(1000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_some());
        let plan = route.unwrap();
        // CS output: 1000*2 = 2000 input_value, v_increase=6, dy=1994
        // CP output: 1M*997/(1M+997) = 996
        // CS is much better, router should use CS
        assert_eq!(plan.total_output, BigInt::from(1994));
    }

    /// Test 7: No route possible
    #[test]
    fn test_no_route() {
        let mut pools = BTreeMap::new();
        let (id1, pool1) = make_pool(0x01, ada(), 1_000_000, token(0xAA), 1_000_000);
        pools.insert(id1, pool1);

        // Try to route between two tokens with no path
        let route = find_optimal_route(
            &pools,
            &[],
            &token(0xBB),
            &token(0xCC),
            &BigInt::from(1000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_none());
    }

    /// Test 8: Empty pool set
    #[test]
    fn test_empty_pools() {
        let pools = BTreeMap::new();
        let route = find_optimal_route(
            &pools,
            &[],
            &ada(),
            &token(0xAA),
            &BigInt::from(1000),
            RoutingLimits::unlimited(),
        );
        assert!(route.is_none());
    }

    fn adab() -> AssetClass {
        AssetClass {
            policy: vec![0xBB; 28],
            token: b"ADAb".to_vec(),
        }
    }

    fn mint_edge(max_input: Option<i64>) -> crate::sundaev4::conversions::ConversionEdge {
        crate::sundaev4::conversions::ConversionEdge {
            key: "butane:ADAb:mint".into(),
            from: ada(),
            to: adab(),
            rate_num: BigInt::from(1),
            rate_den: BigInt::from(1),
            fee_bps: 0,
            max_input: max_input.map(BigInt::from),
        }
    }

    /// The motivating scenario: swapping ADA→NIGHT where the deeper
    /// liquidity sits in an ADAb/NIGHT pool reachable through the free 1:1
    /// mint edge. The router must discover ADA→ADAb→NIGHT and prefer it
    /// when it beats the direct pool.
    ///
    /// NOTE: today the router picks the best single *path* and only splits
    /// within a hop (across pools quoting the same pair). Blending two
    /// different paths — e.g. 70% direct + 30% via the mint edge — needs a
    /// DAG-shaped plan, which collides with the pending route-redeemer
    /// contract redesign. When symmetric pools tie, the router returns the
    /// direct route; the blend upside is future work.
    #[test]
    fn test_conversion_edge_path_wins_when_deeper() {
        let night = token(9);
        // Direct pool is shallow; ADAb pool is 10x deeper.
        let (i1, p1) = make_pool(1, ada(), 400_000_000, night.clone(), 400_000_000);
        let (i2, p2) = make_pool(2, adab(), 4_000_000_000, night.clone(), 4_000_000_000);
        let pools: BTreeMap<Ident, Arc<SundaeV4Pool>> = [(i1, p1), (i2, p2)].into_iter().collect();

        let amount = BigInt::from(100_000_000);
        let direct_only = find_optimal_route(
            &pools,
            &[],
            &ada(),
            &night,
            &amount,
            RoutingLimits::unlimited(),
        )
        .expect("direct route exists");

        let with_edge = find_optimal_route(
            &pools,
            &[mint_edge(None)],
            &ada(),
            &night,
            &amount,
            RoutingLimits::unlimited(),
        )
        .expect("edge route exists");

        assert!(
            with_edge.total_output > direct_only.total_output,
            "the mint-edge path must beat the shallow direct pool: {} vs {}",
            with_edge.total_output,
            direct_only.total_output,
        );
        // The winning plan actually routes through the conversion edge.
        let conv_ident = conversion_ident("butane:ADAb:mint");
        let uses_edge =
            with_edge.hops.iter().any(|h| h.splits.iter().any(|sp| sp.pool.ident == conv_ident));
        assert!(uses_edge, "plan should route through the conversion edge");
        // Value conservation through the free 1:1 edge: hop 1 output equals
        // hop 2 input allocation.
        assert_eq!(with_edge.hops.len(), 2);
        assert_eq!(
            with_edge.hops[0].total_output,
            with_edge.hops[1].splits[0].input_amount
        );
    }

    /// A 1:1 zero-fee edge into a deeper pool: value is conserved through
    /// the conversion (output only shaved by pool fee/slippage, never by
    /// the edge itself).
    #[test]
    fn test_conversion_edge_output_math() {
        let view = PoolView {
            ident: conversion_ident("x"),
            reserve_in: BigInt::from(0),
            reserve_out: BigInt::from(u64::MAX),
            fee_num: 0,
            fee_den: 10_000,
            view_type: PoolViewType::Conversion {
                rate_num: BigInt::from(1),
                rate_den: BigInt::from(1),
                key: "x".into(),
            },
        };
        assert_eq!(
            pool_output(&view, &BigInt::from(123_456_789)),
            BigInt::from(123_456_789)
        );
        // 1% input fee
        let feed = PoolView {
            fee_num: 100,
            ..view.clone()
        };
        assert_eq!(
            pool_output(&feed, &BigInt::from(1_000_000)),
            BigInt::from(990_000)
        );
        // 2:1 rate
        let two = PoolView {
            view_type: PoolViewType::Conversion {
                rate_num: BigInt::from(2),
                rate_den: BigInt::from(1),
                key: "x".into(),
            },
            ..view
        };
        assert_eq!(pool_output(&two, &BigInt::from(5)), BigInt::from(10));
    }

    /// Depth-capped edge: the router must not push more through the edge
    /// than its max_input allows.
    #[test]
    fn test_conversion_edge_depth_cap() {
        let night = token(9);
        let (i1, p1) = make_pool(1, ada(), 1_000_000_000, night.clone(), 1_000_000_000);
        let (i2, p2) = make_pool(2, adab(), 1_000_000_000, night.clone(), 1_000_000_000);
        let pools: BTreeMap<Ident, Arc<SundaeV4Pool>> = [(i1, p1), (i2, p2)].into_iter().collect();

        let cap = 10_000_000i64;
        let plan = find_optimal_route(
            &pools,
            &[mint_edge(Some(cap))],
            &ada(),
            &night,
            &BigInt::from(100_000_000),
            RoutingLimits::unlimited(),
        )
        .expect("route exists");

        let conv_ident = conversion_ident("butane:ADAb:mint");
        for hop in &plan.hops {
            for sp in &hop.splits {
                if sp.pool.ident == conv_ident {
                    assert!(
                        sp.input_amount <= BigInt::from(cap),
                        "edge allocation {} exceeds cap {cap}",
                        sp.input_amount,
                    );
                }
            }
        }
    }

    /// Under a backlog the narrow search takes the fewest pools whose route
    /// the caller accepts: one pool when that clears the floor, two when
    /// only the split does, and none when nothing does.
    #[test]
    fn narrowest_route_takes_the_fewest_pools_the_caller_accepts() {
        let night = token(9);
        let (i1, p1) = make_pool(1, ada(), 1_000_000_000, night.clone(), 1_000_000_000);
        let (i2, p2) = make_pool(2, ada(), 1_000_000_000, night.clone(), 1_000_000_000);
        let pools: BTreeMap<Ident, Arc<SundaeV4Pool>> = [(i1, p1), (i2, p2)].into_iter().collect();
        let amount = BigInt::from(100_000_000);
        let pools_in = |route: &BlendedRoute| -> usize {
            route.branches.iter().flat_map(|b| &b.hops).map(|h| h.splits.len()).sum()
        };
        let narrowest = |floor: i64| {
            let mut taken = None;
            let cap = find_narrowest_route(
                &pools,
                &[],
                &ada(),
                &night,
                &amount,
                RoutingLimits::unlimited(),
                |route| {
                    let ok = route.total_output >= BigInt::from(floor);
                    if ok {
                        taken = Some((pools_in(route), route.total_output.clone()));
                    }
                    ok
                },
            );
            (cap, taken)
        };

        // One pool alone gives ~90.66M.
        let (cap, taken) = narrowest(90_000_000);
        assert_eq!(cap, Some(1));
        assert_eq!(taken.as_ref().map(|t| t.0), Some(1));
        // Only the split clears 93M (~95M): two pools.
        let (cap, taken) = narrowest(93_000_000);
        assert_eq!(cap, Some(2));
        let (used, out) = taken.unwrap();
        assert_eq!(used, 2);
        assert!(out >= BigInt::from(93_000_000));
        // Nothing clears 99M.
        assert_eq!(narrowest(99_000_000).0, None);
    }

    /// A pair with no shared pool still routes narrowly: through two
    /// pools, one per hop, by way of ADA.
    #[test]
    fn narrowest_route_takes_two_hops_when_no_pool_holds_the_pair() {
        let night = token(9);
        let day = token(8);
        let (i1, p1) = make_pool(1, ada(), 1_000_000_000, night.clone(), 1_000_000_000);
        let (i2, p2) = make_pool(2, ada(), 1_000_000_000, day.clone(), 1_000_000_000);
        let pools: BTreeMap<Ident, Arc<SundaeV4Pool>> = [(i1, p1), (i2, p2)].into_iter().collect();
        let mut hops = None;
        let cap = find_narrowest_route(
            &pools,
            &[],
            &night,
            &day,
            &BigInt::from(100_000_000),
            RoutingLimits::unlimited(),
            |route| {
                hops = Some(
                    route
                        .branches
                        .iter()
                        .map(|b| b.hops.iter().map(|h| h.splits.len()).collect::<Vec<_>>())
                        .collect::<Vec<_>>(),
                );
                route.total_output >= BigInt::from(1)
            },
        );
        assert_eq!(cap, Some(2));
        assert_eq!(hops, Some(vec![vec![1, 1]]));
    }

    /// The blend the single-path router can't express: two equal-depth
    /// disjoint routes tie at ~90.66M each all-in; splitting ~50/50 yields
    /// ~94.97M. find_blended_route must find it.
    #[test]
    fn test_blended_route_beats_winner_take_all() {
        let night = token(9);
        let (i1, p1) = make_pool(1, ada(), 1_000_000_000, night.clone(), 1_000_000_000);
        let (i2, p2) = make_pool(2, adab(), 1_000_000_000, night.clone(), 1_000_000_000);
        let pools: BTreeMap<Ident, Arc<SundaeV4Pool>> = [(i1, p1), (i2, p2)].into_iter().collect();
        let edges = [mint_edge(None)];
        let amount = BigInt::from(100_000_000);

        let single = find_optimal_route(
            &pools,
            &edges,
            &ada(),
            &night,
            &amount,
            RoutingLimits::unlimited(),
        )
        .unwrap();
        let blended = find_blended_route(
            &pools,
            &edges,
            &ada(),
            &night,
            &amount,
            RoutingLimits::unlimited(),
        )
        .unwrap();

        assert_eq!(blended.branches.len(), 2, "should split across both routes");
        assert!(
            blended.total_output > single.total_output,
            "blend {} must beat single {}",
            blended.total_output,
            single.total_output,
        );
        // ~50/50 on symmetric routes (chunk granularity: within ~2 chunks).
        let a0 = &blended.branches[0].total_input;
        let a1 = &blended.branches[1].total_input;
        assert_eq!(&(a0 + a1), &amount, "allocations must conserve the input");
        let diff = if a0 > a1 { a0 - a1 } else { a1 - a0 };
        assert!(
            diff <= BigInt::from(100_000_000u64 * 4 / 64),
            "symmetric routes should split near-evenly, diff {diff}",
        );
        // And the theoretical blend value for this shape.
        assert!(
            blended.total_output > BigInt::from(94_500_000),
            "expected ≈94.97M, got {}",
            blended.total_output,
        );
    }

    /// One viable route → identical to the single-path answer.
    #[test]
    fn test_blended_route_single_path_fallback() {
        let night = token(9);
        let (i1, p1) = make_pool(1, ada(), 1_000_000_000, night.clone(), 1_000_000_000);
        let pools: BTreeMap<Ident, Arc<SundaeV4Pool>> = [(i1, p1)].into_iter().collect();
        let amount = BigInt::from(50_000_000);

        let single = find_optimal_route(
            &pools,
            &[],
            &ada(),
            &night,
            &amount,
            RoutingLimits::unlimited(),
        )
        .unwrap();
        let blended = find_blended_route(
            &pools,
            &[],
            &ada(),
            &night,
            &amount,
            RoutingLimits::unlimited(),
        )
        .unwrap();
        assert_eq!(blended.branches.len(), 1);
        assert!(blended.as_single().is_some());
        assert_eq!(blended.total_output, single.total_output);
    }

    /// Paths that share a pool must not blend (their evaluations would
    /// double-count the shared depth): a 3-asset CS pool quotes both
    /// ADA→NIGHT and MID→NIGHT, and a CP pool provides ADA→MID. The
    /// two-hop path overlaps the direct path on the CS pool → fall back
    /// to the single best.
    #[test]
    fn test_blended_route_rejects_shared_pools() {
        let night = token(9);
        let mid = token(5);
        let (i1, p1) = make_cs_pool(
            1,
            vec![
                (ada(), 1_000_000_000),
                (mid.clone(), 1_000_000_000),
                (night.clone(), 1_000_000_000),
            ],
            vec![1, 1, 1],
        );
        let (i2, p2) = make_pool(2, ada(), 500_000_000, mid.clone(), 500_000_000);
        let pools: BTreeMap<Ident, Arc<SundaeV4Pool>> = [(i1, p1), (i2, p2)].into_iter().collect();
        let amount = BigInt::from(50_000_000);

        let blended = find_blended_route(
            &pools,
            &[],
            &ada(),
            &night,
            &amount,
            RoutingLimits::unlimited(),
        )
        .unwrap();
        assert_eq!(
            blended.branches.len(),
            1,
            "overlapping paths must not blend",
        );
    }

    /// Equal-price constant-sum pools tie on output, so the router picks the one
    /// the swap rebalances the most — free rebalancing that spares the LPs a
    /// bounty. The balanced pool is listed first, so the old "first wins"
    /// baseline would have taken it; the tie-break must route to the pool that's
    /// short the input asset instead.
    #[test]
    fn test_split_cs_prefers_more_imbalanced_pool() {
        let cs = |byte: u8, r_in: i64, r_out: i64| PoolView {
            ident: Ident::new(&[byte]),
            reserve_in: BigInt::from(r_in),
            reserve_out: BigInt::from(r_out),
            fee_num: 3,
            fee_den: 1000,
            view_type: PoolViewType::ConstantSum {
                price_in: BigInt::from(1),
                price_out: BigInt::from(1),
            },
        };
        // Both trade 1:1 at the same fee, so they quote the same output. The
        // first is balanced; the second is short the input asset (200k vs 1.8M),
        // so taking in the input asset rebalances it.
        let balanced = cs(0x01, 1_000_000, 1_000_000);
        let imbalanced = cs(0x02, 200_000, 1_800_000);
        let dx = BigInt::from(100_000);

        let splits = optimize_split(&[balanced.clone(), imbalanced.clone()], &dx);

        assert_eq!(splits.len(), 1, "equal-price CS pools should not split");
        assert_eq!(
            splits[0].pool.ident, imbalanced.ident,
            "should route to the more-imbalanced pool",
        );
        assert_eq!(splits[0].input_amount, dx);

        // The balanced pool scores negative (the swap unbalances it); the
        // short-input pool positive (the swap rebalances it).
        assert!(tiebreak_score(&balanced, &dx).is_negative());
        assert!(tiebreak_score(&imbalanced, &dx).is_positive());
    }

    /// A budget sized from a quote must buy back the plan it was sized for.
    ///
    /// The client computes `base_fee + (p-1)*cpp + (s-1)*cps` from the quote and
    /// locks it into the order; this inverts it. Before the inverse, dividing
    /// the whole budget by `cost_per_pool` charged the first pool twice, and a
    /// two-pool plan was routable only while `cpp <= base_fee + cps`.
    #[test]
    fn a_budget_buys_back_the_plan_it_was_sized_for() {
        const BASE_FEE: u64 = 1_280_000;
        for (cpp, cps) in [
            (1_000_000u64, 500_000u64),
            // Past the old ceiling of base_fee + cps = 1.78 ADA: these used to
            // make two-pool routes unroutable at any budget.
            (2_000_000, 500_000),
            (5_000_000, 1_000_000),
        ] {
            for pools in 1u64..=4 {
                for steps in pools..=6 {
                    let budget = BASE_FEE + (pools - 1) * cpp + (steps - 1) * cps;
                    let limits = RoutingLimits::from_budget(budget, BASE_FEE, cpp, cps);
                    assert!(
                        limits.max_pools >= pools as usize,
                        "cpp {cpp}: a {pools}-pool/{steps}-step plan budgets {budget}, \
                         which buys only {} pools",
                        limits.max_pools,
                    );
                    assert!(
                        limits.max_steps >= steps as usize,
                        "cps {cps}: a {pools}-pool/{steps}-step plan budgets {budget}, \
                         which buys only {} steps",
                        limits.max_steps,
                    );
                }
            }
        }
    }

    /// The mainnet order that went unexecutable: quoted as two pools, budgeted
    /// at 1_655_000 against the API's stale 250k/125k costs, then sized by a
    /// scooper charging 1_000_000 per pool. The budget is genuinely short, so
    /// one pool is the right answer even with the inverse - the fix for that
    /// order was the API's constants, not this. Corrected, it buys two.
    #[test]
    fn mainnet_20260928_underbudgeted_order_still_buys_one_pool() {
        const BASE_FEE: u64 = 1_280_000;
        let stale = RoutingLimits::from_budget(1_655_000, BASE_FEE, 1_000_000, 500_000);
        assert_eq!(
            stale.max_pools, 1,
            "1_655_000 really only pays for one pool"
        );

        let corrected = RoutingLimits::from_budget(2_780_000, BASE_FEE, 1_000_000, 500_000);
        assert!(
            corrected.max_pools >= 2,
            "a correctly-sized two-pool budget buys two"
        );
    }

    /// An order below the base fee still gets the one pool it needs to fill at
    /// all, rather than zero.
    #[test]
    fn a_budget_under_the_base_fee_still_buys_one_pool() {
        let limits = RoutingLimits::from_budget(10_000, 1_280_000, 1_000_000, 500_000);
        assert_eq!(limits.max_pools, 1);
        assert_eq!(limits.max_steps, 1);
    }

    /// A zero cost means that axis is unbounded, unchanged.
    #[test]
    fn zero_cost_leaves_an_axis_unlimited() {
        let limits = RoutingLimits::from_budget(2_000_000, 1_280_000, 0, 0);
        assert_eq!(limits.max_pools, usize::MAX);
        assert_eq!(limits.max_steps, usize::MAX);
    }

    /// Adjacent price bands, each capped by its own reserve,
    /// must be filled in price order: the best band first, the next one only
    /// once the first is exhausted. Each band `k` covers √p ∈ [0.99^(k+1),
    /// 0.99^k] (≈2 % in price) and sits just above spot, so it holds only the
    /// output token. The order needs about three bands; the far ones must get
    /// nothing, and adding them must never lower the output.
    #[test]
    fn test_split_exact_rescale_keeps_raising_lambda() {
        let cs = |byte: u8, price_in: i64, reserve_out: i64| PoolView {
            ident: Ident::new(&[byte]),
            reserve_in: BigInt::from(0),
            reserve_out: BigInt::from(reserve_out),
            fee_num: 0,
            fee_den: 1000,
            view_type: PoolViewType::ConstantSum {
                price_in: BigInt::from(price_in),
                price_out: BigInt::from(10),
            },
        };
        let best = cs(0x01, 12, 1_200_000);
        let mid = cs(0x02, 11, 1_100_000);
        let worst = cs(0x03, 10, 1_000_000);
        let dx = BigInt::from(1_500_000);

        let splits = optimize_split(&[best, mid, worst.clone()], &dx);

        let routed = splits.iter().fold(BigInt::from(0), |acc, s| &acc + &s.input_amount);
        assert_eq!(routed, dx);
        assert!(
            splits.iter().all(|s| s.pool.ident != worst.ident),
            "the worst pool must get nothing: {:?}",
            splits.iter().map(|s| (&s.pool.ident, &s.input_amount)).collect::<Vec<_>>(),
        );
    }
}

#[cfg(test)]
mod split_cost {
    //! How `optimize_split` scales with the number of banded pools.
    //!
    //! Preview, 2026-10-07: the banded pool count went from about 12 to 31
    //! and the scooper went from 9 orders/min at 3-48% CPU to 3 orders/min
    //! pegged at 100%, with 16-63 seconds between order dispatches. The
    //! process showed 601s of user time against 0.8s of system time, so it
    //! was computing, not waiting. Its own metrics endpoint stopped
    //! answering because the listener task could not get scheduled.
    //!
    //! The shape of the cost is
    //!     MAX_ITER (200) x pools x bands x view_after
    //! because the lambda bisection treats the allocation as a black box
    //! and rediscovers every band's marginal on every iteration. The
    //! `after` cache cannot help: it is keyed on the exact `dx`, and the
    //! bisection probes a different `dx` every time.
    //!
    //! Ignored by default; run with --ignored --nocapture.
    use super::*;
    use crate::sundaev4::banded_math::{band_view, find_witness, with_index};
    use crate::sundaev4::types::BandSpec;

    fn ladder_cfg(n: usize, lo: i64, hi: i64, den: i64) -> crate::sundaev4::types::BandedCLConfig {
        let r = |num: i64, d: i64| crate::sundaev4::types::Rational {
            num: BigInt::from(num),
            den: BigInt::from(d),
        };
        let step = (hi - lo) / n as i64;
        with_index(
            (0..n)
                .map(|i| BandSpec {
                    start: r(lo + step * i as i64, den),
                    weight: BigInt::from(1),
                    curve: BigInt::from(0),
                    fee_buy: r(3, 1000),
                    fee_sell: r(3, 1000),
                })
                .collect(),
            r(lo + step * n as i64, den),
            BigInt::from(n as i64),
        )
    }

    /// One banded pool at a mid-ladder state, as a routable view.
    fn banded_pool(idx: usize, bands: usize) -> Option<PoolView> {
        let cfg = ladder_cfg(bands, 950_000_000, 1_050_000_000, 1_000_000_000);
        let x = BigInt::from(80_279_049_977_900u64);
        let k = bands / 2;
        let st = crate::sundaev4::banded_math::ladder_at(&cfg, &x, k).ok()?;
        let two = BigInt::from(2);
        let a = &st.ca + &(&st.a_sat_k / &two);
        let b = &st.cb + &(&st.b_sat_k / &two);
        let w = find_witness(&cfg, &a, &b)?;
        let view = band_view(&cfg, &a, &b, &w).ok()?;
        let ladder = std::sync::Arc::new(BandedLadder::new(cfg, a.clone(), b.clone(), w));
        Some(PoolView {
            ident: Ident::new(format!("{idx:056x}").as_bytes()),
            reserve_in: a,
            reserve_out: b,
            fee_num: 3,
            fee_den: 1000,
            view_type: PoolViewType::Banded {
                is_a_input: true,
                band: view,
                ladder,
            },
        })
    }

    /// What the scooper ACTUALLY does: `build_graph` per order, then
    /// split. Before the ladder cache this rebuilt every pool's ladder for
    /// every order, so no cache on it could ever be warm.
    #[test]
    #[ignore = "a cost curve, not a check; run with --ignored --nocapture"]
    fn per_order_cost_with_graph_rebuild() {
        let bands = 12;
        println!("  per-order cost: build_graph + optimize_split, {bands}-band ladders");
        println!("  {:>6} {:>14} {:>14}", "pools", "per order", "per pool");
        for n in [4usize, 16, 31, 48] {
            let pools: Vec<PoolView> = (0..n).filter_map(|i| banded_pool(i, bands)).collect();
            if pools.len() < n {
                continue;
            }
            let input = BigInt::from(500_000_000u64);
            // Rebuild the ladders the way build_graph does, once per
            // "order", so the cache is exercised exactly as in production.
            let rebuild = || -> Vec<PoolView> {
                pools
                    .iter()
                    .map(|p| {
                        let PoolViewType::Banded {
                            is_a_input,
                            band,
                            ladder,
                        } = &p.view_type
                        else {
                            unreachable!()
                        };
                        let l = ladder_for(
                            &p.ident,
                            &ladder.cfg,
                            &ladder.a,
                            &ladder.b,
                            &ladder.witness,
                        );
                        PoolView {
                            ident: p.ident.clone(),
                            reserve_in: p.reserve_in.clone(),
                            reserve_out: p.reserve_out.clone(),
                            fee_num: p.fee_num,
                            fee_den: p.fee_den,
                            view_type: PoolViewType::Banded {
                                is_a_input: *is_a_input,
                                band: band.clone(),
                                ladder: l,
                            },
                        }
                    })
                    .collect()
            };
            let _ = optimize_split(&rebuild(), &input); // first order warms
            let orders = 5;
            let t = std::time::Instant::now();
            for _ in 0..orders {
                let _ = optimize_split(&rebuild(), &input);
            }
            let per = t.elapsed().as_secs_f64() / orders as f64;
            println!(
                "  {n:>6} {:>14} {:>14}",
                format!("{:.1} ms", per * 1000.0),
                format!("{:.2} ms", per * 1000.0 / n as f64)
            );
        }
    }

    #[test]
    fn fill_curve_output_equals_the_ladder_walk() {
        let mut checked = 0u64;
        for i in 0..1usize {
            let Some(pool) = banded_pool(i, 12) else {
                continue;
            };
            let PoolViewType::Banded {
                ladder, is_a_input, ..
            } = &pool.view_type
            else {
                continue;
            };
            for dir in [*is_a_input, !*is_a_input] {
                let cap = ladder.capacity(dir);
                for k in 0..=60u64 {
                    let dx = &cap * &BigInt::from(k) / &BigInt::from(60u64);
                    for d in [-1i64, 0, 1] {
                        let dx = &dx + &BigInt::from(d);
                        assert_eq!(
                            ladder.output(dir, &dx),
                            ladder.output_walked(dir, &dx),
                            "pool {i} dir {dir} dx {dx}"
                        );
                        checked += 1;
                    }
                }
                // Past capacity: both say "cannot absorb".
                let over = &cap + &BigInt::from(1);
                assert_eq!(ladder.output(dir, &over), ladder.output_walked(dir, &over));
            }
        }
        assert!(checked > 300, "checked {checked}");
    }

    #[test]
    #[ignore = "a cost curve, not a check; run with --ignored --nocapture"]
    fn split_cost_against_banded_pool_count() {
        let bands = 12;
        println!("  optimize_split, {bands}-band ladders, MAX_ITER={}", 200);
        println!(
            "  {:>6} {:>12} {:>14} {:>12}",
            "pools", "time", "per pool", "vs 4 pools"
        );
        let mut base: Option<f64> = None;
        for n in [4usize, 8, 12, 16, 24, 31, 48] {
            let pools: Vec<PoolView> = (0..n).filter_map(|i| banded_pool(i, bands)).collect();
            if pools.len() < n {
                println!("  {n:>6}  (could not build {n} pools)");
                continue;
            }
            let input = BigInt::from(500_000_000u64);
            // Warm the per-pool fill curves first. Without this the
            // one-time build is amortised over however many reps the loop
            // happens to run, which is not the steady-state cost a cycle
            // actually pays.
            let _ = optimize_split(&pools, &input);
            let reps = if n > 24 { 3 } else { 10 };
            let t = std::time::Instant::now();
            for _ in 0..reps {
                let _ = optimize_split(&pools, &input);
            }
            let per = t.elapsed().as_secs_f64() / reps as f64;
            let b = *base.get_or_insert(per);
            println!(
                "  {n:>6} {:>12} {:>14} {:>11.1}x",
                format!("{:.1} ms", per * 1000.0),
                format!("{:.2} ms", per * 1000.0 / n as f64),
                per / b
            );
        }
    }
}

/// The depth fallback of PR #102, on the market of the router bench's
/// `crowded` case (`benches/router/find_blended_route.rs`).
#[cfg(test)]
mod depth_fallback {
    use super::*;
    use crate::cardano_types::{TransactionInput, Value};
    use crate::sundaev4::banded_math::{build_index, check_shape, find_witness};
    use crate::sundaev4::types::{
        BandSpec, BandedCLConfig, PoolDatum, PoolType, Rational, plutus_void,
    };

    /// One pair's pool, as the bench's `MarketShape` describes it.
    struct PairShape {
        value: f64,
        fee_ppm: u64,
        sigma: f64,
    }

    const BANDS_PER_SIDE: i32 = 6;
    const BAND_WIDTH: f64 = 0.02;
    const SQRT_DEN: u64 = 1_000_000_000_000;

    fn token(i: usize) -> AssetClass {
        AssetClass {
            policy: vec![0xa0 + i as u8; 28],
            token: format!("T{i}").into_bytes(),
        }
    }

    fn sqrt_price(s: f64) -> Rational {
        Rational {
            num: BigInt::from((s * SQRT_DEN as f64).round() as u64),
            den: BigInt::from(SQRT_DEN),
        }
    }

    /// The bench's `ladder`: 2·n + 1 bands of geometric width around price 1,
    /// weighted by the Gaussian mass of their log-price.
    fn ladder(shape: &PairShape) -> BandedCLConfig {
        let h = BAND_WIDTH.ln_1p();
        let ks: Vec<i32> = (-BANDS_PER_SIDE..=BANDS_PER_SIDE).collect();
        let mass = |k: i32| (-(k as f64 * h).powi(2) / (2.0 * shape.sigma.powi(2))).exp();
        let fee = Rational {
            num: BigInt::from(shape.fee_ppm),
            den: BigInt::from(1_000_000u64),
        };
        let bands: Vec<BandSpec> = ks
            .iter()
            .map(|&k| BandSpec {
                start: sqrt_price(((k as f64 - 0.5) * h).exp().sqrt()),
                weight: BigInt::from(((mass(k) * 1000.0) as u64).max(1)),
                curve: BigInt::from(0),
                fee_buy: fee.clone(),
                fee_sell: fee.clone(),
            })
            .collect();
        let weight_total = bands.iter().fold(BigInt::from(0), |sum, band| &sum + &band.weight);
        let mut config = BandedCLConfig {
            bands,
            index: vec![],
            closing: sqrt_price(((BANDS_PER_SIDE as f64 + 0.5) * h).exp().sqrt()),
            weight_total,
            ext: None,
        };
        config.index = build_index(&config);
        check_shape(&config).expect("the ladder passes the module's shape checks");
        config
    }

    /// The bench's `banded_pool`: the pair's `value` split evenly at price 1.
    /// Idents use their own prefix: the router caches ladders by (ident,
    /// reserves), not by config, so they must not collide with other tests'.
    fn banded_pool(
        index: u16,
        a: &AssetClass,
        b: &AssetClass,
        shape: &PairShape,
    ) -> Arc<SundaeV4Pool> {
        let config = ladder(shape);
        let half = BigInt::from((shape.value / 2.0) as u64);
        find_witness(&config, &half, &half).expect("balanced reserves sit on the ladder");
        let mut ident = vec![0xcd; 26];
        ident.extend_from_slice(&index.to_be_bytes());
        let mut tx_hash = [0u8; 32];
        tx_hash[..28].copy_from_slice(&ident);
        let lp = &half + &half;
        Arc::new(SundaeV4Pool {
            input: TransactionInput::new(tx_hash.into(), 0),
            address: vec![],
            value: Value::default(),
            pool_datum: PoolDatum {
                assets: vec![(a.clone(), half.clone()), (b.clone(), half)],
                total_lp: lp.clone(),
                circulating_lp: BigInt::from(0),
                preminted_lp: lp,
                identifier: Ident::new(&ident),
                actions: vec![],
                module_state: vec![],
                min_surplus: BigInt::from(0),
                extension: plutus_void(),
            },
            pool_type: PoolType::BandedConcentratedLiquidity { config },
            slot: 100,
            fee_split_config: None,
        })
    }

    fn route_output(pools: &BTreeMap<Ident, Arc<SundaeV4Pool>>, amount: &BigInt) -> BigInt {
        find_blended_route(
            pools,
            &[],
            &token(0),
            &token(1),
            amount,
            RoutingLimits::unlimited(),
        )
        .expect("the deep pool can absorb the order")
        .total_output
    }

    /// Fee tiers only, every pool at price 1: a deep T0/T1 pool on the 1 %
    /// tier, and four T0→Tᵢ→T1 paths through thin pools on the 0.05 % tier.
    /// On one chunk the four thin paths outrank the deep one and take every
    /// branch slot, yet together they absorb only about 0.62e12 of the 1e12
    /// order. The router must give the deep path a slot back rather than
    /// fall back on it alone: adding the thin paths must improve the trade.
    #[test]
    fn thin_cheap_paths_do_not_crowd_out_the_deep_path() {
        let deep = PairShape {
            value: 10e12,
            fee_ppm: 10_000,
            sigma: 0.10,
        };
        let thin = PairShape {
            value: 0.3e12,
            fee_ppm: 500,
            sigma: 0.05,
        };
        let order_amount = BigInt::from(1_000_000_000_000u64);

        let deep_pool = banded_pool(0, &token(0), &token(1), &deep);
        let mut market = BTreeMap::from([(deep_pool.pool_datum.identifier.clone(), deep_pool)]);
        let output_without_thin_paths = route_output(&market, &order_amount);

        for intermediate in 2..6 {
            for (a, b) in [(0, intermediate), (intermediate, 1)] {
                let index = u16::try_from(market.len()).expect("a few pools");
                let pool = banded_pool(index, &token(a), &token(b), &thin);
                market.insert(pool.pool_datum.identifier.clone(), pool);
            }
        }
        let output_with_thin_paths = route_output(&market, &order_amount);

        assert!(
            output_with_thin_paths > output_without_thin_paths,
            "thin cheap paths must improve the trade: {output_with_thin_paths} <= {output_without_thin_paths}"
        );
    }
}
