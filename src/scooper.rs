use std::collections::BTreeSet;
use std::{
    collections::BTreeMap,
    fs,
    io::{BufWriter, Write as _},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::Result;
use serde::Serialize;
use tokio::{select, sync::Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, trace, warn};

use crate::{
    bigint::BigInt,
    cardano_types::TransactionInput,
    events::IndexEvent,
    metrics::Metrics,
    sundaev3::{
        Ident, PoolError, SingletonValue, SundaeV3HistoricalState, SundaeV3Order, SundaeV3Pool,
        ValueError, estimate_whether_in_range, validate_order_for_pool, validate_order_value,
    },
    sundaev4::{
        ScooperExecution, SundaeV4HistoricalState,
        accumulator::Accumulator,
        batch::{self, BatchLimits},
        chain_tracker::{ChainTracker, InFlightTx, PredictedPoolUtxo},
        router,
    },
};

/// How close (in slots) we need to be to the network tip to consider ourselves synced.
pub(crate) const SYNC_TOLERANCE_SLOTS: u64 = 10;

/// Log sync progress every N event batches to avoid log spam.
const SYNC_LOG_INTERVAL: u64 = 500;

/// Minimum ADA on the collateral return output (lovelace).
const MIN_COLLATERAL_RETURN: u64 = 1_500_000;

/// How many slots to temporarily quarantine orders after a BadInputsUTxO failure (~2 minutes).
const TEMP_QUARANTINE_SLOTS: u64 = 120;

/// Why an order is quarantined.
pub enum Quarantine {
    /// Structurally broken — single-order batch failed build/eval. Never retry.
    Permanent { reason: String },
    /// Likely already spent — retry after indexer catches up.
    Temporary { reason: String, until_slot: u64 },
}

pub struct Scooper {
    event_rx: tokio::sync::broadcast::Receiver<(u64, Vec<IndexEvent>)>,
    v3_state: Option<Arc<Mutex<SundaeV3HistoricalState>>>,
    v4_state: Option<Arc<Mutex<SundaeV4HistoricalState>>>,
    v4_execution: Option<ScooperExecution>,
    v4_language_views: Option<Vec<u8>>,
    v4_script_store: Option<crate::sundaev4::evaluator::ScriptStore>,
    v4_chain_tracker: ChainTracker,
    v4_batch_limits: BatchLimits,
    trace_directory: Option<PathBuf>,
    paused: Arc<AtomicBool>,
    metrics: Arc<Metrics>,
    /// Set to the tip slot when we lose a scoop race; skip batch cycles
    /// until the tip advances past this slot, giving the indexer time to
    /// process the competitor's block and remove spent UTxOs.
    backoff_until_after_slot: Option<u64>,
    /// Last time we warned that cycles are being skipped because the
    /// scooper is paused. A pause left on (once for 3 days) is otherwise
    /// invisible: the skip itself only logs at trace level.
    last_paused_warn: Option<std::time::Instant>,
    /// Orders quarantined due to structural failure or suspected spent inputs.
    quarantine: BTreeMap<TransactionInput, Quarantine>,
    /// The most pools an order's route may touch, learned when its route was
    /// over the per-tx execution limits in a scoop of its own. The router
    /// takes the lower of this and what the order's fee budget buys.
    route_pool_caps: BTreeMap<TransactionInput, usize>,
    /// Swap orders the router found no route for, with the state of their
    /// pair when it looked. Such an order is skipped until that state
    /// changes: until then the router would find no route again, and on a
    /// large backlog those retries took most of each cycle.
    no_route: BTreeMap<TransactionInput, PairState>,
    /// Loaded + verified Butane runtime (None = integration disabled).
    v4_butane: Option<crate::sundaev4::butane::ButaneRuntime>,
    /// Loaded Cardano-Swaps runtime (None = integration disabled).
    v4_cardano_swaps: Option<crate::sundaev4::cardano_swaps::CardanoSwapsRuntime>,
    /// Cardano-Swaps orders our in-flight scoops already fill, with the
    /// scoop's TTL slot; withheld from routing until the chain shows them
    /// spent or the scoop expires.
    cswaps_inflight: BTreeMap<TransactionInput, u64>,
    /// Foreign fills that failed to build, evaluate, or clear the floor,
    /// keyed by (order, pool) and holding the pool UTxO they were planned
    /// against. The pair is skipped until that pool UTxO changes.
    cswaps_failed: BTreeMap<(TransactionInput, crate::sundaev3::Ident), TransactionInput>,
    /// Posted strategy intents (shared with the admin server's ingest).
    v4_intents: Option<crate::sundaev4::intents::IntentServiceHandle>,
    /// Intent ids we've already logged a match for (log once, not per cycle).
    logged_intent_matches: std::collections::BTreeSet<Vec<u8>>,
    /// Whether the pool access config has been reported against chain state.
    access_config_logged: bool,
    /// Unconfirmed orders observed in the local node's mempool, shared with
    /// the mempool monitor. None = chained execution disabled.
    v4_provisional: Option<crate::mempool::SharedProvisional>,
    /// (socket path, network magic) for local-node submission of scoops
    /// that chain on provisional parents.
    v4_node_submit: Option<(String, u64)>,
    /// (tx hash, consecutive node-reject count) — a tx rejected repeatedly
    /// is structurally stuck, not transiently contested.
    last_node_reject: Option<(String, u32)>,
    /// Stableswap pools guarded against a stale keeper-maintained rate;
    /// see [`crate::sundaev4::rate_guard`]. Resolved once from config.
    v4_rate_guards: Vec<crate::sundaev4::rate_guard::RateGuard>,
    /// Pools the guards withheld in the previous cycle, so a block is
    /// logged when it starts and when it clears rather than every cycle.
    rate_guard_blocked: BTreeSet<crate::sundaev3::Ident>,
    /// Last time each blocked pool was reported, for a periodic reminder.
    rate_guard_last_warn: BTreeMap<crate::sundaev3::Ident, std::time::Instant>,
    /// How many times in a row the node has called a given pool UTxO a bad
    /// input. Keyed on the UTxO, NOT the tx hash: every rebuild produces a
    /// new hash, so the tx-keyed `last_node_reject` counter resets each
    /// cycle and its three-strike guard can never fire.
    pool_reject_streak: BTreeMap<(Ident, TransactionInput), u32>,
    /// Pool UTxOs already reported as stale, so the report is made once and
    /// not every cycle.
    reported_stale_pools: BTreeSet<(Ident, TransactionInput)>,
}

/// Consecutive node rejections of the SAME pool UTxO before the scooper
/// reports that its own index, not the chain, is what is wrong.
///
/// This REPORTS; it does not recover. Recovery is a resync. The point is
/// that the condition is loud instead of silent: the scooper will go on
/// rebuilding against the dead UTxO, but an operator can see why.
///
/// A lost race also produces `BadInputsUTxO` on a pool input, so a couple of
/// rejections prove nothing. But a race is resolved by the next block: the
/// winner's tx arrives, the indexer advances the pool, and the next build
/// uses a different UTxO. A pool input that is STILL rejected after three
/// rebuilds across separate cycles is one the chain has moved past and the
/// indexer has not.
///
/// Why that happens: the indexer commits its per-transaction writes
/// immediately but advances its cursor per block, so stopping the service
/// partway through a block durably applies the transactions already
/// processed and records the block as complete. Transactions after the stop
/// point are never processed and their pool spends are lost. Nothing
/// reconciles the index against the chain afterwards, so the pool keeps its
/// dead UTxO for the life of the database.
///
/// Observed on preview 2026-10-07: block 4733493 held three transactions,
/// the service stopped after the first, and transaction [2] — which spent
/// two pool UTxOs — was never seen. The scooper then rebuilt against one of
/// those dead UTxOs 125 times over four hours, scooping nothing, while 119
/// orders queued behind it. Every one of those rejections was counted as a
/// lost race.
const STALE_POOL_REJECTS: u32 = 3;

/// Where a node-rejected tx is kept for offline re-evaluation, and how many
/// to keep.
///
/// A rejected scoop is retried, so one stuck order writes a dump per attempt
/// — a mainnet stableswap withdrawal produced 77 in under an hour. Only the
/// newest few are ever wanted (they differ by collateral and fee, not by the
/// defect), so cap the set rather than filling /tmp.
const REJECT_DUMP_PREFIX: &str = "/tmp/scoop-reject-";
const REJECT_DUMP_KEEP: usize = 20;

/// Delete all but the newest `REJECT_DUMP_KEEP` rejected-tx dumps. Best
/// effort: losing a dump must never fail a scoop, so every error is ignored.
fn prune_reject_dumps() {
    prune_dumps(REJECT_DUMP_PREFIX, REJECT_DUMP_KEEP);
}

fn prune_dumps(dump_prefix: &str, keep: usize) {
    let Some((dir, prefix)) = dump_prefix.rsplit_once('/') else {
        return;
    };
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut dumps: Vec<(std::time::SystemTime, std::path::PathBuf)> = entries
        .flatten()
        .filter_map(|e| {
            let path = e.path();
            let name = path.file_name()?.to_str()?;
            // Match the .cbor of each pair; its .reason.hex goes with it.
            if !name.starts_with(prefix) || !name.ends_with(".cbor") {
                return None;
            }
            let modified = e.metadata().ok()?.modified().ok()?;
            Some((modified, path))
        })
        .collect();
    if dumps.len() <= keep {
        return;
    }
    dumps.sort_by_key(|a| std::cmp::Reverse(a.0)); // newest first
    for (_, path) in dumps.drain(keep..) {
        let _ = std::fs::remove_file(path.with_extension("reason.hex"));
        let _ = std::fs::remove_file(path);
    }
}

impl Scooper {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        trace_directory: Option<PathBuf>,
        event_rx: tokio::sync::broadcast::Receiver<(u64, Vec<IndexEvent>)>,
        v3_state: Option<Arc<Mutex<SundaeV3HistoricalState>>>,
        v4_state: Option<Arc<Mutex<SundaeV4HistoricalState>>>,
        v4_execution: Option<ScooperExecution>,
        paused: Arc<AtomicBool>,
        metrics: Arc<Metrics>,
        v4_intents: Option<crate::sundaev4::intents::IntentServiceHandle>,
        v4_provisional: Option<crate::mempool::SharedProvisional>,
        v4_node_submit: Option<(String, u64)>,
    ) -> Result<Self> {
        if let Some(dir) = &trace_directory {
            fs::create_dir_all(dir)?;
        }
        let v4_butane =
            v4_execution.as_ref().and_then(|e| crate::sundaev4::butane::load_runtime(&e.butane));
        // A guard that does not resolve is a config error, and the pool it
        // meant to protect would run unguarded: refuse to start instead.
        let mut v4_rate_guards = Vec::new();
        if let Some(exec) = &v4_execution {
            for cfg in &exec.rate_guards {
                let guard = crate::sundaev4::rate_guard::RateGuard::resolve(cfg)
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
                info!(
                    pool = %guard.pool,
                    vault = %guard.vault_address_bech32,
                    refuse_at = guard.refuse_at,
                    "v4: rate guard armed"
                );
                v4_rate_guards.push(guard);
            }
        }
        let v4_cardano_swaps = v4_execution
            .as_ref()
            .and_then(|e| crate::sundaev4::cardano_swaps::load_runtime(&e.cardano_swaps));
        if v4_cardano_swaps.is_some() {
            info!("cardano-swaps: order-book edges enabled");
        }
        Ok(Self {
            event_rx,
            v3_state,
            v4_state,
            v4_execution,
            v4_language_views: None,
            v4_script_store: None,
            v4_chain_tracker: ChainTracker::new(),
            v4_batch_limits: BatchLimits::default(),
            trace_directory,
            paused,
            metrics,
            backoff_until_after_slot: None,
            last_paused_warn: None,
            quarantine: BTreeMap::new(),
            route_pool_caps: BTreeMap::new(),
            no_route: BTreeMap::new(),
            v4_provisional,
            v4_node_submit,
            last_node_reject: None,
            pool_reject_streak: BTreeMap::new(),
            reported_stale_pools: BTreeSet::new(),
            v4_butane,
            v4_cardano_swaps,
            cswaps_inflight: BTreeMap::new(),
            cswaps_failed: BTreeMap::new(),
            v4_intents,
            logged_intent_matches: std::collections::BTreeSet::new(),
            access_config_logged: false,
            v4_rate_guards,
            rate_guard_blocked: BTreeSet::new(),
            rate_guard_last_warn: BTreeMap::new(),
        })
    }

    /// Judge every rate guard against the current state and return the
    /// pools to withhold this cycle. Exports the verdicts and logs a block
    /// when it starts, every five minutes while it lasts, and when it
    /// clears.
    fn apply_rate_guards(
        &mut self,
        v4_state: &crate::sundaev4::SundaeV4State,
    ) -> BTreeSet<crate::sundaev3::Ident> {
        if self.v4_rate_guards.is_empty() {
            return BTreeSet::new();
        }
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut blocked = BTreeSet::new();
        let mut samples = Vec::with_capacity(self.v4_rate_guards.len());
        const REMIND_EVERY: std::time::Duration = std::time::Duration::from_secs(300);
        // Cloned so the loop can write the reminder map; a handful of guards.
        let guards = self.v4_rate_guards.clone();
        for guard in &guards {
            let verdict = crate::sundaev4::rate_guard::evaluate(
                guard,
                v4_state.pools.get(&guard.pool).map(|p| p.as_ref()),
                &v4_state.vault_utxos,
                now_ms,
            );
            samples.push(crate::metrics::RateGuardSample {
                pool: verdict.pool.to_string(),
                drift_bp: verdict.drift_bp,
                refuse_bp: verdict.refuse_bp,
                blocked: verdict.blocked,
            });
            let was_blocked = self.rate_guard_blocked.contains(&verdict.pool);
            if verdict.blocked {
                blocked.insert(verdict.pool.clone());
                let remind = self
                    .rate_guard_last_warn
                    .get(&verdict.pool)
                    .map(|t| t.elapsed() >= REMIND_EVERY)
                    .unwrap_or(true);
                if !was_blocked || remind {
                    warn!("v4: rate guard withholds {verdict}; orders on this pool wait");
                    self.rate_guard_last_warn
                        .insert(verdict.pool.clone(), std::time::Instant::now());
                }
            } else if was_blocked {
                info!("v4: rate guard clears {verdict}");
                self.rate_guard_last_warn.remove(&verdict.pool);
            } else {
                trace!("v4: rate guard holds {verdict}");
            }
        }
        self.rate_guard_blocked = blocked.clone();
        self.metrics.update_rate_guards(samples);
        blocked
    }

    pub async fn run(mut self, shutdown: CancellationToken) {
        // Wait for the indexer to catch up to the chain tip before scooping.
        // The indexer updates the shared state (tip_slot, network_tip_slot)
        // as it processes blocks. We consume events (so the broadcast channel
        // doesn't overflow) and break once is_at_network_tip() reports true.
        info!("scooper waiting for indexer to reach chain tip");
        let mut sync_log_counter: u64 = 0;
        loop {
            // Drain buffered events, looking for TipAdvanced
            self.drain_events().await;

            if let Some(true) = self.is_at_network_tip().await {
                let (n_pools, n_orders) = if let Some(s) = &self.v4_state {
                    let state = s.lock().await;
                    let latest = state.latest();
                    (latest.pools.len(), latest.orders.len())
                } else {
                    (0, 0)
                };
                info!(
                    n_pools,
                    n_orders, "scooper synced with chain tip, batch processing enabled"
                );
                break;
            }

            sync_log_counter += 1;
            if sync_log_counter % SYNC_LOG_INTERVAL == 1
                && let Some(s) = &self.v4_state
            {
                let state = s.lock().await;
                let latest = state.latest();
                info!(
                    tip_slot = latest.tip_slot,
                    network_tip = latest.network_tip_slot.unwrap_or(0),
                    gap = latest.network_tip_slot.unwrap_or(0).saturating_sub(latest.tip_slot),
                    "waiting for indexer to catch up"
                );
            }

            // Wait for next event
            select! {
                _ = shutdown.cancelled() => { return; }
                res = self.event_rx.recv() => {
                    match res {
                        Ok((slot, events)) => {
                            self.process_events(slot, events).await;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            if n < 50 {
                                debug!("scooper lagged behind by {n} event batches");
                            } else {
                                warn!(n, "scooper lagged behind by {n} event batches — possible processing bottleneck");
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            return;
                        }
                    }
                }
            }
        }

        loop {
            // 1. Non-blocking drain of all pending events
            self.drain_events().await;

            // 2. Expire stale in-flight chains, prune quarantine & sync metrics
            if let Some(tip_slot) = self.current_tip_slot().await {
                // Expiry is judged against wall clock, matching the clock the
                // TTLs were stamped from. Note we deliberately do NOT free
                // the orders these chains hold: while the node still has the
                // tx, re-scooping the same order is a mempool conflict, and
                // the reject would temp-quarantine the order we're trying to
                // rescue. `ProvisionalState::spent_inputs` releases them the
                // moment the node drops the tx, which is the earliest point
                // a resubmit can succeed.
                let now_slot = self.now_slot(tip_slot);
                self.v4_chain_tracker.expire_stale(now_slot);
                self.prune_expired_quarantine(now_slot);
            }
            self.sync_in_flight_metrics();
            self.sync_quarantine_metrics();

            // 3. Attempt batch cycle (skip if paused or backing off after lost race)
            let paused = self.paused.load(Ordering::Relaxed);
            if !paused {
                // Re-arm so the next pause warns immediately.
                self.last_paused_warn = None;
            }
            let did_work = if paused {
                const PAUSED_WARN_INTERVAL: std::time::Duration =
                    std::time::Duration::from_secs(300);
                if self.last_paused_warn.is_none_or(|t| t.elapsed() >= PAUSED_WARN_INTERVAL) {
                    let n_orders = match &self.v4_state {
                        Some(s) => s.lock().await.latest().orders.len(),
                        None => 0,
                    };
                    warn!(
                        n_orders,
                        "scooper is PAUSED — skipping batch cycles (POST /pause to resume)"
                    );
                    self.last_paused_warn = Some(std::time::Instant::now());
                }
                false
            } else if let Some(backoff_slot) = self.backoff_until_after_slot {
                if let Some(tip) = self.current_tip_slot().await {
                    if tip > backoff_slot {
                        self.backoff_until_after_slot = None;
                        self.run_v4_batch_cycle().await
                    } else {
                        trace!(
                            tip,
                            backoff_slot, "waiting for tip to advance past lost-race slot"
                        );
                        false
                    }
                } else {
                    false
                }
            } else {
                self.run_v4_batch_cycle().await
            };

            // 4. If nothing to do, block on next event
            if !did_work {
                let (slot, events) = select! {
                    _ = shutdown.cancelled() => { break; }
                    res = self.event_rx.recv() => {
                        match res {
                            Ok(batch) => batch,
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                if n < 50 {
                                    debug!("scooper lagged behind by {n} event batches");
                                } else {
                                    warn!(n, "scooper lagged behind by {n} event batches — possible processing bottleneck");
                                }
                                continue;
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                break;
                            }
                        }
                    }
                };
                self.process_events(slot, events).await;
            }
        }
    }

    /// Drain all pending events from the broadcast channel (non-blocking).
    /// Ensures we have the latest state before building transactions.
    /// Returns the number of event batches drained.
    async fn drain_events(&mut self) -> usize {
        let mut count = 0;
        loop {
            match self.event_rx.try_recv() {
                Ok((slot, events)) => {
                    self.process_events(slot, events).await;
                    count += 1;
                }
                Err(tokio::sync::broadcast::error::TryRecvError::Empty) => break,
                Err(tokio::sync::broadcast::error::TryRecvError::Lagged(n)) => {
                    if n < 50 {
                        debug!("scooper lagged behind by {n} event batches during drain");
                    } else {
                        warn!(
                            n,
                            "scooper lagged behind by {n} event batches during drain — possible processing bottleneck"
                        );
                    }
                }
                Err(tokio::sync::broadcast::error::TryRecvError::Closed) => break,
            }
        }
        count
    }

    async fn current_tip_slot(&self) -> Option<u64> {
        match &self.v4_state {
            Some(s) => Some(s.lock().await.latest().tip_slot),
            None => None,
        }
    }

    /// Wall-clock slot, floored at the observed tip.
    ///
    /// Use this for anything that means "now" — chain expiry, quarantine
    /// windows, a transaction's TTL. `tip` alone stands still between blocks,
    /// so during a block gap it reads as far in the past as the gap is long.
    /// Falling back to `tip` when the local clock reads earlier keeps a
    /// skewed clock from ever making a window *shorter* than it is today.
    fn now_slot(&self, tip: u64) -> u64 {
        match &self.v4_execution {
            Some(exec) => tip.max(exec.slot_config.wall_clock_slot()),
            None => tip,
        }
    }

    /// Check whether an order is currently quarantined.
    fn is_quarantined(&self, input: &TransactionInput, current_slot: u64) -> bool {
        match self.quarantine.get(input) {
            Some(Quarantine::Permanent { .. }) => true,
            Some(Quarantine::Temporary { until_slot, .. }) => current_slot <= *until_slot,
            None => false,
        }
    }

    /// Remove expired temporary quarantine entries.
    fn prune_expired_quarantine(&mut self, current_slot: u64) {
        self.quarantine.retain(|_, q| match q {
            Quarantine::Permanent { .. } => true,
            Quarantine::Temporary { until_slot, .. } => current_slot <= *until_slot,
        });
    }

    /// Snapshot of quarantined order inputs for the metrics/API layer.
    pub fn quarantine_snapshot(&self) -> QuarantineSnapshot {
        let mut permanent = Vec::new();
        let mut temporary = Vec::new();
        for (input, q) in &self.quarantine {
            match q {
                Quarantine::Permanent { reason } => {
                    permanent.push(QuarantineEntry {
                        order: input.to_string(),
                        reason: reason.clone(),
                    });
                }
                Quarantine::Temporary { reason, until_slot } => {
                    temporary.push(QuarantineEntry {
                        order: input.to_string(),
                        reason: format!("{} (until slot {})", reason, until_slot),
                    });
                }
            }
        }
        QuarantineSnapshot {
            permanent,
            temporary,
        }
    }

    /// Check if we've caught up with the network tip.
    /// Returns `Some(true)` if at tip, `Some(false)` if not, `None` if unknown.
    async fn is_at_network_tip(&self) -> Option<bool> {
        match &self.v4_state {
            Some(s) => {
                let state = s.lock().await;
                let latest = state.latest();
                match latest.network_tip_slot {
                    Some(network_tip) => {
                        let at_tip = latest.tip_slot + SYNC_TOLERANCE_SLOTS >= network_tip;
                        Some(at_tip)
                    }
                    None => None,
                }
            }
            None => None,
        }
    }

    async fn process_events(&mut self, slot: u64, events: Vec<IndexEvent>) {
        let mut updates: Vec<serde_json::Value> = vec![];

        // Get current v3 state snapshot for order validation (if v3 is configured)
        let v3_state = match &self.v3_state {
            Some(s) => Some(s.lock().await.latest().into_owned()),
            None => None,
        };

        for event in events {
            match event {
                IndexEvent::V3PoolCreated { id, pool } => {
                    let summary = pool_summary(&pool);
                    trace!(slot, pool = %id, "pool created");
                    updates.push(
                        serde_json::to_value(PoolState {
                            slot,
                            pool: id,
                            action: PoolAction::Added { summary },
                        })
                        .unwrap(),
                    );
                }
                IndexEvent::V3PoolUpdated { id, pool, .. } => {
                    let summary = pool_summary(&pool);
                    trace!(slot, pool = %id, "pool updated");
                    updates.push(
                        serde_json::to_value(PoolState {
                            slot,
                            pool: id,
                            action: PoolAction::Changed { summary },
                        })
                        .unwrap(),
                    );
                }
                IndexEvent::V3PoolRemoved { id, .. } => {
                    trace!(slot, pool = %id, "pool removed");
                    updates.push(
                        serde_json::to_value(PoolState {
                            slot,
                            pool: id,
                            action: PoolAction::Removed,
                        })
                        .unwrap(),
                    );
                }
                IndexEvent::V3OrderCreated { order } => {
                    let pools = v3_state.as_ref().map(|s| &s.pools);
                    let validity = match pools {
                        Some(pools) => validate_order(&order, pools),
                        None => OrderValidity::Invalid {
                            reason: OrderInvalidReason::NoPools,
                        },
                    };
                    trace!(slot, order = %order.input, "order created");
                    updates.push(
                        serde_json::to_value(OrderState {
                            slot,
                            order: order.input.clone(),
                            action: OrderAction::Added { valid: validity },
                        })
                        .unwrap(),
                    );
                }
                IndexEvent::V3OrderScooped { order, pool_id, .. } => {
                    trace!(slot, order = %order.input, pool = %pool_id, "order scooped");
                    updates.push(
                        serde_json::to_value(OrderState {
                            slot,
                            order: order.input.clone(),
                            action: OrderAction::Scooped { pool_id },
                        })
                        .unwrap(),
                    );
                }
                IndexEvent::V3OrderCancelled { order, .. } => {
                    trace!(slot, order = %order.input, "order cancelled");
                    updates.push(
                        serde_json::to_value(OrderState {
                            slot,
                            order: order.input.clone(),
                            action: OrderAction::Cancelled,
                        })
                        .unwrap(),
                    );
                }
                IndexEvent::V3SettingsUpdated { .. } => {
                    trace!(slot, "settings updated");
                }
                IndexEvent::V4PoolCreated { id, .. } => {
                    trace!(slot, pool = %id, "v4 pool created");
                }
                IndexEvent::V4PoolUpdated { id, pool, .. } => {
                    trace!(slot, pool = %id, "v4 pool updated");
                    // The index has moved the pool on, so whatever UTxO we
                    // were stuck on is behind us.
                    if self.reported_stale_pools.iter().any(|(i, u)| i == &id && *u != pool.input) {
                        info!(pool = %id, now = %pool.input, "stale pool recovered");
                    }
                    self.pool_reject_streak.retain(|(i, _), _| i != &id);
                    self.reported_stale_pools.retain(|(i, _)| i != &id);
                    // Check if this update settles one of our in-flight txs
                    if let Some(tx_hash) = self.v4_chain_tracker.find_settled_tx(&id, &pool.input) {
                        self.v4_chain_tracker.confirm_settlement(&id, &tx_hash);
                    } else if self.v4_chain_tracker.latest_predicted_pool(&id).is_some() {
                        // Pool was updated but doesn't match any of our
                        // in-flight txs — a competitor scooped, discard chain
                        // (cascade to related pools in multi-pool txs)
                        info!(pool = %id, "v4 pool updated by competitor, discarding chain");
                        self.v4_chain_tracker.discard_chain_and_related(&id);
                    }
                }
                IndexEvent::V4PoolRemoved { id, .. } => {
                    trace!(slot, pool = %id, "v4 pool removed");
                    self.pool_reject_streak.retain(|(i, _), _| i != &id);
                    self.reported_stale_pools.retain(|(i, _)| i != &id);
                    self.v4_chain_tracker.discard_chain_and_related(&id);
                }
                IndexEvent::V4OrderCreated { order, .. } => {
                    trace!(slot, order = %order.input, "v4 order created");
                    // No immediate action — batch cycle picks it up
                }
                IndexEvent::V4OrderScooped {
                    order, pool_ids, ..
                } => {
                    trace!(slot, order = %order.input, pools = ?pool_ids, "v4 order scooped");
                    self.quarantine.remove(&order.input);
                    self.route_pool_caps.remove(&order.input);
                    self.no_route.remove(&order.input);
                }
                IndexEvent::V4OrderCancelled { order, .. } => {
                    trace!(slot, order = %order.input, "v4 order cancelled");
                    self.quarantine.remove(&order.input);
                    self.route_pool_caps.remove(&order.input);
                    self.no_route.remove(&order.input);
                }
                IndexEvent::V4SettingsUpdated { .. } => {
                    trace!(slot, "v4 settings updated");
                }
                IndexEvent::V4MempoolOrderSeen { order } => {
                    // The provisional store already holds it — receipt of
                    // this event is what wakes the dispatch loop.
                    trace!(slot, order = %order.input, "provisional order seen in mempool");
                }
                IndexEvent::CardanoSwapsOrderbookChanged { tx_id } => {
                    trace!(slot, tx = %tx_id, "cardano-swaps order book changed");
                }
                IndexEvent::V4MempoolTxDropped { tx_hash } => {
                    let n = self.v4_chain_tracker.discard_by_provisional_parent(&tx_hash);
                    if n > 0 {
                        warn!(
                            parent = %hex::encode(&tx_hash),
                            pools = n,
                            "mempool parent evicted; discarded chained in-flight txs",
                        );
                    }
                    // The dropped tx may be one of ours. By the time this
                    // event fires the correlator has waited out the eviction
                    // window without seeing it in a block (a confirmation
                    // retires the entry silently instead), so its predicted
                    // pool state is never going to exist. Without this the
                    // pool stays pinned behind that prediction until TTL —
                    // `validity-range`, five minutes by default.
                    let own = <[u8; 32]>::try_from(tx_hash.as_slice())
                        .ok()
                        .map(|h| self.v4_chain_tracker.discard_by_tx_hash(&h.into()))
                        .unwrap_or(0);
                    if own > 0 {
                        warn!(
                            tx_hash = %hex::encode(&tx_hash),
                            pools = own,
                            "our in-flight tx vanished from the mempool; discarded its chain",
                        );
                    }
                    if n > 0 || own > 0 {
                        self.sync_in_flight_metrics();
                    }
                }
                IndexEvent::TipAdvanced { .. } => {
                    // Tip tracking is handled by the shared state;
                    // the scooper uses this event to unblock the sync loop.
                }
                IndexEvent::Rollback { to_slot } => {
                    trace!(to_slot, "rollback");
                    self.v4_chain_tracker.discard_all();
                }
            }
        }

        if !updates.is_empty()
            && let Err(err) = self.write_updates(&updates)
        {
            warn!("could not log updates: {err:#}");
        }
    }

    /// Run one cycle of incremental accumulation → build → evaluate → submit.
    ///
    /// Iterates candidate orders one at a time. For each: clone accumulator,
    /// try adding the order, build+evaluate, check limits. If within limits,
    /// accept the candidate; if over limits, submit the previous state.
    /// Sync the metrics in-flight snapshot from the chain tracker.
    fn sync_in_flight_metrics(&self) {
        let pools = self.v4_chain_tracker.in_flight_pools();
        let orders = self.v4_chain_tracker.in_flight_order_inputs();
        let tx_count = self.v4_chain_tracker.in_flight_tx_count();
        self.metrics.update_in_flight(&pools, &orders, tx_count);
    }

    /// Sync quarantine snapshot to the metrics layer for API/dashboard.
    fn sync_quarantine_metrics(&self) {
        self.metrics.update_quarantine(self.quarantine_snapshot());
    }

    ///
    /// This naturally supports multi-pool transactions when orders target
    /// different pools.
    async fn run_v4_batch_cycle(&mut self) -> bool {
        let exec = match &self.v4_execution {
            Some(e) => e.clone(),
            None => {
                trace!("v4 execution not configured, skipping batch cycle");
                return false;
            }
        };

        // Ensure language views are computed
        if self.v4_language_views.is_none() {
            let lv = crate::sundaev4::submit::encode_language_views(&exec.plutus_v3_cost_model);
            debug!(
                "computed PlutusV3 language views ({} bytes) from config cost model ({} params)",
                lv.len(),
                exec.plutus_v3_cost_model.len()
            );
            self.v4_language_views = Some(lv);
        }
        let language_views = self.v4_language_views.clone().unwrap();

        // Snapshot state
        let v4_state = match &self.v4_state {
            Some(s) => s.lock().await.latest().into_owned(),
            None => {
                trace!("v4 state not available, skipping batch cycle");
                return false;
            }
        };

        let settings = match &v4_state.settings {
            Some(s) => s.clone(),
            None => {
                debug!("v4 settings not yet loaded, skipping batch cycle");
                return false;
            }
        };

        if !self.access_config_logged {
            crate::sundaev4::access::log_config(
                &exec.pool_allowlists,
                settings.datum.authorized_scoopers.as_ref(),
                &v4_state.pools,
            );
            crate::sundaev4::access::log_blacklist(&exec.blacklisted_pools, &v4_state.pools);
            self.access_config_logged = true;
        }

        // Judged up front, before anything below borrows the scooper: the
        // verdicts only need the state snapshot.
        let rate_guarded = self.apply_rate_guards(&v4_state);

        // The network tip (actual chain tip, falling back to the last block we
        // processed) anchors the validity interval's *start*; wall clock
        // anchors everything that means "now", including the TTL.
        let tip_slot = v4_state.network_tip_slot.unwrap_or(v4_state.tip_slot);
        let current_slot = self.now_slot(tip_slot);
        let validity = crate::sundaev4::tx_builder::ValidityWindow::new(
            tip_slot,
            current_slot,
            exec.validity_range,
        );

        // Select collateral. Must cover total_collateral (= final tx_fee * 1.5)
        // plus min UTxO on the collateral return output. We size against
        // `MAX_REAL_TX_FEE` (not the first-pass `TX_FEE` placeholder), since
        // the rebuild writes the real fee via fee_override — and a too-small
        // collateral input makes collateral_return drop below min_utxo.
        let ada_asset = crate::cardano_types::AssetClass {
            policy: vec![],
            token: vec![],
        };
        // Wallet UTxOs already spent by in-flight txs are gone as far as the
        // mempool is concerned — offering them to this build would produce a
        // guaranteed node reject (this is how chained tx f0fc5876… died:
        // its funding input was the previous scoop's funding input).
        let consumed_wallet = self.v4_chain_tracker.consumed_wallet_inputs();
        let min_collateral_ada =
            crate::sundaev4::tx_builder::MAX_REAL_TX_FEE * 3 / 2 + MIN_COLLATERAL_RETURN;
        let collateral =
            v4_state.wallet_utxos.iter().filter(|(i, _)| !consumed_wallet.contains(i)).find(
                |(_, v)| {
                    use num_traits::ToPrimitive;
                    v.get(&ada_asset).unwrap().to_u64().unwrap_or(0) >= min_collateral_ada
                },
            );
        let (collateral_input, collateral_value) = match collateral {
            Some((input, value)) => (input.clone(), value.clone()),
            None => {
                warn!(
                    min_ada = min_collateral_ada,
                    wallet_utxos = v4_state.wallet_utxos.len(),
                    "no wallet UTxO with sufficient ADA for collateral"
                );
                return false;
            }
        };

        // Funding UTxO candidate: covers min-ada bumps on pool or fulfillment
        // outputs and any gap between the order fee deductions and the tx
        // fee, returning the remainder as scooper change. It is spent only
        // when the builder reports `FundingRequired` (see
        // `build_and_submit_plan`); a scoop whose deductions cover the tx fee
        // exactly spends no wallet UTxO. It must carry enough ada for a
        // worst-case bump plus the change floor. We pick the smallest UTxO
        // that clears the threshold to avoid tying up large balances. The
        // collateral UTxO may also fund (the ledger allows one UTxO as both
        // a spent input and collateral); other UTxOs are preferred so the
        // collateral stays unspent for the next scoop.
        const MIN_FUNDING_ADA: u64 = 2_500_000;
        // Funding candidates: confirmed wallet UTxOs not consumed by any
        // in-flight tx, plus — when we can submit through the local node —
        // the change outputs our in-flight txs predict (funding one chained
        // scoop from the previous one's change). A predicted funding source
        // forces node submission, since only that node is guaranteed to see
        // the creating tx.
        let predicted_wallet = if self.v4_node_submit.is_some() {
            self.v4_chain_tracker.predicted_wallet_utxos()
        } else {
            Default::default()
        };
        let funding = v4_state
            .wallet_utxos
            .iter()
            .filter(|(i, _)| !consumed_wallet.contains(i))
            .map(|(i, v)| (i, v, false))
            .chain(predicted_wallet.iter().map(|(i, v)| (i, v, true)))
            .filter(|(_, v, _)| {
                use num_traits::ToPrimitive;
                v.get(&ada_asset).unwrap().to_u64().unwrap_or(0) >= MIN_FUNDING_ADA
            })
            .min_by_key(|(i, v, is_predicted)| {
                use num_traits::ToPrimitive;
                // Prefer confirmed UTxOs, then UTxOs other than the
                // collateral, then the smallest.
                (
                    *is_predicted,
                    *i == &collateral_input,
                    v.get(&ada_asset).unwrap().to_u64().unwrap_or(0),
                )
            });
        let funding_is_predicted = funding.map(|(_, _, p)| p).unwrap_or(false);
        let funding_owned: Option<(TransactionInput, crate::cardano_types::Value)> =
            funding.map(|(i, v, _)| (i.clone(), v.clone()));
        if funding_owned.is_none() {
            // Unreachable while the collateral qualifies (its floor is above
            // MIN_FUNDING_ADA). Kept as a guard: the batch search builds with
            // this candidate, and a FundingRequired there would bail the
            // search instead of sizing the batch.
            warn!(
                min_ada = MIN_FUNDING_ADA,
                wallet_utxos = v4_state.wallet_utxos.len(),
                "no wallet UTxO available for funding; skipping scoop cycle"
            );
            return false;
        }

        // Filter orders: exclude in-flight and quarantined, sort oldest first
        let in_flight_inputs = self.v4_chain_tracker.in_flight_order_inputs();
        let in_flight_pools = self.v4_chain_tracker.in_flight_pools();
        let n_in_flight_orders = in_flight_inputs.len();
        let mut n_quarantined = 0u32;
        // Orders naming an OrderConfig token we haven't indexed. The order
        // validator's withdraw handler demands that config as a reference
        // input, so dispatching one builds a tx that can only fail eval.
        // Skipped, not quarantined: the config UTxO may be minted later,
        // at which point the order becomes live.
        let mut n_config_missing = 0u32;
        // Inputs to be permanently quarantined this pass — collected in the
        // filter chain (where we hold only `&self`) and applied below.
        let mut quarantine_budget_zero: Vec<TransactionInput> = Vec::new();
        let mut candidates: Vec<_> = v4_state
            .orders
            .iter()
            // Swap, (proportional) Deposit, and Withdraw are handled. Claim
            // isn't yet supported. Deposits that don't fit a proportional
            // unit against any indexed pool get filtered out in the matching
            // step below; CS withdraws fall out at resolve time.
            .filter(|o| {
                matches!(
                    o.constraint,
                    crate::sundaev4::Constraint::Swap { .. }
                        | crate::sundaev4::Constraint::Deposit { .. }
                        | crate::sundaev4::Constraint::Withdraw { .. },
                )
            })
            .filter(|o| !in_flight_inputs.contains(&o.input))
            .filter(|o| {
                use num_traits::ToPrimitive;
                if self.is_quarantined(&o.input, current_slot) {
                    n_quarantined += 1;
                    return false;
                }
                // Fee redesign (SUNDAE-2587): the scooper's compensation
                // is the deduction itself — min(max_per_execution,
                // service_budget) on a terminal fill. Zero means the order
                // pays nothing, ever: economically unscoopable. Quarantine
                // permanently — V4 orders don't TTL.
                let settlement = o
                    .datum
                    .max_per_execution
                    .clone()
                    .min(o.datum.service_budget.clone())
                    .unwrap()
                    .to_u64()
                    .unwrap_or(0);
                if settlement == 0 {
                    quarantine_budget_zero.push(o.input.clone());
                    n_quarantined += 1;
                    return false;
                }
                if !v4_state.order_configs.contains_key(&o.datum.config_token) {
                    trace!(
                        order = %o.input,
                        config_token = %hex::encode(&o.datum.config_token),
                        "order references an unindexed OrderConfig; skipping"
                    );
                    n_config_missing += 1;
                    return false;
                }
                true
            })
            .cloned()
            .collect();

        // Strategy orders become scoopable when a posted intent authorizes
        // an execution. Synthesize a swap-shaped view of each matched order
        // so the ordinary routing/batching/fee pipeline handles it; the SSE
        // itself rides to the tx_builder as the strategy_order withdrawal
        // redeemer (in canonical input order).
        let mut strategy_executions: BTreeMap<TransactionInput, pallas_primitives::PlutusData> =
            BTreeMap::new();
        // For the allowlist gate (`PoolAllowlists::permits`).
        let mut strategy_constraints: BTreeMap<
            TransactionInput,
            crate::sundaev4::StrategyConstraints,
        > = BTreeMap::new();
        // A claim-hinted intent that matched: executes as a dedicated
        // single-order plan, short-circuiting the normal accumulation cycle.
        let mut pending_claim_plan: Option<crate::sundaev4::batch::ScoopPlan> = None;
        if let Some(intents) = &self.v4_intents {
            use crate::sundaev4::intents;
            // The on-chain check is interval.includes(execution, tx_range):
            // the intent's window must contain the tx's whole validity range.
            let tx_start_ms = exec.slot_config.slot_to_posix_ms(validity.start);
            let tx_end_ms = exec.slot_config.slot_to_posix_ms(validity.ttl);
            let store = intents.store.lock().await;
            let now = intents::now_ms();
            for order in v4_state.orders.iter() {
                if !matches!(
                    order.constraint,
                    crate::sundaev4::Constraint::Strategy { .. }
                ) {
                    continue;
                }
                if in_flight_inputs.contains(&order.input)
                    || self.is_quarantined(&order.input, current_slot)
                {
                    continue;
                }
                // Same gate as the regular candidate filter: without the
                // referenced OrderConfig as a reference input, the order
                // validator's withdraw handler fails and the doomed build
                // aborts the whole cycle (seen live with intent a7c96e58…
                // whose order named a never-minted config token).
                if !v4_state.order_configs.contains_key(&order.datum.config_token) {
                    trace!(
                        order = %order.input,
                        config_token = %hex::encode(&order.datum.config_token),
                        "strategy order references an unindexed OrderConfig; skipping"
                    );
                    n_config_missing += 1;
                    continue;
                }
                let key = (
                    order.input.0.transaction_id.as_ref().to_vec(),
                    order.input.0.index,
                );
                for intent in store.valid_for_order(&key, now) {
                    if let Some(hint) = &intent.hint {
                        let crate::sundaev4::intents::ExecutionHint::Claim { pool: pool_hex } =
                            hint;
                        if pending_claim_plan.is_some()
                            || intent.sse.execution.final_destination.is_some()
                            || !intents::window_covers(&intent.sse, tx_start_ms, tx_end_ms)
                        {
                            continue;
                        }
                        match self.plan_claim_for_intent(
                            order,
                            intent,
                            pool_hex,
                            &v4_state,
                            &in_flight_pools,
                            &exec,
                        ) {
                            Some((plan, sse_pd)) => {
                                info!(
                                    order = %order.input,
                                    intent = %hex::encode(&intent.intent_id),
                                    pool = %pool_hex,
                                    "claim intent matched; dispatching dedicated claim scoop",
                                );
                                strategy_executions.insert(order.input.clone(), sse_pd);
                                pending_claim_plan = Some(plan);
                                break;
                            }
                            None => continue,
                        }
                    }
                    if intent.sse.execution.final_destination.is_some() {
                        debug!(
                            order = %order.input,
                            "strategy intent picks a final destination; not yet supported",
                        );
                        continue;
                    }
                    if !intents::window_covers(&intent.sse, tx_start_ms, tx_end_ms) {
                        trace!(
                            order = %order.input,
                            "strategy intent window doesn't cover the tx validity range",
                        );
                        continue;
                    }
                    let Some(constraint) = intents::synthesize_swap_constraint(order, &intent.sse)
                    else {
                        debug!(
                            order = %order.input,
                            "strategy intent shape not yet supported (ADA-only/multi-asset \
                             offer, or nothing to swap)",
                        );
                        continue;
                    };
                    let Ok(sse_pd) =
                        minicbor::decode::<pallas_primitives::PlutusData>(&intent.sse_cbor)
                    else {
                        continue;
                    };
                    if self.logged_intent_matches.insert(intent.intent_id.clone()) {
                        info!(
                            order = %order.input,
                            intent = %hex::encode(&intent.intent_id),
                            "strategy order matched with intent; dispatching as swap",
                        );
                    }
                    strategy_executions.insert(order.input.clone(), sse_pd);
                    if let Some(constraints) = order.constraint.strategy() {
                        strategy_constraints.insert(order.input.clone(), constraints.clone());
                    }
                    candidates.push(Arc::new(crate::sundaev4::SundaeV4Order {
                        input: order.input.clone(),
                        address: order.address.clone(),
                        value: order.value.clone(),
                        datum: order.datum.clone(),
                        constraint,
                        slot: order.slot,
                    }));
                    break;
                }
            }
        }
        // Provisional candidates: unconfirmed orders observed in the local
        // node's mempool. They dispatch through the same pipeline but are
        // never mixed with confirmed orders in one tx (blast-radius policy:
        // if the provisional parent dies, only the purely-provisional scoop
        // dies with it). Sorting them strictly last plus the mixing guard in
        // the dispatch loop enforces the separation.
        let mut provisional_inputs: BTreeSet<TransactionInput> = BTreeSet::new();
        let mut provisional_parent: BTreeMap<TransactionInput, Vec<u8>> = BTreeMap::new();
        if let Some(prov) = &self.v4_provisional {
            let (dispatchable, spent_provisionally) = {
                let p = prov.lock().unwrap();
                (p.dispatchable_orders(), p.spent_inputs())
            };
            // Orders some unconfirmed tx already spends (a cancellation, or
            // a competitor's scoop) are off the table before the block says
            // so — dispatching them would build a tx that can't settle.
            if !spent_provisionally.is_empty() {
                let before = candidates.len();
                candidates.retain(|o| !spent_provisionally.contains(&o.input));
                let dropped = before - candidates.len();
                if dropped > 0 {
                    debug!(dropped, "skipping orders spent by unconfirmed mempool txs");
                }
            }
            // The indexer may confirm an order a beat before the correlator
            // retires its provisional copy — never present both copies to
            // the accumulator.
            let confirmed_inputs: BTreeSet<TransactionInput> =
                candidates.iter().map(|o| o.input.clone()).collect();
            for (order, parent) in dispatchable {
                if confirmed_inputs.contains(&order.input) {
                    continue;
                }
                if !matches!(
                    order.constraint,
                    crate::sundaev4::Constraint::Swap { .. }
                        | crate::sundaev4::Constraint::Deposit { .. }
                        | crate::sundaev4::Constraint::Withdraw { .. },
                ) {
                    continue;
                }
                if in_flight_inputs.contains(&order.input)
                    || self.is_quarantined(&order.input, current_slot)
                {
                    continue;
                }
                {
                    use num_traits::ToPrimitive;
                    let settlement = order
                        .datum
                        .max_per_execution
                        .clone()
                        .min(order.datum.service_budget.clone())
                        .unwrap()
                        .to_u64()
                        .unwrap_or(0);
                    if settlement == 0 {
                        continue;
                    }
                }
                if !v4_state.order_configs.contains_key(&order.datum.config_token) {
                    n_config_missing += 1;
                    continue;
                }
                provisional_inputs.insert(order.input.clone());
                provisional_parent.insert(order.input.clone(), parent);
                candidates.push(order);
            }
        }
        // Canonical (TxOutRef) admission order, confirmed before provisional.
        // The deployed route constraint requires each pool's transcript step
        // claims to be strictly increasing along the canonical order-input
        // walk, so same-pool orders MUST enter the batch in TxOutRef order —
        // sorting by age (slot) built txs the route module rejects whenever
        // two orders' hash order disagreed with their slot order. The
        // accumulator's check_canonical_append catches anything this sort
        // can't see (e.g. a provisional order sorting before a confirmed one
        // on the same pool); rejected orders just go in the next tx.
        candidates.sort_by_key(|o| (provisional_inputs.contains(&o.input), o.input.clone()));

        // Operator health snapshot: the numbers that answer "why is nothing
        // happening" without log archaeology.
        {
            use num_traits::ToPrimitive;
            let spendable: Vec<u64> = v4_state
                .wallet_utxos
                .iter()
                .filter(|(i, _)| !consumed_wallet.contains(i))
                .map(|(_, v)| v.get(&ada_asset).unwrap().to_u64().unwrap_or(0))
                .collect();
            let (prov_orders, prov_spent, foreign_count) = self
                .v4_provisional
                .as_ref()
                .map(|p| {
                    let prov = p.lock().unwrap();
                    let (o, sp) = prov.counts();
                    (o, sp, prov.foreign_pools().len())
                })
                .unwrap_or((0, 0, 0));
            self.metrics.update_ops(crate::metrics::OpsSnapshot {
                wallet_spendable_utxos: spendable.len(),
                wallet_total_ada: spendable.iter().sum(),
                wallet_consumed_in_flight: consumed_wallet.len(),
                funding_candidates: spendable.iter().filter(|ada| **ada >= MIN_FUNDING_ADA).count()
                    + predicted_wallet.len(),
                collateral_available: true, // we bailed above if not
                pending_orders: candidates.len(),
                oldest_pending_slot: candidates.first().map(|o| o.slot),
                provisional_orders: prov_orders,
                provisional_spent: prov_spent,
                foreign_pools: foreign_count,
                config_missing_orders: n_config_missing as usize,
                restricted_pools: exec.pool_allowlists.0.len(),
                backoff_active: self.backoff_until_after_slot.is_some(),
            });
        }

        // Apply any permanent quarantines deferred from the filter chain
        // (we couldn't borrow `&mut self` while iterating).
        for input in quarantine_budget_zero {
            if !matches!(
                self.quarantine.get(&input),
                Some(Quarantine::Permanent { .. }),
            ) {
                warn!(
                    order = %input,
                    "permanently quarantining: budget == 0 (max_protocol_fee = 0); \
                     can never satisfy `budget * n >= tx.fee`",
                );
                self.quarantine.insert(
                    input,
                    Quarantine::Permanent {
                        reason: "budget == 0".into(),
                    },
                );
            }
        }
        self.sync_quarantine_metrics();

        if candidates.is_empty() && pending_claim_plan.is_none() {
            if n_in_flight_orders > 0 || n_quarantined > 0 || n_config_missing > 0 {
                debug!(
                    n_in_flight_orders,
                    n_quarantined,
                    n_config_missing,
                    in_flight_pools = ?in_flight_pools.iter().map(|i| i.to_string()).collect::<Vec<_>>(),
                    total_orders = v4_state.orders.len(),
                    "\u{23f3} all orders in-flight or quarantined, waiting"
                );
            }
            // Nothing of ours to scoop: see whether a resting foreign order
            // is worth filling against one of our pools for the protocol.
            if self
                .try_foreign_fill(
                    &v4_state,
                    &exec,
                    &settings,
                    &language_views,
                    &collateral_input,
                    &collateral_value,
                    &funding_owned,
                    &in_flight_pools,
                )
                .await
            {
                return true;
            }
            return false;
        }

        // Build script store once (cached across cycles)
        if self.v4_script_store.is_none() {
            match crate::sundaev4::evaluator::ScriptStore::from_ref_utxos(
                &v4_state.ref_utxo_outputs,
            ) {
                Ok(mut s) => {
                    if let Some(rt) = &self.v4_butane {
                        for (role, ds) in &rt.scripts {
                            match s.insert_with_version(&ds.script_bytes, ds.plutus_version) {
                                Ok(h) => tracing::debug!(
                                    role, hash = %hex::encode(h), "butane script in store",
                                ),
                                Err(e) => tracing::warn!(role, "butane script unusable: {e:#}",),
                            }
                        }
                    }
                    self.v4_script_store = Some(s);
                }
                Err(e) => {
                    error!(error = %e, "failed to build script store from ref UTxOs");
                    return false;
                }
            }
        }
        let script_store = self.v4_script_store.as_ref().unwrap();

        // Claim-hinted intents execute as a dedicated single-order plan,
        // short-circuiting accumulation. Must sit AFTER the lazy script-store
        // initialisation above — a fresh process can match a claim on its
        // very first cycle.
        if pending_claim_plan.is_some() {
            let claim_plan = pending_claim_plan.take().unwrap();
            return self
                .build_and_submit_plan(
                    claim_plan,
                    &settings,
                    &exec,
                    &v4_state,
                    &language_views,
                    &collateral_input,
                    &collateral_value,
                    &funding_owned,
                    &strategy_executions,
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    funding_is_predicted,
                    None,
                )
                .await;
        }

        // ── Phase 1: Accumulate valid orders (cheap, no tx eval) ──────────
        //
        // Save checkpoints after each successful add so we can binary search
        // for the largest batch within execution limits.

        let mut accum = Accumulator::new(exec.protocol_share);
        let mut checkpoints: Vec<Accumulator> = Vec::new();

        // Base pool view for dispatch:
        //   1. Drop blacklisted pools (structurally unscoopable; e.g. CS pool
        //      with non-zero fee_split protocol_share that cs_check can never
        //      honour).
        //   2. Overlay chain-tracker predictions so the swap router and
        //      deposit/withdraw lookups both chain off our own in-flight txs
        //      rather than the stale on-chain UTxO that we've already spent.
        //      Without this overlay, the router would route against the
        //      pre-spend pool input and the resulting tx would race itself —
        //      node returns BadInputsUTxO since our own predecessor tx in the
        //      mempool already consumed that input.
        // Foreign scoop predictions from the mempool: other actors' txs
        // spending pools we track. Our own submissions also land in the
        // provisional store (the monitor can't tell), so filter them by our
        // in-flight set — the chain tracker is authoritative for ours.
        let own_tx_hashes = self.v4_chain_tracker.in_flight_tx_hashes();
        let mut foreign_pools: BTreeMap<
            crate::sundaev3::Ident,
            (
                Arc<crate::sundaev4::SundaeV4Pool>,
                Vec<u8>,
                TransactionInput,
            ),
        > = BTreeMap::new();
        if let Some(prov) = &self.v4_provisional {
            for (ident, fp) in prov.lock().unwrap().foreign_pools() {
                if own_tx_hashes.iter().any(|h| h.as_ref() == fp.source_tx.as_slice()) {
                    continue;
                }
                foreign_pools.insert(ident, (fp.pool, fp.source_tx, fp.spent_input));
            }
        }
        // Conflict rule: a foreign tx spending the same base UTxO as our
        // in-flight chain can only be in OUR node's mempool if our tx no
        // longer is (the node rejects conflicting txs). We lost the race —
        // discard our chain now and rebuild on theirs, instead of waiting
        // for the block to tell us.
        for (ident, (_, source, spent_input)) in &foreign_pools {
            if self.v4_chain_tracker.latest_predicted_pool(ident).is_some()
                && let Some(base) = v4_state.pools.get(ident)
                && &base.input == spent_input
            {
                warn!(
                    pool = %ident,
                    foreign = %hex::encode(source),
                    "foreign mempool scoop conflicts with our in-flight chain; rebuilding on theirs",
                );
                self.v4_chain_tracker.discard_chain_and_related(ident);
            }
        }
        // Effective pool per ident: our chain tip normally; the foreign
        // prediction when it IS the tip (it spends our latest predicted
        // output — someone chained on us) or when we have no chain.
        let mut foreign_pool_parent: BTreeMap<crate::sundaev3::Ident, Vec<u8>> = BTreeMap::new();
        // Pools whose keeper-maintained rate is stale, or whose vault cannot
        // be read, are withheld like a blacklisted pool: their orders wait.
        let pools_filtered: std::collections::BTreeMap<_, _> = v4_state
            .pools
            .iter()
            .filter(|(ident, _)| !exec.blacklisted_pools.contains(ident))
            .filter(|(ident, _)| !rate_guarded.contains(ident))
            // A pool whose scoop action names a module hash the config does
            // not know (or an action shape the tx builder cannot build) is
            // not scooped. The indexer logs the reason at classification;
            // see `detect_pool_type`.
            .filter(
                |(ident, pool)| match exec.module_scripts.pool_modules(&pool.pool_datum) {
                    Ok(_) => true,
                    Err(e) => {
                        trace!(pool = %ident, "skipping pool with unsupported modules: {e}");
                        false
                    }
                },
            )
            // A pool whose module config the scooper does not hold (bootstrap
            // could not recover it, so `detect_pool_type` guessed) is not
            // scooped: the module rejects a config that does not hash to the
            // pool's slot. Bootstrap logs the WARN that names the pool.
            .filter(|(ident, pool)| {
                match crate::sundaev4::module_configs_match_datum(pool, &exec) {
                    Ok(()) => true,
                    Err(e) => {
                        debug!(pool = %ident, "skipping pool without a matching module config: {e}");
                        false
                    }
                }
            })
            .map(|(ident, pool)| {
                let own = self.v4_chain_tracker.latest_predicted_pool(ident);
                let foreign = foreign_pools.get(ident);
                let effective = match (own, foreign) {
                    (Some(own), Some((fpool, fsource, fspent))) if fspent == &own.input => {
                        foreign_pool_parent.insert(ident.clone(), fsource.clone());
                        fpool.clone()
                    }
                    (Some(own), _) => own.pool.clone(),
                    (None, Some((fpool, fsource, _))) => {
                        foreign_pool_parent.insert(ident.clone(), fsource.clone());
                        fpool.clone()
                    }
                    (None, None) => pool.clone(),
                };
                (ident.clone(), effective)
            })
            .collect();

        let mut skip_no_pool = 0u32;
        let mut skip_add_failed = 0u32;
        let mut skip_no_route = 0u32;
        let mut skip_not_allowlisted = 0u32;
        // A pool the allowlist withheld leaves the router with nothing to
        // route through, which counts as skip_no_route and reads in the
        // summary as though no pool existed. Counted apart so the summary
        // distinguishes "nobody made this pool" from "this owner may not use
        // it", which are the operator's problem and the user's respectively.
        let mut skip_no_route_allowlisted = 0u32;
        let mut skip_route_failed = 0u32;
        // Swaps routed narrow under a backlog, by how many pools: 1, 2, 3.
        let mut narrow_routed = [0u32; router::NARROW_MAX_POOLS];
        let mut n_confirmed_added = 0u32;
        let mut n_provisional_added = 0u32;

        self.cswaps_inflight.retain(|oref, ttl| {
            current_slot <= *ttl && v4_state.cardano_swaps.orders.contains_key(oref)
        });
        let cswaps_snapshot = self.cardano_swaps_snapshot(&v4_state, &exec);
        let mut conversion_edges = crate::sundaev4::conversions::routable_edges(&exec.conversions);
        if let Some(snap) = &cswaps_snapshot {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            conversion_edges.extend(snap.edges(now_ms));
        }
        if let Some(rt) = &self.v4_butane {
            if exec.plutus_v2_cost_model.is_some() {
                conversion_edges.extend(rt.edges());
            } else {
                tracing::warn!(
                    "butane runtime loaded but plutus-v2-cost-model is not \
                     configured — edges disabled",
                );
            }
        }
        // Orders that found no route this cycle, with their pair's state;
        // recorded in `self.no_route` after the loop.
        let mut no_route_found: Vec<(TransactionInput, PairState)> = Vec::new();
        // Swaps skipped because their pair has not changed since they found
        // no route.
        let mut skip_no_route_unchanged = 0u32;
        let edges_now = Arc::new(conversion_edges.clone());
        if exec.backlog_group_by_pool
            && exec.backlog_narrow_routing_at.is_some_and(|at| candidates.len() >= at)
        {
            let tracker = &self.v4_chain_tracker;
            group_by_pool(&mut candidates, &pools_filtered, |ident| tracker.chain_depth(ident));
        }
        'orders: for order in &candidates {
            if accum.order_count() >= self.v4_batch_limits.max_orders {
                break;
            }

            // Dispatch by constraint kind. Deposit/Withdraw target a specific
            // pool identified by the LP token in the order's offered/
            // min_received list — direct match by ident.
            //
            // Swap orders are pool-agnostic on chain: the constraint just
            // says "give me ≥ min_received of asset B for X of asset A". Any
            // pool, or split across pools, that satisfies that is valid. So
            // we ALWAYS route swaps through the router — it picks the best
            // single-pool or multi-pool split. Falling back to "first pool
            // with both assets" picked a suboptimal pool and rejected the
            // order when a better pool existed.
            let is_provisional = provisional_inputs.contains(&order.input);
            let order_strategy = strategy_constraints.get(&order.input);
            if is_provisional && n_confirmed_added > 0 {
                // Provisional orders ride their own tx; the loop re-runs
                // immediately after this one submits, so they only wait one
                // build cycle, not a block.
                continue;
            }
            let mut candidate = accum.clone();
            let added = match &order.constraint {
                crate::sundaev4::Constraint::Deposit { .. }
                | crate::sundaev4::Constraint::Withdraw { .. }
                | crate::sundaev4::Constraint::Swap { .. }
                    if batch::is_liquidity_op(order, &pools_filtered) =>
                {
                    // Multi-leg liquidity op: LP burned in some pools, LP
                    // minted in others (movement, multi-withdrawal,
                    // multi-deposit or a mix). Each leg is a proportional
                    // pool op; the order is fulfilled once.
                    let (burn_specs, mint_specs) = batch::lp_legs(order, &pools_filtered);
                    let idents: Vec<_> = burn_specs
                        .iter()
                        .chain(mint_specs.iter())
                        .map(|(p, _)| p.clone())
                        .collect();
                    if !idents
                        .iter()
                        .all(|p| exec.pool_allowlists.permits(p, order, order_strategy))
                    {
                        trace!(order = %order.input, "order dispatch: liquidity op, not on a pool's allowlist");
                        skip_not_allowlisted += 1;
                        continue;
                    }
                    tracing::info!(
                        order = %order.input,
                        kind = "liquidity-op",
                        burns = ?burn_specs.iter().map(|(p, q)| format!("{p}:{q}")).collect::<Vec<_>>(),
                        mints = ?mint_specs.iter().map(|(p, q)| format!("{p}:{q}")).collect::<Vec<_>>(),
                        "order dispatch",
                    );
                    let resolve = |specs: &[(crate::sundaev3::Ident, crate::bigint::BigInt)]| {
                        specs
                            .iter()
                            .map(|(p, q)| {
                                pick_effective_pool(
                                    &candidate,
                                    &self.v4_chain_tracker,
                                    &v4_state,
                                    p,
                                )
                                .map(|pool| (p.clone(), q.clone(), pool))
                            })
                            .collect::<Option<Vec<_>>>()
                    };
                    let (Some(burns), Some(mints)) = (resolve(&burn_specs), resolve(&mint_specs))
                    else {
                        skip_no_pool += 1;
                        continue;
                    };
                    let plain_offered = batch::plain_offered(order, &pools_filtered);
                    let plain_floors = batch::plain_floors(order, &pools_filtered);
                    let limits = {
                        use num_traits::ToPrimitive;
                        let budget =
                            order.datum.max_per_execution.clone().unwrap().to_u64().unwrap_or(0);
                        let base_fee_lov =
                            v4_state.fee_settings.as_ref().map(|f| f.base_fee).unwrap_or(0);
                        // Every burn and mint leg is a pool touch and a
                        // transcript step the order's budget has to buy,
                        // priced like a routed hop. What is left buys the
                        // swap stage between the legs.
                        let legs = burn_specs.len() + mint_specs.len();
                        let all = router::RoutingLimits::from_budget(
                            budget,
                            base_fee_lov,
                            exec.cost_per_pool_lovelace,
                            exec.cost_per_step_lovelace,
                        );
                        // The pool cap counts every pool, the legs too.
                        let max_pools = self
                            .route_pool_caps
                            .get(&order.input)
                            .map_or(all.max_pools, |&cap| all.max_pools.min(cap));
                        router::RoutingLimits {
                            max_pools: max_pools.saturating_sub(legs),
                            max_steps: all.max_steps.saturating_sub(legs),
                        }
                    };
                    match candidate.try_add_liquidity_op(
                        order,
                        &burns,
                        &mints,
                        &plain_offered,
                        &plain_floors,
                        &pools_filtered,
                        limits,
                    ) {
                        Ok(()) => true,
                        Err(e) => {
                            skip_add_failed += 1;
                            tracing::info!(error = %e, order = %order.input, "try_add failed");
                            false
                        }
                    }
                }
                crate::sundaev4::Constraint::Deposit { .. } => {
                    let Some(pool_ident) =
                        batch::find_pool_for_deposit_order(order, &pools_filtered)
                    else {
                        tracing::info!(order = %order.input, "order dispatch: deposit, no pool match");
                        skip_no_pool += 1;
                        continue;
                    };
                    if !exec.pool_allowlists.permits(&pool_ident, order, order_strategy) {
                        trace!(
                            order = %order.input,
                            pool = %pool_ident,
                            "order dispatch: not on the pool's allowlist",
                        );
                        skip_not_allowlisted += 1;
                        continue;
                    }
                    tracing::info!(order = %order.input, kind = "deposit", matched_pool = %pool_ident, "order dispatch");
                    let effective_pool = pick_effective_pool(
                        &candidate,
                        &self.v4_chain_tracker,
                        &v4_state,
                        &pool_ident,
                    );
                    let Some(effective_pool) = effective_pool else {
                        skip_no_pool += 1;
                        continue;
                    };
                    match candidate.try_add_deposit(order, &pool_ident, &effective_pool) {
                        Ok(_) => true,
                        Err(deposit_err) => {
                            // A basket out of proportion with the pool still
                            // fills as a zap: a rebalancing swap, then the
                            // deposit that swap makes possible.
                            let mut zap_candidate = accum.clone();
                            // Constant-sum and stableswap admit a swap
                            // followed by a proportional deposit in one
                            // transcript; the other curves do not.
                            let zap = if !matches!(
                                effective_pool.pool_type,
                                crate::sundaev4::PoolType::ConstantSum { .. }
                                    | crate::sundaev4::PoolType::StableSwap { .. }
                                    | crate::sundaev4::PoolType::BandedConcentratedLiquidity { .. }
                            ) {
                                // A two-asset deposit is rejected on chain by
                                // cp_check, which reads both reserves rising as
                                // a zero-sized swap and fails its tightness
                                // test (sundae-v4's own cp_deposit.ak pins that
                                // as a `fail` test). Zapping there would only
                                // turn a cheap skip into a build failure, and a
                                // lone order failing to build is quarantined
                                // for good.
                                Err("only constant-sum, stableswap and banded pools zap: \
                                     constant product rejects the deposit step \
                                     on chain"
                                    .to_string())
                            } else if carries_route_constraint(&exec, order) {
                                Err("route-constrained orders can't zap: \
                                     check_intermediate_flow demands the deposit \
                                     consume the swap's payout exactly, which the \
                                     deposit's ceil-pin doesn't hit"
                                    .to_string())
                            } else {
                                zap_candidate.try_add_zap(order, &pool_ident, &effective_pool)
                            };
                            match zap {
                                Ok(()) => {
                                    candidate = zap_candidate;
                                    true
                                }
                                Err(zap_err) => {
                                    skip_add_failed += 1;
                                    tracing::info!(
                                        error = %deposit_err,
                                        zap_error = %zap_err,
                                        order = %order.input,
                                        "try_add failed",
                                    );
                                    false
                                }
                            }
                        }
                    }
                }
                crate::sundaev4::Constraint::Withdraw { .. } => {
                    let Some(pool_ident) =
                        batch::find_pool_for_withdraw_order(order, &pools_filtered)
                    else {
                        tracing::info!(order = %order.input, "order dispatch: withdraw, no pool match");
                        skip_no_pool += 1;
                        continue;
                    };
                    if !exec.pool_allowlists.permits(&pool_ident, order, order_strategy) {
                        trace!(
                            order = %order.input,
                            pool = %pool_ident,
                            "order dispatch: not on the pool's allowlist",
                        );
                        skip_not_allowlisted += 1;
                        continue;
                    }
                    tracing::info!(order = %order.input, kind = "withdraw", matched_pool = %pool_ident, "order dispatch");
                    let effective_pool = pick_effective_pool(
                        &candidate,
                        &self.v4_chain_tracker,
                        &v4_state,
                        &pool_ident,
                    );
                    let Some(effective_pool) = effective_pool else {
                        skip_no_pool += 1;
                        continue;
                    };
                    match candidate.try_add_withdraw(order, &pool_ident, &effective_pool) {
                        Ok(_) => true,
                        Err(e) => {
                            skip_add_failed += 1;
                            tracing::info!(error = %e, order = %order.input, "try_add failed");
                            false
                        }
                    }
                }
                _ => 'swap: {
                    // Swap: route through the optimizer against the
                    // accumulator's *current* pool state, so prior orders'
                    // depletion is visible. The router then naturally splits
                    // across pools when an earlier order has
                    // drained the optimal one.
                    let (offer_asset, _) = order.swap_offered();
                    let offer_amount = &order.swap_executable();
                    let Some((ask_asset, _)) = order.swap_min_received() else {
                        skip_add_failed += 1;
                        tracing::info!(
                            order = %order.input,
                            "{}",
                            crate::sundaev4::NO_MIN_RECEIVED
                        );
                        continue 'orders;
                    };
                    if offer_asset == ask_asset {
                        continue 'orders;
                    }
                    let pair_state =
                        PairState::of(&pools_filtered, &edges_now, offer_asset, ask_asset);
                    if self.no_route.get(&order.input) == Some(&pair_state) {
                        skip_no_route_unchanged += 1;
                        continue 'orders;
                    }
                    // Filtered after the overlay, never before — see
                    // `PoolAllowlists::retain_visible`.
                    let (pool_view, withheld_by_allowlist) =
                        exec.pool_allowlists.retain_visible_reporting(
                            candidate.current_pool_view(&pools_filtered),
                            order,
                            order_strategy,
                        );
                    // Per-order fan-out limits: the order's tx-fee budget
                    // buys it a number of pools and routing steps. Orders
                    // paying more get more elaborate routes.
                    let order_budget_lov: u64 = {
                        use num_traits::ToPrimitive;
                        // Fee redesign: the per-execution cap is what an
                        // execution can spend, so it buys the route fan-out.
                        order.datum.max_per_execution.clone().unwrap().to_u64().unwrap_or(0)
                    };
                    // base_fee already bought one pool and one step; the rest
                    // of the budget buys the extras (RoutingLimits::from_budget).
                    let base_fee_lov =
                        v4_state.fee_settings.as_ref().map(|f| f.base_fee).unwrap_or(0);
                    let mut limits = router::RoutingLimits::from_budget(
                        order_budget_lov,
                        base_fee_lov,
                        exec.cost_per_pool_lovelace,
                        exec.cost_per_step_lovelace,
                    );
                    // A route this order took before was over the per-tx
                    // execution limits on its own: route it through fewer
                    // pools.
                    if let Some(&cap) = self.route_pool_caps.get(&order.input) {
                        limits.max_pools = limits.max_pools.min(cap);
                    }
                    // Orders carrying the route constraint module are held
                    // to what the deployed module can validate: a linear
                    // full-flow chain. Plain swap-constraint orders may
                    // blend across parallel paths (min_received is their
                    // only on-chain output check).
                    let route_constraint_data =
                        order.datum.constraints.iter().find_map(|(h, d)| {
                            (exec.module_scripts.kind_of(h)
                                == Some(crate::sundaev4::ModuleKind::RouteOrder))
                            .then_some(d)
                        });
                    let has_route_module = route_constraint_data.is_some();
                    // The route constraint's payload is a pool whitelist;
                    // when non-empty, route_lib.check_pool_whitelisted
                    // rejects any pool outside it, so restrict the router's
                    // view to match. A malformed payload can never validate
                    // on-chain (route.ak `expect`s a List<Ident>), so skip
                    // those orders instead of quarantine-looping them.
                    let route_whitelist = match route_constraint_data
                        .map(crate::sundaev4::parse_route_whitelist)
                    {
                        None => Vec::new(),
                        Some(Ok(whitelist)) => whitelist,
                        Some(Err(e)) => {
                            tracing::warn!(
                                order = %order.input,
                                error = %e,
                                "order dispatch: unparseable route whitelist; order can never validate, skipping",
                            );
                            skip_no_route += 1;
                            continue 'orders;
                        }
                    };
                    let pool_view = if route_whitelist.is_empty() {
                        pool_view
                    } else {
                        pool_view
                            .into_iter()
                            .filter(|(ident, _)| route_whitelist.contains(ident))
                            .collect()
                    };
                    // The route module's redeemer attests pool transcript
                    // steps only — a conversion leg (e.g. a Butane mint) is
                    // unrepresentable in it — so route-module orders route
                    // through pools alone.
                    let conversion_edges: &[crate::sundaev4::conversions::ConversionEdge] =
                        if has_route_module {
                            &[]
                        } else {
                            &conversion_edges
                        };
                    // Under a large backlog, the fewest pools that fill the
                    // order, so more orders fit in a scoop: see
                    // `backlog_narrow_routing_at`. Route-module orders keep
                    // their serial path below. If no narrow route clears the
                    // order's floor, it takes the best split as usual.
                    let narrow = !has_route_module
                        && exec.backlog_narrow_routing_at.is_some_and(|at| candidates.len() >= at);
                    if narrow
                        && let Some(cap) =
                            router::find_narrowest_route(
                                &pool_view,
                                conversion_edges,
                                offer_asset,
                                ask_asset,
                                offer_amount,
                                limits,
                                |route| {
                                    match route.as_single() {
                                        Some(single) => candidate
                                            .try_add_routed_order(order, single, &pool_view),
                                        None => candidate
                                            .try_add_blended_order(order, route, &pool_view),
                                    }
                                    .is_ok()
                                },
                            )
                    {
                        narrow_routed[cap - 1] += 1;
                        break 'swap true;
                    }
                    let Some(blend) = router::find_blended_route(
                        &pool_view,
                        conversion_edges,
                        offer_asset,
                        ask_asset,
                        offer_amount,
                        limits,
                    ) else {
                        // "No route" covers three situations that need three
                        // different answers, and the operator cannot tell
                        // them apart from the words alone:
                        //
                        //   the allowlist withheld every pool for the pair
                        //     -> add the owner's credential, or drop the list
                        //   the fee budget bought too few pools or steps
                        //     -> the client under-budgeted the order
                        //   neither
                        //     -> no pool for the pair, or not enough depth
                        //
                        // Only the first is something an operator fixes, and
                        // an allowlist makes it routine, so name the pools
                        // that were withheld.
                        if withheld_by_allowlist.is_empty() {
                            tracing::info!(
                                order = %order.input,
                                pools_considered = pool_view.len(),
                                max_pools = limits.max_pools,
                                max_steps = limits.max_steps,
                                budget_lovelace = order_budget_lov,
                                "order dispatch: swap, no route",
                            );
                        } else {
                            let withheld = withheld_by_allowlist
                                .iter()
                                .map(|i| i.to_string())
                                .collect::<Vec<_>>()
                                .join(",");
                            tracing::info!(
                                order = %order.input,
                                pools_considered = pool_view.len(),
                                withheld_pools = %withheld,
                                withheld_count = withheld_by_allowlist.len(),
                                "order dispatch: swap, no route; the allowlist withheld pools this order could otherwise have used",
                            );
                            skip_no_route_allowlisted += 1;
                        }
                        skip_no_route += 1;
                        no_route_found.push((order.input.clone(), pair_state));
                        continue 'orders;
                    };
                    // The deployed route module validates only a strictly
                    // serial chain: each hop's positive delta must negate the
                    // next hop's negative delta (route_lib.check_intermediate_flow).
                    // A hop that fans out across parallel pools (or a multi-
                    // branch blend) is unrepresentable in that redeemer, so
                    // route-constrained orders get collapsed to the best
                    // serial single-split path — whole flow through each
                    // hop's deepest split. min_received is re-checked against
                    // the collapsed path's actual outputs at admission. Plain
                    // swap-constraint orders are unaffected (min_received is
                    // their only on-chain check).
                    let blend = if has_route_module {
                        let serial_ok = blend
                            .as_single()
                            .map(|p| p.hops.iter().all(|h| h.splits.len() == 1))
                            .unwrap_or(false);
                        if serial_ok {
                            blend
                        } else {
                            let single = match blend.as_single() {
                                Some(p) => Some(p.clone()),
                                None => router::find_optimal_route(
                                    &pool_view,
                                    conversion_edges,
                                    offer_asset,
                                    ask_asset,
                                    offer_amount,
                                    limits,
                                ),
                            };
                            match single.and_then(|p| router::collapse_to_serial(&p, offer_amount))
                            {
                                Some(serial) => crate::sundaev4::router::BlendedRoute {
                                    total_input: serial.total_input.clone(),
                                    total_output: serial.total_output.clone(),
                                    branches: vec![serial],
                                },
                                None => {
                                    tracing::info!(
                                        order = %order.input,
                                        "order dispatch: swap, route-module order has no serial single-split path; skipping",
                                    );
                                    skip_no_route += 1;
                                    continue 'orders;
                                }
                            }
                        }
                    } else {
                        blend
                    };
                    tracing::info!(
                        order = %order.input,
                        kind = "swap",
                        branches = blend.branches.len(),
                        hops_per_branch = ?blend
                            .branches
                            .iter()
                            .map(|b| b.hops.len())
                            .collect::<Vec<_>>(),
                        total_output = %blend.total_output,
                        "order dispatch",
                    );
                    let mut add_result = match blend.as_single() {
                        Some(single) => candidate.try_add_routed_order(order, single, &pool_view),
                        None => candidate.try_add_blended_order(order, &blend, &pool_view),
                    };
                    // Full fill misses the floor → try a partial fill, if
                    // enabled and the order is swap-module (basic orders
                    // have no continuation mechanism). The economic floor:
                    // fill_fraction ≥ margin · fee_share / fee_allowance —
                    // swap.ak pays fees pro-rata, so smaller fills don't
                    // cover the scoop cost.
                    if let Err(e) = &add_result {
                        let is_swap_module = order.datum.constraints.iter().any(|(h, _)| {
                            exec.module_scripts.kind_of(h)
                                == Some(crate::sundaev4::ModuleKind::SwapOrder)
                        });
                        // SUNDAE-2613: min_received is measured gross of
                        // the fee on ADA legs, so ADA-receiving orders can
                        // partial-fill like any other now.
                        if e.contains("below min_received")
                            && is_swap_module
                            && exec.partial_fill_margin.is_some()
                            && let Some(dx) = self.find_partial_fill_dx(
                                order,
                                &pool_view,
                                conversion_edges,
                                &exec,
                                limits,
                            )
                            && let Some(pblend) = router::find_blended_route(
                                &pool_view,
                                conversion_edges,
                                offer_asset,
                                ask_asset,
                                &dx,
                                limits,
                            )
                        {
                            tracing::info!(
                                order = %order.input,
                                fill = %dx,
                                remaining = %order.swap_offered().1,
                                "partial fill dispatch",
                            );
                            add_result = match pblend.as_single() {
                                Some(single) => {
                                    candidate.try_add_routed_order(order, single, &pool_view)
                                }
                                None => candidate.try_add_blended_order(order, &pblend, &pool_view),
                            };
                        }
                    }
                    match add_result {
                        Ok(_) => true,
                        Err(e) => {
                            skip_route_failed += 1;
                            tracing::info!(error = %e, order = %order.input, "try_add_routed failed");
                            false
                        }
                    }
                }
            };

            // Only checkpoint when this order actually joined the accumulator.
            // Pushing on failure would seed checkpoints[0] with an empty state
            // (when the first candidate is rejected), which breaks the diag
            // path that expects checkpoints.first() to be the smallest viable
            // batch.
            if !added {
                continue;
            }
            if is_provisional {
                n_provisional_added += 1;
            } else {
                n_confirmed_added += 1;
            }
            accum = candidate;
            checkpoints.push(accum.clone());
        }
        self.no_route.extend(no_route_found);
        if skip_no_route_unchanged > 0 {
            debug!(
                skip_no_route_unchanged,
                no_route_orders = self.no_route.len(),
                "skipped swaps with no route whose pair has not changed",
            );
        }
        if narrow_routed.iter().any(|n| *n > 0) {
            info!(
                pending = candidates.len(),
                ?narrow_routed,
                "backlog: swaps routed through the fewest pools (count by 1, 2, 3 pools)",
            );
        }
        if n_provisional_added > 0 {
            info!(
                n_provisional_added,
                n_confirmed_added, "batch includes mempool-chained (provisional) orders",
            );
        }

        if checkpoints.is_empty() {
            warn!(
                n_candidates = candidates.len(),
                skip_no_pool,
                skip_add_failed,
                skip_no_route,
                skip_no_route_unchanged,
                skip_no_route_allowlisted,
                skip_not_allowlisted,
                skip_route_failed,
                "no orders could be added to batch"
            );
            // Candidates that cannot be batched must not starve foreign fills:
            // with nothing of ours going out this cycle, try one of those.
            return self
                .try_foreign_fill(
                    &v4_state,
                    &exec,
                    &settings,
                    &language_views,
                    &collateral_input,
                    &collateral_value,
                    &funding_owned,
                    &in_flight_pools,
                )
                .await;
        }

        // ── Phase 2: Binary search for largest batch within limits ────────

        use crate::sundaev4::batch::{Fitness, ScoopTxCost};

        let within_limits = |accum: &Accumulator| -> Fitness {
            let plan = accum.clone().into_plan();
            let build = match crate::sundaev4::tx_builder::build_multi_pool_scoop_tx(
                &plan,
                &settings,
                &exec,
                validity,
                &language_views,
                &collateral_input.0,
                &collateral_value,
                None,
                &v4_state.ref_utxo_outputs,
                None,
                &v4_state.order_configs,
                &strategy_executions,
                v4_state.fee_settings.as_deref(),
                funding_owned.as_ref().map(|(i, v)| (i.0.clone(), v)),
                self.v4_butane.as_ref(),
                cswaps_snapshot.as_ref().map(|s| s.context()).as_ref(),
            ) {
                Ok(r) => r,
                Err(e) => {
                    // Build failures here mean the tx couldn't be assembled
                    // (e.g. tx_builder hit an internal invariant). Bail — it's
                    // a scooper bug, not a too-many-orders issue.
                    return Fitness::Bail(format!("build: {e}"));
                }
            };

            // Cheap pre-check: if the tx is already over the chain's size
            // limit, eval would just be wasted work (and noise — we'd dump
            // contexts for an obviously-too-big tx). Treat as Overbudget so
            // the binary search shrinks the batch.
            if build.cbor.len() > exec.max_tx_size {
                return Fitness::Overbudget;
            }

            let mut failure: Option<crate::sundaev4::evaluator::FailedScriptContext> = None;
            let r = match crate::sundaev4::evaluator::evaluate_scoop_tx(
                &build.tx_body,
                &build.redeemers,
                &build.resolved_inputs,
                &build.resolved_ref_inputs,
                self.v4_script_store.as_ref().unwrap(),
                &exec.plutus_v3_cost_model,
                exec.plutus_v2_cost_model.as_deref(),
                build.tx_hash,
                &exec.slot_config,
                Some(&mut failure),
            ) {
                Ok(r) => r,
                Err(e) => {
                    // UPLC eval failure = scooper bug (we built a tx that
                    // doesn't pass our own scripts). Dump the context for
                    // offline diagnosis, then bail the entire scoop cycle —
                    // submitting on a guess could execute orders out of
                    // expected sequence.
                    if let Some(cap) = failure {
                        let ctx_dump = format!(
                            "/tmp/script-ctx-{}-{}-{:?}-{}.cbor",
                            build.tx_hash_hex,
                            hex::encode(cap.script_hash),
                            cap.redeemer_key.tag,
                            cap.redeemer_key.index,
                        );
                        let _ = std::fs::write(&ctx_dump, &cap.context_cbor);
                        let tx_dump = format!("/tmp/scoop-tx-{}.cbor", build.tx_hash_hex);
                        let _ = std::fs::write(&tx_dump, &build.cbor);
                    }
                    return Fitness::Bail(format!("eval: {e}"));
                }
            };

            ScoopTxCost::new(build.cbor.len(), &r, &exec).fitness(&exec)
        };

        // checkpoints[i] has (i+1) orders.
        let (best, last_bail) =
            crate::sundaev4::batch::largest_fitting_checkpoint(checkpoints.len(), |idx| {
                within_limits(&checkpoints[idx])
            });

        // If we found a valid prefix but had to drop a failing suffix, note it.
        if let (Some(idx), Some(reason)) = (best, &last_bail)
            && idx + 1 < checkpoints.len()
        {
            warn!(
                kept = idx + 1,
                dropped = checkpoints.len() - (idx + 1),
                reason = %reason,
                "isolated failing suffix from batch; scooping the valid prefix",
            );
        }

        let had_successful_build = best.is_some();
        let accum = match best {
            Some(idx) => {
                let pools: Vec<_> = checkpoints[idx].pools.keys().map(|i| i.to_string()).collect();
                info!(
                    n_orders = checkpoints[idx].order_count(),
                    n_candidates = checkpoints.len(),
                    pools = ?pools,
                    "batch size determined"
                );
                checkpoints.into_iter().nth(idx).unwrap()
            }
            None => {
                // Re-run smallest batch (1 order) to capture the error at warn level
                let diag = checkpoints.first().unwrap();
                // Binary search returned None — re-run the smallest checkpoint
                // (1 order) to determine WHY. The taxonomy:
                //   - build error    → quarantine (structurally broken)
                //   - eval failure   → scooper bug; bail (don't quarantine)
                //   - over budget    → quarantine (one order can't fit; too fat)
                let diag_plan = diag.clone().into_plan();
                // Set when the lone order built and evaluated, but over a limit.
                let mut over_cost: Option<ScoopTxCost> = None;
                let (quarantine_reason, eval_bug_reason): (Option<String>, Option<String>) =
                    match crate::sundaev4::tx_builder::build_multi_pool_scoop_tx(
                        &diag_plan,
                        &settings,
                        &exec,
                        validity,
                        &language_views,
                        &collateral_input.0,
                        &collateral_value,
                        None,
                        &v4_state.ref_utxo_outputs,
                        None,
                        &v4_state.order_configs,
                        &strategy_executions,
                        v4_state.fee_settings.as_deref(),
                        funding_owned.as_ref().map(|(i, v)| (i.0.clone(), v)),
                        self.v4_butane.as_ref(),
                        cswaps_snapshot.as_ref().map(|s| s.context()).as_ref(),
                    ) {
                        // A missing funding input is a wallet condition, not
                        // a defect of the order: take the temporary-quarantine
                        // path, never the permanent one.
                        Err(e) if e.is::<crate::sundaev4::tx_builder::FundingRequired>() => {
                            (None, Some(format!("build: {e}")))
                        }
                        Err(e) => (Some(format!("build: {e}")), None),
                        Ok(build) => {
                            let mut failure: Option<
                                crate::sundaev4::evaluator::FailedScriptContext,
                            > = None;
                            match crate::sundaev4::evaluator::evaluate_scoop_tx(
                                &build.tx_body,
                                &build.redeemers,
                                &build.resolved_inputs,
                                &build.resolved_ref_inputs,
                                script_store,
                                &exec.plutus_v3_cost_model,
                                exec.plutus_v2_cost_model.as_deref(),
                                build.tx_hash,
                                &exec.slot_config,
                                Some(&mut failure),
                            ) {
                                Err(e) => {
                                    // Eval failure on the minimal batch — definitely a
                                    // scooper bug. Dump the full tx CBOR (shareable
                                    // with partner teams) + context + bail; don't
                                    // penalise the order.
                                    let tx_dump = format!(
                                        "/tmp/eval-fail-{}.cbor",
                                        hex::encode(build.tx_hash.as_ref()),
                                    );
                                    if let Err(werr) = std::fs::write(&tx_dump, &build.cbor) {
                                        warn!(%werr, "couldn't write eval-fail tx dump");
                                    } else {
                                        warn!(dump = %tx_dump, "eval-fail tx CBOR dumped");
                                    }
                                    if let Some(cap) = failure {
                                        let ctx_dump = format!(
                                            "/tmp/script-ctx-{}-{}-{:?}-{}.cbor",
                                            build.tx_hash_hex,
                                            hex::encode(cap.script_hash),
                                            cap.redeemer_key.tag,
                                            cap.redeemer_key.index,
                                        );
                                        let _ = std::fs::write(&ctx_dump, &cap.context_cbor);
                                        let tx_dump =
                                            format!("/tmp/scoop-tx-{}.cbor", build.tx_hash_hex);
                                        let _ = std::fs::write(&tx_dump, &build.cbor);
                                    }
                                    (None, Some(format!("eval: {e}")))
                                }
                                Ok(r) => {
                                    let cost = ScoopTxCost::new(build.cbor.len(), &r, &exec);
                                    over_cost = Some(cost);
                                    (
                                        Some(format!(
                                            "over limits: mem={}/{}, steps={}/{}, size={}/{}",
                                            cost.mem,
                                            exec.max_tx_ex_mem,
                                            cost.steps,
                                            exec.max_tx_ex_steps,
                                            cost.bytes,
                                            exec.max_tx_size,
                                        )),
                                        None,
                                    )
                                }
                            }
                        }
                    };

                if let Some(reason) = eval_bug_reason {
                    // The smallest (1-order) batch fails eval. It's likely a
                    // scooper bug specific to this order — but bailing every
                    // cycle lets it wedge the whole queue. Temporarily quarantine
                    // it (retried after ~TEMP_QUARANTINE_SLOTS, since the failure
                    // may be pool-state-dependent) so the rest of the queue keeps
                    // flowing, and keep the context dump for diagnosis.
                    let until_slot = current_slot + TEMP_QUARANTINE_SLOTS;
                    for input in diag.order_inputs() {
                        warn!(
                            order = %input, %reason, until_slot,
                            "temporarily quarantining order: fails eval in isolation \
                             (suspected scooper bug); context dumped to /tmp/script-ctx-*",
                        );
                        self.quarantine.insert(
                            input.clone(),
                            Quarantine::Temporary {
                                reason: reason.clone(),
                                until_slot,
                            },
                        );
                    }
                    self.sync_quarantine_metrics();
                    self.metrics
                        .record_batch_failure(crate::metrics::BatchFailureReason::EvalError);
                    self.metrics.record_failure_event(
                        "eval-isolation",
                        "",
                        reason.clone(),
                        diag.order_inputs().iter().map(|i| i.to_string()).collect(),
                    );
                    return false;
                }

                let reason = quarantine_reason.expect("either eval_bug or quarantine reason set");
                // One order over a limit on its own, through more than one
                // pool: the route is too wide, not the order. As the batch
                // search finds how many orders fit, find how many pools fit:
                // cap the order's route and dispatch it again next cycle.
                let lone_order = diag.order_inputs();
                let pools = diag.pools.len();
                if let (Some(cost), [input]) = (over_cost, lone_order.as_slice())
                    && pools > 1
                {
                    let cap = cost.pools_within(
                        pools,
                        exec.max_tx_ex_mem,
                        exec.max_tx_ex_steps,
                        exec.max_tx_size,
                    );
                    warn!(
                        order = %input, %reason, pools, max_pools = cap,
                        "route over the per-tx limits on its own; routing it through fewer pools",
                    );
                    self.route_pool_caps.insert((*input).clone(), cap);
                    return false;
                }
                // Quarantine the offending order(s): they're truly structurally
                // unsound (build error) or too big to ever fit alone (over budget).
                let bad_inputs = diag.order_inputs();
                self.metrics.record_failure_event(
                    "build",
                    "",
                    reason.clone(),
                    bad_inputs.iter().map(|i| i.to_string()).collect(),
                );
                for input in bad_inputs {
                    warn!(order = %input, %reason, "permanently quarantining order");
                    self.quarantine.insert(
                        input.clone(),
                        Quarantine::Permanent {
                            reason: reason.clone(),
                        },
                    );
                }
                self.sync_quarantine_metrics();

                warn!(
                    n_candidates = checkpoints.len(),
                    reason, "no valid batch size found within limits"
                );
                return false;
            }
        };

        // ── Submit the accumulated tx ──────────────────────────────────────

        if accum.is_empty() {
            debug!("accumulator empty after binary search");
            return false;
        }

        if !had_successful_build {
            debug!("no successful build during binary search");
            return false;
        }

        // Build → evaluate → submit. Shared with the claim path.
        let final_plan = accum.clone().into_plan();
        self.build_and_submit_plan(
            final_plan,
            &settings,
            &exec,
            &v4_state,
            &language_views,
            &collateral_input,
            &collateral_value,
            &funding_owned,
            &strategy_executions,
            &provisional_parent,
            &foreign_pool_parent,
            funding_is_predicted,
            cswaps_snapshot.as_ref(),
        )
        .await
    }

    /// After a rejection: per redeemer, what the tx declared, what our
    /// evaluator measured on the final tx, and what the node measures
    /// (ogmios `evaluateTransaction`), with a flag on any redeemer whose
    /// declared budget is below the node's number. Also writes the
    /// ScriptContext our evaluator built for every redeemer to
    /// /tmp/ctx-<tx>-<purpose><index>.cbor, to diff against the node's.
    async fn diagnose_rejected_scoop(
        evaluate_url: &str,
        final_tx: &crate::sundaev4::tx_builder::MultiPoolBuildResult,
        padded_budgets: &[(
            pallas_primitives::conway::RedeemersKey,
            pallas_primitives::ExUnits,
        )],
        final_raw: &[(
            pallas_primitives::conway::RedeemersKey,
            pallas_primitives::ExUnits,
        )],
        slot_config: &crate::sundaev4::SlotConfig,
    ) {
        // Per redeemer: what we declared, what our evaluator
        // measured on the final tx, and what the node measures
        // (ogmios evaluateTransaction, when the submit endpoint
        // is ogmios). A declared budget below the node's number
        // is a phase-2 rejection the local check cannot see.
        let node = crate::sundaev4::submit::evaluate_ogmios(evaluate_url, &final_tx.cbor)
            .await
            .unwrap_or_default();
        // The tx itself, for the node-side context tool, then the
        // contexts our evaluator built for it, one file per redeemer.
        let tx_dump = format!("/tmp/submit-fail-{}.cbor", final_tx.tx_hash_hex);
        if let Err(e) = std::fs::write(&tx_dump, &final_tx.cbor) {
            warn!(error = %e, path = %tx_dump, "failed to write rejected tx dump");
        }
        let ctx_paths = crate::sundaev4::evaluator::dump_script_contexts(
            &final_tx.tx_body,
            &final_tx.redeemers,
            &final_tx.resolved_inputs,
            &final_tx.resolved_ref_inputs,
            final_tx.tx_hash,
            slot_config,
        );
        warn!(tx_hash = %final_tx.tx_hash_hex, contexts = ?ctx_paths, "submit-fail local script contexts dumped");
        for (k, declared) in padded_budgets {
            let local = final_raw.iter().find(|(fk, _)| fk == k).map(|(_, eu)| *eu);
            let purpose = match k.tag {
                pallas_primitives::conway::RedeemerTag::Spend => "spend",
                pallas_primitives::conway::RedeemerTag::Mint => "mint",
                pallas_primitives::conway::RedeemerTag::Cert => "publish",
                pallas_primitives::conway::RedeemerTag::Reward => "withdraw",
                _ => "other",
            };
            let measured = node
                .iter()
                .find(|(p, i, _, _)| p == purpose && *i == u64::from(k.index))
                .map(|(_, _, m, c)| (*m, *c));
            let short = measured.is_some_and(|(m, c)| m > declared.mem || c > declared.steps);
            warn!(
                tx_hash = %final_tx.tx_hash_hex,
                redeemer = format!("{purpose}#{}", k.index),
                declared_mem = declared.mem,
                declared_steps = declared.steps,
                local_mem = local.map(|e| e.mem),
                local_steps = local.map(|e| e.steps),
                node_mem = measured.map(|m| m.0),
                node_steps = measured.map(|m| m.1),
                short,
                "submit-fail budget",
            );
        }
    }

    /// Price every fillable Cardano-Swaps order into the snapshot the
    /// router's edges and the builder's fill context both come from. None
    /// when the integration is off or the swap script's reference UTxO has
    /// not been indexed (without it the transaction cannot be witnessed).
    fn cardano_swaps_snapshot(
        &self,
        v4_state: &crate::sundaev4::SundaeV4State,
        exec: &ScooperExecution,
    ) -> Option<crate::sundaev4::cardano_swaps::CardanoSwapsSnapshot> {
        let rt = self.v4_cardano_swaps.as_ref()?;
        for r in rt.static_ref_utxos() {
            if !v4_state.ref_utxo_outputs.contains_key(&r) {
                tracing::debug!(
                    utxo = %r,
                    "cardano-swaps: swap script ref UTxO not indexed — edges closed",
                );
                return None;
            }
        }
        let mut state = v4_state.cardano_swaps.clone();
        for oref in self.cswaps_inflight.keys() {
            state.orders.remove(oref);
        }
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let (edges, legs) = rt.edges(&state, now_ms);
        if !edges.is_empty() {
            tracing::debug!(
                edges = edges.len(),
                orders = state.orders.len(),
                "cardano-swaps: order-book edges priced",
            );
        }
        Some(crate::sundaev4::cardano_swaps::CardanoSwapsSnapshot {
            runtime: rt.clone(),
            state,
            legs,
            slot_config: exec.slot_config.clone(),
        })
    }

    /// The most valuable fill of a resting Cardano-Swaps order against one
    /// of our pools, as a plan with no Sundae order in it. None when the
    /// integration or its foreign-fill mode is off, or nothing clears the
    /// projected floor. Pools already in flight are skipped: the fill would
    /// contend with our own chain for the UTxO.
    /// Plan, build and submit the best foreign fill, if one clears the
    /// screens. Called wherever a cycle ends with no Sundae order going out.
    #[allow(clippy::too_many_arguments)]
    async fn try_foreign_fill(
        &mut self,
        v4_state: &crate::sundaev4::SundaeV4State,
        exec: &ScooperExecution,
        settings: &std::sync::Arc<crate::sundaev4::SundaeV4Settings>,
        language_views: &[u8],
        collateral_input: &TransactionInput,
        collateral_value: &crate::cardano_types::Value,
        funding_owned: &Option<(TransactionInput, crate::cardano_types::Value)>,
        in_flight_pools: &[crate::sundaev3::Ident],
    ) -> bool {
        let Some(plan) = self.plan_foreign_fill(v4_state, exec, in_flight_pools) else {
            return false;
        };
        let batch = &plan.batches[0];
        let key = (
            batch.foreign[0].attribution.clone(),
            batch.pool_ident.clone(),
        );
        let pool_input = batch.pool.input.clone();
        let submitted = self
            .build_and_submit_plan(
                plan,
                settings,
                exec,
                v4_state,
                language_views,
                collateral_input,
                collateral_value,
                funding_owned,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &BTreeMap::new(),
                false,
                self.cardano_swaps_snapshot(v4_state, exec).as_ref(),
            )
            .await;
        if !submitted {
            // Same order against the same pool UTxO would fail the same way;
            // retrying every cycle only spams the log and the context dumps.
            self.cswaps_failed.insert(key, pool_input);
        }
        submitted
    }

    fn plan_foreign_fill(
        &mut self,
        v4_state: &crate::sundaev4::SundaeV4State,
        exec: &ScooperExecution,
        in_flight_pools: &[crate::sundaev3::Ident],
    ) -> Option<crate::sundaev4::batch::ScoopPlan> {
        let snap = self.cardano_swaps_snapshot(v4_state, exec)?;
        snap.runtime.foreign_fills.as_ref()?;
        self.cswaps_failed
            .retain(|(order, _), _| v4_state.cardano_swaps.orders.contains_key(order));
        let mut best: Option<(
            u64,
            std::sync::Arc<crate::sundaev4::SundaeV4Pool>,
            crate::sundaev4::batch::ResolvedForeign,
        )> = None;
        // Why each pool holding the order's pair was not a candidate, for
        // the one-line report when nothing is planned.
        let mut reasons: BTreeMap<String, usize> = BTreeMap::new();
        for leg in snap.legs.values() {
            for (ident, pool) in &v4_state.pools {
                if in_flight_pools.contains(ident) || exec.pool_allowlists.is_restricted(ident) {
                    continue;
                }
                if self
                    .cswaps_failed
                    .get(&(leg.order.input.clone(), ident.clone()))
                    .is_some_and(|failed_against| *failed_against == pool.input)
                {
                    continue;
                }
                match snap.runtime.plan_foreign_fill_explained(pool, leg) {
                    Ok(plan) => {
                        if best.as_ref().is_none_or(|(g, _, _)| plan.gross_surplus > *g) {
                            best = Some((plan.gross_surplus, pool.clone(), plan.resolved));
                        }
                    }
                    Err(why) => {
                        let holds_pair =
                            pool.pool_datum.assets.iter().any(|(a, _)| *a == leg.order.datum.offer)
                                && pool
                                    .pool_datum
                                    .assets
                                    .iter()
                                    .any(|(a, _)| *a == leg.order.datum.ask);
                        if holds_pair {
                            *reasons.entry(why).or_default() += 1;
                        }
                    }
                }
            }
        }
        if best.is_none() && !snap.legs.is_empty() {
            info!(
                orders = snap.legs.len(),
                reasons = ?reasons,
                "no foreign fill this cycle",
            );
        }
        let (gross, pool, resolved) = best?;
        info!(
            order = %resolved.attribution,
            pool = %pool.pool_datum.identifier,
            dx = %resolved.dx,
            projected_gross_surplus = gross,
            "foreign fill planned",
        );
        Some(crate::sundaev4::batch::ScoopPlan {
            batches: vec![crate::sundaev4::batch::Batch {
                pool: pool.clone(),
                pool_ident: pool.pool_datum.identifier.clone(),
                swaps: Vec::new(),
                continuations: Vec::new(),
                deposits: Vec::new(),
                withdraws: Vec::new(),
                zaps: Vec::new(),
                claims: Vec::new(),
                foreign: vec![resolved],
                ops_order: vec![crate::sundaev4::batch::BatchOp::Foreign(0)],
                final_assets: pool.pool_datum.assets.clone(),
                final_total_lp: pool.pool_datum.total_lp.clone(),
            }],
            routes: Vec::new(),
            global_seq: Vec::new(),
            conversions: Vec::new(),
            moves: Vec::new(),
        })
    }

    /// Build the tx for `final_plan`, evaluate, compute the exact fee,
    /// rebuild, sign, submit, and record the outcome. Shared by the
    /// normal accumulation path and the dedicated claim path.
    #[allow(clippy::too_many_arguments)]
    async fn build_and_submit_plan(
        &mut self,
        final_plan: crate::sundaev4::batch::ScoopPlan,
        settings: &std::sync::Arc<crate::sundaev4::SundaeV4Settings>,
        exec: &ScooperExecution,
        v4_state: &crate::sundaev4::SundaeV4State,
        language_views: &[u8],
        collateral_input: &TransactionInput,
        collateral_value: &crate::cardano_types::Value,
        funding_available: &Option<(TransactionInput, crate::cardano_types::Value)>,
        strategy_executions: &BTreeMap<TransactionInput, pallas_primitives::PlutusData>,
        provisional_parent: &BTreeMap<TransactionInput, Vec<u8>>,
        foreign_pool_parent: &BTreeMap<crate::sundaev3::Ident, Vec<u8>>,
        funding_is_predicted: bool,
        cardano_swaps: Option<&crate::sundaev4::cardano_swaps::CardanoSwapsSnapshot>,
    ) -> bool {
        // A movement's two legs serve one order; count distinct orders.
        let n_orders: usize = final_plan
            .batches
            .iter()
            .map(|b| {
                b.swaps.len() + b.deposits.len() + b.withdraws.len() + b.zaps.len() + b.claims.len()
            })
            .sum::<usize>()
            - final_plan.moves.iter().map(|m| m.legs() - 1).sum::<usize>();
        let n_pools = final_plan.batches.len();
        let pool_idents: Vec<crate::sundaev3::Ident> =
            final_plan.batches.iter().map(|b| b.pool_ident.clone()).collect();
        let plan_order_inputs: Vec<TransactionInput> = final_plan
            .batches
            .iter()
            .flat_map(|b| {
                b.swaps
                    .iter()
                    .map(|o| o.order.input.clone())
                    .chain(b.deposits.iter().map(|o| o.order.input.clone()))
                    .chain(b.withdraws.iter().map(|o| o.order.input.clone()))
                    .chain(b.zaps.iter().map(|o| o.order.input.clone()))
                    .chain(b.claims.iter().map(|o| o.order.input.clone()))
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        // Refresh the validity window — the binary search phase may have taken
        // many seconds, so the window captured at the start of the cycle could
        // be stale. Wall clock moves even when the tip doesn't, so this is
        // where a long search pass actually buys back its TTL.
        let tip_slot = v4_state.network_tip_slot.unwrap_or(v4_state.tip_slot);
        let validity = crate::sundaev4::tx_builder::ValidityWindow::new(
            tip_slot,
            self.now_slot(tip_slot),
            exec.validity_range,
        );

        // Build → evaluate → rebuild with exact budgets.
        //
        // The first attempt spends no wallet UTxO. If either build reports
        // FundingRequired, the whole sequence restarts with the funding input:
        // adding an input shifts the spend redeemer indices, so budgets from a
        // funding-less first pass do not carry over.
        let mut funding_owned: Option<(TransactionInput, crate::cardano_types::Value)> = None;
        // Budgets the FINAL tx measured above the first pass's declaration.
        // The first pass is built without budgets or fee, and a script's
        // cost can move with the values the final build writes (mainnet
        // 2026-10-08: a deposit's module withdraw +402 mem / +165,208 steps,
        // 0.05%). With no pad that was an abort. Instead the loop runs once
        // more declaring the final measurement, which is what the node
        // charges.
        let mut redeclared: Option<
            Vec<(
                pallas_primitives::conway::RedeemersKey,
                pallas_primitives::ExUnits,
            )>,
        > = None;
        let mut redeclare_rounds = 0u32;
        let (padded_budgets, final_tx, final_raw) = loop {
            let first_pass = match crate::sundaev4::tx_builder::build_multi_pool_scoop_tx(
                &final_plan,
                settings,
                exec,
                validity,
                language_views,
                &collateral_input.0,
                collateral_value,
                None,
                &v4_state.ref_utxo_outputs,
                None,
                &v4_state.order_configs,
                strategy_executions,
                v4_state.fee_settings.as_deref(),
                funding_owned.as_ref().map(|(i, v)| (i.0.clone(), v)),
                self.v4_butane.as_ref(),
                cardano_swaps.map(|s| s.context()).as_ref(),
            ) {
                Ok(r) => r,
                Err(e)
                    if e.is::<crate::sundaev4::tx_builder::FundingRequired>()
                        && funding_owned.is_none()
                        && funding_available.is_some() =>
                {
                    info!(reason = %e, "scoop needs a funding input; rebuilding with one");
                    funding_owned = funding_available.clone();
                    continue;
                }
                Err(e) => {
                    warn!(error = %e, "final multi-pool tx build failed");
                    // Under-funded orders can never execute (a UTxO's ada is
                    // immutable), so quarantine permanently instead of retrying
                    // every cycle.
                    if e.to_string().contains("under-funded") {
                        for input in &plan_order_inputs {
                            self.quarantine.insert(
                                input.clone(),
                                Quarantine::Permanent {
                                    reason: "under-funded: fulfillment can't retain min-UTxO"
                                        .into(),
                                },
                            );
                        }
                        self.sync_quarantine_metrics();
                    }
                    return false;
                }
            };

            // Local eval. binary search already ran eval on this exact batch and
            // got Ok, so this should succeed too — anything else is a scooper bug
            // (race condition, builder non-determinism, etc.). Bail and dump on
            // failure rather than guessing a budget.
            let mut failure: Option<crate::sundaev4::evaluator::FailedScriptContext> = None;
            let padded_budgets: Vec<(
                pallas_primitives::conway::RedeemersKey,
                pallas_primitives::ExUnits,
            )> = match crate::sundaev4::evaluator::evaluate_scoop_tx(
                &first_pass.tx_body,
                &first_pass.redeemers,
                &first_pass.resolved_inputs,
                &first_pass.resolved_ref_inputs,
                self.v4_script_store.as_ref().unwrap(),
                &exec.plutus_v3_cost_model,
                exec.plutus_v2_cost_model.as_deref(),
                first_pass.tx_hash,
                &exec.slot_config,
                Some(&mut failure),
            ) {
                Ok(r) => {
                    // `budget_padding`'s doc says what the margin covers; the
                    // final tx is re-evaluated against these budgets before
                    // submit. Padding-vs-max-budget gating happens in
                    // `within_limits` during the fitness binary search.
                    let (pad_num, pad_den) = exec.budget_padding;
                    r.budgets
                        .iter()
                        .map(|(k, eu)| {
                            let mut padded = *eu;
                            padded.mem = eu.mem * pad_num / pad_den;
                            padded.steps = eu.steps * pad_num / pad_den;
                            (k.clone(), padded)
                        })
                        .collect()
                }
                Err(e) => {
                    if let Some(cap) = failure {
                        let ctx_dump = format!(
                            "/tmp/script-ctx-{}-{}-{:?}-{}.cbor",
                            first_pass.tx_hash_hex,
                            hex::encode(cap.script_hash),
                            cap.redeemer_key.tag,
                            cap.redeemer_key.index,
                        );
                        let _ = std::fs::write(&ctx_dump, &cap.context_cbor);
                        let tx_dump = format!("/tmp/scoop-tx-{}.cbor", first_pass.tx_hash_hex);
                        let _ = std::fs::write(&tx_dump, &first_pass.cbor);
                    }
                    warn!(
                        error = %e,
                        tx_hash = %first_pass.tx_hash_hex,
                        "first_pass eval failed after binary-search Ok — likely a scooper bug; \
                         context dumped to /tmp/script-ctx-* — aborting scoop cycle",
                    );
                    self.metrics
                        .record_batch_failure(crate::metrics::BatchFailureReason::EvalError);
                    return false;
                }
            };

            // A previous round measured the final tx above these: declare at
            // least that.
            let padded_budgets: Vec<(
                pallas_primitives::conway::RedeemersKey,
                pallas_primitives::ExUnits,
            )> = match &redeclared {
                None => padded_budgets,
                Some(prev) => padded_budgets
                    .into_iter()
                    .map(|(k, eu)| {
                        let floor = prev.iter().find(|(pk, _)| *pk == k).map(|(_, p)| *p);
                        let mut eu = eu;
                        if let Some(f) = floor {
                            eu.mem = eu.mem.max(f.mem);
                            eu.steps = eu.steps.max(f.steps);
                        }
                        (k, eu)
                    })
                    .collect(),
            };
            // Compute the exact protocol fee from the first-pass size and the
            // evaluated ex_units. The final rebuild changes per-order fee share
            // (and therefore output ADA values), but those values stay in the
            // same CBOR uint encoding bracket (5 bytes for amounts in the
            // hundreds of thousands to billions of lovelace), so final size
            // matches first_pass size to within 0–1 bytes. Add a small buffer
            // anyway in case the encoding nudges, since fee underpayment fails
            // the submit.
            let total_eval_mem: u64 = padded_budgets.iter().map(|(_, eu)| eu.mem).sum();
            let total_eval_steps: u64 = padded_budgets.iter().map(|(_, eu)| eu.steps).sum();
            let computed_fee = crate::sundaev4::tx_builder::compute_tx_fee(
                first_pass.cbor.len() as u64,
                total_eval_mem,
                total_eval_steps,
                first_pass.total_ref_script_bytes,
            ) + 1000; // +1000 lovelace buffer for any encoding-size jitter

            // Drain the witness-search timings this cycle accumulated. The
            // router calls find_witness once per banded pool per graph build
            // and twice per step evaluation, so a cycle produces many
            // observations; this is where they become a histogram.
            for secs in crate::sundaev4::banded_math::drain_witness_times() {
                self.metrics.witness_latency.observe(secs);
            }
            // Calls the memo answered. The histogram above only sees the
            // searches that ran, so without this the per-call cost reads
            // far higher than it is.
            let memo_hits = crate::sundaev4::banded_math::drain_witness_memo_hits();
            if memo_hits > 0 {
                self.metrics
                    .witness_memo_hits
                    .fetch_add(memo_hits, std::sync::atomic::Ordering::Relaxed);
            }
            // Route cost per call, and the evaluate_path multiplier.
            for st in crate::sundaev4::router::drain_route_stats() {
                self.metrics.route_latency.observe(st.secs);
                self.metrics.route_evals.observe(st.evals as f64);
                self.metrics.route_paths.observe(st.paths as f64);
                self.metrics.route_calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }

            // Record the budget against the Conway per-tx limits. This is
            // the only continuous measurement of how close a scoop runs to
            // the ceiling; without it, "four banded pools is the practical
            // limit" is an inference from a stale manual measurement.
            {
                let transcript_steps: u64 = final_plan
                    .batches
                    .iter()
                    // ops_order is exactly what the builder turns into
                    // transcript entries, and it includes continuations —
                    // the band crossings — so this counts bands traversed.
                    .map(|b| b.ops_order.len() as u64)
                    .sum();
                self.metrics.note_scoop_budget(
                    total_eval_mem,
                    total_eval_steps,
                    first_pass.cbor.len() as u64,
                    final_plan.batches.len() as u64,
                    transcript_steps,
                );
            }

            let final_tx = match crate::sundaev4::tx_builder::build_multi_pool_scoop_tx(
                &final_plan,
                settings,
                exec,
                validity,
                language_views,
                &collateral_input.0,
                collateral_value,
                Some(&padded_budgets),
                &v4_state.ref_utxo_outputs,
                Some(computed_fee),
                &v4_state.order_configs,
                strategy_executions,
                v4_state.fee_settings.as_deref(),
                funding_owned.as_ref().map(|(i, v)| (i.0.clone(), v)),
                self.v4_butane.as_ref(),
                cardano_swaps.map(|s| s.context()).as_ref(),
            ) {
                Ok(r) => r,
                Err(e)
                    if e.is::<crate::sundaev4::tx_builder::FundingRequired>()
                        && funding_owned.is_none()
                        && funding_available.is_some() =>
                {
                    debug!(reason = %e, "scoop rebuild needs a funding input; restarting with one");
                    funding_owned = funding_available.clone();
                    continue;
                }
                Err(e) => {
                    warn!(error = %e, "final multi-pool tx rebuild failed");
                    self.metrics
                        .record_batch_failure(crate::metrics::BatchFailureReason::BuildError);
                    return false;
                }
            };

            // The declared budgets come from the first-pass tx and the rebuild
            // can shift a script's cost. The node rejects any script that runs
            // past its declared budget, and that rejection is indistinguishable
            // from a lost race at submit time.
            let mut final_raw: Vec<(
                pallas_primitives::conway::RedeemersKey,
                pallas_primitives::ExUnits,
            )> = Vec::new();
            let over_budget: Vec<String> = match crate::sundaev4::evaluator::evaluate_scoop_tx(
                &final_tx.tx_body,
                &final_tx.redeemers,
                &final_tx.resolved_inputs,
                &final_tx.resolved_ref_inputs,
                self.v4_script_store.as_ref().unwrap(),
                &exec.plutus_v3_cost_model,
                exec.plutus_v2_cost_model.as_deref(),
                final_tx.tx_hash,
                &exec.slot_config,
                None,
            ) {
                Ok(r) => r
                    .budgets
                    .iter()
                    .inspect(|(k, raw)| final_raw.push((k.clone(), *raw)))
                    .filter_map(|(k, raw)| {
                        let (_, declared) = padded_budgets.iter().find(|(pk, _)| pk == k)?;
                        (raw.mem > declared.mem || raw.steps > declared.steps).then(|| {
                            format!(
                                "{:?}#{}: raw mem {} steps {} > declared mem {} steps {}",
                                k.tag, k.index, raw.mem, raw.steps, declared.mem, declared.steps,
                            )
                        })
                    })
                    .collect(),
                Err(e) => {
                    warn!(error = %e, tx_hash = %final_tx.tx_hash_hex, "final tx eval failed — aborting scoop cycle");
                    self.metrics
                        .record_batch_failure(crate::metrics::BatchFailureReason::EvalError);
                    return false;
                }
            };
            // Budget drift: the declared budget is the FIRST pass's
            // measurement plus the pad, and the check above only sees the
            // final tx against that. A script that costs more in the final
            // tx than in the first pass eats into the pad silently; past
            // the pad the node rejects the tx at submit with no local
            // warning. Log every redeemer whose final cost moved by more
            // than 0.5% either way, so the margin can be sized from data.
            {
                let (pad_num, pad_den) = exec.budget_padding;
                for (k, declared) in &padded_budgets {
                    let Some((_, raw_final)) = final_raw.iter().find(|(fk, _)| fk == k) else {
                        continue;
                    };
                    let first_mem = declared.mem * pad_den / pad_num;
                    let first_steps = declared.steps * pad_den / pad_num;
                    let drift_mem = raw_final.mem as f64 / first_mem.max(1) as f64 - 1.0;
                    let drift_steps = raw_final.steps as f64 / first_steps.max(1) as f64 - 1.0;
                    if drift_mem.abs() > 0.005 || drift_steps.abs() > 0.005 {
                        info!(
                            tx_hash = %final_tx.tx_hash_hex,
                            redeemer = format!("{:?}#{}", k.tag, k.index),
                            first_pass_mem = first_mem,
                            final_mem = raw_final.mem,
                            drift_mem_pct = format!("{:+.2}", drift_mem * 100.0),
                            drift_steps_pct = format!("{:+.2}", drift_steps * 100.0),
                            "budget drift between first pass and final tx",
                        );
                    }
                }
            }
            if !over_budget.is_empty() {
                if redeclare_rounds < 2 {
                    redeclare_rounds += 1;
                    info!(
                        tx_hash = %final_tx.tx_hash_hex,
                        over_budget = ?over_budget,
                        round = redeclare_rounds,
                        "final tx measured above the declared budgets; rebuilding with the final measurement declared",
                    );
                    let (pad_num, pad_den) = exec.budget_padding;
                    redeclared = Some(
                        final_raw
                            .iter()
                            .map(|(k, eu)| {
                                let mut p = *eu;
                                p.mem = eu.mem * pad_num / pad_den;
                                p.steps = eu.steps * pad_num / pad_den;
                                (k.clone(), p)
                            })
                            .collect(),
                    );
                    continue;
                }
                warn!(
                    tx_hash = %final_tx.tx_hash_hex,
                    over_budget = ?over_budget,
                    "final tx exceeds declared budgets after re-declaring — aborting scoop cycle",
                );
                self.metrics.record_batch_failure(crate::metrics::BatchFailureReason::EvalError);
                return false;
            }
            // Funding is an input the scoop returns untouched: it exists only
            // to absorb min-ada support and any gap between the fee pot and the
            // tx fee. Logging which way this went is what tells an operator
            // whether the wallet UTxO a scoop consumed was actually needed.
            info!(funding_input = funding_owned.is_some(), "scoop built");
            break (padded_budgets, final_tx, final_raw);
        };
        let funding_is_predicted = funding_is_predicted && funding_owned.is_some();

        // A foreign-order fill is made for the protocol's revenue and nothing
        // else: the exact residual the rebuilt transaction lands, net of its
        // real fee, must clear the configured floor.
        let has_foreign = final_plan.batches.iter().any(|b| !b.foreign.is_empty());
        if has_foreign {
            let floor = cardano_swaps
                .and_then(|s| s.runtime.foreign_fills.as_ref())
                .map(|f| f.min_revenue_lovelace)
                .unwrap_or(u64::MAX);
            match final_tx.foreign_surplus {
                Some(landed) if landed >= floor => {
                    info!(
                        tx_hash = %final_tx.tx_hash_hex,
                        landed_surplus = landed,
                        fee = final_tx.tx_body.fee,
                        floor,
                        "foreign fill clears the revenue floor",
                    );
                }
                Some(landed) => {
                    info!(
                        tx_hash = %final_tx.tx_hash_hex,
                        landed_surplus = landed,
                        fee = final_tx.tx_body.fee,
                        floor,
                        "foreign fill under the revenue floor after the real fee — not submitting",
                    );
                    return false;
                }
                None => {
                    warn!(tx_hash = %final_tx.tx_hash_hex, "foreign fill built without a landed surplus — not submitting");
                    return false;
                }
            }
        }

        let submitted_mem: u64 = padded_budgets.iter().map(|(_, eu)| eu.mem).sum();
        let submitted_steps: u64 = padded_budgets.iter().map(|(_, eu)| eu.steps).sum();
        let final_size = final_tx.cbor.len();
        if submitted_mem > exec.max_tx_ex_mem || submitted_steps > exec.max_tx_ex_steps {
            warn!(
                tx_hash = %final_tx.tx_hash_hex,
                submitted_mem, submitted_steps,
                "final tx exceeds max tx budget — aborting scoop cycle",
            );
            self.metrics.record_batch_failure(crate::metrics::BatchFailureReason::EvalError);
            return false;
        }
        info!(
            tx_hash = %final_tx.tx_hash_hex,
            n_orders,
            n_pools,
            pools = ?pool_idents.iter().map(|i| i.to_string()).collect::<Vec<_>>(),
            submitted_mem,
            mem_pct = format!("{:.1}%", submitted_mem as f64 / exec.max_tx_ex_mem as f64 * 100.0),
            submitted_steps,
            steps_pct = format!("{:.1}%", submitted_steps as f64 / exec.max_tx_ex_steps as f64 * 100.0),
            final_size,
            size_pct = format!("{:.1}%", final_size as f64 / exec.max_tx_size as f64 * 100.0),
            "multi-pool scoop tx built, submitting"
        );

        // Scoops chained on provisional parents submit through the local
        // node: the parent tx is guaranteed present in that node's mempool
        // (we read it from there), which an external endpoint can't promise
        // during the gossip propagation window.
        let tx_provisional_parents: BTreeSet<Vec<u8>> = final_plan
            .batches
            .iter()
            .flat_map(|b| {
                b.swaps
                    .iter()
                    .map(|s| &s.order)
                    .chain(b.deposits.iter().map(|d| &d.order))
                    .chain(b.withdraws.iter().map(|w| &w.order))
                    .chain(b.zaps.iter().map(|z| &z.order))
            })
            .chain(final_plan.conversions.iter().map(|c| &c.order))
            .filter_map(|o| provisional_parent.get(&o.input).cloned())
            // Pools whose effective state came from a foreign mempool scoop:
            // this tx spends that scoop's output, so it inherits the foreign
            // tx as a parent (eviction cascades through us).
            .chain(
                final_plan
                    .batches
                    .iter()
                    .filter_map(|b| foreign_pool_parent.get(&b.pool_ident).cloned()),
            )
            .collect();
        // Local node is the default submission path when configured: ~12ms
        // vs 1-2s through the external endpoint, and chained parents are
        // guaranteed visible. Rejects are authoritative (the node validated
        // against ledger + mempool; an external endpoint won't disagree);
        // transport failures fall back — except for chained txs, whose
        // parents the external endpoint may not see yet.
        let is_chained = !tx_provisional_parents.is_empty() || funding_is_predicted;
        let submit_start = std::time::Instant::now();
        let submit_result: anyhow::Result<String> = match &self.v4_node_submit {
            Some((socket, magic)) => {
                if is_chained {
                    info!(
                        tx_hash = %final_tx.tx_hash_hex,
                        parents = ?tx_provisional_parents.iter().map(hex::encode).collect::<Vec<_>>(),
                        funding_is_predicted,
                        "chained scoop: submitting via local node",
                    );
                }
                match crate::mempool::submit_via_node(socket, *magic, &final_tx.cbor).await {
                    Ok(()) => Ok(final_tx.tx_hash_hex.clone()),
                    Err(e @ crate::mempool::NodeSubmitError::Rejected(_)) => Err(e.into()),
                    Err(crate::mempool::NodeSubmitError::Transport(e)) if !is_chained => {
                        warn!(error = %e, "local node submission failed; falling back to submit_url");
                        crate::sundaev4::submit::submit_tx(&exec.submit_url, &final_tx.cbor).await
                    }
                    Err(e) => Err(e.into()),
                }
            }
            None if is_chained => {
                // Shouldn't happen (provisional candidates and predicted
                // funding only exist when the monitor is configured), but
                // degrade to the external endpoint rather than dropping the tx.
                warn!("chained tx with no node submit path configured");
                crate::sundaev4::submit::submit_tx(&exec.submit_url, &final_tx.cbor).await
            }
            None => crate::sundaev4::submit::submit_tx(&exec.submit_url, &final_tx.cbor).await,
        };
        self.metrics.submit_latency.observe(submit_start.elapsed().as_secs_f64());
        match submit_result {
            Ok(submitted_hash) => {
                info!(tx_hash = %submitted_hash, n_orders, n_pools, "multi-pool scoop tx submitted");
                for key in
                    final_plan.conversions.iter().map(|c| &c.key).chain(
                        final_plan.batches.iter().flat_map(|b| b.foreign.iter().map(|f| &f.key)),
                    )
                {
                    if let Some(oref) = crate::sundaev4::cardano_swaps::order_from_key(key) {
                        self.cswaps_inflight.insert(oref, final_tx.ttl);
                    }
                }
                self.metrics.batches_submitted.fetch_add(1, Ordering::Relaxed);
                self.metrics.orders_scooped.fetch_add(n_orders as u64, Ordering::Relaxed);

                // Persist the submitted tx CBOR for offline replay / diffing.
                let tx_dump = format!("/tmp/scoop-tx-{}.cbor", final_tx.tx_hash_hex);
                if let Err(e) = std::fs::write(&tx_dump, &final_tx.cbor) {
                    warn!(error = %e, path = %tx_dump, "failed to write tx CBOR dump");
                }

                // Per-pool-family attribution: a batch is a list of pools,
                // each typed. Count the orders against each family that
                // appeared in the batch (a mixed-pool tx increments
                // multiple families).
                use crate::sundaev4::PoolType;
                for batch in &final_plan.batches {
                    let family = match &batch.pool.pool_type {
                        PoolType::ConstantProduct { .. } => {
                            crate::metrics::PoolFamily::ConstantProduct
                        }
                        PoolType::ConstantSum { .. } => crate::metrics::PoolFamily::ConstantSum,
                        PoolType::StableSwap { .. } => crate::metrics::PoolFamily::StableSwap,
                        PoolType::BandedConcentratedLiquidity { .. } => {
                            crate::metrics::PoolFamily::BandedConcentratedLiquidity
                        }
                    };
                    let n = (batch.swaps.len()
                        + batch.deposits.len()
                        + batch.withdraws.len()
                        + batch.zaps.len()) as u64;
                    self.metrics.record_pool_family_orders(family, n);
                }

                // Collect consumed orders from all batches. Swaps, deposits,
                // and withdraws all sit on real on-chain UTxOs and must be
                // tracked as in-flight so the next iteration doesn't re-attempt
                // them.
                let consumed_orders: Vec<_> = final_plan
                    .batches
                    .iter()
                    .flat_map(|b| {
                        b.swaps
                            .iter()
                            .map(|s| s.order.clone())
                            .chain(b.deposits.iter().map(|d| d.order.clone()))
                            .chain(b.withdraws.iter().map(|w| w.order.clone()))
                            .chain(b.zaps.iter().map(|z| z.order.clone()))
                    })
                    // Conversion legs consume their order too — a pure-
                    // conversion order (e.g. ADAb mint with no pool split)
                    // appears ONLY here, and missing it would let the next
                    // cycle re-dispatch a spent order.
                    .chain(final_plan.conversions.iter().map(|c| c.order.clone()))
                    // A movement's two legs name the same order once each.
                    .fold(
                        Vec::new(),
                        |mut acc: Vec<Arc<crate::sundaev4::SundaeV4Order>>, o| {
                            if !acc.iter().any(|a| a.input == o.input) {
                                acc.push(o);
                            }
                            acc
                        },
                    );

                // Build predicted pools for chain tracker
                let predicted_pools: Vec<_> = final_tx
                    .predicted_pools
                    .into_iter()
                    .map(|(ident, input, pool)| {
                        (
                            ident,
                            PredictedPoolUtxo {
                                input,
                                pool: Arc::new(pool),
                            },
                        )
                    })
                    .collect();

                let in_flight = InFlightTx {
                    tx_hash: final_tx.tx_hash,
                    pool_idents: pool_idents.clone(),
                    consumed_orders,
                    predicted_pools,
                    ttl: final_tx.ttl,
                    provisional_parents: tx_provisional_parents,
                    consumed_wallet_inputs: funding_owned
                        .as_ref()
                        .map(|(i, _)| vec![i.clone()])
                        .unwrap_or_default(),
                    predicted_wallet: final_tx
                        .wallet_change
                        .as_ref()
                        .map(|(idx, value)| {
                            vec![(TransactionInput::new(final_tx.tx_hash, *idx), value.clone())]
                        })
                        .unwrap_or_default(),
                };
                self.v4_chain_tracker.record_submission(in_flight);
                self.sync_in_flight_metrics();
                true
            }
            Err(e) => {
                let msg = e.to_string();
                // Local-node rejects arrive as opaque reason CBOR. The tx
                // already passed our own evaluator, so a reject is a state
                // conflict (spent input, mempool race) — race-lost, not uplc
                // divergence. The reason hex embeds the conflicting outrefs;
                // matching plan input hashes against it classifies WHAT was
                // contested (order / pool / wallet), which decides who gets
                // quarantined — an order whose input is fine must not sit
                // out minutes for a wallet-UTxO conflict.
                let node_reject_hex: Option<&str> = msg.strip_prefix("node rejected tx: ");
                if let Some(hex_reason) = node_reject_hex {
                    self.metrics.node_rejects.fetch_add(1, Ordering::Relaxed);
                    // Keep what the node refused. A reject is not always a
                    // race: on 2026-09-28 mainnet refused a stableswap
                    // withdraw scoop twelve times running with a script
                    // failure our own evaluator did not reproduce, and
                    // nothing had the tx bytes to re-evaluate with traced
                    // scripts. The reason from pallas is cut at one mux
                    // segment (12288 bytes), before the node's trace, so the
                    // bytes are the only way to get one.
                    let base = format!("{REJECT_DUMP_PREFIX}{}", final_tx.tx_hash_hex);
                    if let Err(e) = std::fs::write(format!("{base}.cbor"), &final_tx.cbor) {
                        warn!(%e, "couldn't write rejected tx dump");
                    }
                    let _ = std::fs::write(format!("{base}.reason.hex"), hex_reason);
                    prune_reject_dumps();
                }
                let is_race_lost = msg.contains("BadInputsUTxO")
                    || msg.contains("ConwayMempoolFailure")
                    || msg.contains("All inputs are spent")
                    || node_reject_hex.is_some();
                let reason = if is_race_lost {
                    crate::metrics::BatchFailureReason::RaceLost
                } else {
                    crate::metrics::BatchFailureReason::SubmitError
                };
                self.metrics.record_batch_failure(reason);
                self.metrics.record_failure_event(
                    "submit",
                    &final_tx.tx_hash_hex,
                    msg.clone(),
                    plan_order_inputs.iter().map(|i| i.to_string()).collect(),
                );
                if matches!(reason, crate::metrics::BatchFailureReason::RaceLost) {
                    let pool_strs: Vec<String> =
                        pool_idents.iter().map(|i| i.to_string()).collect();
                    // Which of our inputs does the reject implicate? For the
                    // external endpoint the error is JSON with explicit bad
                    // inputs; for node rejects, scan the reason hex for each
                    // plan input's tx hash.
                    let mut bad_refs = parse_bad_inputs(&msg);
                    // Pool UTxOs the node called bad. A pool is not an order:
                    // it never enters `bad_refs`, so without this a rejection
                    // that implicated only pools looks like it implicated
                    // nothing at all, and falls through to a blind retry.
                    let mut rejected_pools: Vec<(Ident, TransactionInput)> = vec![];
                    if let Some(hex_reason) = node_reject_hex {
                        let mut implicated_kinds: Vec<String> = Vec::new();
                        for input in plan_order_inputs.iter() {
                            if hex_reason.contains(&hex::encode(input.0.transaction_id.as_ref())) {
                                bad_refs.insert(input.to_string());
                                implicated_kinds.push(format!("order {input}"));
                            }
                        }
                        for batch in &final_plan.batches {
                            let pin = &batch.pool.input;
                            if hex_reason.contains(&hex::encode(pin.0.transaction_id.as_ref())) {
                                implicated_kinds
                                    .push(format!("pool {} ({})", batch.pool_ident, pin));
                                rejected_pools.push((batch.pool_ident.clone(), pin.clone()));
                            }
                        }
                        if let Some((fi, _)) = &funding_owned
                            && hex_reason.contains(&hex::encode(fi.0.transaction_id.as_ref()))
                        {
                            implicated_kinds.push(format!("funding {fi}"));
                        }
                        if hex_reason
                            .contains(&hex::encode(collateral_input.0.transaction_id.as_ref()))
                        {
                            implicated_kinds.push(format!("collateral {collateral_input}"));
                        }
                        warn!(
                            tx_hash = %final_tx.tx_hash_hex,
                            implicated = ?implicated_kinds,
                            reason_hex = %hex_reason,
                            "node rejected scoop tx",
                        );
                        Self::diagnose_rejected_scoop(
                            &exec.evaluate_url,
                            &final_tx,
                            &padded_budgets,
                            &final_raw,
                            &exec.slot_config,
                        )
                        .await;
                    } else {
                        info!(
                            tx_hash = %final_tx.tx_hash_hex,
                            pools = ?pool_strs,
                            "lost scoop race — pool or order UTxO already spent by another scooper"
                        );
                    }
                    // Repeat-reject guard: the same tx bouncing repeatedly is
                    // structurally stuck, not transiently contested.
                    let repeat_count = match &self.last_node_reject {
                        Some((h, n)) if h == &final_tx.tx_hash_hex => n + 1,
                        _ => 1,
                    };
                    if node_reject_hex.is_some() {
                        self.last_node_reject = Some((final_tx.tx_hash_hex.clone(), repeat_count));
                    }
                    // A pool UTxO the node keeps calling bad is evidence
                    // about OUR INDEX, not about contention. Count the streak
                    // against the UTxO so rebuilds accumulate.
                    for (ident, input) in &rejected_pools {
                        let key = (ident.clone(), input.clone());
                        let n = *self
                            .pool_reject_streak
                            .entry(key.clone())
                            .and_modify(|n| *n += 1)
                            .or_insert(1);
                        if n >= STALE_POOL_REJECTS && self.reported_stale_pools.insert(key) {
                            error!(
                                pool = %ident,
                                dead_utxo = %input,
                                rejects = n,
                                "pool UTxO rejected repeatedly: the INDEX is stale, not the \
                                 chain. The chain has spent this UTxO and the indexer did not \
                                 record it, so every scoop built on this pool will be rejected \
                                 and its orders cannot be served. Recover with a resync.",
                            );
                        }
                    }
                    // Pools that were NOT implicated this time are healthy
                    // again: drop any streak so a later genuine race starts
                    // from zero.
                    if node_reject_hex.is_some() {
                        let implicated: std::collections::BTreeSet<&Ident> =
                            rejected_pools.iter().map(|(i, _)| i).collect();
                        self.pool_reject_streak.retain(|(ident, _), _| implicated.contains(ident));
                    }
                    let until_slot = self.now_slot(tip_slot) + TEMP_QUARANTINE_SLOTS;
                    let order_inputs: Vec<&TransactionInput> = plan_order_inputs.iter().collect();
                    if !bad_refs.is_empty() {
                        // Quarantine only the orders the error implicates.
                        let mut n_quarantined = 0u32;
                        for input in &order_inputs {
                            if bad_refs.contains(&input.to_string()) {
                                self.quarantine.insert(
                                    (*input).clone(),
                                    Quarantine::Temporary {
                                        reason: "spent input (race lost)".into(),
                                        until_slot,
                                    },
                                );
                                n_quarantined += 1;
                            }
                        }
                        info!(
                            n_quarantined,
                            n_bad_inputs = bad_refs.len(),
                            until_slot,
                            "temporarily quarantining spent orders"
                        );
                    } else if node_reject_hex.is_some() && repeat_count < 3 {
                        // Node reject implicating none of the orders (pool /
                        // wallet contention): retry next cycle against fresh
                        // state instead of benching innocent orders.
                        info!(
                            repeat_count,
                            "node reject without implicated orders; retrying next cycle"
                        );
                    } else {
                        // Unparseable external error, or the same tx bounced
                        // 3+ times: bench everything briefly.
                        info!(
                            n_orders = order_inputs.len(),
                            until_slot,
                            "temporarily quarantining all batch orders (unattributable failure)"
                        );
                        for input in &order_inputs {
                            self.quarantine.insert(
                                (*input).clone(),
                                Quarantine::Temporary {
                                    reason: "unattributable submit failure".into(),
                                    until_slot,
                                },
                            );
                        }
                    }
                    self.sync_quarantine_metrics();
                } else {
                    // Non-race submit failures most often mean the node
                    // disagreed with our local eval on script budget. Dump
                    // the tx CBOR so we can hand it to the uplc-turbo team
                    // to diagnose the divergence.
                    let dump_path = format!("/tmp/submit-fail-{}.cbor", final_tx.tx_hash_hex);
                    if let Err(write_err) = std::fs::write(&dump_path, &final_tx.cbor) {
                        warn!(error = %write_err, path = %dump_path, "failed to write submit-fail tx dump");
                    }
                    error!(
                        error = %msg,
                        tx_hash = %final_tx.tx_hash_hex,
                        dump = %dump_path,
                        "multi-pool scoop tx submit failed — tx CBOR dumped for uplc-turbo diagnosis"
                    );
                    Self::diagnose_rejected_scoop(
                        &exec.evaluate_url,
                        &final_tx,
                        &padded_budgets,
                        &final_raw,
                        &exec.slot_config,
                    )
                    .await;
                }
                for ident in &pool_idents {
                    self.v4_chain_tracker.discard_chain_and_related(ident);
                }
                self.sync_in_flight_metrics();

                // Losing a race to another scooper does NOT need a block.
                //
                // The default response to a submit failure is to wait for
                // the tip to advance, which on preview costs 20-70s. That is
                // right for an unexplained failure: retrying the same thing
                // against the same state would just fail again.
                //
                // It is wrong when we lost to a competitor, because their
                // transaction is already in OUR mempool. The provisional
                // store has it, Phase 1 overlays foreign pool predictions on
                // top of the confirmed state, and the next cycle will chain
                // onto their output instead of the UTxO they just spent. So
                // there is nothing to wait for — waiting only hands them the
                // orders we were both bidding for.
                //
                // Third-party scoopers on preview took 7 of the last 12
                // spends of one pool, and each lost race cost us ~70s of
                // idleness on top of the loss. Measured: reject at 06:11:21,
                // next build 06:12:31.
                //
                // Bounded by the existing repeat guard: a tx that bounces
                // three times is structurally stuck, not contested, and
                // falls through to the block backoff.
                let contested: Vec<&Ident> = match &self.v4_provisional {
                    Some(prov) => {
                        let live = prov.lock().unwrap().foreign_pools();
                        pool_idents
                            .iter()
                            .filter(|ident| live.iter().any(|(i, fp)| i == *ident && !fp.gone))
                            .collect()
                    }
                    None => Vec::new(),
                };
                // `last_node_reject` was just updated for this tx, so it
                // carries the same count the branches above used.
                let repeats = self.last_node_reject.as_ref().map(|(_, n)| *n).unwrap_or(1);
                if !contested.is_empty() && repeats < 3 {
                    info!(
                        pools = ?contested.iter().map(|i| i.to_string()).collect::<Vec<_>>(),
                        repeats,
                        "lost the race but the winner is in our mempool — rebuilding on it now \
                         instead of waiting for a block",
                    );
                    self.metrics.note_race_rebuild();
                    // `true` keeps the main loop from blocking on the next
                    // event, so Phase 1 re-runs immediately with the foreign
                    // prediction in place.
                    return true;
                }
                if let Some(tip) = self.current_tip_slot().await {
                    self.backoff_until_after_slot = Some(tip);
                }
                false
            }
        }
    }

    /// Resolve a claim-hinted intent into a dedicated single-order claim
    /// plan (waived-fee CS bounty, cs_check tag 5). Returns the plan plus
    /// the SSE PlutusData for the strategy_order withdrawal redeemer.
    ///
    /// Phase-1 shape requirements (all silently skipped otherwise):
    /// - hinted pool exists, is not in-flight, is CS with bounty enabled
    ///   (`bounty_k > 0`) and `waive_fee_on_claim = true`
    /// - the order offers exactly one non-ADA asset that's in the pool
    /// - the intent's receive asset is a different pool asset
    /// - the claim + swap output clears the intent's min_received floor
    fn plan_claim_for_intent(
        &self,
        order: &Arc<crate::sundaev4::SundaeV4Order>,
        intent: &crate::sundaev4::intents::StoredIntent,
        pool_hex: &str,
        v4_state: &crate::sundaev4::SundaeV4State,
        in_flight_pools: &[Ident],
        exec: &ScooperExecution,
    ) -> Option<(
        crate::sundaev4::batch::ScoopPlan,
        pallas_primitives::PlutusData,
    )> {
        use crate::sundaev4::PoolType;
        use crate::sundaev4::{batch, claims};

        let (ident, pool) =
            v4_state.pools.iter().find(|(id, _)| hex::encode(id.to_bytes()) == pool_hex)?;
        if in_flight_pools.contains(ident) || exec.blacklisted_pools.contains(ident) {
            return None;
        }
        if !exec.pool_allowlists.permits(ident, order, order.constraint.strategy()) {
            debug!(order = %order.input, pool = %pool_hex, "claim intent's order is not on the pool's allowlist");
            return None;
        }
        let PoolType::ConstantSum {
            prices,
            bounty_k,
            balance_fee,
            ..
        } = &pool.pool_type
        else {
            debug!(pool = %pool_hex, "claim hint targets a non-CS pool; skipping");
            return None;
        };
        // SUN-310: the claims engine handles any balance_fee — the op portion
        // pays balance_fee (0 = full waiver), and the fee_budget flows through
        // the transcript. Infeasible shapes are rejected per-plan below.

        let resolved_shape = match claims::resolve_claim_shape(
            &order.value,
            &intent.sse.execution.min_received,
            &pool.pool_datum.assets,
            prices,
        ) {
            Ok(shape) => shape,
            Err(reason) => {
                debug!(order = %order.input, reason, "claim intent shape unresolvable");
                return None;
            }
        };
        let min_ada_floor = match &resolved_shape {
            claims::ResolvedShape::Pair(s) => s.min_ada.clone(),
            claims::ResolvedShape::Rebalance(r) => r.min_ada.clone(),
        };
        if let Some(min_ada) = &min_ada_floor {
            use num_traits::ToPrimitive;
            let ada = crate::cardano_types::AssetClass {
                policy: vec![],
                token: vec![],
            };
            let order_ada = order.value.get(&ada).unwrap().to_u64().unwrap_or(0);
            let floor = min_ada.clone().unwrap().to_u64().unwrap_or(u64::MAX);
            // Conservative fee cushion — the exact fee is only known after
            // the build; the on-chain check is authoritative either way.
            const FEE_CUSHION: u64 = 2_500_000;
            if order_ada.saturating_sub(FEE_CUSHION) < floor {
                debug!(
                    order = %order.input,
                    order_ada, floor,
                    "claim intent's ada floor leaves no room for the fee share",
                );
                return None;
            }
        }

        let n_assets = pool.pool_datum.assets.len();
        let (resolved, final_assets) = match resolved_shape {
            claims::ResolvedShape::Pair(shape) => {
                let needed = &shape.min_recv - &shape.already_held;
                let search = claims::plan_claim_meeting_floor(
                    &pool.pool_datum.assets,
                    prices,
                    (&bounty_k.num, &bounty_k.den),
                    (&balance_fee.num, &balance_fee.den),
                    shape.in_idx,
                    shape.out_idx,
                    &shape.spendable,
                    &needed,
                )?;
                if !search.meets_floor {
                    debug!(
                        order = %order.input,
                        best_total = %(&search.plan.dy + &search.plan.claim),
                        needed = %needed,
                        "best achievable claim doesn't clear the intent's min_received floor",
                    );
                    return None;
                }
                let plan = search.plan;
                let mut deltas = vec![crate::bigint::BigInt::from(0); n_assets];
                deltas[shape.in_idx] = plan.dx.clone();
                deltas[shape.out_idx] = -(&plan.dy + &plan.claim);
                (
                    batch::ResolvedClaim {
                        order: order.clone(),
                        pool_deltas: deltas,
                        claim_idx: shape.out_idx,
                        claim: plan.claim.clone(),
                    },
                    plan.final_assets,
                )
            }
            claims::ResolvedShape::Rebalance(r) => {
                let plan = match claims::plan_rebalance_claim(
                    &pool.pool_datum.assets,
                    prices,
                    (&bounty_k.num, &bounty_k.den),
                    (&balance_fee.num, &balance_fee.den),
                    &r.held,
                    &r.targets,
                ) {
                    Ok(plan) => plan,
                    Err(reason) => {
                        debug!(
                            order = %order.input,
                            reason,
                            "rebalance claim not currently plannable",
                        );
                        return None;
                    }
                };
                (
                    batch::ResolvedClaim {
                        order: order.clone(),
                        pool_deltas: plan.deltas,
                        claim_idx: plan.claim_idx,
                        claim: plan.claim,
                    },
                    plan.final_assets,
                )
            }
        };

        let sse_pd: pallas_primitives::PlutusData = minicbor::decode(&intent.sse_cbor).ok()?;

        let claim_batch = batch::build_claim_batch(pool, order.clone(), resolved, final_assets);
        let scoop_plan = crate::sundaev4::batch::ScoopPlan {
            batches: vec![claim_batch],
            routes: Vec::new(),
            global_seq: vec![crate::sundaev4::batch::GlobalOp {
                batch_idx: 0,
                op_idx: 0,
            }],
            conversions: Vec::new(),
            moves: Vec::new(),
        };
        Some((scoop_plan, sse_pd))
    }

    /// Largest fill size that clears the pro-rata min_received floor, if it
    /// also clears the economic floor. Binary search on the (monotone-
    /// decreasing) average price: output(dx)·original ≥ min·dx.
    fn find_partial_fill_dx(
        &self,
        order: &Arc<crate::sundaev4::SundaeV4Order>,
        pool_view: &std::collections::BTreeMap<
            crate::sundaev3::Ident,
            Arc<crate::sundaev4::SundaeV4Pool>,
        >,
        conversion_edges: &[crate::sundaev4::conversions::ConversionEdge],
        exec: &ScooperExecution,
        limits: crate::sundaev4::router::RoutingLimits,
    ) -> Option<crate::bigint::BigInt> {
        use crate::bigint::BigInt;
        use crate::sundaev4::router;
        use num_traits::{Signed, ToPrimitive};

        let (margin_num, margin_den) = exec.partial_fill_margin?;
        let crate::sundaev4::Constraint::Swap {
            ref original_offered,
            ..
        } = order.constraint
        else {
            return None;
        };
        let (offer_asset, remaining) = order.swap_offered();
        let executable = order.swap_executable();
        let (ask_asset, min_qty) = order.swap_min_received()?;

        // Economic floor under the fee redesign (SUNDAE-2587): a partial
        // fill of `dx` lets the scooper deduct at most
        // `dx · service_budget / remaining` (the anti-micro-fill boundary,
        // pro-rata against the REMAINING order), capped by
        // max_per_execution. Require the deduction to cover
        // `margin · fee_est`, i.e. dx ≥ remaining·margin·fee_est/budget.
        let fee_est = BigInt::from(exec.partial_fill_fee_estimate);
        let budget = order.datum.service_budget.clone().min(order.datum.max_per_execution.clone());
        if !budget.is_positive() {
            return None;
        }
        let floor_dx = &(&(remaining * &BigInt::from(margin_num)) * &fee_est)
            / &(&budget * &BigInt::from(margin_den));
        if floor_dx >= executable {
            return None; // even the minimum viable fill exceeds what's left
        }

        let meets = |dx: &BigInt| -> bool {
            router::find_blended_route(
                pool_view,
                conversion_edges,
                offer_asset,
                ask_asset,
                dx,
                limits,
            )
            .map(|b| (&b.total_output * original_offered) >= (min_qty * dx))
            .unwrap_or(false)
        };

        let mut lo = floor_dx.clone().max(BigInt::from(1));
        if !meets(&lo) {
            return None; // pools can't clear the floor even at the minimum
        }
        let mut hi = executable;
        // hi (full fill) is known to fail; bisect the largest passing dx.
        for _ in 0..12 {
            let mid = &(&lo + &hi) / &BigInt::from(2u64);
            if mid == lo || mid == hi {
                break;
            }
            if meets(&mid) {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        let _ = lo.clone().unwrap().to_u64(); // sanity: fits practical range
        Some(lo)
    }

    fn write_updates(&self, updates: &[serde_json::Value]) -> Result<()> {
        let date = chrono::Utc::now().date_naive().format("%Y-%m-%d").to_string();
        let filename = format!("{date}.jsonl");
        let Some(dir) = self.trace_directory.as_ref() else {
            return Ok(());
        };
        let path = dir.join(filename);
        let file = fs::OpenOptions::new().create(true).append(true).open(path)?;
        let mut file = BufWriter::new(file);
        for update in updates {
            serde_json::to_writer(&mut file, update)?;
            writeln!(&mut file)?;
        }
        Ok(())
    }
}

/// Best-effort extraction of bad input refs from a BadInputsUTxO error message.
///
/// The error string from submit is `"ogmios submit failed (status): {json}"`.
/// The JSON portion is the Ogmios error object with structure:
///   `{"code":...,"data":{"badInputs":["txhash#idx",...]}}`
/// Whether the order's constraint list names the route module.
/// Reorder `orders` so that the orders of one pool are next to each other.
/// A swap belongs to the first pool that holds both of its assets; a
/// deposit or withdrawal to the pool of its LP token; any other order to no
/// pool. Groups go first by `depth` of their pool (no pool counts as 0),
/// then by size, largest first. The sort is stable: inside a group, orders
/// keep their order, which the route module requires.
fn group_by_pool(
    orders: &mut Vec<Arc<crate::sundaev4::SundaeV4Order>>,
    pools: &BTreeMap<crate::sundaev3::Ident, Arc<crate::sundaev4::SundaeV4Pool>>,
    depth: impl Fn(&crate::sundaev3::Ident) -> usize,
) {
    use crate::sundaev4::batch;
    // Many orders, few pairs: look each pair's pool up once.
    let mut by_pair = BTreeMap::new();
    let keys: Vec<Option<crate::sundaev3::Ident>> = orders
        .iter()
        .map(|o| {
            let pair = o.constraint.swap_offered().zip(o.constraint.swap_min_received());
            match pair {
                Some(((offer, _), (ask, _))) => by_pair
                    .entry((offer.clone(), ask.clone()))
                    .or_insert_with(|| batch::find_pool_for_simple_order(o, pools))
                    .clone(),
                None => batch::find_pool_for_deposit_order(o, pools)
                    .or_else(|| batch::find_pool_for_withdraw_order(o, pools)),
            }
        })
        .collect();
    let mut sizes: BTreeMap<&Option<crate::sundaev3::Ident>, usize> = BTreeMap::new();
    for key in &keys {
        *sizes.entry(key).or_default() += 1;
    }
    let mut groups: Vec<_> = sizes.into_iter().collect();
    groups.sort_by_key(|(key, size)| {
        (key.as_ref().map(&depth).unwrap_or(0), std::cmp::Reverse(*size), (*key).clone())
    });
    let rank: BTreeMap<&Option<crate::sundaev3::Ident>, usize> =
        groups.iter().enumerate().map(|(i, (key, _))| (*key, i)).collect();
    let mut ranked: Vec<(usize, usize)> =
        keys.iter().enumerate().map(|(i, key)| (rank[key], i)).collect();
    ranked.sort();
    let before = std::mem::take(orders);
    orders.extend(ranked.into_iter().map(|(_, i)| before[i].clone()));
}

/// What the router saw of a swap's pair: the pools that hold what it
/// offers or what it asks, each at its current UTxO, and the conversion
/// edges. Every route starts at a pool or edge holding the offer and ends
/// at one holding the ask, so a new or changed pool there changes this.
/// A change in a pool between them does not; such an order waits for its
/// own pair to change.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PairState {
    pools: Vec<TransactionInput>,
    edges: Arc<Vec<crate::sundaev4::conversions::ConversionEdge>>,
}

impl PairState {
    fn of(
        pools: &BTreeMap<crate::sundaev3::Ident, Arc<crate::sundaev4::SundaeV4Pool>>,
        edges: &Arc<Vec<crate::sundaev4::conversions::ConversionEdge>>,
        offer: &crate::cardano_types::AssetClass,
        ask: &crate::cardano_types::AssetClass,
    ) -> Self {
        let pools = pools
            .values()
            .filter(|pool| pool.pool_datum.assets.iter().any(|(a, _)| a == offer || a == ask))
            .map(|pool| pool.input.clone())
            .collect();
        Self {
            pools,
            edges: edges.clone(),
        }
    }
}

fn carries_route_constraint(
    exec: &ScooperExecution,
    order: &crate::sundaev4::SundaeV4Order,
) -> bool {
    order.datum.constraints.iter().any(|(h, _)| {
        exec.module_scripts.kind_of(h) == Some(crate::sundaev4::ModuleKind::RouteOrder)
    })
}

/// Resolve the effective pool snapshot to scoop against — preferring an
/// already-accumulated state, then the chain tracker's in-flight prediction
/// (so we chain off our own pending tx), then the on-chain state.
///
fn pick_effective_pool(
    accum: &Accumulator,
    chain_tracker: &crate::sundaev4::chain_tracker::ChainTracker,
    v4_state: &crate::sundaev4::SundaeV4State,
    pool_ident: &Ident,
) -> Option<Arc<crate::sundaev4::SundaeV4Pool>> {
    if accum.pools.contains_key(pool_ident) {
        return Some(accum.pools[pool_ident].pool.clone());
    }
    if let Some(predicted) = chain_tracker.latest_predicted_pool(pool_ident) {
        return Some(predicted.pool.clone());
    }
    v4_state.pools.get(pool_ident).cloned()
}

fn parse_bad_inputs(msg: &str) -> std::collections::BTreeSet<String> {
    /// Minimal typed representation of the Ogmios error envelope.
    #[derive(serde::Deserialize)]
    struct OgmiosError {
        #[serde(default)]
        data: Option<OgmiosErrorData>,
    }

    #[derive(serde::Deserialize)]
    struct OgmiosErrorData {
        #[serde(default, alias = "badInputs")]
        bad_inputs: Vec<String>,
    }

    let json_str = msg.find('{').map(|i| &msg[i..]).unwrap_or("");
    match serde_json::from_str::<OgmiosError>(json_str) {
        Ok(err) => err.data.map(|d| d.bad_inputs.into_iter().collect()).unwrap_or_default(),
        Err(_) => std::collections::BTreeSet::new(),
    }
}

fn pool_summary(pool: &SundaeV3Pool) -> PoolSummary {
    let (asset_a, asset_b) = pool.pool_datum.assets.clone();
    let amount_a = pool.value.get(&asset_a);
    let amount_b = pool.value.get(&asset_b);
    PoolSummary {
        assets: (
            SingletonValue::new(asset_a, amount_a),
            SingletonValue::new(asset_b, amount_b),
        ),
        liquidity: pool.pool_datum.circulating_lp.clone(),
        protocol_fees: pool.pool_datum.protocol_fees.clone(),
    }
}

fn validate_order(
    order: &SundaeV3Order,
    pools: &BTreeMap<Ident, Arc<SundaeV3Pool>>,
) -> OrderValidity {
    if let Err(err) = validate_order_value(&order.datum, &order.value) {
        return OrderValidity::Invalid {
            reason: OrderInvalidReason::ValueError(err),
        };
    }
    let mut valid_pools = vec![];
    let mut errors = BTreeMap::new();
    for (ident, pool) in pools {
        if let Err(error) = validate_order_for_pool(&order.datum, &pool.pool_datum) {
            if matches!(error, PoolError::IdentMismatch) {
                continue;
            }
            errors.insert(ident.clone(), error);
        } else if let Err(error) =
            estimate_whether_in_range(&order.datum, &pool.pool_datum, &pool.value)
        {
            errors.insert(ident.clone(), error);
        } else {
            valid_pools.push(ident.clone());
        }
    }
    if !valid_pools.is_empty() {
        OrderValidity::Valid { pools: valid_pools }
    } else if !errors.is_empty() {
        OrderValidity::Invalid {
            reason: OrderInvalidReason::PoolErrors(errors),
        }
    } else {
        OrderValidity::Invalid {
            reason: OrderInvalidReason::NoPools,
        }
    }
}

#[derive(Serialize)]
struct PoolState {
    slot: u64,
    pool: Ident,
    action: PoolAction,
}

#[derive(Serialize)]
#[serde(tag = "type")]
enum PoolAction {
    Added {
        #[serde(flatten)]
        summary: PoolSummary,
    },
    Changed {
        #[serde(flatten)]
        summary: PoolSummary,
    },
    Removed,
}

#[derive(Serialize, PartialEq)]
struct PoolSummary {
    assets: (SingletonValue, SingletonValue),
    liquidity: BigInt,
    protocol_fees: BigInt,
}

#[derive(Serialize)]
struct OrderState {
    slot: u64,
    order: TransactionInput,
    action: OrderAction,
}
#[derive(Serialize)]
#[serde(tag = "type")]
enum OrderAction {
    Added {
        #[serde(flatten)]
        valid: OrderValidity,
    },
    Scooped {
        pool_id: Ident,
    },
    Cancelled,
}
#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "validity")]
enum OrderValidity {
    Valid { pools: Vec<Ident> },
    Invalid { reason: OrderInvalidReason },
}

/// Snapshot of quarantined orders, shared with the server for API/dashboard display.
#[derive(Clone, Default, Serialize)]
pub struct QuarantineSnapshot {
    pub permanent: Vec<QuarantineEntry>,
    pub temporary: Vec<QuarantineEntry>,
}

#[derive(Clone, Serialize)]
pub struct QuarantineEntry {
    pub order: String,
    pub reason: String,
}

#[derive(Debug, PartialEq, Serialize)]
enum OrderInvalidReason {
    NoPools,
    ValueError(ValueError),
    PoolErrors(BTreeMap<Ident, PoolError>),
}

#[cfg(test)]
mod reject_dump_tests {
    use super::prune_dumps;

    /// Keeps the newest `keep` pairs, removes the rest, and leaves files that
    /// do not belong to the dump set alone.
    #[test]
    fn prunes_to_the_newest_and_touches_nothing_else() {
        let dir = std::env::temp_dir().join(format!("scooper-prune-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let prefix = format!("{}/scoop-reject-", dir.display());

        for i in 0..5u32 {
            std::fs::write(format!("{prefix}{i:02}.cbor"), [i as u8]).unwrap();
            std::fs::write(format!("{prefix}{i:02}.reason.hex"), "ab").unwrap();
            // Distinct mtimes, oldest first.
            let t = std::time::SystemTime::UNIX_EPOCH
                + std::time::Duration::from_secs(1_000 + i as u64 * 10);
            let f =
                std::fs::File::options().write(true).open(format!("{prefix}{i:02}.cbor")).unwrap();
            f.set_modified(t).unwrap();
        }
        let bystander = dir.join("keep-me.cbor");
        std::fs::write(&bystander, "x").unwrap();

        prune_dumps(&prefix, 2);

        for i in 0..3u32 {
            assert!(
                !std::path::Path::new(&format!("{prefix}{i:02}.cbor")).exists(),
                "{i} should be pruned"
            );
            assert!(
                !std::path::Path::new(&format!("{prefix}{i:02}.reason.hex")).exists(),
                "{i}'s reason should go too"
            );
        }
        for i in 3..5u32 {
            assert!(
                std::path::Path::new(&format!("{prefix}{i:02}.cbor")).exists(),
                "{i} should be kept"
            );
            assert!(std::path::Path::new(&format!("{prefix}{i:02}.reason.hex")).exists());
        }
        assert!(
            bystander.exists(),
            "a file outside the dump set must be left alone"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Under the cap nothing is removed.
    #[test]
    fn keeps_everything_under_the_cap() {
        let dir = std::env::temp_dir().join(format!("scooper-prune-small-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let prefix = format!("{}/scoop-reject-", dir.display());
        std::fs::write(format!("{prefix}aa.cbor"), "x").unwrap();
        prune_dumps(&prefix, 20);
        assert!(std::path::Path::new(&format!("{prefix}aa.cbor")).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod pair_state_tests {
    use std::{collections::BTreeMap, sync::Arc};

    use super::PairState;
    use crate::{
        cardano_types::TransactionInput,
        sundaev4::test_harness::{TestEnv, ada, make_pool, token_a, token_b, token_e, token_f},
    };

    /// A swap that found no route waits for its own pair: a scoop on a pool
    /// outside the pair leaves the state equal, and a scoop on a pool of the
    /// pair, a new pool for the pair, or a new conversion edge changes it.
    #[test]
    fn pair_state_changes_only_with_the_pairs_pools_and_edges() {
        let env = TestEnv::from_blueprint_file("test/fixtures/preview-audited-blueprint.json");
        let pair = make_pool(&env, 1, token_a(), 1_000_000, token_b(), 100);
        let other = make_pool(&env, 2, ada(), 1_000_000, token_e(), 1_000_000);
        let ident = |p: &Arc<crate::sundaev4::SundaeV4Pool>| p.pool_datum.identifier.clone();
        let pools: BTreeMap<_, _> =
            [(ident(&pair), pair.clone()), (ident(&other), other.clone())].into_iter().collect();
        let no_edges = Arc::new(Vec::new());
        let before = PairState::of(&pools, &no_edges, &token_a(), &token_b());
        assert_eq!(before.pools, vec![pair.input.clone()]);

        let scooped = |p: &Arc<crate::sundaev4::SundaeV4Pool>, byte: u8| {
            let mut next = (**p).clone();
            next.input = TransactionInput::new([byte; 32].into(), 0);
            Arc::new(next)
        };

        let mut outside = pools.clone();
        outside.insert(ident(&other), scooped(&other, 7));
        assert_eq!(PairState::of(&outside, &no_edges, &token_a(), &token_b()), before);

        let mut inside = pools.clone();
        inside.insert(ident(&pair), scooped(&pair, 8));
        assert_ne!(PairState::of(&inside, &no_edges, &token_a(), &token_b()), before);

        let added = make_pool(&env, 3, token_b(), 1_000_000, token_f(), 1_000_000);
        let mut grown = pools.clone();
        grown.insert(ident(&added), added);
        assert_ne!(PairState::of(&grown, &no_edges, &token_a(), &token_b()), before);

        let edge = crate::sundaev4::conversions::ConversionEdge {
            key: "test".into(),
            from: token_a(),
            to: token_b(),
            rate_num: 1.into(),
            rate_den: 1.into(),
            fee_bps: 0,
            max_input: None,
        };
        let edges = Arc::new(vec![edge]);
        assert_ne!(PairState::of(&pools, &edges, &token_a(), &token_b()), before);
    }
}

#[cfg(test)]
mod group_by_pool_tests {
    use std::{collections::BTreeMap, sync::Arc};

    use super::group_by_pool;
    use crate::sundaev4::test_harness::{
        TestEnv, ada, make_basic_swap_order, make_pool, token_a, token_b, token_e, token_f,
    };

    /// Orders of one pool end up next to each other, in their old order;
    /// groups go by in-flight depth first, then by size; an order with no
    /// pool forms its own group.
    #[test]
    fn groups_by_depth_then_size_and_keeps_order_inside_a_group() {
        let env = TestEnv::from_blueprint_file("test/fixtures/preview-audited-blueprint.json");
        let ab = make_pool(&env, 1, token_a(), 1_000_000, token_b(), 1_000_000);
        let ae = make_pool(&env, 2, ada(), 1_000_000, token_e(), 1_000_000);
        let ab_id = ab.pool_datum.identifier.clone();
        let pools: BTreeMap<_, _> = [
            (ab_id.clone(), ab),
            (ae.pool_datum.identifier.clone(), ae),
        ]
        .into_iter()
        .collect();
        let orders = vec![
            make_basic_swap_order(token_a(), 10, token_b(), 1, 1),
            make_basic_swap_order(ada(), 10, token_e(), 1, 2),
            make_basic_swap_order(token_a(), 10, token_b(), 1, 3),
            make_basic_swap_order(ada(), 10, token_e(), 1, 4),
            make_basic_swap_order(token_a(), 10, token_b(), 1, 5),
            make_basic_swap_order(token_f(), 10, token_b(), 1, 6),
        ];
        let slots = |v: &Vec<Arc<crate::sundaev4::SundaeV4Order>>| {
            v.iter().map(|o| o.slot).collect::<Vec<_>>()
        };

        // Nothing in flight: A/B (3 orders), ADA/E (2), no pool (1).
        let mut idle = orders.clone();
        group_by_pool(&mut idle, &pools, |_| 0);
        assert_eq!(slots(&idle), vec![1, 3, 5, 2, 4, 6]);

        // A scoop on A/B in flight: that pool goes last.
        let mut busy = orders.clone();
        group_by_pool(&mut busy, &pools, |id| usize::from(*id == ab_id));
        assert_eq!(slots(&busy), vec![2, 4, 6, 1, 3, 5]);
    }
}
