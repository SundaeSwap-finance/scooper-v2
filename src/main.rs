use acropolis_common::messages::Message;
use acropolis_module_block_unpacker::BlockUnpacker;
use acropolis_module_custom_indexer::CustomIndexer;
use acropolis_module_genesis_bootstrapper::GenesisBootstrapper;
use acropolis_module_mithril_snapshot_fetcher::MithrilSnapshotFetcher;
use acropolis_module_peer_network_interface::PeerNetworkInterface;
use anyhow::Result;
use caryatid_process::Process;
use caryatid_sdk::module_registry::ModuleRegistry;
use clap::Parser;
use tokio::select;
use tokio::signal::ctrl_c;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use std::process;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use tracing::{error, info, warn};

mod bigint;
mod blueprint;
mod bootstrap;
mod cardano_types;
mod cbor_guard;
mod config;
mod datum_lookup;
mod events;
mod faucet;
mod historical_state;
mod instrumentation;
mod mempool;
mod metrics;
mod multisig;
mod performance;
mod persistence;
mod scooper;
mod server;
mod sundaev3;
mod sundaev4;

use crate::config::ProtocolConfig;
use crate::events::IndexEvent;
use crate::persistence::Persistence;
use crate::scooper::Scooper;
use crate::sundaev3::{SundaeV3HistoricalState, SundaeV3Indexer, SundaeV3Update};
use crate::sundaev4::{SundaeV4HistoricalState, SundaeV4Indexer};

#[derive(clap::Parser, Clone, Debug)]
#[command(version)]
struct Args {
    #[arg(short, long)]
    config: Vec<String>,
}

/// Stack size of the tokio worker threads.
///
/// Block decoding (pallas, driven by acropolis) recurses once per level of
/// nested CBOR. A transaction's metadata can nest about 16,000 levels inside
/// the 16 KB transaction limit, and on 2026-11-03 preview block 4,821,137
/// (slot 127,055,999) did: decoding it overflowed tokio's default 2 MiB
/// worker stack, and this scooper crash-looped on that block for three days
/// (8,863 restarts). 8 MiB decodes it; 64 MiB leaves an eightfold margin
/// over the deepest nesting a transaction can carry. The stack is reserved,
/// not committed, so idle workers cost nothing extra.
pub const WORKER_STACK_SIZE: usize = 64 * 1024 * 1024;

fn main() -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(WORKER_STACK_SIZE)
        .build()?
        .block_on(run())
}

async fn run() -> Result<()> {
    let args = Args::parse();
    let config = config::load_config(&args.config)?;
    instrumentation::init(&config.log)?;
    info!(
        v3_enabled = config.protocol.v3.is_some(),
        v4_enabled = config.protocol.v4.is_some(),
        server_address = %config.server.address,
        "configuration loaded"
    );

    let (resync_tx, _) = tokio::sync::broadcast::channel(1);
    let (event_tx, _event_rx) = tokio::sync::broadcast::channel::<(u64, Vec<IndexEvent>)>(256);
    let shutdown = CancellationToken::new();

    let persistence = persistence::connect(&config.persistence).await?;

    let v3_state =
        config.protocol.v3.as_ref().map(|_| Arc::new(Mutex::new(SundaeV3HistoricalState::new())));
    let v4_state =
        config.protocol.v4.as_ref().map(|_| Arc::new(Mutex::new(SundaeV4HistoricalState::new())));
    let broadcaster = tokio::sync::watch::Sender::default();

    // Resolve the secret key file early so both manager_loop (bootstrap) and
    // scooper see the resolved key.
    let mut protocol = config.protocol.clone();
    if let Some(ref mut v4) = protocol.v4 {
        let network_name = config.network_name();
        v4.set_network(sundaev4::AddressNetwork::from_network_name(&network_name));
        info!(network_name, network = ?v4.network, "v4 address network");
    }
    let observer = config.role.is_observer();
    if let Some(ref mut v4) = protocol.v4
        && let Some(ref mut exec) = v4.execution
    {
        if observer {
            // The point of the observer role is that this instance cannot
            // sign. Refuse to start if a key is present rather than run with
            // one loaded and merely unused: a key on a public box is the
            // thing the split exists to prevent, and it should be loud.
            if !exec.scooper_secret_key.is_empty() || exec.scooper_secret_key_file.is_some() {
                panic!(
                    "role is observer but a scooper key is configured; \
                     remove scooper-secret-key and scooper-secret-key-file"
                );
            }
            info!("role observer: indexing and gossiping intents, no key, no execution");
            // Gossip is the entire job of an observer: it accepts intents on
            // a public endpoint and forwards them to the instance that can
            // execute them. With no peers it accepts intents and drops them
            // on the floor.
            //
            // Worth saying loudly because the field is easy to get wrong and
            // impossible to notice. ScooperExecution is kebab-case and does
            // not deny unknown fields, so `strategy_peers` instead of
            // `strategy-peers` parses cleanly, sets nothing, and reports
            // nothing.
            if exec.strategy_peers.is_empty() {
                warn!(
                    "role is observer but strategy-peers is empty: accepted intents will be \
                     stored and never forwarded. Check the spelling; the key is kebab-case."
                );
            } else {
                info!(peers = ?exec.strategy_peers, "observer will gossip accepted intents");
            }
        } else {
            exec.resolve_secret_key().expect("failed to resolve scooper secret key");
            exec.check_validity_range().expect("invalid validity-range");
        }
    }
    let v4_execution = protocol.v4.as_ref().and_then(|v4| v4.execution.clone());

    // Strategy intent service: ingest via the admin server, execution by the
    // scooper, hygiene via the prune loop below. Only meaningful with a v4
    // execution config (we can't validate intents without module hashes).
    let intents: Option<sundaev4::intents::IntentServiceHandle> = match &v4_execution {
        Some(exec) => Some(Arc::new(
            sundaev4::intents::IntentService::load(
                persistence.strategy_intent_dao(),
                exec.strategy_peers.clone(),
            )
            .await?,
        )),
        None => None,
    };
    if let (Some(intents), Some(v4_state)) = (intents.clone(), v4_state.clone()) {
        let shutdown = shutdown.child_token();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tick.tick() => {}
                }
                // Only trust "order not in state" as evidence of a spent
                // order once the indexer is at the network tip — before
                // that, the state is incomplete and pruning on it would
                // wipe intents that are still live.
                let (live_orders, spent_orders, at_tip) = {
                    let state = v4_state.lock().await;
                    let latest = state.latest();
                    let at_tip = latest
                        .network_tip_slot
                        .map(|net| latest.tip_slot + 10 >= net)
                        .unwrap_or(false);
                    let live: std::collections::BTreeSet<(Vec<u8>, u64)> = latest
                        .orders
                        .iter()
                        .map(|o| (o.input.0.transaction_id.as_ref().to_vec(), o.input.0.index))
                        .collect();
                    // Spending tx per recently-spent order — lets the intent
                    // status report "executed by tx T" (whoever scooped it).
                    let spent: std::collections::BTreeMap<(Vec<u8>, u64), Vec<u8>> = latest
                        .spent_orders
                        .iter()
                        .filter_map(|so| {
                            let tx = hex::decode(&so.tx_id).ok()?;
                            Some((
                                (
                                    so.order.input.0.transaction_id.as_ref().to_vec(),
                                    so.order.input.0.index,
                                ),
                                tx,
                            ))
                        })
                        .collect();
                    (live, spent, at_tip)
                };
                use sundaev4::intents::OrderDisposition;
                let result = intents
                    .prune(|key| {
                        if !at_tip || live_orders.contains(key) {
                            OrderDisposition::Live
                        } else {
                            OrderDisposition::Spent(spent_orders.get(key).cloned())
                        }
                    })
                    .await;
                if let Err(e) = result {
                    tracing::warn!("strategy intent prune failed: {e}");
                }
            }
        });
    }

    // The performance feed needs the v4 protocol, to know its orders.
    let perf = match (&config.performance, protocol.v4.as_ref()) {
        (Some(perf_cfg), Some(v4)) => {
            let watch = Arc::new(mempool::ProtocolWatch {
                pool_script_hash: v4.pool_script_hash,
                order_script_hashes: v4.order_script_hashes.clone(),
                constraint_hashes: v4
                    .execution
                    .as_ref()
                    .map(|e| crate::sundaev4::ConstraintHashes::from_scripts(&e.module_scripts))
                    .unwrap_or_default(),
            });
            let hub = Arc::new(
                performance::PerfHub::new(
                    perf_cfg.body_capacity_bytes,
                    perf_cfg.extension_capacity_bytes.unwrap_or(0),
                )
                .with_ex_units(
                    perf_cfg.body_capacity_mem,
                    perf_cfg.body_capacity_steps,
                    perf_cfg.extension_capacity_mem.unwrap_or(0),
                    perf_cfg.extension_capacity_steps.unwrap_or(0),
                ),
            );
            match (&perf_cfg.extension_peer, perf_cfg.network_magic) {
                (Some(peer), Some(magic)) => {
                    tokio::spawn(performance::run_extension_fetcher(
                        peer.clone(),
                        magic,
                        hub.clone(),
                    ));
                }
                (Some(_), None) => {
                    warn!(
                        "performance.extension-peer set without network-magic; no proposed stage"
                    );
                }
                _ => {}
            }
            tokio::spawn(performance::run_index_feed(
                hub.clone(),
                event_tx.subscribe(),
            ));
            info!("performance feed enabled");
            Some((hub, watch))
        }
        (Some(_), None) => {
            warn!("performance feed needs protocol.v4; off");
            None
        }
        _ => None,
    };
    let perf_hub = perf.as_ref().map(|(hub, _)| hub.clone());
    let faucet = match &config.faucet {
        // The faucet is an extra; without its key the feed still runs.
        Some(cfg) => match faucet::Faucet::new(cfg) {
            Ok(f) => Some(Arc::new(f)),
            Err(e) => {
                tracing::error!("faucet off: {e:#}");
                None
            }
        },
        None => None,
    };

    // Captured before `protocol` moves into manager_loop.
    let mempool_spawn = protocol.v4.as_ref().and_then(|v4| {
        v4.mempool.clone().map(|cfg| {
            let watch = mempool::ProtocolWatch {
                pool_script_hash: v4.pool_script_hash,
                order_script_hashes: v4.order_script_hashes.clone(),
                constraint_hashes: v4
                    .execution
                    .as_ref()
                    .map(|e| crate::sundaev4::ConstraintHashes::from_scripts(&e.module_scripts))
                    .unwrap_or_default(),
            };
            // Chained execution needs both the execute flag and an execution
            // config (we can't decode constraints without module hashes).
            let provisional: Option<mempool::SharedProvisional> =
                if cfg.execute && v4.execution.is_some() {
                    Some(std::sync::Arc::new(std::sync::Mutex::new(
                        mempool::ProvisionalState::default(),
                    )))
                } else {
                    if cfg.execute {
                        tracing::warn!(
                            "mempool.execute set but no v4 execution config; observing only"
                        );
                    }
                    None
                };
            (cfg, watch, provisional)
        })
    });
    let scooper_provisional = mempool_spawn.as_ref().and_then(|(_, _, p)| p.clone());
    let scooper_node_submit = mempool_spawn
        .as_ref()
        .filter(|(_, _, p)| p.is_some())
        .map(|(cfg, _, _)| (cfg.socket_path.clone(), cfg.network_magic));
    let manager_handle = tokio::spawn(manager_loop(
        v3_state.clone(),
        v4_state.clone(),
        resync_tx.clone(),
        broadcaster.clone(),
        event_tx.clone(),
        config.acropolis_config()?,
        protocol,
        persistence.clone(),
        perf,
        shutdown.child_token(),
    ));
    let v4_fee = v4_execution.as_ref().map(|e| e.fee);
    let v4_protocol_share = v4_execution.as_ref().map(|e| e.protocol_share);
    let v4_routing_costs =
        v4_execution.as_ref().map(|e| (e.cost_per_pool_lovelace, e.cost_per_step_lovelace));
    let v4_pool_allowlists = std::sync::Arc::new(
        v4_execution.as_ref().map(|e| e.pool_allowlists.clone()).unwrap_or_default(),
    );
    let v4_module_preimages = v4_execution
        .as_ref()
        .map(|e| server::compute_module_state_preimages(e.fee, e.protocol_share))
        .unwrap_or_default();
    let paused = Arc::new(AtomicBool::new(false));
    let metrics = Arc::new(metrics::Metrics::new());
    // Mempool monitor (phase 1: observation only): mirrors the local node's
    // mempool and measures how far pre-block we see relevant txs. Config
    // absent → not spawned.
    if let (Some((mempool_cfg, watch, provisional)), Some(v4_state_ref)) =
        (mempool_spawn, v4_state.as_ref())
    {
        tokio::spawn(mempool::run_mempool_monitor(
            mempool_cfg,
            watch,
            v4_state_ref.clone(),
            event_tx.subscribe(),
            event_tx.clone(),
            provisional,
            perf_hub.clone(),
            metrics.clone(),
            shutdown.child_token(),
        ));
    }
    // An observer never builds a transaction, so the scooper loop is not
    // started at all. Leaving it running and gating each action would give
    // every future action a new chance to forget the gate.
    let scooper_handle = if observer {
        tokio::spawn(async move {})
    } else {
        tokio::spawn(
            Scooper::new(
                config.log.trace_directory.clone(),
                event_tx.subscribe(),
                v3_state.clone(),
                v4_state.clone(),
                v4_execution,
                paused.clone(),
                metrics.clone(),
                intents.clone(),
                scooper_provisional,
                scooper_node_submit,
            )?
            .run(shutdown.child_token()),
        )
    };
    let server_handle = tokio::spawn(server::admin_server(
        config.server.clone(),
        config.role,
        config.network_name(),
        v3_state.clone(),
        v4_state.clone(),
        v4_fee,
        v4_routing_costs,
        v4_pool_allowlists,
        v4_module_preimages,
        v4_protocol_share,
        v4_state.as_ref().map(|_| Arc::from(persistence.indexer_dao("sundae_v4"))),
        resync_tx,
        event_tx.clone(),
        paused.clone(),
        metrics.clone(),
        intents.clone(),
        perf_hub,
        faucet,
        shutdown.child_token(),
    ));

    tokio::spawn(async move {
        shutdown_signal().await;
        info!("shutdown requested");
        shutdown.cancel();
        shutdown_signal().await;
        warn!("force shutdown requested");
        process::exit(0);
    });

    tokio::try_join!(manager_handle, scooper_handle, server_handle)?;
    Ok(())
}

/// Resolve on SIGINT or SIGTERM. PID 1 gets no default SIGTERM action, so
/// without this `docker stop` SIGKILLs us instead of shutting down cleanly.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                select! {
                    _ = ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(err) => {
                warn!("could not install SIGTERM handler, Ctrl-C only: {err}");
                let _ = ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c().await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn manager_loop(
    v3_state: Option<Arc<Mutex<SundaeV3HistoricalState>>>,
    v4_state: Option<Arc<Mutex<SundaeV4HistoricalState>>>,
    resync_tx: tokio::sync::broadcast::Sender<()>,
    broadcaster: tokio::sync::watch::Sender<SundaeV3Update>,
    event_tx: tokio::sync::broadcast::Sender<(u64, Vec<IndexEvent>)>,
    config: Arc<::config::Config>,
    protocol: ProtocolConfig,
    persistence: Arc<dyn Persistence>,
    perf: Option<(Arc<performance::PerfHub>, Arc<mempool::ProtocolWatch>)>,
    shutdown: CancellationToken,
) {
    let mut force_restart = false;
    loop {
        let v3_state = v3_state.clone();
        let v4_state = v4_state.clone();
        let mut resync_tx = resync_tx.subscribe();
        let config = config.clone();
        let protocol = protocol.clone();
        let broadcaster = broadcaster.clone();
        let event_tx = event_tx.clone();

        let mut process = Process::<Message>::create(config).await;
        GenesisBootstrapper::register(&mut process);
        MithrilSnapshotFetcher::register(&mut process);
        BlockUnpacker::register(&mut process);
        PeerNetworkInterface::register(&mut process);
        // Registered whatever the config: `config/default.json` names it.
        process.register(Arc::new(performance::PerfBlockObserver::new(perf.clone())));

        let indexer = Arc::new(CustomIndexer::new(persistence.cursor_store()));
        process.register(indexer.clone());

        // Load indexer state from DB, then optionally bootstrap from external source.
        let mut v3_index_and_config = None;
        if let (Some(v3_config), Some(v3_state)) = (&protocol.v3, &v3_state) {
            let mut v3_index = SundaeV3Indexer::new(
                v3_state.clone(),
                broadcaster.clone(),
                event_tx.clone(),
                v3_config.clone(),
                config::ROLLBACK_LIMIT,
                persistence.indexer_dao("sundae_v3"),
            );
            v3_index.load().await.unwrap();
            v3_index_and_config = Some((v3_index, v3_config));
        }

        let mut v4_index_and_config = None;
        if let (Some(v4_config), Some(v4_state)) = (&protocol.v4, &v4_state) {
            let mut v4_index = SundaeV4Indexer::new(
                v4_state.clone(),
                event_tx.clone(),
                v4_config.clone(),
                config::ROLLBACK_LIMIT,
                persistence.indexer_dao("sundae_v4"),
            );
            v4_index.load().await.unwrap();
            v4_index_and_config = Some((v4_index, v4_config));
        }

        // Warn if DB has data but starting-point is origin (common after devnet reset)
        if let Some((_, v4_config)) = &v4_index_and_config
            && matches!(v4_config.starting_point, acropolis_common::Point::Origin)
            && let Some(ref s) = v4_state
        {
            let slot = s.lock().await.latest().tip_slot;
            if slot > 0 {
                warn!(
                    slot,
                    "DB contains v4 data at slot {slot} but starting-point is 'origin' \
                     — if the devnet was reset, delete the database file and restart"
                );
            }
        }
        if let Some((_, v3_config)) = &v3_index_and_config
            && matches!(v3_config.starting_point, acropolis_common::Point::Origin)
            && let Some(ref s) = v3_state
        {
            let n_pools = s.lock().await.latest().pools.len();
            if n_pools > 0 {
                warn!(
                    n_pools,
                    "DB contains v3 data ({n_pools} pools) but starting-point is 'origin' \
                     — if the devnet was reset, delete the database file and restart"
                );
            }
        }

        // Bootstrap from Kupo/Blockfrost if configured and DB has no data.
        // We check tip_slot == 0 (no blocks indexed yet) rather than pools.is_empty(),
        // because a protocol can legitimately have 0 pools while still having
        // indexed blocks, settings, orders, etc.
        let mut bootstrap_point: Option<acropolis_common::Point> = None;
        // True when this start bootstrapped v4. That bootstrap already tried
        // to recover every pool's module configs; running the recovery again
        // would repeat the same history walks for each pool it could not
        // recover.
        let mut v4_bootstrapped = false;
        if let Some(ref bootstrap_config) = protocol.bootstrap {
            let v3_needs_bootstrap = match &v3_state {
                Some(s) => s.lock().await.latest().pools.is_empty(),
                None => false,
            };
            let v4_needs_bootstrap = match &v4_state {
                Some(s) => s.lock().await.latest().tip_slot == 0,
                None => false,
            };
            if v3_needs_bootstrap || v4_needs_bootstrap {
                match bootstrap::run_bootstrap(
                    bootstrap_config,
                    if v3_needs_bootstrap {
                        protocol.v3.as_ref()
                    } else {
                        None
                    },
                    if v4_needs_bootstrap {
                        protocol.v4.as_ref()
                    } else {
                        None
                    },
                    &v3_state,
                    &v4_state,
                    &persistence,
                )
                .await
                {
                    Ok(result) => {
                        v4_bootstrapped = v4_needs_bootstrap;
                        if !result.tip_hash.is_empty() {
                            let point_str = format!("{}.{}", result.tip_slot, result.tip_hash);
                            match point_str.parse() {
                                Ok(point) => bootstrap_point = Some(point),
                                Err(e) => {
                                    warn!("Bootstrap: could not parse tip as Point: {e:#}")
                                }
                            }
                        }
                        // Set loaded_slot on both indexers so blocks before
                        // the bootstrap tip are skipped during chain sync.
                        if let Some((ref mut v3_index, _)) = v3_index_and_config {
                            v3_index.set_loaded_slot(result.tip_slot);
                        }
                        if let Some((ref mut v4_index, _)) = v4_index_and_config {
                            v4_index.set_loaded_slot(result.tip_slot);
                            // Bootstrap recovers per-pool module configs from
                            // tx history and persists them AFTER load()
                            // hydrated the cache from the pre-bootstrap DB.
                            // Re-hydrate, or the first live update of each
                            // bootstrapped pool falls back to default configs
                            // (wrong module_state hash → eval failures).
                            if let Err(e) = v4_index.rehydrate_module_configs().await {
                                warn!("v4: post-bootstrap module-config rehydrate failed: {e:#}");
                            }
                        }
                        if bootstrap_point.is_some() {
                            info!("Bootstrap succeeded, starting chain sync from tip");
                        } else {
                            info!(
                                "Bootstrap succeeded but no block hash available; using configured starting point"
                            );
                        }
                    }
                    Err(e) => {
                        warn!("Bootstrap failed, falling back to chain sync: {e:#}");
                    }
                }
            }
        }

        // Module-config recovery used to live only inside run_bootstrap, and
        // run_bootstrap runs only on a DB that has never indexed a block. Any
        // scooper that started once with a bad config, stopped mid-sync, or
        // joined after a pool was created therefore never learned that pool's
        // config and scooped it with guessed defaults that fail eval. Recover
        // whatever is missing on every start, then re-classify the pools that
        // were loaded with the wrong defaults.
        if let (false, Some(bootstrap_config), Some(v4_proto), Some(v4_state)) = (
            v4_bootstrapped,
            &protocol.bootstrap,
            protocol.v4.as_ref(),
            &v4_state,
        ) {
            match bootstrap::recover_missing_module_configs(
                bootstrap_config,
                v4_proto,
                v4_state,
                &persistence,
            )
            .await
            {
                Ok(changed) if !changed.is_empty() => {
                    if let Some((ref mut v4_index, _)) = v4_index_and_config {
                        if let Err(e) = v4_index.rehydrate_module_configs().await {
                            warn!("v4: module-config rehydrate after recovery failed: {e:#}");
                        } else if let Err(e) = v4_index.reclassify_pools(v4_state, &changed).await {
                            warn!("v4: re-classifying recovered pools failed: {e:#}");
                        }
                    }
                }
                Ok(_) => {}
                Err(e) => warn!("v4: module-config recovery failed: {e:#}"),
            }
        }

        if let Some((v3_index, v3_config)) = v3_index_and_config {
            let start = bootstrap_point.clone().unwrap_or_else(|| v3_config.starting_point.clone());
            indexer.add_index(v3_index, start, force_restart).await.unwrap();
        }

        if let Some((v4_index, v4_config)) = v4_index_and_config {
            let start = bootstrap_point.clone().unwrap_or_else(|| v4_config.starting_point.clone());
            indexer.add_index(v4_index, start, force_restart).await.unwrap();
        }

        match process.start().await {
            Ok(running_process) => {
                let shutting_down = select! {
                    res = resync_tx.recv() => res.is_err(),
                    _ = shutdown.cancelled() => true,
                };
                force_restart = true;

                info!("terminating acropolis process");
                match running_process.stop().await {
                    Ok(()) => info!("terminated acropolis process"),
                    Err(err) => warn!("could not terminate acropolis process: {err:#}"),
                }
                if shutting_down {
                    break;
                }
            }
            Err(err) => {
                error!("could not start acropolis process: {err:#}");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        };

        warn!("restarting indexer — resync requested or connection lost");
    }
}

#[cfg(test)]
mod decode_stack_tests {
    use super::WORKER_STACK_SIZE;

    /// Preview block 4,821,137 as sync-v2 archives it: `[era, block]`, the
    /// shape the peer network interface hands to pallas. Its eighth
    /// transaction carries 16 KB of metadata nested ~16,000 levels deep.
    const BLOCK: &[u8] = include_bytes!("../tests/fixtures/preview-block-4821137.cbor");

    fn decodes_on_stack(stack: usize) -> bool {
        std::thread::Builder::new()
            .stack_size(stack)
            .spawn(|| {
                let block = pallas_traverse::MultiEraBlock::decode(BLOCK).expect("decode");
                assert_eq!(block.slot(), 127_055_999);
                assert_eq!(block.txs().len(), 9);
            })
            .unwrap()
            .join()
            .is_ok()
    }

    #[test]
    fn deeply_nested_metadata_block_decodes_on_the_worker_stack() {
        assert!(decodes_on_stack(WORKER_STACK_SIZE));
    }

    // Release builds only. An unoptimized build uses larger frames: it
    // overflows at 32 MiB on this block and decodes at the 64 MiB worker
    // stack, which the test above checks in every build. The 4x headroom
    // claim is about the binary operators run.
    #[cfg(not(debug_assertions))]
    #[test]
    fn worker_stack_is_well_above_what_the_block_needs() {
        // 8 MiB is enough; the worker gets 64. If pallas ever needs more per
        // level, this is the test that says so before an operator does.
        assert!(decodes_on_stack(8 * 1024 * 1024));
        const { assert!(WORKER_STACK_SIZE >= 4 * 8 * 1024 * 1024) };
    }
}
