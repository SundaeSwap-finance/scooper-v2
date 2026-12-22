//! Mempool source for a node with no N2C socket (Amaru), over N2N.
//!
//! In N2N tx-submission the side that opened the connection offers its
//! mempool and the other side pulls it. So the node dials us: it lists the
//! scooper as a peer, and we listen, take the server side of the handshake
//! and ask for transactions. The node only offers them to a peer it uses in
//! full, so we also answer keep-alive, chain-sync and block-fetch, with the
//! least that keeps it satisfied: we never announce a block and have none.
//!
//! LocalTxMonitor hands out snapshots, and the monitor learns that a tx left
//! the mempool because the next snapshot lacks it. Tx-submission only ever
//! announces additions. [`RelayedMempool`] closes that gap: it is a copy of
//! the node's mempool that the node's announcements fill and that the blocks
//! we index empty, by the rule a node applies itself when it adopts a block:
//! a tx goes when the block holds it, spends something it needs, or passes
//! its TTL. The monitor reads that copy as if it were an N2C snapshot.
//!
//! What this trusts: the node has validated every tx it offers, and we check
//! none of it. A forged spend would keep us off a live order, so only
//! [`N2nConfig::node`] may connect.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use pallas_network::facades::PeerServer;
use pallas_network::miniprotocols::handshake::{self, RefuseReason, n2n::VersionData};
use pallas_network::miniprotocols::txsubmission::{EraTxId, Reply, TxIdAndSize};
use pallas_network::miniprotocols::{Point, blockfetch, chainsync, keepalive, txsubmission};
use pallas_network::multiplexer::Bearer;
use pallas_traverse::MultiEraTx;
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::{MempoolMirror, SEEN_TTL, decode_mempool_tx};
use crate::metrics::Metrics;

/// Config lives at `protocol.v4.mempool.n2n`.
#[derive(Clone, Debug, PartialEq, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct N2nConfig {
    /// Address to listen on for the node.
    pub listen: SocketAddr,
    /// IP address or host name of the node. Connections from any other
    /// address are closed. A name is resolved on each connection, so the
    /// node may move.
    pub node: String,
}

/// Unacknowledged tx ids a node allows a peer to hold. The node drops a peer
/// that asks for more.
const MAX_UNACKED_TXS: u16 = 10;
/// How long the node may take to send what it must send at once: its side of
/// the handshake, and the txs it has just announced.
const REPLY_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a refused connection stays open for the refusal to be sent.
const REFUSAL_LINGER: Duration = Duration::from_secs(1);
/// Nodes send a keep-alive every 30 to 60 seconds. After three missed ones
/// the connection is dead, whatever TCP says.
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(180);
/// A new session starts by announcing the whole mempool. A node with nothing
/// to announce for this long has an empty one.
const REPLAY_SETTLED: Duration = Duration::from_secs(5);
/// How long a block's txs are remembered, so that a tx which reaches us
/// after the block that settled it is not taken for a pending one.
const RECENT_SLOTS: u64 = 1200;

/// `(tx hash, output index)`.
type OutputRef = ([u8; 32], u64);

struct RelayedTx {
    hash: [u8; 32],
    era: u8,
    body: Arc<[u8]>,
    /// Outputs that must still exist for the tx to be valid: inputs,
    /// collateral and reference inputs.
    needs: HashSet<OutputRef>,
    ttl: Option<u64>,
    received_at: Instant,
    /// The last session in which the node announced this tx.
    session: u64,
}

#[derive(Default)]
struct RelayedState {
    /// In the order the node announced them: a tx follows its parents.
    txs: Vec<RelayedTx>,
    session: u64,
    /// Txs settled, and outputs spent, by blocks of the last
    /// [`RECENT_SLOTS`], with the slot of the block.
    settled: HashMap<[u8; 32], u64>,
    spent: HashMap<OutputRef, u64>,
    block_number: u64,
}

impl RelayedState {
    /// Drop the txs `stale` picks, and every tx that spends their outputs:
    /// without its parent it cannot land either.
    fn drop_with_descendants(&mut self, stale: impl Fn(&RelayedTx) -> bool) {
        let mut dropped: HashSet<[u8; 32]> = HashSet::new();
        // One pass is enough: a tx always follows its parents.
        self.txs.retain(|tx| {
            let drop = stale(tx) || tx.needs.iter().any(|(parent, _)| dropped.contains(parent));
            if drop {
                dropped.insert(tx.hash);
            }
            !drop
        });
    }
}

/// Our copy of the node's mempool. The N2N session writes what the node
/// announces, the v4 indexer writes what blocks settle, and the monitor
/// reads it on every change.
#[derive(Default)]
pub struct RelayedMempool {
    state: Mutex<RelayedState>,
    changed: Notify,
}

impl RelayedMempool {
    /// The node connected (again) and is about to announce its mempool from
    /// the start. Nothing is dropped yet: a reconnect is not an eviction.
    fn start_session(&self) {
        self.state.lock().unwrap().session += 1;
    }

    /// The node has announced everything it holds. What it did not name in
    /// this session left its mempool while we were not connected.
    fn finish_replay(&self) {
        let mut state = self.state.lock().unwrap();
        let session = state.session;
        let before = state.txs.len();
        state.txs.retain(|tx| tx.session == session);
        if state.txs.len() != before {
            self.changed.notify_one();
        }
    }

    /// Take note of announced tx ids; returns those whose body we lack.
    fn announce(&self, ids: Vec<TxIdAndSize<EraTxId>>) -> Vec<EraTxId> {
        let mut state = self.state.lock().unwrap();
        let session = state.session;
        ids.into_iter()
            .map(|TxIdAndSize(id, _)| id)
            .filter(|EraTxId(_, hash)| {
                match state.txs.iter_mut().find(|tx| tx.hash.as_slice() == hash.as_slice()) {
                    Some(tx) => {
                        tx.session = session;
                        false
                    }
                    None => true,
                }
            })
            .collect()
    }

    fn insert(&self, era: u16, body: &[u8]) -> Result<()> {
        let era = u8::try_from(era)?;
        let tx = decode_mempool_tx(era, body)?;
        let hash = *tx.hash();
        let needs: HashSet<OutputRef> = tx
            .inputs()
            .iter()
            .chain(&tx.collateral())
            .chain(&tx.reference_inputs())
            .map(|i| (**i.hash(), i.index()))
            .collect();

        let mut state = self.state.lock().unwrap();
        // The node announced it before it adopted a block we have already
        // indexed.
        if state.settled.contains_key(&hash) || needs.iter().any(|i| state.spent.contains_key(i)) {
            debug!(tx = %hex::encode(hash), "relayed tx is already settled; skipping");
            return Ok(());
        }
        if state.txs.iter().any(|tx| tx.hash == hash) {
            return Ok(());
        }
        let session = state.session;
        state.txs.push(RelayedTx {
            hash,
            era,
            body: body.into(),
            needs,
            ttl: tx.ttl(),
            received_at: Instant::now(),
            session,
        });
        self.changed.notify_one();
        Ok(())
    }

    /// A block arrived. Its txs follow through [`Self::apply_block_tx`].
    pub fn apply_block(&self, slot: u64, number: u64) {
        let mut state = self.state.lock().unwrap();
        state.block_number = number;
        let horizon = slot.saturating_sub(RECENT_SLOTS);
        state.settled.retain(|_, s| *s >= horizon);
        state.spent.retain(|_, s| *s >= horizon);
        // The next block is at `slot + 1` at the earliest, and the TTL is the
        // first slot a tx is no longer valid in. The age limit is the
        // monitor's own: it forgets a tx it has watched for that long, so a
        // removal we failed to infer cannot outlive it here.
        state.drop_with_descendants(|tx| {
            tx.ttl.is_some_and(|ttl| ttl <= slot + 1) || tx.received_at.elapsed() > SEEN_TTL
        });
        // Even with nothing dropped: the monitor's snapshot age tells
        // operators it is alive, and N2C refreshes it on every block too.
        self.changed.notify_one();
    }

    pub fn apply_block_tx(&self, slot: u64, tx: &MultiEraTx<'_>) {
        let hash = *tx.hash();
        let consumed: Vec<OutputRef> =
            tx.consumes().iter().map(|i| (**i.hash(), i.index())).collect();

        let mut state = self.state.lock().unwrap();
        let before = state.txs.len();
        state.settled.insert(hash, slot);
        state.spent.extend(consumed.iter().map(|i| (*i, slot)));
        // A valid tx goes first and alone: its children can still land. One
        // that failed phase 2 never makes its outputs, so they go with it.
        if tx.is_valid() {
            state.txs.retain(|tx| tx.hash != hash);
        }
        state.drop_with_descendants(|tx| {
            tx.hash == hash || consumed.iter().any(|i| tx.needs.contains(i))
        });
        if state.txs.len() != before {
            self.changed.notify_one();
        }
    }

    /// Forget what blocks past `to_slot` settled. The txs of those blocks do
    /// not come back by themselves: if the node returns them to its mempool
    /// it announces them again.
    pub fn rollback(&self, to_slot: u64) {
        let mut state = self.state.lock().unwrap();
        state.settled.retain(|_, s| *s <= to_slot);
        state.spent.retain(|_, s| *s <= to_slot);
    }

    fn snapshot(&self) -> Vec<(u8, Arc<[u8]>)> {
        self.state.lock().unwrap().txs.iter().map(|tx| (tx.era, tx.body.clone())).collect()
    }

    fn block_number(&self) -> u64 {
        self.state.lock().unwrap().block_number
    }
}

/// Outer loop of the N2N source: accept the node, and hand every change of
/// the relayed mempool to the monitor. A lost node must degrade to warnings,
/// never take the scooper down.
pub async fn relay_loop(
    cfg: N2nConfig,
    network_magic: u64,
    relayed: Arc<RelayedMempool>,
    mut mirror: MempoolMirror,
    metrics: Arc<Metrics>,
) {
    let accept = accept_loop(&cfg, network_magic, &relayed, &metrics);
    let feed = async {
        loop {
            relayed.changed.notified().await;
            let snapshot = relayed.snapshot();
            debug!(txs = snapshot.len(), "relayed mempool snapshot");
            mirror.apply_snapshot(&snapshot).await;
        }
    };
    tokio::join!(accept, feed);
}

async fn accept_loop(
    cfg: &N2nConfig,
    network_magic: u64,
    relayed: &Arc<RelayedMempool>,
    metrics: &Arc<Metrics>,
) {
    let listener = loop {
        match tokio::net::TcpListener::bind(cfg.listen).await {
            Ok(listener) => break listener,
            Err(e) => {
                warn!(error = %e, listen = %cfg.listen, "mempool monitor could not listen; retrying");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    };
    info!(listen = %cfg.listen, node = %cfg.node, "mempool monitor waiting for the node to connect");

    // One session at a time. A second connection means the node gave up on
    // the first, which may take minutes to fail on our side.
    let mut session: Option<(CancellationToken, tokio::task::JoinHandle<()>)> = None;
    loop {
        let (bearer, peer) = match Bearer::accept_tcp(&listener).await {
            Ok(accepted) => accepted,
            Err(e) => {
                warn!(error = %e, "mempool monitor could not accept a connection");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        if !is_node(&cfg.node, peer.ip()).await {
            warn!(%peer, node = %cfg.node, "refused an N2N connection that is not from the configured node");
            continue;
        }
        if let Some((cancel, task)) = session.take() {
            cancel.cancel();
            let _ = task.await;
        }
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_session(
            bearer,
            peer,
            network_magic,
            relayed.clone(),
            metrics.clone(),
            cancel.clone(),
        ));
        session = Some((cancel, task));
    }
}

/// Whether a connection comes from the configured node.
async fn is_node(node: &str, peer: IpAddr) -> bool {
    match tokio::net::lookup_host((node, 0)).await {
        // A dual-stack listener reports IPv4 peers as `::ffff:a.b.c.d`.
        Ok(mut addrs) => addrs.any(|a| a.ip().to_canonical() == peer.to_canonical()),
        Err(e) => {
            warn!(error = %e, node, "could not resolve the mempool node");
            false
        }
    }
}

async fn run_session(
    bearer: Bearer,
    peer: SocketAddr,
    network_magic: u64,
    relayed: Arc<RelayedMempool>,
    metrics: Arc<Metrics>,
    cancel: CancellationToken,
) {
    let mut server = PeerServer::new(bearer);
    let ended = tokio::select! {
        _ = cancel.cancelled() => Err(anyhow::anyhow!("replaced by a new connection")),
        ended = serve_node(&mut server, peer, network_magic, &relayed, &metrics) => ended,
    };
    server.abort().await;
    metrics.mempool_connected.store(0, std::sync::atomic::Ordering::Relaxed);
    match ended {
        Ok(()) => info!(%peer, "node closed the mempool session; waiting for it to reconnect"),
        Err(e) => {
            warn!(error = format!("{e:#}"), %peer, "mempool monitor session ended; waiting for the node to reconnect")
        }
    }
}

async fn serve_node(
    server: &mut PeerServer,
    peer: SocketAddr,
    network_magic: u64,
    relayed: &RelayedMempool,
    metrics: &Metrics,
) -> Result<()> {
    let version = timeout(
        REPLY_TIMEOUT,
        accept_version(&mut server.handshake, network_magic),
    )
    .await
    .context("no handshake from the node")??;
    info!(%peer, version, "mempool monitor connected to node");
    metrics.mempool_connected.store(1, std::sync::atomic::Ordering::Relaxed);
    relayed.start_session();

    let PeerServer {
        chainsync,
        blockfetch,
        txsubmission,
        keepalive,
        ..
    } = server;
    tokio::select! {
        ended = pull_txs(txsubmission, relayed) => ended.context("tx-submission"),
        ended = answer_chain_sync(chainsync, relayed) => ended.context("chain-sync"),
        ended = answer_block_fetch(blockfetch) => ended.context("block-fetch"),
        ended = answer_keep_alive(keepalive) => ended.context("keep-alive"),
    }
}

/// Accept the newest version both sides know.
///
/// `PeerServer::accept` would refuse Amaru: it requires the version data of
/// both sides to be equal, but each side states there what it offers, and a
/// node offers to use the connection in both directions. We answer that we
/// do not, which makes the node the only side that opens protocols.
async fn accept_version(
    handshake: &mut handshake::N2NServer,
    network_magic: u64,
) -> Result<handshake::VersionNumber> {
    let offered = handshake.receive_proposed_versions().await?.values;
    let ours = handshake::n2n::VersionTable::v11_and_above(network_magic).values;
    let common = ours.iter().filter(|(v, _)| offered.contains_key(v)).max_by_key(|(v, _)| **v);
    let (reason, error) = match common {
        Some((version, data)) => {
            let magic = magic_of(&offered[version])?;
            if magic == network_magic {
                handshake.accept_version(*version, data.clone()).await?;
                return Ok(*version);
            }
            (
                RefuseReason::Refused(*version, "network magic mismatch".into()),
                format!("the node is on network magic {magic}, not {network_magic}"),
            )
        }
        None => (
            RefuseReason::VersionMismatch(ours.keys().copied().collect()),
            format!(
                "no common N2N version; the node offers {:?}",
                offered.keys()
            ),
        ),
    };
    handshake.refuse(reason).await?;
    // The answer is only queued by now. Closing at once would lose it, and
    // the node's log would not say why it was refused.
    tokio::time::sleep(REFUSAL_LINGER).await;
    bail!(error)
}

/// pallas keeps the fields of `VersionData` private; its CBOR starts with
/// the network magic.
fn magic_of(data: &VersionData) -> Result<u64> {
    let cbor = pallas_codec::minicbor::to_vec(data)?;
    let mut decoder = pallas_codec::minicbor::Decoder::new(&cbor);
    decoder.array()?;
    Ok(decoder.u64()?)
}

/// Pull every tx the node announces, for as long as the session lasts.
async fn pull_txs(server: &mut txsubmission::Server, relayed: &RelayedMempool) -> Result<()> {
    timeout(REPLY_TIMEOUT, server.wait_for_init())
        .await
        .context("the node did not open the protocol")??;
    let mut unacked = 0;
    loop {
        // Everything announced so far is taken care of, so acknowledge all
        // of it and wait: the node answers once it has a tx to announce.
        server.acknowledge_and_request_tx_ids(true, unacked, MAX_UNACKED_TXS).await?;
        let reply = match timeout(REPLAY_SETTLED, server.receive_next_reply()).await {
            Ok(reply) => reply?,
            Err(_) => {
                relayed.finish_replay();
                server.receive_next_reply().await?
            }
        };
        let ids = match reply {
            Reply::TxIds(ids) => ids,
            Reply::Done => return Ok(()),
            Reply::Txs(_) => bail!("the node sent txs where tx ids were due"),
        };
        ensure!(
            ids.len() <= usize::from(MAX_UNACKED_TXS),
            "the node announced {} txs, {MAX_UNACKED_TXS} were asked for",
            ids.len()
        );
        unacked = ids.len() as u16;

        let missing = relayed.announce(ids);
        // Fewer than we asked for: the node has no more to announce.
        if unacked < MAX_UNACKED_TXS {
            relayed.finish_replay();
        }
        if missing.is_empty() {
            continue;
        }
        server.request_txs(missing).await?;
        let reply = timeout(REPLY_TIMEOUT, server.receive_next_reply())
            .await
            .context("the node did not send the txs it announced")??;
        let Reply::Txs(txs) = reply else {
            bail!("the node did not answer a request for txs");
        };
        // The node leaves out txs that left its mempool since it announced
        // them.
        for tx in txs {
            if let Err(e) = relayed.insert(tx.0, &tx.1) {
                debug!(era = tx.0, error = %e, "relayed tx failed to decode; skipping");
            }
        }
    }
}

/// Agree to follow the node's chain from its own tip, then stay silent.
///
/// An intersection is what makes the node keep us: Amaru closes a peer that
/// finds none and does not dial it again for two minutes. The newest point
/// the node offers is on its chain, which is the chain we follow. A
/// cardano-node closes a peer that stays silent for some minutes, and then
/// dials again; the relayed mempool outlives that.
async fn answer_chain_sync(
    server: &mut chainsync::N2NServer,
    relayed: &RelayedMempool,
) -> Result<()> {
    loop {
        match server.recv_while_idle().await? {
            Some(chainsync::ClientRequest::Intersect(points)) => {
                let newest = points.into_iter().max_by_key(Point::slot_or_default);
                let tip = |point| chainsync::Tip(point, relayed.block_number());
                match newest {
                    Some(point) => server.send_intersect_found(point.clone(), tip(point)).await?,
                    None => server.send_intersect_not_found(tip(Point::Origin)).await?,
                }
            }
            Some(chainsync::ClientRequest::RequestNext) => {
                server.send_await_reply().await?;
                std::future::pending::<()>().await;
            }
            None => return Ok(()),
        }
    }
}

/// Tell the node we have no blocks.
///
/// We never announce one, but Amaru asks all its peers for a block when it
/// knows none that has it, and closes a peer that does not answer within a
/// minute.
async fn answer_block_fetch(server: &mut blockfetch::Server) -> Result<()> {
    while server.recv_while_idle().await?.is_some() {
        server.send_no_blocks().await?;
    }
    Ok(())
}

async fn answer_keep_alive(server: &mut keepalive::Server) -> Result<()> {
    while !server.is_done() {
        timeout(KEEP_ALIVE_TIMEOUT, server.keepalive_roundtrip())
            .await
            .context("the node went silent")??;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use pallas_codec::minicbor::Encoder;
    use pallas_network::miniprotocols::txsubmission::{EraTxBody, Request};
    use pallas_network::miniprotocols::{
        PROTOCOL_N2N_BLOCK_FETCH, PROTOCOL_N2N_CHAIN_SYNC, PROTOCOL_N2N_HANDSHAKE,
        PROTOCOL_N2N_KEEP_ALIVE, PROTOCOL_N2N_TX_SUBMISSION,
    };
    use pallas_network::multiplexer::{Plexer, RunningPlexer};

    const MAGIC: u64 = 2;
    /// Conway, as nodes number it on the wire.
    const ERA: u16 = 6;

    /// The parts of a Conway tx that decide when it leaves a mempool.
    struct TestTx {
        inputs: Vec<OutputRef>,
        collateral: Vec<OutputRef>,
        reference_inputs: Vec<OutputRef>,
        ttl: Option<u64>,
        valid: bool,
    }

    fn spending(inputs: &[OutputRef]) -> TestTx {
        TestTx {
            inputs: inputs.to_vec(),
            collateral: vec![],
            reference_inputs: vec![],
            ttl: None,
            valid: true,
        }
    }

    impl TestTx {
        fn cbor(&self) -> Vec<u8> {
            let sets = [
                (0, &self.inputs),
                (13, &self.collateral),
                (18, &self.reference_inputs),
            ];
            let present: Vec<_> = sets.iter().filter(|(_, set)| !set.is_empty()).collect();
            let mut buf = Vec::new();
            let mut e = Encoder::new(&mut buf);
            e.array(4).unwrap();
            e.map(2 + present.len() as u64 + u64::from(self.ttl.is_some())).unwrap();
            for (key, set) in present {
                e.u8(*key).unwrap().array(set.len() as u64).unwrap();
                for (hash, index) in set.iter() {
                    e.array(2).unwrap().bytes(hash).unwrap().u64(*index).unwrap();
                }
            }
            e.u8(1).unwrap().array(0).unwrap();
            e.u8(2).unwrap().u64(200_000).unwrap();
            if let Some(ttl) = self.ttl {
                e.u8(3).unwrap().u64(ttl).unwrap();
            }
            e.map(0).unwrap().bool(self.valid).unwrap().null().unwrap();
            buf
        }

        fn hash(&self) -> [u8; 32] {
            *MultiEraTx::decode(&self.cbor()).unwrap().hash()
        }

        fn output(&self) -> OutputRef {
            (self.hash(), 0)
        }
    }

    /// An output of some tx on chain.
    fn on_chain(byte: u8) -> OutputRef {
        ([byte; 32], 0)
    }

    fn relayed(txs: &[&TestTx]) -> RelayedMempool {
        let relayed = RelayedMempool::default();
        relayed.start_session();
        for tx in txs {
            relayed.insert(ERA, &tx.cbor()).unwrap();
        }
        relayed
    }

    fn hashes(relayed: &RelayedMempool) -> Vec<[u8; 32]> {
        relayed.state.lock().unwrap().txs.iter().map(|tx| tx.hash).collect()
    }

    fn apply_block(relayed: &RelayedMempool, slot: u64, txs: &[&TestTx]) {
        relayed.apply_block(slot, slot);
        for tx in txs {
            relayed.apply_block_tx(slot, &MultiEraTx::decode(&tx.cbor()).unwrap());
        }
    }

    #[test]
    fn a_tx_in_a_block_leaves_and_its_child_stays() {
        let parent = spending(&[on_chain(1)]);
        let child = spending(&[parent.output()]);
        let relayed = relayed(&[&parent, &child]);

        apply_block(&relayed, 100, &[&parent]);

        assert_eq!(hashes(&relayed), vec![child.hash()]);
    }

    /// A competing scoop or a cancel lands instead of the tx the node held.
    /// Everything chained on the loser is dead too.
    #[test]
    fn a_tx_that_lost_its_input_leaves_with_everything_chained_on_it() {
        let loser = spending(&[on_chain(1)]);
        let child = spending(&[loser.output()]);
        let grandchild = spending(&[child.output()]);
        let bystander = spending(&[on_chain(2)]);
        let relayed = relayed(&[&loser, &child, &grandchild, &bystander]);

        apply_block(&relayed, 100, &[&spending(&[on_chain(1), on_chain(3)])]);

        assert_eq!(hashes(&relayed), vec![bystander.hash()]);
    }

    #[test]
    fn a_tx_whose_collateral_or_reference_input_is_spent_leaves() {
        let mut collateral = spending(&[on_chain(1)]);
        collateral.collateral = vec![on_chain(8)];
        let mut reference = spending(&[on_chain(2)]);
        reference.reference_inputs = vec![on_chain(9)];
        let relayed = relayed(&[&collateral, &reference]);

        apply_block(&relayed, 100, &[&spending(&[on_chain(8)])]);
        assert_eq!(hashes(&relayed), vec![reference.hash()]);

        apply_block(&relayed, 120, &[&spending(&[on_chain(9)])]);
        assert!(hashes(&relayed).is_empty());
    }

    /// A tx that fails phase 2 consumes its collateral and leaves its inputs
    /// unspent, so a tx on the same input is still good.
    #[test]
    fn a_phase_two_invalid_tx_consumes_only_its_collateral() {
        let mut failed = spending(&[on_chain(1)]);
        failed.collateral = vec![on_chain(8)];
        failed.valid = false;
        let child = spending(&[failed.output()]);
        let same_input = spending(&[on_chain(1), on_chain(2)]);
        let relayed = relayed(&[&failed, &child, &same_input]);

        apply_block(&relayed, 100, &[&failed]);

        assert_eq!(hashes(&relayed), vec![same_input.hash()]);
    }

    /// The TTL is the first slot a tx is not valid in.
    #[test]
    fn a_tx_leaves_when_no_later_block_can_hold_it() {
        let mut tx = spending(&[on_chain(1)]);
        tx.ttl = Some(102);
        let relayed = relayed(&[&tx]);

        apply_block(&relayed, 100, &[]);
        assert_eq!(hashes(&relayed), vec![tx.hash()], "slot 101 is still open");

        apply_block(&relayed, 101, &[]);
        assert!(hashes(&relayed).is_empty());
    }

    /// The block reaches us from the same node over another connection, so
    /// it can overtake the tx.
    #[test]
    fn a_tx_that_arrives_after_its_block_is_not_pending() {
        let landed = spending(&[on_chain(1)]);
        let conflicting = spending(&[on_chain(1), on_chain(2)]);
        let relayed = relayed(&[]);
        apply_block(&relayed, 100, &[&landed]);

        relayed.insert(ERA, &landed.cbor()).unwrap();
        relayed.insert(ERA, &conflicting.cbor()).unwrap();
        assert!(hashes(&relayed).is_empty());

        // The block is rolled back and the node offers its tx again.
        relayed.rollback(99);
        relayed.insert(ERA, &landed.cbor()).unwrap();
        assert_eq!(hashes(&relayed), vec![landed.hash()]);
    }

    #[test]
    fn a_reconnect_drops_only_what_the_node_no_longer_announces() {
        let kept = spending(&[on_chain(1)]);
        let evicted = spending(&[on_chain(2)]);
        let relayed = relayed(&[&kept, &evicted]);

        relayed.start_session();
        assert_eq!(hashes(&relayed).len(), 2, "a reconnect is not an eviction");
        let missing = relayed.announce(vec![tx_id(&kept)]);
        assert!(missing.is_empty(), "we already hold its body");
        relayed.finish_replay();

        assert_eq!(hashes(&relayed), vec![kept.hash()]);
    }

    fn tx_id(tx: &TestTx) -> TxIdAndSize<EraTxId> {
        TxIdAndSize(EraTxId(ERA, tx.hash().to_vec()), tx.cbor().len() as u32)
    }

    /// The node's side of a connection to us.
    struct TestNode {
        _plexer: RunningPlexer,
        handshake: handshake::N2NClient,
        chainsync: chainsync::N2NClient,
        blockfetch: blockfetch::Client,
        txsubmission: txsubmission::Client,
        _keepalive: keepalive::Client,
    }

    impl TestNode {
        async fn dial(addr: SocketAddr) -> Self {
            let mut plexer = Plexer::new(Bearer::connect_tcp(addr).await.unwrap());
            let handshake = handshake::Client::new(plexer.subscribe_client(PROTOCOL_N2N_HANDSHAKE));
            let chainsync =
                chainsync::Client::new(plexer.subscribe_client(PROTOCOL_N2N_CHAIN_SYNC));
            let blockfetch =
                blockfetch::Client::new(plexer.subscribe_client(PROTOCOL_N2N_BLOCK_FETCH));
            let txsubmission =
                txsubmission::Client::new(plexer.subscribe_client(PROTOCOL_N2N_TX_SUBMISSION));
            let _keepalive =
                keepalive::Client::new(plexer.subscribe_client(PROTOCOL_N2N_KEEP_ALIVE));
            Self {
                _plexer: plexer.spawn(),
                handshake,
                chainsync,
                blockfetch,
                txsubmission,
                _keepalive,
            }
        }

        /// Propose what Amaru proposes: both directions, no peer sharing.
        async fn propose(&mut self, magic: u64) -> handshake::Confirmation<VersionData> {
            let values = [11, 12, 13, 14, 15]
                .into_iter()
                .map(|v| (v, VersionData::new(magic, false, Some(0), Some(false))))
                .collect();
            self.handshake.handshake(handshake::VersionTable { values }).await.unwrap()
        }

        /// Announce `txs` in answer to the pending request, and hand over
        /// the bodies we are asked for. Returns how many those were.
        async fn offer(&mut self, txs: &[&TestTx]) -> usize {
            let ids = txs.iter().map(|tx| tx_id(tx)).collect();
            self.txsubmission.reply_tx_ids(ids).await.unwrap();
            let Request::Txs(wanted) = self.txsubmission.next_request().await.unwrap() else {
                panic!("the bodies come before the next ids");
            };
            let bodies: Vec<_> = txs
                .iter()
                .filter(|tx| wanted.iter().any(|EraTxId(_, id)| *id == tx.hash()))
                .map(|tx| EraTxBody(ERA, tx.cbor()))
                .collect();
            let n = bodies.len();
            self.txsubmission.reply_txs(bodies).await.unwrap();
            n
        }

        async fn expect_tx_ids_request(&mut self, acknowledged: u16) {
            match self.txsubmission.next_request().await.unwrap() {
                Request::TxIds(ack, req) => assert_eq!((ack, req), (acknowledged, 10)),
                _ => panic!("expected a blocking request for tx ids"),
            }
        }
    }

    async fn listening(node: &str) -> (SocketAddr, Arc<RelayedMempool>, Arc<Metrics>) {
        // Take a free port, then hand it to the listener under test.
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let listen = probe.local_addr().unwrap();
        drop(probe);
        let cfg = N2nConfig {
            listen,
            node: node.into(),
        };
        let relayed = Arc::new(RelayedMempool::default());
        let metrics = Arc::new(Metrics::new());
        tokio::spawn({
            let (relayed, metrics) = (relayed.clone(), metrics.clone());
            async move { accept_loop(&cfg, MAGIC, &relayed, &metrics).await }
        });
        while tokio::net::TcpStream::connect(listen).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        (listen, relayed, metrics)
    }

    #[tokio::test]
    async fn a_node_that_dials_us_fills_the_relayed_mempool() {
        let (addr, relayed, _) = listening("localhost").await;
        let mut node = TestNode::dial(addr).await;
        let handshake::Confirmation::Accepted(version, data) = node.propose(MAGIC).await else {
            panic!("an Amaru proposal must be accepted");
        };
        assert_eq!(version, 14, "the newest version both sides know");
        assert_eq!(magic_of(&data).unwrap(), MAGIC);

        // The node follows us from its own tip and keeps waiting.
        let tip = Point::Specific(500, vec![5; 32]);
        node.chainsync.send_find_intersect(vec![Point::Origin, tip.clone()]).await.unwrap();
        let (intersection, _) = node.chainsync.recv_intersect_response().await.unwrap();
        assert_eq!(intersection, Some(tip));
        assert!(matches!(
            node.chainsync.request_next().await.unwrap(),
            chainsync::NextResponse::Await
        ));

        // It asks everyone for a block it cannot find.
        let block = Point::Specific(520, vec![6; 32]);
        assert!(matches!(
            node.blockfetch.fetch_single(block).await,
            Err(blockfetch::ClientError::NoBlocks)
        ));

        let (first, second) = (spending(&[on_chain(1)]), spending(&[on_chain(2)]));
        node.txsubmission.send_init().await.unwrap();
        node.expect_tx_ids_request(0).await;
        assert_eq!(node.offer(&[&first]).await, 1);
        node.expect_tx_ids_request(1).await;
        assert_eq!(node.offer(&[&first, &second]).await, 1);
        node.expect_tx_ids_request(2).await;

        assert_eq!(hashes(&relayed), vec![first.hash(), second.hash()]);
    }

    #[tokio::test]
    async fn a_new_connection_replaces_the_old_one_and_keeps_the_mempool() {
        let (addr, relayed, metrics) = listening("127.0.0.1").await;
        let tx = spending(&[on_chain(1)]);
        let mut old = TestNode::dial(addr).await;
        old.propose(MAGIC).await;
        old.txsubmission.send_init().await.unwrap();
        old.expect_tx_ids_request(0).await;
        old.offer(&[&tx]).await;
        old.expect_tx_ids_request(1).await;

        let mut new = TestNode::dial(addr).await;
        new.propose(MAGIC).await;
        new.txsubmission.send_init().await.unwrap();
        new.expect_tx_ids_request(0).await;

        assert!(
            old.txsubmission.next_request().await.is_err(),
            "the old session is closed"
        );
        assert_eq!(hashes(&relayed), vec![tx.hash()]);
        assert_eq!(
            metrics.mempool_connected.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    #[tokio::test]
    async fn a_node_on_another_network_is_refused() {
        let (addr, _, _) = listening("127.0.0.1").await;
        let mut node = TestNode::dial(addr).await;
        assert!(matches!(
            node.propose(MAGIC + 1).await,
            handshake::Confirmation::Rejected(RefuseReason::Refused(14, _))
        ));
    }

    /// Anyone who can feed us txs can keep us off live orders.
    #[tokio::test]
    async fn only_the_configured_node_may_connect() {
        let (addr, relayed, _) = listening("192.0.2.1").await;
        // The close may beat the end of our own connect.
        let answer = async {
            let mut stranger = tokio::net::TcpStream::connect(addr).await?;
            tokio::io::AsyncReadExt::read(&mut stranger, &mut [0; 1]).await
        }
        .await;
        assert!(
            matches!(answer, Ok(0) | Err(_)),
            "the connection is closed unanswered"
        );
        assert!(hashes(&relayed).is_empty());
    }
}
