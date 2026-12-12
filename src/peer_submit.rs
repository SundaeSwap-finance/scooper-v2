//! Submission of our own scoops straight to upstream peers, over the
//! node-to-node TxSubmission2 mini-protocol.
//!
//! A cardano-node relays a transaction from its mempool. When that mempool
//! is full of other transactions, a scoop waits for room before any peer can
//! see it. Here the scooper keeps its own queue of scoops ("our mempool")
//! and offers it to each configured peer over an initiator-only connection.
//! The queue holds only our scoops, so no other transaction waits ahead of
//! them.
//!
//! In TxSubmission2 the peer that opens the connection (here, us) offers
//! transactions, and the other peer pulls them: it asks for ids, then for
//! the bodies it wants. A peer pulls only when its mempool has room.
//!
//! Three parts:
//! - [`OwnMempool`]: the queue, in submission order. A parent scoop is
//!   always before its children.
//! - [`run_peer`]: one task per peer address. It answers the peer's
//!   requests from the queue and reconnects when the connection drops.
//! - [`run_local_submit`]: one task that submits the same queue to the
//!   local node, in order, so the local node still sees our scoops. It
//!   reports each reject on a channel. The batch cycle does not wait for it.
//!
//! The scooper removes a scoop from the queue when the scoop is no longer
//! in flight: on chain, discarded, or expired ([`OwnMempool::retain`]).

use std::{
    collections::{BTreeMap, VecDeque},
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use pallas_network::miniprotocols::txsubmission::{self, EraTxBody, EraTxId, Request, TxIdAndSize};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// Config at `protocol.v4.peer-submit`; absent = submit through the local
/// node or `submit-url` only.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PeerSubmitConfig {
    /// Peers as `host:port`. Each name can resolve to many addresses; the
    /// scooper keeps one connection to each address.
    pub peers: Vec<String>,
    /// Network magic for the node-to-node handshake (mainnet = 764824073).
    pub network_magic: u64,
    /// Hard-fork era index of the transactions (Conway = 6).
    #[serde(default = "default_era")]
    pub era: u16,
    /// Seconds between DNS lookups of `peers`, to follow address changes.
    #[serde(default = "default_resolve_secs")]
    pub resolve_secs: u64,
    /// Scoops to keep ready that no peer (and not the local node) has taken.
    /// The scooper builds no new scoop while this many wait. A peer takes a
    /// scoop when its mempool has room, so the scooper stays this many
    /// scoops ahead of what the peers can hold, and no further.
    #[serde(default = "default_ready")]
    pub ready: usize,
}

fn default_ready() -> usize {
    DEFAULT_READY
}

/// Default for [`PeerSubmitConfig::ready`]. A cardano-node peer requests at
/// most a few tx ids at a time on each connection.
pub const DEFAULT_READY: usize = 32;

fn default_era() -> u16 {
    6
}

fn default_resolve_secs() -> u64 {
    600
}

/// A transaction id: the hash of the transaction body.
pub type TxHash = [u8; 32];

struct Entry {
    /// Position in submission order. Never reused.
    seq: u64,
    hash: TxHash,
    cbor: Arc<Vec<u8>>,
    offered_at: Instant,
    /// When a peer first pulled the body; None until then.
    first_pull: Option<Instant>,
    /// A peer pulled the scoop, or the local node or `submit-url` gave an
    /// answer for it.
    taken: bool,
}

#[derive(Default)]
struct Inner {
    next_seq: u64,
    entries: VecDeque<Entry>,
}

/// Counters for `/metrics`. All peers share them.
#[derive(Default)]
pub struct PeerSubmitMetrics {
    /// Scoops put in the queue.
    pub offered: std::sync::atomic::AtomicU64,
    /// Tx ids announced to peers, summed over peers.
    pub ids_announced: std::sync::atomic::AtomicU64,
    /// Tx bodies peers pulled, summed over peers.
    pub bodies_pulled: std::sync::atomic::AtomicU64,
    /// Scoops at least one peer pulled.
    pub first_pulls: std::sync::atomic::AtomicU64,
    /// Sum of the time from offer to first pull, in milliseconds.
    pub first_pull_ms_sum: std::sync::atomic::AtomicU64,
    /// Peer connections that completed the handshake.
    pub connects: std::sync::atomic::AtomicU64,
    /// Peer connections that ended with an error.
    pub disconnects: std::sync::atomic::AtomicU64,
    /// Peer connections up now.
    pub connected: std::sync::atomic::AtomicU64,
    /// Scoops the local node accepted, and rejected.
    pub local_accepted: std::sync::atomic::AtomicU64,
    pub local_rejected: std::sync::atomic::AtomicU64,
    /// Local submits the node refused because it already held the scoop,
    /// from a peer.
    pub local_already_held: std::sync::atomic::AtomicU64,
}

/// Our own mempool: the scoops we want on chain, in submission order.
pub struct OwnMempool {
    inner: Mutex<Inner>,
    /// Bumped on every change, so a waiting task can look again.
    changed: watch::Sender<u64>,
    /// See [`PeerSubmitConfig::ready`].
    ready: usize,
    /// Signalled when a scoop is taken or removed, so the scooper can build
    /// the next one.
    room: tokio::sync::Notify,
    pub metrics: PeerSubmitMetrics,
}

/// One queue entry as a peer sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offer {
    pub seq: u64,
    pub hash: TxHash,
    pub size: u32,
}

impl Default for OwnMempool {
    fn default() -> Self {
        Self::new(DEFAULT_READY)
    }
}

impl OwnMempool {
    pub fn new(ready: usize) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            changed: watch::channel(0).0,
            ready: ready.max(1),
            room: tokio::sync::Notify::new(),
            metrics: PeerSubmitMetrics::default(),
        }
    }

    /// Scoops in the queue that nothing has taken yet.
    pub fn waiting(&self) -> usize {
        let inner = self.inner.lock().expect("own mempool lock");
        inner.entries.iter().filter(|e| !e.taken).count()
    }

    /// Whether the scooper should build another scoop: fewer than `ready`
    /// scoops wait to be taken.
    pub fn has_room(&self) -> bool {
        self.waiting() < self.ready
    }

    /// Wait until a scoop is taken or removed. A signal that came while
    /// nothing waited is kept for the next call.
    pub async fn room(&self) {
        self.room.notified().await
    }

    /// Mark a scoop as taken: the local node or `submit-url` answered for it.
    pub fn mark_taken(&self, hash: &TxHash) {
        let mut inner = self.inner.lock().expect("own mempool lock");
        if let Some(entry) = inner.entries.iter_mut().find(|e| &e.hash == hash)
            && !entry.taken
        {
            entry.taken = true;
            self.room.notify_one();
        }
    }

    fn bump(&self) {
        self.changed.send_modify(|v| *v = v.wrapping_add(1));
    }

    /// Add a signed transaction at the end of the queue. A hash already in
    /// the queue is not added again.
    pub fn offer(&self, hash: TxHash, cbor: Vec<u8>) {
        {
            let mut inner = self.inner.lock().expect("own mempool lock");
            if inner.entries.iter().any(|e| e.hash == hash) {
                return;
            }
            let seq = inner.next_seq;
            inner.next_seq += 1;
            inner.entries.push_back(Entry {
                seq,
                hash,
                cbor: Arc::new(cbor),
                offered_at: Instant::now(),
                first_pull: None,
                taken: false,
            });
        }
        self.metrics.offered.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.bump();
    }

    /// Keep only the transactions for which `keep` is true. Returns how many
    /// were removed.
    pub fn retain(&self, mut keep: impl FnMut(&TxHash) -> bool) -> usize {
        let removed = {
            let mut inner = self.inner.lock().expect("own mempool lock");
            let before = inner.entries.len();
            inner.entries.retain(|e| keep(&e.hash));
            before - inner.entries.len()
        };
        if removed > 0 {
            self.bump();
            self.room.notify_one();
        }
        removed
    }

    pub fn len(&self) -> usize {
        self.inner.lock().expect("own mempool lock").entries.len()
    }

    /// Up to `n` entries after position `after` (all from the start when
    /// None), in order.
    pub fn after(&self, after: Option<u64>, n: usize) -> Vec<Offer> {
        let inner = self.inner.lock().expect("own mempool lock");
        inner
            .entries
            .iter()
            .filter(|e| after.is_none_or(|a| e.seq > a))
            .take(n)
            .map(|e| Offer {
                seq: e.seq,
                hash: e.hash,
                size: e.cbor.len() as u32,
            })
            .collect()
    }

    /// The body of a transaction still in the queue. Counts a pull.
    pub fn pull(&self, hash: &TxHash) -> Option<Arc<Vec<u8>>> {
        let mut inner = self.inner.lock().expect("own mempool lock");
        let entry = inner.entries.iter_mut().find(|e| &e.hash == hash)?;
        use std::sync::atomic::Ordering::Relaxed;
        self.metrics.bodies_pulled.fetch_add(1, Relaxed);
        if !entry.taken {
            entry.taken = true;
            self.room.notify_one();
        }
        if entry.first_pull.is_none() {
            let now = Instant::now();
            entry.first_pull = Some(now);
            self.metrics.first_pulls.fetch_add(1, Relaxed);
            self.metrics
                .first_pull_ms_sum
                .fetch_add((now - entry.offered_at).as_millis() as u64, Relaxed);
        }
        Some(entry.cbor.clone())
    }

    /// The body of a transaction still in the queue, without counting a pull.
    pub fn body(&self, hash: &TxHash) -> Option<Arc<Vec<u8>>> {
        let inner = self.inner.lock().expect("own mempool lock");
        inner.entries.iter().find(|e| &e.hash == hash).map(|e| e.cbor.clone())
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Wait until an entry after `after` exists, then return up to `n`.
    async fn wait_after(&self, after: Option<u64>, n: usize) -> Vec<Offer> {
        let mut rx = self.subscribe();
        loop {
            rx.borrow_and_update();
            let found = self.after(after, n);
            if !found.is_empty() {
                return found;
            }
            if rx.changed().await.is_err() {
                // The sender lives as long as `self`; not reached.
                std::future::pending::<()>().await;
            }
        }
    }
}

/// What one connection has announced and the peer has not yet acknowledged.
/// The peer acknowledges ids in the order they were announced.
#[derive(Default)]
struct Window {
    unacked: VecDeque<TxHash>,
    /// Position of the last entry announced on this connection.
    last: Option<u64>,
}

impl Window {
    /// Apply an acknowledgement of `ack` ids, then take up to `req` new
    /// entries to announce.
    fn next(&mut self, pool: &OwnMempool, ack: u16, req: u16) -> Vec<Offer> {
        self.acknowledge(ack);
        let offers = pool.after(self.last, req as usize);
        self.record(&offers);
        offers
    }

    fn acknowledge(&mut self, ack: u16) {
        for _ in 0..ack {
            self.unacked.pop_front();
        }
    }

    fn record(&mut self, offers: &[Offer]) {
        for o in offers {
            self.unacked.push_back(o.hash);
            self.last = Some(o.seq);
        }
    }
}

/// Answer one peer's TxSubmission2 requests from `pool` until the
/// connection fails or `shutdown` fires.
pub async fn serve(
    client: &mut txsubmission::Client,
    pool: &OwnMempool,
    era: u16,
    peer: &str,
    shutdown: &CancellationToken,
) -> anyhow::Result<()> {
    use std::sync::atomic::Ordering::Relaxed;
    client.send_init().await?;
    let mut window = Window::default();
    loop {
        let request = tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            r = client.next_request() => r?,
        };
        match request {
            Request::TxIdsNonBlocking(ack, req) => {
                let offers = window.next(pool, ack, req);
                pool.metrics.ids_announced.fetch_add(offers.len() as u64, Relaxed);
                client.reply_tx_ids(ids_of(&offers, era)).await?;
            }
            Request::TxIds(ack, req) => {
                // Blocking: the reply must hold at least one id, so wait for
                // a new scoop.
                window.acknowledge(ack);
                let offers = tokio::select! {
                    _ = shutdown.cancelled() => return Ok(()),
                    o = pool.wait_after(window.last, req as usize) => o,
                };
                window.record(&offers);
                pool.metrics.ids_announced.fetch_add(offers.len() as u64, Relaxed);
                client.reply_tx_ids(ids_of(&offers, era)).await?;
            }
            Request::Txs(ids) => {
                // A scoop removed since it was announced is left out; the
                // protocol allows a reply with fewer bodies.
                let bodies: Vec<EraTxBody> = ids
                    .iter()
                    .filter_map(|EraTxId(_, id)| <TxHash>::try_from(id.as_slice()).ok())
                    .filter_map(|h| pool.pull(&h))
                    .map(|cbor| EraTxBody(era, cbor.as_ref().clone()))
                    .collect();
                debug!(
                    peer,
                    asked = ids.len(),
                    sent = bodies.len(),
                    "peer pulled scoops"
                );
                client.reply_txs(bodies).await?;
            }
        }
    }
}

fn ids_of(offers: &[Offer], era: u16) -> Vec<TxIdAndSize<EraTxId>> {
    offers.iter().map(|o| TxIdAndSize(EraTxId(era, o.hash.to_vec()), o.size)).collect()
}

/// Keep a connection to `addr` and serve it, reconnecting after a failure.
pub async fn run_peer(
    addr: SocketAddr,
    name: String,
    magic: u64,
    era: u16,
    pool: Arc<OwnMempool>,
    shutdown: CancellationToken,
) {
    use std::sync::atomic::Ordering::Relaxed;
    const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
    let mut backoff = Duration::from_secs(1);
    while !shutdown.is_cancelled() {
        let connected = tokio::time::timeout(
            CONNECT_TIMEOUT,
            pallas_network::facades::PeerClient::connect(addr, magic),
        )
        .await;
        let mut client = match connected {
            Ok(Ok(c)) => c,
            Ok(Err(e)) => {
                // No route to this address family (an IPv6 address on a
                // host without IPv6): look again much later.
                let unreachable = format!("{e:?}").contains("NetworkUnreachable");
                if unreachable {
                    debug!(peer = %name, %addr, "peer address unreachable; retrying in 30 min");
                    sleep_or_cancel(Duration::from_secs(1800), &shutdown).await;
                    continue;
                }
                warn!(peer = %name, %addr, error = %e, "peer connect failed");
                sleep_or_cancel(backoff, &shutdown).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
                continue;
            }
            Err(_) => {
                warn!(peer = %name, %addr, "peer connect timed out");
                sleep_or_cancel(backoff, &shutdown).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
                continue;
            }
        };
        info!(peer = %name, %addr, "peer connected; offering our scoops");
        pool.metrics.connects.fetch_add(1, Relaxed);
        pool.metrics.connected.fetch_add(1, Relaxed);
        let started = Instant::now();
        let peer = format!("{name}/{addr}");
        let result = serve(client.txsubmission(), &pool, era, &peer, &shutdown).await;
        pool.metrics.connected.fetch_sub(1, Relaxed);
        client.abort().await;
        if let Err(e) = result {
            pool.metrics.disconnects.fetch_add(1, Relaxed);
            warn!(peer = %name, %addr, error = %e, up_secs = started.elapsed().as_secs(), "peer connection ended");
            // A connection that stayed up a while was not a refusal.
            if started.elapsed() > Duration::from_secs(60) {
                backoff = Duration::from_secs(1);
            }
            sleep_or_cancel(backoff, &shutdown).await;
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
    }
}

async fn sleep_or_cancel(d: Duration, shutdown: &CancellationToken) {
    tokio::select! {
        _ = shutdown.cancelled() => {}
        _ = tokio::time::sleep(d) => {}
    }
}

/// Resolve each configured peer from time to time and keep one
/// [`run_peer`] task per address.
pub async fn run_peers(cfg: PeerSubmitConfig, pool: Arc<OwnMempool>, shutdown: CancellationToken) {
    let mut tasks: BTreeMap<SocketAddr, CancellationToken> = BTreeMap::new();
    loop {
        let mut wanted: BTreeMap<SocketAddr, String> = BTreeMap::new();
        for name in &cfg.peers {
            match tokio::net::lookup_host(name.as_str()).await {
                Ok(addrs) => {
                    for a in addrs {
                        wanted.entry(a).or_insert_with(|| name.clone());
                    }
                }
                Err(e) => warn!(peer = %name, error = %e, "peer lookup failed"),
            }
        }
        // A failed lookup keeps the connections it had.
        if !wanted.is_empty() {
            tasks.retain(|addr, token| {
                let keep = wanted.contains_key(addr);
                if !keep {
                    token.cancel();
                }
                keep
            });
        }
        for (addr, name) in wanted {
            if tasks.contains_key(&addr) {
                continue;
            }
            let token = shutdown.child_token();
            tasks.insert(addr, token.clone());
            tokio::spawn(run_peer(
                addr,
                name,
                cfg.network_magic,
                cfg.era,
                pool.clone(),
                token,
            ));
        }
        info!(addresses = tasks.len(), "peer submission addresses");
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(cfg.resolve_secs.max(10))) => {}
        }
    }
}

/// A scoop the local node rejected.
#[derive(Debug)]
pub struct LocalReject {
    pub hash: TxHash,
    pub reason: String,
}

/// Whether a reject says the node already holds the transaction. Peers
/// pull a scoop within milliseconds and can send it back to our own node
/// before the local submit does; the node then finds every input already
/// spent by the same transaction. Matched in the decoded form, in the text
/// of a Conway mempool failure, and in that text as hex (the reason CBOR).
pub fn is_already_held(reason: &str) -> bool {
    const TEXT: &str = "All inputs are spent";
    reason.contains("AllInputsAreSpent")
        || reason.contains(TEXT)
        || reason.contains(&hex::encode(TEXT))
}

/// Submit the queue to the local node, in order, one at a time, on one
/// connection. The local node then holds our scoops in its mempool as
/// before, and a child always reaches it after its parent. A full mempool
/// makes a submit wait; peers can pull the scoops meanwhile.
///
/// A scoop already removed from the queue when its turn comes is skipped.
/// A reject that says the node already holds the scoop counts as accepted
/// ([`is_already_held`]). Each other reject goes to `rejects`.
pub async fn run_local_submit(
    socket: String,
    magic: u64,
    pool: Arc<OwnMempool>,
    rejects: mpsc::UnboundedSender<LocalReject>,
    shutdown: CancellationToken,
) {
    use crate::mempool::NodeSubmitError;
    use std::sync::atomic::Ordering::Relaxed;
    let mut node: Option<(pallas_network::facades::NodeClient, u16)> = None;
    let mut last: Option<u64> = None;
    loop {
        let next = tokio::select! {
            _ = shutdown.cancelled() => return,
            o = pool.wait_after(last, 1) => o,
        };
        let Some(offer) = next.into_iter().next() else {
            continue;
        };
        last = Some(offer.seq);
        let mut attempt = 0u32;
        // A scoop removed from the queue meanwhile is not submitted.
        while let Some(cbor) = pool.body(&offer.hash) {
            if node.is_none() {
                match pallas_network::facades::NodeClient::connect(&socket, magic).await {
                    Ok(mut client) => {
                        let era =
                            crate::mempool::current_era(&mut client).await.unwrap_or_else(|e| {
                                warn!(error = %e, "unable to fetch node era; submitting as Conway");
                                6
                            });
                        node = Some((client, era));
                    }
                    Err(e) => {
                        attempt += 1;
                        warn!(error = %e, attempt, "local node connect failed");
                    }
                }
            }
            let result = match &mut node {
                Some((client, era)) => tokio::select! {
                    _ = shutdown.cancelled() => return,
                    r = crate::mempool::submit_on(client, *era, &cbor) => Some(r),
                },
                None => None,
            };
            match result {
                Some(Ok(())) => {
                    pool.metrics.local_accepted.fetch_add(1, Relaxed);
                    pool.mark_taken(&offer.hash);
                    break;
                }
                Some(Err(NodeSubmitError::Rejected(reason))) => {
                    pool.mark_taken(&offer.hash);
                    if is_already_held(&reason) {
                        pool.metrics.local_already_held.fetch_add(1, Relaxed);
                    } else {
                        pool.metrics.local_rejected.fetch_add(1, Relaxed);
                        let _ = rejects.send(LocalReject {
                            hash: offer.hash,
                            reason,
                        });
                    }
                    break;
                }
                Some(Err(NodeSubmitError::Transport(e))) => {
                    attempt += 1;
                    warn!(error = %e, attempt, "local submit failed; reconnecting");
                    if let Some((client, _)) = node.take() {
                        client.abort().await;
                    }
                }
                None => {}
            }
            // Peers may still have the scoop; the local copy is not worth
            // stopping the queue for.
            if attempt >= 5 {
                warn!(tx_hash = %hex::encode(offer.hash), "local submit failed 5 times; going on");
                break;
            }
            sleep_or_cancel(Duration::from_millis(500 * attempt as u64), &shutdown).await;
        }
    }
}

/// Render the peer submission metrics.
pub fn render_metrics(out: &mut String, pool: &OwnMempool) {
    use std::fmt::Write;
    use std::sync::atomic::Ordering::Relaxed;
    let m = &pool.metrics;
    let mut put = |name: &str, kind: &str, help: &str, v: u64| {
        let _ = writeln!(out, "# HELP {name} {help}");
        let _ = writeln!(out, "# TYPE {name} {kind}");
        let _ = writeln!(out, "{name} {v}");
    };
    put(
        "scooper_peer_submit_queue",
        "gauge",
        "Scoops in our own mempool",
        pool.len() as u64,
    );
    put(
        "scooper_peer_submit_waiting",
        "gauge",
        "Scoops in our own mempool that no peer or node has taken",
        pool.waiting() as u64,
    );
    put(
        "scooper_peer_submit_connected",
        "gauge",
        "Peer connections up",
        m.connected.load(Relaxed),
    );
    put(
        "scooper_peer_submit_offered_total",
        "counter",
        "Scoops put in our own mempool",
        m.offered.load(Relaxed),
    );
    put(
        "scooper_peer_submit_ids_announced_total",
        "counter",
        "Tx ids announced, summed over peers",
        m.ids_announced.load(Relaxed),
    );
    put(
        "scooper_peer_submit_bodies_pulled_total",
        "counter",
        "Tx bodies pulled, summed over peers",
        m.bodies_pulled.load(Relaxed),
    );
    put(
        "scooper_peer_submit_first_pulls_total",
        "counter",
        "Scoops at least one peer pulled",
        m.first_pulls.load(Relaxed),
    );
    put(
        "scooper_peer_submit_first_pull_ms_sum",
        "counter",
        "Sum of the time from offer to first pull, ms",
        m.first_pull_ms_sum.load(Relaxed),
    );
    put(
        "scooper_peer_submit_connects_total",
        "counter",
        "Peer handshakes completed",
        m.connects.load(Relaxed),
    );
    put(
        "scooper_peer_submit_disconnects_total",
        "counter",
        "Peer connections ended with an error",
        m.disconnects.load(Relaxed),
    );
    put(
        "scooper_peer_submit_local_accepted_total",
        "counter",
        "Scoops the local node accepted",
        m.local_accepted.load(Relaxed),
    );
    put(
        "scooper_peer_submit_local_already_held_total",
        "counter",
        "Local submits refused because the node already held the scoop",
        m.local_already_held.load(Relaxed),
    );
    put(
        "scooper_peer_submit_local_rejected_total",
        "counter",
        "Scoops the local node rejected",
        m.local_rejected.load(Relaxed),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use pallas_network::miniprotocols::txsubmission::Reply;

    fn h(n: u8) -> TxHash {
        [n; 32]
    }

    #[test]
    fn window_announces_each_entry_once_in_order() {
        let pool = OwnMempool::default();
        pool.offer(h(1), vec![0; 10]);
        pool.offer(h(2), vec![0; 20]);
        pool.offer(h(3), vec![0; 30]);
        let mut w = Window::default();
        let first: Vec<_> = w.next(&pool, 0, 2).into_iter().map(|o| o.hash).collect();
        assert_eq!(first, vec![h(1), h(2)]);
        // The peer acknowledges the first two; the third comes next.
        let second = w.next(&pool, 2, 5);
        assert_eq!(
            second,
            vec![Offer {
                seq: 2,
                hash: h(3),
                size: 30
            }]
        );
        assert!(w.next(&pool, 1, 5).is_empty());
        assert!(w.unacked.is_empty());
        // A removed entry is not announced; one added later is.
        pool.retain(|x| x != &h(3));
        pool.offer(h(4), vec![0; 40]);
        assert_eq!(
            w.next(&pool, 0, 5).iter().map(|o| o.hash).collect::<Vec<_>>(),
            vec![h(4)]
        );
    }

    #[test]
    fn already_held_matches_each_reason_form() {
        // Decoded (Leios pallas), and the Conway mempool text raw and as hex.
        assert!(is_already_held(
            "DijkstraTxValidationError { error: ApplyTxError([AllInputsAreSpent]) }"
        ));
        let text = "All inputs are spent. Transaction has probably already been included";
        assert!(is_already_held(text));
        assert!(is_already_held(&format!("8201{}ff", hex::encode(text))));
        assert!(!is_already_held(
            "ApplyTxError([LedgerFailure(UtxowFailure(UtxoFailure(BadInputsUTxO"
        ));
    }

    #[tokio::test]
    async fn the_scooper_builds_only_while_too_few_scoops_wait() {
        let pool = OwnMempool::new(2);
        pool.offer([1; 32], vec![1]);
        assert!(pool.has_room());
        pool.offer([2; 32], vec![2]);
        assert!(!pool.has_room(), "two scoops wait: the buffer is full");

        // A peer pulls one: room, and a signal for the waiting scooper.
        pool.pull(&[1; 32]).unwrap();
        assert_eq!(pool.waiting(), 1);
        assert!(pool.has_room());
        tokio::time::timeout(Duration::from_secs(1), pool.room()).await.unwrap();

        // A second pull of the same scoop gives no more room.
        pool.pull(&[1; 32]).unwrap();
        assert_eq!(pool.waiting(), 1);

        // The local node answers for the other.
        pool.offer([3; 32], vec![3]);
        pool.mark_taken(&[2; 32]);
        assert_eq!(pool.waiting(), 1);

        // A scoop removed from the queue (on chain or discarded) waits no more.
        pool.retain(|h| h != &[3; 32]);
        assert_eq!(pool.waiting(), 0);
    }

    #[test]
    fn offer_ignores_a_hash_already_queued() {
        let pool = OwnMempool::default();
        pool.offer(h(1), vec![1]);
        pool.offer(h(1), vec![1]);
        assert_eq!(pool.len(), 1);
    }

    /// Our side against pallas's TxSubmission server over loopback: the
    /// server plays an upstream relay.
    // Newer pallas deprecates `PeerServer::accept` (no handshake deadline);
    // a loopback test does not need one.
    #[allow(deprecated)]
    #[tokio::test]
    async fn a_relay_pulls_our_scoops_in_order() {
        const MAGIC: u64 = 164;
        let pool = Arc::new(OwnMempool::default());
        pool.offer(h(1), vec![0xa1; 100]);
        pool.offer(h(2), vec![0xa2; 200]);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        tokio::spawn(run_peer(
            addr,
            "test".into(),
            MAGIC,
            6,
            pool.clone(),
            shutdown.clone(),
        ));

        let mut relay =
            pallas_network::facades::PeerServer::accept(&listener, MAGIC).await.unwrap();
        let tx = relay.txsubmission();
        tx.wait_for_init().await.unwrap();

        // Ids arrive in submission order, with their sizes.
        tx.acknowledge_and_request_tx_ids(false, 0, 10).await.unwrap();
        let Reply::TxIds(ids) = tx.receive_next_reply().await.unwrap() else {
            panic!("ids")
        };
        let got: Vec<_> =
            ids.iter().map(|TxIdAndSize(EraTxId(era, id), size)| (*era, id[0], *size)).collect();
        assert_eq!(got, vec![(6, 1, 100), (6, 2, 200)]);

        // A scoop removed after it was announced is left out of the bodies.
        pool.retain(|x| x != &h(2));
        tx.request_txs(vec![EraTxId(6, h(1).to_vec()), EraTxId(6, h(2).to_vec())]).await.unwrap();
        let Reply::Txs(bodies) = tx.receive_next_reply().await.unwrap() else {
            panic!("txs")
        };
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0].0, 6);
        assert_eq!(bodies[0].1, vec![0xa1; 100]);

        // A blocking request waits for the next scoop.
        tx.acknowledge_and_request_tx_ids(true, 2, 10).await.unwrap();
        let later = pool.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            later.offer(h(3), vec![0xa3; 50]);
        });
        let Reply::TxIds(ids) = tx.receive_next_reply().await.unwrap() else {
            panic!("ids")
        };
        assert_eq!(ids.len(), 1);
        assert_eq!(ids[0].0.1, h(3).to_vec());

        use std::sync::atomic::Ordering::Relaxed;
        assert_eq!(pool.metrics.bodies_pulled.load(Relaxed), 1);
        assert_eq!(pool.metrics.first_pulls.load(Relaxed), 1);
        assert_eq!(pool.metrics.ids_announced.load(Relaxed), 3);
        shutdown.cancel();
    }
}
