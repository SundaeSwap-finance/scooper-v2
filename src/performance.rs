//! Performance feed: the chain's throughput, block by block, and the way of
//! every Sundae order through it, for the DEX's Performance page.
//!
//! The page shows that the chain gets wider, not faster: more transactions
//! per block, at the same latency. Under Leios each block can propose an
//! extension (an endorser block). The next block certifies it if it comes
//! late enough, which seals every transaction in it; a block that comes too
//! soon seals only its own body, and proposes the rest again. Under Praos no
//! block proposes an extension: every block seals its own body, and this feed
//! reports that without change.
//!
//! Three readers feed one [`PerfHub`]:
//!
//! 1. The mempool monitor ([`crate::mempool`]) reports each order it sees,
//!    with the time it saw it.
//! 2. [`PerfBlockObserver`], a module on acropolis' block topic, reads each
//!    block whole: its own body, the transactions of the extension it
//!    certifies, and the extension it proposes.
//! 3. [`run_extension_fetcher`] fetches, over leios-fetch, the body of each
//!    extension a node offers over leios-notify: the hashes of its
//!    transactions. That is the only way to see an order while it is
//!    proposed. It is optional: without it, the feed has no "proposed"
//!    stage, and a block's proposed count is known only once the next block
//!    certifies it.
//!
//! The indexer's events give the last stage: the scoop that executed an
//! order, or its cancellation.
//!
//! The hub sends the page's own event shapes (`TPerfEvent` in dex-v2's
//! `src/pages/Performance/data/performance.types.ts`), so the page reads
//! this feed with no translation.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use acropolis_common::BlockInfo;
use acropolis_common::messages::{CardanoMessage, Message, RawBlockMessage};
use anyhow::{Result, anyhow};
use caryatid_sdk::{Context, Module, async_trait};
use hyper::body::Bytes;
use pallas_crypto::hash::{Hash, Hasher};
use pallas_primitives::dijkstra::{BlockTransaction, MempoolTransaction};
use pallas_traverse::{Era, MultiEraBlock, MultiEraTx};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc};
use tracing::{debug, info, warn};

use crate::bigint::BigInt;
use crate::cardano_types::AssetClass;
use crate::events::IndexEvent;
use crate::mempool::{ProtocolWatch, provisional_orders_from_tx};
use crate::sundaev4::{Constraint, SundaeV4Order};

/// Blocks kept for a new subscriber: about an hour and a half at musashi's
/// ~20 s per block.
const MAX_BLOCKS: usize = 300;
/// Order events kept for a new subscriber. A few thousand orders: the page
/// shows the newest 25 and draws about two minutes.
const MAX_HISTORY: usize = 20_000;
/// Orders the feed remembers, to tell its own orders from others when the
/// indexer reports a scoop or a cancellation.
const MAX_ORDERS: usize = 50_000;
/// Indexer events kept while they wait for the block observer to report
/// their block.
const MAX_WAITING: usize = 10_000;
/// Extensions whose transaction hashes are kept, newest first, so an order
/// the mempool reports after its extension was fetched is still found in it.
const KEPT_EXTENSIONS: usize = 3;
/// Fetched extensions kept while they wait for the block observer to report
/// the block that proposed them: the node offers an extension as soon as it
/// holds it, which can be before acropolis publishes the block.
const MAX_EARLY: usize = 8;
/// Transactions whose script units the feed remembers, by extension key, to
/// measure the extensions that propose them.
const MAX_UNITS: usize = 100_000;
/// Extensions whose transactions the peer offered, newest last.
const MAX_OFFERED: usize = 16;

/// Where the hub's batches go: one JSON array of events each.
const CHANNEL_CAPACITY: usize = 1024;

/// Config at `performance`; absent = no feed.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PerformanceConfig {
    /// A node to ask for the body of each proposed extension over
    /// leios-fetch, as `host:port`. Absent: no "proposed" stage.
    pub extension_peer: Option<String>,
    /// That node's network magic.
    pub network_magic: Option<u32>,
    /// The most transaction bytes a block's own body holds: the protocol
    /// parameter `maxBlockBodySize`. The page draws capacity from it.
    #[serde(default = "default_body_capacity")]
    pub body_capacity_bytes: u64,
    /// The most transaction bytes an extension holds. Absent under Praos,
    /// where no block proposes one.
    pub extension_capacity_bytes: Option<u64>,
    /// The most script memory a block's own body holds: `maxBlockExUnits`.
    #[serde(default = "default_body_capacity_mem")]
    pub body_capacity_mem: u64,
    /// The most script CPU steps a block's own body holds.
    #[serde(default = "default_body_capacity_steps")]
    pub body_capacity_steps: u64,
    /// The most script memory an extension holds: `leiosMaxEbExMem`.
    pub extension_capacity_mem: Option<u64>,
    /// The most script CPU steps an extension holds: `leiosMaxEbExSteps`.
    pub extension_capacity_steps: Option<u64>,
}

/// `maxBlockBodySize` on mainnet, preview and musashi.
fn default_body_capacity() -> u64 {
    90_112
}

/// `maxBlockExUnits.memory` on musashi.
fn default_body_capacity_mem() -> u64 {
    72_000_000
}

/// `maxBlockExUnits.steps` on musashi.
fn default_body_capacity_steps() -> u64 {
    20_000_000_000
}

// ── Event shapes ───────────────────────────────────────────────────────────

/// One side of an order: an asset id (`ada.lovelace`, or `policy.name` in
/// hex) and a raw quantity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Leg {
    pub asset_id: String,
    pub quantity: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PerfBlock {
    pub height: u64,
    pub hash: String,
    pub slot: u64,
    /// Unix ms.
    pub time: u64,
    /// Every transaction the block seals: its body and the extension it
    /// certifies.
    pub tx_count: u64,
    pub body_tx_count: u64,
    /// Transactions in the extension of the block before, which this block
    /// certifies. 0 when it certifies none.
    pub certified_tx_count: u64,
    /// Whether the block proposes an extension. Never, under Praos.
    pub proposes: bool,
    /// Transactions in the extension this block proposes. 0 for none, and
    /// until the feed learns the count.
    pub proposed_tx_count: u64,
    /// The bytes of the extension this block proposes: the sum of the sizes
    /// its body lists. Absent until the feed fetches it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proposed_bytes: Option<u64>,
    /// The script memory and CPU steps its transactions declare. Exact when
    /// `proposed_unread` is 0; until then, the sum over the others.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proposed_mem: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proposed_steps: Option<u64>,
    /// How many of its transactions the feed has not read yet: they are not
    /// in `proposed_mem` and `proposed_steps`.
    #[serde(skip_serializing_if = "is_zero")]
    pub proposed_unread: u64,
    /// The bytes of every transaction the block seals.
    pub bytes: u64,
    /// The script memory of every transaction the block seals.
    pub mem: u64,
    /// The script CPU steps of every transaction the block seals.
    pub steps: u64,
    /// Of those, the bytes, memory and steps of the block's own body. The
    /// rest is the extension it certifies.
    pub body_bytes: u64,
    pub body_mem: u64,
    pub body_steps: u64,
    /// The fees of every transaction the block seals, in lovelace.
    pub fees: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum SealedBy {
    Body,
    Certificate,
}

/// What a Sundae transaction the feed follows is. An order is the default
/// and is not sent; a scoop is sent, so the page draws it with the orders
/// but leaves it out of the order table and the order figures.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum OrderKind {
    Scoop,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum PerfEvent {
    Block {
        block: PerfBlock,
    },
    OrderSeen {
        id: String,
        /// Absent for an order with no single offered asset (a strategy).
        #[serde(skip_serializing_if = "Option::is_none")]
        offered: Option<Leg>,
        #[serde(skip_serializing_if = "Option::is_none")]
        minimum: Option<Leg>,
        #[serde(skip_serializing_if = "Option::is_none")]
        kind: Option<OrderKind>,
        /// Its share of its transaction's weight; see [`weight_of`].
        weight: u16,
        at: u64,
    },
    /// The order is in the extension that the block at `height` proposes.
    OrderProposed {
        id: String,
        height: u64,
        at: u64,
    },
    OrderSealed {
        id: String,
        height: u64,
        at: u64,
        by: SealedBy,
    },
    OrderExecuted {
        id: String,
        /// The block that sealed the scoop.
        height: u64,
        at: u64,
        scoop_tx: String,
        pool_ids: Vec<String>,
        scooper: String,
    },
    OrderCancelled {
        id: String,
        at: u64,
    },
    /// How much a block can seal: its own body, and the extension it
    /// certifies (0 under Praos), in transaction bytes, script memory and
    /// script CPU steps. A memory or steps limit of 0 is not known.
    Limits {
        body_bytes: u64,
        extension_bytes: u64,
        body_mem: u64,
        body_steps: u64,
        extension_mem: u64,
        extension_steps: u64,
    },
    /// Transactions in the node's mempool that create no Sundae order:
    /// how many, and the spread of their weights ([`weight_of`]) as
    /// [`WEIGHT_QUANTILES`] quantiles, ascending.
    Mempool {
        count: u64,
        weights: Vec<u16>,
        at: u64,
    },
}

// ── What the readers report ────────────────────────────────────────────────

/// An order as the feed shows it, or a scoop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderSummary {
    /// `txHash#index`; for a scoop, its transaction id.
    pub id: String,
    pub offered: Option<Leg>,
    pub minimum: Option<Leg>,
    pub kind: Option<OrderKind>,
    /// This order's share of its transaction's weight ([`weight_of`]): a
    /// transaction's weight, split evenly over the orders it creates.
    pub weight: u16,
}

/// A transaction of a block, with the orders it creates.
#[derive(Clone, Debug)]
pub struct ObservedTx {
    pub id: Hash<32>,
    pub orders: Vec<OrderSummary>,
    pub bytes: u64,
    /// Script memory and CPU steps, over every redeemer it carries.
    pub mem: u64,
    pub steps: u64,
    /// In lovelace.
    pub fee: u64,
}

/// One block, read whole.
#[derive(Clone, Debug)]
pub struct BlockObservation {
    pub height: u64,
    pub hash: Hash<32>,
    pub slot: u64,
    /// Unix ms.
    pub time: u64,
    /// The transactions of its own body.
    pub body: Vec<ObservedTx>,
    /// The transactions of the extension it certifies.
    pub endorsed: Vec<ObservedTx>,
    /// The extension it proposes.
    pub proposes: Option<Hash<32>>,
}

/// The key an extension's body gives a transaction: the blake2b-256 of the
/// transaction's whole encoding (`block_transaction`), not its id.
pub fn extension_key(raw_tx: &[u8]) -> Hash<32> {
    // An extension's keys hash a transaction's block form,
    // `[body, witnesses, auxiliary_data, true]`. The mempool holds the
    // mempool form: `[body, witnesses, auxiliary_data]`, or Conway's
    // `[body, witnesses, true, auxiliary_data]`, which wallets submit. Each
    // part keeps its own bytes; only the frame changes. Bytes that are not a
    // mempool transaction (already the block form, say) are hashed as is.
    match pallas_codec::minicbor::decode::<MempoolTransaction>(raw_tx) {
        Ok(tx) => match pallas_codec::minicbor::to_vec(BlockTransaction::from(tx)) {
            Ok(block) => Hasher::<256>::hash(&block),
            Err(_) => Hasher::<256>::hash(raw_tx),
        },
        Err(_) => Hasher::<256>::hash(raw_tx),
    }
}

fn asset_id(asset: &AssetClass) -> String {
    if asset.policy.is_empty() {
        "ada.lovelace".to_string()
    } else {
        format!(
            "{}.{}",
            hex::encode(&asset.policy),
            hex::encode(&asset.token)
        )
    }
}

fn leg(asset: &AssetClass, quantity: &BigInt) -> Leg {
    Leg {
        asset_id: asset_id(asset),
        quantity: quantity.to_string(),
    }
}

/// What the page shows of an order: the first offered asset, and the least
/// of the first asset it accepts.
pub fn summarize(order: &SundaeV4Order) -> OrderSummary {
    let first = |legs: &[(AssetClass, BigInt)]| legs.first().map(|(a, q)| leg(a, q));
    let (offered, minimum) = match &order.constraint {
        Constraint::Swap {
            offered,
            remaining_offered,
            min_received,
            ..
        } => (Some(leg(offered, remaining_offered)), first(min_received)),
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
        } => (first(offered), first(min_received)),
        Constraint::Strategy { .. } => (None, None),
    };
    OrderSummary {
        id: order.input.to_string(),
        offered,
        minimum,
        kind: None,
        weight: 0,
    }
}

/// A scoop, if `tx` is one: a transaction that pays to the pool script, in
/// any body it carries. Only a scoop (or, rarely, a pool's creation) does.
/// It needs no UTxO view, so it reads a block's transactions as it reads
/// the mempool's.
pub fn scoop_of(tx: &MultiEraTx, watch: &ProtocolWatch) -> Option<OrderSummary> {
    let pays_pool = |body: &MultiEraTx| {
        body.outputs().iter().any(|output| {
            matches!(
                output.address(),
                Ok(pallas_addresses::Address::Shelley(shelley))
                    if shelley.payment().as_hash() == &watch.pool_script_hash
            )
        })
    };
    let scoop = pays_pool(tx) || tx.sub_transactions().iter().any(pays_pool);
    scoop.then(|| OrderSummary {
        id: hex::encode(tx.hash()),
        offered: None,
        minimum: None,
        kind: Some(OrderKind::Scoop),
        weight: 0,
    })
}

/// A transaction's limits on musashi (protocol parameters).
const MAX_TX_BYTES: f64 = 16_384.0;
const MAX_TX_MEM: f64 = 16_500_000.0;
const MAX_TX_STEPS: f64 = 10_000_000_000.0;
/// How many quantiles of the mempool's weights a `mempool` event carries.
pub const WEIGHT_QUANTILES: usize = 16;

/// How much of a transaction's limits `tx` takes, in thousandths: the
/// largest of its share of the size, memory and CPU-step limits. `bytes` is
/// its encoded size. The page draws a heavier transaction as a larger dot.
pub fn weight_of(tx: &MultiEraTx, bytes: usize) -> u16 {
    let (mem, steps) = ex_units_of(tx);
    let share =
        (bytes as f64 / MAX_TX_BYTES).max(mem as f64 / MAX_TX_MEM).max(steps as f64 / MAX_TX_STEPS);
    (share.clamp(0.0, 1.0) * 1000.0).round() as u16
}

/// The script memory and CPU steps `tx` declares, over every redeemer of
/// every body it carries.
pub fn ex_units_of(tx: &MultiEraTx) -> (u64, u64) {
    let (mut mem, mut steps) = (0u64, 0u64);
    let subs = tx.sub_transactions();
    for body in std::iter::once(tx).chain(subs.iter()) {
        for redeemer in body.redeemers() {
            let units = redeemer.ex_units();
            mem += units.mem;
            steps += units.steps;
        }
    }
    (mem, steps)
}

/// Split a transaction's weight evenly over the orders it creates.
pub fn spread_weight(orders: &mut [OrderSummary], weight: u16) {
    let n = orders.len().max(1) as u16;
    for order in orders {
        order.weight = (weight / n).max(1);
    }
}

/// `count` quantiles of `weights`, ascending; empty when there are none.
fn quantiles(mut weights: Vec<u16>, count: usize) -> Vec<u16> {
    if weights.is_empty() {
        return Vec::new();
    }
    weights.sort_unstable();
    (0..count).map(|i| weights[((2 * i + 1) * weights.len()) / (2 * count)]).collect()
}

/// The orders a transaction creates, in every body it carries, and the
/// transaction itself if it is a scoop.
pub fn orders_of(
    tx: &MultiEraTx,
    watch: &ProtocolWatch,
    slot: u64,
    bytes: usize,
) -> Vec<OrderSummary> {
    let mut orders: Vec<OrderSummary> = provisional_orders_from_tx(tx, watch, slot)
        .iter()
        .map(|(_, order)| summarize(order))
        .collect();
    orders.extend(scoop_of(tx, watch));
    spread_weight(&mut orders, weight_of(tx, bytes));
    orders
}

fn decode_tx(raw: &[u8]) -> Result<MultiEraTx<'_>> {
    // Endorsed transactions arrive in their Dijkstra block form.
    MultiEraTx::decode_for_era(Era::Dijkstra, raw)
        .or_else(|_| MultiEraTx::decode(raw))
        .map_err(|e| anyhow!("undecodable transaction: {e}"))
}

/// Read a block as acropolis publishes it.
pub fn observe_block(
    info: &BlockInfo,
    raw: &RawBlockMessage,
    watch: &ProtocolWatch,
) -> Result<BlockObservation> {
    let block = MultiEraBlock::decode(&raw.body)?;
    let slot = block.slot();
    let body = block
        .txs()
        .iter()
        .map(|tx| {
            let bytes = tx.encode().len();
            let (mem, steps) = ex_units_of(tx);
            ObservedTx {
                id: tx.hash(),
                orders: orders_of(tx, watch, slot, bytes),
                bytes: bytes as u64,
                mem,
                steps,
                fee: tx.fee().unwrap_or(0),
            }
        })
        .collect();
    let mut endorsed = Vec::with_capacity(raw.endorsed_txs.len());
    for bytes in &raw.endorsed_txs {
        let tx = decode_tx(bytes)?;
        let (mem, steps) = ex_units_of(&tx);
        endorsed.push(ObservedTx {
            id: tx.hash(),
            orders: orders_of(&tx, watch, slot, bytes.len()),
            bytes: bytes.len() as u64,
            mem,
            steps,
            fee: tx.fee().unwrap_or(0),
        });
    }
    Ok(BlockObservation {
        height: block.number(),
        hash: block.hash(),
        slot,
        time: info.timestamp * 1000,
        body,
        endorsed,
        proposes: block.header().eb_announcement().map(|a| a.eb_hash),
    })
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

// ── The hub ────────────────────────────────────────────────────────────────

/// What the feed still has to read to measure a proposed extension.
#[derive(Debug)]
struct Measure {
    hash: Hash<32>,
    /// Transactions not measured yet: their place in the extension, and key.
    unread: Vec<(usize, Hash<32>)>,
    /// The keys asked of the peer, in the order asked. Empty when no request
    /// is out.
    asked: Vec<Hash<32>>,
}

/// An order transaction not yet sealed.
#[derive(Debug)]
struct Pending {
    orders: Vec<String>,
    /// Its extension key, if the mempool gave its bytes.
    key: Option<Hash<32>>,
}

#[derive(Default)]
struct State {
    /// Ascending by height.
    blocks: VecDeque<PerfBlock>,
    /// Order transactions not yet sealed, by transaction id.
    pending: HashMap<Hash<32>, Pending>,
    /// The same, by extension key.
    by_key: HashMap<Hash<32>, Hash<32>>,
    /// The orders this feed has reported, oldest first.
    known: HashSet<String>,
    known_order: VecDeque<String>,
    /// Extensions proposed by recent blocks: hash → proposing height.
    proposed: HashMap<Hash<32>, u64>,
    /// The transaction keys of the newest fetched extensions, by proposing
    /// height.
    extensions: BTreeMap<u64, HashSet<Hash<32>>>,
    /// Order events, serialized, for a new subscriber.
    history: VecDeque<Arc<str>>,
    /// Indexer events whose block the observer has not reported yet.
    waiting: VecDeque<(u64, IndexEvent)>,
    /// Fetched extensions whose proposing block the observer has not
    /// reported yet: hash, transaction keys.
    early: VecDeque<(Hash<32>, Vec<(Hash<32>, u32)>)>,
    /// Script memory and steps of transactions the feed has read, by
    /// extension key; the ids read, and both in the order read.
    units: HashMap<Hash<32>, (u64, u64)>,
    units_read: HashSet<Hash<32>>,
    units_order: VecDeque<(Hash<32>, Hash<32>)>,
    /// What is left to measure of the newest proposed extensions, by
    /// proposing height.
    measures: BTreeMap<u64, Measure>,
    /// Extensions whose transactions the peer offered.
    offered: VecDeque<Hash<32>>,
    /// Non-Sundae transactions in the mempool, as last sent: how many, when,
    /// and the quantiles of their weights.
    mempool: Option<(u64, u64, Vec<u16>)>,
    /// The newest count and quantiles, if not sent yet.
    mempool_unsent: Option<(u64, Vec<u16>)>,
}

impl State {
    /// Remember a transaction's script units, by its extension key.
    fn note_units(&mut self, id: Hash<32>, key: Hash<32>, mem: u64, steps: u64) {
        if !self.units_read.insert(id) {
            return;
        }
        self.units.insert(key, (mem, steps));
        self.units_order.push_back((id, key));
        while self.units_order.len() > MAX_UNITS {
            if let Some((id, key)) = self.units_order.pop_front() {
                self.units_read.remove(&id);
                self.units.remove(&key);
            }
        }
    }

    /// Add what the feed now knows to the proposals not yet measured.
    fn measure(&mut self, out: &mut Vec<PerfEvent>) {
        let heights: Vec<u64> =
            self.measures.iter().filter(|(_, m)| !m.unread.is_empty()).map(|(h, _)| *h).collect();
        for height in heights {
            let (mut mem, mut steps) = (0u64, 0u64);
            let measure = self.measures.get_mut(&height).expect("listed");
            let before = measure.unread.len();
            let units = &self.units;
            measure.unread.retain(|(_, key)| match units.get(key) {
                Some((m, s)) => {
                    mem += m;
                    steps += s;
                    false
                }
                None => true,
            });
            let left = measure.unread.len() as u64;
            if left as usize == before {
                continue;
            }
            if let Some(block) = self.blocks.iter_mut().rev().find(|b| b.height == height)
                && block.proposed_bytes.is_some()
            {
                block.proposed_mem = Some(block.proposed_mem.unwrap_or(0) + mem);
                block.proposed_steps = Some(block.proposed_steps.unwrap_or(0) + steps);
                block.proposed_unread = left;
                out.push(PerfEvent::Block {
                    block: block.clone(),
                });
            }
        }
    }

    /// The places of the extension's transactions to ask the peer for: the
    /// unmeasured ones, once the peer has offered them and if none are
    /// asked already.
    fn asks_for(&mut self, hash: &Hash<32>) -> Vec<usize> {
        if !self.offered.contains(hash) {
            return Vec::new();
        }
        let Some(measure) =
            self.measures.values_mut().find(|m| m.hash == *hash && m.asked.is_empty())
        else {
            return Vec::new();
        };
        measure.asked = measure.unread.iter().map(|(_, key)| *key).collect();
        measure.unread.iter().map(|(at, _)| *at).collect()
    }

    fn block_at_slot(&self, slot: u64) -> Option<&PerfBlock> {
        self.blocks.iter().rev().find(|b| b.slot == slot)
    }

    fn block_at_height(&self, height: u64) -> Option<&PerfBlock> {
        self.blocks.iter().rev().find(|b| b.height == height)
    }

    /// Note an order, and say whether it is new to the feed.
    fn learn(&mut self, id: &str) -> bool {
        if !self.known.insert(id.to_string()) {
            return false;
        }
        self.known_order.push_back(id.to_string());
        while self.known_order.len() > MAX_ORDERS {
            if let Some(old) = self.known_order.pop_front() {
                self.known.remove(&old);
            }
        }
        true
    }

    fn seen(&mut self, order: &OrderSummary, at: u64, out: &mut Vec<PerfEvent>) {
        if self.learn(&order.id) {
            out.push(PerfEvent::OrderSeen {
                id: order.id.clone(),
                offered: order.offered.clone(),
                minimum: order.minimum.clone(),
                kind: order.kind,
                weight: order.weight,
                at,
            });
        }
    }

    fn take_pending(&mut self, tx: &Hash<32>) -> Option<Vec<String>> {
        let pending = self.pending.remove(tx)?;
        if let Some(key) = pending.key {
            self.by_key.remove(&key);
        }
        Some(pending.orders)
    }

    /// The scoop or cancellation of an order this feed reported.
    fn spend(&self, event: &IndexEvent, block: &PerfBlock, out: &mut Vec<PerfEvent>) {
        match event {
            IndexEvent::V4OrderScooped {
                order,
                pool_ids,
                tx_id,
                scooper,
            } => {
                let id = order.input.to_string();
                if self.known.contains(&id) {
                    out.push(PerfEvent::OrderExecuted {
                        id,
                        height: block.height,
                        at: block.time,
                        scoop_tx: tx_id.clone(),
                        pool_ids: pool_ids.iter().map(|p| p.to_string()).collect(),
                        scooper: scooper.clone(),
                    });
                }
            }
            IndexEvent::V4OrderCancelled { order, .. } => {
                let id = order.input.to_string();
                if self.known.contains(&id) {
                    out.push(PerfEvent::OrderCancelled { id, at: block.time });
                }
            }
            _ => {}
        }
    }
}

/// Joins the readers into one stream of the page's events, and keeps enough
/// of it for a new subscriber to draw the page at once.
pub struct PerfHub {
    state: Mutex<State>,
    /// Each transaction in the mempool's last snapshot, by hash, as the
    /// node holds it: see [`PerfHub::mempool_raw`].
    raw: Mutex<HashMap<Hash<32>, Bytes>>,
    batches: broadcast::Sender<Arc<str>>,
    limits: PerfEvent,
}

/// The mempool count is sent at most this often: under load it changes with
/// every transaction.
const MEMPOOL_EVERY_MS: u64 = 500;

impl PerfHub {
    /// A hub for blocks of these byte limits; see [`PerfHub::with_ex_units`]
    /// for the script limits.
    pub fn new(body_bytes: u64, extension_bytes: u64) -> Self {
        let (batches, _) = broadcast::channel(CHANNEL_CAPACITY);
        Self {
            state: Mutex::new(State::default()),
            raw: Mutex::new(HashMap::new()),
            batches,
            limits: PerfEvent::Limits {
                body_bytes,
                extension_bytes,
                body_mem: 0,
                body_steps: 0,
                extension_mem: 0,
                extension_steps: 0,
            },
        }
    }

    /// The script memory and CPU-step limits of a block's body and of its
    /// extension.
    pub fn with_ex_units(
        mut self,
        body_mem: u64,
        body_steps: u64,
        extension_mem: u64,
        extension_steps: u64,
    ) -> Self {
        if let PerfEvent::Limits {
            body_mem: bm,
            body_steps: bs,
            extension_mem: em,
            extension_steps: es,
            ..
        } = &mut self.limits
        {
            (*bm, *bs, *em, *es) = (body_mem, body_steps, extension_mem, extension_steps);
        }
        self
    }

    /// The mempool now holds `txs`: each transaction with its weight
    /// ([`weight_of`]). Those not known to create Sundae orders are sent as
    /// a count and the quantiles of their weights, at most every
    /// [`MEMPOOL_EVERY_MS`]; a count held back goes out with the next block.
    pub fn mempool_size(&self, txs: &[(Hash<32>, u16)]) {
        let now = now_ms();
        let mut state = self.state.lock().unwrap();
        let others: Vec<u16> =
            txs.iter().filter(|(id, _)| !state.pending.contains_key(id)).map(|(_, w)| *w).collect();
        let count = others.len() as u64;
        if state.mempool.as_ref().is_some_and(|(sent, _, _)| *sent == count) {
            state.mempool_unsent = None;
            return;
        }
        let weights = quantiles(others, WEIGHT_QUANTILES);
        if state.mempool.as_ref().is_some_and(|(_, at, _)| now < at + MEMPOOL_EVERY_MS) {
            state.mempool_unsent = Some((count, weights));
            return;
        }
        state.mempool = Some((count, now, weights.clone()));
        state.mempool_unsent = None;
        self.publish(
            &mut state,
            vec![PerfEvent::Mempool {
                count,
                weights,
                at: now,
            }],
        );
    }

    /// The mempool's last snapshot holds `txs`, each with its encoding.
    pub fn mempool_txs(&self, txs: HashMap<Hash<32>, Bytes>) {
        *self.raw.lock().unwrap() = txs;
    }

    /// The encoding of a transaction in the mempool's last snapshot, as the
    /// node holds it: the form a node or Dolos takes on submission. A wallet
    /// that hands it to its own submission service can spend the
    /// transaction's outputs before a block holds it (a faucet's send, say).
    pub fn mempool_raw(&self, tx: &Hash<32>) -> Option<Bytes> {
        self.raw.lock().unwrap().get(tx).cloned()
    }

    /// Send a batch, and keep its order events. Runs under the state lock,
    /// so a subscriber's snapshot and its stream neither overlap nor leave
    /// a gap.
    fn publish(&self, state: &mut State, events: Vec<PerfEvent>) {
        if events.is_empty() {
            return;
        }
        let mut batch = Vec::with_capacity(events.len());
        for event in &events {
            let json = serde_json::to_string(event).expect("events serialize");
            if !matches!(
                event,
                PerfEvent::Block { .. } | PerfEvent::Mempool { .. } | PerfEvent::Limits { .. }
            ) {
                state.history.push_back(Arc::from(json.as_str()));
            }
            batch.push(json);
        }
        while state.history.len() > MAX_HISTORY {
            state.history.pop_front();
        }
        // No subscriber is not an error.
        let _ = self.batches.send(Arc::from(format!("[{}]", batch.join(","))));
    }

    /// The mempool holds a transaction that creates orders. `raw` is its
    /// encoding, for its extension key.
    pub fn mempool_tx(&self, tx: Hash<32>, raw: &[u8], orders: &[OrderSummary]) {
        if orders.is_empty() {
            return;
        }
        let now = now_ms();
        let key = extension_key(raw);
        let mut state = self.state.lock().unwrap();
        if state.pending.contains_key(&tx) {
            return;
        }
        let mut out = Vec::new();
        for order in orders {
            state.seen(order, now, &mut out);
        }
        let ids: Vec<String> = orders.iter().map(|o| o.id.clone()).collect();
        // Already in a fetched extension: the mempool saw it late.
        let proposer = state
            .extensions
            .iter()
            .rev()
            .find(|(_, keys)| keys.contains(&key))
            .map(|(height, _)| *height);
        if let Some(height) = proposer {
            let at = state.block_at_height(height).map_or(now, |b| b.time);
            for id in &ids {
                out.push(PerfEvent::OrderProposed {
                    id: id.clone(),
                    height,
                    at,
                });
            }
        }
        state.pending.insert(
            tx,
            Pending {
                orders: ids,
                key: Some(key),
            },
        );
        state.by_key.insert(key, tx);
        self.publish(&mut state, out);
    }

    /// A block, read whole.
    pub fn block(&self, obs: BlockObservation) {
        let mut state = self.state.lock().unwrap();
        let mut out = Vec::new();

        // A rollback: the new block replaces those at its height and above.
        while state.blocks.back().is_some_and(|b| b.height >= obs.height) {
            state.blocks.pop_back();
        }

        let certified = obs.endorsed.len() as u64;
        // The block before proposed what this one certifies: its count and
        // measure are now known exactly, whatever the fetcher gave.
        if certified > 0
            && let Some(parent) = state.blocks.back_mut()
            && parent.height + 1 == obs.height
        {
            let bytes = obs.endorsed.iter().map(|tx| tx.bytes).sum();
            let mem = obs.endorsed.iter().map(|tx| tx.mem).sum();
            let steps = obs.endorsed.iter().map(|tx| tx.steps).sum();
            let mut changed = false;
            if parent.proposed_tx_count == 0 {
                parent.proposed_tx_count = certified;
                changed = true;
            }
            if parent.proposed_bytes != Some(bytes)
                || parent.proposed_mem != Some(mem)
                || parent.proposed_steps != Some(steps)
                || parent.proposed_unread != 0
            {
                parent.proposed_bytes = Some(bytes);
                parent.proposed_mem = Some(mem);
                parent.proposed_steps = Some(steps);
                parent.proposed_unread = 0;
                changed = true;
            }
            let parent_height = parent.height;
            if changed {
                out.push(PerfEvent::Block {
                    block: parent.clone(),
                });
            }
            state.measures.remove(&parent_height);
        }

        let block = PerfBlock {
            height: obs.height,
            hash: hex::encode(obs.hash),
            slot: obs.slot,
            time: obs.time,
            tx_count: obs.body.len() as u64 + certified,
            bytes: obs.body.iter().chain(&obs.endorsed).map(|tx| tx.bytes).sum(),
            mem: obs.body.iter().chain(&obs.endorsed).map(|tx| tx.mem).sum(),
            steps: obs.body.iter().chain(&obs.endorsed).map(|tx| tx.steps).sum(),
            body_bytes: obs.body.iter().map(|tx| tx.bytes).sum(),
            body_mem: obs.body.iter().map(|tx| tx.mem).sum(),
            body_steps: obs.body.iter().map(|tx| tx.steps).sum(),
            fees: obs.body.iter().chain(&obs.endorsed).map(|tx| tx.fee).sum(),
            body_tx_count: obs.body.len() as u64,
            certified_tx_count: certified,
            proposes: obs.proposes.is_some(),
            proposed_tx_count: 0,
            proposed_bytes: None,
            proposed_mem: None,
            proposed_steps: None,
            proposed_unread: 0,
        };
        state.blocks.push_back(block.clone());
        while state.blocks.len() > MAX_BLOCKS {
            state.blocks.pop_front();
        }
        out.push(PerfEvent::Block { block });

        // The ledger applies the certified extension first, then the body.
        for (txs, by) in [
            (&obs.endorsed, SealedBy::Certificate),
            (&obs.body, SealedBy::Body),
        ] {
            for tx in txs {
                let ids = match state.take_pending(&tx.id) {
                    Some(ids) => ids,
                    None if tx.orders.is_empty() => continue,
                    // Missed in the mempool: seen first here.
                    None => {
                        for order in &tx.orders {
                            state.seen(order, obs.time, &mut out);
                        }
                        tx.orders.iter().map(|o| o.id.clone()).collect()
                    }
                };
                for id in ids {
                    out.push(PerfEvent::OrderSealed {
                        id,
                        height: obs.height,
                        at: obs.time,
                        by,
                    });
                }
            }
        }

        if let Some(hash) = obs.proposes {
            state.proposed.insert(hash, obs.height);
            if let Some(at) = state.early.iter().position(|(early, _)| *early == hash)
                && let Some((_, entries)) = state.early.remove(at)
            {
                Self::apply_extension(&mut state, obs.height, hash, entries, &mut out);
            }
        }
        let oldest = obs.height.saturating_sub(KEPT_EXTENSIONS as u64);
        state.proposed.retain(|_, height| *height > oldest);
        state.extensions.retain(|height, _| *height > oldest);
        state.measures.retain(|height, _| *height > oldest);

        // Scoops and cancellations that came before their block.
        let (ready, rest): (VecDeque<_>, VecDeque<_>) =
            std::mem::take(&mut state.waiting).into_iter().partition(|(slot, _)| *slot <= obs.slot);
        state.waiting = rest;
        for (slot, event) in ready {
            match state.block_at_slot(slot).cloned() {
                Some(block) => state.spend(&event, &block, &mut out),
                None => debug!(
                    slot,
                    "performance: no block at the slot of an indexer event"
                ),
            }
        }

        if let Some((count, weights)) = state.mempool_unsent.take() {
            let now = now_ms();
            state.mempool = Some((count, now, weights.clone()));
            out.push(PerfEvent::Mempool {
                count,
                weights,
                at: now,
            });
        }

        self.publish(&mut state, out);
    }

    /// The fetcher read the body of an extension: each transaction's key
    /// and size. Returns the places of the transactions to ask the peer for,
    /// if any: see [`PerfHub::extension_txs`].
    pub fn extension(&self, hash: Hash<32>, entries: Vec<(Hash<32>, u32)>) -> Vec<usize> {
        let mut state = self.state.lock().unwrap();
        let Some(&height) = state.proposed.get(&hash) else {
            state.early.push_back((hash, entries));
            while state.early.len() > MAX_EARLY {
                state.early.pop_front();
            }
            return Vec::new();
        };
        let mut out = Vec::new();
        Self::apply_extension(&mut state, height, hash, entries, &mut out);
        let ask = state.asks_for(&hash);
        self.publish(&mut state, out);
        ask
    }

    /// Whether the mempool transaction `id` is still to be measured.
    pub fn needs_units(&self, id: &Hash<32>) -> bool {
        !self.state.lock().unwrap().units_read.contains(id)
    }

    /// The mempool's transactions not measured before: each one's id,
    /// extension key, script memory and steps.
    pub fn add_units(&self, txs: Vec<(Hash<32>, Hash<32>, u64, u64)>) {
        if txs.is_empty() {
            return;
        }
        let mut state = self.state.lock().unwrap();
        for (id, key, mem, steps) in txs {
            state.note_units(id, key, mem, steps);
        }
        let mut out = Vec::new();
        state.measure(&mut out);
        self.publish(&mut state, out);
    }

    /// The peer offers the transactions of extension `hash`. Returns the
    /// places of those to ask it for, if any.
    pub fn txs_offered(&self, hash: Hash<32>) -> Vec<usize> {
        let mut state = self.state.lock().unwrap();
        if !state.offered.contains(&hash) {
            state.offered.push_back(hash);
            while state.offered.len() > MAX_OFFERED {
                state.offered.pop_front();
            }
        }
        state.asks_for(&hash)
    }

    /// The peer sent the transactions asked of extension `hash`, in the
    /// order asked, each in its block form.
    pub fn extension_txs(&self, hash: Hash<32>, raws: Vec<Vec<u8>>) {
        let mut state = self.state.lock().unwrap();
        let Some(measure) = state.measures.values_mut().find(|m| m.hash == hash) else {
            return;
        };
        let asked = std::mem::take(&mut measure.asked);
        if asked.len() != raws.len() {
            warn!(
                asked = asked.len(),
                sent = raws.len(),
                "performance: the peer sent other transactions than asked"
            );
        }
        for (key, raw) in asked.into_iter().zip(raws) {
            let decoded = MultiEraTx::decode_for_era(Era::Dijkstra, &raw)
                .or_else(|_| MultiEraTx::decode_for_era(Era::Conway, &raw));
            match decoded {
                Ok(tx) => {
                    let (mem, steps) = ex_units_of(&tx);
                    state.note_units(tx.hash(), key, mem, steps);
                }
                Err(e) => debug!("performance: undecodable extension transaction: {e}"),
            }
        }
        let mut out = Vec::new();
        state.measure(&mut out);
        self.publish(&mut state, out);
    }

    /// The block at `height` proposes these transactions: its count, its
    /// measure as far as the feed knows, and the orders among them.
    fn apply_extension(
        state: &mut State,
        height: u64,
        hash: Hash<32>,
        entries: Vec<(Hash<32>, u32)>,
        out: &mut Vec<PerfEvent>,
    ) {
        let bytes: u64 = entries.iter().map(|(_, size)| u64::from(*size)).sum();
        let (mut mem, mut steps) = (0u64, 0u64);
        let mut unread = Vec::new();
        for (at, (key, _)) in entries.iter().enumerate() {
            match state.units.get(key) {
                Some((m, s)) => {
                    mem += m;
                    steps += s;
                }
                None => unread.push((at, *key)),
            }
        }
        // A block that certified it already gave the exact measure.
        let certified =
            state.blocks.iter().any(|b| b.height == height + 1 && b.certified_tx_count > 0);
        let keys: Vec<Hash<32>> = entries.into_iter().map(|(key, _)| key).collect();
        let Some(block) = state.blocks.iter_mut().rev().find(|b| b.height == height) else {
            return;
        };
        let at = block.time;
        let mut changed = false;
        if block.proposed_tx_count != keys.len() as u64 {
            block.proposed_tx_count = keys.len() as u64;
            changed = true;
        }
        if !certified {
            block.proposed_bytes = Some(bytes);
            block.proposed_mem = Some(mem);
            block.proposed_steps = Some(steps);
            block.proposed_unread = unread.len() as u64;
            changed = true;
        }
        if changed {
            out.push(PerfEvent::Block {
                block: block.clone(),
            });
        }
        if !certified && !unread.is_empty() {
            state.measures.insert(
                height,
                Measure {
                    hash,
                    unread,
                    asked: Vec::new(),
                },
            );
        }
        for key in &keys {
            if let Some(tx) = state.by_key.get(key)
                && let Some(pending) = state.pending.get(tx)
            {
                for id in &pending.orders {
                    out.push(PerfEvent::OrderProposed {
                        id: id.clone(),
                        height,
                        at,
                    });
                }
            }
        }
        state.extensions.insert(height, keys.into_iter().collect());
    }

    /// A batch of the indexer's events, at a slot.
    pub fn index_events(&self, slot: u64, events: &[IndexEvent]) {
        let mut state = self.state.lock().unwrap();
        let mut out = Vec::new();
        for event in events {
            if !matches!(
                event,
                IndexEvent::V4OrderScooped { .. } | IndexEvent::V4OrderCancelled { .. }
            ) {
                continue;
            }
            match state.block_at_slot(slot).cloned() {
                Some(block) => state.spend(event, &block, &mut out),
                None => {
                    state.waiting.push_back((slot, event.clone()));
                    while state.waiting.len() > MAX_WAITING {
                        state.waiting.pop_front();
                    }
                }
            }
        }
        self.publish(&mut state, out);
    }

    /// What a new subscriber needs to draw the page (the blocks, then the
    /// order events kept), and the stream from there on.
    pub fn subscribe(&self) -> (String, broadcast::Receiver<Arc<str>>) {
        let state = self.state.lock().unwrap();
        let json = |event: &PerfEvent| serde_json::to_string(event).expect("events serialize");
        let mut parts = vec![json(&self.limits)];
        parts.extend(state.blocks.iter().map(|block| {
            serde_json::to_string(&PerfEvent::Block {
                block: block.clone(),
            })
            .expect("events serialize")
        }));
        parts.extend(state.history.iter().map(|json| json.to_string()));
        if let Some((count, at, weights)) = state.mempool.clone() {
            parts.push(json(&PerfEvent::Mempool { count, weights, at }));
        }
        let receiver = self.batches.subscribe();
        (format!("[{}]", parts.join(",")), receiver)
    }

    /// Stream this feed as server-sent events: one `snapshot`, then a
    /// `batch` per change. A subscriber that falls too far behind is
    /// dropped; its EventSource reconnects and starts again from a snapshot.
    pub fn serve(self: &Arc<Self>, tx: mpsc::Sender<Bytes>) {
        let (snapshot, mut batches) = self.subscribe();
        tokio::spawn(async move {
            let first = format!("event: snapshot\ndata: {snapshot}\n\n");
            if tx.send(Bytes::from(first)).await.is_err() {
                return;
            }
            let mut heartbeat = tokio::time::interval(Duration::from_secs(15));
            heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            heartbeat.tick().await;
            loop {
                let message = tokio::select! {
                    batch = batches.recv() => match batch {
                        Ok(batch) => format!("event: batch\ndata: {batch}\n\n"),
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            debug!(n, "performance subscriber fell behind; dropping it");
                            return;
                        }
                        Err(broadcast::error::RecvError::Closed) => return,
                    },
                    _ = heartbeat.tick() => "event: heartbeat\ndata: {}\n\n".to_string(),
                };
                if tx.send(Bytes::from(message)).await.is_err() {
                    return;
                }
            }
        });
    }
}

/// Feed the indexer's scoops and cancellations to the hub.
pub async fn run_index_feed(
    hub: Arc<PerfHub>,
    mut events: broadcast::Receiver<(u64, Vec<IndexEvent>)>,
) {
    loop {
        match events.recv().await {
            Ok((slot, batch)) => hub.index_events(slot, &batch),
            Err(broadcast::error::RecvError::Lagged(n)) => {
                warn!(n, "performance feed missed indexer events");
            }
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

// ── The block observer ─────────────────────────────────────────────────────

/// A module on acropolis' block topic. The indexer gets each block's
/// transactions as one list; this module gets the block as published, with
/// the certified extension's transactions apart from the body's.
#[derive(Clone)]
pub struct PerfBlockObserver {
    /// `None`: the feed is off, and the module subscribes to nothing.
    feed: Option<(Arc<PerfHub>, Arc<ProtocolWatch>)>,
}

impl PerfBlockObserver {
    pub const NAME: &'static str = "performance-block-observer";

    pub fn new(feed: Option<(Arc<PerfHub>, Arc<ProtocolWatch>)>) -> Self {
        Self { feed }
    }
}

#[async_trait]
impl Module<Message> for PerfBlockObserver {
    fn get_name(&self) -> &'static str {
        Self::NAME
    }

    fn get_description(&self) -> &'static str {
        "Reads each block whole for the performance feed"
    }

    async fn init(
        &self,
        context: Arc<Context<Message>>,
        config: Arc<config::Config>,
    ) -> Result<()> {
        let Some((hub, watch)) = self.feed.clone() else {
            return Ok(());
        };
        let topic = config
            .get_string("subscribe-topic")
            .unwrap_or_else(|_| "cardano.block.proposed".to_string());
        let mut subscription = context.subscribe(&topic).await?;
        context.run(async move {
            loop {
                let Ok((_, message)) = subscription.read().await else {
                    return;
                };
                if let Message::Cardano((info, CardanoMessage::BlockAvailable(raw))) =
                    message.as_ref()
                {
                    match observe_block(info, raw, &watch) {
                        Ok(observation) => hub.block(observation),
                        Err(e) => {
                            warn!(block = info.number, "performance: unreadable block: {e:#}")
                        }
                    }
                }
            }
        });
        Ok(())
    }
}

// ── The extension fetcher ──────────────────────────────────────────────────

/// How often the fetcher lets pallas-network2 act. It asks leios-notify for
/// the next notification on each turn, one at a time, so this paces the
/// offers too: votes come as notifications as well.
const FETCHER_TURN: Duration = Duration::from_millis(100);

/// Fetch the body of each extension a node offers, and give the hub its
/// transaction keys. One connection, kept open; on failure it reconnects,
/// and the extensions offered meanwhile are lost: their orders go from the
/// mempool to sealed with no "proposed" stage.
///
/// Only offered extensions are fetched. An extension the node does not hold
/// (one it did not get in time, or one that lapsed) is never asked for: a
/// request for it is a protocol error, and the node closes the connection.
pub async fn run_extension_fetcher(peer: String, magic: u32, hub: Arc<PerfHub>) {
    use pallas_network2::behavior::initiator::{
        Config as HandshakeConfig, HandshakeBehavior, InitiatorBehavior, InitiatorCommand,
        InitiatorEvent,
    };
    use pallas_network2::interface::TcpInterface;
    use pallas_network2::protocol::leiosfetch::Bitmaps;
    use pallas_network2::protocol::{Point, handshake::n2n::VersionTable, leiosfetch, leiosnotify};
    use pallas_network2::{Manager, PeerId};
    use pallas_primitives::dijkstra::EndorserBlock;

    let Ok(peer_id) = peer.parse::<PeerId>() else {
        warn!(
            peer,
            "performance: bad extension-peer address; no proposed stage"
        );
        return;
    };
    loop {
        let behavior = InitiatorBehavior {
            handshake: HandshakeBehavior::new(HandshakeConfig {
                supported_version: VersionTable::v11_and_above_with_query(magic.into(), false),
            })
            .with_timeout(Duration::from_secs(10)),
            ..Default::default()
        };
        let mut manager = Manager::new(
            TcpInterface::with_connect_timeout(Duration::from_secs(10)),
            behavior,
        );
        manager.execute(InitiatorCommand::IncludePeer(peer_id.clone()));
        info!(peer, "performance: following offered extensions");
        let mut turn = tokio::time::interval(FETCHER_TURN);
        let hash_of = |point: &Point| match point {
            Point::Specific(_, hash) => <[u8; 32]>::try_from(hash.as_slice()).ok().map(Hash::new),
            _ => None,
        };
        let ended = loop {
            tokio::select! {
                _ = turn.tick() => manager.execute(InitiatorCommand::Housekeeping),
                event = manager.poll_next() => match event {
                    Some(InitiatorEvent::EbNotification(
                        _,
                        leiosnotify::Notification::BlockOffer(point, _size),
                    )) => {
                        debug!(?point, "performance: extension offered");
                        manager.execute(InitiatorCommand::FetchEb(peer_id.clone(), point));
                    }
                    // The peer holds the extension's transactions: ask for
                    // those the mempool did not show the feed.
                    Some(InitiatorEvent::EbNotification(
                        _,
                        leiosnotify::Notification::BlockTxsOffer(point),
                    )) => {
                        let Some(hash) = hash_of(&point) else { continue };
                        let ask = hub.txs_offered(hash);
                        if !ask.is_empty() {
                            debug!(count = ask.len(), "performance: asking for extension transactions");
                            manager.execute(InitiatorCommand::FetchEbTxs(
                                peer_id.clone(),
                                point,
                                Bitmaps::from_indices(ask),
                            ));
                        }
                    }
                    Some(InitiatorEvent::EbFetched(
                        _,
                        point,
                        leiosfetch::Response::Block(body),
                    )) => {
                        let Some(hash) = hash_of(&point) else { continue };
                        match pallas_codec::minicbor::decode::<EndorserBlock>(body.raw_bytes()) {
                            Ok(eb) => {
                                let entries = eb.iter().map(|(key, size)| (*key, *size)).collect();
                                let ask = hub.extension(hash, entries);
                                if !ask.is_empty() {
                                    manager.execute(InitiatorCommand::FetchEbTxs(
                                        peer_id.clone(),
                                        point,
                                        Bitmaps::from_indices(ask),
                                    ));
                                }
                            }
                            Err(e) => warn!("performance: undecodable extension: {e}"),
                        }
                    }
                    Some(InitiatorEvent::EbFetched(
                        _,
                        point,
                        leiosfetch::Response::BlockTxs { txs },
                    )) => {
                        let Some(hash) = hash_of(&point) else { continue };
                        hub.extension_txs(hash, txs.iter().map(|tx| tx.raw_bytes().to_vec()).collect());
                    }
                    Some(InitiatorEvent::PeerDisconnected(_, reason)) => break format!("{reason:?}"),
                    _ => {}
                },
            }
        };
        warn!(
            peer,
            ended, "performance: extension peer disconnected; reconnecting"
        );
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(n: u8) -> Hash<32> {
        Hash::new([n; 32])
    }

    fn order(id: &str) -> OrderSummary {
        OrderSummary {
            id: id.to_string(),
            offered: Some(Leg {
                asset_id: "ada.lovelace".into(),
                quantity: "10".into(),
            }),
            minimum: None,
            kind: None,
            weight: 20,
        }
    }

    fn scoop(id: &str) -> OrderSummary {
        OrderSummary {
            id: id.to_string(),
            offered: None,
            minimum: None,
            kind: Some(OrderKind::Scoop),
            weight: 900,
        }
    }

    /// A musashi transaction (dcb91dd9…) in the block form an extension's
    /// key hashes: `[body, witnesses, null, true]`, as dolos serves it.
    const BLOCK_FORM: &str = "84a300d9010281825820a3c2216679b25de0faebf85ba11bab8cdade511dd08a32973927d6e104861864010182825839008bd0f0aaaf6adb1eee5ab2a6eafa3def226a6463d9a264f40edd5b97a82c54a071d3b583ef5b14bc4601a50f0626aded2a96d96b9e2453e91b000000012a05f20082583900c279a3fb3b4e62bbc78e288783b58045d4ae82a18867d8352d02775a121fd22e0b57ac206fefc763f8bfa0771919f5218b40691eea4514d0821b0000000125f15e90a1581cab11a591876ff106379597e9faf3c2f07d2d92194378ee2fa6403fffa14443484f431b00000001cb05e6bb021a00029a41a100d9010281825820ada7452fdc47bae69310c44022a0624b2b835c42a92d9eb0353adb5b363ad2d85840cd3948c2918e294a94760e4bd501aa34f2b897c22c43e2d9b81cb9a2e72a4ba76a9f3f86faa7134a8025752aea2726586f0c16e1bfb1ced0bd9b98037855e007f6f5";

    #[test]
    fn the_hub_serves_a_transaction_while_the_mempool_holds_it() {
        let hub = PerfHub::new(90_112, 12_000_000);
        assert_eq!(hub.mempool_raw(&hash(1)), None);
        hub.mempool_txs(HashMap::from([(hash(1), Bytes::from_static(b"tx1"))]));
        assert_eq!(hub.mempool_raw(&hash(1)).as_deref(), Some(&b"tx1"[..]));
        // The next snapshot no longer holds it.
        hub.mempool_txs(HashMap::from([(hash(2), Bytes::from_static(b"tx2"))]));
        assert_eq!(hub.mempool_raw(&hash(1)), None);
        assert_eq!(hub.mempool_raw(&hash(2)).as_deref(), Some(&b"tx2"[..]));
    }

    #[test]
    fn a_mempool_transaction_is_keyed_by_its_block_form() {
        let block = hex::decode(BLOCK_FORM).unwrap();
        let want = Hasher::<256>::hash(&block);
        let n = block.len();
        assert_eq!(&block[n - 2..], [0xf6, 0xf5], "ends null, true");
        // Conway's form, as a wallet submits it: the flag before the
        // auxiliary data.
        let mut conway = block.clone();
        conway[n - 2] = 0xf5;
        conway[n - 1] = 0xf6;
        assert_eq!(extension_key(&conway), want);
        // The three element mempool form.
        let mut three = block[..n - 1].to_vec();
        three[0] = 0x83;
        assert_eq!(extension_key(&three), want);
        // The block form itself is hashed as is.
        assert_eq!(extension_key(&block), want);
    }

    /// A mempool of `n` transactions, ids 1..=n, each of weight 10·id.
    fn mempool(n: u8) -> Vec<(Hash<32>, u16)> {
        (1..=n).map(|i| (hash(i), 10 * i as u16)).collect()
    }

    fn tx(n: u8, orders: &[&str]) -> ObservedTx {
        ObservedTx {
            id: hash(n),
            orders: orders.iter().map(|id| order(id)).collect(),
            bytes: 300,
            mem: 0,
            steps: 0,
            fee: 170_000,
        }
    }

    fn block(height: u64, body: Vec<ObservedTx>, endorsed: Vec<ObservedTx>) -> BlockObservation {
        BlockObservation {
            height,
            hash: hash(200 + height as u8),
            slot: height * 20,
            time: height * 20_000,
            body,
            endorsed,
            proposes: Some(hash(100 + height as u8)),
        }
    }

    /// Every event the hub sent, in order.
    fn events(receiver: &mut broadcast::Receiver<Arc<str>>) -> Vec<serde_json::Value> {
        let mut all = Vec::new();
        while let Ok(batch) = receiver.try_recv() {
            let parsed: Vec<serde_json::Value> = serde_json::from_str(&batch).unwrap();
            all.extend(parsed);
        }
        all
    }

    fn types(events: &[serde_json::Value]) -> Vec<String> {
        events.iter().map(|e| e["type"].as_str().unwrap().to_string()).collect()
    }

    #[test]
    fn an_order_goes_from_the_mempool_through_a_lapsed_proposal_to_a_certificate() {
        let hub = PerfHub::new(90_112, 0);
        let (_, mut rx) = hub.subscribe();
        let raw = b"order tx".as_slice();
        let key = extension_key(raw);

        hub.mempool_tx(hash(1), raw, &[order("aa#0")]);
        hub.block(block(10, vec![], vec![]));
        hub.extension(hash(110), vec![(key, 300), (hash(50), 300)]);
        // Block 11 comes too soon: it proposes the order again.
        hub.block(block(11, vec![tx(2, &[])], vec![]));
        hub.extension(hash(111), vec![(key, 300)]);
        // Block 12 certifies block 11's extension.
        hub.block(block(12, vec![], vec![tx(1, &["aa#0"])]));

        let all = events(&mut rx);
        assert_eq!(
            types(&all),
            [
                "orderSeen",
                "block",
                "block",
                "orderProposed",
                "block",
                "block",
                "orderProposed",
                "block",
                "block",
                "orderSealed",
            ]
        );
        assert_eq!(all[3]["height"], 10);
        assert_eq!(all[2]["block"]["proposedTxCount"], 2);
        assert_eq!(all[1]["block"]["proposes"], true);
        assert_eq!(all[6]["height"], 11);
        // Block 12 certifies block 11's proposal: its measure is now exact.
        assert_eq!(all[7]["block"]["height"], 11);
        assert!(all[7]["block"].get("proposedUnread").is_none());
        assert_eq!(all[8]["block"]["certifiedTxCount"], 1);
        assert_eq!(all[8]["block"]["txCount"], 1);
        assert_eq!(all[9]["by"], "certificate");
        assert_eq!(all[9]["height"], 12);
        assert!(hub.state.lock().unwrap().pending.is_empty());
        assert!(hub.state.lock().unwrap().by_key.is_empty());
    }

    #[test]
    fn an_order_missed_in_the_mempool_is_seen_where_its_block_seals_it() {
        let hub = PerfHub::new(90_112, 0);
        let (_, mut rx) = hub.subscribe();
        hub.block(block(5, vec![tx(3, &["bb#0", "bb#1"])], vec![]));
        let all = events(&mut rx);
        assert_eq!(
            types(&all),
            [
                "block",
                "orderSeen",
                "orderSeen",
                "orderSealed",
                "orderSealed"
            ]
        );
        assert_eq!(all[1]["at"], 100_000);
        assert_eq!(all[3]["by"], "body");
        assert_eq!(all[1]["offered"]["assetId"], "ada.lovelace");
        assert!(all[1].get("minimum").is_none());
    }

    #[test]
    fn a_certificate_gives_the_proposing_block_its_count() {
        let hub = PerfHub::new(90_112, 0);
        let (_, mut rx) = hub.subscribe();
        hub.block(block(1, vec![], vec![]));
        hub.block(block(2, vec![], vec![tx(4, &[]), tx(5, &[])]));
        let all = events(&mut rx);
        assert_eq!(types(&all), ["block", "block", "block"]);
        assert_eq!(all[1]["block"]["height"], 1);
        assert_eq!(all[1]["block"]["proposedTxCount"], 2);
    }

    #[test]
    fn a_rollback_replaces_the_blocks_from_its_height() {
        let hub = PerfHub::new(90_112, 0);
        hub.block(block(1, vec![], vec![]));
        hub.block(block(2, vec![], vec![]));
        hub.block(block(3, vec![], vec![]));
        hub.block(BlockObservation {
            hash: hash(9),
            ..block(2, vec![], vec![])
        });
        let heights: Vec<u64> = hub.state.lock().unwrap().blocks.iter().map(|b| b.height).collect();
        assert_eq!(heights, [1, 2]);
    }

    #[test]
    fn a_new_subscriber_gets_the_blocks_then_the_order_events() {
        let hub = PerfHub::new(90_112, 0).with_ex_units(72_000_000, 20_000_000_000, 0, 0);
        hub.block(block(1, vec![tx(6, &["cc#0"])], vec![]));
        let (snapshot, _) = hub.subscribe();
        let parsed: Vec<serde_json::Value> = serde_json::from_str(&snapshot).unwrap();
        assert_eq!(
            types(&parsed),
            ["limits", "block", "orderSeen", "orderSealed"]
        );
        assert_eq!(parsed[0]["bodyBytes"], 90_112);
        assert_eq!(parsed[0]["bodyMem"], 72_000_000);
        assert_eq!(parsed[0]["bodySteps"], 20_000_000_000u64);
        assert_eq!(parsed[0]["extensionMem"], 0);
        assert_eq!(parsed[1]["block"]["bytes"], 300);
        assert_eq!(parsed[1]["block"]["fees"], 170_000);
    }

    #[test]
    fn the_mempool_count_leaves_out_sundae_orders_and_is_held_back_under_load() {
        let hub = PerfHub::new(90_112, 0);
        let (_, mut rx) = hub.subscribe();
        hub.mempool_tx(hash(1), b"order", &[order("ee#0")]);
        hub.mempool_size(&mempool(10));
        // Within the interval: held back, then sent with the next block.
        hub.mempool_size(&mempool(12));
        hub.block(BlockObservation {
            proposes: None,
            ..block(1, vec![], vec![])
        });
        let all = events(&mut rx);
        assert_eq!(types(&all), ["orderSeen", "mempool", "block", "mempool"]);
        assert_eq!(all[1]["count"], 9);
        assert_eq!(all[3]["count"], 11);
        // Weights 20..=120 (the order's transaction, weight 10, left out),
        // as 16 quantiles.
        let weights: Vec<u64> =
            all[3]["weights"].as_array().unwrap().iter().map(|w| w.as_u64().unwrap()).collect();
        assert_eq!(weights.len(), WEIGHT_QUANTILES);
        assert_eq!((weights[0], weights[15]), (20, 120));
        assert!(weights.windows(2).all(|w| w[0] <= w[1]));
        let (snapshot, _) = hub.subscribe();
        let parsed: Vec<serde_json::Value> = serde_json::from_str(&snapshot).unwrap();
        assert_eq!(parsed.last().unwrap()["count"], 11);
    }

    #[test]
    fn a_scoop_is_followed_as_an_order_is_and_marked_as_a_scoop() {
        let hub = PerfHub::new(90_112, 0);
        let (_, mut rx) = hub.subscribe();
        hub.mempool_tx(hash(7), b"scoop", &[scoop("77")]);
        // Not counted with the other transactions.
        hub.mempool_size(&[mempool(5), vec![(hash(7), 900)]].concat());
        hub.block(BlockObservation {
            proposes: None,
            ..block(
                1,
                vec![ObservedTx {
                    id: hash(7),
                    orders: vec![scoop("77")],
                    bytes: 900,
                    mem: 4_000_000,
                    steps: 1_500_000_000,
                    fee: 400_000,
                }],
                vec![],
            )
        });
        let all = events(&mut rx);
        assert_eq!(
            types(&all),
            ["orderSeen", "mempool", "block", "orderSealed"]
        );
        assert_eq!(all[0]["kind"], "scoop");
        // The scoop's own transaction is not among the others.
        assert_eq!(all[1]["count"], 5);
        assert_eq!(all[0]["weight"], 900);
        // The block carries the scoop's script units, all in its own body.
        assert_eq!(all[2]["block"]["mem"], 4_000_000);
        assert_eq!(all[2]["block"]["steps"], 1_500_000_000u64);
        assert_eq!(all[2]["block"]["bodyBytes"], 900);
        assert_eq!(all[2]["block"]["bodyMem"], 4_000_000);
        assert_eq!(all[3]["id"], "77");
        // An order's event has no kind.
        hub.mempool_tx(hash(8), b"order", &[order("88#0")]);
        let all = events(&mut rx);
        assert!(all[0].get("kind").is_none());
    }

    #[test]
    fn a_proposal_is_measured_from_its_body_and_the_mempool() {
        let hub = PerfHub::new(90_112, 2_000_000);
        let (_, mut rx) = hub.subscribe();
        // The mempool showed one of the two transactions: 5 M memory, 2 G steps.
        hub.add_units(vec![(hash(1), hash(51), 5_000_000, 2_000_000_000)]);
        hub.block(block(20, vec![], vec![]));
        let ask = hub.extension(hash(120), vec![(hash(51), 1_200), (hash(52), 800)]);
        // The peer has not offered the transactions yet: nothing to ask.
        assert!(ask.is_empty());
        let all = events(&mut rx);
        let proposal = &all.last().unwrap()["block"];
        assert_eq!(proposal["proposedTxCount"], 2);
        assert_eq!(proposal["proposedBytes"], 2_000);
        assert_eq!(proposal["proposedMem"], 5_000_000);
        assert_eq!(proposal["proposedSteps"], 2_000_000_000u64);
        assert_eq!(proposal["proposedUnread"], 1);

        // Offered: the feed asks for the second, at place 1.
        assert_eq!(hub.txs_offered(hash(120)), vec![1]);
        // Asked once only.
        assert!(hub.txs_offered(hash(120)).is_empty());

        // The mempool shows it after all: the measure is exact.
        hub.add_units(vec![(hash(2), hash(52), 1_000_000, 500_000_000)]);
        let all = events(&mut rx);
        let proposal = &all.last().unwrap()["block"];
        assert_eq!(proposal["proposedMem"], 6_000_000);
        assert_eq!(proposal["proposedSteps"], 2_500_000_000u64);
        assert!(proposal.get("proposedUnread").is_none());
    }

    #[test]
    fn a_certificate_sets_the_exact_measure_of_the_proposal() {
        let hub = PerfHub::new(90_112, 2_000_000);
        let (_, mut rx) = hub.subscribe();
        hub.block(block(30, vec![], vec![]));
        hub.extension(hash(130), vec![(hash(61), 300), (hash(62), 300)]);
        let mut sealed = tx(4, &[]);
        sealed.mem = 7;
        sealed.steps = 9;
        hub.block(block(31, vec![], vec![sealed, tx(5, &[])]));
        let all = events(&mut rx);
        let proposal =
            all.iter().rev().find(|e| e["type"] == "block" && e["block"]["height"] == 30).unwrap();
        assert_eq!(proposal["block"]["proposedBytes"], 600);
        assert_eq!(proposal["block"]["proposedMem"], 7);
        assert_eq!(proposal["block"]["proposedSteps"], 9);
        assert!(proposal["block"].get("proposedUnread").is_none());
    }

    #[test]
    fn an_extension_fetched_before_its_block_waits_for_it() {
        let hub = PerfHub::new(90_112, 0);
        let (_, mut rx) = hub.subscribe();
        let raw = b"order tx".as_slice();
        hub.mempool_tx(hash(1), raw, &[order("dd#0")]);
        // Offered and fetched before acropolis publishes block 7.
        hub.extension(hash(107), vec![(extension_key(raw), 300)]);
        hub.block(block(7, vec![], vec![]));
        let all = events(&mut rx);
        assert_eq!(
            types(&all),
            ["orderSeen", "block", "block", "orderProposed"]
        );
        assert_eq!(all[2]["block"]["proposedTxCount"], 1);
        assert_eq!(all[3]["height"], 7);
    }

    /// Against a live musashi node: the keys of an extension's body are the
    /// blake2b-256 of its transactions' bytes, as leios-fetch serves them.
    /// Run with `PERF_PEER=host:3001 cargo test --bin scooper-v2 extension_keys -- --ignored`.
    /// It reads block 28519 of the respun musashi, which proposes an
    /// extension that block 28520 certifies.
    #[tokio::test]
    #[ignore]
    async fn extension_keys_are_the_hashes_of_its_transactions() {
        use pallas_network2::behavior::initiator::{
            Config as HandshakeConfig, HandshakeBehavior, InitiatorBehavior, InitiatorCommand,
            InitiatorEvent,
        };
        use pallas_network2::interface::TcpInterface;
        use pallas_network2::protocol::{Point, handshake::n2n::VersionTable, leiosfetch};
        use pallas_network2::{Manager, PeerId};
        use pallas_primitives::dijkstra::EndorserBlock;
        use pallas_traverse::MultiEraHeader;

        let peer: PeerId = std::env::var("PERF_PEER").unwrap().parse().unwrap();
        let behavior = InitiatorBehavior {
            handshake: HandshakeBehavior::new(HandshakeConfig {
                supported_version: VersionTable::v11_and_above_with_query(164, false),
            }),
            ..Default::default()
        };
        let mut manager = Manager::new(
            TcpInterface::with_connect_timeout(Duration::from_secs(10)),
            behavior,
        );
        manager.execute(InitiatorCommand::IncludePeer(peer.clone()));
        // Block 28518: the next header is 28519's.
        let from = Point::Specific(
            596286,
            hex::decode("9d645283b3f7fe950aeebc6f95ed79ebbe637d5c04eeead64405f7a92783e6b6")
                .unwrap(),
        );
        manager.execute(InitiatorCommand::StartSync(vec![from]));
        let mut turn = tokio::time::interval(Duration::from_millis(100));
        let mut keys: Option<Vec<Hash<32>>> = None;
        let mut eb: Option<Point> = None;
        let deadline = tokio::time::sleep(Duration::from_secs(60));
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                _ = &mut deadline => panic!("timed out; keys {:?}", keys.as_ref().map(Vec::len)),
                _ = turn.tick() => manager.execute(InitiatorCommand::Housekeeping),
                event = manager.poll_next() => match event {
                    Some(InitiatorEvent::IntersectionFound(..) | InitiatorEvent::RollbackReceived(..)) => {
                        manager.execute(InitiatorCommand::ContinueSync(peer.clone()));
                    }
                    Some(InitiatorEvent::BlockHeaderReceived(_, header, _)) if eb.is_none() => {
                        let header = MultiEraHeader::decode(header.variant, None, &header.cbor).unwrap();
                        if header.number() != 28519 {
                            manager.execute(InitiatorCommand::ContinueSync(peer.clone()));
                            continue;
                        }
                        let hash = header.eb_announcement().expect("28519 proposes").eb_hash;
                        let point = Point::Specific(header.slot(), hash.to_vec());
                        eb = Some(point.clone());
                        manager.execute(InitiatorCommand::FetchEb(peer.clone(), point));
                    }
                    Some(InitiatorEvent::EbFetched(_, point, leiosfetch::Response::Block(body))) => {
                        let body: EndorserBlock =
                            pallas_codec::minicbor::decode(body.raw_bytes()).unwrap();
                        let all: Vec<Hash<32>> = body.iter().map(|(key, _)| *key).collect();
                        let count = all.len();
                        keys = Some(all);
                        manager.execute(InitiatorCommand::FetchEbTxs(
                            peer.clone(),
                            point,
                            leiosfetch::Bitmaps::all(count),
                        ));
                    }
                    Some(InitiatorEvent::EbFetched(_, _, leiosfetch::Response::BlockTxs { txs })) => {
                        let keys = keys.expect("the body came first");
                        let hashed: Vec<Hash<32>> =
                            txs.iter().map(|tx| extension_key(tx.raw_bytes())).collect();
                        assert_eq!(keys.len(), 1533);
                        assert_eq!(hashed, keys);
                        // And the scooper can read them as transactions.
                        for tx in &txs {
                            decode_tx(tx.raw_bytes()).unwrap();
                        }
                        return;
                    }
                    Some(InitiatorEvent::PeerDisconnected(_, reason)) => panic!("disconnected: {reason:?}"),
                    _ => {}
                },
            }
        }
    }
}
