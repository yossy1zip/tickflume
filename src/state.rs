use crate::{
    budget::HostRateBudget,
    venues::{
        fast_parse::{write_json_str, ExTs, FastPayload, FastUpdate, GmoTickerExtra},
        BookUpdate, Update,
    },
};
use parking_lot::{Mutex as FastMutex, RwLock};
use serde_json::{json, Value};
pub const TRADES_KEEP: usize = 500;
const CLIENT_QUEUE_CAP: usize = 16384;

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Instant,
};
use tokio::sync::{broadcast, Notify};

#[derive(Clone, Copy, Debug, PartialEq)]
struct Price(f64);
impl Eq for Price {}
impl PartialOrd for Price {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Price {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&o.0)
    }
}

#[derive(Default)]
struct Book {
    bids: BTreeMap<Price, f64>,
    asks: BTreeMap<Price, f64>,
    seq: Option<u64>,
    ready: bool,
    has_frame: bool,
    recv_ts: f64,
    recv_mono_ns: u64,
    ex_ts: ExTs,
}

struct BboEntry {
    owner: Arc<str>,
    bid: Option<(f64, f64)>,
    ask: Option<(f64, f64)>,
    recv_ts: f64,
    recv_mono_ns: u64,
    ex_ts: ExTs,
    gmo_extra: Option<GmoTickerExtra>,
    fallback_data: Option<Value>,
}

impl BboEntry {
    fn to_data_value(&self) -> Value {
        if let Some(ref v) = self.fallback_data {
            return v.clone();
        }
        let bids = match self.bid {
            Some((p, q)) => json!([[p, q]]),
            None => json!([]),
        };
        let asks = match self.ask {
            Some((p, q)) => json!([[p, q]]),
            None => json!([]),
        };
        if let Some(ref g) = self.gmo_extra {
            let status: Value = g
                .status_raw
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or(Value::Null);
            json!({
                "bids": bids,
                "asks": asks,
                "last": g.last,
                "status": status,
                "via": g.via,
            })
        } else {
            json!({"bids": bids, "asks": asks})
        }
    }

    fn to_frame_value(&self, venue: &str, coin: &str) -> Value {
        json!({
            "venue": venue,
            "channel": "bbo",
            "coin": coin,
            "recv_ts": self.recv_ts,
            "recv_mono_ns": self.recv_mono_ns,
            "ex_ts": self.ex_ts.to_value(),
            "data": self.to_data_value(),
        })
    }
}

struct TradeEntry {
    recv_ts: f64,
    recv_mono_ns: u64,
    ex_ts: ExTs,
    raw_json: Option<String>,
    data_val: Option<Value>,
}

impl TradeEntry {
    fn to_frame_value(&self, venue: &str, coin: &str) -> Value {
        let data = if let Some(ref v) = self.data_val {
            v.clone()
        } else if let Some(ref s) = self.raw_json {
            serde_json::from_str(s).unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        json!({
            "venue": venue,
            "channel": "trades",
            "coin": coin,
            "recv_ts": self.recv_ts,
            "recv_mono_ns": self.recv_mono_ns,
            "ex_ts": self.ex_ts.to_value(),
            "data": data,
        })
    }
}

struct Stats {
    venue: String,
    connected: bool,
    reconnect: u64,
    gap: f64,
    down: Option<f64>,
    last_bits: Arc<AtomicU64>,
    subs: usize,
    /// Number of trades filtered out from initial reconnect snapshots.
    snapshot_dropped: u64,
}

impl Stats {
    fn new(venue: String, down: Option<f64>) -> Self {
        Self {
            venue,
            connected: false,
            reconnect: 0,
            gap: 0.0,
            down,
            last_bits: Arc::new(AtomicU64::new(0.0f64.to_bits())),
            subs: 0,
            snapshot_dropped: 0,
        }
    }
    fn last(&self) -> f64 {
        f64::from_bits(self.last_bits.load(Ordering::Relaxed))
    }
}

// --- Topic-routed pre-serialized stream fanout ---

pub(crate) enum StreamItem {
    Text(Arc<str>),
    Lagged(u64),
}

struct ClientQueueState {
    buf: VecDeque<Arc<str>>,
    dropped: u64,
}

pub(crate) struct ClientQueue {
    id: u64,
    state: FastMutex<ClientQueueState>,
    notify: Notify,
}

impl ClientQueue {
    fn new(id: u64) -> Arc<Self> {
        Arc::new(Self {
            id,
            state: FastMutex::new(ClientQueueState {
                buf: VecDeque::with_capacity(64),
                dropped: 0,
            }),
            notify: Notify::new(),
        })
    }

    fn push(&self, msg: Arc<str>) {
        let mut g = self.state.lock();
        if g.buf.len() >= CLIENT_QUEUE_CAP {
            g.buf.pop_front();
            g.dropped += 1;
        }
        let was_empty = g.buf.is_empty() && g.dropped == 0;
        g.buf.push_back(msg);
        drop(g);
        if was_empty {
            self.notify.notify_one();
        } else {
            // Also wake if waiter registered between empty check and push
            self.notify.notify_one();
        }
    }

    pub(crate) async fn recv(&self) -> StreamItem {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut g = self.state.lock();
                if g.dropped > 0 {
                    let d = g.dropped;
                    g.dropped = 0;
                    return StreamItem::Lagged(d);
                }
                if let Some(msg) = g.buf.pop_front() {
                    return StreamItem::Text(msg);
                }
            }
            notified.await;
        }
    }
}

type CoinClients = HashMap<String, Vec<Arc<ClientQueue>>>;
type VenueRoutes = HashMap<String, HashMap<String, CoinClients>>;
type CoinStreamMeta = HashMap<String, (Arc<str>, f64)>;
type VenueStreamKeys = HashMap<String, HashMap<String, CoinStreamMeta>>;

#[derive(Default)]
struct TopicRouter {
    // venue -> channel -> coin -> list of subscribed clients
    routes: VenueRoutes,
    // client_id -> subscribed keys for O(k) cleanup on resubscribe/disconnect
    client_keys: HashMap<u64, Vec<(String, String, String)>>,
    next_id: u64,
}

enum MatchedClients {
    One(Arc<ClientQueue>),
    Two(Arc<ClientQueue>, Arc<ClientQueue>),
    Many(Vec<Arc<ClientQueue>>),
}

impl MatchedClients {
    #[inline]
    fn push_all(self, text: Arc<str>) {
        match self {
            MatchedClients::One(c) => c.push(text),
            MatchedClients::Two(c1, c2) => {
                c1.push(Arc::clone(&text));
                c2.push(text);
            }
            MatchedClients::Many(list) => {
                for c in list {
                    c.push(Arc::clone(&text));
                }
            }
        }
    }
}

impl TopicRouter {
    fn remove_client(&mut self, id: u64) {
        if let Some(keys) = self.client_keys.remove(&id) {
            for (v, ch, coin) in keys {
                if let Some(ch_map) = self.routes.get_mut(&v) {
                    if let Some(coin_map) = ch_map.get_mut(&ch) {
                        if let Some(list) = coin_map.get_mut(&coin) {
                            list.retain(|q| q.id != id);
                            if list.is_empty() {
                                coin_map.remove(&coin);
                            }
                        }
                        if coin_map.is_empty() {
                            ch_map.remove(&ch);
                        }
                    }
                    if ch_map.is_empty() {
                        self.routes.remove(&v);
                    }
                }
            }
        }
    }

    fn set_subscription(
        &mut self,
        queue: &Arc<ClientQueue>,
        venue: &str,
        channels: &[String],
        coins: &[String],
    ) {
        self.remove_client(queue.id);
        let mut keys = Vec::with_capacity(channels.len() * coins.len());
        let mut seen = HashSet::new();
        for ch in channels {
            for coin in coins {
                if !seen.insert((ch.as_str(), coin.as_str())) {
                    continue;
                }
                let list = self
                    .routes
                    .entry(venue.to_string())
                    .or_default()
                    .entry(ch.clone())
                    .or_default()
                    .entry(coin.clone())
                    .or_default();
                list.push(Arc::clone(queue));
                keys.push((venue.to_string(), ch.clone(), coin.clone()));
            }
        }
        self.client_keys.insert(queue.id, keys);
    }

    fn matching(&self, venue: &str, channel: &str, coin: &str) -> Option<MatchedClients> {
        let list = self.routes.get(venue)?.get(channel)?.get(coin)?;
        match list.as_slice() {
            [] => None,
            [c] => Some(MatchedClients::One(Arc::clone(c))),
            [c1, c2] => Some(MatchedClients::Two(Arc::clone(c1), Arc::clone(c2))),
            _ => Some(MatchedClients::Many(list.clone())),
        }
    }
}

pub(crate) struct StreamClientGuard {
    state: Arc<HubState>,
    pub(crate) queue: Arc<ClientQueue>,
    // Keep legacy_rx alive inside guard or server; drop order matters:
    // decrement stream_clients BEFORE dropping legacy_rx!
}

impl StreamClientGuard {
    pub(crate) fn update_subscription(&self, venue: &str, channels: &[String], coins: &[String]) {
        let mut r = self.state.router.write();
        r.set_subscription(&self.queue, venue, channels, coins);
        self.state
            .routed_count
            .store(r.client_keys.len(), Ordering::Release);
    }
}

impl Drop for StreamClientGuard {
    fn drop(&mut self) {
        {
            let mut r = self.state.router.write();
            r.remove_client(self.queue.id);
            self.state
                .routed_count
                .store(r.client_keys.len(), Ordering::Release);
        }
        self.state.stream_clients.fetch_sub(1, Ordering::AcqRel);
    }
}

// --- Direct JSON frame serializers (byte-identical alphabetical keys to serde_json::Value) ---

fn write_frame_prefix(out: &mut Vec<u8>, channel: &str, coin: &str) {
    out.extend_from_slice(b"{\"channel\":");
    write_json_str(out, channel);
    out.extend_from_slice(b",\"coin\":");
    write_json_str(out, coin);
    out.extend_from_slice(b",\"data\":");
}

fn write_frame_suffix(out: &mut Vec<u8>, ex_ts: &ExTs, mono: u64, ts: f64, venue: &str) {
    out.extend_from_slice(b",\"ex_ts\":");
    ex_ts.write_json(out);
    out.extend_from_slice(b",\"recv_mono_ns\":");
    let mut ib = itoa::Buffer::new();
    out.extend_from_slice(ib.format(mono).as_bytes());
    out.extend_from_slice(b",\"recv_ts\":");
    let mut rb = ryu::Buffer::new();
    out.extend_from_slice(rb.format_finite(ts).as_bytes());
    out.extend_from_slice(b",\"venue\":");
    write_json_str(out, venue);
    out.push(b'}');
}

fn serialize_book_frame(
    venue: &str,
    channel: &str,
    coin: &str,
    b: &Book,
    ex_ts: &ExTs,
    ts: f64,
    mono: u64,
) -> Arc<str> {
    let est = 128 + (b.bids.len() + b.asks.len()) * 24;
    let mut out = Vec::with_capacity(est);
    let mut rb = ryu::Buffer::new();
    write_frame_prefix(&mut out, channel, coin);
    out.extend_from_slice(b"{\"asks\":[");
    for (idx, (p, q)) in b.asks.iter().enumerate() {
        if idx > 0 {
            out.push(b',');
        }
        out.push(b'[');
        out.extend_from_slice(rb.format_finite(p.0).as_bytes());
        out.push(b',');
        out.extend_from_slice(rb.format_finite(*q).as_bytes());
        out.push(b']');
    }
    out.extend_from_slice(b"],\"bids\":[");
    for (idx, (p, q)) in b.bids.iter().rev().enumerate() {
        if idx > 0 {
            out.push(b',');
        }
        out.push(b'[');
        out.extend_from_slice(rb.format_finite(p.0).as_bytes());
        out.push(b',');
        out.extend_from_slice(rb.format_finite(*q).as_bytes());
        out.push(b']');
    }
    out.push(b']');
    if venue == "gmo" {
        out.extend_from_slice(b",\"timestamp\":");
        ex_ts.write_json(&mut out);
    }
    out.push(b'}');
    write_frame_suffix(&mut out, ex_ts, mono, ts, venue);
    Arc::from(unsafe { String::from_utf8_unchecked(out) })
}

fn serialize_bbo_frame(
    venue: &str,
    coin: &str,
    bid: Option<(f64, f64)>,
    ask: Option<(f64, f64)>,
    gmo_extra: Option<&GmoTickerExtra>,
    ex_ts: &ExTs,
    clock: (f64, u64),
) -> Arc<str> {
    let (ts, mono) = clock;
    let mut out = Vec::with_capacity(192);
    let mut rb = ryu::Buffer::new();
    write_frame_prefix(&mut out, "bbo", coin);
    out.extend_from_slice(b"{\"asks\":");
    if let Some((p, q)) = ask {
        out.extend_from_slice(b"[[");
        out.extend_from_slice(rb.format_finite(p).as_bytes());
        out.push(b',');
        out.extend_from_slice(rb.format_finite(q).as_bytes());
        out.extend_from_slice(b"]]");
    } else {
        out.extend_from_slice(b"[]");
    }
    out.extend_from_slice(b",\"bids\":");
    if let Some((p, q)) = bid {
        out.extend_from_slice(b"[[");
        out.extend_from_slice(rb.format_finite(p).as_bytes());
        out.push(b',');
        out.extend_from_slice(rb.format_finite(q).as_bytes());
        out.extend_from_slice(b"]]");
    } else {
        out.extend_from_slice(b"[]");
    }
    if let Some(g) = gmo_extra {
        out.extend_from_slice(b",\"last\":");
        if let Some(l) = g.last {
            out.extend_from_slice(rb.format_finite(l).as_bytes());
        } else {
            out.extend_from_slice(b"null");
        }
        out.extend_from_slice(b",\"status\":");
        if let Some(ref st) = g.status_raw {
            out.extend_from_slice(st.as_bytes());
        } else {
            out.extend_from_slice(b"null");
        }
        out.extend_from_slice(b",\"via\":");
        write_json_str(&mut out, &g.via);
    }
    out.push(b'}');
    write_frame_suffix(&mut out, ex_ts, mono, ts, venue);
    Arc::from(unsafe { String::from_utf8_unchecked(out) })
}

fn serialize_raw_data_frame(
    venue: &str,
    channel: &str,
    coin: &str,
    raw_data_json: &str,
    ex_ts: &ExTs,
    ts: f64,
    mono: u64,
) -> Arc<str> {
    let mut out = Vec::with_capacity(raw_data_json.len() + 128);
    write_frame_prefix(&mut out, channel, coin);
    out.extend_from_slice(raw_data_json.as_bytes());
    write_frame_suffix(&mut out, ex_ts, mono, ts, venue);
    Arc::from(unsafe { String::from_utf8_unchecked(out) })
}

fn serialize_value_data_frame(
    venue: &str,
    channel: &str,
    coin: &str,
    data: &Value,
    ex_ts: &ExTs,
    ts: f64,
    mono: u64,
) -> Arc<str> {
    let mut out = Vec::with_capacity(256);
    write_frame_prefix(&mut out, channel, coin);
    let _ = serde_json::to_writer(&mut out, data);
    write_frame_suffix(&mut out, ex_ts, mono, ts, venue);
    Arc::from(unsafe { String::from_utf8_unchecked(out) })
}

// --- HubState ---

pub struct HubState {
    pub user: String,
    pub info_url: String,
    pub budget: Mutex<HostRateBudget>,
    // Share immutable frames via Arc instead of deep-cloning Value per subscriber.
    pub events: broadcast::Sender<Arc<Value>>,
    pub rest_lock: tokio::sync::Mutex<()>,
    pub http: reqwest::Client,
    start: Instant,
    last_ts_bits: AtomicU64,
    stream_clients: AtomicUsize,
    routed_count: AtomicUsize,
    router: RwLock<TopicRouter>,
    inner: FastMutex<Inner>,
}

#[derive(Default)]
struct Inner {
    stats: HashMap<String, Stats>,
    // Nested venue -> coin maps for zero-allocation steady-state lookups
    bbos: HashMap<String, HashMap<String, BboEntry>>,
    books: HashMap<String, HashMap<String, Book>>,
    trades: HashMap<String, HashMap<String, VecDeque<TradeEntry>>>,
    entries: HashMap<(String, String), Value>,
    rest: HashMap<String, (f64, Value)>,
    fills: Vec<Value>,
    fill_keys: HashSet<(String, String)>,
    fill_start: Option<u64>,
    orders: VecDeque<(String, Value)>,
    // venue -> channel -> coin -> (owner, last_ts)
    stream_keys: VenueStreamKeys,
    // venue -> coin -> owner
    book_owner: HashMap<String, HashMap<String, Arc<str>>>,
    trade_owner: HashMap<String, HashMap<String, Arc<str>>>,
    /// Latest forwarded trade watermark per Hyperliquid coin (exchange time ms and tids at that ms),
    /// preserved across reconnects to filter out replayed trade snapshots.
    trade_mark: HashMap<String, HashMap<String, (i64, Vec<u64>)>>,
    /// Coins whose change-only subscription (e.g. GMO ticker) has been sent on a given connection.
    sub_owner: HashMap<String, HashMap<String, Arc<str>>>,
    /// Interned connection id strings so owners share a single Arc<str>
    conn_ids: HashMap<String, Arc<str>>,
}

impl Inner {
    fn intern_id(&mut self, id: &str) -> Arc<str> {
        if let Some(a) = self.conn_ids.get(id) {
            return Arc::clone(a);
        }
        let a: Arc<str> = Arc::from(id);
        self.conn_ids.insert(id.to_string(), Arc::clone(&a));
        a
    }

    fn update_stream_key(
        &mut self,
        venue: &str,
        channel: &str,
        coin: &str,
        owner: &Arc<str>,
        ts: f64,
    ) {
        if let Some(ch_map) = self.stream_keys.get_mut(venue) {
            if let Some(coin_map) = ch_map.get_mut(channel) {
                if let Some(entry) = coin_map.get_mut(coin) {
                    if !Arc::ptr_eq(&entry.0, owner) {
                        entry.0 = Arc::clone(owner);
                    }
                    entry.1 = ts;
                    return;
                }
                coin_map.insert(coin.to_string(), (Arc::clone(owner), ts));
                return;
            }
            let mut coin_map = HashMap::new();
            coin_map.insert(coin.to_string(), (Arc::clone(owner), ts));
            ch_map.insert(channel.to_string(), coin_map);
            return;
        }
        let mut coin_map = HashMap::new();
        coin_map.insert(coin.to_string(), (Arc::clone(owner), ts));
        let mut ch_map = HashMap::new();
        ch_map.insert(channel.to_string(), coin_map);
        self.stream_keys.insert(venue.to_string(), ch_map);
    }

    fn set_owner(
        map: &mut HashMap<String, HashMap<String, Arc<str>>>,
        venue: &str,
        coin: &str,
        owner: &Arc<str>,
    ) {
        if let Some(cm) = map.get_mut(venue) {
            if let Some(cur) = cm.get_mut(coin) {
                if !Arc::ptr_eq(cur, owner) {
                    *cur = Arc::clone(owner);
                }
                return;
            }
            cm.insert(coin.to_string(), Arc::clone(owner));
            return;
        }
        let mut cm = HashMap::new();
        cm.insert(coin.to_string(), Arc::clone(owner));
        map.insert(venue.to_string(), cm);
    }
}

fn apply_book_delta(
    venue: &str,
    coin: &str,
    b: &mut Book,
    delta: &BookUpdate,
    ex_ts: &ExTs,
    ts: f64,
    mono: u64,
) -> Result<bool, &'static str> {
    // Returns Ok(false) if skipped (GMO duplicate/old or duplicate seq), Ok(true) if updated
    if venue == "gmo" && delta.snapshot && b.ready {
        if let (Some(new), Some(old)) = (ex_ts.as_str(), b.ex_ts.as_str()) {
            if new.len() == old.len() && new <= old {
                return Ok(false);
            }
        }
    }
    if delta.snapshot {
        b.bids.clear();
        b.asks.clear();
        b.ready = true;
    } else {
        if !b.ready {
            // bitFlyer delivers `lightning_board_<P>` diffs asynchronously alongside periodic
            // `lightning_board_snapshot_<P>` snapshots on the same socket; ignore early diffs
            // until the first snapshot arrives instead of forcing a reconnect.
            if venue == "bitflyer" {
                return Ok(false);
            }
            return Err("snapshot required");
        }
        if let (Some(seq), Some(last)) = (delta.seq, b.seq) {
            if seq < last || (seq == last && !(venue == "binance_fut" && !b.has_frame)) {
                return Ok(false);
            }
        }
        if let Some(last) = b.seq {
            // For Binance's first frame after a REST snapshot, verify the diff range bridges `lastUpdateId`.
            let mismatch = if let Some(first) = delta.first {
                if venue == "binance_fut" && !b.has_frame {
                    first > last || delta.seq.is_none_or(|s| s < last)
                } else if let Some(prev) = delta.previous {
                    prev != last
                } else {
                    first > last + 1
                }
            } else {
                delta.previous != Some(last)
            };
            if mismatch {
                eprintln!(
                    "tickflume {venue} {coin} sequence gap first={:?} previous={:?} seq={:?} last={last} initial={}",
                    delta.first, delta.previous, delta.seq, !b.has_frame
                );
                b.ready = false;
                return Err("sequence gap");
            }
        }
    }
    for (side, rows) in [(&mut b.bids, &delta.bids), (&mut b.asks, &delta.asks)] {
        for &(p, q) in rows {
            if q == 0. {
                side.remove(&Price(p));
            } else {
                side.insert(Price(p), q);
            }
        }
    }
    for (side, rows) in [
        (&mut b.bids, &delta.bid_deltas),
        (&mut b.asks, &delta.ask_deltas),
    ] {
        for &(p, change) in rows {
            let q = side.get(&Price(p)).copied().unwrap_or(0.) + change;
            if q <= 0. {
                side.remove(&Price(p));
            } else {
                side.insert(Price(p), q);
            }
        }
    }
    b.seq = delta.seq;
    b.has_frame = true;
    b.recv_ts = ts;
    b.recv_mono_ns = mono;
    b.ex_ts = ex_ts.clone();
    Ok(true)
}

fn book_to_frame_value(venue: &str, coin: &str, b: &Book, depth: Option<usize>) -> Value {
    let bids: Vec<Value> = match depth {
        Some(d) => b
            .bids
            .iter()
            .rev()
            .take(d)
            .map(|(p, q)| json!([p.0, q]))
            .collect(),
        None => b.bids.iter().rev().map(|(p, q)| json!([p.0, q])).collect(),
    };
    let asks: Vec<Value> = match depth {
        Some(d) => b
            .asks
            .iter()
            .take(d)
            .map(|(p, q)| json!([p.0, q]))
            .collect(),
        None => b.asks.iter().map(|(p, q)| json!([p.0, q])).collect(),
    };
    let mut data = json!({"bids": bids, "asks": asks});
    if venue == "gmo" {
        data["timestamp"] = b.ex_ts.to_value();
    }
    json!({
        "venue": venue,
        "channel": "l2Book",
        "coin": coin,
        "recv_ts": b.recv_ts,
        "recv_mono_ns": b.recv_mono_ns,
        "ex_ts": b.ex_ts.to_value(),
        "data": data,
    })
}

impl HubState {
    pub fn new(user: Option<String>, info_url: String) -> Arc<Self> {
        // Large enough to absorb top-of-hour l2Book bursts without dropping slow local subscribers.
        let (events, _) = broadcast::channel(16384);
        Arc::new(Self {
            user: user.unwrap_or_default().to_lowercase(),
            info_url,
            budget: Mutex::new(HostRateBudget::default()),
            events,
            rest_lock: tokio::sync::Mutex::new(()),
            http: reqwest::Client::builder()
                .no_proxy()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap(),
            start: Instant::now(),
            last_ts_bits: AtomicU64::new(0.0f64.to_bits()),
            stream_clients: AtomicUsize::new(0),
            routed_count: AtomicUsize::new(0),
            router: RwLock::new(TopicRouter::default()),
            inner: FastMutex::new(Inner::default()),
        })
    }

    pub(crate) fn register_stream_client(
        self: &Arc<Self>,
    ) -> (broadcast::Receiver<Arc<Value>>, StreamClientGuard) {
        // Subscribe to legacy broadcast BEFORE incrementing stream_clients so receiver_count >= stream_clients always holds.
        let legacy_rx = self.events.subscribe();
        self.stream_clients.fetch_add(1, Ordering::AcqRel);
        let id = {
            let mut r = self.router.write();
            r.next_id += 1;
            r.next_id
        };
        let queue = ClientQueue::new(id);
        let guard = StreamClientGuard {
            state: Arc::clone(self),
            queue,
        };
        (legacy_rx, guard)
    }

    #[inline]
    fn need_legacy_broadcast(&self) -> bool {
        self.events.receiver_count() > self.stream_clients.load(Ordering::Acquire)
    }

    /// Lock-free monotonic wallclock + monotonic elapsed ns.
    #[inline]
    pub fn clock(&self) -> (f64, u64) {
        let now = crate::now();
        let mut cur = self.last_ts_bits.load(Ordering::Relaxed);
        let ts = loop {
            let prev = f64::from_bits(cur);
            let next = prev.max(now);
            let next_bits = next.to_bits();
            if next_bits == cur {
                break next;
            }
            match self.last_ts_bits.compare_exchange_weak(
                cur,
                next_bits,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break next,
                Err(actual) => cur = actual,
            }
        };
        (
            ts,
            self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        )
    }

    pub(crate) fn touch_handle(&self, id: &str) -> Option<Arc<AtomicU64>> {
        self.inner
            .lock()
            .stats
            .get(id)
            .map(|s| Arc::clone(&s.last_bits))
    }

    pub fn connected(&self) -> bool {
        let i = self.inner.lock();
        let mut h = i
            .stats
            .values()
            .filter(|s| s.venue == "hyperliquid")
            .peekable();
        h.peek().is_some() && h.all(|s| s.connected)
    }

    pub fn connection(&self, id: &str, venue: &str, connected: bool, subs: usize, now: f64) {
        let mut i = self.inner.lock();
        let _ = i.intern_id(id);
        let s = i
            .stats
            .entry(id.into())
            .or_insert_with(|| Stats::new(venue.into(), Some(now)));
        if connected {
            if let Some(t) = s.down.take() {
                s.gap += (now - t).max(0.);
            }
        } else {
            if s.connected {
                s.reconnect += 1;
            }
            s.down.get_or_insert(now);
        }
        s.connected = connected;
        s.subs = subs;
        // Invalidate only state owned by the disconnected stream; preserve books on other connections.
        if !connected {
            let mut drop_books = Vec::new();
            for (v, cm) in &i.book_owner {
                for (c, owner) in cm {
                    if owner.as_ref() == id {
                        drop_books.push((v.clone(), c.clone()));
                    }
                }
            }
            for (v, c) in drop_books {
                if let Some(cm) = i.books.get_mut(&v) {
                    cm.remove(&c);
                }
                if let Some(cm) = i.book_owner.get_mut(&v) {
                    cm.remove(&c);
                }
            }
            let mut drop_trades = Vec::new();
            for (v, cm) in &i.trade_owner {
                for (c, owner) in cm {
                    if owner.as_ref() == id {
                        drop_trades.push((v.clone(), c.clone()));
                    }
                }
            }
            for (v, c) in drop_trades {
                if let Some(cm) = i.trades.get_mut(&v) {
                    cm.remove(&c);
                }
                if let Some(cm) = i.trade_owner.get_mut(&v) {
                    cm.remove(&c);
                }
            }
            for cm in i.bbos.values_mut() {
                cm.retain(|_, entry| entry.owner.as_ref() != id);
            }
            for cm in i.sub_owner.values_mut() {
                cm.retain(|_, owner| owner.as_ref() != id);
            }
        }
        if venue == "hyperliquid" && !connected {
            i.entries.retain(|_, v| v["source"] != "ws");
            i.fills.clear();
            i.fill_keys.clear();
            i.fill_start = None;
            i.orders.clear();
        }
    }

    pub fn touch(&self, id: &str, now: f64) {
        if let Some(s) = self.inner.lock().stats.get(id) {
            s.last_bits.store(now.to_bits(), Ordering::Relaxed);
        }
    }

    pub fn stats(&self) -> Value {
        let now = crate::now();
        let i = self.inner.lock();
        let mut venues = serde_json::Map::new();
        let mut streams = serde_json::Map::new();
        for (id, s) in &i.stats {
            let last = s.last();
            let gap = s.gap + s.down.map_or(0., |t| (now - t).max(0.));
            let age = if last > 0. {
                json!((now - last).max(0.))
            } else {
                Value::Null
            };
            streams.insert(
                id.clone(),
                json!({"snapshot_trades_dropped_n":s.snapshot_dropped,"reconnect_n":s.reconnect,"gap_s":gap,"last_recv_ts":last,"last_recv_age_s":age,"ws_connected":s.connected,"active_conns":u64::from(s.connected),"active_subs":if s.connected{s.subs}else{0}}),
            );
            let v = venues.entry(s.venue.clone()).or_insert(
                json!({"reconnect_n":0,"gap_s":0.,"last_recv_age_s":null,"ws_connected":true,"active_conns":0,"active_subs":0}),
            );
            v["reconnect_n"] = json!(v["reconnect_n"].as_u64().unwrap() + s.reconnect);
            v["gap_s"] = json!(v["gap_s"].as_f64().unwrap() + gap);
            v["ws_connected"] = json!(v["ws_connected"].as_bool().unwrap() && s.connected);
            v["active_conns"] = json!(v["active_conns"].as_u64().unwrap() + u64::from(s.connected));
            v["active_subs"] = json!(
                v["active_subs"].as_u64().unwrap() + if s.connected { s.subs as u64 } else { 0 }
            );
            if let Some(age) = age.as_f64() {
                v["last_recv_age_s"] = json!(v["last_recv_age_s"].as_f64().unwrap_or(0.).max(age));
            }
        }
        let connections = streams;
        let mut streams = serde_json::Map::new();
        for (venue, ch_map) in &i.stream_keys {
            for (channel, coin_map) in ch_map {
                for (coin, (owner, last)) in coin_map {
                    if let Some(c) = connections.get(owner.as_ref()) {
                        let mut row = c.clone();
                        row["venue"] = json!(venue);
                        row["channel"] = json!(channel);
                        row["coin"] = json!(coin);
                        row["last_recv_ts"] = json!(last);
                        row["last_recv_age_s"] = json!((now - last).max(0.));
                        row["active_subs"] = json!(u64::from(row["ws_connected"] == true));
                        streams.insert(format!("{venue}/{channel}/{coin}"), row);
                    }
                }
            }
        }
        json!({"venues":venues,"streams":streams,"connections":connections,"asof_ts":now,"source":"hub","ws_connected":i.stats.values().any(|s|s.connected)})
    }

    /// Filter out already-forwarded trades (and optionally trades older than `max_age_s`) from
    /// the initial trade snapshot received after a Hyperliquid reconnect. Increments
    /// `snapshot_trades_dropped_n` in the connection's stats.
    pub fn hl_snapshot_trades(
        &self,
        id: &str,
        venue: &str,
        ups: Vec<Update>,
        now_ms: i64,
        max_age_s: Option<f64>,
    ) -> Vec<Update> {
        let max_age_ms = max_age_s.map(|a| (a * 1000.) as i64);
        let mut i = self.inner.lock();
        let n = ups.len();
        let keep: Vec<Update> = ups
            .into_iter()
            .filter(|u| {
                let mark = i
                    .trade_mark
                    .get(venue)
                    .and_then(|cm| cm.get(&u.coin))
                    .map(|(t, tids)| (*t, tids.as_slice()));
                crate::venues::hyperliquid::snapshot_trade_keep(mark, &u.data, now_ms, max_age_ms)
            })
            .collect();
        let dropped = (n - keep.len()) as u64;
        if dropped > 0 {
            if let Some(s) = i.stats.get_mut(id) {
                s.snapshot_dropped += dropped;
            }
        }
        keep
    }

    pub(crate) fn hl_snapshot_trades_fast(
        &self,
        id: &str,
        venue: &str,
        ups: Vec<FastUpdate>,
        now_ms: i64,
        max_age_s: Option<f64>,
    ) -> Vec<FastUpdate> {
        let max_age_ms = max_age_s.map(|a| (a * 1000.) as i64);
        let mut i = self.inner.lock();
        let n = ups.len();
        let keep: Vec<FastUpdate> = ups
            .into_iter()
            .filter(|u| {
                let mark = i
                    .trade_mark
                    .get(venue)
                    .and_then(|cm| cm.get(&u.coin))
                    .map(|(t, tids)| (*t, tids.as_slice()));
                match &u.payload {
                    FastPayload::TradeRaw {
                        hl_time, hl_tid, ..
                    } => crate::venues::hyperliquid::snapshot_trade_keep_parts(
                        mark, *hl_time, *hl_tid, now_ms, max_age_ms,
                    ),
                    FastPayload::Generic(v) => {
                        crate::venues::hyperliquid::snapshot_trade_keep(mark, v, now_ms, max_age_ms)
                    }
                    _ => true,
                }
            })
            .collect();
        let dropped = (n - keep.len()) as u64;
        if dropped > 0 {
            if let Some(s) = i.stats.get_mut(id) {
                s.snapshot_dropped += dropped;
            }
        }
        keep
    }

    /// High-speed zero-Value ingest path used by VenueWsRunner.
    pub(crate) fn apply_fast(
        &self,
        id: &str,
        venue: &str,
        u: FastUpdate,
        ts: f64,
        mono: u64,
    ) -> Result<(), &'static str> {
        let need_legacy = self.need_legacy_broadcast();
        let matched = if !need_legacy && self.routed_count.load(Ordering::Acquire) > 0 {
            self.router.read().matching(venue, &u.channel, &u.coin)
        } else {
            None
        };

        let mut legacy_frame: Option<Value> = None;
        let mut routed_text: Option<Arc<str>> = None;

        {
            let mut i = self.inner.lock();
            let owner = i.intern_id(id);
            i.update_stream_key(venue, &u.channel, &u.coin, &owner, ts);

            match u.payload {
                FastPayload::Book(ref delta) => {
                    let coin_books = if let Some(m) = i.books.get_mut(venue) {
                        m
                    } else {
                        i.books.entry(venue.to_string()).or_default()
                    };
                    let b = if let Some(existing) = coin_books.get_mut(&u.coin) {
                        existing
                    } else {
                        coin_books.entry(u.coin.clone()).or_default()
                    };
                    let updated = apply_book_delta(venue, &u.coin, b, delta, &u.ex_ts, ts, mono)?;
                    if !updated {
                        return Ok(());
                    }
                    if need_legacy {
                        legacy_frame = Some(book_to_frame_value(venue, &u.coin, b, None));
                    } else if matched.is_some() {
                        routed_text = Some(serialize_book_frame(
                            venue, &u.channel, &u.coin, b, &u.ex_ts, ts, mono,
                        ));
                    }
                    Inner::set_owner(&mut i.book_owner, venue, &u.coin, &owner);
                }
                FastPayload::Bbo {
                    bid,
                    ask,
                    ref gmo_extra,
                } => {
                    let coin_bbos = if let Some(m) = i.bbos.get_mut(venue) {
                        m
                    } else {
                        i.bbos.entry(venue.to_string()).or_default()
                    };
                    if let Some(entry) = coin_bbos.get_mut(&u.coin) {
                        if !Arc::ptr_eq(&entry.owner, &owner) {
                            entry.owner = owner;
                        }
                        entry.bid = bid;
                        entry.ask = ask;
                        entry.recv_ts = ts;
                        entry.recv_mono_ns = mono;
                        entry.ex_ts = u.ex_ts.clone();
                        entry.gmo_extra = gmo_extra.clone();
                        entry.fallback_data = None;
                    } else {
                        coin_bbos.insert(
                            u.coin.clone(),
                            BboEntry {
                                owner,
                                bid,
                                ask,
                                recv_ts: ts,
                                recv_mono_ns: mono,
                                ex_ts: u.ex_ts.clone(),
                                gmo_extra: gmo_extra.clone(),
                                fallback_data: None,
                            },
                        );
                    }
                    if need_legacy {
                        let e = i.bbos.get(venue).unwrap().get(&u.coin).unwrap();
                        legacy_frame = Some(e.to_frame_value(venue, &u.coin));
                    }
                }
                FastPayload::TradeRaw {
                    ref raw_json,
                    hl_time,
                    hl_tid,
                } => {
                    if venue == "hyperliquid" {
                        if let (Some(t), Some(tid)) = (hl_time, hl_tid) {
                            let cm = if let Some(m) = i.trade_mark.get_mut(venue) {
                                m
                            } else {
                                i.trade_mark.entry(venue.to_string()).or_default()
                            };
                            if let Some(m) = cm.get_mut(&u.coin) {
                                if t > m.0 {
                                    m.0 = t;
                                    m.1.clear();
                                    m.1.push(tid);
                                } else if t == m.0 && !m.1.contains(&tid) {
                                    m.1.push(tid);
                                }
                            } else {
                                cm.insert(u.coin.clone(), (t, vec![tid]));
                            }
                        }
                    }
                    Inner::set_owner(&mut i.trade_owner, venue, &u.coin, &owner);
                    let entry = TradeEntry {
                        recv_ts: ts,
                        recv_mono_ns: mono,
                        ex_ts: u.ex_ts.clone(),
                        raw_json: Some(raw_json.clone()),
                        data_val: None,
                    };
                    if need_legacy {
                        legacy_frame = Some(entry.to_frame_value(venue, &u.coin));
                    }
                    let cm = if let Some(m) = i.trades.get_mut(venue) {
                        m
                    } else {
                        i.trades.entry(venue.to_string()).or_default()
                    };
                    let q = if let Some(q) = cm.get_mut(&u.coin) {
                        q
                    } else {
                        cm.entry(u.coin.clone()).or_default()
                    };
                    q.push_back(entry);
                    while q.len() > TRADES_KEEP {
                        q.pop_front();
                    }
                }
                FastPayload::Generic(ref data) => {
                    if venue == "hyperliquid" {
                        Self::apply_hl_parts(&mut i, &self.user, &u.channel, &u.coin, data, ts);
                    }
                    if need_legacy {
                        legacy_frame = Some(json!({
                            "venue": venue,
                            "channel": u.channel,
                            "coin": u.coin,
                            "recv_ts": ts,
                            "recv_mono_ns": mono,
                            "ex_ts": u.ex_ts.to_value(),
                            "data": data,
                        }));
                    }
                }
            }
        }
        // Outside inner lock: serialize non-book payloads and push to subscribers
        if let Some(frame) = legacy_frame {
            let _ = self.events.send(Arc::new(frame));
        } else if let Some(clients) = matched {
            let text = match routed_text {
                Some(s) => s,
                None => match &u.payload {
                    FastPayload::Bbo {
                        bid,
                        ask,
                        gmo_extra,
                    } => serialize_bbo_frame(
                        venue,
                        &u.coin,
                        *bid,
                        *ask,
                        gmo_extra.as_ref(),
                        &u.ex_ts,
                        (ts, mono),
                    ),
                    FastPayload::TradeRaw { raw_json, .. } => serialize_raw_data_frame(
                        venue, &u.channel, &u.coin, raw_json, &u.ex_ts, ts, mono,
                    ),
                    FastPayload::Generic(data) => serialize_value_data_frame(
                        venue, &u.channel, &u.coin, data, &u.ex_ts, ts, mono,
                    ),
                    FastPayload::Book(_) => unreachable!(),
                },
            };
            clients.push_all(text);
        }
        Ok(())
    }

    pub fn apply(
        &self,
        id: &str,
        venue: &str,
        u: Update,
        ts: f64,
        mono: u64,
    ) -> Result<(), &'static str> {
        let ex_ts = ExTs::from_value(u.ex_ts);
        let payload = if let Some(delta) = u.book {
            FastPayload::Book(delta)
        } else if u.channel == "bbo" {
            let px = |side: &str| {
                let p = u.data[side][0][0].as_f64()?;
                let q = u.data[side][0][1].as_f64().unwrap_or(0.0);
                Some((p, q))
            };
            let bid = px("bids");
            let ask = px("asks");
            let need_legacy = self.need_legacy_broadcast();
            let matched = if !need_legacy && self.routed_count.load(Ordering::Acquire) > 0 {
                self.router.read().matching(venue, &u.channel, &u.coin)
            } else {
                None
            };
            let legacy_frame;
            {
                let mut i = self.inner.lock();
                let owner = i.intern_id(id);
                i.update_stream_key(venue, &u.channel, &u.coin, &owner, ts);
                let cm = i.bbos.entry(venue.to_string()).or_default();
                cm.insert(
                    u.coin.clone(),
                    BboEntry {
                        owner,
                        bid,
                        ask,
                        recv_ts: ts,
                        recv_mono_ns: mono,
                        ex_ts: ex_ts.clone(),
                        gmo_extra: None,
                        fallback_data: Some(u.data.clone()),
                    },
                );
                legacy_frame = need_legacy.then(|| {
                    json!({"venue":venue,"channel":u.channel,"coin":u.coin,"recv_ts":ts,"recv_mono_ns":mono,"ex_ts":ex_ts.to_value(),"data":u.data})
                });
            }
            if let Some(frame) = legacy_frame {
                let _ = self.events.send(Arc::new(frame));
            } else if let Some(clients) = matched {
                let text = serialize_value_data_frame(
                    venue, &u.channel, &u.coin, &u.data, &ex_ts, ts, mono,
                );
                clients.push_all(text);
            }
            return Ok(());
        } else if u.channel == "trades" {
            let hl_time = u.data["time"].as_i64();
            let hl_tid = u.data["tid"].as_u64();
            let raw_json = serde_json::to_string(&u.data).unwrap_or_else(|_| "null".into());
            FastPayload::TradeRaw {
                raw_json,
                hl_time,
                hl_tid,
            }
        } else {
            FastPayload::Generic(u.data)
        };
        self.apply_fast(
            id,
            venue,
            FastUpdate {
                channel: std::borrow::Cow::Owned(u.channel),
                coin: u.coin,
                ex_ts,
                payload,
            },
            ts,
            mono,
        )
    }

    /// Latest bid, ask, mid, and freshness across all connected venues and coins (picking the
    /// newer of `bbo` and `l2Book`). `age_s` is seconds since the symbol's last update; `stale_s`
    /// caps staleness by connection heartbeat age for live change-only subscriptions.
    /// Entries from disconnected sessions are cleared on disconnect.
    pub fn prices(&self, venue: Option<&str>, coin: Option<&str>) -> Value {
        let now = crate::now();
        let i = self.inner.lock();
        let mut out = serde_json::Map::new();
        let mut keys: HashSet<(&str, &str)> = HashSet::new();
        for (v, cm) in &i.bbos {
            if venue.is_some_and(|fv| fv != v) {
                continue;
            }
            for c in cm.keys() {
                if coin.is_some_and(|fc| fc != c) {
                    continue;
                }
                keys.insert((v.as_str(), c.as_str()));
            }
        }
        for (v, cm) in &i.books {
            if venue.is_some_and(|fv| fv != v) {
                continue;
            }
            for c in cm.keys() {
                if coin.is_some_and(|fc| fc != c) {
                    continue;
                }
                keys.insert((v.as_str(), c.as_str()));
            }
        }
        for (v, c) in keys {
            let bbo = i.bbos.get(v).and_then(|cm| cm.get(c)).map(|e| {
                (
                    e.owner.as_ref(),
                    e.bid.map(|x| x.0),
                    e.ask.map(|x| x.0),
                    e.recv_ts,
                    &e.ex_ts,
                    "bbo",
                )
            });
            // Exclude GMO orderbooks from /v1/prices; ticker quotes remain the canonical source.
            let book = i
                .books
                .get(v)
                .and_then(|cm| cm.get(c))
                .filter(|b| v != "gmo" && b.ready && b.has_frame)
                .map(|b| {
                    let owner = i
                        .book_owner
                        .get(v)
                        .and_then(|cm| cm.get(c))
                        .map(|o| o.as_ref())
                        .unwrap_or("");
                    (
                        owner,
                        b.bids.keys().next_back().map(|p| p.0),
                        b.asks.keys().next().map(|p| p.0),
                        b.recv_ts,
                        &b.ex_ts,
                        "book",
                    )
                });
            let pick = match (bbo, book) {
                (Some(a), Some(b)) => {
                    if b.3 > a.3 {
                        b
                    } else {
                        a
                    }
                }
                (Some(a), None) => a,
                (None, Some(b)) => b,
                _ => continue,
            };
            let (owner, Some(bid), Some(ask), recv, ex_ts, src) = pick else {
                continue;
            };
            if !(bid > 0. && ask > 0.) {
                continue;
            }
            let age = (now - recv).max(0.);
            let conn = i.stats.get(owner);
            let connected = conn.is_some_and(|s| s.connected);
            let conn_age = conn
                .map(|s| s.last())
                .filter(|&l| l > 0.)
                .map(|l| (now - l).max(0.));
            // On GMO, treat unchanged ticker values as fresh only after the WS subscription is active.
            let covered = v != "gmo"
                || i.sub_owner
                    .get(v)
                    .and_then(|cm| cm.get(c))
                    .is_some_and(|o| o.as_ref() == owner);
            let stale = if connected && covered {
                conn_age.map_or(age, |ca| ca.min(age))
            } else {
                age
            };
            out.insert(
                format!("{v}/{c}"),
                json!({"venue":v,"coin":c,"bid":bid,"ask":ask,"mid":(bid+ask)/2.,
                       "spread_bp":(ask-bid)/((bid+ask)/2.)*1e4,"crossed":bid>ask,
                       "src":src,"recv_ts":recv,"ex_ts":ex_ts.to_value(),"age_s":age,"stale_s":stale,
                       "conn_age_s":conn_age,"ws_connected":connected}),
            );
        }
        json!({"asof_ts":now,"source":"hub","n":out.len(),"prices":out})
    }

    pub fn subscribed(&self, id: &str, venue: &str, coin: &str) {
        let mut i = self.inner.lock();
        let owner = i.intern_id(id);
        Inner::set_owner(&mut i.sub_owner, venue, coin, &owner);
    }

    /// Exchange timestamp of the latest cached BBO (used to pick the newer of REST vs WS on GMO).
    pub fn bbo_ex_ts(&self, venue: &str, coin: &str) -> Option<String> {
        let i = self.inner.lock();
        i.bbos
            .get(venue)
            .and_then(|cm| cm.get(coin))
            .and_then(|e| e.ex_ts.as_str().map(String::from))
    }

    pub fn binance_snapshot(&self, id: &str, venue: &str, coin: &str, raw: &Value) {
        let mut b = Book {
            ready: true,
            seq: raw["lastUpdateId"].as_u64(),
            ..Default::default()
        };
        for (p, q) in crate::venues::levels(&raw["bids"], "", "") {
            b.bids.insert(Price(p), q);
        }
        for (p, q) in crate::venues::levels(&raw["asks"], "", "") {
            b.asks.insert(Price(p), q);
        }
        let mut i = self.inner.lock();
        let owner = i.intern_id(id);
        Inner::set_owner(&mut i.book_owner, venue, coin, &owner);
        i.books
            .entry(venue.to_string())
            .or_default()
            .insert(coin.to_string(), b);
    }

    /// Initialize an in-memory Coincheck order book from a public REST `/api/order_books` snapshot.
    pub fn coincheck_snapshot(
        &self,
        id: &str,
        venue: &str,
        coin: &str,
        raw: &Value,
        ts: f64,
        mono: u64,
    ) -> bool {
        if !raw["bids"].is_array() || !raw["asks"].is_array() {
            return false;
        }
        let mut b = Book {
            ready: true,
            has_frame: true,
            recv_ts: ts,
            recv_mono_ns: mono,
            ..Default::default()
        };
        for (p, q) in crate::venues::levels(&raw["bids"], "", "") {
            if q > 0. {
                b.bids.insert(Price(p), q);
            }
        }
        for (p, q) in crate::venues::levels(&raw["asks"], "", "") {
            if q > 0. {
                b.asks.insert(Price(p), q);
            }
        }
        let mut i = self.inner.lock();
        let owner = i.intern_id(id);
        i.update_stream_key(venue, "l2Book", coin, &owner, ts);
        Inner::set_owner(&mut i.book_owner, venue, coin, &owner);
        i.books
            .entry(venue.to_string())
            .or_default()
            .insert(coin.to_string(), b);
        true
    }

    fn apply_hl_parts(i: &mut Inner, user: &str, channel: &str, coin: &str, d: &Value, ts: f64) {
        if let Some(address) = d["user"].as_str() {
            if address.to_lowercase() != user {
                return;
            }
        }
        let dex = d["dex"].as_str().unwrap_or("").to_string();
        let mut put = |kind: &str, dex: String, data: Value| {
            i.entries.insert(
                (kind.into(), dex),
                json!({"data":data,"asof_ts":ts,"source":"ws"}),
            );
        };
        match channel {
            "allMids" => put("mids", dex, d["mids"].clone()),
            "clearinghouseState" => put("perp", dex, d["clearinghouseState"].clone()),
            "spotState" => put("spot_state", "".into(), d["spotState"].clone()),
            "openOrders" => put("open_orders", dex, d["orders"].clone()),
            "allDexsAssetCtxs" => {
                if let Some(ctx) = d["ctxs"].as_array() {
                    for row in ctx {
                        put(
                            "asset_ctxs",
                            row[0].as_str().unwrap_or("").into(),
                            row[1].clone(),
                        );
                    }
                }
            }
            "userFills" => {
                if d["isSnapshot"] == true {
                    i.fills.clear();
                    i.fill_keys.clear();
                    i.fill_start = None;
                }
                if let Some(fills) = d["fills"].as_array() {
                    for f in fills {
                        if i.fill_keys.insert((
                            f["coin"].as_str().unwrap_or("").into(),
                            f["tid"].to_string(),
                        )) {
                            i.fills.push(f.clone());
                        }
                    }
                }
                i.fills.sort_by_key(|f| f["time"].as_u64().unwrap_or(0));
                let start = i
                    .fills
                    .first()
                    .and_then(|f| f["time"].as_u64())
                    .unwrap_or((ts * 1000.) as u64);
                i.fill_start = Some(i.fill_start.unwrap_or(0).max(start));
                if i.fills.len() > 5000 {
                    let n = i.fills.len() - 5000;
                    i.fill_start = Some(
                        i.fill_start
                            .unwrap()
                            .max(i.fills[n - 1]["time"].as_u64().unwrap_or(0) + 1),
                    );
                    for f in i.fills.drain(..n) {
                        i.fill_keys.remove(&(
                            f["coin"].as_str().unwrap_or("").into(),
                            f["tid"].to_string(),
                        ));
                    }
                }
                i.entries.insert(
                    ("fills".into(), "".into()),
                    json!({"data":i.fills,"asof_ts":ts,"source":"ws"}),
                );
            }
            "orderUpdates" => {
                if let Some(rows) = d.as_array() {
                    for row in rows {
                        for key in ["cloid", "oid"] {
                            if !row["order"][key].is_null() {
                                let k = row["order"][key]
                                    .as_str()
                                    .map(str::to_owned)
                                    .unwrap_or_else(|| row["order"][key].to_string());
                                i.orders.retain(|(old, _)| *old != k);
                                i.orders.push_back((
                                    k,
                                    json!({"data":{"status":"order","order":row},"asof_ts":ts,"source":"ws"}),
                                ));
                            }
                        }
                    }
                    while i.orders.len() > 10000 {
                        i.orders.pop_front();
                    }
                }
            }
            "activeAssetCtx" | "userEvents" | "webData3" => put(channel, coin.into(), d.clone()),
            _ => {}
        }
    }

    pub fn book(&self, venue: &str, coin: &str, depth: usize) -> Value {
        let i = self.inner.lock();
        if depth == 1 {
            if let Some(bbo) = i.bbos.get(venue).and_then(|cm| cm.get(coin)) {
                let book_ts = i
                    .books
                    .get(venue)
                    .and_then(|cm| cm.get(coin))
                    .filter(|b| b.ready && b.has_frame)
                    .map(|b| b.recv_ts)
                    .unwrap_or(0.);
                if bbo.recv_ts >= book_ts {
                    let mut row = bbo.to_frame_value(venue, coin);
                    row["asof_ts"] = row["recv_ts"].clone();
                    row["source"] = json!("ws");
                    row["ws_connected"] = json!(true);
                    return row;
                }
            }
        }
        let Some(b) = i
            .books
            .get(venue)
            .and_then(|cm| cm.get(coin))
            .filter(|b| b.ready && b.has_frame)
        else {
            return json!({"data":null,"asof_ts":0,"ws_connected":false,"source":"missing"});
        };
        let mut f = book_to_frame_value(venue, coin, b, Some(depth));
        f["asof_ts"] = f["recv_ts"].clone();
        f["source"] = json!("ws");
        f["ws_connected"] = json!(true);
        f
    }

    pub fn trades(&self, venue: &str, coin: &str, limit: usize) -> Value {
        let i = self.inner.lock();
        let rows: Vec<Value> = i
            .trades
            .get(venue)
            .and_then(|cm| cm.get(coin))
            .map(|q| {
                q.iter()
                    .rev()
                    .take(limit)
                    .map(|e| e.to_frame_value(venue, coin))
                    .collect()
            })
            .unwrap_or_default();
        json!({"asof_ts":rows.first().map(|f|f["recv_ts"].clone()).unwrap_or(json!(0)),"ws_connected":i.stats.values().any(|s|s.venue==venue&&s.connected),"source":"ws","data":rows})
    }

    pub fn cached(
        &self,
        resource: &str,
        dex: &str,
        user: &str,
        params: &HashMap<String, String>,
    ) -> Value {
        let connected = self.connected();
        let i = self.inner.lock();
        let dex = if dex == "main" { "" } else { dex };
        let missing = json!({"data":null,"asof_ts":0,"source":"missing","ws_connected":connected});
        if [
            "account_state",
            "spot_state",
            "open_orders",
            "fills",
            "order_status",
            "user_fees",
            "user_abstraction",
        ]
        .contains(&resource)
            && user.to_lowercase() != self.user
        {
            return missing;
        }
        let get = |kind: &str, dex: &str| {
            i.entries
                .get(&(kind.into(), dex.into()))
                .cloned()
                .unwrap_or_else(|| missing.clone())
        };
        let mut row = match resource {
            "account_state" => {
                let p = get("perp", dex);
                if params
                    .get("component")
                    .is_some_and(|s| s == "clearinghouseState")
                {
                    p
                } else {
                    let s = get("spot_state", "");
                    let a = get("user_abstraction", "");
                    json!({"data":if [&p,&s,&a].iter().all(|r|!r["data"].is_null()){json!({"clearinghouseState":p["data"],"spotClearinghouseState":s["data"],"userAbstraction":a["data"]})}else{Value::Null},"asof_ts":p["asof_ts"].as_f64().unwrap_or(0.).min(s["asof_ts"].as_f64().unwrap_or(0.)),"static_asof_ts":a["asof_ts"],"source":"ws"})
                }
            }
            "order_status" => i
                .orders
                .iter()
                .find(|(k, _)| Some(k) == params.get("cloid"))
                .map(|(_, r)| r.clone())
                .unwrap_or(missing.clone()),
            "fills" => {
                let start = params
                    .get("start_ms")
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0);
                let mut r = get("fills", "");
                r["data"] = if i.fill_start.is_some_and(|s| start >= s) {
                    json!(i
                        .fills
                        .iter()
                        .filter(|f| f["time"].as_u64().unwrap_or(0) >= start)
                        .collect::<Vec<_>>())
                } else {
                    Value::Null
                };
                r
            }
            "user_fees" | "user_abstraction" | "spot_state" => get(resource, ""),
            "funding" => {
                let m = get("meta", dex);
                let c = get("asset_ctxs", dex);
                if !m["data"].is_null()
                    && !c["data"].is_null()
                    && crate::now() - m["asof_ts"].as_f64().unwrap_or(0.) < 3600.
                {
                    json!({"data":[m["data"],c["data"]],"asof_ts":c["asof_ts"],"source":"ws"})
                } else {
                    get(resource, dex)
                }
            }
            _ => get(resource, dex),
        };
        row["ws_connected"] = json!(connected);
        row
    }

    pub fn rest_get(&self, key: &str) -> Option<Value> {
        let now = crate::now();
        self.inner
            .lock()
            .rest
            .get(key)
            .filter(|(expires, _)| *expires > now)
            .map(|(_, v)| v.clone())
    }

    pub fn rest_put(&self, key: String, ttl: f64, row: Value, payload: &Value) {
        let mut i = self.inner.lock();
        let now = crate::now();
        i.rest.retain(|_, (expires, _)| *expires > now);
        i.rest.insert(key, (now + ttl, row.clone()));
        let kind = match payload["type"].as_str().unwrap_or("") {
            "meta" | "spotMeta" => "meta",
            "metaAndAssetCtxs" => "funding",
            "userFees" => "user_fees",
            "userAbstraction" => "user_abstraction",
            _ => return,
        };
        if payload.get("user").is_some()
            && payload["user"].as_str().unwrap_or("").to_lowercase() != self.user
        {
            return;
        }
        let dex = if payload["type"] == "spotMeta" {
            "spot"
        } else {
            payload["dex"].as_str().unwrap_or("")
        };
        i.entries.insert((kind.into(), dex.into()), row);
    }
}
