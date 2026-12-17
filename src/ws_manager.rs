use crate::{
    config::{HlLimitsConfig, VenueConfig},
    state::HubState,
    venues::{
        self,
        fast_parse::{parse_ws_text, FastPayload, FastUpdate, WsParsed},
    },
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex as StdMutex,
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch, Mutex},
    time::{sleep, sleep_until, Instant},
};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, handshake::client::Request};
use tokio_tungstenite::{connect_async, tungstenite::Message};

/// Attach a User-Agent header to all upstream WebSocket handshakes (some venues reject requests without one).
fn ws_request(url: &str) -> Request {
    let mut req = url.into_client_request().expect("ws url");
    req.headers_mut()
        .insert("User-Agent", "tickflume/0.1".parse().expect("ua"));
    req
}
async fn ws_connect(
    url: &str,
) -> Result<
    (
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        tokio_tungstenite::tungstenite::handshake::client::Response,
    ),
    String,
> {
    connect_async(ws_request(url))
        .await
        .map_err(|e| e.to_string())
}
#[derive(Clone)]
pub struct WsSessionConfig {
    pub id: String,
    pub venue: String,
    pub url: String,
    pub subscriptions: Vec<Value>,
    pub coins: Vec<String>,
    pub coin: String,
    pub channel: String,
    pub ping_interval_s: f64,
    pub ping_timeout_s: f64,
    pub idle_timeout_s: f64,
    pub backoff_s: f64,
    pub reconnect_after_s: f64,
    pub metadata_url: String,
    pub market_ids: HashMap<String, String>,
    pub metadata: Option<Value>,
    /// Maximum exchange-timestamp age (seconds) for unseen trades in Hyperliquid's initial
    /// reconnect snapshot (`hl.snapshot_trade_max_age_s`).
    pub snapshot_trade_max_age_s: Option<f64>,
    /// Whether this session writes raw frames to the daily recorder (`false` for redundant GMO book connections).
    pub record: bool,
}
impl WsSessionConfig {
    pub fn subscription_count(&self, sent: usize) -> usize {
        if self.venue == "extended" {
            1
        } else if self.venue.starts_with("binance") {
            self.subscriptions
                .iter()
                .take(sent)
                .map(|s| s["params"].as_array().map_or(0, Vec::len))
                .sum()
        } else {
            sent
        }
    }
    pub fn new(
        v: &VenueConfig,
        url: String,
        subscriptions: Vec<Value>,
        h: &HlLimitsConfig,
    ) -> Self {
        let hl = v.venue == "hyperliquid";
        Self {
            id: v.venue.clone(),
            venue: v.venue.clone(),
            url,
            subscriptions,
            coins: v.coins.clone(),
            coin: String::new(),
            channel: String::new(),
            // GMO ticker only pushes on change, so quiet periods can exceed 10s without messages.
            // Pinging every 5s confirms liveness so `stale_s` reflects connection freshness.
            ping_interval_s: if hl {
                h.ping_interval_s
            } else if v.venue == "gmo" {
                5.
            } else {
                20.
            },
            ping_timeout_s: if hl {
                h.ping_timeout_s
            } else if v.venue == "gmo" {
                4.
            } else {
                10.
            },
            idle_timeout_s: if hl { h.idle_timeout_s } else { 50. },
            backoff_s: 1.,
            reconnect_after_s: 23. * 3600. + 50. * 60.,
            metadata_url: v.metadata_url.clone(),
            market_ids: HashMap::new(),
            metadata: None,
            snapshot_trade_max_age_s: if hl { h.snapshot_trade_max_age_s } else { None },
            record: true,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisconnectKind {
    PingTimeout,
    IdleTimeout,
    RemoteClose,
    IoError,
}
#[derive(Clone)]
pub struct Record {
    pub venue: Arc<str>,
    pub ts: f64,
    pub kind: &'static str,
    pub raw: Value,
    pub raw_json: Option<tokio_tungstenite::tungstenite::Utf8Bytes>,
}
// Sliding 60-second window enforces at most `cap` events per minute even under bursts.
pub struct WindowLimiter {
    cap: usize,
    events: Mutex<VecDeque<Instant>>,
}
impl WindowLimiter {
    pub fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            cap,
            events: Mutex::new(VecDeque::new()),
        })
    }
    pub async fn try_acquire(&self) -> bool {
        let mut q = self.events.lock().await;
        let now = Instant::now();
        while q
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(60))
        {
            q.pop_front();
        }
        if q.len() >= self.cap {
            return false;
        }
        q.push_back(now);
        true
    }
    pub async fn acquire(&self) {
        loop {
            let wait = {
                let mut q = self.events.lock().await;
                let now = Instant::now();
                while q
                    .front()
                    .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(60))
                {
                    q.pop_front();
                }
                if q.len() < self.cap {
                    q.push_back(now);
                    return;
                }
                Duration::from_secs(60).saturating_sub(now.duration_since(*q.front().unwrap()))
            };
            sleep(wait).await;
        }
    }
}
/// State for dynamic new-listing discovery from `allMids` updates.
/// Preserved across reconnects so dynamically added subscriptions are replayed per connection id.
#[derive(Default)]
pub struct DynamicSubs {
    seeded: BTreeSet<String>, // Dexes that have received their initial baseline allMids
    known: BTreeSet<(String, String)>, // Known (dex, coin) pairs
    replay: Vec<(String, Value)>, // Subscriptions to replay on reconnect, tagged by connection id
}
pub struct VenueWsRunner {
    pub config: WsSessionConfig,
    pub state: Arc<HubState>,
    pub records: mpsc::Sender<Record>,
    pub connections: Arc<WindowLimiter>,
    pub sends: Arc<WindowLimiter>,
    /// Dynamic new-listing subscription state shared across reconnects.
    pub dynamic: Arc<StdMutex<DynamicSubs>>,
    /// Process-wide set of already subscribed (channel, coin) pairs to prevent duplicates.
    pub subscribed: Arc<StdMutex<BTreeSet<(String, String)>>>,
    /// Remaining process-wide subscription headroom (`max_subscriptions - static_subs`).
    pub headroom: Arc<AtomicUsize>,
}

enum PendingUpdate {
    Fast(FastUpdate, f64, u64),
    Legacy(venues::Update, f64, u64),
}

impl VenueWsRunner {
    /// Reserve `n` slots from remaining subscription headroom; returns `false` if insufficient.
    fn reserve(&self, n: usize) -> bool {
        self.headroom
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |h| h.checked_sub(n))
            .is_ok()
    }
    async fn record(&self, kind: &'static str, raw: Value) -> Result<(), DisconnectKind> {
        let (ts, _) = self.state.clock();
        self.records
            .send(Record {
                venue: Arc::from(self.config.venue.as_str()),
                ts,
                kind,
                raw,
                raw_json: None,
            })
            .await
            .map_err(|_| DisconnectKind::IoError)
    }
    pub async fn run(self, mut stop: watch::Receiver<bool>) -> Result<(), String> {
        let c = &self.config;
        let mut attempts = 0u32;
        if let Some(meta) = &c.metadata {
            self.record("meta", meta.clone())
                .await
                .map_err(|_| "recorder closed")?;
        }
        self.state
            .connection(&c.id, &c.venue, false, 0, crate::now());
        loop {
            if *stop.borrow() {
                return Ok(());
            }
            let started = Instant::now();
            let reason = tokio::select! {
                _ = stop.changed() => {
                    self.state.connection(&c.id, &c.venue, false, 0, crate::now());
                    return Ok(());
                }
                result = self.session() => result,
            };
            self.state
                .connection(&c.id, &c.venue, false, 0, crate::now());
            self.record(
                "g",
                json!({"event":"disconnect","stream":c.id,"reason":format!("{reason:?}")}),
            )
            .await
            .map_err(|_| "recorder closed")?;
            if started.elapsed() > Duration::from_secs(60) {
                attempts = 0;
            }
            let delay = (c.backoff_s * 2_f64.powi(attempts.min(5) as i32)).min(30.)
                * (1. + rand::random::<f64>() * 0.25);
            attempts = attempts.saturating_add(1);
            tokio::select! {
                _ = stop.changed() => return Ok(()),
                _ = sleep(Duration::from_secs_f64(delay)) => {}
            }
        }
    }
    async fn session(&self) -> DisconnectKind {
        let c = &self.config;
        let hl = c.venue == "hyperliquid";
        if hl {
            self.connections.acquire().await;
        }
        let (mut ws, _) =
            match tokio::time::timeout(Duration::from_secs(15), ws_connect(&c.url)).await {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => {
                    eprintln!("tickflume {} connect_error {e}", c.id);
                    return DisconnectKind::IoError;
                }
                Err(_) => {
                    eprintln!("tickflume {} connect_timeout", c.id);
                    return DisconnectKind::IoError;
                }
            };
        // Process inbound messages and heartbeats concurrently while pacing outbound subscriptions.
        let mut next_sub = 0;
        let mut sub_at = Instant::now();
        let start = Instant::now();
        let mut last_recv = start;
        let mut last_ping = start;
        let mut awaiting: Option<Instant> = None;
        let mut snapshots = false;
        let mut pending: VecDeque<PendingUpdate> = VecDeque::new();
        // Hyperliquid coins whose initial post-subscribe trade snapshot has already been seen on this connection.
        let mut hl_trades_seen: std::collections::HashSet<String> = Default::default();
        let gmo = c.venue == "gmo";
        let is_binance = c.venue.starts_with("binance");
        let is_coincheck = c.venue == "coincheck";
        let is_lighter = c.venue == "lighter";
        let mut subs = c.subscriptions.clone();
        // Replay dynamically discovered new-listing subscriptions on reconnect.
        if hl {
            let replay: Vec<Value> = self
                .dynamic
                .lock()
                .unwrap()
                .replay
                .iter()
                .filter(|(id, _)| id == &c.id)
                .map(|(_, m)| m.clone())
                .collect();
            subs.extend(replay);
        }
        let need_coincheck_snapshot = is_coincheck
            && subs.iter().any(|s| {
                s["channel"]
                    .as_str()
                    .is_some_and(|ch| ch.ends_with("-orderbook"))
            });
        let need_rest_snapshot = is_binance || need_coincheck_snapshot;
        let gmo_ticker = gmo && subs.iter().any(|s| s["channel"] == "ticker");
        let mut gate_since: Option<Instant> = None;
        type RestFut = std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, reqwest::Error>> + Send>,
        >;
        let mut gmo_rest: Option<RestFut> = None;
        let mut gmo_rest_at = Instant::now();
        let mut gmo_book_rest: Option<RestFut> = None;
        let mut gmo_book_at = Instant::now();
        let mut gmo_book_i = 0usize;
        let lock_path = venues::gmo::sublock::path();
        let ping_interval = Duration::from_secs_f64(c.ping_interval_s);
        let ping_timeout = Duration::from_secs_f64(c.ping_timeout_s);
        let idle_timeout = Duration::from_secs_f64(c.idle_timeout_s);
        let reconnect_after = Duration::from_secs_f64(c.reconnect_after_s);
        let rec_kind: &'static str = match c.venue.as_str() {
            "hyperliquid" => "hl",
            _ => "x",
        };
        let venue_arc: Arc<str> = Arc::from(c.venue.as_str());
        let gmo_book_arc: Arc<str> = Arc::from("gmo_book");
        let snapshot_fetch = async {
            sleep(Duration::from_secs(1)).await;
            let mut rows = vec![];
            let requests =
                futures_util::stream::iter(c.coins.clone().into_iter().map(|coin| async move {
                    let raw = if is_coincheck {
                        let base = if c.metadata_url.is_empty() {
                            venues::coincheck::REST_ORDER_BOOKS
                        } else {
                            &c.metadata_url
                        };
                        self.state
                            .http
                            .get(base)
                            .query(&[("pair", coin.as_str())])
                            .send()
                            .await?
                            .error_for_status()?
                            .json::<Value>()
                            .await?
                    } else {
                        let base = if c.metadata_url.is_empty() {
                            if c.venue == "binance_spot" {
                                "https://api.binance.com/api/v3/depth"
                            } else {
                                "https://fapi.binance.com/fapi/v1/depth"
                            }
                        } else {
                            &c.metadata_url
                        };
                        self.state
                            .http
                            .get(base)
                            .query(&[("symbol", coin.as_str()), ("limit", "1000")])
                            .send()
                            .await?
                            .error_for_status()?
                            .json::<Value>()
                            .await?
                    };
                    Ok::<_, reqwest::Error>((coin.clone(), raw))
                }))
                .buffer_unordered(4);
            tokio::pin!(requests);
            while let Some(row) = requests.next().await {
                rows.push(row?);
            }
            Ok::<_, reqwest::Error>(rows)
        };
        tokio::pin!(snapshot_fetch);
        self.state
            .connection(&c.id, &c.venue, true, c.subscription_count(0), crate::now());
        let touch_bits = self.state.touch_handle(&c.id);
        if self
            .record("g", json!({"event":"reconnect","stream":c.id}))
            .await
            .is_err()
        {
            eprintln!("tickflume {} recorder_closed", c.id);
            return DisconnectKind::IoError;
        }
        // Dynamic deadline sleep replaces the 10ms polling interval (eliminating 100 wakeups/sec per conn).
        let sleeper = sleep_until(Instant::now());
        tokio::pin!(sleeper);
        loop {
            let mut next_wake = last_recv + idle_timeout;
            if let Some(t) = awaiting {
                next_wake = next_wake.min(t + ping_timeout);
            } else {
                next_wake = next_wake.min(last_ping + ping_interval);
            }
            if is_binance {
                next_wake = next_wake.min(start + reconnect_after);
            }
            if gmo_ticker && gmo_rest.is_none() {
                next_wake = next_wake.min(gmo_rest_at);
            }
            if gmo
                && c.record
                && !gmo_ticker
                && !c.coins.is_empty()
                && gmo_book_rest.is_none()
                && next_sub == subs.len()
            {
                next_wake = next_wake.min(gmo_book_at);
            }
            if next_sub < subs.len() {
                next_wake = next_wake.min(sub_at);
            }
            sleeper.as_mut().reset(next_wake);

            tokio::select! {
                _ = &mut sleeper => {
                    let now = Instant::now();
                    if awaiting.is_some_and(|t| now.duration_since(t) >= ping_timeout) {
                        return DisconnectKind::PingTimeout;
                    }
                    if now.duration_since(last_recv) >= idle_timeout {
                        return DisconnectKind::IdleTimeout;
                    }
                    if is_binance && now.duration_since(start) >= reconnect_after {
                        return DisconnectKind::RemoteClose;
                    }
                    if now.duration_since(last_ping) >= ping_interval && awaiting.is_none() {
                        if hl && !self.sends.try_acquire().await {
                            eprintln!("tickflume {} io_error at line {}", c.id, line!());
                            return DisconnectKind::IoError;
                        }
                        let msg = if hl {
                            Message::Text("{\"method\":\"ping\"}".into())
                        } else {
                            Message::Ping(vec![1].into())
                        };
                        if tokio::time::timeout(ping_timeout, ws.send(msg))
                            .await
                            .map_or(true, |r| r.is_err())
                        {
                            eprintln!("tickflume {} io_error at line {}", c.id, line!());
                            return DisconnectKind::IoError;
                        }
                        last_ping = Instant::now();
                        awaiting = Some(last_ping);
                    }
                    if gmo_ticker && gmo_rest.is_none() && now >= gmo_rest_at {
                        gmo_rest_at = now + Duration::from_secs(if next_sub == subs.len() { 60 } else { 5 });
                        let http = self.state.http.clone();
                        gmo_rest = Some(Box::pin(async move {
                            http.get(venues::gmo::REST_TICKER)
                                .send()
                                .await?
                                .error_for_status()?
                                .json::<Value>()
                                .await
                        }));
                    }
                    if gmo
                        && c.record
                        && !gmo_ticker
                        && !c.coins.is_empty()
                        && gmo_book_rest.is_none()
                        && now >= gmo_book_at
                        && next_sub == subs.len()
                    {
                        gmo_book_at = now + Duration::from_secs_f64(venues::gmo::BOOK_REST_GAP_S);
                        let coin = c.coins[gmo_book_i % c.coins.len()].clone();
                        gmo_book_i += 1;
                        let http = self.state.http.clone();
                        gmo_book_rest = Some(Box::pin(async move {
                            http.get(venues::gmo::REST_BOOK)
                                .query(&[("symbol", coin.as_str())])
                                .send()
                                .await?
                                .error_for_status()?
                                .json::<Value>()
                                .await
                        }));
                    }
                    let mut gate = None;
                    if gmo && next_sub < subs.len() && now >= sub_at {
                        match venues::gmo::sublock::try_gate(&lock_path, crate::now()) {
                            venues::gmo::sublock::Gate::Go(f) => {
                                gate = Some(f);
                                gate_since = None;
                            }
                            venues::gmo::sublock::Gate::Wait(w) => {
                                let since = *gate_since.get_or_insert(now);
                                if now.duration_since(since).as_secs_f64() < 30. {
                                    sub_at = now + Duration::from_secs_f64(w);
                                } else {
                                    gate = Some(None);
                                    gate_since = None;
                                }
                            }
                        }
                    }
                    if next_sub < subs.len() && now >= sub_at && (!gmo || gate.is_some()) {
                        if hl && !self.sends.try_acquire().await {
                            eprintln!("tickflume {} io_error at line {}", c.id, line!());
                            return DisconnectKind::IoError;
                        }
                        if tokio::time::timeout(
                            ping_timeout,
                            ws.send(Message::Text(subs[next_sub].to_string().into())),
                        )
                        .await
                        .map_or(true, |r| r.is_err())
                        {
                            eprintln!("tickflume {} io_error at line {}", c.id, line!());
                            return DisconnectKind::IoError;
                        }
                        next_sub += 1;
                        if let Some(f) = gate.take() {
                            venues::gmo::sublock::mark(f, crate::now());
                        }
                        if gmo && subs[next_sub - 1]["channel"] == "ticker" {
                            if let Some(sym) = subs[next_sub - 1]["symbol"].as_str() {
                                self.state.subscribed(&c.id, &c.venue, sym);
                            }
                        }
                        // Hyperliquid uses a shared send window; GMO enforces >=1s spacing between subscribes.
                        sub_at = Instant::now()
                            + Duration::from_secs_f64(if gmo {
                                venues::gmo::sublock::GAP_S
                            } else {
                                0.04
                            });
                        self.state.connection(
                            &c.id,
                            &c.venue,
                            true,
                            c.subscription_count(next_sub),
                            crate::now(),
                        );
                    }
                },
                r = async { gmo_book_rest.as_mut().unwrap().await }, if gmo_book_rest.is_some() => {
                    gmo_book_rest = None;
                    match r {
                        Ok(v) => {
                            let (ts, _) = self.state.clock();
                            let mut m = v["data"].clone();
                            if m.is_object() {
                                m["channel"] = json!("orderbooks");
                                m["via"] = json!("rest");
                                m["timestamp"] = v["responsetime"].clone();
                                if self.records.send(Record {
                                    venue: Arc::clone(&gmo_book_arc),
                                    ts,
                                    kind: "x",
                                    raw: m.clone(),
                                    raw_json: None,
                                }).await.is_err() {
                                    eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                    return DisconnectKind::IoError;
                                }
                                if let Some(sum) = venues::gmo::book_summary(&m) {
                                    if self.records.send(Record {
                                        venue: Arc::clone(&venue_arc),
                                        ts,
                                        kind: "x",
                                        raw: sum,
                                        raw_json: None,
                                    }).await.is_err() {
                                        eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                        return DisconnectKind::IoError;
                                    }
                                }
                            }
                        }
                        Err(e) => eprintln!("tickflume {} gmo_book_rest_error {e}", c.id),
                    }
                },
                r = async { gmo_rest.as_mut().unwrap().await }, if gmo_rest.is_some() => {
                    gmo_rest = None;
                    match r {
                        Ok(v) => {
                            let (ts, mono) = self.state.clock();
                            for row in v["data"].as_array().into_iter().flatten() {
                                let sym = row["symbol"].as_str().unwrap_or("");
                                if self.state.bbo_ex_ts(&c.venue, sym).is_some_and(|t| t.as_str() >= row["timestamp"].as_str().unwrap_or("")) {
                                    continue;
                                }
                                let mut m = row.clone();
                                m["channel"] = json!("ticker");
                                m["via"] = json!("rest");
                                for u in venues::normalize(&c.venue, "", "", &m) {
                                    if let Err(e) = self.state.apply(&c.id, &c.venue, u, ts, mono) {
                                        eprintln!("tickflume {} apply_error {e}", c.id);
                                    }
                                }
                            }
                        }
                        Err(e) => eprintln!("tickflume {} gmo_rest_error {e}", c.id),
                    }
                },
                result = &mut snapshot_fetch, if need_rest_snapshot && next_sub == subs.len() && !snapshots => {
                    let rows = match result {
                        Ok(rows) => rows,
                        Err(e) => {
                            eprintln!("tickflume {} snapshot_error {e}", c.id);
                            return DisconnectKind::IoError;
                        }
                    };
                    for (coin, raw) in rows {
                        if is_coincheck {
                            let (ts, mono) = self.state.clock();
                            if !self.state.coincheck_snapshot(&c.id, &c.venue, &coin, &raw, ts, mono) {
                                eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                return DisconnectKind::IoError;
                            }
                        } else {
                            if raw["lastUpdateId"].as_u64().is_none() {
                                eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                return DisconnectKind::IoError;
                            }
                            self.state.binance_snapshot(&c.id, &c.venue, &coin, &raw);
                        }
                        if self.record("s", raw).await.is_err() {
                            eprintln!("tickflume {} io_error at line {}", c.id, line!());
                            return DisconnectKind::IoError;
                        }
                    }
                    snapshots = true;
                    while let Some(item) = pending.pop_front() {
                        let res = match item {
                            PendingUpdate::Fast(u, ts, mono) => self.state.apply_fast(&c.id, &c.venue, u, ts, mono),
                            PendingUpdate::Legacy(u, ts, mono) => self.state.apply(&c.id, &c.venue, u, ts, mono),
                        };
                        if let Err(e) = res {
                            eprintln!("tickflume {} apply_error {e}", c.id);
                            return DisconnectKind::IoError;
                        }
                    }
                },
                msg = ws.next() => {
                    let msg = match msg {
                        Some(Ok(m)) => m,
                        Some(Err(e)) => {
                            eprintln!("tickflume {} ws_error {e}", c.id);
                            return DisconnectKind::IoError;
                        }
                        None => return DisconnectKind::RemoteClose,
                    };
                    last_recv = Instant::now();
                    let (ts, mono) = self.state.clock();
                    if let Some(ref tb) = touch_bits {
                        tb.store(ts.to_bits(), Ordering::Relaxed);
                    } else {
                        self.state.touch(&c.id, ts);
                    }
                    match msg {
                        Message::Close(_) => return DisconnectKind::RemoteClose,
                        Message::Ping(_) => {
                            if hl && !self.sends.try_acquire().await {
                                eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                return DisconnectKind::IoError;
                            }
                            if tokio::time::timeout(ping_timeout, ws.flush())
                                .await
                                .map_or(true, |r| r.is_err())
                            {
                                eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                return DisconnectKind::IoError;
                            }
                        }
                        Message::Pong(_) => {
                            if !hl {
                                awaiting = None;
                            }
                        }
                        Message::Text(text) => {
                            if hl && text.as_str() == "Websocket connection established." {
                                continue;
                            }
                            let parsed = parse_ws_text(&c.venue, &c.coin, &c.channel, text.as_str(), gmo && c.record);
                            match parsed {
                                Ok(WsParsed::HlPong) => {
                                    awaiting = None;
                                    continue;
                                }
                                Ok(WsParsed::LighterPing) => {
                                    if ws.send(Message::Text("{\"type\":\"pong\"}".into())).await.is_err() {
                                        eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                        return DisconnectKind::IoError;
                                    }
                                    continue;
                                }
                                Ok(WsParsed::GmoError(e)) => {
                                    eprintln!("tickflume {} gmo_error {e} (subscription rejected; reconnecting)", c.id);
                                    return DisconnectKind::RemoteClose;
                                }
                                Ok(WsParsed::GmoOrderbook { summary, update }) => {
                                    if c.record {
                                        if self.records.send(Record {
                                            venue: Arc::clone(&gmo_book_arc),
                                            ts,
                                            kind: "x",
                                            raw: Value::Null,
                                            raw_json: Some(text),
                                        }).await.is_err() {
                                            eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                            return DisconnectKind::IoError;
                                        }
                                        if let Some(sum) = summary {
                                            if self.records.send(Record {
                                                venue: Arc::clone(&venue_arc),
                                                ts,
                                                kind: "x",
                                                raw: sum,
                                                raw_json: None,
                                            }).await.is_err() {
                                                eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                                return DisconnectKind::IoError;
                                            }
                                        }
                                    }
                                    if let Err(e) = self.state.apply_fast(&c.id, &c.venue, update, ts, mono) {
                                        eprintln!("tickflume {} apply_error {e}", c.id);
                                        return DisconnectKind::IoError;
                                    }
                                    continue;
                                }
                                Ok(WsParsed::HlAllMids { data, update }) => {
                                    let new_coins = {
                                        let mut guard = self.dynamic.lock().unwrap();
                                        let d = &mut *guard;
                                        venues::hyperliquid::new_listing_coins(&data, &mut d.seeded, &mut d.known)
                                    };
                                    if !new_coins.is_empty() {
                                        let need = {
                                            let g = self.subscribed.lock().unwrap();
                                            new_coins
                                                .iter()
                                                .map(|coin| {
                                                    ["l2Book", "trades"]
                                                        .iter()
                                                        .filter(|ch| !g.contains(&((*ch).to_string(), coin.clone())))
                                                        .count()
                                                })
                                                .sum::<usize>()
                                        };
                                        if need > 0 && self.reserve(need) {
                                            let msgs = {
                                                let mut g = self.subscribed.lock().unwrap();
                                                venues::hyperliquid::new_listing_subs(&new_coins, &["l2Book", "trades"], &mut g)
                                            };
                                            if !msgs.is_empty() {
                                                eprintln!("tickflume {} new_listing {:?} (+{} subs)", c.id, new_coins, msgs.len());
                                                self.dynamic
                                                    .lock()
                                                    .unwrap()
                                                    .replay
                                                    .extend(msgs.iter().map(|m| (c.id.clone(), m.clone())));
                                                subs.extend(msgs);
                                            }
                                        }
                                    }
                                    if c.record && self.records.send(Record {
                                        venue: Arc::clone(&venue_arc),
                                        ts,
                                        kind: rec_kind,
                                        raw: Value::Null,
                                        raw_json: Some(text),
                                    }).await.is_err() {
                                        eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                        return DisconnectKind::IoError;
                                    }
                                    if let Err(e) = self.state.apply_fast(&c.id, &c.venue, update, ts, mono) {
                                        eprintln!("tickflume {} apply_error {e}", c.id);
                                        return DisconnectKind::IoError;
                                    }
                                }
                                Ok(WsParsed::Updates { mut updates, hl_trades_first_coin }) => {
                                    if c.record && self.records.send(Record {
                                        venue: Arc::clone(&venue_arc),
                                        ts,
                                        kind: rec_kind,
                                        raw: Value::Null,
                                        raw_json: Some(text),
                                    }).await.is_err() {
                                        eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                        return DisconnectKind::IoError;
                                    }
                                    if hl {
                                        if let Some(k) = hl_trades_first_coin {
                                            if hl_trades_seen.insert(k) {
                                                updates = self.state.hl_snapshot_trades_fast(
                                                    &c.id,
                                                    &c.venue,
                                                    updates,
                                                    (crate::now() * 1000.) as i64,
                                                    c.snapshot_trade_max_age_s,
                                                );
                                            }
                                        }
                                    }
                                    for mut u in updates {
                                        if is_lighter {
                                            let Some(coin) = c.market_ids.get(&u.coin) else {
                                                continue;
                                            };
                                            u.coin = coin.clone();
                                        }
                                        if need_rest_snapshot && !snapshots && matches!(u.payload, FastPayload::Book(_)) {
                                            if pending.len() >= 8192 {
                                                eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                                return DisconnectKind::IoError;
                                            }
                                            pending.push_back(PendingUpdate::Fast(u, ts, mono));
                                        } else if let Err(e) = self.state.apply_fast(&c.id, &c.venue, u, ts, mono) {
                                            eprintln!("tickflume {} apply_error {e}", c.id);
                                            return DisconnectKind::IoError;
                                        }
                                    }
                                }
                                Err(_) => {
                                    // Safety-net fallback to full Value parser for non-standard JSON shapes
                                    let raw: Value = match serde_json::from_str(text.as_str()) {
                                        Ok(v) => v,
                                        Err(e) => {
                                            eprintln!("tickflume {} json_error {e}", c.id);
                                            return DisconnectKind::IoError;
                                        }
                                    };
                                    if hl && raw["channel"] == "pong" {
                                        awaiting = None;
                                        continue;
                                    }
                                    if is_lighter && raw["type"] == "ping" {
                                        if ws.send(Message::Text("{\"type\":\"pong\"}".into())).await.is_err() {
                                            eprintln!("tickflume {} io_error at line {}", c.id, line!());
                                            return DisconnectKind::IoError;
                                        }
                                        continue;
                                    }
                                    if gmo {
                                        if let Some(e) = raw.get("error") {
                                            eprintln!("tickflume {} gmo_error {e} (subscription rejected; reconnecting)", c.id);
                                            return DisconnectKind::RemoteClose;
                                        }
                                    }
                                    if gmo && raw["channel"] == "orderbooks" {
                                        if c.record {
                                            if self.records.send(Record {
                                                venue: Arc::clone(&gmo_book_arc),
                                                ts,
                                                kind: "x",
                                                raw: raw.clone(),
                                                raw_json: None,
                                            }).await.is_err() {
                                                return DisconnectKind::IoError;
                                            }
                                            if let Some(sum) = venues::gmo::book_summary(&raw) {
                                                if self.records.send(Record {
                                                    venue: Arc::clone(&venue_arc),
                                                    ts,
                                                    kind: "x",
                                                    raw: sum,
                                                    raw_json: None,
                                                }).await.is_err() {
                                                    return DisconnectKind::IoError;
                                                }
                                            }
                                        }
                                        for u in venues::normalize(&c.venue, &c.coin, &c.channel, &raw) {
                                            if let Err(e) = self.state.apply(&c.id, &c.venue, u, ts, mono) {
                                                eprintln!("tickflume {} apply_error {e}", c.id);
                                                return DisconnectKind::IoError;
                                            }
                                        }
                                        continue;
                                    }
                                    if c.record && self.records.send(Record {
                                        venue: Arc::clone(&venue_arc),
                                        ts,
                                        kind: rec_kind,
                                        raw: raw.clone(),
                                        raw_json: None,
                                    }).await.is_err() {
                                        return DisconnectKind::IoError;
                                    }
                                    let mut ups = venues::normalize(&c.venue, &c.coin, &c.channel, &raw);
                                    if hl && raw["channel"] == "trades" && raw["data"][0]["coin"].as_str().is_some_and(|k| hl_trades_seen.insert(k.to_string())) {
                                        ups = self.state.hl_snapshot_trades(&c.id, &c.venue, ups, (crate::now() * 1000.) as i64, c.snapshot_trade_max_age_s);
                                    }
                                    for mut u in ups {
                                        if is_lighter {
                                            let Some(coin) = c.market_ids.get(&u.coin) else { continue };
                                            u.coin = coin.clone();
                                        }
                                        if need_rest_snapshot && !snapshots && u.book.is_some() {
                                            if pending.len() >= 8192 {
                                                return DisconnectKind::IoError;
                                            }
                                            pending.push_back(PendingUpdate::Legacy(u, ts, mono));
                                        } else if let Err(e) = self.state.apply(&c.id, &c.venue, u, ts, mono) {
                                            eprintln!("tickflume {} apply_error {e}", c.id);
                                            return DisconnectKind::IoError;
                                        }
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod ua_tests {
    #[test]
    fn ws_request_carries_user_agent() {
        let req = super::ws_request(
            "wss://api.starknet.extended.exchange/stream.extended.exchange/v1/orderbooks/BTC-USD",
        );
        assert_eq!(req.headers()["User-Agent"], "tickflume/0.1");
    }
}
