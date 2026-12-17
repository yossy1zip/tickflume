use serde::{Deserialize, Serialize};
use std::{fmt, path::PathBuf};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct HlLimitsConfig {
    pub max_connections: usize,
    pub max_subscriptions: usize,
    pub ping_interval_s: f64,
    pub ping_timeout_s: f64,
    pub idle_timeout_s: f64,
    /// Maximum exchange-timestamp age (seconds) for unseen trades arriving in the initial
    /// reconnect snapshot on Hyperliquid. When `None` (default), only previously forwarded
    /// trades are filtered out.
    pub snapshot_trade_max_age_s: Option<f64>,
}
impl Default for HlLimitsConfig {
    fn default() -> Self {
        Self {
            max_connections: 4,
            max_subscriptions: 800,
            ping_interval_s: 25.,
            ping_timeout_s: 10.,
            idle_timeout_s: 50.,
            snapshot_trade_max_age_s: None,
        }
    }
}
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct VenueConfig {
    pub venue: String,
    pub url: String,
    pub coins: Vec<String>,
    pub dexes: Vec<String>,
    pub metadata_url: String,
    /// Per-coin channels to subscribe to on Hyperliquid (defaults to l2Book, bbo, trades, activeAssetCtx),
    /// GMO (`ticker`, `orderbooks`, `trades`), bitFlyer (`board_snapshot`, `board`, `ticker`, `executions`),
    /// or Coincheck (`orderbook`, `trades`).
    pub channels: Vec<String>,
    /// Additional channel -> coins map on Hyperliquid (overlapping subscriptions with `coins` are deduplicated).
    pub extra_channels: std::collections::BTreeMap<String, Vec<String>>,
    /// Number of redundant orderbook connections for GMO (`1..=4`, default `1`). Extra connections
    /// subscribe only to `orderbooks` without duplicating recordings; older snapshots are dropped by exchange timestamp.
    pub book_conns: usize,
}
pub const HL_DEFAULT_CHANNELS: [&str; 4] = ["l2Book", "bbo", "trades", "activeAssetCtx"];
pub const HL_COIN_CHANNELS: [&str; 4] = HL_DEFAULT_CHANNELS;
impl Default for VenueConfig {
    fn default() -> Self {
        Self {
            venue: String::new(),
            url: String::new(),
            coins: vec![],
            dexes: vec!["main".into()],
            metadata_url: String::new(),
            channels: HL_DEFAULT_CHANNELS.iter().map(|s| s.to_string()).collect(),
            extra_channels: Default::default(),
            book_conns: 1,
        }
    }
}
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TickflumeConfig {
    pub hl: HlLimitsConfig,
    pub venues: Vec<VenueConfig>,
    pub user: Option<String>,
    pub rec_root: PathBuf,
    pub hl_info_url: String,
}
impl Default for TickflumeConfig {
    fn default() -> Self {
        Self {
            hl: HlLimitsConfig::default(),
            venues: vec![],
            user: None,
            rec_root: "./rec".into(),
            hl_info_url: "https://api.hyperliquid.xyz/info".into(),
        }
    }
}
#[derive(Debug)]
pub struct ConfigError(pub String);
impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for ConfigError {}
pub fn validate_config(cfg: &TickflumeConfig) -> Result<(), ConfigError> {
    let info = reqwest::Url::parse(&cfg.hl_info_url).map_err(|_| ConfigError("info URL".into()))?;
    let local = info.host_str() == Some("127.0.0.1") && info.scheme() == "http";
    if (!local
        && !(info.host_str() == Some("api.hyperliquid.xyz")
            && info.scheme() == "https"
            && info.path() == "/info"))
        || !info.username().is_empty()
        || info.password().is_some()
        || info.query().is_some()
    {
        return Err(ConfigError("public info endpoint required".into()));
    }
    let h = &cfg.hl;
    if !(1..=8).contains(&h.max_connections) || !(1..=950).contains(&h.max_subscriptions) {
        return Err(ConfigError("HL connection/subscription limit".into()));
    }
    if ![h.ping_timeout_s, h.ping_interval_s, h.idle_timeout_s]
        .iter()
        .all(|x| x.is_finite())
        || !(0. < h.ping_timeout_s
            && h.ping_timeout_s < h.ping_interval_s
            && h.ping_interval_s + h.ping_timeout_s < 60.)
        || !(0. < h.idle_timeout_s && h.idle_timeout_s < 60.)
    {
        return Err(ConfigError("invalid heartbeat deadlines".into()));
    }
    for v in &cfg.venues {
        if !(1..=4).contains(&v.book_conns) || (v.book_conns > 1 && v.venue != "gmo") {
            return Err(ConfigError("book_conns: 1..=4 and gmo only".into()));
        }
        if v.channels.iter().chain(v.extra_channels.keys()).any(|c| {
            !HL_COIN_CHANNELS.contains(&c.as_str())
                && !(v.venue == "gmo" && crate::venues::gmo::GMO_CHANNELS.contains(&c.as_str()))
                && !(v.venue == "bitflyer"
                    && crate::venues::bitflyer::BITFLYER_CHANNELS.contains(&c.as_str()))
                && !(v.venue == "coincheck"
                    && crate::venues::coincheck::COINCHECK_CHANNELS.contains(&c.as_str()))
        }) {
            return Err(ConfigError("unknown venue channel".into()));
        }
        let allowed = match v.venue.as_str() {
            "hyperliquid" => "api.hyperliquid.xyz",
            "binance_spot" => "stream.binance.com",
            "binance_fut" => "fstream.binance.com",
            "extended" => "api.starknet.extended.exchange",
            "lighter" => "mainnet.zklighter.elliot.ai",
            "gmo" => "api.coin.z.com",
            "bitflyer" => "ws.lightstream.bitflyer.com",
            "coincheck" => "ws-api.coincheck.com",
            _ => return Err(ConfigError("unknown venue".into())),
        };
        if !v.metadata_url.is_empty() {
            let u = reqwest::Url::parse(&v.metadata_url)
                .map_err(|_| ConfigError("metadata URL".into()))?;
            let local = u.host_str() == Some("127.0.0.1") && u.scheme() == "http";
            let public = match v.venue.as_str() {
                "lighter" => {
                    u.host_str() == Some("mainnet.zklighter.elliot.ai")
                        && u.path() == "/api/v1/orderBookDetails"
                }
                "binance_spot" => {
                    u.host_str() == Some("api.binance.com") && u.path() == "/api/v3/depth"
                }
                "binance_fut" => {
                    u.host_str() == Some("fapi.binance.com") && u.path() == "/fapi/v1/depth"
                }
                "coincheck" => {
                    u.host_str() == Some("coincheck.com") && u.path() == "/api/order_books"
                }
                _ => false,
            };
            if (!local && !(public && u.scheme() == "https"))
                || !u.username().is_empty()
                || u.password().is_some()
                || u.query().is_some()
            {
                return Err(ConfigError("public metadata endpoint required".into()));
            }
        }
        if !v.url.is_empty() {
            let u = reqwest::Url::parse(&v.url).map_err(|_| ConfigError("invalid URL".into()))?;
            let local = u.host_str() == Some("127.0.0.1") && u.scheme() == "ws";
            if !local && (u.host_str() != Some(allowed) || u.scheme() != "wss") {
                return Err(ConfigError("public WS endpoint required".into()));
            }
            if !u.username().is_empty()
                || u.password().is_some()
                || u.query().is_some()
                || (v.venue == "extended" && u.path() != "/stream.extended.exchange/v1")
                || (v.venue == "lighter" && u.path() != "/stream")
                || (!local && v.venue == "bitflyer" && u.path() != "/json-rpc")
                || (!local && v.venue == "coincheck" && u.path() != "/")
            {
                return Err(ConfigError(
                    "public endpoint only; no credentials or account path".into(),
                ));
            }
        }
    }
    Ok(())
}
