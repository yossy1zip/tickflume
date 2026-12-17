use super::*;
/// Supported GMO public channels. Defaults to `ticker` when no GMO-specific channels are listed.
pub const GMO_CHANNELS: [&str; 3] = ["ticker", "orderbooks", "trades"];
pub fn channels(v: &[String]) -> Vec<String> {
    // Fall back to `ticker` when `channels` still holds the default Hyperliquid channel set.
    let default = v
        .iter()
        .map(String::as_str)
        .eq(crate::config::HL_DEFAULT_CHANNELS);
    let c: Vec<String> = v
        .iter()
        .filter(|_| !default)
        .filter(|c| GMO_CHANNELS.contains(&c.as_str()))
        .cloned()
        .collect();
    if c.is_empty() {
        vec!["ticker".into()]
    } else {
        c
    }
}
pub fn subscriptions_for(coins: &[String], chans: &[String]) -> Vec<Value> {
    coins
        .iter()
        .flat_map(|coin| {
            chans
                .iter()
                .map(move |ch| json!({"command":"subscribe","channel":ch,"symbol":coin}))
        })
        .collect()
}
pub fn subscriptions(coins: &[String]) -> Vec<Value> {
    subscriptions_for(coins, &["orderbooks".into(), "trades".into()])
}
/// Summarize full GMO orderbook snapshots into cumulative depth bands (5..=400 bps from mid).
pub const REST_BOOK: &str = "https://api.coin.z.com/public/v1/orderbooks";
pub const BOOK_REST_GAP_S: f64 = 5.0;
pub const BOOK_BANDS_BP: [u32; 7] = [5, 10, 25, 50, 100, 200, 400];
pub fn book_summary(msg: &Value) -> Option<Value> {
    let bids = levels(&msg["bids"], "price", "size");
    let asks = levels(&msg["asks"], "price", "size");
    book_summary_from_levels(
        &bids,
        &asks,
        msg["symbol"].as_str(),
        &msg["timestamp"],
        msg.get("via").and_then(Value::as_str).unwrap_or("ws"),
    )
}
pub(crate) fn book_summary_from_levels(
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    symbol: Option<&str>,
    timestamp: &Value,
    via: &str,
) -> Option<Value> {
    let bb = bids.iter().map(|x| x.0).fold(f64::NAN, f64::max);
    let ba = asks.iter().map(|x| x.0).fold(f64::NAN, f64::min);
    if !(bb > 0. && ba > 0.) {
        return None;
    }
    let mid = (bb + ba) / 2.;
    let mut bid_edges = [0.0f64; 7];
    let mut ask_edges = [0.0f64; 7];
    for (i, &b) in BOOK_BANDS_BP.iter().enumerate() {
        bid_edges[i] = mid * (1. - b as f64 / 1e4) * (1. - 1e-12);
        ask_edges[i] = mid * (1. + b as f64 / 1e4) * (1. + 1e-12);
    }
    let mut bid_sums = [-0.0f64; 7];
    let mut bq0 = -0.0f64;
    for &(p, q) in bids {
        if p == bb {
            bq0 += q;
        }
        for i in 0..7 {
            if p >= bid_edges[i] {
                bid_sums[i] += q;
            }
        }
    }
    let mut ask_sums = [-0.0f64; 7];
    let mut aq0 = -0.0f64;
    for &(p, q) in asks {
        if p == ba {
            aq0 += q;
        }
        for i in 0..7 {
            if p <= ask_edges[i] {
                ask_sums[i] += q;
            }
        }
    }
    let bid_q: Vec<f64> = bid_sums.iter().map(|&q| (q * 1e6).round() / 1e6).collect();
    let ask_q: Vec<f64> = ask_sums.iter().map(|&q| (q * 1e6).round() / 1e6).collect();
    Some(json!({
        "channel": "orderbooks_sum",
        "symbol": symbol,
        "timestamp": timestamp,
        "bb": bb, "ba": ba,
        "bq0": bq0,
        "aq0": aq0,
        "bands_bp": BOOK_BANDS_BP,
        "bid_q": bid_q,
        "ask_q": ask_q,
        "n_bid": bids.len(), "n_ask": asks.len(),
        "via": via,
    }))
}
#[cfg(test)]
mod book_summary_tests {
    use super::*;
    #[test]
    fn bands_are_cumulative_from_mid() {
        let m = json!({"channel":"orderbooks","symbol":"BTC_JPY","timestamp":"t",
            "bids":[{"price":"9990","size":"1"},{"price":"9900","size":"2"},{"price":"9000","size":"5"}],
            "asks":[{"price":"10010","size":"0.5"},{"price":"10100","size":"3"}]});
        let s = book_summary(&m).unwrap();
        assert_eq!(s["bb"], 9990.0);
        assert_eq!(s["ba"], 10010.0);
        // mid=10000: within 5bp (>=9995) -> 0; within 10bp (>=9990) -> 1; within 100bp (>=9900) -> 3; within 400bp (>=9600) -> 3
        assert_eq!(s["bid_q"], json!([0.0, 1.0, 1.0, 1.0, 3.0, 3.0, 3.0]));
        assert_eq!(s["ask_q"], json!([0.0, 0.5, 0.5, 0.5, 3.5, 3.5, 3.5]));
        assert_eq!(s["bq0"], 1.0);
    }
    #[test]
    fn empty_side_gives_none() {
        assert!(book_summary(&json!({"bids":[],"asks":[{"price":"1","size":"1"}]})).is_none());
    }
}
pub const REST_TICKER: &str = "https://api.coin.z.com/public/v1/ticker";
pub fn normalize(msg: &Value) -> Vec<Update> {
    let ch = msg["channel"].as_str().unwrap_or("");
    let mut u = update(
        match ch {
            "orderbooks" => "l2Book",
            "trades" => "trades",
            "ticker" => "bbo",
            _ => return vec![],
        },
        msg["symbol"].as_str().unwrap_or(""),
        msg.clone(),
        msg["timestamp"].clone(),
    );
    if ch == "ticker" {
        let (Some(b), Some(a)) = (number(&msg["bid"]), number(&msg["ask"])) else {
            return vec![];
        };
        if b <= 0. || a <= 0. {
            return vec![];
        }
        u.data = json!({"bids":[[b,0.]],"asks":[[a,0.]],"last":number(&msg["last"]),"status":msg.get("status"),"via":msg.get("via").cloned().unwrap_or(json!("ws"))});
    }
    if ch == "orderbooks" {
        u.book = Some(BookUpdate {
            bid_deltas: vec![],
            ask_deltas: vec![],
            bids: levels(&msg["bids"], "price", "size"),
            asks: levels(&msg["asks"], "price", "size"),
            snapshot: true,
            seq: None,
            previous: None,
            first: None,
        });
    }
    vec![u]
}
/// Fetch all available spot and leverage symbols from GMO's public REST ticker endpoint.
pub async fn all_symbols(
    http: &reqwest::Client,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let v: Value = http
        .get(REST_TICKER)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut out: Vec<String> = v["data"]
        .as_array()
        .ok_or("gmo ticker")?
        .iter()
        .filter_map(|r| r["symbol"].as_str().map(String::from))
        .collect();
    out.sort();
    if out.is_empty() {
        return Err("gmo ticker empty".into());
    }
    Ok(out)
}

/// Static fallback symbol list used when GMO's public ticker API is unavailable (e.g. during
/// scheduled maintenance) and no local cache file exists yet.
pub const FALLBACK_SYMBOLS: [&str; 34] = [
    "ADA", "ADA_JPY", "ASTR", "ATOM", "ATOM_JPY", "BCH", "BCH_JPY", "BNB", "BNB_JPY", "BTC",
    "BTC_JPY", "DOGE", "DOGE_JPY", "DOT", "DOT_JPY", "ETH", "ETH_JPY", "FCR", "LINK", "LINK_JPY",
    "LTC", "LTC_JPY", "MNT", "MNT_JPY", "NAC", "SOL", "SOL_JPY", "SUI", "SUI_JPY", "WILD", "XLM",
    "XLM_JPY", "XRP", "XRP_JPY",
];
pub fn symbols_cache_path() -> String {
    std::env::var("GMO_SYMBOLS_CACHE").unwrap_or_else(|_| "./gmo_symbols.txt".into())
}
pub async fn symbols_or_cached(http: &reqwest::Client) -> Vec<String> {
    let path = symbols_cache_path();
    match all_symbols(http).await {
        Ok(v) => {
            let _ = std::fs::write(&path, v.join("\n"));
            v
        }
        Err(e) => {
            let cached: Vec<String> = std::fs::read_to_string(&path)
                .map(|s| {
                    s.lines()
                        .map(str::trim)
                        .filter(|x| !x.is_empty())
                        .map(String::from)
                        .collect()
                })
                .unwrap_or_default();
            let v = if cached.is_empty() {
                FALLBACK_SYMBOLS.iter().map(|s| s.to_string()).collect()
            } else {
                cached
            };
            eprintln!(
                "tickflume gmo symbol fetch failed ({e}); starting with {} fallback symbols",
                v.len()
            );
            v
        }
    }
}

/// Cross-process file lock that enforces GMO's >=1.1s spacing between public WS subscribe messages
/// on the same host (file contents hold the last subscribe UNIX timestamp).
pub mod sublock {
    use fs2::FileExt;
    use std::io::{Read, Seek, SeekFrom, Write};
    pub const GAP_S: f64 = 1.1;
    pub fn path() -> String {
        std::env::var("GMO_WS_SUB_LOCK").unwrap_or_else(|_| "./gmo-ws-subscribe.lock".into())
    }
    pub enum Gate {
        Go(Option<std::fs::File>),
        Wait(f64),
    }
    pub fn try_gate(path: &str, now: f64) -> Gate {
        let Ok(mut f) = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)
        else {
            return Gate::Go(None);
        };
        if f.try_lock_exclusive().is_err() {
            return Gate::Wait(0.2);
        }
        let mut s = String::new();
        let last = f
            .seek(SeekFrom::Start(0))
            .ok()
            .and_then(|_| f.read_to_string(&mut s).ok())
            .and_then(|_| s.trim().parse::<f64>().ok())
            .unwrap_or(0.);
        let wait = (last + GAP_S - now).clamp(0., GAP_S);
        if wait > 0. {
            let _ = FileExt::unlock(&f);
            return Gate::Wait(wait);
        }
        Gate::Go(Some(f))
    }
    pub fn mark(f: Option<std::fs::File>, now: f64) {
        if let Some(mut f) = f {
            let _ = f.set_len(0);
            let _ = f.write_all(now.to_string().as_bytes());
            let _ = f.flush();
            let _ = FileExt::unlock(&f);
        }
    }
}
