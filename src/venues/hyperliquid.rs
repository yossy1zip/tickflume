use super::*;
use crate::config::{ConfigError, HlLimitsConfig};
use std::collections::BTreeSet;
pub fn subscriptions(v: &VenueConfig, user: Option<&str>) -> Vec<Value> {
    subscriptions_with_mids_dexes(v, user, &v.dexes)
}
/// Build Hyperliquid subscriptions using an explicit list of dexes for `allMids` (used to detect
/// newly listed perp markets across all dexes).
pub fn subscriptions_with_mids_dexes(
    v: &VenueConfig,
    user: Option<&str>,
    mids_dexes: &[String],
) -> Vec<Value> {
    let mut subs = vec![];
    let mut seen_mids = std::collections::HashSet::new();
    for dex in mids_dexes {
        if seen_mids.insert(dex.clone()) {
            subs.push(json!({"type":"allMids","dex":if dex=="main" {""} else {dex}}));
        }
    }
    subs.push(json!({"type":"allDexsAssetCtxs"}));
    let mut seen = std::collections::HashSet::new();
    let pairs = v
        .coins
        .iter()
        .flat_map(|coin| v.channels.iter().map(move |ch| (ch, coin)))
        .chain(
            v.extra_channels
                .iter()
                .flat_map(|(ch, coins)| coins.iter().map(move |coin| (ch, coin))),
        );
    for (channel, coin) in pairs {
        if seen.insert((channel.clone(), coin.clone())) {
            subs.push(json!({"type":channel,"coin":coin}));
        }
    }
    if let Some(user) = user {
        for dex in &v.dexes {
            for channel in ["clearinghouseState", "openOrders"] {
                subs.push(json!({"type":channel,"user":user,"dex":if dex=="main" {""} else {dex}}));
            }
        }
        for channel in [
            "spotState",
            "userFills",
            "orderUpdates",
            "userEvents",
            "webData3",
        ] {
            subs.push(json!({"type":channel,"user":user}));
        }
    }
    subs.into_iter()
        .map(|s| json!({"method":"subscribe","subscription":s}))
        .collect()
}
pub fn distribute(
    subs: Vec<Value>,
    limits: &HlLimitsConfig,
) -> Result<Vec<Vec<Value>>, ConfigError> {
    if limits.max_connections == 0
        || limits.max_connections > 8
        || limits.max_subscriptions > 950
        || subs.len() > limits.max_subscriptions
    {
        return Err(ConfigError("HL subscriptions exceed budget".into()));
    }
    let n = limits.max_connections.min(subs.len());
    let mut out = vec![vec![]; n];
    for (i, s) in subs.into_iter().enumerate() {
        out[i % n].push(s);
    }
    Ok(out)
}
pub fn normalize(msg: &Value) -> Vec<Update> {
    let Some(ch) = msg["channel"].as_str() else {
        return vec![];
    };
    let d = &msg["data"];
    if d.is_null() {
        return vec![];
    }
    if ch == "trades" {
        return d
            .as_array()
            .into_iter()
            .flatten()
            .map(|t| {
                update(
                    ch,
                    t["coin"].as_str().unwrap_or(""),
                    t.clone(),
                    t["time"].clone(),
                )
            })
            .collect();
    }
    let mut u = update(
        ch,
        d["coin"].as_str().unwrap_or(""),
        d.clone(),
        d["time"].clone(),
    );
    if ch == "l2Book" {
        u.book = Some(BookUpdate {
            bid_deltas: vec![],
            ask_deltas: vec![],
            bids: levels(&d["levels"][0], "px", "sz"),
            asks: levels(&d["levels"][1], "px", "sz"),
            snapshot: true,
            seq: None,
            previous: None,
            first: None,
        });
    }
    if ch == "bbo" {
        u.data = json!({"bids":levels(&json!([d["bbo"][0]]),"px","sz"),"asks":levels(&json!([d["bbo"][1]]),"px","sz")});
    }
    vec![u]
}

/// Decide whether a trade from the initial post-subscribe `trades` message should be forwarded.
///
/// On reconnect, Hyperliquid replays recent historical trades in the first `trades` message without
/// marking them as a snapshot. Trades at or before the latest forwarded `(time_ms, tid)` watermark
/// are dropped. When `max_age_ms` is set, even unseen trades older than `max_age_ms` are skipped.
/// Trades missing `time` or `tid` are forwarded unchanged. This filter is only applied to the
/// initial snapshot message per connection, never to subsequent live trade messages.
pub(crate) fn snapshot_trade_keep_parts(
    mark: Option<(i64, &[u64])>,
    time_ms: Option<i64>,
    tid: Option<u64>,
    now_ms: i64,
    max_age_ms: Option<i64>,
) -> bool {
    let (Some(time_ms), Some(tid)) = (time_ms, tid) else {
        return true;
    };
    if let Some((t, tids)) = mark {
        if time_ms < t || (time_ms == t && tids.contains(&tid)) {
            return false;
        }
    }
    max_age_ms.is_none_or(|a| now_ms - time_ms <= a)
}
pub fn snapshot_trade_keep(
    mark: Option<(i64, &[u64])>,
    trade: &Value,
    now_ms: i64,
    max_age_ms: Option<i64>,
) -> bool {
    snapshot_trade_keep_parts(
        mark,
        trade["time"].as_i64(),
        trade["tid"].as_u64(),
        now_ms,
        max_age_ms,
    )
}

/// Extract non-main perp dex names from a `perpDexs` info response (`[null, {"name": "xyz", ...}]`).
pub fn perp_dex_names(info: &Value) -> Vec<String> {
    info.as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| r.get("name").and_then(|n| n.as_str()))
        .filter(|n| !n.is_empty() && *n != "main")
        .map(String::from)
        .collect()
}

/// Return newly observed perp coin names from an `allMids` payload.
/// The first `allMids` message per dex seeds `known` as a baseline and returns empty.
/// Entries with `null` values are skipped until they receive a non-null mid price.
pub fn new_listing_coins(
    data: &Value,
    seeded: &mut BTreeSet<String>,
    known: &mut BTreeSet<(String, String)>,
) -> Vec<String> {
    let dex = data["dex"].as_str().unwrap_or("");
    let dex = if dex == "main" { "" } else { dex };
    let Some(mids) = data["mids"].as_object() else {
        return vec![];
    };
    let first_snapshot = seeded.insert(dex.to_string());
    let mut out = vec![];
    for (coin, val) in mids {
        if val.is_null() {
            continue;
        }
        // Auto-subscribe only to perp symbols. Spot indices (`@1003`, `PAIR/USDC`) and outcome
        // markets (`#...`) can cause Hyperliquid to drop the WS connection on `l2Book` subscribe;
        // configure spot books explicitly in `extra_channels` if needed.
        if coin.starts_with('#') || coin.starts_with('@') || coin.contains('/') {
            continue;
        }
        if known.insert((dex.to_string(), coin.clone())) && !first_snapshot {
            out.push(coin.clone());
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Build subscribe payloads for newly discovered coins, skipping already subscribed `(channel, coin)` pairs.
pub fn new_listing_subs(
    coins: &[String],
    channels: &[&str],
    subscribed: &mut BTreeSet<(String, String)>,
) -> Vec<Value> {
    let mut out = vec![];
    for coin in coins {
        for ch in channels {
            if subscribed.insert((ch.to_string(), coin.clone())) {
                out.push(json!({"method":"subscribe","subscription":{"type":*ch,"coin":coin}}));
            }
        }
    }
    out
}
