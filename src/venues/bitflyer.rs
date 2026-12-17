use super::*;

pub const WS_URL: &str = "wss://ws.lightstream.bitflyer.com/json-rpc";
pub const BITFLYER_CHANNELS: [&str; 4] = ["board_snapshot", "board", "ticker", "executions"];

pub fn channels(v: &[String]) -> Vec<String> {
    let default = v
        .iter()
        .map(String::as_str)
        .eq(crate::config::HL_DEFAULT_CHANNELS);
    let mut out: Vec<String> = Vec::new();
    if !default {
        for ch in v {
            if BITFLYER_CHANNELS.contains(&ch.as_str()) && !out.contains(ch) {
                out.push(ch.clone());
            }
        }
    }
    if out.is_empty() {
        return BITFLYER_CHANNELS.iter().map(|s| s.to_string()).collect();
    }
    // Subscribe to `board_snapshot` before `board` when both are enabled so the initial snapshot
    // arrives before incremental diffs whenever possible.
    if let (Some(snap_i), Some(diff_i)) = (
        out.iter().position(|c| c == "board_snapshot"),
        out.iter().position(|c| c == "board"),
    ) {
        if snap_i > diff_i {
            let snap = out.remove(snap_i);
            out.insert(diff_i, snap);
        }
    }
    out
}

pub fn subscriptions_for(coins: &[String], chans: &[String]) -> Vec<Value> {
    let mut out = Vec::with_capacity(coins.len() * chans.len());
    let mut id = 1u64;
    for coin in coins {
        for ch in chans {
            out.push(json!({
                "jsonrpc": "2.0",
                "method": "subscribe",
                "params": { "channel": format!("lightning_{ch}_{coin}") },
                "id": id,
            }));
            id += 1;
        }
    }
    out
}

pub fn subscriptions(coins: &[String]) -> Vec<Value> {
    let chans: Vec<String> = BITFLYER_CHANNELS.iter().map(|s| s.to_string()).collect();
    subscriptions_for(coins, &chans)
}

pub fn normalize(msg: &Value) -> Vec<Update> {
    if msg["method"].as_str() != Some("channelMessage") {
        return vec![];
    }
    let params = &msg["params"];
    let Some(ch) = params["channel"].as_str() else {
        return vec![];
    };
    let m = &params["message"];
    if let Some(coin) = ch.strip_prefix("lightning_board_snapshot_") {
        if coin.is_empty() || !m.is_object() {
            return vec![];
        }
        let mut u = update("l2Book", coin, m.clone(), Value::Null);
        u.book = Some(BookUpdate {
            bids: levels(&m["bids"], "price", "size"),
            asks: levels(&m["asks"], "price", "size"),
            bid_deltas: vec![],
            ask_deltas: vec![],
            snapshot: true,
            seq: None,
            previous: None,
            first: None,
        });
        return vec![u];
    }
    if let Some(coin) = ch.strip_prefix("lightning_board_") {
        if coin.is_empty() || !m.is_object() {
            return vec![];
        }
        let mut u = update("l2Book", coin, m.clone(), Value::Null);
        u.book = Some(BookUpdate {
            bids: levels(&m["bids"], "price", "size"),
            asks: levels(&m["asks"], "price", "size"),
            bid_deltas: vec![],
            ask_deltas: vec![],
            snapshot: false,
            seq: None,
            previous: None,
            first: None,
        });
        return vec![u];
    }
    if let Some(coin_from_ch) = ch.strip_prefix("lightning_ticker_") {
        let coin = m["product_code"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(coin_from_ch);
        if coin.is_empty() {
            return vec![];
        }
        let bid = number(&m["best_bid"]).filter(|p| *p > 0.).and_then(|p| {
            number(&m["best_bid_size"])
                .or(Some(0.))
                .filter(|q| *q >= 0.)
                .map(|q| (p, q))
        });
        let ask = number(&m["best_ask"]).filter(|p| *p > 0.).and_then(|p| {
            number(&m["best_ask_size"])
                .or(Some(0.))
                .filter(|q| *q >= 0.)
                .map(|q| (p, q))
        });
        if bid.is_none() && ask.is_none() {
            return vec![];
        }
        let bids: Vec<Value> = bid.into_iter().map(|(p, q)| json!([p, q])).collect();
        let asks: Vec<Value> = ask.into_iter().map(|(p, q)| json!([p, q])).collect();
        return vec![update(
            "bbo",
            coin,
            json!({"bids": bids, "asks": asks}),
            m["timestamp"].clone(),
        )];
    }
    if let Some(coin) = ch.strip_prefix("lightning_executions_") {
        if coin.is_empty() {
            return vec![];
        }
        return m
            .as_array()
            .into_iter()
            .flatten()
            .map(|t| update("trades", coin, t.clone(), t["exec_date"].clone()))
            .collect();
    }
    vec![]
}
