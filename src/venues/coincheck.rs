use super::*;

pub const WS_URL: &str = "wss://ws-api.coincheck.com/";
pub const REST_ORDER_BOOKS: &str = "https://coincheck.com/api/order_books";
pub const COINCHECK_CHANNELS: [&str; 2] = ["orderbook", "trades"];

pub fn channels(v: &[String]) -> Vec<String> {
    let default = v
        .iter()
        .map(String::as_str)
        .eq(crate::config::HL_DEFAULT_CHANNELS);
    let mut out: Vec<String> = Vec::new();
    if !default {
        for ch in v {
            if COINCHECK_CHANNELS.contains(&ch.as_str()) && !out.contains(ch) {
                out.push(ch.clone());
            }
        }
    }
    if out.is_empty() {
        COINCHECK_CHANNELS.iter().map(|s| s.to_string()).collect()
    } else {
        out
    }
}

pub fn subscriptions_for(coins: &[String], chans: &[String]) -> Vec<Value> {
    coins
        .iter()
        .flat_map(|coin| {
            let pair = coin.to_lowercase();
            chans
                .iter()
                .map(move |ch| json!({"type": "subscribe", "channel": format!("{pair}-{ch}")}))
        })
        .collect()
}

pub fn subscriptions(coins: &[String]) -> Vec<Value> {
    let chans: Vec<String> = COINCHECK_CHANNELS.iter().map(|s| s.to_string()).collect();
    subscriptions_for(coins, &chans)
}

fn value_as_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

pub(crate) fn normalize_trade_row(row: &[Value]) -> Option<(String, Value, Value)> {
    if row.len() < 6 {
        return None;
    }
    let ts = row[0].clone();
    let id = value_as_string(&row[1])?;
    let pair = row[2].as_str().filter(|s| !s.is_empty())?.to_lowercase();
    let price = number(&row[3]).filter(|p| *p > 0.)?;
    let size = number(&row[4]).filter(|q| *q >= 0.)?;
    let side = row[5].as_str().filter(|s| !s.is_empty())?;
    let taker_order_id = row.get(6).and_then(value_as_string);
    let maker_order_id = row.get(7).and_then(value_as_string);
    let data = json!({
        "id": id,
        "maker_order_id": maker_order_id,
        "pair": pair,
        "price": price,
        "side": side,
        "size": size,
        "taker_order_id": taker_order_id,
        "timestamp": ts,
    });
    Some((pair, data, ts))
}

pub fn normalize(msg: &Value) -> Vec<Update> {
    let Some(arr) = msg.as_array() else {
        return vec![];
    };
    let Some(first) = arr.first() else {
        return vec![];
    };
    if let Some(pair) = first.as_str() {
        let pair = pair.to_lowercase();
        let Some(body) = arr.get(1).filter(|v| v.is_object()) else {
            return vec![];
        };
        if pair.is_empty() {
            return vec![];
        }
        let mut u = update(
            "l2Book",
            &pair,
            body.clone(),
            body["last_update_at"].clone(),
        );
        u.book = Some(BookUpdate {
            bids: levels(&body["bids"], "", ""),
            asks: levels(&body["asks"], "", ""),
            bid_deltas: vec![],
            ask_deltas: vec![],
            snapshot: false,
            seq: None,
            previous: None,
            first: None,
        });
        return vec![u];
    }
    if first.is_array() {
        return arr
            .iter()
            .filter_map(|row| row.as_array().and_then(|cols| normalize_trade_row(cols)))
            .map(|(pair, data, ts)| update("trades", &pair, data, ts))
            .collect();
    }
    vec![]
}
