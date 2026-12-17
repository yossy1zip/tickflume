use super::*;
pub fn normalize(msg: &Value) -> Vec<Update> {
    let ch = msg["channel"].as_str().unwrap_or("");
    let coin = ch.split([':', '/']).nth(1).unwrap_or("");
    let kind = msg["type"].as_str().unwrap_or("");
    if kind.ends_with("/trade") {
        // Skip the initial `subscribed/trade` backfill snapshot (historical trades and liquidations);
        // raw frames are still captured by the recorder before normalization.
        if kind.starts_with("subscribed/") {
            return vec![];
        }
        return msg["trades"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|t| update("trades", coin, t.clone(), t["timestamp"].clone()))
            .collect();
    }
    if !kind.ends_with("/order_book") {
        return vec![];
    }
    let d = &msg["order_book"];
    let mut u = update("l2Book", coin, d.clone(), msg["timestamp"].clone());
    u.book = Some(BookUpdate {
        bid_deltas: vec![],
        ask_deltas: vec![],
        bids: levels(&d["bids"], "price", "size"),
        asks: levels(&d["asks"], "price", "size"),
        snapshot: kind == "subscribed/order_book",
        seq: d["nonce"].as_u64(),
        previous: d["begin_nonce"].as_u64(),
        first: None,
    });
    vec![u]
}
/// Maximum symbols per Lighter WS connection (2 subscriptions each, staying under the 100-sub limit).
pub const LIGHTER_COINS_PER_CONN: usize = 30;
pub type Group = (
    Vec<Value>,
    std::collections::HashMap<String, String>,
    Vec<String>,
);
/// Resolve `market_id` for each requested symbol from `orderBookDetails` and split into per-connection
/// `(subscriptions, market_id -> symbol, symbols)` groups. Unknown symbols return an error.
pub fn groups(meta: &Value, coins: &[String]) -> Result<Vec<Group>, Box<dyn std::error::Error>> {
    let rows = meta["order_book_details"].as_array().ok_or("metadata")?;
    let mut out = vec![];
    for chunk in coins.chunks(LIGHTER_COINS_PER_CONN) {
        let mut subs = vec![];
        let mut ids = std::collections::HashMap::new();
        for coin in chunk {
            let row = rows
                .iter()
                .find(|r| r["symbol"].as_str() == Some(coin))
                .ok_or_else(|| format!("missing market {coin}"))?;
            let id = row["market_id"].as_u64().ok_or("market_id")?;
            ids.insert(id.to_string(), coin.clone());
            for channel in ["order_book", "trade"] {
                subs.push(
                    serde_json::json!({"type":"subscribe","channel":format!("{channel}/{id}")}),
                );
            }
        }
        out.push((subs, ids, chunk.to_vec()));
    }
    Ok(out)
}
