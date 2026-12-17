use super::*;
pub fn subscriptions(coins: &[String]) -> Vec<Value> {
    let streams: Vec<_> = coins
        .iter()
        .flat_map(|c| {
            ["bookTicker", "aggTrade", "depth@100ms"].map(|ch| format!("{}@{ch}", c.to_lowercase()))
        })
        .collect();
    vec![json!({"method":"SUBSCRIBE","params":streams,"id":1})]
}
pub fn normalize(msg: &Value) -> Vec<Update> {
    let d = msg.get("data").unwrap_or(msg);
    let coin = d["s"].as_str().unwrap_or("");
    let ch = d["e"].as_str().unwrap_or(if d.get("b").is_some() {
        "bookTicker"
    } else {
        ""
    });
    let mut u = update(
        match ch {
            "bookTicker" => "bbo",
            "aggTrade" => "trades",
            "depthUpdate" => "l2Book",
            _ => return vec![],
        },
        coin,
        d.clone(),
        d["E"].clone(),
    );
    if ch == "depthUpdate" {
        u.book = Some(BookUpdate {
            bid_deltas: vec![],
            ask_deltas: vec![],
            bids: levels(&d["b"], "", ""),
            asks: levels(&d["a"], "", ""),
            snapshot: false,
            seq: d["u"].as_u64(),
            previous: d["pu"].as_u64(),
            first: d["U"].as_u64(),
        });
    }
    if ch == "bookTicker" {
        u.data = json!({"bids":levels(&json!([[d["b"],d["B"]]]),"",""),"asks":levels(&json!([[d["a"],d["A"]]]),"","")});
    }
    vec![u]
}
