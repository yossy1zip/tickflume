use super::*;
pub fn normalize(coin: &str, channel: &str, msg: &Value) -> Vec<Update> {
    let d = &msg["data"];
    if channel == "publicTrades" {
        return d
            .as_array()
            .into_iter()
            .flatten()
            .map(|t| update("trades", coin, t.clone(), msg["ts"].clone()))
            .collect();
    }
    let kind = msg["type"].as_str().unwrap_or("");
    if !["SNAPSHOT", "DELTA"].contains(&kind) {
        return vec![];
    }
    let mut u = update("l2Book", coin, d.clone(), msg["ts"].clone());
    let snapshot = kind == "SNAPSHOT";
    let (bids, bid_deltas) = book_levels(&d["b"], snapshot);
    let (asks, ask_deltas) = book_levels(&d["a"], snapshot);
    u.book = Some(BookUpdate {
        bids,
        asks,
        bid_deltas,
        ask_deltas,
        snapshot,
        seq: msg["seq"].as_u64(),
        previous: msg["seq"].as_u64().and_then(|s| s.checked_sub(1)),
        first: None,
    });
    vec![u]
}

type PriceLevels = Vec<(f64, f64)>;

// `c` is an absolute level size; on DELTA messages without `c`, `q` is a signed relative delta applied in state.
fn book_levels(rows: &Value, snapshot: bool) -> (PriceLevels, PriceLevels) {
    let mut absolute = vec![];
    let mut relative = vec![];
    for row in rows.as_array().into_iter().flatten() {
        let Some(p) = number(&row["p"]).filter(|p| *p > 0.) else {
            continue;
        };
        if let Some(c) = number(&row["c"]) {
            if c >= 0. {
                absolute.push((p, c));
            }
        } else if let Some(q) = number(&row["q"]) {
            if snapshot {
                if q >= 0. {
                    absolute.push((p, q));
                }
            } else {
                relative.push((p, q));
            }
        }
    }
    (absolute, relative)
}
