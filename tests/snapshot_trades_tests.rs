//! Verify that initial trade replay snapshots on reconnect are filtered rather than forwarded as live trades.
use serde_json::json;
use tickflume::{
    state::HubState,
    venues::{hyperliquid::snapshot_trade_keep, normalize},
};

fn hl_msg(trades: serde_json::Value) -> serde_json::Value {
    json!({"channel":"trades","data":trades})
}
fn tr(coin: &str, time: i64, tid: u64, px: &str) -> serde_json::Value {
    json!({"coin":coin,"side":"B","px":px,"sz":"1","time":time,"tid":tid,"hash":"0x0"})
}

#[test]
fn keep_rule_dedupes_and_optional_age() {
    let now = 10_000_000;
    let tids = [7u64, 8];
    let mark = Some((now - 60_000, &tids[..]));
    // Drop previously forwarded trades (earlier timestamp, or same timestamp and matching tid).
    assert!(!snapshot_trade_keep(
        mark,
        &tr("SOL", now - 3_600_000, 1, "1"),
        now,
        None
    ));
    assert!(!snapshot_trade_keep(
        mark,
        &tr("SOL", now - 60_000, 7, "1"),
        now,
        None
    ));
    // By default, forward unseen trades (same timestamp with new tid, or newer timestamp during disconnect).
    assert!(snapshot_trade_keep(
        mark,
        &tr("SOL", now - 60_000, 9, "1"),
        now,
        None
    ));
    assert!(snapshot_trade_keep(
        mark,
        &tr("SOL", now - 30_000, 10, "1"),
        now,
        None
    ));
    // With max_age_ms configured, drop unseen trades older than the threshold.
    assert!(!snapshot_trade_keep(
        mark,
        &tr("SOL", now - 30_000, 10, "1"),
        now,
        Some(5_000)
    ));
    assert!(snapshot_trade_keep(
        mark,
        &tr("SOL", now - 4_000, 11, "1"),
        now,
        Some(5_000)
    ));
    // On cold start (no watermark): forward by default, or drop stale trades when max_age_ms is set.
    assert!(snapshot_trade_keep(
        None,
        &tr("SOL", now - 3_600_000, 1, "1"),
        now,
        None
    ));
    assert!(!snapshot_trade_keep(
        None,
        &tr("SOL", now - 3_600_000, 1, "1"),
        now,
        Some(5_000)
    ));
    // Forward trades missing time or tid since age/duplication cannot be determined.
    assert!(snapshot_trade_keep(
        mark,
        &json!({"coin":"SOL","px":"1"}),
        now,
        Some(5_000)
    ));
}

#[test]
fn reconnect_resend_is_not_streamed_again() {
    let s = HubState::new(None, String::new());
    let mut rx = s.events.subscribe();
    s.connection("hyperliquid:0", "hyperliquid", true, 1, 1.);
    let now = 1_797_285_000_000i64;
    // Live trades observed while connected (30m ago, 10m ago, 2s ago).
    let live = hl_msg(json!([
        tr("ETH", now - 1_800_000, 101, "2000.0"),
        tr("ETH", now - 600_000, 102, "2001.0"),
        tr("ETH", now - 2_000, 103, "2002.0")
    ]));
    for u in normalize("hyperliquid", "", "", &live) {
        s.apply("hyperliquid:0", "hyperliquid", u, 1., 1).unwrap();
    }
    for _ in 0..3 {
        rx.try_recv().unwrap();
    }
    // Reconnect: Hyperliquid replays the recent trades (3 already seen + 1 new while disconnected).
    s.connection("hyperliquid:0", "hyperliquid", false, 0, 2.);
    s.connection("hyperliquid:0", "hyperliquid", true, 1, 3.);
    let resend = hl_msg(json!([
        tr("ETH", now - 1_000, 104, "2003.0"),
        tr("ETH", now - 2_000, 103, "2002.0"),
        tr("ETH", now - 600_000, 102, "2001.0"),
        tr("ETH", now - 1_800_000, 101, "2000.0")
    ]));
    let ups = s.hl_snapshot_trades(
        "hyperliquid:0",
        "hyperliquid",
        normalize("hyperliquid", "", "", &resend),
        now,
        None,
    );
    assert_eq!(ups.len(), 1);
    assert_eq!(ups[0].data["tid"], 104);
    for u in ups {
        s.apply("hyperliquid:0", "hyperliquid", u, 4., 4).unwrap();
    }
    assert_eq!(rx.try_recv().unwrap()["data"]["tid"], 104);
    assert!(rx.try_recv().is_err());
    // Replayed trades are not re-inserted into the HTTP /v1/trades ring buffer.
    let rows = s.trades("hyperliquid", "ETH", 100)["data"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(rows.len(), 1);
    // Dropped count is tracked in connection stats.
    assert_eq!(
        s.stats()["connections"]["hyperliquid:0"]["snapshot_trades_dropped_n"],
        3
    );
    // On cold start with a 5s max age, older snapshot trades are filtered out.
    let ups = s.hl_snapshot_trades(
        "hyperliquid:0",
        "hyperliquid",
        normalize(
            "hyperliquid",
            "",
            "",
            &hl_msg(json!([
                tr("SOL", now - 3_000_000, 1, "100.0"),
                tr("SOL", now - 1_000, 2, "100.5")
            ])),
        ),
        now,
        Some(5.0),
    );
    assert_eq!(
        ups.iter()
            .map(|u| u.data["tid"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![2]
    );
}

#[test]
fn lighter_subscribed_trade_snapshot_is_dropped() {
    let snap = json!({"type":"subscribed/trade","channel":"trade:1","trades":[{"price":"100","size":"1","timestamp":1}],"liquidation_trades":[{"price":"90","size":"1","timestamp":1}]});
    assert!(normalize("lighter", "", "", &snap).is_empty());
    let upd = json!({"type":"update/trade","channel":"trade:1","trades":[{"price":"100","size":"1","timestamp":2}]});
    assert_eq!(normalize("lighter", "", "", &upd).len(), 1);
}
