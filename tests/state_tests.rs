use serde_json::{json, Value};
use std::collections::HashMap;
use tickflume::{
    state::HubState,
    venues::{normalize, BookUpdate, Update},
};
#[test]
fn snapshots_deltas_gaps_and_reconnect_clear() {
    let s = HubState::new(None, String::new());
    s.connection("x", "lighter", true, 2, 1.);
    let u = |snapshot, seq, prev, bids| Update {
        channel: "l2Book".into(),
        coin: "BTC".into(),
        data: json!({}),
        ex_ts: Value::Null,
        book: Some(BookUpdate {
            bid_deltas: vec![],
            ask_deltas: vec![],
            bids,
            asks: vec![(101., 1.)],
            snapshot,
            seq: Some(seq),
            previous: prev,
            first: None,
        }),
    };
    s.apply("x", "lighter", u(true, 1, None, vec![(100., 1.)]), 1., 1)
        .unwrap();
    s.apply(
        "x",
        "lighter",
        u(false, 2, Some(1), vec![(100., 0.), (99., 3.)]),
        2.,
        2,
    )
    .unwrap();
    assert_eq!(
        s.book("lighter", "BTC", 1)["data"]["bids"],
        json!([[99., 3.]])
    );
    assert!(s
        .apply("x", "lighter", u(false, 4, Some(3), vec![]), 3., 3)
        .is_err());
    assert!(s.book("lighter", "BTC", 20)["data"].is_null());
    s.connection("x", "lighter", false, 0, 4.);
    assert!(s.book("lighter", "BTC", 20)["data"].is_null());
}
#[test]
fn fill_ring_deduplicates_and_isolates_users() {
    let s = HubState::new(Some("0xabc".into()), String::new());
    s.connection("h", "hyperliquid", true, 1, 1.);
    let fills: Vec<_> = (0..5001)
        .map(|n| json!({"coin":"BTC","tid":n,"time":n}))
        .collect();
    for _ in 0..2 {
        for u in normalize(
            "hyperliquid",
            "",
            "",
            &json!({"channel":"userFills","data":{"user":"0xabc","fills":fills}}),
        ) {
            s.apply("h", "hyperliquid", u, 2., 2).unwrap();
        }
    }
    let p = HashMap::from([("start_ms".into(), "1".into())]);
    let row = s.cached("fills", "main", "0xabc", &p);
    assert_eq!(row["data"].as_array().unwrap().len(), 5000);
    assert!(s.cached("fills", "main", "0xdef", &p)["data"].is_null());
    assert!(s.cached("fills", "main", "0xabc", &HashMap::new())["data"].is_null());
}
#[test]
fn all_venue_normalizers() {
    for (venue, coin, channel, msg) in [
        (
            "hyperliquid",
            "",
            "",
            json!({"channel":"l2Book","data":{"coin":"xyz:BTC","levels":[[{"px":"100","sz":"1"}],[{"px":"101","sz":"2"}]]}}),
        ),
        (
            "binance_spot",
            "",
            "",
            json!({"data":{"e":"depthUpdate","s":"BTCUSDT","U":2,"u":2,"b":[["100","1"]],"a":[["101","2"]]}}),
        ),
        (
            "extended",
            "BTC-USD",
            "orderbooks",
            json!({"type":"SNAPSHOT","seq":1,"data":{"b":[{"p":"100","q":"1"}],"a":[{"p":"101","q":"2"}]}}),
        ),
        (
            "lighter",
            "",
            "",
            json!({"type":"subscribed/order_book","channel":"order_book:1","order_book":{"nonce":1,"bids":[{"price":"100","size":"1"}],"asks":[{"price":"101","size":"2"}]}}),
        ),
        (
            "gmo",
            "",
            "",
            json!({"channel":"orderbooks","symbol":"BTC_JPY","bids":[{"price":"100","size":"1"}],"asks":[{"price":"101","size":"2"}]}),
        ),
        (
            "bitflyer",
            "",
            "",
            json!({"jsonrpc":"2.0","method":"channelMessage","params":{"channel":"lightning_board_snapshot_BTC_JPY","message":{"bids":[{"price":100.0,"size":1.0}],"asks":[{"price":101.0,"size":2.0}]}}}),
        ),
        (
            "coincheck",
            "",
            "",
            json!(["btc_jpy",{"bids":[["100.0","1.0"]],"asks":[["101.0","2.0"]],"last_update_at":"1767225600"}]),
        ),
    ] {
        let rows = normalize(venue, coin, channel, &msg);
        assert_eq!(rows.len(), 1, "{venue}");
        let b = rows[0].book.as_ref().unwrap();
        assert_eq!(b.bids, vec![(100., 1.)]);
        assert_eq!(b.asks, vec![(101., 2.)]);
    }
}

#[test]
fn fresh_bbo_and_connection_ownership() {
    let s = HubState::new(None, String::new());
    s.connection("book", "hyperliquid", true, 1, 1.);
    s.connection("trade", "hyperliquid", true, 1, 1.);
    for (owner, ts, msg) in [
        (
            "book",
            1.,
            json!({"channel":"l2Book","data":{"coin":"BTC","levels":[[{"px":"100","sz":"1"}],[{"px":"101","sz":"2"}]]}}),
        ),
        (
            "trade",
            2.,
            json!({"channel":"trades","data":[{"coin":"BTC","tid":1}]}),
        ),
        (
            "book",
            3.,
            json!({"channel":"bbo","data":{"coin":"BTC","bbo":[{"px":"100.5","sz":"3"},{"px":"101","sz":"2"}]}}),
        ),
    ] {
        for u in normalize("hyperliquid", "", "", &msg) {
            s.apply(owner, "hyperliquid", u, ts, ts as u64).unwrap();
        }
    }
    assert_eq!(
        s.book("hyperliquid", "BTC", 1)["data"]["bids"],
        json!([[100.5, 3.]])
    );
    assert_eq!(
        s.book("hyperliquid", "BTC", 20)["data"]["bids"],
        json!([[100., 1.]])
    );
    s.connection("trade", "hyperliquid", false, 0, 4.);
    assert!(!s.book("hyperliquid", "BTC", 20)["data"].is_null());
    s.connection("book", "hyperliquid", false, 0, 5.);
    assert!(s.book("hyperliquid", "BTC", 1)["data"].is_null());
}
#[test]
fn binance_snapshot_diff_bridge_and_gap() {
    let s = HubState::new(None, String::new());
    s.binance_snapshot(
        "b",
        "binance_spot",
        "BTCUSDT",
        &json!({"lastUpdateId":10,"bids":[["100","1"]],"asks":[["101","1"]]}),
    );
    for u in normalize(
        "binance_spot",
        "",
        "",
        &json!({"e":"depthUpdate","s":"BTCUSDT","U":9,"u":11,"b":[["100","2"]],"a":[]}),
    ) {
        s.apply("b", "binance_spot", u, 1., 1).unwrap();
    }
    assert_eq!(
        s.book("binance_spot", "BTCUSDT", 1)["data"]["bids"],
        json!([[100., 2.]])
    );
    for u in normalize(
        "binance_spot",
        "",
        "",
        &json!({"e":"depthUpdate","s":"BTCUSDT","U":14,"u":15,"b":[],"a":[]}),
    ) {
        assert!(s.apply("b", "binance_spot", u, 2., 2).is_err());
    }
    assert!(s.book("binance_spot", "BTCUSDT", 20)["data"].is_null());
}

#[test]
fn gmo_ticker_to_prices() {
    // GMO ticker updates normalize to BBO and expose mid/staleness on /v1/prices.
    let s = HubState::new(None, String::new());
    s.connection("gmo:0", "gmo", true, 1, 1.);
    let msg = json!({"channel":"ticker","symbol":"BTC_JPY","bid":"100","ask":"102","last":"101","timestamp":"2026-01-01T00:00:00.000Z","status":"OPEN"});
    for u in tickflume::venues::normalize("gmo", "", "", &msg) {
        s.apply("gmo:0", "gmo", u, tickflume::now(), 0).unwrap();
    }
    s.touch("gmo:0", tickflume::now());
    s.subscribed("gmo:0", "gmo", "BTC_JPY");
    let p = s.prices(Some("gmo"), None);
    let r = &p["prices"]["gmo/BTC_JPY"];
    assert_eq!(r["mid"], 101.);
    assert_eq!(r["src"], "bbo");
    assert!(r["stale_s"].as_f64().unwrap() < 1.);
    s.connection("gmo:0", "gmo", false, 0, 2.);
    assert_eq!(s.prices(None, None)["n"], 0);
}
#[test]
fn gmo_orderbooks_broadcast_l2book_with_timestamp_but_not_prices() {
    // GMO orderbooks broadcast as l2Book (with data.timestamp) and stay excluded from /v1/prices.
    let s = HubState::new(None, String::new());
    let mut rx = s.events.subscribe();
    s.connection("gmo:9", "gmo", true, 2, 1.);
    let raw = json!({"channel":"orderbooks","symbol":"ETH_JPY","timestamp":"2026-01-01T03:00:00.123Z",
        "bids":[{"price":"500000","size":"0.1"},{"price":"499990","size":"0.2"}],
        "asks":[{"price":"500010","size":"0.3"}]});
    for u in normalize("gmo", "", "", &raw) {
        s.apply("gmo:9", "gmo", u, 2., 2).unwrap();
    }
    let f = rx.try_recv().unwrap();
    assert_eq!(f["venue"], "gmo");
    assert_eq!(f["channel"], "l2Book");
    assert_eq!(f["coin"], "ETH_JPY");
    assert_eq!(f["data"]["bids"][0], json!([500000.0, 0.1]));
    assert_eq!(f["data"]["asks"][0], json!([500010.0, 0.3]));
    assert_eq!(f["data"]["timestamp"], "2026-01-01T03:00:00.123Z");
    assert_eq!(s.prices(Some("gmo"), None)["n"], 0);
}
#[test]
fn gmo_book_from_two_conns_keeps_newest_only() {
    // With redundant GMO book connections, duplicate and older timestamps are dropped.
    let s = HubState::new(None, String::new());
    let mut rx = s.events.subscribe();
    s.connection("gmo:1", "gmo", true, 1, 1.);
    s.connection("gmo:2", "gmo", true, 1, 1.);
    let raw = |ts: &str, bid: &str| {
        json!({"channel":"orderbooks","symbol":"XRP_JPY","timestamp":ts,
        "bids":[{"price":bid,"size":"1"}],"asks":[{"price":"400","size":"1"}]})
    };
    let put = |id: &str, ts: &str, bid: &str| {
        for u in normalize("gmo", "", "", &raw(ts, bid)) {
            s.apply(id, "gmo", u, 2., 2).unwrap();
        }
    };
    put("gmo:1", "2026-01-01T03:00:00.500Z", "399");
    put("gmo:2", "2026-01-01T03:00:00.500Z", "399"); // duplicate timestamp
    put("gmo:2", "2026-01-01T03:00:00.300Z", "398"); // older timestamp
    put("gmo:2", "2026-01-01T03:00:00.700Z", "397"); // newer timestamp
    let mut got = vec![];
    while let Ok(f) = rx.try_recv() {
        got.push(f["data"]["timestamp"].as_str().unwrap().to_string());
    }
    assert_eq!(
        got,
        vec!["2026-01-01T03:00:00.500Z", "2026-01-01T03:00:00.700Z"]
    );
    assert_eq!(s.book("gmo", "XRP_JPY", 1)["data"]["bids"][0][0], 397.0);
}
