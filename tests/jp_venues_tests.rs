//! Unit and integration tests for bitFlyer and Coincheck public WebSocket venues.
use axum::{extract::Query, routing::get, Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    fs,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
use tickflume::{
    config::{validate_config, TickflumeConfig, VenueConfig},
    recorder::DailyZstdRecorder,
    state::HubState,
    venues::{self, bitflyer, coincheck, normalize},
    ws_manager::{DynamicSubs, VenueWsRunner, WindowLimiter, WsSessionConfig},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    time::{timeout, Duration},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

#[test]
fn bitflyer_board_snapshot_diff_add_delete_and_early_delta() {
    let s = HubState::new(None, String::new());
    s.connection("bf:0", "bitflyer", true, 4, 1.);

    // Subscribe acknowledgement yields no updates.
    assert!(normalize(
        "bitflyer",
        "",
        "",
        &json!({"jsonrpc":"2.0","id":1,"result":true})
    )
    .is_empty());

    // An incremental board delta arriving before the first snapshot is ignored cleanly.
    let early_delta = json!({
        "jsonrpc": "2.0",
        "method": "channelMessage",
        "params": {
            "channel": "lightning_board_BTC_JPY",
            "message": {
                "mid_price": 7415000.0,
                "bids": [{"price": 7412100.0, "size": 0.1}],
                "asks": []
            }
        }
    });
    for u in normalize("bitflyer", "", "", &early_delta) {
        s.apply("bf:0", "bitflyer", u, 1., 1).unwrap();
    }
    assert!(s.book("bitflyer", "BTC_JPY", 10)["data"].is_null());

    // Initial full snapshot populates the book.
    let snapshot = json!({
        "jsonrpc": "2.0",
        "method": "channelMessage",
        "params": {
            "channel": "lightning_board_snapshot_BTC_JPY",
            "message": {
                "mid_price": 7415000.0,
                "bids": [
                    {"price": 7413688.0, "size": 0.025},
                    {"price": 7413683.0, "size": 0.08},
                    {"price": 7413453.0, "size": 0.04}
                ],
                "asks": [
                    {"price": 7418511.0, "size": 0.07},
                    {"price": 7418512.0, "size": 0.03}
                ]
            }
        }
    });
    for u in normalize("bitflyer", "", "", &snapshot) {
        s.apply("bf:0", "bitflyer", u, 2., 2).unwrap();
    }
    assert_eq!(
        s.book("bitflyer", "BTC_JPY", 10)["data"],
        json!({
            "bids": [[7413688.0, 0.025], [7413683.0, 0.08], [7413453.0, 0.04]],
            "asks": [[7418511.0, 0.07], [7418512.0, 0.03]]
        })
    );

    // Delta removes best bid (size 0), updates another level, and adds a new best ask.
    let delta = json!({
        "jsonrpc": "2.0",
        "method": "channelMessage",
        "params": {
            "channel": "lightning_board_BTC_JPY",
            "message": {
                "mid_price": 7415000.0,
                "bids": [
                    {"price": 7413688.0, "size": 0.0},
                    {"price": 7413685.0, "size": 0.15},
                    {"price": 7413683.0, "size": 0.12}
                ],
                "asks": [
                    {"price": 7418511.0, "size": 0.0},
                    {"price": 7417800.0, "size": 0.05}
                ]
            }
        }
    });
    for u in normalize("bitflyer", "", "", &delta) {
        s.apply("bf:0", "bitflyer", u, 3., 3).unwrap();
    }
    assert_eq!(
        s.book("bitflyer", "BTC_JPY", 10)["data"],
        json!({
            "bids": [[7413685.0, 0.15], [7413683.0, 0.12], [7413453.0, 0.04]],
            "asks": [[7417800.0, 0.05], [7418512.0, 0.03]]
        })
    );
    let prices = s.prices(Some("bitflyer"), Some("BTC_JPY"));
    let row = &prices["prices"]["bitflyer/BTC_JPY"];
    assert_eq!(row["bid"], 7413685.0);
    assert_eq!(row["ask"], 7417800.0);
    assert_eq!(row["src"], "book");

    // Subsequent snapshot replaces the book completely.
    let snapshot2 = json!({
        "jsonrpc": "2.0",
        "method": "channelMessage",
        "params": {
            "channel": "lightning_board_snapshot_BTC_JPY",
            "message": {
                "mid_price": 7414000.0,
                "bids": [{"price": 7412000.0, "size": 0.5}],
                "asks": [{"price": 7416000.0, "size": 0.4}]
            }
        }
    });
    for u in normalize("bitflyer", "", "", &snapshot2) {
        s.apply("bf:0", "bitflyer", u, 4., 4).unwrap();
    }
    assert_eq!(
        s.book("bitflyer", "BTC_JPY", 10)["data"],
        json!({
            "bids": [[7412000.0, 0.5]],
            "asks": [[7416000.0, 0.4]]
        })
    );
}

#[test]
fn bitflyer_ticker_bbo_and_executions_normalization() {
    let s = HubState::new(None, String::new());
    s.connection("bf:0", "bitflyer", true, 4, 1.);

    let ticker = json!({
        "jsonrpc": "2.0",
        "method": "channelMessage",
        "params": {
            "channel": "lightning_ticker_BTC_JPY",
            "message": {
                "product_code": "BTC_JPY",
                "state": "RUNNING",
                "timestamp": "2026-01-01T00:00:01.2500000Z",
                "tick_id": 10001,
                "best_bid": 7412106.0,
                "best_ask": 7416312.0,
                "best_bid_size": 0.04,
                "best_ask_size": 0.015,
                "ltp": 7415000.0
            }
        }
    });
    for u in normalize("bitflyer", "", "", &ticker) {
        s.apply("bf:0", "bitflyer", u, 10., 10).unwrap();
    }
    let bbo = s.book("bitflyer", "BTC_JPY", 1);
    assert_eq!(bbo["channel"], "bbo");
    assert_eq!(bbo["ex_ts"], "2026-01-01T00:00:01.2500000Z");
    assert_eq!(
        bbo["data"],
        json!({"bids": [[7412106.0, 0.04]], "asks": [[7416312.0, 0.015]]})
    );
    let prices = s.prices(Some("bitflyer"), Some("BTC_JPY"));
    assert_eq!(prices["prices"]["bitflyer/BTC_JPY"]["src"], "bbo");
    assert_eq!(prices["prices"]["bitflyer/BTC_JPY"]["bid"], 7412106.0);
    assert_eq!(prices["prices"]["bitflyer/BTC_JPY"]["ask"], 7416312.0);

    // Execution batch with fictional order acceptance IDs and execution IDs.
    let execs = json!({
        "jsonrpc": "2.0",
        "method": "channelMessage",
        "params": {
            "channel": "lightning_executions_FX_BTC_JPY",
            "message": [
                {
                    "id": 100001,
                    "side": "SELL",
                    "price": 7420290.0,
                    "size": 0.02,
                    "exec_date": "2026-01-01T00:00:02.1000000Z",
                    "buy_child_order_acceptance_id": "JRF20260101-000001-000001",
                    "sell_child_order_acceptance_id": "JRF20260101-000002-000002"
                },
                {
                    "id": 100002,
                    "side": "BUY",
                    "price": 7420300.0,
                    "size": 0.05,
                    "exec_date": "2026-01-01T00:00:02.2000000Z",
                    "buy_child_order_acceptance_id": "JRF20260101-000002-000003",
                    "sell_child_order_acceptance_id": "JRF20260101-000001-000004"
                }
            ]
        }
    });
    let ups = normalize("bitflyer", "", "", &execs);
    assert_eq!(ups.len(), 2);
    for u in ups {
        s.apply("bf:0", "bitflyer", u, 11., 11).unwrap();
    }
    let trades = s.trades("bitflyer", "FX_BTC_JPY", 10);
    let rows = trades["data"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    // `trades()` returns newest first.
    assert_eq!(rows[0]["data"]["id"], 100002);
    assert_eq!(rows[0]["data"]["side"], "BUY");
    assert_eq!(rows[0]["ex_ts"], "2026-01-01T00:00:02.2000000Z");
    assert_eq!(rows[1]["data"]["id"], 100001);
    assert_eq!(rows[1]["data"]["price"], 7420290.0);
}

#[test]
fn coincheck_snapshot_diff_add_delete_and_trades() {
    let s = HubState::new(None, String::new());
    s.connection("cc:0", "coincheck", true, 2, 1.);

    let diff1 = json!([
        "btc_jpy",
        {
            "bids": [["7419945.0", "0"], ["7420300.0", "0.05"], ["7420240.0", "0.02"]],
            "asks": [["7420925.0", "0"], ["7420800.0", "0.015"]],
            "last_update_at": "1767225602"
        }
    ]);
    // Applying a diff before REST snapshot initialization fails with snapshot required.
    for u in normalize("coincheck", "", "", &diff1) {
        assert!(s.apply("cc:0", "coincheck", u, 1., 1).is_err());
    }

    // Initialize from REST `/api/order_books` snapshot.
    let rest_snapshot = json!({
        "bids": [["7420240.0", "0.012"], ["7419945.0", "0.03"]],
        "asks": [["7420925.0", "0.026"], ["7421036.0", "0.007"]]
    });
    assert!(s.coincheck_snapshot("cc:0", "coincheck", "btc_jpy", &rest_snapshot, 2., 2));
    assert_eq!(
        s.book("coincheck", "btc_jpy", 10)["data"],
        json!({
            "bids": [[7420240.0, 0.012], [7419945.0, 0.03]],
            "asks": [[7420925.0, 0.026], [7421036.0, 0.007]]
        })
    );

    // Apply WS diff: remove 7419945.0 & 7420925.0 ("0"), update 7420240.0, add 7420300.0 & 7420800.0.
    for u in normalize("coincheck", "", "", &diff1) {
        s.apply("cc:0", "coincheck", u, 3., 3).unwrap();
    }
    let book = s.book("coincheck", "btc_jpy", 10);
    assert_eq!(book["ex_ts"], "1767225602");
    assert_eq!(
        book["data"],
        json!({
            "bids": [[7420300.0, 0.05], [7420240.0, 0.02]],
            "asks": [[7420800.0, 0.015], [7421036.0, 0.007]]
        })
    );
    let prices = s.prices(Some("coincheck"), Some("btc_jpy"));
    let prow = &prices["prices"]["coincheck/btc_jpy"];
    assert_eq!(prow["bid"], 7420300.0);
    assert_eq!(prow["ask"], 7420800.0);
    assert_eq!(prow["src"], "book");

    // Coincheck trades arrive as an array of arrays (using fictional IDs and timestamps).
    let trades_msg = json!([
        [
            "1767225605",
            "500001",
            "btc_jpy",
            "7420700.0",
            "0.03",
            "buy",
            "8000001",
            "8000002",
            null
        ],
        [
            "1767225606",
            "500002",
            "btc_jpy",
            "7420500.0",
            "0.01",
            "sell",
            "8000003",
            "8000004",
            null
        ]
    ]);
    let ups = normalize("coincheck", "", "", &trades_msg);
    assert_eq!(ups.len(), 2);
    for u in ups {
        s.apply("cc:0", "coincheck", u, 4., 4).unwrap();
    }
    let trades = s.trades("coincheck", "btc_jpy", 10);
    let rows = trades["data"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["ex_ts"], "1767225606");
    assert_eq!(
        rows[0]["data"],
        json!({
            "id": "500002",
            "pair": "btc_jpy",
            "price": 7420500.0,
            "size": 0.01,
            "side": "sell",
            "timestamp": "1767225606",
            "taker_order_id": "8000003",
            "maker_order_id": "8000004"
        })
    );
    assert_eq!(rows[1]["data"]["id"], "500001");
    assert_eq!(rows[1]["data"]["price"], 7420700.0);
    assert_eq!(rows[1]["data"]["side"], "buy");
}

#[test]
fn bitflyer_and_coincheck_subscriptions_and_config_validation() {
    // bitFlyer default subscriptions include snapshot before diff with incrementing JSON-RPC IDs.
    let bf_subs = bitflyer::subscriptions(&["BTC_JPY".into()]);
    assert_eq!(bf_subs.len(), 4);
    assert_eq!(
        bf_subs[0],
        json!({"jsonrpc":"2.0","method":"subscribe","params":{"channel":"lightning_board_snapshot_BTC_JPY"},"id":1})
    );
    assert_eq!(bf_subs[1]["params"]["channel"], "lightning_board_BTC_JPY");
    assert_eq!(bf_subs[2]["params"]["channel"], "lightning_ticker_BTC_JPY");
    assert_eq!(
        bf_subs[3]["params"]["channel"],
        "lightning_executions_BTC_JPY"
    );

    // Explicit bitFlyer channels place board_snapshot before board even if listed in reverse.
    let ordered = bitflyer::channels(&["board".into(), "ticker".into(), "board_snapshot".into()]);
    assert_eq!(ordered, vec!["board_snapshot", "board", "ticker"]);

    // Coincheck lowercases pairs and builds subscribe payloads.
    let cc_subs = coincheck::subscriptions(&["BTC_JPY".into()]);
    assert_eq!(
        cc_subs,
        vec![
            json!({"type":"subscribe","channel":"btc_jpy-orderbook"}),
            json!({"type":"subscribe","channel":"btc_jpy-trades"}),
        ]
    );

    // Valid public configs pass validation.
    let mut cfg = TickflumeConfig::default();
    cfg.venues.push(VenueConfig {
        venue: "bitflyer".into(),
        url: "wss://ws.lightstream.bitflyer.com/json-rpc".into(),
        coins: vec!["BTC_JPY".into()],
        channels: vec!["board_snapshot".into(), "board".into(), "ticker".into()],
        ..Default::default()
    });
    cfg.venues.push(VenueConfig {
        venue: "coincheck".into(),
        url: "wss://ws-api.coincheck.com/".into(),
        metadata_url: "https://coincheck.com/api/order_books".into(),
        coins: vec!["btc_jpy".into()],
        channels: vec!["orderbook".into(), "trades".into()],
        ..Default::default()
    });
    assert!(validate_config(&cfg).is_ok());

    // Local test overrides pass validation.
    let mut local_cfg = TickflumeConfig::default();
    local_cfg.venues.push(VenueConfig {
        venue: "coincheck".into(),
        url: "ws://127.0.0.1:19001".into(),
        metadata_url: "http://127.0.0.1:19002/api/order_books".into(),
        coins: vec!["btc_jpy".into()],
        ..Default::default()
    });
    assert!(validate_config(&local_cfg).is_ok());

    // Private paths, wrong hosts, and unknown channels are rejected.
    for (venue, url, meta, chans) in [
        (
            "bitflyer",
            "wss://ws.lightstream.bitflyer.com/private",
            "",
            vec![],
        ),
        (
            "coincheck",
            "wss://ws-api.coincheck.com/private",
            "",
            vec![],
        ),
        (
            "coincheck",
            "",
            "https://coincheck.com/api/exchange/orders",
            vec![],
        ),
        ("bitflyer", "", "", vec!["bogus_channel".to_string()]),
        ("coincheck", "", "", vec!["bogus_channel".to_string()]),
    ] {
        let mut bad = TickflumeConfig::default();
        bad.venues.push(VenueConfig {
            venue: venue.into(),
            url: url.into(),
            metadata_url: meta.into(),
            channels: if chans.is_empty() {
                VenueConfig::default().channels
            } else {
                chans
            },
            ..Default::default()
        });
        assert!(validate_config(&bad).is_err(), "{venue} {url} {meta}");
    }
}

#[tokio::test]
async fn bitflyer_ws_runner_records_reconnects_and_resubscribes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        for attempt in 0..2 {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            let mut seen_channels = Vec::new();
            for _ in 0..4 {
                let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
                let v: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(v["jsonrpc"], "2.0");
                assert_eq!(v["method"], "subscribe");
                let ch = v["params"]["channel"].as_str().unwrap().to_string();
                let id = v["id"].as_u64().unwrap();
                seen_channels.push(ch);
                ws.send(Message::Text(
                    json!({"jsonrpc":"2.0","id":id,"result":true})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            }
            assert_eq!(
                seen_channels,
                vec![
                    "lightning_board_snapshot_BTC_JPY",
                    "lightning_board_BTC_JPY",
                    "lightning_ticker_BTC_JPY",
                    "lightning_executions_BTC_JPY",
                ]
            );
            if attempt == 0 {
                // Early delta before snapshot must not cause an apply error; then close to test reconnect.
                ws.send(Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "method": "channelMessage",
                        "params": {
                            "channel": "lightning_board_BTC_JPY",
                            "message": {"bids": [{"price": 7410000.0, "size": 0.1}], "asks": []}
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
                ws.close(None).await.unwrap();
                continue;
            }
            // Second attempt: send snapshot, delta (delete + add), ticker, and executions.
            for msg in [
                json!({
                    "jsonrpc": "2.0",
                    "method": "channelMessage",
                    "params": {
                        "channel": "lightning_board_snapshot_BTC_JPY",
                        "message": {
                            "bids": [{"price": 7412000.0, "size": 0.2}, {"price": 7411000.0, "size": 0.5}],
                            "asks": [{"price": 7414000.0, "size": 0.3}]
                        }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "channelMessage",
                    "params": {
                        "channel": "lightning_board_BTC_JPY",
                        "message": {
                            "bids": [{"price": 7412000.0, "size": 0.0}, {"price": 7412500.0, "size": 0.1}],
                            "asks": [{"price": 7413500.0, "size": 0.4}]
                        }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "channelMessage",
                    "params": {
                        "channel": "lightning_ticker_BTC_JPY",
                        "message": {
                            "product_code": "BTC_JPY",
                            "timestamp": "2026-01-01T00:00:05.0000000Z",
                            "best_bid": 7412500.0,
                            "best_ask": 7413500.0,
                            "best_bid_size": 0.1,
                            "best_ask_size": 0.4
                        }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "channelMessage",
                    "params": {
                        "channel": "lightning_executions_BTC_JPY",
                        "message": [{
                            "id": 200001,
                            "side": "BUY",
                            "price": 7413500.0,
                            "size": 0.01,
                            "exec_date": "2026-01-01T00:00:06.0000000Z",
                            "buy_child_order_acceptance_id": "JRF20260101-000006-000001",
                            "sell_child_order_acceptance_id": "JRF20260101-000005-000002"
                        }]
                    }
                }),
            ] {
                ws.send(Message::Text(msg.to_string().into()))
                    .await
                    .unwrap();
            }
            while let Some(Ok(_)) = ws.next().await {}
        }
    });

    let cfg = TickflumeConfig {
        venues: vec![VenueConfig {
            venue: "bitflyer".into(),
            url: ws_url,
            coins: vec!["BTC_JPY".into()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut sessions = venues::sessions(&cfg).await.unwrap();
    assert_eq!(sessions.len(), 1);
    let mut session = sessions.pop().unwrap();
    session.backoff_s = 0.05;

    let state = HubState::new(None, "http://127.0.0.1:1".into());
    let (tx, mut rx) = mpsc::channel(100);
    let (stop, srx) = watch::channel(false);
    let runner = VenueWsRunner {
        config: session,
        state: state.clone(),
        records: tx,
        connections: WindowLimiter::new(30),
        sends: WindowLimiter::new(1800),
        dynamic: Arc::new(std::sync::Mutex::new(DynamicSubs::default())),
        subscribed: Arc::new(std::sync::Mutex::new(Default::default())),
        headroom: Arc::new(AtomicUsize::new(100)),
    };
    let run = tokio::spawn(runner.run(srx));

    let rec_dir = tempfile::tempdir().unwrap();
    let mut recorder = DailyZstdRecorder::new(rec_dir.path());
    timeout(Duration::from_secs(5), async {
        let mut saw_disconnect = false;
        let mut saw_reconnect = false;
        let mut saw_exec_rec = false;
        while let Some(r) = rx.recv().await {
            if let Some(ref raw_json) = r.raw_json {
                recorder
                    .write_raw_json(&r.venue, r.ts, r.kind, raw_json.as_str())
                    .unwrap();
                if saw_reconnect && raw_json.as_str().contains("lightning_executions_BTC_JPY") {
                    saw_exec_rec = true;
                }
            } else {
                recorder
                    .write_record(&r.venue, r.ts, r.kind, &r.raw)
                    .unwrap();
            }
            if r.kind == "g" && r.raw["event"] == "disconnect" {
                saw_disconnect = true;
            }
            if saw_disconnect && r.kind == "g" && r.raw["event"] == "reconnect" {
                saw_reconnect = true;
            }
            if saw_exec_rec
                && !state.trades("bitflyer", "BTC_JPY", 10)["data"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            {
                break;
            }
        }
        assert!(saw_disconnect && saw_reconnect && saw_exec_rec);
    })
    .await
    .unwrap();
    recorder.flush_frame().unwrap();

    assert_eq!(
        state.book("bitflyer", "BTC_JPY", 10)["data"],
        json!({
            "bids": [[7412500.0, 0.1], [7411000.0, 0.5]],
            "asks": [[7413500.0, 0.4], [7414000.0, 0.3]]
        })
    );
    assert_eq!(
        state.book("bitflyer", "BTC_JPY", 1)["data"],
        json!({"bids": [[7412500.0, 0.1]], "asks": [[7413500.0, 0.4]]})
    );
    assert_eq!(
        state.trades("bitflyer", "BTC_JPY", 10)["data"][0]["data"]["id"],
        200001
    );

    // Verify daily zstd recording contains raw frames under `<rec_root>/bitflyer/`.
    let files: Vec<_> = fs::read_dir(rec_dir.path().join("bitflyer"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(files.len(), 1);
    let plain = zstd::stream::decode_all(fs::File::open(&files[0]).unwrap()).unwrap();
    let lines: Vec<Value> = String::from_utf8(plain)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(lines
        .iter()
        .any(|r| r[1] == "x" && r[2]["params"]["channel"] == "lightning_board_snapshot_BTC_JPY"));

    stop.send(true).unwrap();
    run.await.unwrap().unwrap();
    server.abort();
}

#[tokio::test]
async fn coincheck_ws_runner_rest_snapshot_reconnect_and_resubscribe() {
    let rest_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = rest_hits.clone();
    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_url = format!(
        "http://{}/api/order_books",
        rest_listener.local_addr().unwrap()
    );
    let rest_app = Router::new().route(
        "/api/order_books",
        get(move |Query(q): Query<HashMap<String, String>>| {
            let hits = hits_clone.clone();
            async move {
                assert_eq!(q.get("pair").map(String::as_str), Some("btc_jpy"));
                hits.fetch_add(1, Ordering::SeqCst);
                Json(json!({
                    "bids": [["7420000.0", "0.1"], ["7419000.0", "0.2"]],
                    "asks": [["7421000.0", "0.3"], ["7422000.0", "0.4"]]
                }))
            }
        }),
    );
    let rest_server = tokio::spawn(async move {
        axum::serve(rest_listener, rest_app).await.unwrap();
    });

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", ws_listener.local_addr().unwrap());
    let ws_server = tokio::spawn(async move {
        for attempt in 0..2 {
            let (tcp, _) = ws_listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            let mut chans = Vec::new();
            for _ in 0..2 {
                let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
                let v: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(v["type"], "subscribe");
                chans.push(v["channel"].as_str().unwrap().to_string());
            }
            assert_eq!(chans, vec!["btc_jpy-orderbook", "btc_jpy-trades"]);
            if attempt == 0 {
                ws.close(None).await.unwrap();
                continue;
            }
            // Send an orderbook diff right after subscribe (buffered until REST snapshot completes)
            // plus a trade batch.
            ws.send(Message::Text(
                json!([
                    "btc_jpy",
                    {
                        "bids": [["7420000.0", "0"], ["7420500.0", "0.08"]],
                        "asks": [["7421000.0", "0.25"]],
                        "last_update_at": "1767225610"
                    }
                ])
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Text(
                json!([[
                    "1767225611",
                    "600001",
                    "btc_jpy",
                    "7420800.0",
                    "0.02",
                    "buy",
                    "9000001",
                    "9000002",
                    null
                ]])
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            while let Some(Ok(_)) = ws.next().await {}
        }
    });

    let cfg = TickflumeConfig {
        venues: vec![VenueConfig {
            venue: "coincheck".into(),
            url: ws_url,
            metadata_url: rest_url,
            coins: vec!["BTC_JPY".into()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut sessions = venues::sessions(&cfg).await.unwrap();
    assert_eq!(sessions.len(), 1);
    let mut session: WsSessionConfig = sessions.pop().unwrap();
    assert_eq!(session.coins, vec!["btc_jpy"]);
    session.backoff_s = 0.05;

    let state = HubState::new(None, "http://127.0.0.1:1".into());
    let (tx, mut rx) = mpsc::channel(100);
    let (stop, srx) = watch::channel(false);
    let runner = VenueWsRunner {
        config: session,
        state: state.clone(),
        records: tx,
        connections: WindowLimiter::new(30),
        sends: WindowLimiter::new(1800),
        dynamic: Arc::new(std::sync::Mutex::new(DynamicSubs::default())),
        subscribed: Arc::new(std::sync::Mutex::new(Default::default())),
        headroom: Arc::new(AtomicUsize::new(100)),
    };
    let run = tokio::spawn(runner.run(srx));

    let rec_dir = tempfile::tempdir().unwrap();
    let mut recorder = DailyZstdRecorder::new(rec_dir.path());
    timeout(Duration::from_secs(6), async {
        let mut saw_disconnect = false;
        let mut saw_snapshot_rec = false;
        let mut saw_diff_rec = false;
        let mut saw_trade_rec = false;
        while let Some(r) = rx.recv().await {
            if let Some(ref raw_json) = r.raw_json {
                recorder
                    .write_raw_json(&r.venue, r.ts, r.kind, raw_json.as_str())
                    .unwrap();
                if saw_disconnect {
                    if raw_json.as_str().contains("last_update_at") {
                        saw_diff_rec = true;
                    }
                    if raw_json.as_str().contains("600001") {
                        saw_trade_rec = true;
                    }
                }
            } else {
                recorder
                    .write_record(&r.venue, r.ts, r.kind, &r.raw)
                    .unwrap();
            }
            if r.kind == "g" && r.raw["event"] == "disconnect" {
                saw_disconnect = true;
            }
            if saw_disconnect && r.kind == "s" {
                saw_snapshot_rec = true;
            }
            if saw_snapshot_rec
                && saw_diff_rec
                && saw_trade_rec
                && state.book("coincheck", "btc_jpy", 10)["ex_ts"] == "1767225610"
            {
                break;
            }
        }
        assert!(saw_disconnect && saw_snapshot_rec && saw_diff_rec && saw_trade_rec);
    })
    .await
    .unwrap();
    recorder.flush_frame().unwrap();

    assert!(rest_hits.load(Ordering::SeqCst) >= 1);
    assert_eq!(
        state.book("coincheck", "btc_jpy", 10)["data"],
        json!({
            "bids": [[7420500.0, 0.08], [7419000.0, 0.2]],
            "asks": [[7421000.0, 0.25], [7422000.0, 0.4]]
        })
    );
    let prices = state.prices(Some("coincheck"), Some("btc_jpy"));
    assert_eq!(prices["prices"]["coincheck/btc_jpy"]["bid"], 7420500.0);
    assert_eq!(prices["prices"]["coincheck/btc_jpy"]["ask"], 7421000.0);
    assert_eq!(
        state.trades("coincheck", "btc_jpy", 10)["data"][0]["data"]["id"],
        "600001"
    );

    // Verify daily zstd recording contains both REST snapshot ("s") and raw WS frames ("x").
    let files: Vec<_> = fs::read_dir(rec_dir.path().join("coincheck"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(files.len(), 1);
    let plain = zstd::stream::decode_all(fs::File::open(&files[0]).unwrap()).unwrap();
    let lines: Vec<Value> = String::from_utf8(plain)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(lines.iter().any(|r| r[1] == "s"));
    assert!(lines.iter().any(|r| r[1] == "x" && r[2][0] == "btc_jpy"));

    stop.send(true).unwrap();
    run.await.unwrap().unwrap();
    ws_server.abort();
    rest_server.abort();
}
