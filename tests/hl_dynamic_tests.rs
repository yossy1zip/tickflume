//! Tests for dynamic new-listing L2/trades subscription discovery from Hyperliquid `allMids`.
use serde_json::json;
use std::collections::BTreeSet;
use tickflume::venues::hyperliquid::{new_listing_coins, new_listing_subs, perp_dex_names};

#[test]
fn allmids_baselines_each_dex_then_reports_only_new_coins() {
    let mut seeded = BTreeSet::new();
    let mut known = BTreeSet::new();
    // First allMids seeds the baseline and returns nothing; null-priced coins are not recorded as known.
    let base = json!({"dex":"xyz","mids":{"xyz:A":"1","xyz:B":null,"xyz:C":"3"}});
    assert!(new_listing_coins(&base, &mut seeded, &mut known).is_empty());
    // Newly appearing D and previously-null B are reported as new listings.
    let next = json!({"dex":"xyz","mids":{"xyz:A":"1","xyz:B":"9","xyz:C":"3","xyz:D":"4"}});
    assert_eq!(
        new_listing_coins(&next, &mut seeded, &mut known),
        vec!["xyz:B".to_string(), "xyz:D".to_string()]
    );
    // Replaying the same snapshot does not report them again.
    assert!(new_listing_coins(&next, &mut seeded, &mut known).is_empty());
    // Distinct dexes keep independent baselines and coin namespaces.
    let other = json!({"dex":"io","mids":{"io:A":"5"}});
    assert!(new_listing_coins(&other, &mut seeded, &mut known).is_empty()); // baseline for `io`
    let other2 = json!({"dex":"io","mids":{"io:A":"5","io:Z":"6"}});
    assert_eq!(
        new_listing_coins(&other2, &mut seeded, &mut known),
        vec!["io:Z".to_string()]
    );
}

#[test]
fn main_dex_is_normalized_to_empty_prefix() {
    let mut seeded = BTreeSet::new();
    let mut known = BTreeSet::new();
    let base = json!({"mids":{"BTC":"1"}}); // omitted dex maps to main
    assert!(new_listing_coins(&base, &mut seeded, &mut known).is_empty());
    let next = json!({"mids":{"BTC":"1","ETH":"2"}});
    assert_eq!(
        new_listing_coins(&next, &mut seeded, &mut known),
        vec!["ETH".to_string()]
    );
}

#[test]
fn subscribe_messages_skip_already_subscribed_pairs() {
    let mut subscribed = BTreeSet::new();
    subscribed.insert(("l2Book".to_string(), "xyz:A".to_string()));
    let coins = vec!["xyz:A".to_string(), "xyz:B".to_string()];
    let msgs = new_listing_subs(&coins, &["l2Book", "trades"], &mut subscribed);
    let pairs: Vec<(String, String)> = msgs
        .iter()
        .map(|m| {
            (
                m["subscription"]["type"].as_str().unwrap().to_string(),
                m["subscription"]["coin"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("trades".to_string(), "xyz:A".to_string()),
            ("l2Book".to_string(), "xyz:B".to_string()),
            ("trades".to_string(), "xyz:B".to_string()),
        ]
    );
    assert!(msgs.iter().all(|m| m["method"] == "subscribe"));
    // Second call returns empty to prevent duplicate subscriptions.
    assert!(new_listing_subs(&coins, &["l2Book", "trades"], &mut subscribed).is_empty());
}

#[test]
fn perp_dex_names_skips_null_and_main() {
    let info = json!([null, {"name":"xyz"}, {"name":"io"}, {"name":"main"}, {"foo":1}]);
    assert_eq!(
        perp_dex_names(&info),
        vec!["xyz".to_string(), "io".to_string()]
    );
    assert!(perp_dex_names(&json!({"not":"array"})).is_empty());
}

// Integration: stream `allMids` over a local WS server and verify `l2Book` + `trades` subscribes are sent for new coins.
use futures_util::{SinkExt, StreamExt};
use std::sync::{atomic::AtomicUsize, Arc, Mutex};
use tickflume::{
    config::{HlLimitsConfig, VenueConfig},
    state::HubState,
    ws_manager::{DynamicSubs, VenueWsRunner, WindowLimiter, WsSessionConfig},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    time::Duration,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

#[tokio::test]
async fn new_allmids_coin_triggers_l2_and_trades_subscribe() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        // Wait for the initial static BTC l2Book subscription.
        while let Some(Ok(m)) = ws.next().await {
            if let Message::Text(t) = m {
                let v: serde_json::Value = serde_json::from_str(t.as_str()).unwrap();
                if v["method"] == "subscribe" && v["subscription"]["coin"] == "BTC" {
                    break;
                }
            }
        }
        // First allMids establishes the baseline; second introduces xyz:NEW.
        ws.send(Message::Text(
            json!({"channel":"allMids","data":{"dex":"xyz","mids":{"xyz:OLD":"1"}}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        ws.send(Message::Text(
            json!({"channel":"allMids","data":{"dex":"xyz","mids":{"xyz:OLD":"1","xyz:NEW":"5"}}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let (mut l2, mut trades) = (false, false);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        while tokio::time::Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(200), ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => {
                    let v: serde_json::Value = serde_json::from_str(t.as_str()).unwrap();
                    if v["method"] == "subscribe" && v["subscription"]["coin"] == "xyz:NEW" {
                        match v["subscription"]["type"].as_str() {
                            Some("l2Book") => l2 = true,
                            Some("trades") => trades = true,
                            _ => {}
                        }
                    }
                }
                Ok(Some(Ok(_))) => {}
                _ => {}
            }
            if l2 && trades {
                break;
            }
        }
        (l2, trades)
    });

    let v = VenueConfig {
        venue: "hyperliquid".into(),
        ..Default::default()
    };
    let mut config = WsSessionConfig::new(
        &v,
        url,
        vec![json!({"method":"subscribe","subscription":{"type":"l2Book","coin":"BTC"}})],
        &HlLimitsConfig::default(),
    );
    config.ping_interval_s = 10.;
    config.ping_timeout_s = 2.;
    config.idle_timeout_s = 30.;
    let state = HubState::new(None, "http://127.0.0.1:1".into());
    let (tx, _rx) = mpsc::channel(100);
    let (stop, srx) = watch::channel(false);
    let subscribed = Arc::new(Mutex::new(BTreeSet::new()));
    let runner = VenueWsRunner {
        config,
        state,
        records: tx,
        connections: WindowLimiter::new(30),
        sends: WindowLimiter::new(1800),
        dynamic: Arc::new(Mutex::new(DynamicSubs::default())),
        subscribed,
        headroom: Arc::new(AtomicUsize::new(100)),
    };
    let run = tokio::spawn(runner.run(srx));
    let (l2, trades) = tokio::time::timeout(Duration::from_secs(6), server)
        .await
        .unwrap()
        .unwrap();
    assert!(l2, "l2Book subscribe for xyz:NEW");
    assert!(trades, "trades subscribe for xyz:NEW");
    stop.send(true).unwrap();
    let _ = run.await;
}

#[test]
fn non_perp_symbols_are_not_new_listings() {
    // Outcome markets (`#...`) and spot pairs (`@...`, `FOO/USDC`) must be excluded from auto-subscribe.
    let mut seeded = BTreeSet::new();
    let mut known = BTreeSet::new();
    let base = json!({"mids":{"BTC":"1"}});
    assert!(new_listing_coins(&base, &mut seeded, &mut known).is_empty());
    let next = json!({"mids":{"BTC":"1","#719260":"0.5","#719261":"0.5","@1003":"1.2","FOO/USDC":"3","NEWC":"2"}});
    assert_eq!(
        new_listing_coins(&next, &mut seeded, &mut known),
        vec!["NEWC".to_string()]
    );
}
