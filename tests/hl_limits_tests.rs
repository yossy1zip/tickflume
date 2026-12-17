use serde_json::json;
use tickflume::{config::*, venues::hyperliquid::*};
#[test]
fn limits_reject_all_unsafe_settings() {
    let good = TickflumeConfig::default();
    assert!(validate_config(&good).is_ok());
    for n in [0, 9, 10] {
        let mut c = good.clone();
        c.hl.max_connections = n;
        assert!(validate_config(&c).is_err());
    }
    for n in [0, 951, 1000] {
        let mut c = good.clone();
        c.hl.max_subscriptions = n;
        assert!(validate_config(&c).is_err());
    }
    for (interval, timeout) in [
        (20., 20.),
        (10., 20.),
        (50., 10.),
        (25., 0.),
        (f64::NAN, 10.),
    ] {
        let mut c = good.clone();
        c.hl.ping_interval_s = interval;
        c.hl.ping_timeout_s = timeout;
        assert!(validate_config(&c).is_err());
    }
}
#[test]
fn subscriptions_distribute_without_loss() {
    let h = HlLimitsConfig::default();
    let subs: Vec<_> = (0..800).map(|n| json!({"n":n})).collect();
    let groups = distribute(subs, &h).unwrap();
    assert_eq!(groups.len(), 4);
    assert_eq!(groups.iter().map(Vec::len).sum::<usize>(), 800);
    assert!(distribute(vec![json!({}); 801], &h).is_err());
}
#[test]
fn private_venue_paths_rejected() {
    for (venue, url) in [
        ("extended", "wss://api.starknet.extended.exchange/account"),
        (
            "lighter",
            "wss://mainnet.zklighter.elliot.ai/stream?token=secret",
        ),
    ] {
        let mut c = TickflumeConfig::default();
        c.venues.push(VenueConfig {
            venue: venue.into(),
            url: url.into(),
            ..Default::default()
        });
        assert!(validate_config(&c).is_err());
    }
}
#[test]
fn user_subscriptions_are_opt_in() {
    let v = VenueConfig {
        coins: vec!["BTC".into(), "xyz:ALPHA".into(), "io:ALPHA".into()],
        dexes: vec!["main".into(), "xyz".into(), "io".into()],
        ..Default::default()
    };
    assert!(subscriptions(&v, None)
        .iter()
        .all(|s| s["subscription"].get("user").is_none()));
    assert!(subscriptions(&v, Some("0xabc"))
        .iter()
        .any(|s| s["subscription"]["type"] == "webData3"));
}

#[tokio::test]
async fn shared_connection_and_send_windows() {
    for limit in [30, 1800] {
        let limiter = tickflume::ws_manager::WindowLimiter::new(limit);
        for _ in 0..limit {
            assert!(limiter.try_acquire().await);
        }
        assert!(!limiter.try_acquire().await);
    }
}

#[test]
fn channels_and_extra_channels_dedup() {
    let v = VenueConfig {
        coins: vec!["BTC".into()],
        channels: vec!["bbo".into(), "trades".into()],
        extra_channels: [
            (
                "l2Book".to_string(),
                vec!["BTC".to_string(), "xyz:BETA".to_string()],
            ),
            (
                "trades".to_string(),
                vec!["BTC".to_string(), "xyz:BETA".to_string()],
            ),
        ]
        .into_iter()
        .collect(),
        ..Default::default()
    };
    let got: Vec<(String, String)> = subscriptions(&v, None)
        .iter()
        .filter_map(|s| {
            let x = &s["subscription"];
            Some((
                x["type"].as_str()?.to_string(),
                x["coin"].as_str()?.to_string(),
            ))
        })
        .collect();
    let want: Vec<(String, String)> = [
        ("bbo", "BTC"),
        ("trades", "BTC"),
        ("l2Book", "BTC"),
        ("l2Book", "xyz:BETA"),
        ("trades", "xyz:BETA"),
    ]
    .iter()
    .map(|(a, b)| (a.to_string(), b.to_string()))
    .collect();
    assert_eq!(got, want);
    // Default configuration subscribes to all 4 coin channels.
    let d = VenueConfig {
        coins: vec!["ETH".into()],
        ..Default::default()
    };
    assert_eq!(subscriptions(&d, None).len(), 1 + 1 + 4);
}
#[test]
fn unknown_channel_rejected() {
    let mut c = TickflumeConfig::default();
    c.venues.push(VenueConfig {
        venue: "hyperliquid".into(),
        extra_channels: [("userFills".to_string(), vec!["BTC".to_string()])]
            .into_iter()
            .collect(),
        ..Default::default()
    });
    assert!(validate_config(&c).is_err());
}
#[test]
fn toml_extra_channels_parse() {
    let c: TickflumeConfig = toml::from_str(
        "[[venues]]\nvenue='hyperliquid'\ncoins=['BTC']\n[venues.extra_channels]\nl2Book=['ETH']\n",
    )
    .unwrap();
    assert_eq!(
        c.venues[0].extra_channels["l2Book"],
        vec!["ETH".to_string()]
    );
    assert_eq!(c.venues[0].channels.len(), 4);
}
#[test]
fn lighter_coins_split_per_connection() {
    use tickflume::venues::lighter::{groups, LIGHTER_COINS_PER_CONN};
    let rows: Vec<_> = (0..70)
        .map(|n| json!({"symbol": format!("C{n}"), "market_id": n + 100}))
        .collect();
    let meta = json!({"order_book_details": rows});
    let coins: Vec<String> = (0..62).map(|n| format!("C{n}")).collect();
    let g = groups(&meta, &coins).unwrap();
    assert_eq!(g.len(), 3);
    assert!(g
        .iter()
        .all(|(s, _, _)| s.len() <= 2 * LIGHTER_COINS_PER_CONN && s.len() <= 100));
    assert_eq!(g.iter().map(|(_, ids, _)| ids.len()).sum::<usize>(), 62);
    assert_eq!(g[2].1.get("161").map(String::as_str), Some("C61"));
    assert_eq!(g[0].0[0]["channel"], "order_book/100");
    assert!(groups(&meta, &["NOPE".to_string()]).is_err());
}
