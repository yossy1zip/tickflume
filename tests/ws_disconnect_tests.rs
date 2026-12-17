use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tickflume::{
    config::{HlLimitsConfig, VenueConfig},
    state::HubState,
    ws_manager::*,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    time::{timeout, Duration},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
async fn scenario(kind: DisconnectKind) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for n in 0..2 {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(v["subscription"]["coin"], "BTC");
            if n == 0 && kind == DisconnectKind::RemoteClose {
                ws.close(None).await.unwrap();
                continue;
            }
            if n == 1 {
                ws.send(Message::Text(json!({"channel":"l2Book","data":{"coin":"BTC","levels":[[{"px":"100","sz":"1"}],[{"px":"101","sz":"2"}]]}}).to_string().into())).await.unwrap();
            }
            while let Some(Ok(m)) = ws.next().await {
                if n == 1 && m.is_text() {
                    let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
                    if v["method"] == "ping" {
                        ws.send(Message::Text(json!({"channel":"pong"}).to_string().into()))
                            .await
                            .unwrap();
                    }
                }
            }
        }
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
    config.ping_interval_s = if kind == DisconnectKind::IdleTimeout {
        1.
    } else {
        0.08
    };
    config.ping_timeout_s = 0.04;
    config.idle_timeout_s = if kind == DisconnectKind::IdleTimeout {
        0.1
    } else {
        1.
    };
    config.backoff_s = 0.15;
    let s = HubState::new(None, "http://127.0.0.1:1".into());
    let (tx, mut rx) = mpsc::channel(100);
    let (stop, srx) = watch::channel(false);
    let runner = VenueWsRunner {
        config,
        state: s.clone(),
        records: tx,
        connections: WindowLimiter::new(30),
        sends: WindowLimiter::new(1800),
        dynamic: std::sync::Arc::new(std::sync::Mutex::new(DynamicSubs::default())),
        subscribed: std::sync::Arc::new(std::sync::Mutex::new(Default::default())),
        headroom: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(1000)),
    };
    let run = tokio::spawn(runner.run(srx));
    timeout(Duration::from_secs(5), async {
        let mut disconnected = false;
        let mut reconnected = false;
        while let Some(r) = rx.recv().await {
            if r.kind == "g" && r.raw["event"] == "disconnect" {
                assert_eq!(r.raw["reason"], format!("{kind:?}"));
                assert!(!s.connected());
                assert!(s.book("hyperliquid", "BTC", 20)["data"].is_null());
                disconnected = true;
            }
            if disconnected && r.raw["event"] == "reconnect" {
                reconnected = true;
            }
            if reconnected && r.kind == "hl" {
                assert!(s.connected());
                break;
            }
        }
        assert!(disconnected && reconnected);
    })
    .await
    .unwrap();
    stop.send(true).unwrap();
    run.await.unwrap().unwrap();
    server.abort();
}
#[tokio::test]
async fn ping_timeout_reconnects_and_marks_gap() {
    scenario(DisconnectKind::PingTimeout).await;
}
#[tokio::test]
async fn idle_half_open_reconnects_and_marks_gap() {
    scenario(DisconnectKind::IdleTimeout).await;
}
#[tokio::test]
async fn remote_close_reconnects_and_marks_gap() {
    scenario(DisconnectKind::RemoteClose).await;
}
