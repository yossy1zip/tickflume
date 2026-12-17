use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tickflume::{server, state::HubState};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    time::{sleep, timeout, Duration},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
#[tokio::test]
async fn websocket_filters_and_reports_lag() {
    let s = HubState::new(None, String::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stream", listener.local_addr().unwrap());
    let app = server::stream_router(s.clone());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (mut client, _) = connect_async(url).await.unwrap();
    client
        .send(Message::Text(
            json!({"op":"subscribe","venue":"hyperliquid","channels":["trades"],"coins":["BTC"]})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    sleep(Duration::from_millis(30)).await;
    s.events
        .send(json!({"venue":"hyperliquid","channel":"trades","coin":"ETH","data":1}).into())
        .unwrap();
    s.events
        .send(json!({"venue":"hyperliquid","channel":"trades","coin":"BTC","data":2}).into())
        .unwrap();
    let r = timeout(Duration::from_secs(1), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let r: Value = serde_json::from_str(r.to_text().unwrap()).unwrap();
    assert_eq!(r["data"], 2);
    // Fill the broadcast buffer before yielding to simulate a slow subscriber.
    for _ in 0..(16384 * 2) {
        s.events
            .send(json!({"venue":"hyperliquid","channel":"trades","coin":"BTC","data":3}).into())
            .unwrap();
    }
    let r = timeout(Duration::from_secs(1), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let r: Value = serde_json::from_str(r.to_text().unwrap()).unwrap();
    assert!(r["dropped_n"].as_u64().unwrap() > 0);
    task.abort();
}
#[tokio::test]
async fn uds_filters_newline_frames() {
    let s = HubState::new(None, String::new());
    let state = s.clone();
    let (socket, peer) = tokio::io::duplex(4096);
    let task =
        tokio::spawn(async move { server::serve_uds_connection(peer, state).await.unwrap() });
    let (r, mut w) = tokio::io::split(socket);
    w.write_all(b"{\"op\":\"subscribe\",\"venue\":\"gmo\",\"channels\":[\"l2Book\"],\"coins\":[\"BTC_JPY\"]}\n").await.unwrap();
    sleep(Duration::from_millis(20)).await;
    s.events
        .send(json!({"venue":"gmo","channel":"l2Book","coin":"BTC_JPY","data":42}).into())
        .unwrap();
    let mut line = String::new();
    timeout(
        Duration::from_secs(1),
        BufReader::new(r).read_line(&mut line),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(serde_json::from_str::<Value>(&line).unwrap()["data"], 42);
    task.abort();
}
#[tokio::test]
async fn external_bind_rejected() {
    let s = HubState::new(None, String::new());
    assert!(server::serve_http("0.0.0.0:0".parse().unwrap(), s.clone())
        .await
        .is_err());
    assert!(server::serve_stream("[::]:0".parse().unwrap(), s)
        .await
        .is_err());
}
