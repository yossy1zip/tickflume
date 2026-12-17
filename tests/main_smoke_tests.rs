use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout, Duration},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
struct Child(std::process::Child);
impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[tokio::test]
async fn daemon_records_without_new_messages_after_five_seconds() {
    let root = tempfile::tempdir().unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", ws.local_addr().unwrap());
    let mock = tokio::spawn(async move {
        let (tcp, _) = ws.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        while let Some(Ok(m)) = ws.next().await {
            if let Message::Text(t) = m {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["subscription"]["type"] == "l2Book" {
                    ws.send(Message::Text(json!({"channel":"l2Book","data":{"coin":"BTC","levels":[[{"px":"100","sz":"1"}],[{"px":"101","sz":"2"}]]}}).to_string().into())).await.unwrap();
                }
            }
        }
    });
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = http.local_addr().unwrap();
    drop(http);
    let config = root.path().join("config.json");
    std::fs::write(&config,json!({"hl":{"max_connections":1},"venues":[{"venue":"hyperliquid","url":ws_url,"coins":["BTC"]}],"hl_info_url":"http://127.0.0.1:1/info"}).to_string()).unwrap();
    let mut child = Child(
        std::process::Command::new(env!("CARGO_BIN_EXE_tickflume"))
            .args([
                "serve",
                "--config",
                config.to_str().unwrap(),
                "--http",
                &addr.to_string(),
                "--stream-ws",
                "127.0.0.1:0",
                "--rec-root",
                root.path().join("rec").to_str().unwrap(),
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            assert!(child.0.try_wait().unwrap().is_none());
            if let Ok(r) = client
                .get(format!("http://{addr}/v1/book?venue=hyperliquid&coin=BTC"))
                .send()
                .await
            {
                if r.json::<Value>().await.unwrap()["data"].is_object() {
                    break;
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(5200)).await;
    let path = std::fs::read_dir(root.path().join("rec/hyperliquid"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let plain = zstd::stream::decode_all(std::fs::File::open(path).unwrap()).unwrap();
    let rows: Vec<Value> = String::from_utf8(plain)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(rows.iter().any(|r| r[1] == "hl"));
    assert!(rows.iter().any(|r| r[1] == "g"));
    mock.abort();
}
