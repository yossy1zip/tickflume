//! Standalone synthetic fixture server and recorder for client compatibility testing.
//! Usage: `cargo run --example compat_fixture -- <rec_dir>`.
use serde_json::{json, Value};
use tickflume::{recorder::DailyZstdRecorder, server, state::HubState, venues};
#[tokio::main]
async fn main() {
    let root = std::env::args().nth(1).unwrap();
    let mut rec = DailyZstdRecorder::new(root);
    for n in 0..201 {
        rec.write_record(
            "hyperliquid",
            1704067200. + n as f64,
            "hl",
            &json!({"channel":"allMids","data":{"mids":{"BTC":"100"}},"n":n}),
        )
        .unwrap();
    }
    rec.flush_frame().unwrap();
    let rest = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info_url = format!("http://{}/info", rest.local_addr().unwrap());
    let app = axum::Router::new().route(
        "/info",
        axum::routing::post(|axum::Json(p): axum::Json<Value>| async move {
            axum::Json(match p["type"].as_str().unwrap() {
                "meta" => json!({"universe":[{"name":"BTC"}]}),
                "spotMeta" => json!({"tokens":[],"universe":[]}),
                "metaAndAssetCtxs" => json!([{"universe":[{"name":"BTC"}]},[{"funding":"0.0001"}]]),
                "clearinghouseState" => json!({"assetPositions":[]}),
                "spotClearinghouseState" => json!({"balances":[]}),
                "userAbstraction" => json!("disabled"),
                "openOrders" => json!([]),
                "userFillsByTime" => json!([{ "tid":7,"time":2000,"coin":"BTC"}]),
                "userFees" => json!({"userCrossRate":"0.00045"}),
                "orderStatus" => json!({"status":"unknownOid"}),
                _ => Value::Null,
            })
        }),
    );
    tokio::spawn(async move { axum::serve(rest, app).await.unwrap() });
    let s = HubState::new(
        Some("0x0000000000000000000000000000000000000001".into()),
        info_url,
    );
    s.connection("h", "hyperliquid", true, 3, tickflume::now());
    let ts = tickflume::now();
    s.touch("h", ts);
    for msg in [
        json!({"channel":"allMids","data":{"mids":{"BTC":"100"}}}),
        json!({"channel":"l2Book","data":{"coin":"BTC","time":123,"levels":[[{"px":"100","sz":"2"}],[{"px":"101","sz":"3"}]]}}),
        json!({"channel":"trades","data":[{"coin":"BTC","tid":1,"px":"100","sz":"1","time":123}]}),
    ] {
        for u in venues::normalize("hyperliquid", "", "", &msg) {
            s.apply("h", "hyperliquid", u, ts, 1).unwrap();
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    println!("http://{}", listener.local_addr().unwrap());
    axum::serve(listener, server::router(s)).await.unwrap();
}
