use axum::{body::Body, http::Request, routing::post, Json, Router};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tickflume::{budget::HostRateBudget, server, state::HubState};
use tower::ServiceExt;
async fn request(app: Router, method: &str, path: &str, body: Value) -> (u16, Value) {
    let r = app
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = r.status().as_u16();
    (
        status,
        serde_json::from_slice(&r.into_body().collect().await.unwrap().to_bytes()).unwrap(),
    )
}
#[tokio::test]
async fn all_http_contracts_and_singleflight() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let upstream = Router::new().route(
        "/info",
        post(move |Json(p): Json<Value>| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Json(match p["type"].as_str().unwrap() {
                    "allMids" => json!({"BTC":"100"}),
                    "userFillsByTime" | "openOrders" => json!([]),
                    "metaAndAssetCtxs" => json!([{"universe":[]},[]]),
                    "userAbstraction" => json!("disabled"),
                    _ => json!({"type":p["type"],"user":p["user"]}),
                })
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let s = HubState::new(Some("0xabc".into()), url);
    let app = server::router(s);
    for path in [
        "health",
        "mids?dex=xyz",
        "meta?dex=main",
        "funding?dex=main",
        "account_state?dex=main&user=0xabc",
        "open_orders?user=0xabc",
        "fills?user=0xabc&start_ms=0",
        "order_status?user=0xabc&cloid=0xa",
        "user_fees?user=0xabc",
        "spot_state?user=0xabc",
        "user_abstraction?user=0xabc",
    ] {
        let (status, row) = request(app.clone(), "GET", &format!("/v1/{path}"), Value::Null).await;
        assert_eq!(status, 200, "{path}: {row}");
        assert!(row["asof_ts"].is_number());
        assert!(row["source"].is_string());
        assert!(row["ws_connected"].is_boolean());
        if path != "health" {
            assert!(!row["data"].is_null(), "{path}");
        }
    }
    let before = calls.load(Ordering::SeqCst);
    let (a, b) = tokio::join!(
        request(app.clone(), "GET", "/v1/meta?dex=io", Value::Null),
        request(app.clone(), "GET", "/v1/meta?dex=io", Value::Null)
    );
    assert_eq!(a, b);
    assert_eq!(calls.load(Ordering::SeqCst) - before, 1);
    let (status, a) = request(
        app.clone(),
        "POST",
        "/v1/budget/acquire",
        json!({"weight":2,"priority":0,"reserve_weight":100,"caller":"test"}),
    )
    .await;
    assert_eq!(status, 200);
    for k in [
        "allowed",
        "wait_s",
        "used_1m",
        "ceiling",
        "reservation_id",
        "cooldown_until",
        "reason",
    ] {
        assert!(a.get(k).is_some());
    }
    let (_, extra) = request(
        app.clone(),
        "POST",
        "/v1/budget/extra",
        json!({"extra_weight":3,"priority":0,"reservation_id":a["reservation_id"]}),
    )
    .await;
    assert!(extra.is_number());
    let (_, delay) = request(
        app.clone(),
        "POST",
        "/v1/budget/report_429",
        json!({"retry_after":"2"}),
    )
    .await;
    assert!(delay.as_f64().unwrap() >= 2.);
    assert_eq!(
        request(app.clone(), "POST", "/v1/budget/success", json!({})).await,
        (200, Value::Null)
    );
    let (_, status) = request(app.clone(), "GET", "/v1/budget/status", Value::Null).await;
    assert_eq!(status["hard_cap"], 1050);
    assert_eq!(status["consecutive_429"], 0);
    assert_eq!(
        request(app.clone(), "GET", "/v1/fills?start_ms=bad", Value::Null)
            .await
            .0,
        400
    );
    assert_eq!(
        request(
            app,
            "POST",
            "/v1/budget/acquire",
            json!({"weight":-1,"priority":0})
        )
        .await
        .0,
        400
    );
    task.abort();
}
#[test]
fn reservations_tiers_expiry_and_retry_after() {
    let mut b = HostRateBudget::default();
    let a = b.acquire(400, 4, 20, 10.).unwrap();
    assert_eq!(a["allowed"], true);
    assert_eq!(b.acquire(1, 4, 0, 10.).unwrap()["allowed"], false);
    assert_eq!(b.acquire(480, 1, 0, 10.).unwrap()["allowed"], true);
    assert_eq!(b.acquire(151, 0, 0, 10.).unwrap()["allowed"], false);
    assert_eq!(b.acquire(150, 0, 0, 10.).unwrap()["allowed"], true);
    assert_eq!(b.status(70.)["used_1m"], 0);
    b.report_429(Some(&json!(2)), 70.);
    assert_eq!(b.acquire(1, 0, 0, 71.).unwrap()["allowed"], false);
    assert_eq!(b.acquire(1, 0, 0, 72.).unwrap()["allowed"], true);
    assert_eq!(b.acquire(1, 4, 0, 72.).unwrap()["allowed"], false);
}
