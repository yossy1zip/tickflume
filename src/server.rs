use crate::state::HubState;
use axum::{
    extract::{
        ws::{Message, WebSocket},
        Path as RoutePath, Query, State, WebSocketUpgrade,
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashMap, net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, UnixListener},
    sync::broadcast,
};
use tokio_util::codec::{FramedRead, LinesCodec};
type ApiResult = Result<Json<Value>, (StatusCode, Json<Value>)>;
fn error(code: StatusCode, s: &str) -> (StatusCode, Json<Value>) {
    (code, Json(json!({"error":s})))
}
pub fn router(state: Arc<HubState>) -> Router {
    Router::new()
        .route("/v1/budget/status", get(budget_status))
        .route("/v1/budget/{action}", post(budget_action))
        .route("/v1/{resource}", get(read))
        .with_state(state)
}
fn loopback(addr: SocketAddr) -> std::io::Result<()> {
    if addr.ip() != std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "bind 127.0.0.1 only",
        ));
    }
    Ok(())
}
pub async fn serve_http(addr: SocketAddr, state: Arc<HubState>) -> std::io::Result<()> {
    loopback(addr)?;
    axum::serve(TcpListener::bind(addr).await?, router(state)).await
}
async fn budget_status(State(s): State<Arc<HubState>>) -> Json<Value> {
    Json(s.budget.lock().unwrap().status(crate::now()))
}
async fn budget_action(
    State(s): State<Arc<HubState>>,
    RoutePath(action): RoutePath<String>,
    Json(v): Json<Value>,
) -> ApiResult {
    let mut b = s.budget.lock().unwrap();
    let now = crate::now();
    let bad = || error(StatusCode::BAD_REQUEST, "bad_request");
    let result = match action.as_str() {
        "acquire" => b
            .acquire(
                v["weight"].as_u64().ok_or_else(bad)?,
                v["priority"].as_u64().filter(|p| *p < 5).ok_or_else(bad)? as usize,
                v.get("reserve_weight")
                    .map_or(Some(0), Value::as_u64)
                    .ok_or_else(bad)?,
                now,
            )
            .map_err(|_| bad())?,
        "extra" => {
            if v["priority"].as_u64().is_none_or(|p| p > 4) {
                return Err(bad());
            }
            json!(b.extra(
                v["extra_weight"].as_u64().ok_or_else(bad)?,
                v["reservation_id"].as_str(),
                now
            ))
        }
        "report_429" => json!(b.report_429(v.get("retry_after"), now)),
        "success" => {
            b.success();
            Value::Null
        }
        _ => return Err(error(StatusCode::NOT_FOUND, "not_found")),
    };
    Ok(Json(result))
}
pub fn payloads(
    resource: &str,
    dex: &str,
    user: &str,
    p: &HashMap<String, String>,
) -> Result<Vec<Value>, &'static str> {
    if resource == "account_state" {
        let mut perp = json!({"type":"clearinghouseState","user":user});
        if dex != "main" && !dex.is_empty() {
            perp["dex"] = json!(dex);
        }
        return Ok(
            if p.get("component")
                .is_some_and(|s| s == "clearinghouseState")
            {
                vec![perp]
            } else {
                vec![
                    perp,
                    json!({"type":"spotClearinghouseState","user":user}),
                    json!({"type":"userAbstraction","user":user}),
                ]
            },
        );
    }
    let kind = match resource {
        "mids" => "allMids",
        "meta" => {
            if dex == "spot" {
                "spotMeta"
            } else {
                "meta"
            }
        }
        "funding" => "metaAndAssetCtxs",
        "open_orders" => "openOrders",
        "fills" => "userFillsByTime",
        "order_status" => "orderStatus",
        "user_fees" => "userFees",
        "user_abstraction" => "userAbstraction",
        "spot_state" => "spotClearinghouseState",
        _ => return Err("resource"),
    };
    let mut v = json!({"type":kind});
    if ["mids", "meta", "funding", "open_orders"].contains(&resource)
        && !["main", "spot", ""].contains(&dex)
    {
        v["dex"] = json!(dex);
    }
    if [
        "open_orders",
        "fills",
        "order_status",
        "user_fees",
        "user_abstraction",
        "spot_state",
    ]
    .contains(&resource)
    {
        v["user"] = json!(user);
    }
    if resource == "fills" {
        v["startTime"] = json!(p
            .get("start_ms")
            .ok_or("start_ms")?
            .parse::<u64>()
            .map_err(|_| "start_ms")?);
        v["aggregateByTime"] = json!(false);
    }
    if resource == "order_status" {
        v["oid"] = json!(p.get("cloid").ok_or("cloid")?);
    }
    Ok(vec![v])
}
async fn rest(
    s: &HubState,
    payload: Value,
    priority: usize,
) -> Result<Value, (StatusCode, Json<Value>)> {
    let key = payload.to_string();
    let _flight = s.rest_lock.lock().await;
    if let Some(mut row) = s.rest_get(&key) {
        row["ws_connected"] = json!(s.connected());
        return Ok(row);
    }
    let kind = payload["type"].as_str().unwrap_or("");
    let weight = if [
        "allMids",
        "clearinghouseState",
        "spotClearinghouseState",
        "orderStatus",
    ]
    .contains(&kind)
    {
        2
    } else {
        20
    };
    let reserve = if kind == "userFillsByTime" { 100 } else { 0 };
    let granted = s
        .budget
        .lock()
        .unwrap()
        .acquire(weight, priority, reserve, crate::now())
        .map_err(|_| error(StatusCode::BAD_REQUEST, "priority"))?;
    if granted["allowed"] != true {
        return Err(error(StatusCode::SERVICE_UNAVAILABLE, "budget_unavailable"));
    }
    let id = granted["reservation_id"].as_str();
    let response = s.http.post(&s.info_url).json(&payload).send().await;
    let response = match response {
        Ok(r) => r,
        Err(_) => {
            s.budget.lock().unwrap().extra(0, id, crate::now());
            return Err(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "upstream_unavailable",
            ));
        }
    };
    if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
        let retry = response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .map(|v| json!(v));
        let mut b = s.budget.lock().unwrap();
        b.extra(0, id, crate::now());
        b.report_429(retry.as_ref(), crate::now());
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "upstream_rate_limited",
        ));
    }
    let data = match response.error_for_status() {
        Ok(r) => r.json::<Value>().await,
        Err(e) => Err(e),
    };
    let data = match data {
        Ok(d) => d,
        Err(_) => {
            s.budget.lock().unwrap().extra(0, id, crate::now());
            return Err(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "upstream_unavailable",
            ));
        }
    };
    {
        let mut b = s.budget.lock().unwrap();
        b.extra(
            if kind == "userFillsByTime" {
                data.as_array().map_or(0, |a| a.len() as u64 / 20)
            } else {
                0
            },
            id,
            crate::now(),
        );
        b.success();
    }
    let ttl = match kind {
        "meta" | "spotMeta" | "userAbstraction" => 3600.,
        "userFees" => 21600.,
        "metaAndAssetCtxs" => 60.,
        _ => 2.,
    };
    let row = json!({"data":data,"asof_ts":crate::now(),"source":"rest_fallback","ws_connected":s.connected()});
    s.rest_put(key, ttl, row.clone(), &payload);
    Ok(row)
}
async fn read(
    State(s): State<Arc<HubState>>,
    RoutePath(resource): RoutePath<String>,
    Query(p): Query<HashMap<String, String>>,
) -> ApiResult {
    let bad = || error(StatusCode::BAD_REQUEST, "bad_request");
    if resource == "health" {
        return Ok(Json(
            json!({"asof_ts":crate::now(),"source":"hub","ws_connected":s.connected(),"user":s.user}),
        ));
    }
    if resource == "prices" {
        return Ok(Json(s.prices(
            p.get("venue").map(String::as_str),
            p.get("coin").map(String::as_str),
        )));
    }
    if resource == "stats" {
        return Ok(Json(s.stats()));
    }
    if resource == "book" || resource == "trades" {
        let venue = p.get("venue").ok_or_else(bad)?;
        let coin = p.get("coin").ok_or_else(bad)?;
        let n = p
            .get(if resource == "book" { "depth" } else { "limit" })
            .map(|s| s.parse::<usize>())
            .transpose()
            .map_err(|_| bad())?
            .unwrap_or(if resource == "book" { 20 } else { 100 })
            .min(5000);
        return Ok(Json(if resource == "book" {
            s.book(venue, coin, n)
        } else {
            s.trades(venue, coin, n)
        }));
    }
    let dex = p.get("dex").map_or("main", String::as_str);
    let user = p.get("user").unwrap_or(&s.user).to_lowercase();
    let priority = p
        .get("priority")
        .map(|v| v.parse::<usize>())
        .transpose()
        .map_err(|_| bad())?
        .unwrap_or(1);
    if priority > 4 {
        return Err(bad());
    }
    let requests = payloads(&resource, dex, &user, &p).map_err(|_| bad())?;
    let default_age = match resource.as_str() {
        "meta" => 3600.,
        "funding" => 60.,
        "user_fees" => 21600.,
        _ => 10.,
    };
    let max_age = p
        .get("max_age_s")
        .map(|s| s.parse::<f64>())
        .transpose()
        .map_err(|_| bad())?
        .unwrap_or(default_age);
    if !max_age.is_finite() || max_age < 0. {
        return Err(bad());
    }
    if resource == "funding" {
        let mut meta = json!({"type":"meta"});
        if dex != "main" {
            meta["dex"] = json!(dex);
        }
        rest(&s, meta, priority).await?;
    }
    if resource == "account_state" && !p.contains_key("component") && user == s.user {
        rest(&s, json!({"type":"userAbstraction","user":user}), priority).await?;
    }
    let row = s.cached(&resource, dex, &user, &p);
    let age = crate::now() - row["asof_ts"].as_f64().unwrap_or(0.);
    let static_fresh = row
        .get("static_asof_ts")
        .is_none_or(|t| crate::now() - t.as_f64().unwrap_or(0.) < 3600.);
    if !row["data"].is_null()
        && age >= 0.
        && age <= max_age
        && static_fresh
        && (row["source"] != "ws" || row["ws_connected"] == true)
    {
        return Ok(Json(row));
    }
    let mut results = vec![];
    for payload in &requests {
        results.push(rest(&s, payload.clone(), priority).await?);
    }
    let mut row = results[0].clone();
    if resource == "account_state" && !p.contains_key("component") {
        let mut data = serde_json::Map::new();
        for (p, r) in requests.iter().zip(&results) {
            data.insert(p["type"].as_str().unwrap().into(), r["data"].clone());
        }
        row["data"] = Value::Object(data);
        row["asof_ts"] = json!(results[..2]
            .iter()
            .map(|r| r["asof_ts"].as_f64().unwrap())
            .fold(f64::INFINITY, f64::min));
    }
    Ok(Json(row))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Subscription {
    op: String,
    venue: String,
    channels: Vec<String>,
    coins: Vec<String>,
}
impl Subscription {
    fn matches(&self, v: &Value) -> bool {
        self.op == "subscribe"
            && v["venue"] == self.venue
            && v["channel"]
                .as_str()
                .is_some_and(|s| self.channels.iter().any(|c| c == s))
            && v["coin"]
                .as_str()
                .is_some_and(|s| self.coins.iter().any(|c| c == s))
    }
}
fn event(
    result: Result<Arc<Value>, broadcast::error::RecvError>,
    sub: &Subscription,
) -> Option<Arc<Value>> {
    match result {
        Ok(v) if sub.matches(&v) => Some(v),
        Err(broadcast::error::RecvError::Lagged(n)) => Some(Arc::new(json!({"dropped_n":n}))),
        _ => None,
    }
}
pub fn stream_router(s: Arc<HubState>) -> Router {
    Router::new().route("/stream", get(upgrade)).with_state(s)
}
async fn upgrade(State(s): State<Arc<HubState>>, ws: WebSocketUpgrade) -> Response {
    ws.max_message_size(65536)
        .on_upgrade(|socket| stream_socket(socket, s))
        .into_response()
}
async fn stream_socket(mut socket: WebSocket, s: Arc<HubState>) {
    let (mut legacy_rx, client) = s.register_stream_client();
    let mut sub: Option<Subscription> = None;
    loop {
        tokio::select! {
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Text(t))) => {
                        sub = serde_json::from_str(&t).ok();
                        let Some(ref cur) = sub else { return };
                        if cur.op != "subscribe" { return }
                        client.update_subscription(&cur.venue, &cur.channels, &cur.coins);
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                    _ => {}
                }
            }
            item = client.queue.recv(), if sub.is_some() => {
                let text: String = match item {
                    crate::state::StreamItem::Text(s) => s.as_ref().to_owned(),
                    crate::state::StreamItem::Lagged(n) => format!("{{\"dropped_n\":{n}}}"),
                };
                if tokio::time::timeout(Duration::from_secs(5), socket.send(Message::Text(text.into()))).await.map_or(true, |r| r.is_err()) {
                    return;
                }
            }
            result = legacy_rx.recv(), if sub.is_some() => {
                if let Some(v) = event(result, sub.as_ref().unwrap()) {
                    if tokio::time::timeout(Duration::from_secs(5), socket.send(Message::Text(v.to_string().into()))).await.map_or(true, |r| r.is_err()) {
                        return;
                    }
                }
            }
        }
    }
}
pub async fn serve_stream(addr: SocketAddr, s: Arc<HubState>) -> std::io::Result<()> {
    loopback(addr)?;
    axum::serve(TcpListener::bind(addr).await?, stream_router(s)).await
}
pub async fn serve_uds(path: &Path, s: Arc<HubState>) -> std::io::Result<()> {
    let listener = UnixListener::bind(path)?;
    loop {
        let (socket, _) = listener.accept().await?;
        let s = s.clone();
        tokio::spawn(async move {
            let _ = serve_uds_connection(socket, s).await;
        });
    }
}
pub async fn serve_uds_connection<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    socket: T,
    s: Arc<HubState>,
) -> std::io::Result<()> {
    let (read, mut write) = tokio::io::split(socket);
    let mut read = FramedRead::new(read, LinesCodec::new_with_max_length(65536));
    let (mut legacy_rx, client) = s.register_stream_client();
    let mut sub: Option<Subscription> = None;
    let mut line_buf = Vec::with_capacity(512);
    loop {
        tokio::select! {
            n = read.next() => {
                let line = match n { Some(Ok(line)) => line, _ => return Ok(()) };
                sub = serde_json::from_str(&line).ok();
                let Some(ref cur) = sub else { return Ok(()) };
                if cur.op != "subscribe" { return Ok(()) }
                client.update_subscription(&cur.venue, &cur.channels, &cur.coins);
            }
            item = client.queue.recv(), if sub.is_some() => {
                line_buf.clear();
                match item {
                    crate::state::StreamItem::Text(s) => {
                        line_buf.extend_from_slice(s.as_bytes());
                        line_buf.push(b'\n');
                    }
                    crate::state::StreamItem::Lagged(n) => {
                        use std::io::Write;
                        let _ = writeln!(&mut line_buf, "{{\"dropped_n\":{n}}}");
                    }
                }
                tokio::time::timeout(Duration::from_secs(5), write.write_all(&line_buf)).await??;
            }
            result = legacy_rx.recv(), if sub.is_some() => {
                if let Some(v) = event(result, sub.as_ref().unwrap()) {
                    let line = v.to_string() + "\n";
                    tokio::time::timeout(Duration::from_secs(5), write.write_all(line.as_bytes())).await??;
                }
            }
        }
    }
}
