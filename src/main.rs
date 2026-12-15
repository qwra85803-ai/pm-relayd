use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query,
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{collections::HashMap, time::Duration};
use tokio::{sync::mpsc, task::JoinHandle, time::sleep};
use tokio_tungstenite::{connect_async, tungstenite::Message as TMsg};

type Out = mpsc::UnboundedSender<String>;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let app = Router::new()
        .route("/", get(|| async { "pm-relay ok" }))
        .route("/ws", get(ws_handler));
    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".into());
    let l = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}")).await.unwrap();
    println!("listening on {port}");
    axum::serve(l, app).await.unwrap();
}

async fn ws_handler(ws: WebSocketUpgrade, Query(q): Query<HashMap<String, String>>) -> Response {
    let need = std::env::var("RELAY_TOKEN").unwrap_or_default();
    if need.is_empty() || q.get("token").map(|s| s.as_str()) != Some(need.as_str()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.on_upgrade(session)
}

async fn session(sock: WebSocket) {
    let (mut tx, mut rx) = sock.split();
    let (out, mut out_rx) = mpsc::unbounded_channel::<String>();
    let writer = tokio::spawn(async move {
        while let Some(m) = out_rx.recv().await {
            if tx.send(Message::Text(m)).await.is_err() {
                break;
            }
        }
    });
    let mut feeds: Vec<JoinHandle<()>> = vec![];
    while let Some(Ok(msg)) = rx.next().await {
        let Message::Text(t) = msg else { continue };
        let Ok(v) = serde_json::from_str::<Value>(&t) else { continue };
        match v["t"].as_str() {
            Some("ping") => {
                let _ = out.send(json!({"t":"pong","c":v["c"]}).to_string());
            }
            Some("sub") => {
                for f in feeds.drain(..) {
                    f.abort();
                }
                let coin = v["coin"].as_str().unwrap_or("BTC").to_uppercase();
                let win: i64 = if v["win"].as_i64() == Some(900) { 900 } else { 300 };
                let off = v["off"].as_i64().unwrap_or(0);
                let st = (now_ms() / 1000 / win) * win + off * win;
                feeds.push(tokio::spawn(market_task(out.clone(), coin.clone(), win, st)));
                feeds.push(tokio::spawn(chainlink_task(out.clone(), coin.clone(), st)));
                feeds.push(tokio::spawn(binance_task(out.clone(), coin)));
            }
            _ => {}
        }
    }
    for f in feeds {
        f.abort();
    }
    writer.abort();
}

fn cents(v: &Value) -> Option<u32> {
    let f: f64 = match v {
        Value::String(s) => s.parse().ok()?,
        Value::Number(n) => n.as_f64()?,
        _ => return None,
    };
    Some((f * 100.0).round() as u32)
}
fn num(v: &Value) -> f64 {
    match v {
        Value::String(s) => s.parse().unwrap_or(0.0),
        Value::Number(n) => n.as_f64().unwrap_or(0.0),
        _ => 0.0,
    }
}

async fn resolve(slug: &str) -> Result<(String, String, String, Option<f64>), String> {
    let url = format!("https://gamma-api.polymarket.com/events?slug={slug}");
    let v: Value = reqwest::get(&url).await.map_err(|e| e.to_string())?.json().await.map_err(|e| e.to_string())?;
    let ev = v.get(0).ok_or("рынок не найден")?;
    let m = &ev["markets"][0];
    let toks: Vec<String> = serde_json::from_str(m["clobTokenIds"].as_str().ok_or("нет токенов")?).map_err(|e| e.to_string())?;
    let outs: Vec<String> = serde_json::from_str(m["outcomes"].as_str().ok_or("нет outcomes")?).map_err(|e| e.to_string())?;
    let mut up = String::new();
    let mut down = String::new();
    for (i, o) in outs.iter().enumerate() {
        if o.to_lowercase().contains("up") { up = toks[i].clone() } else { down = toks[i].clone() }
    }
    let title = ev["title"].as_str().unwrap_or(slug).to_string();
    let ptb = ev["eventMetadata"]["priceToBeat"].as_f64();
    Ok((title, up, down, ptb))
}

async fn market_task(out: Out, coin: String, win: i64, st: i64) {
    let slug = format!("{}-updown-{}-{}", coin.to_lowercase(), if win == 300 { "5m" } else { "15m" }, st);
    let (title, up, down, ptb) = loop {
        match resolve(&slug).await {
            Ok(x) => break x,
            Err(e) => {
                let _ = out.send(json!({"t":"status","m":format!("рынок {slug}: {e}")}).to_string());
                sleep(Duration::from_secs(2)).await;
            }
        }
    };
    let _ = out.send(json!({"t":"market","slug":slug,"title":title,"st":st,"end":st+win}).to_string());
    if let Some(p) = ptb {
        let _ = out.send(json!({"t":"target","v":p}).to_string());
    }
    loop {
        if let Ok((ws, _)) = connect_async("wss://ws-subscriptions-clob.polymarket.com/ws/market").await {
            let (mut w, mut r) = ws.split();
            let _ = w.send(TMsg::Text(json!({"type":"market","assets_ids":[up,down]}).to_string())).await;
            let mut tick = tokio::time::interval(Duration::from_secs(8));
            loop {
                tokio::select! {
                    _ = tick.tick() => { if w.send(TMsg::Text("PING".into())).await.is_err() { break; } }
                    m = r.next() => match m {
                        Some(Ok(TMsg::Text(t))) => {
                            if t == "PONG" { let _ = out.send(json!({"t":"hb"}).to_string()); }
                            else if let Ok(v) = serde_json::from_str::<Value>(&t) {
                                match v { Value::Array(a) => for e in a { forward(&out, &e, &up) }, e => forward(&out, &e, &up) }
                            }
                        }
                        Some(Ok(_)) => {}
                        _ => break,
                    }
                }
            }
        }
        let _ = out.send(json!({"t":"status","m":"Polymarket: переподключение"}).to_string());
        sleep(Duration::from_secs(1)).await;
    }
}

fn forward(out: &Out, e: &Value, up: &str) {
    let side = |id: &Value| if id.as_str() == Some(up) { "U" } else { "D" };
    match e["event_type"].as_str() {
        Some("book") => {
            let lv = |k: &str| -> Vec<Value> {
                e[k].as_array().map(|a| a.iter().filter_map(|x| Some(json!([cents(&x["price"])?, num(&x["size"])]))).collect()).unwrap_or_default()
            };
            let _ = out.send(json!({"t":"book","s":side(&e["asset_id"]),"b":lv("bids"),"a":lv("asks")}).to_string());
        }
        Some("price_change") => {
            if let Some(a) = e["price_changes"].as_array() {
                for c in a {
                    if let Some(p) = cents(&c["price"]) {
                        let _ = out.send(json!({"t":"lvl","s":side(&c["asset_id"]),"b":c["side"]=="BUY","p":p,"z":num(&c["size"])}).to_string());
                    }
                }
            }
        }
        Some("last_trade_price") => {
            if let Some(p) = cents(&e["price"]) {
                let _ = out.send(json!({"t":"trade","s":side(&e["asset_id"]),"p":p,"z":num(&e["size"]),"b":e["side"]=="BUY"}).to_string());
            }
        }
        _ => {}
    }
}

async fn chainlink_task(out: Out, coin: String, st: i64) {
    let sym = format!("{}/usd", coin.to_lowercase());
    let mut target_sent = false;
    loop {
        if let Ok((ws, _)) = connect_async("wss://ws-live-data.polymarket.com").await {
            let (mut w, mut r) = ws.split();
            let sub = json!({"action":"subscribe","subscriptions":[{"topic":"crypto_prices_chainlink","type":"*","filters":json!({"symbol":sym}).to_string()}]});
            let _ = w.send(TMsg::Text(sub.to_string())).await;
            let mut tick = tokio::time::interval(Duration::from_secs(5));
            loop {
                tokio::select! {
                    _ = tick.tick() => { if w.send(TMsg::Text("PING".into())).await.is_err() { break; } }
                    m = r.next() => match m {
                        Some(Ok(TMsg::Text(t))) => {
                            let Ok(v) = serde_json::from_str::<Value>(&t) else { continue };
                            let p = &v["payload"];
                            let mut ticks: Vec<(i64, f64)> = vec![];
                            if let Some(d) = p["data"].as_array() {
                                for x in d { ticks.push((x["timestamp"].as_i64().unwrap_or(0), num(&x["value"]))); }
                            } else if p["value"].is_number() {
                                ticks.push((p["timestamp"].as_i64().unwrap_or(now_ms()), num(&p["value"])));
                            }
                            for (ts, val) in ticks {
                                let _ = out.send(json!({"t":"cl","ts":ts,"v":val}).to_string());
                                if !target_sent && ts >= st * 1000 {
                                    target_sent = true;
                                    let _ = out.send(json!({"t":"target","v":val}).to_string());
                                }
                            }
                        }
                        Some(Ok(_)) => {}
                        _ => break,
                    }
                }
            }
        }
        sleep(Duration::from_secs(1)).await;
    }
}

async fn binance_task(out: Out, coin: String) {
    let url = format!("wss://fstream.binance.com/ws/{}usdt@aggTrade", coin.to_lowercase());
    loop {
        if let Ok((ws, _)) = connect_async(url.as_str()).await {
            let (_w, mut r) = ws.split();
            let mut last: Option<(i64, f64)> = None;
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            loop {
                tokio::select! {
                    _ = tick.tick() => { if let Some((ts, p)) = last.take() { let _ = out.send(json!({"t":"bn","ts":ts,"v":p}).to_string()); } }
                    m = r.next() => match m {
                        Some(Ok(TMsg::Text(t))) => {
                            if let Ok(v) = serde_json::from_str::<Value>(&t) { last = Some((v["T"].as_i64().unwrap_or(0), num(&v["p"]))); }
                        }
                        Some(Ok(_)) => {}
                        _ => break,
                    }
                }
            }
        }
        sleep(Duration::from_secs(1)).await;
    }
}
