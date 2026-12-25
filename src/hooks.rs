//! The node's webhooks: registers them, and receives blocks and transaction receipts.
use crate::config::Webhook;
use crate::ingest::{log, App};
use crate::model::FullBlock;
use crate::source::{bare, block_from_node, tx_from_node, Res};
use axum::{body::Bytes, extract::{DefaultBodyLimit, State}, http::{header::AUTHORIZATION, HeaderMap, StatusCode}, routing::post, Router};
use serde_json::{json, Value};
use std::{collections::HashMap, path::PathBuf, sync::{Arc, Mutex}, time::Duration};
use tokio::{sync::mpsc, time::sleep};

const EVENTS: [&str; 2] = ["block.applied", "transaction.applied"];
/// receipts come as events of their own, sent just before the block
const RECEIPT_WAIT_MS: u64 = 400;

pub struct Hooks {
    app: Arc<App>,
    out: mpsc::Sender<FullBlock>,
    /// (event, id, token)
    known: Mutex<Vec<(String, String, String)>>,
    receipts: Mutex<HashMap<String, Value>>,
}

pub async fn serve(cfg: Webhook, file: PathBuf, app: Arc<App>, out: mpsc::Sender<FullBlock>) -> Res<()> {
    let known = std::fs::read(&file).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
    let st = Arc::new(Hooks { app, out, known: Mutex::new(known), receipts: Mutex::default() });
    let router = Router::new().route("/", post(receive)).layer(DefaultBodyLimit::max(64 << 20)).with_state(st.clone());
    let l = tokio::net::TcpListener::bind(cfg.listen).await.map_err(|e| format!("webhook port: {e}"))?;
    tokio::spawn(async move { axum::serve(l, router).await });
    tokio::spawn(async move {
        let (http, mut ok) = (reqwest::Client::builder().timeout(Duration::from_secs(5)).build().expect("http client"), None);
        loop {
            let r = register(&http, &cfg, &file, &st).await;
            if ok != Some(r.is_ok()) {
                ok = Some(r.is_ok());
                log(match r {
                    Ok(()) => "webhooks registered".to_string(),
                    Err(e) => format!("webhooks: {e}; polling meanwhile"),
                });
            }
            sleep(Duration::from_secs(30)).await;
        }
    });
    Ok(())
}

/// Makes sure the node has our webhooks. It shows a token only once, so one we lost is replaced.
async fn register(http: &reqwest::Client, cfg: &Webhook, file: &PathBuf, st: &Hooks) -> Res<()> {
    let api = format!("{}/api/webhooks", cfg.node.trim_end_matches('/'));
    let target = format!("http://{}/", cfg.listen);
    let e = |e: reqwest::Error| e.without_url().to_string();
    let list: Value = http.get(&api).send().await.map_err(e)?.error_for_status().map_err(e)?.json().await.map_err(e)?;
    let on_node: Vec<(String, String)> = list["data"].as_array().into_iter().flatten().filter(|w| w["target"] == target.as_str()).filter_map(|w| Some((w["event"].as_str()?.into(), w["id"].as_str()?.into()))).collect();
    let mut known = st.known.lock().unwrap().clone();
    known.retain(|(ev, id, _)| on_node.iter().any(|(e, i)| e == ev && i == id));
    for (_, id) in on_node.iter().filter(|(_, id)| !known.iter().any(|k| k.1 == *id)) {
        http.delete(format!("{api}/{id}")).send().await.map_err(e)?;
    }
    for ev in EVENTS {
        if known.iter().any(|k| k.0 == ev) {
            continue;
        }
        let body = json!({ "event": ev, "target": target, "enabled": true, "conditions": [] });
        let r: Value = http.post(&api).json(&body).send().await.map_err(e)?.error_for_status().map_err(e)?.json().await.map_err(e)?;
        let (Some(id), Some(token)) = (r["data"]["id"].as_str(), r["data"]["token"].as_str()) else { return Err("unexpected answer".into()) };
        known.push((ev.into(), id.into(), token.into()));
    }
    if known != *st.known.lock().unwrap() {
        save(file, &serde_json::to_vec(&known).unwrap()).map_err(|e| format!("{}: {e}", file.display()))?;
        *st.known.lock().unwrap() = known;
    }
    Ok(())
}

/// What the node sends as authorization: it keeps only the first half of the token it gave us.
fn sent(token: &str) -> Option<&str> {
    token.get(..32)
}

fn save(file: &PathBuf, data: &[u8]) -> std::io::Result<()> {
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let tmp = file.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&tmp)?.write_all(data)?;
    std::fs::rename(tmp, file)
}

async fn receive(State(st): State<Arc<Hooks>>, headers: HeaderMap, body: Bytes) -> StatusCode {
    let token = headers.get(AUTHORIZATION).and_then(|h| h.to_str().ok()).unwrap_or("");
    let Some(event) = st.known.lock().unwrap().iter().find(|k| sent(&k.2) == Some(token)).map(|k| k.0.clone()) else { return StatusCode::UNAUTHORIZED };
    let Ok(mut v) = serde_json::from_slice::<Value>(&body) else { return StatusCode::BAD_REQUEST };
    let data = v["data"].take();
    if event == "transaction.applied" {
        let mut r = st.receipts.lock().unwrap();
        if r.len() > 1000 {
            r.clear(); // blocks that never came
        }
        r.insert(bare(&data["hash"]), data["receipt"].clone());
        return StatusCode::OK;
    }
    if block_from_node(&data).is_none() {
        log("webhooks: unreadable block");
        return StatusCode::BAD_REQUEST;
    }
    // answer the node at once; it gives up after 1.5 s
    tokio::spawn(async move {
        if let Err(e) = finish(&st, data).await {
            log(format!("webhooks: {e}"));
        }
    });
    StatusCode::OK
}

async fn finish(st: &Hooks, data: Value) -> Res<()> {
    let mut block = block_from_node(&data).ok_or("unreadable block")?;
    let mut txs = data["transactions"].as_array().cloned().unwrap_or_default();
    let hashes: Vec<String> = txs.iter().map(|t| bare(&t["hash"])).collect();
    let mut got: Vec<Option<Value>> = vec![None; hashes.len()];
    for waited in 0.. {
        {
            let mut r = st.receipts.lock().unwrap_or_else(|e| e.into_inner());
            for (h, g) in hashes.iter().zip(&mut got).filter(|(_, g)| g.is_none()) {
                *g = r.remove(h).filter(Value::is_object);
            }
        }
        if got.iter().all(Option::is_some) || waited * 20 >= RECEIPT_WAIT_MS {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    if got.iter().any(Option::is_none) {
        got = st.app.rpc.receipts(&hashes).await?.into_iter().map(Some).collect();
    }
    for (t, r) in txs.iter_mut().zip(got) {
        t["receipt"] = r.unwrap_or_default();
    }
    if data["contractEvents"].as_array().into_iter().flatten().any(|e| e["event"].as_str().is_some_and(|s| s.starts_with("Username") || s == "ValidatorRegistered")) {
        st.app.names.notify_one();
    }
    block.transactions_count = txs.len() as u32;
    let txs = txs.iter().map(|t| tx_from_node(t, &block)).collect();
    st.out.send(FullBlock { block, txs }).await.map_err(|_| "stopped".to_string())
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_node_sends_half_the_token() {
        let t = "ab".repeat(32);
        assert_eq!(super::sent(&t), Some(&t[..32]));
        assert_eq!(super::sent(""), None); // an empty header must never match
    }
}
