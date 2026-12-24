//! The public side: snapshot, stream and history.
use crate::core::{now_ms, Core, Event, Resume};
use crate::db::Db;
use crate::ingest::App;
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use bytes::Bytes;
use flate2::{write::GzEncoder, Compression};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::VecDeque, convert::Infallible, io::Write, sync::{atomic::{AtomicUsize, Ordering}, Arc, Mutex}, time::Duration};
use tokio::sync::broadcast::{error::RecvError, Receiver};

const HEARTBEAT: Duration = Duration::from_secs(20);
const MAX_LIMIT: u32 = 100;

pub struct Web {
    pub app: Arc<App>,
    /// a connection of its own, so history reads never hold up live blocks
    pub db: Mutex<Db>,
    pub streams: AtomicUsize,
    pub streams_peak: AtomicUsize,
    pub max_streams: usize,
    /// the last snapshot, packed: (plain, gzip)
    pub packed: Mutex<(Bytes, Bytes)>,
}

pub fn router(web: Arc<Web>) -> Router {
    Router::new()
        .route("/v1/snapshot", get(snapshot))
        .route("/v1/stream", get(stream))
        .route("/v1/blocks", get(blocks))
        .route("/v1/blocks/{id}", get(block))
        .route("/v1/transactions", get(transactions))
        .route("/v1/transactions/{hash}", get(transaction))
        .route("/v1/missed", get(missed))
        .route("/v1/health", get(health))
        .fallback(|| async { error(StatusCode::NOT_FOUND, "Not found") })
        .with_state(web)
}

fn answer(status: StatusCode, cache: &'static str, body: impl Into<Body>) -> Response {
    let mut r = (status, body.into()).into_response();
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    r
}
const LIVE: &str = "public, max-age=1, stale-while-revalidate=5";
const FIXED: &str = "public, max-age=3600";

fn error(status: StatusCode, message: &str) -> Response {
    answer(status, "no-store", json!({ "error": message }).to_string())
}
fn gzip(b: &[u8]) -> Bytes {
    let mut e = GzEncoder::new(Vec::with_capacity(b.len() / 4), Compression::new(6));
    let _ = e.write_all(b);
    e.finish().unwrap_or_default().into()
}
fn takes_gzip(h: &HeaderMap) -> bool {
    h.get(header::ACCEPT_ENCODING).and_then(|v| v.to_str().ok()).is_some_and(|v| v.contains("gzip"))
}
fn packed(h: &HeaderMap, cache: &'static str, plain: Bytes, gz: Option<Bytes>) -> Response {
    let zip = takes_gzip(h);
    let mut r = if zip { answer(StatusCode::OK, cache, gz.unwrap_or_else(|| gzip(&plain))) } else { answer(StatusCode::OK, cache, plain) };
    if zip {
        r.headers_mut().insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    }
    r.headers_mut().insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    r
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> rusqlite::Result<T> + Send + 'static) -> Result<T, Response> {
    match tokio::task::spawn_blocking(f).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => {
            crate::ingest::log(format!("database: {e}"));
            Err(error(StatusCode::INTERNAL_SERVER_ERROR, "Database error"))
        }
        Err(_) => Err(error(StatusCode::INTERNAL_SERVER_ERROR, "Internal error")),
    }
}
impl Web {
    async fn read<T: Send + 'static>(self: &Arc<Self>, f: impl FnOnce(&Db) -> rusqlite::Result<T> + Send + 'static) -> Result<T, Response> {
        let w = self.clone();
        blocking(move || f(&w.db.lock().unwrap_or_else(|e| e.into_inner()))).await
    }
}

async fn snapshot(State(w): State<Arc<Web>>, h: HeaderMap) -> Response {
    let w2 = w.clone();
    let made = blocking(move || {
        let mut p = w2.packed.lock().unwrap_or_else(|e| e.into_inner());
        let mut c = w2.app.core();
        if c.round.is_none() {
            return Ok(None);
        }
        let plain = c.snapshot()?;
        drop(c);
        if plain.as_ptr() != p.0.as_ptr() {
            *p = (plain.clone(), gzip(&plain));
        }
        Ok(Some(p.clone()))
    });
    match made.await {
        Ok(Some((plain, gz))) => packed(&h, LIVE, plain, Some(gz)),
        Ok(None) => error(StatusCode::SERVICE_UNAVAILABLE, "Starting"),
        Err(r) => r,
    }
}

#[derive(Deserialize)]
struct Since {
    since: Option<String>,
}

/// Counts an open stream for as long as it lives.
struct Slot(Arc<Web>);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.streams.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn stream(State(w): State<Arc<Web>>, Query(q): Query<Since>, h: HeaderMap) -> Response {
    if w.streams.fetch_add(1, Ordering::Relaxed) >= w.max_streams {
        w.streams.fetch_sub(1, Ordering::Relaxed);
        return error(StatusCode::SERVICE_UNAVAILABLE, "Too many streams");
    }
    let slot = Slot(w.clone());
    w.streams_peak.fetch_max(w.streams.load(Ordering::Relaxed), Ordering::Relaxed);
    // a reconnecting browser sends where it was; it is newer than the address it first opened
    let at = h.get("last-event-id").and_then(|v| v.to_str().ok()).map(String::from).or(q.since).unwrap_or_default();
    let (resume, position) = {
        let c: std::sync::MutexGuard<Core> = w.app.core();
        (c.resume(&at), c.position())
    };
    let hello = Bytes::from_static(b"retry: 2000\n\n");
    let body = match resume {
        Resume::Reset => {
            let reset = Bytes::from(format!("event: reset\ndata: {}\n\n", json!({ "position": position })));
            Body::from([hello, reset].concat())
        }
        Resume::From(old, rx) => {
            let mut queue: VecDeque<Bytes> = old.iter().map(|e| e.bytes.clone()).collect();
            queue.push_front(hello);
            Body::from_stream(futures_util::stream::unfold((queue, rx, slot), |(mut q, mut rx, slot)| async move {
                let b = match q.pop_front() {
                    Some(b) => b,
                    None => next(&mut rx).await?,
                };
                Some((Ok::<_, Infallible>(b), (q, rx, slot)))
            }))
        }
    };
    let mut r = answer(StatusCode::OK, "no-cache, no-transform", body);
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    r.headers_mut().insert("x-accel-buffering", HeaderValue::from_static("no"));
    r
}

/// The next event or a heartbeat. A client too slow to keep up is cut off and resumes by itself.
async fn next(rx: &mut Receiver<Arc<Event>>) -> Option<Bytes> {
    match tokio::time::timeout(HEARTBEAT, rx.recv()).await {
        Ok(Ok(e)) => Some(e.bytes.clone()),
        Ok(Err(RecvError::Closed | RecvError::Lagged(_))) => None,
        Err(_) => Some(Bytes::from_static(b": \n\n")),
    }
}

#[derive(Deserialize)]
struct Page {
    before: Option<String>,
    limit: Option<u32>,
    proposer: Option<String>,
    address: Option<String>,
}
impl Page {
    fn limit(&self) -> u32 {
        self.limit.unwrap_or(50).clamp(1, MAX_LIMIT)
    }
}
fn is_address(a: &str) -> bool {
    a.len() == 42 && a.starts_with("0x") && a[2..].bytes().all(|b| b.is_ascii_hexdigit())
}

/// `from`: the first block the database has. `next`: pass it as `before` for the next page; null
/// when the kept window ends there and older rows are the public API's.
async fn blocks(State(w): State<Arc<Web>>, Query(p): Query<Page>, h: HeaderMap) -> Response {
    let before = match p.before.as_deref().map(str::parse::<u64>) {
        None => i64::MAX as u64,
        Some(Ok(n)) if n <= i64::MAX as u64 => n,
        _ => return error(StatusCode::BAD_REQUEST, "before must be a block number"),
    };
    if p.proposer.as_deref().is_some_and(|a| !is_address(a)) {
        return error(StatusCode::BAD_REQUEST, "proposer must be an address");
    }
    let (limit, proposer) = (p.limit(), p.proposer.as_deref().map(crate::abi::checksum));
    match w.read(move |db| Ok((db.blocks(before, limit, proposer.as_deref())?, db.range()?))).await {
        Ok((list, range)) => {
            let next = list.last().filter(|_| list.len() == limit as usize).map(|b| b.number);
            packed(&h, LIVE, json!({ "from": range.map(|r| r.0), "next": next, "data": list }).to_string().into(), None)
        }
        Err(r) => r,
    }
}

async fn block(State(w): State<Arc<Web>>, Path(id): Path<String>, h: HeaderMap) -> Response {
    let id = id.trim_start_matches("0x").to_ascii_lowercase();
    match w.read(move |db| Ok(db.block(&id)?.map(|f| (db.missed_at(f.block.number), db.round_of(f.block.number), f)))).await {
        Ok(Some((missed, round, f))) => {
            let missed: Vec<String> = missed.unwrap_or_default().into_iter().map(|m| m.address).collect();
            let round = round.ok().flatten().map(|r| r.0);
            let body = json!({ "block": f.block, "transactions": f.txs, "missed": missed, "round": round });
            packed(&h, if f.block.exact { FIXED } else { LIVE }, body.to_string().into(), None)
        }
        Ok(None) => error(StatusCode::NOT_FOUND, "Block not found"),
        Err(r) => r,
    }
}

async fn transactions(State(w): State<Arc<Web>>, Query(p): Query<Page>, h: HeaderMap) -> Response {
    let before = match p.before.as_deref() {
        None => Some((i64::MAX as u64, 0)),
        Some(s) => s.split_once('-').and_then(|(b, i)| Some((b.parse().ok().filter(|b| *b <= i64::MAX as u64)?, i.parse().ok()?))),
    };
    let Some(before) = before else { return error(StatusCode::BAD_REQUEST, "before must be block-index") };
    if p.address.as_deref().is_some_and(|a| !is_address(a)) {
        return error(StatusCode::BAD_REQUEST, "address must be an address");
    }
    let (limit, address) = (p.limit(), p.address.as_deref().map(str::to_ascii_lowercase));
    match w.read(move |db| Ok((db.txs(before, limit, address.as_deref())?, db.range()?))).await {
        Ok((list, range)) => {
            let next = list.last().filter(|_| list.len() == limit as usize).map(|t| format!("{}-{}", t.0, t.1));
            let data: Vec<Value> = list.into_iter().map(|t| t.2).collect();
            packed(&h, LIVE, json!({ "from": range.map(|r| r.0), "next": next, "data": data }).to_string().into(), None)
        }
        Err(r) => r,
    }
}

async fn transaction(State(w): State<Arc<Web>>, Path(hash): Path<String>, h: HeaderMap) -> Response {
    let hash = hash.trim_start_matches("0x").to_ascii_lowercase();
    match w.read(move |db| db.tx(&hash)).await {
        Ok(Some(t)) => packed(&h, FIXED, json!({ "data": t }).to_string().into(), None),
        Ok(None) => error(StatusCode::NOT_FOUND, "Transaction not found"),
        Err(r) => r,
    }
}

#[derive(Deserialize)]
struct Days {
    days: Option<u64>,
}
/// Missed turns per validator over the last `days`.
async fn missed(State(w): State<Arc<Web>>, Query(q): Query<Days>, h: HeaderMap) -> Response {
    let since = now_ms().saturating_sub(q.days.unwrap_or(30).clamp(1, 3650) * 86_400_000);
    let complete = w.app.core().covers(since);
    match w.read(move |db| db.missed_since(since)).await {
        Ok(list) => {
            let mut by = std::collections::BTreeMap::<String, (u64, u64)>::new();
            for m in list {
                let e = by.entry(m.address).or_default();
                *e = (e.0 + 1, m.ms);
            }
            let data: Value = by.into_iter().map(|(a, (n, last))| (a, json!({ "missed": n, "last": last }))).collect::<serde_json::Map<_, _>>().into();
            packed(&h, "public, max-age=30", json!({ "since": since, "complete": complete, "data": data }).to_string().into(), None)
        }
        Err(r) => r,
    }
}

async fn health(State(w): State<Arc<Web>>) -> Response {
    let bytes = w.read(|db| db.bytes()).await.ok();
    let c = w.app.core();
    let age = c.tip.as_ref().map(|b| now_ms().saturating_sub(b.timestamp) / 1000);
    let ok = c.round.is_some() && age.is_some_and(|a| a < 90);
    let body = json!({
        "ok": ok,
        "version": env!("CARGO_PKG_VERSION"),
        "started": c.started,
        "block": c.height(),
        "age": age,
        "lag_ms": c.lag_ms,
        "round": c.round.as_ref().map(|r| r.number),
        "source": c.source,
        "pushed": c.pushed,
        "polled": c.polled,
        "from": c.lo,
        "since": c.since(),
        "db_bytes": bytes,
        "streams": w.streams.load(Ordering::Relaxed),
        "streams_peak": w.streams_peak.load(Ordering::Relaxed),
        "streams_max": w.max_streams,
    });
    answer(if ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }, "no-store", body.to_string())
}
