//! The public side: snapshot, stream and history.
use crate::core::{now_ms, Next};
use crate::db::Db;
use crate::ingest::App;
use crate::visitors::{visitor, Visitors};
use axum::{
    body::Body,
    extract::{rejection::QueryRejection, ConnectInfo, Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use bytes::Bytes;
use flate2::{write::GzEncoder, Compression};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{convert::Infallible, io::Write, net::SocketAddr, sync::{Arc, Mutex}, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const HEARTBEAT: Duration = Duration::from_secs(20);
const MAX_LIMIT: u32 = 100;
/// transactions in one answer, by size
const PAGE_BYTES: usize = 2 << 20;
/// answers made at once
const BUILDERS: usize = 4;
/// answers held in memory at once, until their readers have them
const SENDING_KB: u32 = 64 << 10;

pub struct Web {
    pub app: Arc<App>,
    /// a connection of its own, so history reads never hold up live blocks
    pub db: Mutex<Db>,
    pub visitors: Arc<Visitors>,
    builders: Arc<Semaphore>,
    sending: Arc<Semaphore>,
    /// the last snapshot, packed: (plain, gzip)
    packed: Mutex<(Bytes, Bytes)>,
}

pub fn router(web: Arc<Web>) -> Router {
    Router::new()
        .route("/v1/snapshot", get(snapshot))
        .route("/v1/stream", get(stream))
        .route("/v1/blocks", get(blocks))
        .route("/v1/blocks/{id}", get(block))
        .route("/v1/transactions", get(transactions))
        .route("/v1/transactions/{hash}", get(transaction))
        .route("/v1/validators", get(validators))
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
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    r
}
const LIVE: &str = "public, max-age=1, stale-while-revalidate=5";
const FIXED: &str = "public, max-age=3600";

fn error(status: StatusCode, message: &str) -> Response {
    answer(status, "no-store", json!({ "error": message }).to_string())
}
fn gzip(b: &[u8]) -> Vec<u8> {
    let mut e = GzEncoder::new(Vec::with_capacity(b.len() / 4), Compression::new(6));
    let _ = e.write_all(b);
    e.finish().unwrap_or_default()
}
fn takes_gzip(h: &HeaderMap) -> bool {
    h.get(header::ACCEPT_ENCODING).and_then(|v| v.to_str().ok()).is_some_and(|v| v.contains("gzip"))
}
fn packed(cache: &'static str, body: Bytes, zip: bool) -> Response {
    let mut r = answer(StatusCode::OK, cache, body);
    if zip {
        r.headers_mut().insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    }
    r.headers_mut().insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    r
}
/// An answer that counts as held until the last of it is sent.
struct Held(Vec<u8>, #[allow(dead_code)] OwnedSemaphorePermit);
impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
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
    pub fn new(app: Arc<App>, db: Db, visitors: Arc<Visitors>) -> Web {
        Web { app, db: Mutex::new(db), visitors, builders: Arc::new(Semaphore::new(BUILDERS)), sending: Arc::new(Semaphore::new(SENDING_KB as usize)), packed: Mutex::default() }
    }

    /// Answers with what `f` reads: how long it may be cached and the JSON, or None if there is no
    /// such thing. A few at a time and within a fixed amount of memory; the rest are told to wait.
    async fn read(self: &Arc<Self>, h: &HeaderMap, f: impl FnOnce(&Db) -> rusqlite::Result<Option<(&'static str, Value)>> + Send + 'static) -> Response {
        let busy = || error(StatusCode::SERVICE_UNAVAILABLE, "Busy, try again");
        let Ok(Ok(turn)) = tokio::time::timeout(Duration::from_secs(5), self.builders.clone().acquire_owned()).await else { return busy() };
        let (w, zip) = (self.clone(), takes_gzip(h));
        let made = blocking(move || {
            let _turn = turn; // kept until the work is done, even if the visitor has left
            let found = f(&w.db.lock().unwrap_or_else(|e| e.into_inner()))?;
            Ok(found.map(|(cache, v)| {
                let plain = v.to_string();
                drop(v);
                (cache, if zip { gzip(plain.as_bytes()) } else { plain.into_bytes() })
            }))
        });
        match made.await {
            Ok(Some((cache, body))) => match self.sending.clone().try_acquire_many_owned((body.len() as u32 / 1024 + 1).min(SENDING_KB)) {
                Ok(room) => packed(cache, Bytes::from_owner(Held(body, room)), zip),
                Err(_) => busy(),
            },
            Ok(None) => error(StatusCode::NOT_FOUND, "Not found"),
            Err(r) => r,
        }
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
            *p = (plain.clone(), gzip(&plain).into());
        }
        Ok(Some(p.clone()))
    });
    match made.await {
        Ok(Some((plain, gz))) => {
            let zip = takes_gzip(&h);
            packed(LIVE, if zip { gz } else { plain }, zip)
        }
        Ok(None) => error(StatusCode::SERVICE_UNAVAILABLE, "Starting"),
        Err(r) => r,
    }
}

#[derive(Deserialize)]
struct Since {
    since: Option<String>,
}

async fn stream(State(w): State<Arc<Web>>, ConnectInfo(peer): ConnectInfo<SocketAddr>, q: Asked<Since>, h: HeaderMap) -> Response {
    let Ok(Query(q)) = q else { return bad_query() };
    let Some(slot) = w.visitors.enter(visitor(peer.ip(), &h)) else { return error(StatusCode::SERVICE_UNAVAILABLE, "Too many streams") };
    // a reconnecting browser sends where it was; it is newer than the address it first opened
    let at = h.get("last-event-id").and_then(|v| v.to_str().ok()).map(String::from).or(q.since).unwrap_or_default();
    let (resume, position, news) = {
        let c = w.app.core();
        (c.resume(&at), c.position(), c.live.subscribe())
    };
    let hello = Bytes::from_static(b"retry: 2000\n\n");
    let body = match resume {
        None => {
            let reset = Bytes::from(format!("event: reset\ndata: {}\n\n", json!({ "position": position })));
            Body::from([hello, reset].concat())
        }
        Some(at) => Body::from_stream(futures_util::stream::unfold((Some(hello), at, news, w, slot), |(hello, mut at, mut news, w, slot)| async move {
            if let Some(b) = hello {
                return Some((Ok::<_, Infallible>(b), (None, at, news, w, slot)));
            }
            let b = loop {
                news.borrow_and_update();
                let next = w.app.core().after(at);
                match next {
                    Next::Event(e) => {
                        at = e.seq;
                        break e.bytes.clone();
                    }
                    Next::Gone => return None, // too slow to keep up: it resumes or resets by itself
                    Next::Wait => match tokio::time::timeout(HEARTBEAT, news.changed()).await {
                        Ok(Ok(())) => {}
                        Ok(Err(_)) => return None,
                        Err(_) => break Bytes::from_static(b": \n\n"),
                    },
                }
            };
            Some((Ok(b), (None, at, news, w, slot)))
        })),
    };
    let mut r = answer(StatusCode::OK, "no-cache, no-transform", body);
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    r.headers_mut().insert("x-accel-buffering", HeaderValue::from_static("no"));
    r
}

type Asked<T> = Result<Query<T>, QueryRejection>;
fn bad_query() -> Response {
    error(StatusCode::BAD_REQUEST, "Unreadable query")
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
    a.len() == 34 && a.bytes().all(|b| b.is_ascii_alphanumeric())
}
fn is_key(k: &str) -> bool {
    k.len() == 66 && k.bytes().all(|b| b.is_ascii_hexdigit())
}
/// Whether a block is deep enough that no fork will take it back.
fn settled(w: &Web) -> impl Fn(u64) -> &'static str {
    let c = w.app.core();
    let top = c.height().saturating_sub(c.net.seats);
    move |height| if height < top { FIXED } else { LIVE }
}

/// `from`: the first block the database has. `next`: pass it as `before` for the next page; null
/// when the kept window ends there and older rows are the public API's.
async fn blocks(State(w): State<Arc<Web>>, p: Asked<Page>, h: HeaderMap) -> Response {
    let Ok(Query(p)) = p else { return bad_query() };
    let before = match p.before.as_deref().map(str::parse::<u64>) {
        None => i64::MAX as u64,
        Some(Ok(n)) if n <= i64::MAX as u64 => n,
        _ => return error(StatusCode::BAD_REQUEST, "before must be a height"),
    };
    if p.proposer.as_deref().is_some_and(|a| !is_key(a)) {
        return error(StatusCode::BAD_REQUEST, "proposer must be a public key");
    }
    let (limit, proposer) = (p.limit(), p.proposer.as_deref().map(str::to_ascii_lowercase));
    w.read(&h, move |db| {
        let list = db.blocks(before, limit, proposer.as_deref())?;
        let next = list.last().filter(|_| list.len() == limit as usize).and_then(|b| b["height"].as_u64());
        Ok(Some((LIVE, json!({ "from": db.range()?.map(|r| r.0), "next": next, "data": list }))))
    })
    .await
}

async fn block(State(w): State<Arc<Web>>, Path(id): Path<String>, h: HeaderMap) -> Response {
    let (id, cache, net) = (id.to_ascii_lowercase(), settled(&w), w.app.core().net.clone());
    w.read(&h, move |db| {
        let Some(f) = db.block(&id)? else { return Ok(None) };
        let n = f.block.height;
        let missed: Vec<String> = db.missed_at(n)?.into_iter().map(|m| m.validator).collect();
        Ok(Some((cache(n), json!({ "block": f.block.body, "transactions": f.txs, "missed": missed, "round": net.round(n) }))))
    })
    .await
}

/// Every validator there is, by rank.
async fn validators(State(w): State<Arc<Web>>, h: HeaderMap) -> Response {
    let app = w.app.clone();
    w.read(&h, move |_| {
        let c = app.core();
        let rows = json!(c.ranked());
        Ok((!c.validators.is_empty()).then(|| (LIVE, json!({ "position": c.position(), "data": rows }))))
    })
    .await
}

async fn transactions(State(w): State<Arc<Web>>, p: Asked<Page>, h: HeaderMap) -> Response {
    let Ok(Query(p)) = p else { return bad_query() };
    let before = match p.before.as_deref() {
        None => Some((i64::MAX as u64, 0)),
        Some(s) => s.split_once('-').and_then(|(b, i)| Some((b.parse().ok().filter(|b| *b <= i64::MAX as u64)?, i.parse().ok()?))),
    };
    let Some(before) = before else { return error(StatusCode::BAD_REQUEST, "before must be block-index") };
    if p.address.as_deref().is_some_and(|a| !is_address(a)) {
        return error(StatusCode::BAD_REQUEST, "address must be an address");
    }
    let (limit, address) = (p.limit(), p.address.clone());
    w.read(&h, move |db| {
        let (list, early) = db.txs(before, limit, PAGE_BYTES, address.as_deref())?;
        let next = list.last().filter(|_| early || list.len() == limit as usize).map(|t| format!("{}-{}", t.0, t.1));
        let data: Vec<Value> = list.into_iter().map(|t| t.2).collect();
        Ok(Some((LIVE, json!({ "from": db.range()?.map(|r| r.0), "next": next, "data": data }))))
    })
    .await
}

async fn transaction(State(w): State<Arc<Web>>, Path(id): Path<String>, h: HeaderMap) -> Response {
    let (id, cache) = (id.to_ascii_lowercase(), settled(&w));
    w.read(&h, move |db| Ok(db.tx(&id)?.map(|t| (cache(t["height"].as_u64().unwrap_or(u64::MAX)), json!({ "data": t }))))).await
}

#[derive(Deserialize)]
struct Days {
    days: Option<u64>,
}
/// Missed turns per validator over the last `days`.
async fn missed(State(w): State<Arc<Web>>, q: Asked<Days>, h: HeaderMap) -> Response {
    let Ok(Query(q)) = q else { return bad_query() };
    let since = now_ms().saturating_sub(q.days.unwrap_or(30).clamp(1, 3650) * 86_400_000);
    let complete = w.app.core().covers(since);
    w.read(&h, move |db| {
        let mut by = std::collections::BTreeMap::<String, (u64, u64)>::new();
        for m in db.missed_since(since)? {
            let e = by.entry(m.validator).or_default();
            *e = (e.0 + 1, m.ms);
        }
        let data: Value = by.into_iter().map(|(a, (n, last))| (a, json!({ "missed": n, "last": last }))).collect::<serde_json::Map<_, _>>().into();
        Ok(Some(("public, max-age=30", json!({ "since": since, "complete": complete, "data": data }))))
    })
    .await
}

async fn health(State(w): State<Arc<Web>>) -> Response {
    let (open, peak) = w.visitors.count();
    let c = w.app.core();
    let age = c.tip.as_ref().map(|b| now_ms().saturating_sub(b.ms) / 1000);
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
        "db_bytes": c.db.bytes().ok(),
        "streams": open,
        "streams_peak": peak,
        "streams_max": w.visitors.max,
    });
    answer(if ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }, "no-store", body.to_string())
}
