//! Keeps the core current: webhooks say when there is a block, polling covers what they miss, and
//! background tasks fill the history and count voters. All data comes from the node's own API; it
//! also forges, so nothing here asks for much at once.
use crate::core::{now_ms, Core, Round, TOP};
use crate::model::{Block, FullBlock};
use crate::order::{misses, Miss};
use crate::source::{Api, Res};
use futures_util::{StreamExt, TryStreamExt};
use std::collections::{HashMap, VecDeque};
use std::sync::{atomic::{AtomicU8, Ordering::Relaxed}, Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::sleep;

pub struct App {
    pub core: Mutex<Core>,
    pub api: Api,
    pub poll_ms: u64,
    pub keep_ms: u64,
    pub max_db: u64,
    /// forging orders of rounds looked at lately
    pub orders: Mutex<VecDeque<(u64, Vec<String>)>>,
    /// what to read again now the chain moved on: 0 nothing, 1 the round and the top validators, 2 all
    pub stale: AtomicU8,
    /// validators whose voters changed
    pub recount: Mutex<VecDeque<String>>,
}

impl App {
    pub fn core(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn order(&self, round: u64) -> Res<Vec<String>> {
        let hit = |l: &VecDeque<(u64, Vec<String>)>| l.iter().find(|o| o.0 == round).map(|o| o.1.clone());
        if let Some(o) = hit(&self.orders.lock().unwrap_or_else(|e| e.into_inner())) {
            return Ok(o);
        }
        let seats = self.core().net.seats;
        let o = self.api.round(round, seats).await?;
        let mut l = self.orders.lock().unwrap_or_else(|e| e.into_inner());
        l.push_back((round, o.clone()));
        if l.len() > 16 {
            l.pop_front();
        }
        Ok(o)
    }
}

pub fn log(s: impl std::fmt::Display) {
    eprintln!("{s}");
}
fn db(e: rusqlite::Error) -> String {
    format!("database: {e}")
}

/// A block the node says it applied: height and id.
pub type News = (u64, String);

pub async fn run(app: Arc<App>, mut hooks: mpsc::Receiver<News>) {
    while let Err(e) = start(&app).await {
        log(format!("start: {e}"));
        sleep(Duration::from_secs(5)).await;
    }
    log(format!("live at block {}", app.core().height()));
    let mut errors = 0u32;
    loop {
        let wait = next_poll(&app, errors);
        let done = tokio::select! {
            Some((h, id)) = hooks.recv() => follow(&app, h, &id, "webhook").await,
            _ = sleep(wait) => match app.api.last().await {
                Ok(b) => follow(&app, b.height, &b.id, "poll").await,
                Err(e) => Err(e),
            },
        };
        match done {
            Ok(()) => errors = 0,
            Err(e) => {
                errors += 1;
                if errors == 1 || errors % 20 == 0 {
                    log(format!("live: {e}"));
                }
            }
        }
    }
}

async fn start(app: &App) -> Res<()> {
    let last = app.api.last().await?;
    let counts: HashMap<String, u64> = {
        let mut c = app.core();
        // too far behind to be worth catching up: begin again from the tip
        if c.tip.as_ref().is_some_and(|t| last.ms.saturating_sub(t.ms) > app.keep_ms) {
            c.wipe().map_err(db)?;
        }
        c.db.meta("voters").map_err(db)?.and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default()
    };
    load(app).await?;
    for (k, n) in counts {
        app.core().set_voters(&k, n);
    }
    if app.core().tip.is_none() {
        let b = blocks(app, last.height, last.height).await?.remove(0);
        app.core().apply(b, &[], "start").map_err(db)?;
    }
    follow(app, last.height, &last.id, "catch-up").await?;
    running_round(app).await
}

/// All validators and the supply.
async fn load(app: &App) -> Res<()> {
    let rows = app.api.validators(true).await?;
    app.core().directory(rows);
    let supply = app.api.supply().await?;
    app.core().supply = Some(supply);
    Ok(())
}

/// When to look for the next block: right when it is due without webhooks, later as their backup.
fn next_poll(app: &App, errors: u32) -> Duration {
    if errors > 0 {
        return Duration::from_millis((250 * u64::from(errors)).min(5000));
    }
    let c = app.core();
    let due = c.tip.as_ref().map_or(0, |b| b.ms) + c.net.block_ms;
    let first = due + if c.source == "webhook" { 2000 } else { 300 };
    let now = now_ms();
    Duration::from_millis(match now.checked_sub(first) {
        None => first - now,
        // a missed turn puts the next block 8 s later: no hurry in between
        Some(late) if late % c.net.block_ms < 3000 && late < 60_000 => app.poll_ms,
        _ => 1000,
    })
}

/// Goes to the block the node is at.
async fn follow(app: &App, height: u64, id: &str, source: &'static str) -> Res<()> {
    let at = app.core().tip.as_ref().map(|t| (t.height, t.id.clone())).ok_or("no tip")?;
    if height < at.0 || (height == at.0 && id == at.1) {
        return refresh(app).await; // known; or the node is going back, and says so with its next blocks
    }
    if height == at.0 {
        return forked(app).await;
    }
    let mut from = at.0 + 1;
    while from <= height {
        for f in blocks(app, from, (from + 99).min(height)).await? {
            let (n, before) = (f.block.height, app.core().tip.clone().ok_or("no tip")?);
            if f.block.previous != before.id {
                return forked(app).await;
            }
            let named: Vec<String> = f.txs.iter().flat_map(|t| t["asset"]["votes"].as_array().into_iter().flatten()).filter_map(|v| Some(v.as_str()?.get(1..)?.to_string())).collect();
            // registrations, votes and resignations change more than the first 100 rows can show
            let mut all = f.txs.iter().any(|t| t["typeGroup"] == 1 && matches!(t["type"].as_u64(), Some(2 | 3 | 7)));
            let m = missed(app, before.ms, n, f.block.ms).await?;
            app.core().apply(f, &m, if n == height { source } else { "catch-up" }).map_err(db)?;
            all |= n % app.core().net.seats == 0; // a round is over: everyone is ranked again
            app.stale.fetch_max(if all { 2 } else { 1 }, Relaxed);
            if !named.is_empty() {
                app.recount.lock().unwrap_or_else(|e| e.into_inner()).extend(named);
            }
            from = n + 1;
        }
    }
    refresh(app).await
}

/// The round and the validators as of the newest block. Votes move with every block: its reward
/// counts for whoever its validator votes for.
async fn refresh(app: &App) -> Res<()> {
    let what = app.stale.load(Relaxed);
    if what > 0 {
        running_round(app).await?;
        let rows = app.api.validators(what > 1).await?;
        app.core().directory(rows);
        app.stale.store(0, Relaxed);
    }
    Ok(())
}

/// The turns missed before the block at `height`, from its time and that of the block before.
async fn missed(app: &App, before: u64, height: u64, ms: u64) -> Res<Vec<Miss>> {
    let net = app.core().net.clone();
    let (a, z) = (net.slot(before), net.slot(ms));
    if z <= a + 1 {
        return Ok(vec![]);
    }
    Ok(misses(&net, a, (height, z), &app.order(net.round(height)).await?))
}

/// The round of the next block; the node has it as soon as the last block of the round before is in.
async fn running_round(app: &App) -> Res<()> {
    let number = {
        let c = app.core();
        c.net.round(c.height() + 1)
    };
    if app.core().round.as_ref().is_some_and(|r| r.number == number) {
        return Ok(());
    }
    let mut tries = 0;
    let order = loop {
        match app.order(number).await {
            Err(_) if tries < 20 => tries += 1,
            r => break r?,
        }
        sleep(Duration::from_millis(100)).await;
    };
    app.core().set_round(Round { number, order });
    Ok(())
}

/// Our newest blocks are not the node's: goes back to the last one both have.
async fn forked(app: &App) -> Res<()> {
    let top = app.core().height();
    let from = top.saturating_sub(99).max(1);
    let ours = app.core().db.ids(from).map_err(db)?;
    let theirs: HashMap<u64, String> = app.api.blocks(from, top).await?.into_iter().map(|b| (b.height, b.id)).collect();
    let Some(split) = ours.iter().find(|(h, id)| theirs.get(h).is_some_and(|t| t != id)).map(|o| o.0) else {
        return Err("the node's newest block does not follow ours yet".into());
    };
    log(format!("the chain forked: {} blocks from {split} on are read again", top + 1 - split));
    // what the node said about rounds in between may have changed too
    app.orders.lock().unwrap_or_else(|e| e.into_inner()).clear();
    // everything new first, so clients go from one state straight to the other
    let first = if split == ours[0].0 { Some(blocks(app, split, split).await?.remove(0)) } else { None };
    let number = app.core().net.round(if first.is_some() { split + 1 } else { split });
    let (order, rows, supply) = (app.order(number).await?, app.api.validators(true).await?, app.api.supply().await?);
    let mut c = app.core();
    match first {
        Some(f) => {
            c.wipe().map_err(db)?;
            c.apply(f, &[], "start").map_err(db)?;
        }
        None => c.rewind(split - 1).map_err(db)?,
    }
    c.directory(rows);
    c.supply = Some(supply);
    c.set_round(Round { number, order });
    Ok(())
}

/// How much of transactions is read at once.
const LOAD: u64 = 4 << 20;

/// Blocks with their transactions, from `from` on without a gap; fewer when they are large. The
/// node's database has a new block a moment after the node says so.
async fn blocks(app: &App, from: u64, to: u64) -> Res<Vec<FullBlock>> {
    let mut list = vec![];
    for _ in 0..60 {
        list = app.api.blocks(from, to).await?;
        if list.first().is_some_and(|b| b.height == from) {
            break;
        }
        sleep(Duration::from_millis(40)).await;
    }
    let (mut n, mut load) = (0, 0);
    for b in &list {
        load += b.payload * 3;
        if b.height != from + n as u64 || (load > LOAD && n > 0) {
            break;
        }
        n += 1;
    }
    if n == 0 {
        return Err(format!("block {from} is not available"));
    }
    list.truncate(n);
    futures_util::stream::iter(list.into_iter().map(|b| with_txs(app, b))).buffered(4).try_collect().await
}
async fn with_txs(app: &App, b: Block) -> Res<FullBlock> {
    if b.transactions == 0 {
        return Ok(FullBlock { block: b, txs: vec![] });
    }
    for _ in 0..20 {
        if let Ok(f) = app.api.with_txs(b.clone()).await {
            return Ok(f);
        }
        sleep(Duration::from_millis(50)).await;
    }
    app.api.with_txs(b).await
}

/// Fills the history down to `keep_days`, newest first, then only prunes.
pub async fn backfill(app: Arc<App>) {
    while app.core().round.is_none() || app.core().lo == 0 {
        sleep(Duration::from_millis(500)).await;
    }
    let mut said = false;
    loop {
        match step(&app).await {
            // a breath between pages; the whole history takes some minutes
            Ok(true) => sleep(Duration::from_millis(30)).await,
            Ok(false) => {
                if !said {
                    log(format!("history from block {}", app.core().lo));
                    said = true;
                }
                // two hours extra, so the window stays full until the next pass
                let old = now_ms().saturating_sub(app.keep_ms + 7_200_000);
                if let Err(e) = tidy(&app, old).await {
                    log(db(e));
                }
                sleep(Duration::from_secs(600)).await;
            }
            Err(e) => {
                log(format!("history: {e}"));
                sleep(Duration::from_secs(20)).await;
            }
        }
    }
}

/// Drops blocks older than `old`, and when the database is over its size the oldest ones too, a
/// few at a time so live blocks are not held up.
async fn tidy(app: &App, old: u64) -> rusqlite::Result<()> {
    let relo = |c: &mut Core| {
        c.lo = c.db.range()?.map_or(c.lo, |r| r.0);
        Ok::<_, rusqlite::Error>(())
    };
    let mut over = {
        let c = &mut *app.core();
        c.db.prune(old)?;
        relo(c)?;
        c.db.used()? > app.max_db
    };
    while over {
        {
            let c = &mut *app.core();
            let to = c.lo + (c.height() - c.lo).div_ceil(100);
            c.db.cut(to)?;
            relo(c)?;
            over = c.db.used()? > app.max_db / 10 * 9 && c.lo < c.height();
        }
        sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

async fn step(app: &App) -> Res<bool> {
    let lo = {
        let c = app.core();
        // full: tidy() drops from this end
        if c.covers(now_ms().saturating_sub(app.keep_ms)) || c.db.used().map_err(db)? > app.max_db / 10 * 8 {
            return Ok(false);
        }
        c.db.block(&c.lo.to_string()).map_err(db)?.ok_or("the oldest block is gone")?.block
    };
    // the newest stretch below, four pages at a time: as many as are wise to hold at once
    let pages = (0..4u64).rev().filter_map(|i| (lo.height - 1).checked_sub(i * 100).filter(|top| *top > 0)).map(|top| app.api.blocks(top.saturating_sub(99).max(1), top));
    let mut list: Vec<Block> = futures_util::future::try_join_all(pages).await?.into_iter().flatten().collect();
    let mut load = 0;
    let keep = list.iter().rev().take_while(|b| { load += b.payload * 3; load <= LOAD }).count().max(1);
    list.drain(..list.len().saturating_sub(keep));
    let mut steps = vec![];
    for (a, b) in list.iter().zip(list.iter().skip(1).chain([&lo])) {
        if a.id != b.previous {
            return Err(format!("block {} does not follow {}", b.height, a.height));
        }
        steps.push((a.ms, b.height, b.ms));
    }
    let gone = futures_util::stream::iter(steps.into_iter().map(|(a, h, b)| missed(app, a, h, b))).buffered(4).try_collect::<Vec<_>>().await?.concat();
    let full: Vec<FullBlock> = futures_util::stream::iter(list.into_iter().map(|b| with_txs(app, b))).buffered(4).try_collect().await?;
    if !app.core().prepend(&full, &gone).map_err(db)? {
        return Err("a page came back incomplete".into());
    }
    Ok(true)
}

/// Counts the voters of the top validators, one at a time: at once after a vote, else each every
/// quarter of an hour or so.
pub async fn voters(app: Arc<App>) {
    let mut counted: HashMap<String, u64> = HashMap::new();
    loop {
        let queued = app.recount.lock().unwrap_or_else(|e| e.into_inner()).pop_front();
        let top: Vec<String> = app.core().ranked().into_iter().filter(|v| (1..=TOP).contains(&v.rank)).map(|v| v.public_key.clone()).collect();
        let fresh = top.iter().all(|k| counted.contains_key(k));
        let next = queued.filter(|k| top.contains(k)).or_else(|| top.into_iter().min_by_key(|k| counted.get(k).copied().unwrap_or(0)));
        let Some(key) = next else {
            sleep(Duration::from_secs(2)).await;
            continue;
        };
        counted.insert(key.clone(), now_ms());
        if let Ok(n) = app.api.voters(&key).await {
            let mut c = app.core();
            if c.set_voters(&key, n) {
                let all: HashMap<&String, u64> = c.validators.iter().filter_map(|(k, v)| Some((k, v.voters?))).collect();
                let _ = c.db.set_meta("voters", &serde_json::to_string(&all).unwrap());
            }
        }
        for _ in 0..if fresh { 40 } else { 1 } {
            sleep(Duration::from_millis(250)).await;
            if !app.recount.lock().unwrap_or_else(|e| e.into_inner()).is_empty() {
                break;
            }
        }
    }
}
