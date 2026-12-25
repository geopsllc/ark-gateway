//! Keeps the core current: webhooks push blocks, polling and catch-up cover what they miss, and
//! background tasks confirm RPC blocks, fill the history and refresh the directory.
use crate::core::{now_ms, Core, Round, BLOCK_MS};
use crate::model::{Block, FullBlock};
use crate::source::{Res, Rest, Rpc};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use futures_util::{StreamExt, TryStreamExt};
use tokio::sync::{mpsc, Notify};
use tokio::time::{sleep, timeout};

pub struct App {
    pub core: Mutex<Core>,
    pub rpc: Rpc,
    pub rest: Rest,
    pub poll_ms: u64,
    pub keep_ms: u64,
    pub max_db: u64,
    /// the directory needs another read (new validator or name)
    pub names: Notify,
}

impl App {
    pub fn core(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }
}

pub fn log(s: impl std::fmt::Display) {
    eprintln!("{s}");
}
fn db(e: rusqlite::Error) -> String {
    format!("database: {e}")
}

/// First state: the round, names, votes and supply, then the live loop.
pub async fn run(app: Arc<App>, mut hooks: mpsc::Receiver<FullBlock>) {
    while let Err(e) = start(&app).await {
        log(format!("start: {e}"));
        sleep(Duration::from_secs(5)).await;
    }
    log(format!("live at block {}", app.core().height()));
    let mut errors = 0u32;
    loop {
        let wait = next_poll(&app, errors);
        let done = tokio::select! {
            Some(f) = hooks.recv() => take(&app, f).await,
            _ = sleep(wait) => poll(&app).await,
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
    let rows = app.rest.validators().await?;
    app.core().directory(&rows);
    let supply = app.rest.supply().await?;
    app.core().supply = Some(supply);
    // too far behind to be worth catching up: begin again from the tip
    let (tip, height) = (app.rpc.tip().await?, app.core().height());
    if height > 0 && (tip.saturating_sub(height)) * BLOCK_MS > app.keep_ms {
        let c = &mut *app.core();
        c.db.wipe().map_err(db)?;
        c.tip = None;
        c.lo = 0;
    }
    if app.core().tip.is_none() {
        let b = app.rest.blocks(supply.0, supply.0).await?.pop().ok_or("rest: no tip block")?;
        let f = app.rest.with_txs(b).await?;
        app.core().apply(f, "rest").map_err(db)?;
    }
    let height = app.core().height();
    load_round(app, height).await?;
    catch_up(app).await?;
    votes(app).await
}

/// When to look for the next block: right when it is due without webhooks, later as their backup.
fn next_poll(app: &App, errors: u32) -> Duration {
    if errors > 0 {
        return Duration::from_millis((500 * u64::from(errors)).min(5000));
    }
    let c = app.core();
    let due = c.tip.as_ref().map_or(0, |b| b.timestamp) + BLOCK_MS;
    let first = due + if c.source == "webhook" { 2000 } else { 900 };
    let now = now_ms();
    Duration::from_millis(match now.checked_sub(first) {
        None => first - now,
        Some(late) if late < 3000 => app.poll_ms,
        Some(late) if late < 60_000 => app.poll_ms.max(1000),
        _ => 3000,
    })
}

async fn poll(app: &App) -> Res<()> {
    let next = app.core().height() + 1;
    match app.rpc.block(next).await? {
        Some(f) => take_as(app, f, "rpc").await,
        None => Ok(()),
    }
}

async fn take(app: &App, f: FullBlock) -> Res<()> {
    take_as(app, f, "webhook").await
}

async fn take_as(app: &App, f: FullBlock, source: &'static str) -> Res<()> {
    let n = f.block.number;
    if n <= app.core().height() {
        // polling was first: the webhook still has the exact round and time
        return if f.block.exact { app.core().confirm(vec![f]).map_err(db) } else { Ok(()) };
    }
    if n > app.core().height() + 1 {
        fill(app, n - 1).await?;
    }
    add(app, f, source).await?;
    if app.core().tip.as_ref().is_some_and(|b| b.timestamp + 2 * BLOCK_MS < now_ms()) {
        catch_up(app).await?;
    }
    votes(app).await
}

/// Adds the next block, and gets the next round ready when it was the last of its round.
async fn add(app: &App, f: FullBlock, source: &'static str) -> Res<()> {
    let n = f.block.number;
    if !app.core().round.as_ref().is_some_and(|r| r.rec.has(n)) {
        if let Err(e) = load_round(app, n).await {
            log(format!("round of block {n}: {e}"));
        }
    }
    let renames = app.core().renames(&f.txs);
    if !app.core().apply(f, source).map_err(db)? {
        return Err(format!("block {n} does not follow the tip"));
    }
    if renames {
        app.names.notify_one();
    }
    let (over, live) = {
        let c = app.core();
        let live = c.tip.as_ref().is_some_and(|b| b.timestamp + BLOCK_MS * 3 / 2 > now_ms());
        (c.round.as_ref().is_some_and(|r| !r.rec.has(n + 1)), live)
    };
    if over && live {
        next_round(app).await;
    }
    Ok(())
}

/// The new round's validators from the contract, as soon as the last block is in. If this fails,
/// REST has them by the time the next block arrives.
async fn next_round(app: &App) {
    let (mut old, shift) = match &app.core().round {
        Some(r) => (r.rec.list.clone(), r.shift),
        None => return,
    };
    let n = old.len();
    old.rotate_right(shift.unwrap_or(0) % n);
    for _ in 0..10 {
        match app.rpc.round_validators().await {
            // the node may answer with the old round for a moment
            Ok(raw) if !raw.is_empty() && raw != old => {
                if let Err(e) = app.core().next_round(raw) {
                    log(db(e));
                }
                return;
            }
            Ok(_) => sleep(Duration::from_millis(app.poll_ms)).await,
            Err(e) => {
                log(format!("next round: {e}"));
                sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

/// Makes the round of `height` the running one, from the database or REST.
async fn load_round(app: &App, height: u64) -> Res<()> {
    let stored = app.core().db.round_of(height).map_err(db)?;
    let (number, rec) = match stored {
        Some(r) => r,
        None => {
            let after = app.core().round.as_ref().map(|r| r.number + 1);
            let near = match after {
                Some(n) => app.rest.round(n).await.ok().filter(|r| r.1.has(height)),
                None => None,
            };
            match near {
                Some(r) => r,
                None => app.rest.rounds(1).await?.into_iter().find(|r| r.1.has(height)).ok_or("not known yet")?,
            }
        }
    };
    // where this order starts in the contract's, if the contract is still on this round
    let raw = app.rpc.round_validators().await.unwrap_or_default();
    let n = rec.list.len();
    let shift = raw.iter().position(|a| *a == rec.list[0]).filter(|s| raw.len() == n && (0..n).all(|i| raw[(s + i) % n] == rec.list[i]));
    app.core().set_round(Round { number, rec, next: None, shift }).map_err(db)
}

/// Blocks up to `to`: over RPC, or from REST when it is a long way.
async fn fill(app: &App, to: u64) -> Res<()> {
    loop {
        let from = app.core().height() + 1;
        if from > to {
            return Ok(());
        }
        let mut list = vec![];
        if to - from > 200 {
            list = rest_range(app, from, (from + 99).min(to)).await.unwrap_or_default();
        }
        if list.is_empty() {
            list = app.rpc.blocks(from, (from + 9).min(to)).await?;
        }
        if list.is_empty() {
            return Err(format!("block {from} is not available"));
        }
        for f in list {
            add(app, f, "catch-up").await?;
        }
    }
}

async fn catch_up(app: &App) -> Res<()> {
    let tip = app.rpc.tip().await?;
    fill(app, tip).await
}

/// About how much JSON a block's transactions and logs come to.
fn weight(b: &Block) -> u64 {
    b.payload_size * 2 + b.gas_used / 4
}
/// How much of that is read at once.
const LOAD: u64 = 8 << 20;

/// A contiguous stretch from REST with transactions; what it does not have yet, or is too much at
/// once, is left off.
async fn rest_range(app: &App, from: u64, to: u64) -> Res<Vec<FullBlock>> {
    let (mut out, mut load): (Vec<FullBlock>, u64) = (vec![], 0);
    for (i, b) in app.rest.blocks(from, to).await?.into_iter().enumerate() {
        load += weight(&b);
        if b.number != from + i as u64 || (load > LOAD && !out.is_empty()) {
            break;
        }
        out.push(if b.transactions_count > 0 { app.rest.with_txs(b).await? } else { FullBlock { block: b, txs: vec![] } });
    }
    Ok(out)
}

async fn votes(app: &App) -> Res<()> {
    let list = app.rpc.validators().await?;
    if app.core().votes(list) {
        app.names.notify_one();
    }
    Ok(())
}

/// Replaces blocks read over RPC with REST's exact ones.
pub async fn confirm(app: Arc<App>) {
    let mut wait = 500;
    loop {
        sleep(Duration::from_millis(wait)).await;
        let Ok(Some((lo, hi))) = app.core().db.inexact() else {
            wait = 500;
            continue;
        };
        let done = match rest_range(&app, lo, hi.min(lo + 99)).await {
            Ok(l) if !l.is_empty() => app.core().confirm(l).map_err(db).is_ok(),
            _ => false,
        };
        wait = if done { 500 } else { (wait * 2).min(30_000) };
    }
}

/// Fills the history down to `keep_days` (or genesis), newest first, then only prunes.
pub async fn backfill(app: Arc<App>) {
    while app.core().round.is_none() || app.core().lo == 0 {
        sleep(Duration::from_millis(500)).await;
    }
    let mut said = false;
    loop {
        match step(&app).await {
            Ok(true) => {}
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
    let (lo, first) = {
        let c = app.core();
        if c.covers(now_ms().saturating_sub(app.keep_ms)) {
            return Ok(false);
        }
        if c.db.used().map_err(db)? > app.max_db / 10 * 8 {
            return Ok(false); // full: tidy() drops from this end
        }
        (c.lo, c.genesis + 1)
    };
    // four pages at a time, stored from the top down
    let pages: Vec<(u64, u64)> = (0..4u64).map_while(|i| lo.checked_sub(1 + i * 100).filter(|hi| *hi >= first).map(|hi| (hi.saturating_sub(99).max(first), hi))).collect();
    let low = pages.last().map_or(first, |p| p.0);
    // the rounds of these blocks first, so their missed turns are known
    let mut page = 1;
    while app.core().db.round_of(low).map_err(db)?.is_none() {
        let newest = app.core().round.as_ref().map_or(0, |r| r.number);
        let at = app.core().db.round_of(lo).map_err(db)?.map_or(newest, |r| r.0);
        let list = app.rest.rounds((newest.saturating_sub(at)) / 100 + page).await?;
        if list.is_empty() {
            return Err(format!("no round for block {low}"));
        }
        app.core().db.put_rounds(&list).map_err(db)?;
        page += 1;
    }
    // from the newest down, as much as is wise to hold at once
    let (mut list, mut load) = (vec![], 0);
    for page in futures_util::future::join_all(pages.iter().map(|(a, z)| app.rest.blocks(*a, *z))).await {
        for b in page?.into_iter().rev() {
            load += weight(&b);
            if b.number + 1 + list.len() as u64 != lo || (load > LOAD && !list.is_empty()) {
                load = u64::MAX / 2; // nothing after it either
                break;
            }
            list.push(b);
        }
    }
    let full = list.into_iter().rev().map(|b| async move { if b.transactions_count > 0 { app.rest.with_txs(b).await } else { Ok(FullBlock { block: b, txs: vec![] }) } });
    let full: Vec<FullBlock> = futures_util::stream::iter(full).buffered(4).try_collect().await?;
    if !app.core().prepend(&full).map_err(db)? {
        return Err("a page came back incomplete".into());
    }
    Ok(true)
}

/// Names and keys: at once when something new shows up, else every half hour. Also notices a reset.
pub async fn directory(app: Arc<App>, genesis: String) {
    loop {
        let news = timeout(Duration::from_secs(1800), app.names.notified()).await.is_ok();
        // REST may trail the block by a moment: look again until it shows
        for wait in if news { &[1, 2, 5, 15][..] } else { &[0] } {
            sleep(Duration::from_secs(*wait)).await;
            match app.rest.validators().await {
                Ok(rows) => {
                    if app.core().directory(&rows) {
                        break;
                    }
                }
                Err(e) => log(e),
            }
        }
        if app.rest.genesis().await.is_ok_and(|g| g.1 != genesis) {
            log("the chain was reset: restarting");
            std::process::exit(3);
        }
    }
}
