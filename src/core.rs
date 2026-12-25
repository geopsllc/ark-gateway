//! The gateway's picture of the chain: tip, running round, validators, and the events it sends.
use crate::db::Db;
use crate::model::{Block, FullBlock, LastBlock, Validator};
use crate::order::{Miss, Network};
use bytes::Bytes;
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

/// events kept for clients that reconnect (over an hour of blocks)
const RING: usize = 1500;
/// and their size together: full blocks are megabytes each
const RING_BYTES: usize = 32 << 20;
const RECENT_BLOCKS: u32 = 100;
const RECENT_TXS: u32 = 50;
const RECENT_TXS_BYTES: usize = 1 << 20;
const DAY_MS: u64 = 86_400_000;
/// validators in the snapshot, by rank; the rest are in /v1/validators
pub const TOP: u32 = 100;

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

pub struct Event {
    pub seq: u64,
    pub bytes: Bytes,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Round {
    pub number: u64,
    /// public keys: the slot's validator is order[slot % seats]
    pub order: Vec<String>,
}

pub struct Core {
    pub db: Db,
    pub net: Network,
    pub tip: Option<Block>,
    pub supply: Option<(u64, u128)>,
    pub round: Option<Round>,
    /// by public key
    pub validators: BTreeMap<String, Validator>,
    /// lowest block stored
    pub lo: u64,
    pub source: &'static str,
    /// for the status: when this run began, how late the last live block was, how many came each way
    pub started: u64,
    pub lag_ms: Option<u64>,
    pub pushed: u64,
    pub polled: u64,
    run: String,
    seq: u64,
    ring: VecDeque<Arc<Event>>,
    ring_bytes: usize,
    /// the newest event's number
    pub live: watch::Sender<u64>,
    snapshot: Option<Bytes>,
}

pub enum Next {
    Event(Arc<Event>),
    /// nothing newer yet
    Wait,
    /// the reader fell behind what is kept
    Gone,
}

impl Core {
    pub fn new(db: Db, net: Network) -> rusqlite::Result<Core> {
        let range = db.range()?;
        let tip = match range {
            Some((_, hi)) => db.block(&hi.to_string())?.map(|f| f.block),
            None => None,
        };
        Ok(Core {
            lo: range.map_or(0, |r| r.0),
            round: None,
            db,
            net,
            started: now_ms(),
            lag_ms: None,
            pushed: 0,
            polled: 0,
            tip,
            supply: None,
            validators: BTreeMap::new(),
            source: "starting",
            run: format!("{:x}", now_ms()),
            seq: 0,
            ring: VecDeque::new(),
            ring_bytes: 0,
            live: watch::channel(0).0,
            snapshot: None,
        })
    }

    pub fn height(&self) -> u64 {
        self.tip.as_ref().map_or(0, |b| b.height)
    }
    /// When the oldest block kept was made.
    pub fn since(&self) -> Option<u64> {
        self.db.time(self.lo).ok().flatten()
    }

    pub fn position(&self) -> String {
        format!("{}-{}", self.run, self.seq)
    }

    fn emit(&mut self, kind: &str, data: Value) {
        self.seq += 1;
        self.snapshot = None;
        let bytes = Bytes::from(format!("id: {}\nevent: {kind}\ndata: {data}\n\n", self.position()));
        let e = Arc::new(Event { seq: self.seq, bytes });
        self.ring_bytes += e.bytes.len();
        self.ring.push_back(e);
        while self.ring.len() > RING || (self.ring_bytes > RING_BYTES && self.ring.len() > 1) {
            self.ring_bytes -= self.ring.pop_front().map_or(0, |e| e.bytes.len());
        }
        self.live.send_replace(self.seq);
    }

    /// The event number a client's `position` stands for; None when it must read the snapshot again.
    pub fn resume(&self, position: &str) -> Option<u64> {
        let seq = position.strip_prefix(&self.run)?.strip_prefix('-')?.parse::<u64>().ok()?;
        (seq <= self.seq && !matches!(self.after(seq), Next::Gone)).then_some(seq)
    }

    /// The event after number `seq`. Readers come back one event at a time, so a slow one holds
    /// no more than that.
    pub fn after(&self, seq: u64) -> Next {
        if seq == self.seq {
            return Next::Wait;
        }
        let at = self.ring.front().and_then(|f| (seq + 1).checked_sub(f.seq));
        at.and_then(|i| self.ring.get(i as usize)).map_or(Next::Gone, |e| Next::Event(e.clone()))
    }

    // ---------- blocks ----------

    /// Adds the block after the tip (or the very first one). Returns false if it does not fit.
    pub fn apply(&mut self, f: FullBlock, misses: &[Miss], source: &'static str) -> rusqlite::Result<bool> {
        let b = &f.block;
        if self.tip.as_ref().is_some_and(|t| t.height + 1 != b.height || t.id != b.previous) {
            return Ok(false);
        }
        if let Some(v) = self.validators.get_mut(&b.generator) {
            if v.last.as_ref().is_none_or(|l| l.height < b.height) {
                let add = |a: &str, n: u128| (a.parse::<u128>().unwrap_or(0) + n).to_string();
                v.produced += 1;
                v.fees = add(&v.fees, b.fee);
                v.rewards = add(&v.rewards, b.reward);
                v.last = Some(LastBlock { id: b.id.clone(), height: b.height, timestamp: b.ms });
            }
        }
        self.db.put(std::slice::from_ref(&f), misses)?;
        if let Some((h, s)) = self.supply.as_mut().filter(|s| s.0 < b.height) {
            *h = b.height;
            *s += b.reward;
        }
        if self.lo == 0 {
            self.lo = b.height;
        }
        self.source = source;
        match source {
            "webhook" => self.pushed += 1,
            "poll" => self.polled += 1,
            _ => {}
        }
        if matches!(source, "webhook" | "poll") {
            self.lag_ms = Some(now_ms().saturating_sub(b.ms));
        }
        let missed: Vec<&str> = misses.iter().map(|m| m.validator.as_str()).collect();
        let data = json!({ "block": b.body, "transactions": f.txs, "missed": missed, "supply": self.supply.map(|s| s.1.to_string()) });
        self.tip = Some(f.block);
        self.emit("block", data);
        Ok(true)
    }

    /// The chain took another way after block `keep`: drops what is above it. Every client's
    /// position becomes unknown, so they all read the snapshot again. Supply, round and totals are to
    /// be set anew.
    pub fn rewind(&mut self, keep: u64) -> rusqlite::Result<()> {
        self.db.cut_above(keep)?;
        self.tip = self.db.block(&keep.to_string())?.map(|f| f.block);
        self.lo = self.db.range()?.map_or(0, |r| r.0);
        self.supply = None;
        self.round = None;
        // their totals counted the dropped blocks; voter counts can stay
        for v in self.validators.values_mut() {
            v.last = None;
        }
        self.forget();
        Ok(())
    }

    /// Starts over from the tip.
    pub fn wipe(&mut self) -> rusqlite::Result<()> {
        self.db.wipe()?;
        self.tip = None;
        self.lo = 0;
        self.forget();
        Ok(())
    }

    fn forget(&mut self) {
        self.run = format!("{:x}", now_ms().max(u64::from_str_radix(&self.run, 16).unwrap_or(0) + 1));
        self.seq += 1; // no reader is here
        self.ring.clear();
        self.ring_bytes = 0;
        self.snapshot = None;
        self.live.send_replace(self.seq);
    }

    /// Older blocks, ending right below the lowest one stored, with the misses up to that one.
    pub fn prepend(&mut self, list: &[FullBlock], misses: &[Miss]) -> rusqlite::Result<bool> {
        let (Some(a), Some(z)) = (list.first(), list.last()) else { return Ok(false) };
        if z.block.height + 1 != self.lo || z.block.height - a.block.height + 1 != list.len() as u64 {
            return Ok(false);
        }
        self.db.put(list, misses)?;
        self.lo = a.block.height;
        self.snapshot = None;
        Ok(true)
    }

    // ---------- rounds ----------

    pub fn set_round(&mut self, r: Round) {
        if self.round.as_ref() != Some(&r) {
            self.round = Some(r);
            let data = self.round_json();
            self.emit("round", data);
        }
    }

    fn round_json(&self) -> Value {
        match &self.round {
            Some(r) => json!({ "number": r.number, "start": self.net.round_start(r.number), "validators": r.order }),
            None => Value::Null,
        }
    }

    // ---------- validators ----------

    /// Rows of the node's list. Totals ahead of it here are kept, and so are ours when the node counts
    /// a block that is still to come here. Sends the validators that
    /// are new or have another name whole, and the votes and ranks that changed.
    pub fn directory(&mut self, rows: Vec<Validator>) {
        let (first, tip) = (self.validators.is_empty(), self.height());
        let (mut renamed, mut moved) = (vec![], vec![]);
        for mut v in rows {
            let Some(old) = self.validators.get(&v.public_key) else {
                renamed.push(json!(v));
                self.validators.insert(v.public_key.clone(), v);
                continue;
            };
            let height = |v: &Validator| v.last.as_ref().map_or(0, |l| l.height);
            if height(old) > height(&v) || (height(&v) > tip && old.last.is_some()) {
                (v.produced, v.fees, v.rewards, v.last) = (old.produced, old.fees.clone(), old.rewards.clone(), old.last.clone());
            }
            v.voters = old.voters;
            if *old == v {
                continue;
            }
            if old.username != v.username {
                renamed.push(json!(v));
            } else if (&old.votes, old.rank, old.resigned) != (&v.votes, v.rank, v.resigned) {
                moved.push(votes_json(&v));
            }
            self.validators.insert(v.public_key.clone(), v);
            self.snapshot = None;
        }
        if first {
            return; // they are all in the snapshot
        }
        for (kind, list) in [("validators", renamed), ("votes", moved)] {
            if !list.is_empty() {
                self.emit(kind, json!(list));
            }
        }
    }

    pub fn set_voters(&mut self, public_key: &str, n: u64) -> bool {
        let Some(v) = self.validators.get_mut(public_key).filter(|v| v.voters != Some(n)) else { return false };
        v.voters = Some(n);
        let row = votes_json(v);
        self.emit("votes", json!([row]));
        true
    }

    /// By rank, those without one last.
    pub fn ranked(&self) -> Vec<&Validator> {
        let mut rows: Vec<&Validator> = self.validators.values().collect();
        rows.sort_by_key(|v| (v.rank == 0, v.rank));
        rows
    }

    // ---------- snapshot ----------

    /// The history reaches this far back without a gap.
    pub fn covers(&self, ms: u64) -> bool {
        self.lo == 1 || self.since().is_some_and(|t| t <= ms)
    }

    /// JSON of everything a page needs to start; built once per change, at the first request.
    pub fn snapshot(&mut self) -> rusqlite::Result<Bytes> {
        if let Some(s) = &self.snapshot {
            return Ok(s.clone());
        }
        let since = now_ms().saturating_sub(DAY_MS);
        let missed: Vec<Value> = self.db.missed_since(since)?.into_iter().map(|m| json!([m.height, m.slot, m.ms, m.validator])).collect();
        let txs: Vec<Value> = self.db.txs((i64::MAX as u64, 0), RECENT_TXS, RECENT_TXS_BYTES, None)?.0.into_iter().map(|t| t.2).collect();
        let v = json!({
            "version": 1,
            "position": self.position(),
            "genesis": 1,
            "genesisHash": self.net.nethash,
            "from": self.lo,
            "supply": self.supply.map(|s| s.1.to_string()),
            "blocks": self.db.blocks(i64::MAX as u64, RECENT_BLOCKS, None)?,
            "transactions": txs,
            "round": self.round_json(),
            "validators": self.ranked().into_iter().filter(|v| (1..=TOP).contains(&v.rank)).collect::<Vec<_>>(),
            "validatorsTotal": self.validators.len(),
            "missed": { "since": since, "complete": self.covers(since), "turns": missed },
        });
        let b = Bytes::from(v.to_string());
        self.snapshot = Some(b.clone());
        Ok(b)
    }
}

fn votes_json(v: &Validator) -> Value {
    json!({ "publicKey": v.public_key, "address": v.address, "votes": v.votes, "voters": v.voters, "rank": v.rank, "resigned": v.resigned })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::tests::block;
    use crate::order::tests::net;

    fn core() -> Core {
        Core::new(Db::memory(), net()).unwrap()
    }
    fn full(n: u64, g: &str) -> FullBlock {
        FullBlock { block: block(n, g, n), txs: vec![] }
    }
    fn val(k: &str, votes: u64, rank: u32) -> Validator {
        Validator { address: format!("A{k}"), public_key: k.into(), username: k.into(), votes: votes.to_string(), rank, fees: "0".into(), rewards: "0".into(), ..Default::default() }
    }
    fn events(c: &Core, mut at: u64) -> Vec<String> {
        let mut out = vec![];
        while let Next::Event(e) = c.after(at) {
            at = e.seq;
            out.push(String::from_utf8(e.bytes.to_vec()).unwrap());
        }
        out
    }

    #[test]
    fn blocks_must_follow_the_tip() {
        let mut c = core();
        c.directory(vec![val("a", 5, 1)]);
        c.supply = Some((9, 100));
        assert!(c.apply(full(10, "a"), &[], "poll").unwrap());
        assert!(!c.apply(full(10, "a"), &[], "poll").unwrap());
        assert!(!c.apply(full(12, "a"), &[], "poll").unwrap());
        let mut other = full(11, "a");
        other.block.previous = "fork".into();
        assert!(!c.apply(other, &[], "poll").unwrap(), "another branch");
        assert!(c.apply(full(11, "b"), &[], "webhook").unwrap());
        assert_eq!((c.height(), c.lo, c.supply, c.pushed, c.polled), (11, 10, Some((11, 104)), 1, 1));
        let a = &c.validators["a"];
        assert_eq!((a.produced, a.fees.as_str(), a.rewards.as_str(), a.last.as_ref().unwrap().height), (1, "1", "2", 10));
    }

    #[test]
    fn a_fork_drops_blocks_and_resets_every_reader() {
        let mut c = core();
        c.directory(vec![val("a", 5, 1)]);
        for n in 10..14 {
            c.apply(full(n, "a"), &[], "poll").unwrap();
        }
        let (at, position) = (c.seq, c.position());
        assert_eq!(c.resume(&position), Some(at));
        c.rewind(11).unwrap();
        assert_eq!((c.height(), c.db.range().unwrap(), c.resume(&position)), (11, Some((10, 11)), None));
        assert!(matches!(c.after(at), Next::Gone), "an open stream ends");
        assert!(matches!(c.after(c.seq), Next::Wait));
        let new = c.position();
        assert!(c.apply(full(12, "a"), &[], "poll").unwrap());
        assert_eq!(events(&c, c.resume(&new).unwrap()).len(), 1);
        // a list from a node that is a block ahead: that block is still to be counted here
        let mut ahead = c.validators["a"].clone();
        (ahead.produced, ahead.last.as_mut().unwrap().height) = (99, 13);
        let before = c.validators["a"].produced;
        c.directory(vec![ahead]);
        assert_eq!(c.validators["a"].produced, before);
        // the node's totals are taken again
        let node = Validator { produced: 7, last: Some(LastBlock { id: "x".into(), height: 12, timestamp: 0 }), ..val("a", 5, 1) };
        c.rewind(11).unwrap();
        c.directory(vec![node]);
        assert_eq!(c.validators["a"].produced, 7);
    }

    #[test]
    fn resume_replays_or_resets() {
        let mut c = core();
        let start = c.position();
        c.apply(full(10, "a"), &[], "poll").unwrap();
        c.apply(full(11, "b"), &[], "poll").unwrap();
        let count = |c: &Core, p: &str| c.resume(p).map(|at| events(c, at).len());
        assert_eq!(count(&c, &start), Some(2));
        assert_eq!(count(&c, &c.position()), Some(0));
        for bad in ["other-1", "", "-1", &format!("{}-99", c.run)] {
            assert_eq!(count(&c, bad), None);
        }
        for _ in 0..RING {
            c.emit("x", Value::Null);
        }
        assert_eq!(count(&c, &start), None);
    }

    #[test]
    fn big_events_leave_early() {
        let mut c = core();
        let start = c.position();
        for _ in 0..40 {
            c.emit("x", json!("f".repeat(4 << 20)));
        }
        assert!(c.ring_bytes <= RING_BYTES && c.ring.len() == 7);
        assert_eq!(c.resume(&start), None);
        assert!(matches!(c.after(1), Next::Gone));
        assert!(matches!(c.after(c.seq - 1), Next::Event(_)) && matches!(c.after(c.seq), Next::Wait));
    }

    #[test]
    fn only_what_changed_is_sent() {
        let mut c = core();
        c.directory(vec![val("a", 5, 1), val("b", 4, 2)]);
        assert_eq!(c.seq, 0, "the first list is in the snapshot");
        c.directory(vec![val("a", 5, 1), val("b", 4, 2)]);
        assert_eq!(c.seq, 0);
        c.directory(vec![val("a", 5, 2), val("b", 6, 1)]);
        let e = events(&c, 0);
        assert!(e.len() == 1 && e[0].contains("event: votes") && e[0].contains("\"rank\":2"));
        assert!(c.set_voters("a", 3) && !c.set_voters("a", 3) && !c.set_voters("x", 3));
        c.directory(vec![val("a", 5, 2), val("c", 0, 3), Validator { username: "new".into(), ..val("b", 6, 1) }]);
        let e = events(&c, 2);
        assert!(e.len() == 1 && e[0].contains("event: validators") && e[0].contains("\"publicKey\":\"c\"") && e[0].contains("\"new\"") && !e[0].contains("\"publicKey\":\"a\""));
        assert_eq!(c.validators["a"].voters, Some(3), "kept");
        assert_eq!(c.ranked().iter().map(|v| v.public_key.as_str()).collect::<Vec<_>>(), ["b", "a", "c"]);
    }

    #[test]
    fn history_grows_only_without_gaps() {
        let mut c = core();
        c.apply(full(20, "a"), &[], "poll").unwrap();
        assert!(!c.prepend(&[full(17, "a"), full(18, "a")], &[]).unwrap());
        assert!(!c.prepend(&[full(17, "a"), full(19, "a")], &[]).unwrap());
        let m = Miss { height: 19, slot: 18, ms: 1, validator: "z".into() };
        assert!(c.prepend(&[full(18, "a"), full(19, "a")], &[m]).unwrap());
        assert_eq!((c.lo, c.db.missed_at(19).unwrap().len()), (18, 1));
        assert!(c.covers(c.net.slot_ms(18)) && !c.covers(c.net.slot_ms(17)));
        assert!(serde_json::from_slice::<Value>(&c.snapshot().unwrap()).unwrap()["blocks"][0]["height"] == 20);
    }
}
