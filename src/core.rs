//! The gateway's picture of the chain: tip, running round, validators, and the events it sends.
use crate::abi::ContractValidator;
use crate::db::Db;
use crate::model::{Block, FullBlock, LastBlock, RoundRec, Validator};
use crate::source::{bare, num, text};
use bytes::Bytes;
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

pub const BLOCK_MS: u64 = 8000;
/// events kept for clients that reconnect (over an hour of blocks)
const RING: usize = 1500;
/// and their size together: full blocks are megabytes each
const RING_BYTES: usize = 32 << 20;
const RECENT_BLOCKS: u32 = 100;
const RECENT_TXS: u32 = 50;
const RECENT_TXS_BYTES: usize = 1 << 20;
const DAY_MS: u64 = 86_400_000;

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
    pub rec: RoundRec,
    /// turn (index in the list) that opens the next block, once a block has shown where the rotation is
    pub next: Option<usize>,
    /// where the list starts in the contract's own order, which the next round's rotation continues
    pub shift: Option<usize>,
}

pub struct Core {
    pub db: Db,
    pub genesis: u64,
    /// Changes when a testnet is reset, even if the number does not.
    genesis_hash: String,
    pub tip: Option<Block>,
    pub supply: Option<(u64, u128)>,
    pub round: Option<Round>,
    pub validators: BTreeMap<String, Validator>,
    /// lowest block stored, once the backfill has begun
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

fn rotate(list: &[String], by: usize) -> Vec<String> {
    let n = list.len();
    (0..n).map(|i| list[(by + i) % n].clone()).collect()
}

impl Core {
    pub fn new(db: Db, (genesis, genesis_hash): (u64, String)) -> rusqlite::Result<Core> {
        let tip = match db.range()? {
            Some((_, hi)) => db.block(&hi.to_string())?.map(|f| f.block),
            None => None,
        };
        Ok(Core {
            lo: db.range()?.map_or(0, |r| r.0),
            round: None,
            db,
            genesis,
            genesis_hash,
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
        self.tip.as_ref().map_or(0, |b| b.number)
    }
    /// When the oldest block kept was made.
    pub fn since(&self) -> Option<u64> {
        self.db.block(&self.lo.to_string()).ok().flatten().map(|f| f.block.timestamp)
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
        if seq >= self.seq {
            return Next::Wait;
        }
        let at = self.ring.front().and_then(|f| (seq + 1).checked_sub(f.seq));
        at.and_then(|i| self.ring.get(i as usize)).map_or(Next::Gone, |e| Next::Event(e.clone()))
    }

    // ---------- blocks ----------

    /// What RPC leaves out, worked out from the previous block and the rotation.
    fn estimate(&self, b: &mut Block) {
        let Some(tip) = self.tip.as_ref().filter(|t| t.number + 1 == b.number) else { return };
        if b.reward.is_empty() {
            b.reward = tip.reward.clone();
        }
        // RPC gives whole seconds; blocks without a miss are exactly 8 s apart
        let due = tip.timestamp + BLOCK_MS;
        if due / 1000 == b.timestamp / 1000 {
            b.timestamp = due;
            b.round = 0;
            return;
        }
        // rounds 1, 2, 3 arrive 16.6, 29.2, 45.8 s after the previous block
        let took = b.timestamp.saturating_sub(tip.timestamp);
        let by_time = (0..60u64).take_while(|r| BLOCK_MS + 8600 * r + 2000 * r * r.saturating_sub(1) <= took + 1500).last().unwrap_or(0);
        b.round = by_time as u32;
        if let Some(r) = self.round.as_ref().filter(|r| r.rec.has(b.number)) {
            if let (Some(next), Some(i)) = (r.next, r.rec.list.iter().position(|a| *a == b.proposer)) {
                let n = r.rec.list.len();
                let by_turn = (i + n - next) % n;
                // a re-proposal moves the rotation without a miss, so the clock has the last word
                if (by_turn as i64 - by_time as i64).abs() <= 1 {
                    b.round = by_turn as u32;
                }
            }
        }
    }

    /// Adds the block after the tip (or the very first one). Returns false if it does not fit.
    pub fn apply(&mut self, mut f: FullBlock, source: &'static str) -> rusqlite::Result<bool> {
        if self.tip.as_ref().is_some_and(|t| t.number + 1 != f.block.number) {
            return Ok(false);
        }
        if !f.block.exact {
            self.estimate(&mut f.block);
            for t in &mut f.txs {
                t["timestamp"] = json!(f.block.timestamp);
            }
        }
        let key = f.block.proposer.clone();
        if let Some(v) = self.validators.get_mut(&key) {
            if f.block.username.is_none() && !v.username.is_empty() {
                f.block.username = Some(v.username.clone());
            }
            if v.last.as_ref().is_none_or(|l| l.number < f.block.number) {
                let add = |a: &str, b: &str| (a.parse::<u128>().unwrap_or(0) + b.parse::<u128>().unwrap_or(0)).to_string();
                v.produced += 1;
                v.fees = add(&v.fees, &f.block.fee);
                v.rewards = add(&v.rewards, &f.block.reward);
                v.last = Some(LastBlock { hash: f.block.hash.clone(), number: f.block.number, timestamp: f.block.timestamp });
            }
        }
        self.db.put(std::slice::from_ref(&f))?;
        if let Some(r) = self.round.as_mut().filter(|r| r.rec.has(f.block.number)) {
            r.next = r.rec.list.iter().position(|a| *a == f.block.proposer).map(|i| (i + 1) % r.rec.list.len());
        }
        if let Some((h, s)) = self.supply.as_mut().filter(|s| s.0 < f.block.number) {
            *h = f.block.number;
            *s += f.block.reward.parse::<u128>().unwrap_or(0);
        }
        if self.lo == 0 {
            self.lo = f.block.number;
        }
        self.source = source;
        match source {
            "webhook" => self.pushed += 1,
            "rpc" => self.polled += 1,
            _ => {}
        }
        if source != "rest" {
            self.lag_ms = Some(now_ms().saturating_sub(f.block.timestamp));
        }
        self.tip = Some(f.block.clone());
        let data = self.block_json(&f)?;
        self.emit("block", data);
        Ok(true)
    }

    fn block_json(&self, f: &FullBlock) -> rusqlite::Result<Value> {
        let missed: Vec<String> = self.db.missed_at(f.block.number)?.into_iter().map(|m| m.address).collect();
        Ok(json!({ "block": f.block, "transactions": f.txs, "missed": missed, "supply": self.supply.map(|s| s.1.to_string()) }))
    }

    /// Takes over the exact version of blocks read over RPC, and tells clients what changed.
    pub fn confirm(&mut self, list: Vec<FullBlock>) -> rusqlite::Result<()> {
        for f in list {
            let Some(old) = self.db.block(&f.block.number.to_string())? else { continue };
            if old.block.exact {
                continue;
            }
            let same = Block { exact: true, payload_size: f.block.payload_size, username: f.block.username.clone(), ..old.block } == f.block && f.txs.is_empty();
            self.db.put(std::slice::from_ref(&f))?;
            if self.tip.as_ref().is_some_and(|t| t.number == f.block.number) {
                self.tip = Some(f.block.clone());
            }
            if !same {
                let data = self.block_json(&f)?;
                self.emit("fix", data);
            }
        }
        Ok(())
    }

    /// Older blocks, ending right below the lowest one stored.
    pub fn prepend(&mut self, list: &[FullBlock]) -> rusqlite::Result<bool> {
        let (Some(a), Some(z)) = (list.first(), list.last()) else { return Ok(false) };
        if z.block.number + 1 != self.lo || z.block.number - a.block.number + 1 != list.len() as u64 {
            return Ok(false);
        }
        self.db.put(list)?;
        self.lo = a.block.number;
        self.snapshot = None;
        Ok(true)
    }

    // ---------- rounds ----------

    /// The round after the running one, from the contract's list. The rotation carries on where the
    /// last round left it, unless the round size changed (then the first block shows it).
    pub fn next_round(&mut self, raw: Vec<String>) -> rusqlite::Result<()> {
        let Some(prev) = &self.round else { return Ok(()) };
        let n = prev.rec.list.len();
        let start = prev.rec.start + n as u64;
        let shift = prev.shift.zip(prev.next).filter(|_| raw.len() == n).map(|(s, t)| (s + t) % n);
        let rec = RoundRec { start, list: rotate(&raw, shift.unwrap_or(0)) };
        self.set_round(Round { number: prev.number + 1, rec, next: shift.map(|_| 0), shift: Some(shift.unwrap_or(0)) })
    }

    pub fn set_round(&mut self, mut r: Round) -> rusqlite::Result<()> {
        if let Some(b) = self.tip.as_ref().filter(|b| r.rec.has(b.number)) {
            r.next = r.rec.list.iter().position(|a| *a == b.proposer).map(|i| (i + 1) % r.rec.list.len());
        }
        self.db.put_rounds(&[(r.number, r.rec.clone())])?;
        self.round = Some(r);
        let data = self.round_json();
        self.emit("round", data);
        Ok(())
    }

    fn round_json(&self) -> Value {
        match &self.round {
            Some(r) => json!({ "number": r.number, "start": r.rec.start, "validators": r.rec.list, "next": r.next }),
            None => Value::Null,
        }
    }

    // ---------- validators ----------

    /// Whether the block has a new validator, or another name for a known one.
    pub fn renames(&self, txs: &[Value]) -> bool {
        let mut logs = txs.iter().filter_map(|t| t["receipt"]["logs"].as_array()).flatten();
        logs.any(|l| crate::abi::renamed(l).is_some_and(|(who, new)| new || self.validators.contains_key(&who)))
    }

    /// The REST directory: names, keys and totals. Totals already ahead of it here are kept.
    /// Sends the validators that are new or have another name, and says whether there were any.
    pub fn directory(&mut self, rows: &[Value]) -> bool {
        let first = self.validators.is_empty();
        let mut renamed = vec![];
        for w in rows {
            let a = &w["attributes"];
            let address = crate::abi::checksum(w["address"].as_str().unwrap_or(""));
            let big = |v: &Value| num(v).unwrap_or(0).to_string();
            let mut v = Validator {
                public_key: text(&w["publicKey"]),
                username: text(&a["username"]),
                bls: text(&a["validatorPublicKey"]),
                votes: big(&a["validatorVoteBalance"]),
                voters: num(&a["validatorVotersCount"]).unwrap_or(0) as u64,
                rank: num(&a["validatorRank"]).unwrap_or(0) as u32,
                resigned: a["validatorResigned"].as_bool().unwrap_or(false),
                produced: num(&a["validatorProducedBlocks"]).unwrap_or(0) as u64,
                fees: big(&a["validatorForgedFees"]),
                rewards: big(&a["validatorForgedRewards"]),
                last: num(&a["validatorLastBlock"]["number"]).map(|n| LastBlock {
                    hash: bare(&a["validatorLastBlock"]["hash"]),
                    number: n as u64,
                    timestamp: num(&a["validatorLastBlock"]["timestamp"]).unwrap_or(0) as u64,
                }),
                address: address.clone(),
            };
            if let Some(old) = self.validators.get(&address) {
                let height = |v: &Validator| v.last.as_ref().map_or(0, |l| l.number);
                if height(old) > height(&v) {
                    (v.produced, v.fees, v.rewards, v.last) = (old.produced, old.fees.clone(), old.rewards.clone(), old.last.clone());
                }
                (v.votes, v.voters, v.rank, v.resigned) = (old.votes.clone(), old.voters, old.rank, old.resigned);
                if !old.bls.is_empty() {
                    v.bls = old.bls.clone(); // the contract's, which may be newer
                }
                if *old == v {
                    continue;
                }
            }
            if self.validators.get(&address).is_none_or(|old| (&old.username, &old.public_key) != (&v.username, &v.public_key)) {
                renamed.push(json!(v));
            }
            self.validators.insert(address, v);
            self.snapshot = None;
        }
        if renamed.is_empty() || first {
            return false;
        }
        self.emit("validators", json!(renamed));
        true
    }

    /// Votes from the contract, ranked as the node ranks them (votes, then address). Sends the rows
    /// that changed; returns true if the contract knows a validator the directory does not.
    pub fn votes(&mut self, mut list: Vec<ContractValidator>) -> bool {
        list.sort_by(|a, b| b.votes.cmp(&a.votes).then_with(|| a.address.to_lowercase().cmp(&b.address.to_lowercase())));
        let (mut rank, mut unknown, mut changed) = (0, false, vec![]);
        for c in list {
            // imported ARK Core delegates that never registered a BLS key cannot forge
            if c.bls.is_empty() && !self.validators.contains_key(&c.address) {
                continue;
            }
            let place = if c.resigned || c.bls.is_empty() { 0 } else { rank += 1; rank };
            let v = self.validators.entry(c.address.clone()).or_insert_with(|| {
                unknown |= place > 0;
                Validator { address: c.address.clone(), fees: "0".into(), rewards: "0".into(), ..Default::default() }
            });
            let votes = c.votes.to_string();
            if (v.votes.as_str(), v.voters, v.rank, v.resigned) != (votes.as_str(), c.voters, place, c.resigned) || v.bls != c.bls {
                (v.votes, v.voters, v.rank, v.resigned, v.bls) = (votes, c.voters, place, c.resigned, c.bls);
                changed.push(json!({ "address": v.address, "votes": v.votes, "voters": v.voters, "rank": v.rank, "resigned": v.resigned, "bls": v.bls }));
            }
        }
        if !changed.is_empty() {
            self.emit("votes", json!(changed));
        }
        unknown
    }

    // ---------- snapshot ----------

    /// The history reaches this far back without a gap.
    pub fn covers(&self, ms: u64) -> bool {
        self.lo == self.genesis + 1 || self.db.block(&self.lo.to_string()).ok().flatten().is_some_and(|f| self.lo > 0 && f.block.timestamp <= ms)
    }

    /// JSON of everything a page needs to start; built once per change, at the first request.
    pub fn snapshot(&mut self) -> rusqlite::Result<Bytes> {
        if let Some(s) = &self.snapshot {
            return Ok(s.clone());
        }
        let since = now_ms().saturating_sub(DAY_MS);
        let mut rows: Vec<&Validator> = self.validators.values().collect();
        rows.sort_by_key(|v| (v.rank == 0, v.rank, v.address.clone()));
        let missed: Vec<Value> = self.db.missed_since(since)?.into_iter().map(|m| json!([m.height, m.k, m.ms, m.address])).collect();
        let txs: Vec<Value> = self.db.txs((i64::MAX as u64, 0), RECENT_TXS, RECENT_TXS_BYTES, None)?.0.into_iter().map(|t| t.2).collect();
        let v = json!({
            "version": 1,
            "position": self.position(),
            "genesis": self.genesis,
            "genesisHash": self.genesis_hash,
            "from": self.lo,
            "supply": self.supply.map(|s| s.1.to_string()),
            "blocks": self.db.blocks(i64::MAX as u64, RECENT_BLOCKS, None)?,
            "transactions": txs,
            "round": self.round_json(),
            "validators": rows,
            "missed": { "since": since, "complete": self.covers(since), "turns": missed },
        });
        let b = Bytes::from(v.to_string());
        self.snapshot = Some(b.clone());
        Ok(b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::tests::block;

    fn full(n: u64, p: &str, round: u32) -> FullBlock {
        FullBlock { block: block(n, p, round), txs: vec![] }
    }
    fn names(l: &[&str]) -> Vec<String> {
        l.iter().map(|s| s.to_string()).collect()
    }
    fn core() -> Core {
        let mut c = Core::new(Db::memory(), (9, "aa".into())).unwrap();
        c.set_round(Round { number: 1, rec: RoundRec { start: 10, list: names(&["a", "b", "c"]) }, next: None, shift: Some(0) }).unwrap();
        c
    }
    fn rpc(n: u64, p: &str, ts: u64) -> FullBlock {
        FullBlock { block: Block { timestamp: ts, exact: false, reward: String::new(), ..block(n, p, 0) }, txs: vec![] }
    }

    #[test]
    fn blocks_must_follow_the_tip() {
        let mut c = core();
        assert!(c.apply(full(10, "a", 0), "x").unwrap());
        assert!(!c.apply(full(10, "a", 0), "x").unwrap());
        assert!(!c.apply(full(12, "a", 0), "x").unwrap());
        assert!(c.apply(full(11, "b", 0), "x").unwrap());
        assert_eq!((c.height(), c.lo), (11, 10));
    }

    #[test]
    fn rotation_carries_into_the_next_round() {
        let mut c = core();
        for (n, p, r) in [(10, "a", 0), (11, "c", 1), (12, "a", 0)] {
            c.apply(full(n, p, r), "x").unwrap();
        }
        c.next_round(names(&["d", "e", "f"])).unwrap(); // 4 turns used: 4 % 3 = 1
        let r = c.round.clone().unwrap();
        assert_eq!((r.number, r.rec.start, r.rec.list, r.next, r.shift), (2, 13, names(&["e", "f", "d"]), Some(0), Some(1)));
        c.apply(full(13, "f", 1), "x").unwrap();
        assert_eq!(c.db.missed_at(13).unwrap()[0].address, "e");
        // another size: the rotation is unknown until a block shows it
        c.apply(full(14, "d", 0), "x").unwrap();
        c.apply(full(15, "e", 0), "x").unwrap();
        c.next_round(names(&["g", "h"])).unwrap();
        assert_eq!(c.round.as_ref().unwrap().next, None);
        c.apply(full(16, "h", 0), "x").unwrap();
        assert_eq!(c.round.as_ref().unwrap().next, Some(0));
    }

    #[test]
    fn rpc_blocks_get_round_and_time_then_are_confirmed() {
        let mut c = core();
        c.apply(FullBlock { block: Block { timestamp: 80_736, ..block(10, "a", 0) }, txs: vec![] }, "x").unwrap();
        c.apply(rpc(11, "b", 88_000), "x").unwrap();
        let t = c.tip.clone().unwrap();
        assert_eq!((t.timestamp, t.round, t.reward.as_str()), (88_736, 0, "2"));
        // 16.6 s later and one turn further: one miss
        c.apply(rpc(12, "a", 105_000), "x").unwrap();
        assert_eq!(c.tip.as_ref().unwrap().round, 1);
        assert_eq!(c.db.missed_at(12).unwrap()[0].address, "c");
        assert_eq!(c.db.inexact().unwrap(), Some((11, 12)));
        let before = c.seq;
        c.confirm(vec![FullBlock { block: Block { timestamp: 88_736, ..block(11, "b", 0) }, txs: vec![] }]).unwrap();
        assert_eq!(c.seq, before, "nothing changed, nothing sent");
        c.confirm(vec![FullBlock { block: Block { timestamp: 105_336, ..block(12, "a", 1) }, txs: vec![] }]).unwrap();
        assert_eq!(c.seq, before + 1);
        assert_eq!(c.db.inexact().unwrap(), None);
    }

    #[test]
    fn a_reproposal_is_not_a_miss() {
        let mut c = core();
        c.apply(full(10, "a", 0), "x").unwrap();
        c.apply(rpc(11, "c", 88_000), "x").unwrap(); // on time, though b was skipped
        assert_eq!(c.tip.as_ref().unwrap().round, 0);
    }

    #[test]
    fn resume_replays_or_resets() {
        let mut c = core();
        let start = c.position();
        c.apply(full(10, "a", 0), "x").unwrap();
        c.apply(full(11, "b", 0), "x").unwrap();
        let count = |c: &Core, p: &str| {
            let (mut at, mut n) = (c.resume(p)?, 0);
            while let Next::Event(e) = c.after(at) {
                (at, n) = (e.seq, n + 1);
            }
            Some(n)
        };
        assert_eq!(count(&c, &start), Some(2));
        assert_eq!(count(&c, &c.position()), Some(0));
        assert_eq!(count(&c, "other-1"), None);
        assert_eq!(count(&c, &format!("{}-99", c.run)), None);
        assert_eq!(count(&c, ""), None);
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
    fn new_and_renamed_validators_are_sent() {
        let mut c = core();
        let row = |a: &str, name: &str| json!({ "address": format!("0x{}", a.repeat(20)), "publicKey": "02", "attributes": { "username": name, "validatorPublicKey": "aa" } });
        assert!(!c.directory(&[row("ab", "one")]), "the first list is in the snapshot");
        assert!(!c.directory(&[row("ab", "one")]));
        let last = |c: &Core| match c.after(c.seq - 1) {
            Next::Event(e) => String::from_utf8(e.bytes.to_vec()).unwrap(),
            _ => panic!(),
        };
        assert!(c.directory(&[row("ab", "two"), row("cd", "")]));
        let e = last(&c);
        assert!(e.contains("event: validators") && e.contains("\"username\":\"two\"") && e.to_lowercase().contains(&"cd".repeat(20)));
        assert!(c.directory(&[row("ab", ""), row("cd", "")]), "a name given up");
        assert!(last(&c).contains(&crate::abi::checksum(&"ab".repeat(20))) && !last(&c).to_lowercase().contains(&"cd".repeat(20)));

        let tx = |contract: &str, topic: &str, who: &str| [json!({ "receipt": { "logs": [{ "address": contract.to_lowercase(), "topics": [topic], "data": format!("0x{:0>64}00", who.repeat(20)) }] } })];
        let registered = "0x61809fa303a3a57f4d70552f533f3e0b003173d424590cd4bb22a2afe000990c";
        assert!(c.renames(&tx(crate::abi::USERNAMES, "0xdc393f1f", "ab")));
        assert!(!c.renames(&tx(crate::abi::USERNAMES, "0xdc393f1f", "ef")), "not a validator");
        assert!(c.renames(&tx(crate::abi::CONSENSUS, registered, "ef")));
        assert!(!c.renames(&tx(crate::abi::CONSENSUS, "0x00", "ab")) && !c.renames(&tx("0xEe", registered, "ab")));
        assert!(!c.renames(&[json!({ "receipt": null }), json!({ "receipt": { "logs": [{ "address": crate::abi::USERNAMES, "topics": [], "data": "0x" }] } })]));
    }

    #[test]
    fn ranks_follow_votes() {
        let mut c = core();
        let v = |a: &str, votes, resigned| ContractValidator { address: a.into(), votes, fee: 0, voters: 1, resigned, bls: "k".into() };
        assert!(c.votes(vec![v("a", 5, false), v("b", 9, true), v("c", 7, false)]));
        let ranks = |c: &Core| c.validators.values().map(|v| v.rank).collect::<Vec<_>>();
        assert_eq!(ranks(&c), [2, 0, 1]);
        let seq = c.seq;
        assert!(!c.votes(vec![v("a", 5, false), v("b", 9, true), v("c", 7, false)]));
        assert_eq!(c.seq, seq, "no change, no event");
        c.votes(vec![v("a", 7, false), v("b", 9, true), v("c", 7, false)]);
        assert_eq!(ranks(&c), [1, 0, 2]);
    }

    #[test]
    fn history_grows_only_without_gaps() {
        let mut c = core();
        c.apply(full(20, "a", 0), "x").unwrap();
        assert!(!c.prepend(&[full(17, "a", 0), full(18, "a", 0)]).unwrap());
        assert!(!c.prepend(&[full(17, "a", 0), full(19, "a", 0)]).unwrap());
        assert!(c.prepend(&[full(18, "a", 0), full(19, "a", 0)]).unwrap());
        assert_eq!(c.lo, 18);
        assert!(c.covers(18 * 8000) && !c.covers(17 * 8000));
        assert!(serde_json::from_slice::<Value>(&c.snapshot().unwrap()).unwrap()["blocks"][0]["number"] == 20);
    }
}
