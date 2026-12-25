//! The rolling database: blocks, transactions, rounds and missed turns of the last `keep_days`.
//! Blocks are contiguous from `lo` to the tip, so what is inside that range is complete.
use crate::model::{misses, Block, FullBlock, Miss, RoundRec};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::Value;
use std::path::Path;

type R<T> = rusqlite::Result<T>;
pub struct Db(Connection);

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS blocks(number INTEGER PRIMARY KEY, hash TEXT NOT NULL, proposer TEXT NOT NULL, round INTEGER NOT NULL,
  ts INTEGER NOT NULL, txs INTEGER NOT NULL, exact INTEGER NOT NULL, body TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS blocks_hash ON blocks(hash);
CREATE INDEX IF NOT EXISTS blocks_proposer ON blocks(proposer, number);
CREATE INDEX IF NOT EXISTS blocks_inexact ON blocks(number) WHERE exact = 0;
CREATE INDEX IF NOT EXISTS blocks_missed ON blocks(number) WHERE round > 0;
CREATE TABLE IF NOT EXISTS txs(block INTEGER NOT NULL, idx INTEGER NOT NULL, hash TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(block, idx)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS txs_hash ON txs(hash);
CREATE TABLE IF NOT EXISTS parties(address TEXT NOT NULL, block INTEGER NOT NULL, idx INTEGER NOT NULL, PRIMARY KEY(address, block, idx)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS parties_block ON parties(block);
CREATE TABLE IF NOT EXISTS rounds(number INTEGER PRIMARY KEY, start INTEGER NOT NULL, list TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS rounds_start ON rounds(start);
CREATE TABLE IF NOT EXISTS missed(height INTEGER NOT NULL, k INTEGER NOT NULL, ms INTEGER NOT NULL, address TEXT NOT NULL, PRIMARY KEY(height, k)) WITHOUT ROWID;
";

fn json<T: serde::de::DeserializeOwned>(s: String) -> R<T> {
    serde_json::from_str(&s).map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e)))
}
fn body<T: serde::de::DeserializeOwned>(r: &Row) -> R<T> {
    json(r.get(0)?)
}

/// Everyone a transaction involves: sender, recipient and multipayment recipients, lower case.
/// Only the payment contract's own events count: any contract can send one that looks the same.
fn parties(t: &Value) -> Vec<String> {
    let mut out: Vec<String> = [&t["from"], &t["to"]].iter().filter_map(|a| a.as_str()).map(str::to_ascii_lowercase).collect();
    for l in t["receipt"]["logs"].as_array().into_iter().flatten() {
        // Payment(address indexed recipient, uint256 amount, bool success)
        let topics = &l["topics"];
        if l["address"].as_str().is_some_and(|a| a.eq_ignore_ascii_case(crate::abi::MULTIPAYMENT)) && topics[0].as_str().is_some_and(|s| s.starts_with("0xf62eb008")) {
            if let Some(a) = topics[1].as_str().and_then(|s| s.get(26..)) {
                out.push(format!("0x{}", a.to_ascii_lowercase()));
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

impl Db {
    pub fn open(path: &Path) -> R<Db> {
        let c = Connection::open(path)?;
        c.pragma_update(None, "journal_mode", "WAL")?;
        c.pragma_update(None, "synchronous", "NORMAL")?;
        c.busy_timeout(std::time::Duration::from_secs(5))?;
        c.execute_batch(SCHEMA)?;
        Ok(Db(c))
    }
    #[cfg(test)]
    pub fn memory() -> Db {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(SCHEMA).unwrap();
        Db(c)
    }

    pub fn meta(&self, key: &str) -> R<Option<String>> {
        self.0.query_row("SELECT value FROM meta WHERE key = ?", [key], |r| r.get(0)).optional()
    }
    pub fn set_meta(&self, key: &str, value: &str) -> R<()> {
        self.0.execute("INSERT OR REPLACE INTO meta VALUES(?, ?)", [key, value]).map(drop)
    }

    /// Another chain (the testnet was reset): start over.
    pub fn wipe(&self) -> R<()> {
        self.0.execute_batch("BEGIN; DELETE FROM blocks; DELETE FROM txs; DELETE FROM parties; DELETE FROM rounds; DELETE FROM missed; DELETE FROM meta; COMMIT;")
    }

    /// Stores blocks (replacing what was there) with their transactions and missed turns.
    pub fn put(&mut self, list: &[FullBlock]) -> R<()> {
        let tx = self.0.transaction()?;
        for f in list {
            let (b, n) = (&f.block, f.block.number);
            tx.prepare_cached("DELETE FROM parties WHERE block = ?")?.execute([n])?;
            tx.prepare_cached("DELETE FROM txs WHERE block = ?")?.execute([n])?;
            tx.prepare_cached("INSERT OR REPLACE INTO blocks VALUES(?, ?, ?, ?, ?, ?, ?, ?)")?.execute(params![
                n, b.hash, b.proposer, b.round, b.timestamp, b.transactions_count, b.exact, serde_json::to_string(b).unwrap()
            ])?;
            for (i, t) in f.txs.iter().enumerate() {
                tx.prepare_cached("INSERT INTO txs VALUES(?, ?, ?, ?)")?.execute(params![n, i, t["hash"].as_str().unwrap_or(""), t.to_string()])?;
                for a in parties(t) {
                    tx.prepare_cached("INSERT OR IGNORE INTO parties VALUES(?, ?, ?)")?.execute(params![a, n, i])?;
                }
            }
            put_misses(&tx, b)?;
        }
        tx.commit()
    }

    pub fn put_rounds(&mut self, list: &[(u64, RoundRec)]) -> R<()> {
        let tx = self.0.transaction()?;
        for (n, r) in list {
            tx.prepare_cached("INSERT OR REPLACE INTO rounds VALUES(?, ?, ?)")?.execute(params![n, r.start, serde_json::to_string(&r.list).unwrap()])?;
            // blocks that were waiting for the round's order
            let waiting: Vec<Block> = tx
                .prepare_cached("SELECT body FROM blocks WHERE round > 0 AND number >= ? AND number < ? AND NOT EXISTS (SELECT 1 FROM missed WHERE height = number)")?
                .query_map([r.start, r.start + r.list.len() as u64], body)?
                .collect::<R<_>>()?;
            for b in &waiting {
                put_misses(&tx, b)?;
            }
        }
        tx.commit()
    }

    pub fn round_of(&self, height: u64) -> R<Option<(u64, RoundRec)>> {
        round_of(&self.0, height)
    }
    /// Size of the file.
    pub fn bytes(&self) -> R<u64> {
        self.0.query_row("SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()", [], |r| r.get(0))
    }
    /// Of that, what is in use; the rest is filled again first.
    pub fn used(&self) -> R<u64> {
        self.0.query_row("SELECT (page_count - freelist_count) * page_size FROM pragma_page_count(), pragma_freelist_count(), pragma_page_size()", [], |r| r.get(0))
    }
    /// (lowest, highest) block stored
    pub fn range(&self) -> R<Option<(u64, u64)>> {
        self.0.query_row("SELECT min(number), max(number) FROM blocks", [], |r| Ok(r.get::<_, Option<u64>>(0)?.zip(r.get(1)?)))
    }
    pub fn inexact(&self) -> R<Option<(u64, u64)>> {
        self.0.query_row("SELECT min(number), max(number) FROM blocks WHERE exact = 0", [], |r| Ok(r.get::<_, Option<u64>>(0)?.zip(r.get(1)?)))
    }
    pub fn missed_since(&self, ms: u64) -> R<Vec<Miss>> {
        self.0.prepare_cached("SELECT height, k, ms, address FROM missed WHERE ms >= ? ORDER BY height, k")?.query_map([ms], |r| Ok(Miss { height: r.get(0)?, k: r.get(1)?, ms: r.get(2)?, address: r.get(3)? }))?.collect()
    }
    pub fn missed_at(&self, height: u64) -> R<Vec<Miss>> {
        self.0.prepare_cached("SELECT height, k, ms, address FROM missed WHERE height = ? ORDER BY k")?.query_map([height], |r| Ok(Miss { height: r.get(0)?, k: r.get(1)?, ms: r.get(2)?, address: r.get(3)? }))?.collect()
    }

    /// Newest first, below `before`.
    pub fn blocks(&self, before: u64, limit: u32, proposer: Option<&str>) -> R<Vec<Block>> {
        match proposer {
            Some(p) => self.0.prepare_cached("SELECT body FROM blocks WHERE proposer = ? AND number < ? ORDER BY number DESC LIMIT ?")?.query_map(params![p, before, limit], body)?.collect(),
            None => self.0.prepare_cached("SELECT body FROM blocks WHERE number < ? ORDER BY number DESC LIMIT ?")?.query_map(params![before, limit], body)?.collect(),
        }
    }
    /// By number or hash.
    pub fn block(&self, id: &str) -> R<Option<FullBlock>> {
        let b: Option<Block> = match id.parse::<u64>() {
            Ok(n) if id.len() < 20 => self.0.query_row("SELECT body FROM blocks WHERE number = ?", [n], body).optional()?,
            _ => self.0.query_row("SELECT body FROM blocks WHERE hash = ?", [id], body).optional()?,
        };
        let Some(block) = b else { return Ok(None) };
        let txs = self.0.prepare_cached("SELECT body FROM txs WHERE block = ? ORDER BY idx")?.query_map([block.number], body)?.collect::<R<_>>()?;
        Ok(Some(FullBlock { block, txs }))
    }
    pub fn tx(&self, hash: &str) -> R<Option<Value>> {
        self.0.query_row("SELECT body FROM txs WHERE hash = ?", [hash], body).optional()
    }
    /// Newest first, below the (block, index) position `before`: up to `limit`, or fewer once they
    /// are `bytes` together (one at least). Also says whether it stopped early.
    pub fn txs(&self, before: (u64, u32), limit: u32, bytes: usize, address: Option<&str>) -> R<(Vec<(u64, u32, Value)>, bool)> {
        let mut q = self.0.prepare_cached(match address {
            Some(_) => "SELECT p.block, p.idx, t.body FROM parties p JOIN txs t ON t.block = p.block AND t.idx = p.idx WHERE (p.block, p.idx) < (?, ?) AND p.address = ?4 ORDER BY p.block DESC, p.idx DESC LIMIT ?3",
            None => "SELECT block, idx, body FROM txs WHERE (block, idx) < (?, ?) ORDER BY block DESC, idx DESC LIMIT ?3",
        })?;
        let mut rows = match address {
            Some(a) => q.query(params![before.0, before.1, limit, a])?,
            None => q.query(params![before.0, before.1, limit])?,
        };
        let (mut out, mut size) = (vec![], 0);
        while let Some(r) = rows.next()? {
            let body: String = r.get(2)?;
            size += body.len();
            if size > bytes && !out.is_empty() {
                return Ok((out, true));
            }
            out.push((r.get(0)?, r.get(1)?, json(body)?));
        }
        Ok((out, false))
    }

    /// Drops what is older than `ms`; whole blocks from the bottom, so the rest stays contiguous.
    pub fn prune(&mut self, ms: u64) -> R<usize> {
        let keep: Option<u64> = self.0.query_row("SELECT number FROM blocks WHERE ts >= ? ORDER BY number LIMIT 1", [ms], |r| r.get(0)).optional()?;
        keep.map_or(Ok(0), |k| self.cut(k))
    }
    /// Drops every block below `keep`.
    pub fn cut(&mut self, keep: u64) -> R<usize> {
        let tx = self.0.transaction()?;
        let n = tx.execute("DELETE FROM blocks WHERE number < ?", [keep])?;
        for q in ["DELETE FROM txs WHERE block < ?", "DELETE FROM parties WHERE block < ?", "DELETE FROM missed WHERE height < ?"] {
            tx.execute(q, [keep])?;
        }
        tx.execute("DELETE FROM rounds WHERE start < ? AND number < (SELECT max(number) FROM rounds WHERE start <= ?)", [keep, keep])?;
        tx.commit()?;
        Ok(n)
    }
}

fn round_of(c: &Connection, height: u64) -> R<Option<(u64, RoundRec)>> {
    let r = c
        .prepare_cached("SELECT number, start, list FROM rounds WHERE start <= ? ORDER BY start DESC LIMIT 1")?
        .query_row([height], |r| Ok((r.get(0)?, RoundRec { start: r.get(1)?, list: json(r.get(2)?)? })))
        .optional()?;
    Ok(r.filter(|(_, r): &(u64, RoundRec)| r.has(height)))
}

fn put_misses(c: &Connection, b: &Block) -> R<()> {
    c.prepare_cached("DELETE FROM missed WHERE height = ?")?.execute([b.number])?;
    if b.round > 0 {
        if let Some((_, r)) = round_of(c, b.number)? {
            for m in misses(b, &r) {
                c.prepare_cached("INSERT INTO missed VALUES(?, ?, ?, ?)")?.execute(params![m.height, m.k, m.ms, m.address])?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::tests::block;
    use serde_json::json;

    fn full(n: u64, p: &str, round: u32, txs: Vec<Value>) -> FullBlock {
        FullBlock { block: Block { transactions_count: txs.len() as u32, ..block(n, p, round) }, txs }
    }
    fn round() -> RoundRec {
        RoundRec { start: 10, list: ["a", "b", "c"].map(String::from).to_vec() }
    }

    #[test]
    fn misses_wait_for_the_round_and_follow_a_correction() {
        let mut db = Db::memory();
        db.put(&[full(10, "a", 0, vec![]), full(11, "c", 1, vec![])]).unwrap();
        assert!(db.missed_since(0).unwrap().is_empty());
        db.put_rounds(&[(1, round())]).unwrap();
        assert_eq!(db.missed_since(0).unwrap()[0].address, "b");
        db.put(&[full(11, "c", 0, vec![])]).unwrap();
        assert!(db.missed_since(0).unwrap().is_empty());
        assert_eq!(db.round_of(12).unwrap().unwrap().0, 1);
        assert!(db.round_of(13).unwrap().is_none());
    }

    #[test]
    fn transactions_page_by_party_and_are_replaced_with_their_block() {
        let mut db = Db::memory();
        let pay = json!({"hash": "t2", "from": "0xAa", "to": "0xCc", "receipt": {"logs": [
            {"address": crate::abi::MULTIPAYMENT.to_lowercase(), "topics": ["0xf62eb008aa", format!("0x{:0>64}", "bb".repeat(20))]},
            {"address": "0xEe", "topics": ["0xf62eb008aa", format!("0x{:0>64}", "cd".repeat(20))]}, // not the payment contract
        ]}});
        db.put(&[full(10, "a", 0, vec![json!({"hash": "t1", "from": "0xAa", "to": "0xDd"}), pay.clone()]), full(11, "b", 0, vec![json!({"hash": "t3", "from": "0xDd", "to": null})])]).unwrap();
        let of = |db: &Db, a: Option<&str>, before| db.txs(before, 10, 1 << 20, a).unwrap().0.into_iter().map(|t| t.2["hash"].as_str().unwrap().to_string()).collect::<Vec<_>>();
        assert_eq!(of(&db, None, (99, 0)), ["t3", "t2", "t1"]);
        assert_eq!(of(&db, None, (10, 1)), ["t1"]);
        assert_eq!(of(&db, Some("0xaa"), (99, 0)), ["t2", "t1"]);
        assert_eq!(of(&db, Some(&format!("0x{}", "bb".repeat(20))), (99, 0)), ["t2"]);
        assert!(of(&db, Some(&format!("0x{}", "cd".repeat(20))), (99, 0)).is_empty());
        // stops at the size, but never without one
        let (list, early) = db.txs((99, 0), 10, 1, None).unwrap();
        assert_eq!((list.len(), early), (1, true));
        assert!(!db.txs((99, 0), 3, 1 << 20, None).unwrap().1);
        db.put(&[full(10, "a", 0, vec![pay])]).unwrap();
        assert_eq!(of(&db, Some("0xaa"), (99, 0)), ["t2"]);
        assert_eq!(db.tx("t3").unwrap().unwrap()["from"], "0xDd");
        assert_eq!(db.block("h11").unwrap().unwrap().block.number, 11);
        assert_eq!(db.block("10").unwrap().unwrap().txs.len(), 1);
    }

    #[test]
    fn prune_keeps_a_contiguous_top_and_its_round() {
        let mut db = Db::memory();
        db.put_rounds(&[(1, round()), (2, RoundRec { start: 13, ..round() })]).unwrap();
        for n in 10..16 {
            db.put(&[full(n, "b", 1, vec![json!({"hash": format!("t{n}"), "from": "0xAa"})])]).unwrap();
        }
        assert_eq!(db.prune(12 * 8000).unwrap(), 2);
        assert_eq!(db.range().unwrap(), Some((12, 15)));
        assert!(db.round_of(12).unwrap().is_some());
        assert_eq!(db.missed_since(0).unwrap().len(), 4);
        assert_eq!(db.txs((99, 0), 99, 1 << 20, Some("0xaa")).unwrap().0.len(), 4);
        db.prune(14 * 8000).unwrap();
        assert!(db.round_of(12).unwrap().is_none());
        assert_eq!(db.prune(u64::MAX >> 1).unwrap(), 0);
        assert_eq!((db.cut(15).unwrap(), db.range().unwrap()), (1, Some((15, 15))));
        assert!(db.used().unwrap() <= db.bytes().unwrap());
    }
}
