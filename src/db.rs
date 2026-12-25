//! The rolling database: blocks, transactions and missed turns of the last `keep_days`.
//! Blocks are contiguous from `lo` to the tip, so what is inside that range is complete.
use crate::model::{Block, FullBlock};
use crate::order::Miss;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::Value;
use std::path::Path;

type R<T> = rusqlite::Result<T>;
pub struct Db(Connection);

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS blocks(height INTEGER PRIMARY KEY, id TEXT NOT NULL, generator TEXT NOT NULL, ms INTEGER NOT NULL, body TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS blocks_id ON blocks(id);
CREATE INDEX IF NOT EXISTS blocks_generator ON blocks(generator, height);
CREATE TABLE IF NOT EXISTS txs(block INTEGER NOT NULL, idx INTEGER NOT NULL, id TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(block, idx)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS txs_id ON txs(id);
CREATE TABLE IF NOT EXISTS parties(address TEXT NOT NULL, block INTEGER NOT NULL, idx INTEGER NOT NULL, PRIMARY KEY(address, block, idx)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS parties_block ON parties(block);
CREATE TABLE IF NOT EXISTS missed(height INTEGER NOT NULL, slot INTEGER NOT NULL, ms INTEGER NOT NULL, validator TEXT NOT NULL, PRIMARY KEY(height, slot)) WITHOUT ROWID;
";

fn json<T: serde::de::DeserializeOwned>(s: String) -> R<T> {
    serde_json::from_str(&s).map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e)))
}
fn body(r: &Row) -> R<Value> {
    json(r.get(0)?)
}
fn miss(r: &Row) -> R<Miss> {
    Ok(Miss { height: r.get(0)?, slot: r.get(1)?, ms: r.get(2)?, validator: r.get(3)? })
}

/// Everyone a transaction involves: sender, recipient and multipayment recipients.
fn parties(t: &Value) -> Vec<&str> {
    let paid = t["asset"]["payments"].as_array().into_iter().flatten().map(|p| &p["recipientId"]);
    let mut out: Vec<&str> = [&t["sender"], &t["recipient"]].into_iter().chain(paid).filter_map(|a| a.as_str()).collect();
    out.sort_unstable();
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

    /// Drops all blocks: another chain, or too far behind.
    pub fn wipe(&self) -> R<()> {
        self.0.execute_batch("BEGIN; DELETE FROM blocks; DELETE FROM txs; DELETE FROM parties; DELETE FROM missed; COMMIT;")
    }

    /// Stores new blocks with their transactions, and missed turns.
    pub fn put(&mut self, list: &[FullBlock], misses: &[Miss]) -> R<()> {
        let tx = self.0.transaction()?;
        for f in list {
            let b = &f.block;
            tx.prepare_cached("INSERT INTO blocks VALUES(?, ?, ?, ?, ?)")?.execute(params![b.height, b.id, b.generator, b.ms, b.body.to_string()])?;
            for (i, t) in f.txs.iter().enumerate() {
                tx.prepare_cached("INSERT INTO txs VALUES(?, ?, ?, ?)")?.execute(params![b.height, i, t["id"].as_str().unwrap_or(""), t.to_string()])?;
                for a in parties(t) {
                    tx.prepare_cached("INSERT INTO parties VALUES(?, ?, ?)")?.execute(params![a, b.height, i])?;
                }
            }
        }
        for m in misses {
            tx.prepare_cached("INSERT OR REPLACE INTO missed VALUES(?, ?, ?, ?)")?.execute(params![m.height, m.slot, m.ms, m.validator])?;
        }
        tx.commit()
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
        self.0.query_row("SELECT min(height), max(height) FROM blocks", [], |r| Ok(r.get::<_, Option<u64>>(0)?.zip(r.get(1)?)))
    }
    pub fn time(&self, height: u64) -> R<Option<u64>> {
        self.0.query_row("SELECT ms FROM blocks WHERE height = ?", [height], |r| r.get(0)).optional()
    }
    /// The ids from `from` up.
    pub fn ids(&self, from: u64) -> R<Vec<(u64, String)>> {
        self.0.prepare_cached("SELECT height, id FROM blocks WHERE height >= ? ORDER BY height")?.query_map([from], |r| Ok((r.get(0)?, r.get(1)?)))?.collect()
    }
    pub fn missed_since(&self, ms: u64) -> R<Vec<Miss>> {
        self.0.prepare_cached("SELECT height, slot, ms, validator FROM missed WHERE ms >= ? ORDER BY height, slot")?.query_map([ms], miss)?.collect()
    }
    pub fn missed_at(&self, height: u64) -> R<Vec<Miss>> {
        self.0.prepare_cached("SELECT height, slot, ms, validator FROM missed WHERE height = ? ORDER BY slot")?.query_map([height], miss)?.collect()
    }

    /// Newest first, below `before`.
    pub fn blocks(&self, before: u64, limit: u32, generator: Option<&str>) -> R<Vec<Value>> {
        match generator {
            Some(g) => self.0.prepare_cached("SELECT body FROM blocks WHERE generator = ? AND height < ? ORDER BY height DESC LIMIT ?")?.query_map(params![g, before, limit], body)?.collect(),
            None => self.0.prepare_cached("SELECT body FROM blocks WHERE height < ? ORDER BY height DESC LIMIT ?")?.query_map(params![before, limit], body)?.collect(),
        }
    }
    /// By height or id.
    pub fn block(&self, id: &str) -> R<Option<FullBlock>> {
        let b = match id.parse::<u64>() {
            Ok(n) if id.len() < 17 => self.0.query_row("SELECT body FROM blocks WHERE height = ?", [n], body).optional()?,
            _ => self.0.query_row("SELECT body FROM blocks WHERE id = ?", [id], body).optional()?,
        };
        let Some(block) = b.and_then(Block::read) else { return Ok(None) };
        let txs = self.0.prepare_cached("SELECT body FROM txs WHERE block = ? ORDER BY idx")?.query_map([block.height], body)?.collect::<R<_>>()?;
        Ok(Some(FullBlock { block, txs }))
    }
    pub fn tx(&self, id: &str) -> R<Option<Value>> {
        self.0.query_row("SELECT body FROM txs WHERE id = ?", [id], body).optional()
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
        let keep: Option<u64> = self.0.query_row("SELECT height FROM blocks WHERE ms >= ? ORDER BY height LIMIT 1", [ms], |r| r.get(0)).optional()?;
        keep.map_or(Ok(0), |k| self.cut(k))
    }
    /// Drops every block below `keep`.
    pub fn cut(&mut self, keep: u64) -> R<usize> {
        self.drop_blocks("<", keep)
    }
    /// Drops every block above `keep`.
    pub fn cut_above(&mut self, keep: u64) -> R<usize> {
        self.drop_blocks(">", keep)
    }
    fn drop_blocks(&mut self, side: &str, keep: u64) -> R<usize> {
        let tx = self.0.transaction()?;
        for (t, c) in [("txs", "block"), ("parties", "block"), ("missed", "height")] {
            tx.execute(&format!("DELETE FROM {t} WHERE {c} {side} ?"), [keep])?;
        }
        let n = tx.execute(&format!("DELETE FROM blocks WHERE height {side} ?"), [keep])?;
        tx.commit()?;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::tests::block;
    use serde_json::json;

    fn full(n: u64, txs: Vec<Value>) -> FullBlock {
        FullBlock { block: block(n, if n % 2 == 0 { "a" } else { "b" }, n), txs }
    }

    #[test]
    fn transactions_page_by_party() {
        let mut db = Db::memory();
        let pay = json!({"id": "t2", "sender": "A", "recipient": "A", "asset": {"payments": [{"recipientId": "B", "amount": "1"}, {"recipientId": "B", "amount": "2"}]}});
        db.put(&[full(10, vec![json!({"id": "t1", "sender": "A", "recipient": "D"}), pay]), full(11, vec![json!({"id": "t3", "sender": "D"})])], &[]).unwrap();
        let of = |a: Option<&str>, before| db.txs(before, 10, 1 << 20, a).unwrap().0.into_iter().map(|t| t.2["id"].as_str().unwrap().to_string()).collect::<Vec<_>>();
        assert_eq!(of(None, (99, 0)), ["t3", "t2", "t1"]);
        assert_eq!(of(None, (10, 1)), ["t1"]);
        assert_eq!(of(Some("A"), (99, 0)), ["t2", "t1"]);
        assert_eq!(of(Some("B"), (99, 0)), ["t2"]);
        assert!(of(Some("a"), (99, 0)).is_empty(), "addresses are case-sensitive");
        let (list, early) = db.txs((99, 0), 10, 1, None).unwrap();
        assert_eq!((list.len(), early), (1, true));
        assert_eq!(db.tx("t3").unwrap().unwrap()["sender"], "D");
        assert_eq!((db.block("id11").unwrap().unwrap().block.height, db.block("10").unwrap().unwrap().txs.len()), (11, 2));
        assert_eq!(db.blocks(99, 9, Some("b")).unwrap().len(), 1);
    }

    #[test]
    fn both_ends_can_be_cut() {
        let mut db = Db::memory();
        let m = |height| Miss { height, slot: height, ms: height * 8000, validator: "z".into() };
        for n in 10..16 {
            db.put(&[full(n, vec![json!({"id": format!("t{n}"), "sender": "A"})])], &[m(n)]).unwrap();
        }
        let ms = db.time(12).unwrap().unwrap();
        assert_eq!((db.prune(ms).unwrap(), db.range().unwrap()), (2, Some((12, 15))));
        assert_eq!((db.cut_above(13).unwrap(), db.range().unwrap()), (2, Some((12, 13))));
        assert_eq!((db.missed_since(0).unwrap().len(), db.txs((99, 0), 99, 1 << 20, Some("A")).unwrap().0.len(), db.ids(13).unwrap().len()), (2, 2, 1));
        assert_eq!(db.prune(u64::MAX >> 1).unwrap(), 0);
        assert!(db.used().unwrap() <= db.bytes().unwrap());
    }
}
