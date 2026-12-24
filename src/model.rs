use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A block, with the REST API's field names.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Block {
    pub hash: String,
    pub number: u64,
    pub parent_hash: String,
    pub proposer: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// consensus round it was proposed in: the number of proposers before it that missed
    pub round: u32,
    pub reward: String,
    pub fee: String,
    pub gas_used: u64,
    /// ms
    pub timestamp: u64,
    pub transactions_count: u32,
    pub payload_size: u64,
    /// false: read over RPC, `round` and the milliseconds are worked out, not read
    pub exact: bool,
}

#[derive(Clone, Debug)]
pub struct FullBlock {
    pub block: Block,
    pub txs: Vec<Value>,
}

/// A round's first block and its validators, in turn order (cyclic: the first may be off).
#[derive(Clone, Debug, PartialEq)]
pub struct RoundRec {
    pub start: u64,
    pub list: Vec<String>,
}
impl RoundRec {
    pub fn has(&self, height: u64) -> bool {
        height >= self.start && height < self.start + self.list.len() as u64
    }
}

/// A turn that produced no block.
#[derive(Clone, Debug, PartialEq)]
pub struct Miss {
    pub height: u64,
    /// the consensus round that was missed
    pub k: u32,
    pub ms: u64,
    pub address: String,
}

/// Who missed before `b` was proposed: the `b.round` validators ahead of its proposer.
pub fn misses(b: &Block, r: &RoundRec) -> Vec<Miss> {
    let n = r.list.len();
    let Some(i) = r.list.iter().position(|a| *a == b.proposer) else { return vec![] };
    (0..b.round as usize)
        .map(|k| Miss { height: b.number, k: k as u32, ms: b.timestamp, address: r.list[(i + n * (b.round as usize / n + 1) + k - b.round as usize) % n].clone() })
        .collect()
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Validator {
    pub address: String,
    pub public_key: String,
    pub username: String,
    pub bls: String,
    pub votes: String,
    pub voters: u64,
    /// 0: not ranked (resigned or without a BLS key)
    pub rank: u32,
    pub resigned: bool,
    pub produced: u64,
    pub fees: String,
    pub rewards: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last: Option<LastBlock>,
}
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct LastBlock {
    pub hash: String,
    pub number: u64,
    pub timestamp: u64,
}

#[cfg(test)]
pub mod tests {
    use super::*;

    pub fn block(number: u64, proposer: &str, round: u32) -> Block {
        Block {
            hash: format!("h{number}"), number, parent_hash: format!("h{}", number - 1), proposer: proposer.into(), username: None, round,
            reward: "2".into(), fee: "0".into(), gas_used: 0, timestamp: number * 8000, transactions_count: 0, payload_size: 0, exact: true,
        }
    }

    #[test]
    fn misses_are_the_turns_before_the_proposer() {
        let r = RoundRec { start: 10, list: ["a", "b", "c", "d"].map(String::from).to_vec() };
        let who = |p, round| misses(&block(11, p, round), &r).into_iter().map(|m| (m.k, m.address)).collect::<Vec<_>>();
        assert_eq!(who("c", 0), vec![]);
        assert_eq!(who("c", 2), vec![(0, "a".into()), (1, "b".into())]);
        assert_eq!(who("a", 2), vec![(0, "c".into()), (1, "d".into())]); // wraps
        assert_eq!(who("b", 5).len(), 5); // more misses than validators
        assert_eq!(who("b", 5)[4].1, "a");
        assert_eq!(who("x", 2), vec![]);
        assert!(r.has(10) && r.has(13) && !r.has(14) && !r.has(9));
    }
}
