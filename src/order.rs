//! ARK Core's slots, rounds and forging order.
//!
//! A slot is 8 s and belongs to order[slot % 51]; a round is 51 blocks. The order is the round's
//! validators by votes, shuffled with the round's number as the seed (core-state round-state).
use sha2::{Digest, Sha256};

/// What the node's configuration says about its network.
#[derive(Clone, Debug, PartialEq)]
pub struct Network {
    pub nethash: String,
    /// ms
    pub epoch: u64,
    pub block_ms: u64,
    /// validators in a round
    pub seats: u64,
}

impl Network {
    pub fn slot(&self, ms: u64) -> u64 {
        ms.saturating_sub(self.epoch) / self.block_ms
    }
    pub fn slot_ms(&self, slot: u64) -> u64 {
        self.epoch + slot * self.block_ms
    }
    pub fn round(&self, height: u64) -> u64 {
        height.saturating_sub(1) / self.seats + 1
    }
    pub fn round_start(&self, round: u64) -> u64 {
        (round - 1) * self.seats + 1
    }
}

/// The forging order of `round` from its validators (public key, votes) in any order.
pub fn order(round: u64, mut list: Vec<(String, u128)>) -> Vec<String> {
    list.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let mut d: Vec<String> = list.into_iter().map(|v| v.0).collect();
    let n = d.len();
    let mut seed = Sha256::digest(round.to_string());
    let mut i = 0;
    while i < n {
        for x in 0..4 {
            if i < n {
                d.swap(i, seed[x] as usize % n);
                i += 1;
            }
        }
        i += 1; // the node's loop skips one after every four
        seed = Sha256::digest(seed);
    }
    d
}

/// A turn that produced no block.
#[derive(Clone, Debug, PartialEq)]
pub struct Miss {
    /// the block that came instead
    pub height: u64,
    pub slot: u64,
    pub ms: u64,
    pub validator: String,
}

/// Who missed between two blocks in a row; `order` is that of the round of the later one. Like the
/// node, at most one round of misses: a longer gap is the network standing still.
pub fn misses(net: &Network, before: u64, (height, slot): (u64, u64), order: &[String]) -> Vec<Miss> {
    let n = order.len() as u64;
    (before + 1..slot.min(before + 1 + n)).map(|s| Miss { height, slot: s, ms: net.slot_ms(s), validator: order[(s % n) as usize].clone() }).collect()
}

#[cfg(test)]
pub mod tests {
    use super::*;

    pub fn net() -> Network {
        Network { nethash: "n".into(), epoch: 1_490_101_200_000, block_ms: 8000, seats: 3 }
    }

    #[test]
    fn slots_and_rounds() {
        let ark = Network { seats: 51, ..net() };
        assert_eq!((ark.slot(1_798_224_288_000), ark.slot_ms(38_515_386)), (38_515_386, 1_798_224_288_000));
        assert_eq!((ark.round(38_228_989), ark.round(51), ark.round(52), ark.round_start(749_589)), (749_589, 1, 2, 38_228_989));
    }

    #[test]
    fn misses_are_the_slots_in_between() {
        let o = ["a", "b", "c"].map(String::from);
        let who = |a, b| misses(&net(), a, (7, b), &o).into_iter().map(|m| (m.slot, m.validator)).collect::<Vec<_>>();
        assert_eq!(who(10, 11), vec![]);
        assert_eq!(who(10, 13), vec![(11, "c".into()), (12, "a".into())]);
        assert_eq!(who(10, 100).len(), 3);
    }
}
