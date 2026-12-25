//! The little ABI decoding the gateway needs, and address checksums.
use sha3::{Digest, Keccak256};

pub const CONSENSUS: &str = "0x535B3D7A252fa034Ed71F0C53ec0C6F784cB64E1";
pub const MULTIPAYMENT: &str = "0x00EFd0D4639191C49908A7BddbB9A11A994A8527";
pub const USERNAMES: &str = "0x2c1DE3b4Dbb4aDebEbB5dcECAe825bE2a9fc6eb6";
const VALIDATOR_REGISTERED: &str = "0x61809fa303a3a57f4d70552f533f3e0b003173d424590cd4bb22a2afe000990c";
pub const GET_ROUND_VALIDATORS: &str = "0xa250eaf1";

/// getValidators(offset, count)
pub fn get_validators(offset: u64, count: u64) -> String {
    format!("0xbff02e20{offset:064x}{count:064x}")
}

/// EIP-55 form of an address in any case, with or without 0x.
pub fn checksum(a: &str) -> String {
    let low = a.trim_start_matches("0x").to_ascii_lowercase();
    let h = Keccak256::digest(low.as_bytes());
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    for (i, c) in low.chars().enumerate() {
        let n = h.get(i / 2).map_or(0, |b| if i % 2 == 0 { b >> 4 } else { b & 15 });
        out.push(if n >= 8 { c.to_ascii_uppercase() } else { c });
    }
    out
}

/// Whose name or registration a receipt's event is about, and whether it is a registration.
/// Every event of the username contract is about a name, with the address first.
pub fn renamed(log: &serde_json::Value) -> Option<(String, bool)> {
    let from = |c: &str| log["address"].as_str().is_some_and(|a| a.eq_ignore_ascii_case(c));
    let registered = from(CONSENSUS) && log["topics"][0] == VALIDATOR_REGISTERED;
    if !registered && !from(USERNAMES) {
        return None;
    }
    let who = log["data"].as_str()?.trim_start_matches("0x").get(24..64)?;
    Some((checksum(who), registered))
}

#[derive(Clone, Debug, PartialEq)]
pub struct ContractValidator {
    pub address: String,
    pub votes: u128,
    pub fee: u128,
    pub voters: u64,
    pub resigned: bool,
    pub bls: String,
}

struct Words<'a>(&'a str);
impl<'a> Words<'a> {
    fn word(&self, i: usize) -> Option<&'a str> {
        self.0.get(i.checked_mul(64)?..i.checked_mul(64)?.checked_add(64)?)
    }
    fn num(&self, i: usize) -> Option<u128> {
        let w = self.word(i)?;
        if w[..32].bytes().any(|b| b != b'0') {
            return None;
        }
        u128::from_str_radix(&w[32..], 16).ok()
    }
    /// a byte offset or length, as a number of words
    fn off(&self, i: usize) -> Option<usize> {
        let n = usize::try_from(self.num(i)?).ok()?;
        (n % 32 == 0).then_some(n / 32)
    }
}

/// `(address addr, (uint256 votes, uint128 fee, uint64 voters, bool resigned, bytes bls) data)[]`
pub fn validators(hex: &str) -> Option<Vec<ContractValidator>> {
    let hex = hex.trim_start_matches("0x");
    if !hex.is_ascii() {
        return None;
    }
    let w = Words(hex);
    let base = w.off(0)?;
    let n = usize::try_from(w.num(base)?).ok()?;
    if n > hex.len() / 64 {
        return None;
    }
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let at = base + 1 + w.off(base + 1 + i)?;
        let d = at + w.off(at + 1)?;
        let b = d + w.off(d + 4)?;
        let len = usize::try_from(w.num(b)?).ok()?;
        let start = (b + 1) * 64;
        out.push(ContractValidator {
            address: checksum(&w.word(at)?[24..]),
            votes: w.num(d)?,
            fee: w.num(d + 1)?,
            voters: u64::try_from(w.num(d + 2)?).ok()?,
            resigned: w.num(d + 3)? != 0,
            bls: hex.get(start..start.checked_add(len.checked_mul(2)?)?)?.to_string(),
        });
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksums() {
        assert_eq!(checksum("0x535b3d7a252fa034ed71f0c53ec0c6f784cb64e1"), CONSENSUS);
        assert_eq!(checksum("00EFD0D4639191C49908A7BDDBB9A11A994A8527"), "0x00EFd0D4639191C49908A7BddbB9A11A994A8527");
    }

    #[test]
    fn decodes_validators_and_rejects_garbage() {
        let w = |n: u128| format!("{n:064x}");
        let addr = format!("{:0>64}", "00efd0d4639191c49908a7bddbb9a11a994a8527");
        let bls = "ab".repeat(48);
        let hex = [w(32), w(1), w(32), addr, w(64), w(1234567000000000000000), w(5), w(3), w(1), w(160), w(48), format!("{bls:0<128}")].concat();
        let v = validators(&hex).unwrap();
        assert_eq!(v.len(), 1);
        assert_eq!((v[0].votes, v[0].fee, v[0].voters, v[0].resigned), (1234567000000000000000, 5, 3, true));
        assert_eq!(v[0].bls, bls);
        assert!(validators("0x").is_none());
        assert!(validators(&hex[..400]).is_none());
        assert!(validators(&"f".repeat(640)).is_none());
    }
}
