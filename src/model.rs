use serde::Serialize;
use serde_json::Value;

/// What the gateway itself needs of a block; `body` is the block as the public API gives it.
#[derive(Clone, Debug, PartialEq)]
pub struct Block {
    pub id: String,
    pub height: u64,
    pub previous: String,
    /// public key
    pub generator: String,
    /// ms
    pub ms: u64,
    pub fee: u128,
    pub reward: u128,
    pub transactions: u32,
    /// size of its transactions
    pub payload: u64,
    pub body: Value,
}

impl Block {
    pub fn read(mut v: Value) -> Option<Block> {
        v.as_object_mut()?.remove("confirmations"); // they change with every block
        Some(Block {
            id: v["id"].as_str()?.into(),
            height: v["height"].as_u64()?,
            previous: v["previous"].as_str().unwrap_or("").into(),
            generator: v["generator"]["publicKey"].as_str()?.into(),
            ms: v["timestamp"]["unix"].as_u64()? * 1000,
            fee: num(&v["forged"]["fee"])?,
            reward: num(&v["forged"]["reward"])?,
            transactions: v["transactions"].as_u64()? as u32,
            payload: v["payload"]["length"].as_u64().unwrap_or(0),
            body: v,
        })
    }

    /// One of its transactions, with the height and time the API leaves out there.
    pub fn tx(&self, mut t: Value) -> Value {
        if let Some(o) = t.as_object_mut() {
            o.remove("confirmations");
            o.insert("height".into(), self.height.into());
            o.insert("timestamp".into(), self.body["timestamp"].clone());
        }
        t
    }
}

/// A number the API may send as a number or a decimal string.
pub fn num(v: &Value) -> Option<u128> {
    match v {
        Value::String(s) => s.parse().ok(),
        v => v.as_u64().map(u128::from),
    }
}

#[derive(Clone, Debug)]
pub struct FullBlock {
    pub block: Block,
    pub txs: Vec<Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Validator {
    pub address: String,
    pub public_key: String,
    pub username: String,
    pub votes: String,
    /// voters with at least 1 ARK; null: not counted (only the top 100 are)
    pub voters: Option<u64>,
    /// 0: resigned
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
    pub id: String,
    pub height: u64,
    pub timestamp: u64,
}

impl Validator {
    /// A row of the API's /delegates.
    pub fn read(v: &Value) -> Option<Validator> {
        let text = |v: &Value| v.as_str().map(String::from);
        let last = &v["blocks"]["last"];
        let resigned = v["isResigned"].as_bool().unwrap_or(false);
        Some(Validator {
            address: text(&v["address"])?,
            public_key: text(&v["publicKey"])?,
            username: text(&v["username"])?,
            votes: num(&v["votes"])?.to_string(),
            voters: None,
            rank: if resigned { 0 } else { v["rank"].as_u64().unwrap_or(0) as u32 },
            resigned,
            produced: v["blocks"]["produced"].as_u64().unwrap_or(0),
            fees: num(&v["forged"]["fees"])?.to_string(),
            rewards: num(&v["forged"]["rewards"])?.to_string(),
            last: last["height"].as_u64().map(|height| LastBlock { id: text(&last["id"]).unwrap_or_default(), height, timestamp: last["timestamp"]["unix"].as_u64().unwrap_or(0) * 1000 }),
        })
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use serde_json::json;

    /// A block of an 8 s chain: height 10 is in slot 10 unless told otherwise.
    pub fn block(height: u64, generator: &str, slot: u64) -> Block {
        let unix = 1_490_101_200 + slot * 8;
        Block::read(json!({ "id": format!("id{height}"), "height": height, "previous": format!("id{}", height - 1), "forged": { "reward": "2", "fee": "1" },
            "generator": { "publicKey": generator }, "transactions": 0, "confirmations": 5, "timestamp": { "epoch": slot * 8, "unix": unix, "human": "" } })).unwrap()
    }

    #[test]
    fn reads_the_api_shape() {
        let b = block(10, "a", 10);
        assert_eq!((b.height, b.reward, b.fee, b.ms), (10, 2, 1, 1_490_101_280_000));
        assert!(b.body.get("confirmations").is_none());
        let t = b.tx(json!({ "id": "t", "confirmations": 0 }));
        assert_eq!((&t["height"], &t["timestamp"]["epoch"], t.get("confirmations")), (&json!(10), &json!(80), None));
        assert!(Block::read(json!({ "id": "x" })).is_none() && Block::read(json!(null)).is_none());
        let v = Validator::read(&json!({ "username": "n", "address": "A", "publicKey": "02", "votes": "5", "rank": 60, "isResigned": true, "blocks": { "produced": 0 }, "forged": { "fees": "0", "rewards": "0" } })).unwrap();
        assert_eq!((v.rank, v.last), (0, None));
    }
}
