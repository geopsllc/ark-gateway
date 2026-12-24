//! Clients for the node's JSON-RPC and the REST API, and their shapes as the gateway's own.
use crate::abi::{self, checksum, ContractValidator};
use crate::model::{Block, FullBlock, RoundRec};
use serde_json::{json, Value};
use std::time::Duration;

pub type Res<T> = Result<T, String>;

/// A number the node may send as a number, a decimal string or 0x hex.
pub fn num(v: &Value) -> Option<u128> {
    match v {
        Value::Number(n) => n.as_u64().map(u128::from),
        Value::String(s) => match s.strip_prefix("0x") {
            Some(h) => u128::from_str_radix(h, 16).ok(),
            None => s.parse().ok(),
        },
        _ => None,
    }
}
pub fn text(v: &Value) -> String {
    v.as_str().unwrap_or("").to_string()
}
fn dec(v: &Value) -> String {
    num(v).unwrap_or(0).to_string()
}
pub fn bare(v: &Value) -> String {
    v.as_str().unwrap_or("").trim_start_matches("0x").to_ascii_lowercase()
}
fn opt_address(v: &Value) -> Value {
    match v.as_str() {
        Some(a) if !a.is_empty() => json!(checksum(a)),
        _ => Value::Null,
    }
}

/// A block as REST and the webhook give it (same field names).
pub fn block_from_node(b: &Value) -> Option<Block> {
    Some(Block {
        hash: bare(&b["hash"]),
        number: num(&b["number"])? as u64,
        parent_hash: bare(&b["parentHash"]),
        proposer: checksum(b["proposer"].as_str()?),
        username: b["username"].as_str().filter(|s| !s.is_empty()).map(Into::into),
        round: num(&b["round"])? as u32,
        reward: dec(&b["reward"]),
        fee: dec(&b["fee"]),
        gas_used: num(&b["gasUsed"]).unwrap_or(0) as u64,
        timestamp: num(&b["timestamp"])? as u64,
        transactions_count: num(&b["transactionsCount"]).unwrap_or(0) as u32,
        payload_size: num(&b["payloadSize"]).unwrap_or(0) as u64,
        exact: true,
    })
}

/// A transaction from the webhook in the REST shape, so clients need one mapping.
pub fn tx_from_node(t: &Value, block: &Block) -> Value {
    let pad = |v: &Value| format!("{:0>64}", bare(v));
    let v = num(&t["v"]).unwrap_or(0);
    let recid = if v >= 35 { (v - 35) % 2 } else if v >= 27 { v - 27 } else { v };
    let mut out = json!({
        "hash": bare(&t["hash"]),
        "from": opt_address(&t["from"]),
        "to": opt_address(&t["to"]),
        "value": dec(&t["value"]),
        "data": format!("0x{}", bare(&t["data"])),
        "gas": dec(if t["gasLimit"].is_null() { &t["gas"] } else { &t["gasLimit"] }),
        "gasPrice": dec(&t["gasPrice"]),
        "nonce": dec(&t["nonce"]),
        "senderPublicKey": bare(&t["senderPublicKey"]),
        "signature": format!("{}{}{:02x}", pad(&t["r"]), pad(&t["s"]), recid),
        "receipt": receipt(&t["receipt"]),
    });
    if let Some(s) = t["legacySecondSignature"].as_str() {
        out["legacySecondSignature"] = json!(s);
    }
    place(out, block)
}

/// Fields a transaction takes from its block.
fn place(mut t: Value, b: &Block) -> Value {
    t["blockHash"] = json!(b.hash);
    t["blockNumber"] = json!(b.number);
    t["timestamp"] = json!(b.timestamp);
    if let Some(o) = t.as_object_mut() {
        o.remove("confirmations"); // stale the moment it is sent
    }
    t
}

fn receipt(r: &Value) -> Value {
    if !r.is_object() {
        return Value::Null;
    }
    let logs: Vec<Value> = r["logs"].as_array().into_iter().flatten().map(|l| json!({ "address": l["address"], "topics": l["topics"], "data": l["data"] })).collect();
    let mut out = json!({ "status": num(&r["status"]).unwrap_or(0) as u64, "gasUsed": num(&r["gasUsed"]).unwrap_or(0) as u64, "logs": logs });
    let created = if r["contractAddress"].is_string() { &r["contractAddress"] } else { &r["deployedContractAddress"] };
    if created.is_string() {
        out["deployedContractAddress"] = opt_address(created);
    }
    out
}

pub struct Rpc {
    http: reqwest::Client,
    url: String,
}

impl Rpc {
    pub fn new(url: &str) -> Rpc {
        Rpc { http: client(5), url: url.into() }
    }

    async fn post(&self, body: Value) -> Res<Value> {
        let r = self.http.post(&self.url).json(&body).send().await.map_err(|e| format!("rpc: {}", e.without_url()))?;
        if !r.status().is_success() {
            return Err(format!("rpc: HTTP {}", r.status().as_u16()));
        }
        r.json().await.map_err(|e| format!("rpc: {}", e.without_url()))
    }

    pub async fn call(&self, method: &str, params: Value) -> Res<Value> {
        let mut v = self.post(json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params })).await?;
        match v.get_mut("result") {
            Some(r) => Ok(r.take()),
            None => Err(format!("rpc {method}: {}", v["error"]["message"].as_str().unwrap_or("no result"))),
        }
    }

    /// Several calls in one request; answers in the order asked.
    async fn batch(&self, calls: Vec<(&str, Value)>) -> Res<Vec<Value>> {
        if calls.is_empty() {
            return Ok(vec![]);
        }
        let n = calls.len();
        let body = calls.into_iter().enumerate().map(|(i, (m, p))| json!({ "jsonrpc": "2.0", "id": i, "method": m, "params": p })).collect();
        let mut out = vec![None; n];
        for mut a in self.post(Value::Array(body)).await?.as_array_mut().ok_or("rpc: not a batch answer")?.drain(..) {
            let i = a["id"].as_u64().ok_or("rpc: answer without id")? as usize;
            let r = a.get_mut("result").ok_or("rpc: a call in the batch failed")?.take();
            *out.get_mut(i).ok_or("rpc: unknown id")? = Some(r);
        }
        out.into_iter().collect::<Option<Vec<_>>>().ok_or_else(|| "rpc: missing answers".into())
    }

    pub async fn tip(&self) -> Res<u64> {
        num(&self.call("eth_blockNumber", json!([])).await?).map(|n| n as u64).ok_or_else(|| "rpc: bad block number".into())
    }

    pub async fn block(&self, n: u64) -> Res<Option<FullBlock>> {
        let b = self.call("eth_getBlockByNumber", json!([format!("0x{n:x}"), true])).await?;
        if b.is_null() {
            return Ok(None);
        }
        Ok(self.complete(vec![b]).await?.pop())
    }

    /// Blocks `from..=to`; stops at the first one the node does not have.
    pub async fn blocks(&self, from: u64, to: u64) -> Res<Vec<FullBlock>> {
        let calls = (from..=to).map(|n| ("eth_getBlockByNumber", json!([format!("0x{n:x}"), true]))).collect();
        let list: Vec<Value> = self.batch(calls).await?.into_iter().take_while(|b| !b.is_null()).collect();
        self.complete(list).await
    }

    /// Adds the receipts. RPC does not say the consensus round, the milliseconds or the sender's
    /// public key: such a block is not `exact` until REST confirms it.
    async fn complete(&self, list: Vec<Value>) -> Res<Vec<FullBlock>> {
        let hashes: Vec<String> = list.iter().flat_map(|b| b["transactions"].as_array().into_iter().flatten()).map(|t| text(&t["hash"])).collect();
        let mut receipts = self.receipts(&hashes).await?.into_iter();
        let mut out = vec![];
        for b in list {
            let txs = b["transactions"].as_array().cloned().unwrap_or_default();
            let t = num(&b["timestamp"]).ok_or("rpc: bad timestamp")? as u64;
            let mut block = Block {
                hash: bare(&b["hash"]),
                number: num(&b["number"]).ok_or("rpc: bad number")? as u64,
                parent_hash: bare(&b["parentHash"]),
                proposer: checksum(b["miner"].as_str().ok_or("rpc: no miner")?),
                username: None,
                round: 0,
                reward: String::new(),
                fee: "0".into(),
                gas_used: num(&b["gasUsed"]).unwrap_or(0) as u64,
                timestamp: if t < 1_000_000_000_000 { t * 1000 } else { t },
                transactions_count: txs.len() as u32,
                payload_size: 0,
                exact: false,
            };
            let (mut full, mut fee) = (vec![], 0u128);
            for mut t in txs {
                t["receipt"] = receipts.next().ok_or("rpc: receipts missing")?;
                t["data"] = t["input"].take();
                fee += num(&t["receipt"]["gasUsed"]).unwrap_or(0) * num(&t["gasPrice"]).unwrap_or(0);
                full.push(t);
            }
            block.fee = fee.to_string();
            let txs = full.iter().map(|t| tx_from_node(t, &block)).collect();
            out.push(FullBlock { block, txs });
        }
        Ok(out)
    }

    pub async fn receipts(&self, hashes: &[String]) -> Res<Vec<Value>> {
        let mut out = vec![];
        for part in hashes.chunks(100) {
            let calls = part.iter().map(|h| ("eth_getTransactionReceipt", json!([format!("0x{}", h.trim_start_matches("0x"))]))).collect();
            out.extend(self.batch(calls).await?);
        }
        Ok(out)
    }

    async fn contract(&self, data: String) -> Res<Vec<ContractValidator>> {
        let v = self.call("eth_call", json!([{ "to": abi::CONSENSUS, "data": data }, "latest"])).await?;
        abi::validators(v.as_str().unwrap_or("")).ok_or_else(|| "rpc: could not read the consensus contract".into())
    }
    /// The running round's validators, in the contract's order.
    pub async fn round_validators(&self) -> Res<Vec<String>> {
        Ok(self.contract(abi::GET_ROUND_VALIDATORS.into()).await?.into_iter().map(|v| v.address).collect())
    }
    /// Every validator with its votes now.
    pub async fn validators(&self) -> Res<Vec<ContractValidator>> {
        let mut out = vec![];
        loop {
            let page = self.contract(abi::get_validators(out.len() as u64, 200)).await?;
            let n = page.len();
            out.extend(page);
            if n < 200 {
                return Ok(out);
            }
        }
    }
}

pub struct Rest {
    http: reqwest::Client,
    url: String,
}

impl Rest {
    pub fn new(url: &str) -> Rest {
        Rest { http: client(15), url: url.trim_end_matches('/').into() }
    }

    /// One read, retried on a busy or failing server.
    pub async fn get(&self, path: &str) -> Res<Value> {
        let mut wait = 400;
        for attempt in 1.. {
            let r = self.http.get(format!("{}{path}", self.url)).send().await;
            let err = match r {
                Ok(r) if r.status().is_success() => return r.json().await.map_err(|e| format!("rest {path}: {}", e.without_url())),
                Ok(r) if r.status().as_u16() == 429 => {
                    wait = wait.max(5000);
                    "HTTP 429".to_string()
                }
                Ok(r) if r.status().is_server_error() => format!("HTTP {}", r.status().as_u16()),
                Ok(r) => return Err(format!("rest {path}: HTTP {}", r.status().as_u16())),
                Err(e) => e.without_url().to_string(),
            };
            if attempt == 4 {
                return Err(format!("rest {path}: {err}"));
            }
            tokio::time::sleep(Duration::from_millis(wait)).await;
            wait *= 2;
        }
        unreachable!()
    }

    pub async fn genesis(&self) -> Res<(u64, String)> {
        let v = self.get("/blocks?limit=1&orderBy=number:asc").await?;
        let b = &v["data"][0];
        Ok((num(&b["number"]).ok_or("rest: no genesis block")? as u64, bare(&b["hash"])))
    }
    /// (height, supply)
    pub async fn supply(&self) -> Res<(u64, u128)> {
        let v = self.get("/blockchain").await?;
        let n = num(&v["data"]["block"]["number"]).ok_or("rest: no tip")? as u64;
        Ok((n, num(&v["data"]["supply"]).ok_or("rest: no supply")?))
    }
    pub async fn blocks(&self, from: u64, to: u64) -> Res<Vec<Block>> {
        let v = self.get(&format!("/blocks?number.from={from}&number.to={to}&orderBy=number:asc&limit=100")).await?;
        v["data"].as_array().ok_or("rest: no blocks")?.iter().map(|b| block_from_node(b).ok_or_else(|| "rest: unreadable block".into())).collect()
    }
    pub async fn with_txs(&self, block: Block) -> Res<FullBlock> {
        let mut txs: Vec<Value> = vec![];
        let mut page = 1;
        while txs.len() < block.transactions_count as usize {
            let v = self.get(&format!("/blocks/{}/transactions?fullReceipt=true&page={page}&limit=100", block.hash)).await?;
            let rows = v["data"].as_array().ok_or("rest: no transactions")?;
            if rows.is_empty() {
                return Err(format!("rest: transactions of {} are not all there yet", block.number));
            }
            txs.extend(rows.iter().map(|t| place(t.clone(), &block)));
            page += 1;
        }
        Ok(FullBlock { block, txs })
    }
    pub async fn validators(&self) -> Res<Vec<Value>> {
        let mut out = vec![];
        for page in 1.. {
            let v = self.get(&format!("/validators?page={page}&limit=100")).await?;
            out.extend(v["data"].as_array().cloned().unwrap_or_default());
            if page >= v["meta"]["pageCount"].as_u64().unwrap_or(1) {
                break;
            }
        }
        Ok(out)
    }
    /// 100 rounds a page, newest first.
    pub async fn rounds(&self, page: u64) -> Res<Vec<(u64, RoundRec)>> {
        let v = self.get(&format!("/rounds?limit=100&page={page}")).await?;
        Ok(v["data"].as_array().into_iter().flatten().filter_map(round_rec).collect())
    }
    pub async fn round(&self, n: u64) -> Res<(u64, RoundRec)> {
        round_rec(&self.get(&format!("/rounds/{n}")).await?["data"]).ok_or_else(|| format!("rest: round {n} is unreadable"))
    }
}

fn round_rec(r: &Value) -> Option<(u64, RoundRec)> {
    let list: Vec<String> = r["validators"].as_array()?.iter().filter_map(|a| a.as_str().map(checksum)).collect();
    (!list.is_empty()).then_some(())?;
    Some((num(&r["round"])? as u64, RoundRec { start: num(&r["roundHeight"])? as u64, list }))
}

pub fn client(secs: u64) -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent("ark-gateway")
        .timeout(Duration::from_secs(secs))
        .connect_timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("http client")
}
