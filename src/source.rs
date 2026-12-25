//! The node's own API.
use crate::model::{num, Block, FullBlock, Validator};
use crate::order::{order, Network};
use serde_json::Value;
use std::time::Duration;

pub type Res<T> = Result<T, String>;

pub struct Api {
    http: reqwest::Client,
    url: String,
}

impl Api {
    pub fn new(url: &str) -> Api {
        Api { http: client(15), url: url.trim_end_matches('/').into() }
    }

    /// One read, tried again when the node is busy or restarting.
    pub async fn get(&self, path: &str) -> Res<Value> {
        let mut wait = 300;
        loop {
            let r = self.http.get(format!("{}{path}", self.url)).send().await;
            let err = match r {
                Ok(r) if r.status().is_success() => return r.json().await.map_err(|e| format!("api {path}: {}", e.without_url())),
                Ok(r) if r.status().as_u16() == 429 || r.status().is_server_error() => format!("HTTP {}", r.status().as_u16()),
                Ok(r) => return Err(format!("api {path}: HTTP {}", r.status().as_u16())),
                Err(e) => e.without_url().to_string(),
            };
            if wait > 1500 {
                return Err(format!("api {path}: {err}"));
            }
            tokio::time::sleep(Duration::from_millis(wait)).await;
            wait *= 2;
        }
    }

    pub async fn network(&self) -> Res<Network> {
        let v = self.get("/node/configuration").await?;
        let (d, c) = (&v["data"], &v["data"]["constants"]);
        let made = || {
            // the genesis block opens slot 0: its time is the epoch
            Some((d["nethash"].as_str()?.to_string(), c["blocktime"].as_u64().filter(|n| *n > 0)?, c["activeDelegates"].as_u64().filter(|n| *n > 0)?))
        };
        let (nethash, blocktime, seats) = made().ok_or("api: unreadable configuration")?;
        let last = self.get("/blocks/last").await?;
        let t = &last["data"]["timestamp"];
        let epoch = t["unix"].as_u64().zip(t["epoch"].as_u64()).and_then(|(u, e)| u.checked_sub(e)).ok_or("api: no newest block")?;
        Ok(Network { nethash, epoch: epoch * 1000, block_ms: blocktime * 1000, seats })
    }

    /// The newest block the node has applied; the database may have it a moment later.
    pub async fn last(&self) -> Res<Block> {
        let mut v = self.get("/blocks/last").await?;
        Block::read(v["data"].take()).ok_or_else(|| "api: no newest block".into())
    }

    /// The blocks there are between two heights (at most 100), lowest first.
    pub async fn blocks(&self, from: u64, to: u64) -> Res<Vec<Block>> {
        let mut v = self.get(&format!("/blocks?height.from={from}&height.to={to}&orderBy=height:asc&limit=100")).await?;
        let Value::Array(rows) = v["data"].take() else { return Err("api: no blocks".into()) };
        rows.into_iter().map(|b| Block::read(b).ok_or_else(|| "api: unreadable block".into())).collect()
    }

    pub async fn with_txs(&self, block: Block) -> Res<FullBlock> {
        let mut txs: Vec<Value> = vec![];
        for page in 1.. {
            if txs.len() >= block.transactions as usize {
                break;
            }
            let mut v = self.get(&format!("/blocks/{}/transactions?page={page}&limit=100", block.id)).await?;
            let Value::Array(rows) = v["data"].take() else { return Err("api: no transactions".into()) };
            if rows.is_empty() {
                return Err(format!("api: transactions of block {} are not all there yet", block.height));
            }
            txs.extend(rows.into_iter().map(|t| block.tx(t)));
        }
        Ok(FullBlock { block, txs })
    }

    pub async fn supply(&self) -> Res<(u64, u128)> {
        let v = self.get("/blockchain").await?;
        v["data"]["block"]["height"].as_u64().zip(num(&v["data"]["supply"])).ok_or_else(|| "api: no supply".into())
    }

    /// The forging order of a round; the round after the running one exists once this one is over.
    pub async fn round(&self, n: u64, seats: u64) -> Res<Vec<String>> {
        let v = self.get(&format!("/rounds/{n}/delegates")).await?;
        let list: Vec<(String, u128)> = v["data"].as_array().into_iter().flatten().filter_map(|d| Some((d["publicKey"].as_str()?.into(), num(&d["votes"])?))).collect();
        if list.len() as u64 != seats {
            return Err(format!("api: round {n} is not there yet"));
        }
        Ok(order(n, list))
    }

    /// Validators by rank: the first 100, or all of them.
    pub async fn validators(&self, all: bool) -> Res<Vec<Validator>> {
        let mut out = vec![];
        for page in 1.. {
            let v = self.get(&format!("/delegates?page={page}&limit=100&orderBy=rank:asc")).await?;
            let rows = v["data"].as_array().ok_or("api: no validators")?;
            out.extend(rows.iter().filter_map(Validator::read));
            if !all || page >= v["meta"]["pageCount"].as_u64().unwrap_or(1) {
                break;
            }
        }
        Ok(out)
    }

    /// Voters with at least 1 ARK. The node looks at every wallet for this (0.1 s of its time).
    pub async fn voters(&self, public_key: &str) -> Res<u64> {
        let v = self.get(&format!("/delegates/{public_key}/voters?limit=1&balance.from=100000000")).await?;
        v["meta"]["totalCount"].as_u64().ok_or_else(|| "api: no voter count".into())
    }
}

pub fn client(secs: u64) -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent("ark-gateway")
        .timeout(Duration::from_secs(secs))
        .connect_timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        // the node closes connections it said it would keep, which fails the next read on them
        .pool_max_idle_per_host(0)
        .build()
        .expect("http client")
}
