use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub rpc: String,
    pub rest: String,
    pub data: PathBuf,
    #[serde(default = "poll_ms")]
    pub poll_ms: u64,
    #[serde(default = "keep_days")]
    pub keep_days: u64,
    #[serde(default = "max_streams")]
    pub max_streams: usize,
    #[serde(default = "visitor_streams")]
    pub visitor_streams: usize,
    #[serde(default = "max_db_mb")]
    pub max_db_mb: u64,
    pub webhook: Option<Webhook>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Webhook {
    pub listen: SocketAddr,
    pub node: String,
}

fn poll_ms() -> u64 {
    250
}

fn keep_days() -> u64 {
    30
}

fn max_streams() -> usize {
    100
}

fn visitor_streams() -> usize {
    10
}

fn max_db_mb() -> u64 {
    4096
}

impl Config {
    pub fn load(path: &str) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        let c: Config = toml::from_str(&text).map_err(|e| format!("{path}: {e}"))?;
        if let Some(w) = &c.webhook {
            if !w.listen.ip().is_loopback() {
                return Err("webhook.listen must be a loopback address".into());
            }
        }
        if c.poll_ms < 50 {
            return Err("poll_ms must be at least 50".into());
        }
        if c.keep_days < 2 {
            return Err("keep_days must be at least 2".into());
        }
        if c.max_db_mb < 100 {
            return Err("max_db_mb must be at least 100".into());
        }
        Ok(c)
    }
}
