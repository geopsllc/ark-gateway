//! Local commands: status, service control, updates.
use crate::{config::Config, source};
use serde_json::{json, Value};
use std::{io::Write, process::{Command, Stdio}, time::Duration};

pub const CONFIG: &str = "/etc/ark-gateway.toml";
const REPO: &str = "geopsllc/ark-gateway";
/// this branch's releases; the repository's others are for Mainsail
const TAG: &str = "core-v";
const VERSION: &str = env!("CARGO_PKG_VERSION");
const HELP: &str = "\
ark-gateway status [--json]         health, node, history and streams (--json for monitoring)
ark-gateway start | stop | restart  control the service
ark-gateway logs [-f] [-n 50]       the service log
ark-gateway update                  install the newest release (--version core-v0.1.0 for another one)
ark-gateway update --check [--json] only say whether there is one
ark-gateway run [FILE]              run in the foreground
ark-gateway version

The config is /etc/ark-gateway.toml; restart after a change.";

type Res<T = ()> = Result<T, String>;

pub async fn run(args: &[String]) -> Res {
    let rest: Vec<&str> = args.iter().skip(1).map(String::as_str).collect();
    match (args.first().map(String::as_str).unwrap_or("help"), rest.as_slice()) {
        ("status", []) => status(false).await,
        ("status", ["--json"]) => status(true).await,
        (verb @ ("start" | "restart"), []) => {
            systemctl(verb)?;
            for _ in 0..30 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if health(&Config::load(CONFIG)?).await.is_some_and(|h| h["ok"] == true) {
                    break;
                }
            }
            status(false).await
        }
        ("stop", []) => systemctl("stop").map(|_| println!("Stopped")),
        ("logs", rest) => logs(rest),
        ("update", []) => match newest().await? {
            t if numbers(&t) > numbers(VERSION) => install(&t).await,
            _ => Ok(println!("{VERSION} is the newest release")),
        },
        ("update", ["--version", tag]) => install(tag).await,
        ("update", ["--check"]) => match newest().await? {
            t if numbers(&t) > numbers(VERSION) => Ok(println!("{t} is available (installed: {VERSION}): ark-gateway update")),
            _ => Ok(println!("{VERSION} is the newest release")),
        },
        ("update", ["--check", "--json"]) => {
            let t = newest().await?;
            Ok(println!("{}", json!({ "installed": VERSION, "latest": t.trim_start_matches(TAG), "newer": numbers(&t) > numbers(VERSION) })))
        }
        ("version" | "--version" | "-V", []) => Ok(println!("ark-gateway {VERSION}")),
        ("help" | "--help" | "-h", _) => Ok(println!("{HELP}")),
        _ => Err(format!("unknown command\n\n{HELP}")),
    }
}

async fn ask(cfg: &Config, path: &str) -> Option<Value> {
    let mut at = cfg.listen;
    if at.ip().is_unspecified() {
        at.set_ip(std::net::Ipv4Addr::LOCALHOST.into());
    }
    source::client(3).get(format!("http://{at}{path}")).send().await.ok()?.json().await.ok()
}
/// What the running gateway says about itself; None when it does not answer.
async fn health(cfg: &Config) -> Option<Value> {
    ask(cfg, "/v1/health").await
}

fn service() -> Value {
    let out = Command::new("systemctl").args(["show", "ark-gateway", "-p", "ActiveState,NRestarts,MemoryCurrent"]).output();
    let text = out.map(|o| String::from_utf8_lossy(&o.stdout).into_owned()).unwrap_or_default();
    let get = |k: &str| text.lines().filter_map(|l| l.split_once('=')).find(|l| l.0 == k).map(|l| l.1.to_string());
    let number = |k: &str| get(k).and_then(|v| v.parse::<u64>().ok());
    json!({ "state": get("ActiveState").unwrap_or_else(|| "unknown".into()), "restarts": number("NRestarts"), "memory_bytes": number("MemoryCurrent") })
}

/// Everything a monitor needs. Times are Unix ms; what is not known is null.
async fn report(cfg: &Config) -> Value {
    let api = source::Api::new(&cfg.api);
    let tip = async { api.last().await.map(|b| b.height) };
    let (h, node, recent) = tokio::join!(health(cfg), tip, ask(cfg, "/v1/blocks?limit=5"));
    describe(cfg, service(), h, node, recent)
}

fn describe(cfg: &Config, service: Value, h: Option<Value>, node: Result<u64, String>, recent: Option<Value>) -> Value {
    let (up, h) = (h.is_some(), h.unwrap_or_default());
    let mut problems = Vec::new();
    if service["state"] != "active" {
        problems.push(format!("the service is {}", service["state"].as_str().unwrap_or_default()));
    }
    if !up {
        problems.push(format!("the gateway does not answer on {}", cfg.listen));
    } else if h["ok"] != true {
        problems.push(h["age"].as_u64().map_or("the gateway is starting".into(), |a| format!("the newest block is {a} s old")));
    }
    let broken = !problems.is_empty();
    match &node {
        Err(e) => problems.push(format!("the node does not answer ({e})")),
        Ok(n) if up && n.abs_diff(h["block"].as_u64().unwrap_or(0)) > 3 => problems.push(format!("the node is at block {n}, the gateway at {}", h["block"])),
        Ok(_) => {}
    }
    if up && cfg.webhook.is_some() && h["source"] == "poll" {
        problems.push("the last block was polled, not pushed by the node".into());
    }
    if up && h["version"] != VERSION {
        problems.push(format!("{} is running, {VERSION} is installed: restart it", h["version"].as_str().unwrap_or("an older version")));
    }
    if h["streams"].as_u64().zip(h["streams_max"].as_u64()).is_some_and(|(n, max)| n >= max) {
        problems.push("all streams are taken".into());
    }
    let recent: Vec<Value> = recent.iter().flat_map(|r| r["data"].as_array().into_iter().flatten()).map(|b| json!({ "number": b["height"], "at": b["timestamp"]["unix"].as_u64().map(|s| s * 1000), "proposer": b["generator"]["publicKey"], "username": b["generator"]["username"], "transactions": b["transactions"] })).collect();
    json!({
        "ok": !broken,
        "problems": problems,
        "version": h["version"],
        "installed": VERSION,
        "listen": cfg.listen.to_string(),
        "service": { "state": service["state"], "started": h["started"], "restarts": service["restarts"], "memory_bytes": service["memory_bytes"] },
        "block": { "number": h["block"], "age_s": h["age"], "lag_ms": h["lag_ms"], "round": h["round"] },
        "node": { "ok": node.is_ok(), "block": node.ok() },
        "source": { "last": h["source"], "webhooks": cfg.webhook.is_some(), "pushed": h["pushed"], "polled": h["polled"] },
        "history": { "from": h["from"], "since": h["since"], "keep_days": cfg.keep_days, "db_bytes": h["db_bytes"] },
        "streams": { "open": h["streams"], "peak": h["streams_peak"], "max": h["streams_max"] },
        "recent": recent,
    })
}

fn ago(ms: &Value) -> Option<String> {
    let m = crate::core::now_ms().saturating_sub(ms.as_u64()?) / 60_000;
    Some(match m {
        0..120 => format!("{m} min"),
        120..2880 => format!("{} h", m / 60),
        _ => format!("{} days", m / 1440),
    })
}

async fn status(as_json: bool) -> Res {
    let cfg = Config::load(CONFIG)?;
    let r = report(&cfg).await;
    if as_json {
        return Ok(println!("{}", serde_json::to_string_pretty(&r).unwrap()));
    }
    let row = |name: &str, text: String| println!("{name:<9}{text}");
    let mb = |v: &Value| v.as_u64().map(|b| format!("{} MB", b / 1_048_576));
    let s = &r["service"];
    row("Service", format!("{}{}{}", s["state"].as_str().unwrap_or_default(), ago(&s["started"]).map_or(String::new(), |t| format!(" for {t}")), mb(&s["memory_bytes"]).map_or(String::new(), |m| format!(", {m} memory"))));
    row("Version", r["installed"].as_str().unwrap_or_default().into());
    if r["block"]["number"].is_u64() {
        row("Block", format!("{}, {} s old, round {}", r["block"]["number"], r["block"]["age_s"], r["block"]["round"]));
        row("Source", format!("{} pushed, {} polled{}", r["source"]["pushed"], r["source"]["polled"], r["block"]["lag_ms"].as_u64().map_or(String::new(), |l| format!(", last one after {:.2} s", l as f64 / 1000.0))));
        row("History", format!("from block {}{}{}", r["history"]["from"], ago(&r["history"]["since"]).map_or(String::new(), |t| format!(", {t}")), mb(&r["history"]["db_bytes"]).map_or(String::new(), |m| format!(", {m}"))));
        row("Streams", format!("{} open, {} at most so far, limit {}", r["streams"]["open"], r["streams"]["peak"], r["streams"]["max"]));
    }
    if r["node"]["ok"] == true {
        row("Node", format!("block {}", r["node"]["block"]));
    }
    for p in r["problems"].as_array().into_iter().flatten() {
        row("Problem", p.as_str().unwrap_or_default().into());
    }
    if r["ok"] == true { Ok(()) } else { std::process::exit(1) }
}

fn is_root() -> bool {
    Command::new("id").arg("-u").output().is_ok_and(|o| o.stdout == b"0\n")
}
/// A command, through sudo when that is needed.
fn root(program: &str, needed: bool) -> Command {
    if !needed || is_root() {
        return Command::new(program);
    }
    let mut c = Command::new("sudo");
    c.arg(program);
    c
}
fn done(program: &str, r: std::io::Result<std::process::ExitStatus>) -> Res {
    match r {
        Ok(s) if s.success() => Ok(()),
        Ok(_) => Err(format!("{program} failed")),
        Err(e) => Err(format!("{program}: {e}")),
    }
}

fn systemctl(verb: &str) -> Res {
    done("systemctl", root("systemctl", true).args([verb, "ark-gateway"]).status())
}

fn logs(args: &[&str]) -> Res {
    let (mut follow, mut lines, mut it) = (false, "50", args.iter());
    while let Some(a) = it.next() {
        match *a {
            "-f" => follow = true,
            "-n" => lines = it.next().filter(|n| n.parse::<u32>().is_ok()).ok_or("-n needs a number")?,
            _ => return Err(format!("unknown option {a}")),
        }
    }
    let groups = Command::new("id").arg("-nG").output().map(|o| String::from_utf8_lossy(&o.stdout).into_owned()).unwrap_or_default();
    let may_read = groups.split_whitespace().any(|g| g == "adm" || g == "systemd-journal");
    let mut c = root("journalctl", !may_read);
    c.args(["-u", "ark-gateway", "-o", "short-iso", "--no-pager", "-n", lines]);
    if follow {
        c.arg("-f");
    }
    done("journalctl", c.status())
}

fn numbers(tag: &str) -> Option<[u32; 3]> {
    let n: Vec<u32> = tag.trim_start_matches(TAG).split('.').map(|p| p.parse().ok()).collect::<Option<_>>()?;
    n.try_into().ok()
}

/// GitHub's own "latest" is the newest of all branches.
async fn newest() -> Res<String> {
    let r = source::client(20).get(format!("https://api.github.com/repos/{REPO}/releases?per_page=50")).send().await.map_err(|e| e.to_string())?;
    let r: Value = r.error_for_status().map_err(|e| e.to_string())?.json().await.map_err(|e| e.to_string())?;
    let tags = r.as_array().into_iter().flatten().filter_map(|r| r["tag_name"].as_str()).filter(|t| t.starts_with(TAG));
    tags.max_by_key(|t| numbers(t)).map(String::from).ok_or_else(|| "there is no release yet".into())
}

/// Runs the installer of that release: the same path as a first install.
async fn install(tag: &str) -> Res {
    if numbers(tag).is_none() {
        return Err(format!("{tag} is not a release like {TAG}0.1.0"));
    }
    let script = source::client(20).get(format!("https://raw.githubusercontent.com/{REPO}/{tag}/install.sh")).send().await.map_err(|e| e.to_string())?;
    let script = script.error_for_status().map_err(|e| e.to_string())?.bytes().await.map_err(|e| e.to_string())?;
    let mut c = root("bash", true).args(["-s", "--", "--version", tag]).stdin(Stdio::piped()).spawn().map_err(|e| e.to_string())?;
    c.stdin.take().ok_or("no stdin")?.write_all(&script).map_err(|e| e.to_string())?;
    done("the installer", c.wait())
}

#[cfg(test)]
mod tests {
    #[test]
    fn releases_compare_by_number() {
        use super::numbers;
        assert!(numbers("core-v0.10.0") > numbers("0.9.9"));
        assert_eq!(numbers("core-v1.2.3"), Some([1, 2, 3]));
        for bad in ["", "v1.2", "core-v1.2.3-rc1", "main", "v1.2.3", "core-v1.2.3/../x"] {
            assert_eq!(numbers(bad), None);
        }
    }

    #[test]
    fn a_report_names_what_is_wrong() {
        use super::*;
        let cfg: Config = toml::from_str("listen='127.0.0.1:1'\napi='x'\ndata='x'\n[webhook]\nlisten='127.0.0.1:2'\nnode='x'").unwrap();
        let up = json!({ "ok": true, "version": VERSION, "block": 100, "source": "webhook", "streams": 1, "streams_max": 100 });
        let on = json!({ "state": "active" });
        let r = describe(&cfg, on.clone(), Some(up.clone()), Ok(100), None);
        assert_eq!((&r["ok"], &r["problems"], &r["recent"]), (&json!(true), &json!([]), &json!([])));
        // down: still a whole report, with nulls
        let r = describe(&cfg, json!({ "state": "inactive" }), None, Err("x".into()), None);
        assert_eq!((&r["ok"], &r["block"]["number"], r["problems"].as_array().unwrap().len()), (&json!(false), &Value::Null, 3));
        // worth a line, but the gateway itself works
        let polled = json!({ "ok": true, "version": "0.0.1", "block": 100, "source": "poll", "streams": 100, "streams_max": 100 });
        let r = describe(&cfg, on, Some(polled), Ok(110), None);
        assert_eq!((&r["ok"], r["problems"].as_array().unwrap().len()), (&json!(true), 4));
    }
}
