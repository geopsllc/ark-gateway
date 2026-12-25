mod abi;
mod cli;
mod config;
mod core;
mod db;
mod hooks;
mod http;
mod ingest;
mod model;
mod source;
mod visitors;

use ingest::{log, App};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let done = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["run"] => run(cli::CONFIG).await,
        ["run", file] => run(file).await,
        _ => cli::run(&args).await,
    };
    if let Err(e) = done {
        eprintln!("ark-gateway: {e}");
        std::process::exit(1);
    }
}

async fn run(path: &str) -> Result<(), String> {
    let cfg = config::Config::load(path)?;
    std::fs::create_dir_all(&cfg.data).map_err(|e| format!("{}: {e}", cfg.data.display()))?;
    let file = cfg.data.join("gateway.db");
    let open = || db::Db::open(&file).map_err(|e| format!("{}: {e}", file.display()));
    let store = open()?;
    let rest = source::Rest::new(&cfg.rest);

    // The chain is known by its genesis block; another one means the testnet was reset. With REST
    // down, the stored chain is taken as is.
    let known = store.meta("genesis").ok().flatten().and_then(|s| Some((s.split_once(' ')?.0.parse().ok()?, s.split_once(' ')?.1.to_string())));
    let genesis: (u64, String) = loop {
        match (rest.genesis().await, &known) {
            (Ok(g), _) => break g,
            (Err(e), Some(k)) => {
                log(e);
                break k.clone();
            }
            (Err(e), None) => {
                log(e);
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    };
    if known.as_ref() != Some(&genesis) {
        store.wipe().and_then(|_| store.set_meta("genesis", &format!("{} {}", genesis.0, genesis.1))).map_err(|e| e.to_string())?;
    }

    let app = Arc::new(App {
        core: Mutex::new(core::Core::new(store, genesis.clone()).map_err(|e| e.to_string())?),
        rpc: source::Rpc::new(&cfg.rpc),
        rest,
        poll_ms: cfg.poll_ms,
        keep_ms: cfg.keep_days * 86_400_000,
        max_db: cfg.max_db_mb << 20,
        names: Default::default(),
    });
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    if let Some(w) = cfg.webhook.clone() {
        hooks::serve(w, cfg.data.join("webhooks.json"), app.clone(), tx.clone()).await?;
    }
    // any of these ending is a bug: stop, so the service manager starts it again
    let live = tokio::spawn(ingest::run(app.clone(), rx));
    let confirm = tokio::spawn(ingest::confirm(app.clone()));
    let fill = tokio::spawn(ingest::backfill(app.clone()));
    let names = tokio::spawn(ingest::directory(app.clone(), genesis.1));

    let web = Arc::new(http::Web::new(app, open()?, visitors::Visitors::new(cfg.max_streams, cfg.visitor_streams)));
    let l = listener(cfg.listen).map_err(|e| format!("{}: {e}", cfg.listen))?;
    log(format!("listening on {}", cfg.listen));
    let server = tokio::spawn(async move { axum::serve(l, http::router(web).into_make_service_with_connect_info::<std::net::SocketAddr>()).await });
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).map_err(|e| e.to_string())?;
    let _keep = tx; // without webhooks the channel must stay open
    tokio::select! {
        _ = live => Err("the live loop stopped".into()),
        _ = confirm => Err("the confirm task stopped".into()),
        _ = fill => Err("the history task stopped".into()),
        _ = names => Err("the directory task stopped".into()),
        r = server => Err(format!("web server stopped: {r:?}")),
        _ = term.recv() => Ok(()),
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}

/// With small send buffers: the kernel's count towards our memory limit too, and would grow to
/// megabytes for every reader that takes its time.
fn listener(at: std::net::SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
    let s = if at.is_ipv4() { tokio::net::TcpSocket::new_v4() } else { tokio::net::TcpSocket::new_v6() }?;
    s.set_reuseaddr(true)?;
    s.set_send_buffer_size(128 << 10)?;
    s.bind(at)?;
    s.listen(1024)
}
