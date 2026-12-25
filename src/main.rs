//! galeed-logs: a self-hostable log index for the Galeed family.

mod alarm;
mod backup;
mod chain;
mod config;
mod db;
mod hex;
mod log;
mod rpc;
mod status;
mod upstream;

use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::alarm::Alarms;
use crate::chain::Chain;
use crate::config::Config;
use crate::upstream::Client;

const USAGE: &str = "galeed-logs [--config PATH] [run|check|rules|version]

  run       start the service (default)
  check     validate the config and ask every upstream for its head
  rules     print the collection rules in use
  version   print the version

The config path defaults to ./config.toml, or $GALEED_LOGS_CONFIG when set.";

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_target(false)
        .init();
    if let Err(e) = real_main().await {
        eprintln!("galeed-logs: {e:#}");
        std::process::exit(1);
    }
}

async fn real_main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mut config_path = std::env::var("GALEED_LOGS_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("config.toml"));
    let mut cmd = "run".to_string();
    while let Some(a) = args.next() {
        match a.as_str() {
            "--config" | "-c" => config_path = PathBuf::from(args.next().context("--config needs a path")?),
            "-h" | "--help" | "help" => {
                println!("{USAGE}");
                return Ok(());
            }
            "run" | "check" | "rules" | "version" => cmd = a,
            other => bail!("unknown argument {other}\n\n{USAGE}"),
        }
    }
    if cmd == "version" {
        println!("galeed-logs {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let cfg = Config::load(&config_path)?;
    let rules = config::parse_rules(&cfg.rules_text(&config_path)?)?;
    match cmd.as_str() {
        "rules" => {
            for ch in &cfg.chains {
                let r = config::rules_for(&rules, ch)?;
                println!(
                    "chain {} start block {}",
                    ch.id,
                    r.start_block.map(|b| b.to_string()).unwrap_or_else(|| "-".into())
                );
                for c in &r.contracts {
                    println!("  contract {} {} from {}", c.name, hex::encode(&c.address), c.deploy);
                }
                for e in &r.events {
                    println!("  event    {} {}", hex::encode(&e.topic0), e.signature);
                }
                for k in &r.classes {
                    let by = if k.events.is_empty() {
                        "followed by address".to_string()
                    } else {
                        format!("{} events by signature", k.events.len())
                    };
                    println!("  class    {} ({} code hashes, {by})", k.name, k.code_hashes.len());
                }
                for m in &r.mentions {
                    println!(
                        "  mention  {} {} topic {} names a {} contract, from {}{}{}",
                        m.name,
                        m.signature,
                        m.pos,
                        m.class,
                        m.lookback.map(|l| format!("{l} blocks before its birth, not before ")).unwrap_or_default(),
                        m.since.or(r.start_block).map(|b| b.to_string()).unwrap_or_else(|| "-".into()),
                        if m.prove_balance { ", earlier shown empty by the token balance" } else { "" }
                    );
                }
            }
            Ok(())
        }
        "check" => check(&cfg, &rules).await,
        _ => run(cfg, config_path).await,
    }
}

async fn check(cfg: &Config, rules: &BTreeMap<u64, config::ChainRules>) -> Result<()> {
    let client = Client::new();
    let mut bad = 0;
    for ch in &cfg.chains {
        let r = config::rules_for(rules, ch)?;
        println!(
            "chain {}: {} contracts, {} events, {} classes, {} mentions, start block {}",
            ch.id,
            r.contracts.len(),
            r.events.len(),
            r.classes.len(),
            r.mentions.len(),
            r.start_block.unwrap_or(0)
        );
        for (role, list) in [("upstream", &ch.upstreams), ("archive", &ch.archive), ("forward", &ch.forward)] {
            for u in list {
                let up = upstream::Upstream::new(u.url()?, u.max_blocks());
                let t = Instant::now();
                match client.call(&up, "eth_chainId", serde_json::json!([])).await {
                    Ok(v) if v.as_str().and_then(hex::parse_quantity) == Some(ch.id) => match client.header(&up, "latest").await {
                        Ok(h) => println!("  {role:8} {:40} ok, head {}, {} ms", up.host, h.number, t.elapsed().as_millis()),
                        Err(e) => println!("  {role:8} {:40} chain ok, head unreadable: {e}", up.host),
                    },
                    Ok(v) => {
                        bad += 1;
                        println!("  {role:8} {:40} WRONG CHAIN {v}", up.host);
                    }
                    Err(e) => {
                        bad += 1;
                        println!("  {role:8} {:40} FAILED {e}", up.host);
                    }
                }
            }
        }
    }
    if bad > 0 {
        bail!("{bad} upstream(s) failed");
    }
    println!("config ok");
    Ok(())
}

async fn run(cfg: Config, config_path: PathBuf) -> Result<()> {
    std::fs::create_dir_all(&cfg.data_dir).with_context(|| format!("creating {}", cfg.data_dir.display()))?;
    let db_path = cfg.data_dir.join("galeed-logs.db");
    let store = db::Store::open(&db_path, cfg.readers)?;
    let host = hostname();
    let alarms = Arc::new(Alarms::new(cfg.alarm.clone(), format!("galeed-logs {host}")));
    let client = Client::new();
    let rules = config::parse_rules(&cfg.rules_text(&config_path)?)?;

    let mut chains = BTreeMap::new();
    for ch in &cfg.chains {
        let r = config::rules_for(&rules, ch)?;
        let c = Chain::open(ch, r, store.clone(), client.clone(), alarms.clone()).await?;
        tracing::info!(chain = ch.id, head = c.cov.read().unwrap().head, "chain ready");
        chains.insert(ch.id, c);
    }
    for c in chains.values() {
        tokio::spawn(c.clone().follow());
        tokio::spawn(c.clone().watch_heads());
        tokio::spawn(c.clone().backfill());
        tokio::spawn(c.clone().reconcile());
    }

    let backup = cfg
        .backup
        .clone()
        .map(|b| Arc::new(backup::Backup::new(b, db_path.clone(), cfg.data_dir.clone())));
    if let Some(b) = &backup {
        tokio::spawn(b.clone().schedule(alarms.clone()));
    }

    let app = Arc::new(rpc::App {
        chains: chains.clone(),
        store: store.clone(),
        client: client.clone(),
        tokens: cfg.tokens.clone(),
        started: Instant::now(),
        lag_alarm: cfg.alarm.as_ref().map(|a| a.lag_seconds).unwrap_or(60),
        forward_refused: Default::default(),
        backup,
        names: chain_names(&cfg),
        board: Default::default(),
    });
    tokio::spawn(status::keep(app.clone()));
    tokio::spawn(watchdog(app.clone(), alarms.clone(), cfg.data_dir.clone()));

    let public = tokio::net::TcpListener::bind(&cfg.listen)
        .await
        .with_context(|| format!("binding {}", cfg.listen))?;
    let admin = tokio::net::TcpListener::bind(&cfg.admin_listen)
        .await
        .with_context(|| format!("binding {}", cfg.admin_listen))?;
    tracing::info!(listen = %cfg.listen, admin = %cfg.admin_listen, open = cfg.tokens.is_empty(), "serving");
    tokio::spawn({
        let app = app.clone();
        async move {
            if let Err(e) = axum::serve(admin, rpc::admin_router(app)).await {
                tracing::error!("admin server: {e}");
            }
        }
    });
    tokio::spawn(reload_on_hup(chains.clone(), config_path.clone()));

    axum::serve(public, rpc::public_router(app.clone())).with_graceful_shutdown(shutdown()).await?;
    for c in chains.values() {
        c.stop();
    }
    status::flush(&app).await;
    tracing::info!("stopped");
    Ok(())
}

fn chain_names(cfg: &Config) -> BTreeMap<String, u64> {
    let mut m = BTreeMap::new();
    for ch in &cfg.chains {
        if let Some(n) = config::builtin_name(ch.id) {
            m.insert(n.to_string(), ch.id);
        }
        for n in &ch.names {
            m.insert(n.to_ascii_lowercase(), ch.id);
        }
    }
    m
}

fn hostname() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: buffer is valid for its length.
    let ok = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) } == 0;
    if ok {
        let end = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
        String::from_utf8_lossy(&buf[..end]).into_owned()
    } else {
        "host".into()
    }
}

async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = term => {}
    }
}

/// SIGHUP re-reads the rules: new contracts and events are added and backfilled.
/// Upstream and listener changes take a restart.
async fn reload_on_hup(chains: BTreeMap<u64, Arc<Chain>>, config_path: PathBuf) {
    #[cfg(unix)]
    {
        let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) else {
            return;
        };
        while s.recv().await.is_some() {
            match reload(&chains, &config_path).await {
                Ok(()) => tracing::info!("rules reloaded"),
                Err(e) => tracing::error!("reload failed: {e:#}"),
            }
        }
    }
}

async fn reload(chains: &BTreeMap<u64, Arc<Chain>>, config_path: &Path) -> Result<()> {
    let cfg = Config::load(config_path)?;
    let rules = config::parse_rules(&cfg.rules_text(config_path)?)?;
    for ch in &cfg.chains {
        if let Some(c) = chains.get(&ch.id) {
            let r = config::rules_for(&rules, ch)?;
            *c.rules.write().unwrap() = r;
            c.sync_rules().await?;
            c.reload().await?;
        }
    }
    Ok(())
}

/// Periodic checks that raise alarms.
async fn watchdog(app: Arc<rpc::App>, alarms: Arc<Alarms>, data_dir: PathBuf) {
    let disk_limit = alarms.config().map(|a| a.disk_percent).unwrap_or(80);
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    let mut last_refused = 0u64;
    let mut refused_window = Instant::now();
    loop {
        tick.tick().await;
        for (id, c) in &app.chains {
            let st = c.status.lock().unwrap().clone();
            if let Some(h) = &st.halted {
                alarms.raise(&format!("halt-{id}"), h).await;
            }
            let behind = c.behind_seconds();
            if behind > app.lag_alarm {
                alarms
                    .raise(
                        &format!("lag-{id}"),
                        &format!(
                            "chain {id}: the newest indexed block is {behind} s old; last error: {}",
                            st.last_error.unwrap_or_default()
                        ),
                    )
                    .await;
            }
            if c.main.list.len() < 2 {
                alarms
                    .raise(&format!("single-{id}"), &format!("chain {id} has a single upstream for backfill and following"))
                    .await;
            }
        }
        if let Some(p) = disk_percent(&data_dir) {
            if p >= disk_limit {
                alarms.raise("disk", &format!("disk holding {} is {p}% full", data_dir.display())).await;
            }
        }
        if refused_window.elapsed() > Duration::from_secs(3600) {
            let now = app.forward_refused.load(std::sync::atomic::Ordering::Relaxed);
            if now - last_refused > 100 {
                alarms
                    .raise(
                        "forward",
                        &format!("{} log queries outside the index were refused as too wide in the last hour", now - last_refused),
                    )
                    .await;
            }
            last_refused = now;
            refused_window = Instant::now();
        }
    }
}

fn disk_percent(path: &Path) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let c = CString::new(path.as_os_str().as_bytes()).ok()?;
        let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: c is a valid C string, s is a valid out pointer.
        if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
            return None;
        }
        let total = s.f_blocks as u64 * s.f_frsize as u64;
        let avail = s.f_bavail as u64 * s.f_frsize as u64;
        if total == 0 {
            return None;
        }
        Some(100 - avail * 100 / total)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}
