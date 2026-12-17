//! Multiplex public exchange WebSockets locally over HTTP/WS/UDS and record daily zstd archives.
//! Usage: `tickflume serve --config tickflume.toml`.
use clap::{Parser, Subcommand};
use std::{net::SocketAddr, path::PathBuf, time::Duration};
use tickflume::{
    config::{validate_config, TickflumeConfig},
    recorder::DailyZstdRecorder,
    server,
    state::HubState,
    venues,
    ws_manager::{Record, VenueWsRunner, WindowLimiter},
};
use tokio::sync::{mpsc, watch};

#[derive(Parser)]
#[command(
    name = "tickflume",
    about = "Local market-data WebSocket multiplexer, cache, and daily zstd recorder"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Run the market-data collector, local servers, and daily zstd recorder
    Serve {
        /// Path to the TOML or JSON configuration file
        #[arg(long)]
        config: PathBuf,
        /// Loopback HTTP listen address for snapshots, stats, and /v1/budget
        #[arg(long, default_value = "127.0.0.1:18791")]
        http: SocketAddr,
        /// Loopback WebSocket listen address for /stream fanout
        #[arg(long, default_value = "127.0.0.1:18792")]
        stream_ws: SocketAddr,
        /// Optional Unix domain socket path for newline-delimited JSON streaming
        #[arg(long, alias = "uds-path")]
        uds: Option<PathBuf>,
        /// Override the root directory for daily zstd recordings
        #[arg(long)]
        rec_root: Option<PathBuf>,
        /// Optional read-only Hyperliquid user address for account state subscriptions
        #[arg(long)]
        user: Option<String>,
        /// Number of Tokio runtime worker threads (defaults to TICKFLUME_WORKERS or 4)
        #[arg(long)]
        workers: Option<usize>,
    },
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let Command::Serve {
        config,
        http,
        stream_ws,
        uds,
        rec_root,
        user,
        workers,
    } = cli.command;

    // Default to 4 Tokio worker threads to avoid excess futex contention on high-core hosts
    // while keeping I/O-bound WebSocket fanout low-latency (override via TICKFLUME_WORKERS or --workers).
    let worker_threads = workers
        .or_else(|| {
            std::env::var("TICKFLUME_WORKERS")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
        })
        .unwrap_or(4)
        .max(1);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(4)
        .enable_all()
        .build()?;

    rt.block_on(run_serve(config, http, stream_ws, uds, rec_root, user))
}

async fn run_serve(
    config: PathBuf,
    http: SocketAddr,
    stream_ws: SocketAddr,
    uds: Option<PathBuf>,
    rec_root: Option<PathBuf>,
    user: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let data = std::fs::read_to_string(&config)?;
    let mut cfg: TickflumeConfig = if config.extension().is_some_and(|s| s == "json") {
        serde_json::from_str(&data)?
    } else {
        toml::from_str(&data)?
    };
    if let Some(root) = rec_root {
        cfg.rec_root = root;
    }
    if user.is_some() {
        cfg.user = user;
    }
    validate_config(&cfg)?;
    let sessions = venues::sessions(&cfg).await?;
    let s = HubState::new(cfg.user, cfg.hl_info_url);
    let (tx, mut rx) = mpsc::channel::<Record>(8192);
    let (stop, stop_rx) = watch::channel(false);
    let mut tasks = tokio::task::JoinSet::new();
    let state = s.clone();
    tasks.spawn(async move {
        server::serve_http(http, state)
            .await
            .map_err(|e| e.to_string())
    });
    let state = s.clone();
    tasks.spawn(async move {
        server::serve_stream(stream_ws, state)
            .await
            .map_err(|e| e.to_string())
    });
    if let Some(path) = uds {
        let state = s.clone();
        tasks.spawn(async move {
            server::serve_uds(&path, state)
                .await
                .map_err(|e| e.to_string())
        });
    }
    let connections = WindowLimiter::new(30);
    let sends = WindowLimiter::new(1800);
    // Remaining subscription headroom for dynamic new-listing subscriptions and the initial
    // set of statically configured (channel, coin) pairs.
    let hl_static: usize = sessions
        .iter()
        .filter(|s| s.venue == "hyperliquid")
        .map(|s| s.subscriptions.len())
        .sum();
    let headroom = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(
        cfg.hl.max_subscriptions.saturating_sub(hl_static),
    ));
    let subscribed: std::sync::Arc<std::sync::Mutex<std::collections::BTreeSet<(String, String)>>> =
        std::sync::Arc::new(std::sync::Mutex::new(Default::default()));
    {
        let mut g = subscribed.lock().unwrap();
        for s in sessions.iter().filter(|s| s.venue == "hyperliquid") {
            for sub in &s.subscriptions {
                if let (Some(t), Some(c)) = (
                    sub["subscription"]["type"].as_str(),
                    sub["subscription"]["coin"].as_str(),
                ) {
                    g.insert((t.to_string(), c.to_string()));
                }
            }
        }
    }
    for config in sessions {
        let runner = VenueWsRunner {
            config,
            state: s.clone(),
            records: tx.clone(),
            connections: connections.clone(),
            sends: sends.clone(),
            dynamic: std::sync::Arc::new(std::sync::Mutex::new(Default::default())),
            subscribed: subscribed.clone(),
            headroom: headroom.clone(),
        };
        let stop = stop_rx.clone();
        tasks.spawn(async move { runner.run(stop).await });
    }
    drop(tx);
    let handle = tokio::runtime::Handle::current();
    let mut writer = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut rec = DailyZstdRecorder::new(cfg.rec_root);
        let mut flushed = std::time::Instant::now();
        let mut batch = Vec::with_capacity(256);
        loop {
            let wait = Duration::from_secs(5).saturating_sub(flushed.elapsed());
            let got = handle.block_on(tokio::time::timeout(wait, rx.recv_many(&mut batch, 256)));
            match got {
                Ok(0) => {
                    rec.flush_frame()?;
                    return Ok(());
                }
                Ok(_) => {
                    for r in batch.drain(..) {
                        if let Some(ref raw_json) = r.raw_json {
                            rec.write_raw_json(&r.venue, r.ts, r.kind, raw_json.as_str())?;
                        } else {
                            rec.write_record(&r.venue, r.ts, r.kind, &r.raw)?;
                        }
                    }
                }
                Err(_) => {
                    rec.flush_frame()?;
                    flushed = std::time::Instant::now();
                }
            }
            if flushed.elapsed().as_secs() >= 5 {
                rec.flush_frame()?;
                flushed = std::time::Instant::now();
            }
        }
    });
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        r = tokio::signal::ctrl_c() => { r?; },
        _ = term.recv() => {},
        r = tasks.join_next() => {
            stop.send_replace(true);
            tasks.abort_all();
            writer.await??;
            return Err(format!("tickflume task stopped: {r:?}").into());
        },
        r = &mut writer => {
            stop.send_replace(true);
            tasks.abort_all();
            r??;
            return Err("recorder stopped".into());
        },
    }
    stop.send_replace(true);
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    writer.await??;
    Ok(())
}
