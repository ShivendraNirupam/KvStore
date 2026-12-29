use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, ValueEnum};
use storage::{DurableEngine, SyncPolicy};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(about = "Key-value store server")]
struct Args {
    /// Address to listen on
    #[arg(long, default_value = "127.0.0.1:7000")]
    addr: SocketAddr,
    /// Directory for the server's data files
    #[arg(long, default_value = "data")]
    data_dir: PathBuf,
    /// When to force writes to disk
    #[arg(long, value_enum, default_value_t = SyncMode::Always)]
    sync: SyncMode,
}

#[derive(Clone, Copy, ValueEnum)]
enum SyncMode {
    /// fsync every write before acknowledging it
    Always,
    /// let the OS decide when to write to disk
    Never,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();

    std::fs::create_dir_all(&args.data_dir)?;
    let path = args.data_dir.join("wal.log");
    let sync = match args.sync {
        SyncMode::Always => SyncPolicy::Always,
        SyncMode::Never => SyncPolicy::Never,
    };
    let (engine, recovery) = DurableEngine::open(&path, sync)?;
    tracing::info!(
        path = %path.display(),
        records = recovery.records,
        discarded_bytes = recovery.discarded_bytes,
        "recovered write-ahead log"
    );

    let listener = tokio::net::TcpListener::bind(args.addr).await?;
    tracing::info!(addr = %listener.local_addr()?, "listening");

    server::serve(listener, engine, async {
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("shutting down");
    })
    .await?;
    Ok(())
}
