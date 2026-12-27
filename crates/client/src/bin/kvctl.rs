use clap::{Parser, Subcommand};
use client::{Client, bench};

#[derive(Parser)]
#[command(about = "Command-line client for the key-value store")]
struct Cli {
    /// Server address
    #[arg(long, default_value = "http://127.0.0.1:7000")]
    addr: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Print the value of a key
    Get { key: String },
    /// Store a value
    Set { key: String, value: String },
    /// Remove a key
    Delete { key: String },
    /// List keys from START up to (not including) END
    Scan {
        #[arg(default_value = "")]
        start: String,
        end: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    /// Run a load test
    Bench {
        #[arg(long, default_value_t = 200_000)]
        ops: usize,
        #[arg(long, default_value_t = 64)]
        concurrency: usize,
        #[arg(long, default_value_t = 100)]
        value_size: usize,
        #[arg(long, default_value_t = 0.9)]
        read_ratio: f64,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let mut client = Client::connect(cli.addr).await?;

    match cli.cmd {
        Cmd::Get { key } => match client.get(key.as_bytes()).await? {
            Some(value) => println!("{}", String::from_utf8_lossy(&value)),
            None => println!("(not found)"),
        },
        Cmd::Set { key, value } => {
            client.set(key.as_bytes(), value.as_bytes()).await?;
            println!("OK");
        }
        Cmd::Delete { key } => {
            client.delete(key.as_bytes()).await?;
            println!("OK");
        }
        Cmd::Scan { start, end, limit } => {
            let end = end.as_deref().map(str::as_bytes);
            for (k, v) in client.scan(start.as_bytes(), end, limit).await? {
                println!(
                    "{} = {}",
                    String::from_utf8_lossy(&k),
                    String::from_utf8_lossy(&v)
                );
            }
        }
        Cmd::Bench {
            ops,
            concurrency,
            value_size,
            read_ratio,
        } => {
            bench::run(client, ops, concurrency, value_size, read_ratio).await?;
        }
    }
    Ok(())
}
