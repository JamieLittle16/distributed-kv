use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use distributed_kv::app::App;

#[derive(Parser, Debug)]
#[command(name = "distributed-kv")]
struct Cli {
    #[arg(short, long, default_value = "node-1")]
    id: String,

    #[arg(short, long, default_value = "127.0.0.1:50051")]
    addr: SocketAddr,

    #[arg(short, long, value_delimiter = ',')]
    peers: Vec<String>,

    #[arg(short, long, default_value = "/tmp/distributed-kv")]
    wal_dir: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "distributed_kv=info".into()),
        )
        .init();

    let cli = Cli::parse();

    let mut peer_addrs = HashMap::new();
    for peer in &cli.peers {
        if let Some((id, addr)) = peer.split_once('=') {
            peer_addrs.insert(id.to_string(), addr.to_string());
        }
    }

    let app = App::new(cli.id, cli.addr, peer_addrs, &cli.wal_dir);
    app.run().await
}
