use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::sync::mpsc;
use tonic::transport::Server;
use tracing::info;

use crate::kv::KvStore;
use crate::proto::{
    kv_server::KvServer as KvGrpcServer, raft_server::RaftServer as RaftGrpcServer,
};
use crate::raft::grpc_transport::GrpcTransport;
use crate::raft::node::{CommittedEntry, RaftEvent, RaftNode};
use crate::raft::PeerTransport;
use crate::server::kv_service::KvGrpcService;
use crate::server::raft_service::RaftGrpcService;
use crate::server::AppEvent;

pub struct App {
    id: String,
    addr: SocketAddr,
    peer_addrs: HashMap<String, String>,
    wal_dir: PathBuf,
}

impl App {
    pub fn new(
        id: String,
        addr: SocketAddr,
        peer_addrs: HashMap<String, String>,
        wal_dir: &Path,
    ) -> Self {
        App {
            id,
            addr,
            peer_addrs,
            wal_dir: wal_dir.to_path_buf(),
        }
    }

    pub async fn run(self) -> anyhow::Result<()> {
        let peer_ids: Vec<String> = self.peer_addrs.keys().cloned().collect();

        let (commit_tx, mut commit_rx) = mpsc::channel::<CommittedEntry>(256);
        let (event_tx, mut event_rx) = mpsc::channel::<AppEvent>(256);

        let wal_path = self.wal_dir.join(format!("{}.wal", self.id));

        let transport: Arc<dyn PeerTransport> =
            Arc::new(GrpcTransport::new(self.peer_addrs.clone()));

        let mut raft_node = RaftNode::new(
            self.id.clone(),
            peer_ids,
            transport,
            Some(&wal_path),
            commit_tx,
        )?;

        let mut kv_store = KvStore::new();

        let grpc_addr = self.addr;
        let grpc_event_tx = event_tx.clone();
        let leader_addr = self.addr.to_string();

        let raft_service = RaftGrpcService::new(grpc_event_tx.clone());
        let kv_service = KvGrpcService::new(grpc_event_tx.clone(), leader_addr);

        let mut server_handle = tokio::spawn(async move {
            info!("gRPC server listening on {}", grpc_addr);
            Server::builder()
                .add_service(RaftGrpcServer::new(raft_service))
                .add_service(KvGrpcServer::new(kv_service))
                .serve(grpc_addr)
                .await
                .map_err(|e| anyhow::anyhow!("gRPC server error: {}", e))
        });

        loop {
            let election_deadline = raft_node.next_election_check();
            let poll_interval = tokio::time::Duration::from_millis(10);

            tokio::select! {
                _deadline = tokio::time::sleep_until(election_deadline) => {
                    raft_node.step(RaftEvent::ElectionTimeout).await?;
                }

                Some(event) = event_rx.recv() => {
                    match event {
                        AppEvent::RequestVote { request, reply_tx } => {
                            raft_node.step(RaftEvent::RequestVote { request, reply_tx }).await?;
                        }
                        AppEvent::AppendEntries { request, reply_tx } => {
                            raft_node.step(RaftEvent::AppendEntries { request, reply_tx }).await?;
                        }
                        AppEvent::Propose { command, reply_tx } => {
                            raft_node.step(RaftEvent::Propose { command, reply_tx }).await?;
                        }
                    }
                }

                Some(committed) = commit_rx.recv() => {
                    if let Err(e) = kv_store.apply(&committed.command) {
                        tracing::error!("Failed to apply committed entry: {}", e);
                    }
                }

                result = &mut server_handle => {
                    result??;
                    break;
                }

                _ = tokio::signal::ctrl_c() => {
                    info!("Shutting down...");
                    break;
                }

                _ = tokio::time::sleep(poll_interval) => {
                    raft_node.poll_events().await?;
                }
            }

            if raft_node.is_leader() {
                raft_node.send_heartbeats_on_leader().await?;
            }
            raft_node.poll_events().await?;
        }

        Ok(())
    }
}
