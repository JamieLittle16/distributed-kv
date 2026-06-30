use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;

use super::rpc::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
    InstallSnapshotResponse, RequestVoteRequest, RequestVoteResponse,
};
use super::transport::PeerTransport;
use crate::server::AppEvent;

type NodeTx = mpsc::Sender<AppEvent>;

#[derive(Clone)]
pub struct SimulatedTransport {
    peer_txs: Arc<HashMap<String, NodeTx>>,
}

impl SimulatedTransport {
    pub fn new(peer_txs: HashMap<String, NodeTx>) -> Self {
        SimulatedTransport {
            peer_txs: Arc::new(peer_txs),
        }
    }
}

#[async_trait]
impl PeerTransport for SimulatedTransport {
    async fn send_request_vote(
        &self,
        peer_id: &str,
        req: RequestVoteRequest,
    ) -> anyhow::Result<RequestVoteResponse> {
        let tx = self
            .peer_txs
            .get(peer_id)
            .ok_or_else(|| anyhow::anyhow!("unknown peer: {}", peer_id))?;

        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        tx.send(AppEvent::RequestVote {
            request: req,
            reply_tx,
        })
        .await
        .map_err(|_| anyhow::anyhow!("peer {} offline", peer_id))?;

        reply_rx
            .await
            .map_err(|_| anyhow::anyhow!("peer {} did not respond", peer_id))
    }

    async fn send_append_entries(
        &self,
        peer_id: &str,
        req: AppendEntriesRequest,
    ) -> anyhow::Result<AppendEntriesResponse> {
        let tx = self
            .peer_txs
            .get(peer_id)
            .ok_or_else(|| anyhow::anyhow!("unknown peer: {}", peer_id))?;

        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        tx.send(AppEvent::AppendEntries {
            request: req,
            reply_tx,
        })
        .await
        .map_err(|_| anyhow::anyhow!("peer {} offline", peer_id))?;

        reply_rx
            .await
            .map_err(|_| anyhow::anyhow!("peer {} did not respond", peer_id))
    }

    async fn send_install_snapshot(
        &self,
        peer_id: &str,
        _req: InstallSnapshotRequest,
    ) -> anyhow::Result<InstallSnapshotResponse> {
        anyhow::bail!(
            "install_snapshot not implemented for peer {}",
            peer_id
        )
    }
}
