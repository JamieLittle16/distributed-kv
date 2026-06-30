use std::collections::HashMap;

use async_trait::async_trait;

use super::rpc::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
    InstallSnapshotResponse, RequestVoteRequest, RequestVoteResponse,
};
use super::transport::PeerTransport;
use crate::raft::RaftClient;

pub struct GrpcTransport {
    peer_addrs: HashMap<String, String>,
}

impl GrpcTransport {
    pub fn new(peer_addrs: HashMap<String, String>) -> Self {
        GrpcTransport { peer_addrs }
    }
}

#[async_trait]
impl PeerTransport for GrpcTransport {
    async fn send_request_vote(
        &self,
        peer_id: &str,
        req: RequestVoteRequest,
    ) -> anyhow::Result<RequestVoteResponse> {
        let addr = self
            .peer_addrs
            .get(peer_id)
            .ok_or_else(|| anyhow::anyhow!("unknown peer: {}", peer_id))?;
        let mut client = crate::server::grpc_client::RemoteRaftClient::connect(addr).await?;
        client.request_vote(req).await
    }

    async fn send_append_entries(
        &self,
        peer_id: &str,
        req: AppendEntriesRequest,
    ) -> anyhow::Result<AppendEntriesResponse> {
        let addr = self
            .peer_addrs
            .get(peer_id)
            .ok_or_else(|| anyhow::anyhow!("unknown peer: {}", peer_id))?;
        let mut client = crate::server::grpc_client::RemoteRaftClient::connect(addr).await?;
        client.append_entries(req).await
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
