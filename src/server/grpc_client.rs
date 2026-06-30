use crate::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
    InstallSnapshotResponse, RaftClient, RequestVoteRequest, RequestVoteResponse,
};
use async_trait::async_trait;

use crate::proto::raft_client::RaftClient as GrpcRaftClient;
use crate::proto::{
    AppendEntriesRequest as ProtoAEReq,
    LogEntry as ProtoLogEntry, RequestVoteRequest as ProtoRVReq,
};
use tonic::transport::Channel;

pub struct RemoteRaftClient {
    client: GrpcRaftClient<Channel>,
}

impl RemoteRaftClient {
    pub async fn connect(addr: &str) -> anyhow::Result<Self> {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", addr))?
            .connect()
            .await?;
        Ok(RemoteRaftClient {
            client: GrpcRaftClient::new(channel),
        })
    }
}

#[async_trait]
impl RaftClient for RemoteRaftClient {
    async fn request_vote(
        &mut self,
        req: RequestVoteRequest,
    ) -> anyhow::Result<RequestVoteResponse> {
        let proto_req = ProtoRVReq {
            term: req.term,
            candidate_id: req.candidate_id,
            last_log_index: req.last_log_index,
            last_log_term: req.last_log_term,
        };
        let resp = self.client.request_vote(proto_req).await?.into_inner();
        Ok(RequestVoteResponse {
            term: resp.term,
            vote_granted: resp.vote_granted,
        })
    }

    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest,
    ) -> anyhow::Result<AppendEntriesResponse> {
        let entries = req
            .entries
            .into_iter()
            .map(|e| ProtoLogEntry {
                term: e.term,
                index: e.index,
                command: e.command,
            })
            .collect();

        let proto_req = ProtoAEReq {
            term: req.term,
            leader_id: req.leader_id,
            prev_log_index: req.prev_log_index,
            prev_log_term: req.prev_log_term,
            entries,
            leader_commit: req.leader_commit,
        };
        let resp = self.client.append_entries(proto_req).await?.into_inner();
        Ok(AppendEntriesResponse {
            term: resp.term,
            success: resp.success,
            last_log_index: resp.last_log_index,
        })
    }

    async fn install_snapshot(
        &mut self,
        _req: InstallSnapshotRequest,
    ) -> anyhow::Result<InstallSnapshotResponse> {
        anyhow::bail!("install_snapshot not implemented")
    }
}
