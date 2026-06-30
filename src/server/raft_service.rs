use crate::raft::{AppendEntriesRequest, RequestVoteRequest};
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use crate::proto::raft_server::Raft as RaftService;
use crate::proto::{
    AppendEntriesRequest as ProtoAEReq, AppendEntriesResponse as ProtoAEResp,
    RequestVoteRequest as ProtoRVReq, RequestVoteResponse as ProtoRVResp,
};

use super::AppEvent;

pub struct RaftGrpcService {
    event_tx: mpsc::Sender<AppEvent>,
}

impl RaftGrpcService {
    pub fn new(event_tx: mpsc::Sender<AppEvent>) -> Self {
        RaftGrpcService { event_tx }
    }
}

#[tonic::async_trait]
impl RaftService for RaftGrpcService {
    async fn request_vote(
        &self,
        request: Request<ProtoRVReq>,
    ) -> Result<Response<ProtoRVResp>, Status> {
        let req = request.into_inner();
        let (reply_tx, reply_rx) = oneshot::channel();

        let msg = AppEvent::RequestVote {
            request: RequestVoteRequest {
                term: req.term,
                candidate_id: req.candidate_id,
                last_log_index: req.last_log_index,
                last_log_term: req.last_log_term,
            },
            reply_tx,
        };

        self.event_tx
            .send(msg)
            .await
            .map_err(|_| Status::internal("raft node not running"))?;

        let reply = reply_rx
            .await
            .map_err(|_| Status::internal("raft node not running"))?;

        Ok(Response::new(ProtoRVResp {
            term: reply.term,
            vote_granted: reply.vote_granted,
        }))
    }

    async fn append_entries(
        &self,
        request: Request<ProtoAEReq>,
    ) -> Result<Response<ProtoAEResp>, Status> {
        let req = request.into_inner();
        let (reply_tx, reply_rx) = oneshot::channel();

        let entries: Vec<crate::raft::LogEntry> = req
            .entries
            .into_iter()
            .map(|e| crate::raft::LogEntry {
                term: e.term,
                index: e.index,
                command: e.command,
            })
            .collect();

        let msg = AppEvent::AppendEntries {
            request: AppendEntriesRequest {
                term: req.term,
                leader_id: req.leader_id,
                prev_log_index: req.prev_log_index,
                prev_log_term: req.prev_log_term,
                entries,
                leader_commit: req.leader_commit,
            },
            reply_tx,
        };

        self.event_tx
            .send(msg)
            .await
            .map_err(|_| Status::internal("raft node not running"))?;

        let reply = reply_rx
            .await
            .map_err(|_| Status::internal("raft node not running"))?;

        Ok(Response::new(ProtoAEResp {
            term: reply.term,
            success: reply.success,
            last_log_index: reply.last_log_index,
        }))
    }

    async fn install_snapshot(
        &self,
        _request: Request<tonic::Streaming<crate::proto::InstallSnapshotChunk>>,
    ) -> Result<Response<crate::proto::InstallSnapshotResponse>, Status> {
        Err(Status::unimplemented("install_snapshot"))
    }
}
