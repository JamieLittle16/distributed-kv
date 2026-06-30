use tokio::sync::oneshot;

use crate::raft::{
    AppendEntriesRequest, AppendEntriesResponse, RequestVoteRequest, RequestVoteResponse,
};

pub mod grpc_client;
pub mod kv_service;
pub mod raft_service;

pub enum AppEvent {
    RequestVote {
        request: RequestVoteRequest,
        reply_tx: oneshot::Sender<RequestVoteResponse>,
    },
    AppendEntries {
        request: AppendEntriesRequest,
        reply_tx: oneshot::Sender<AppendEntriesResponse>,
    },
    Propose {
        command: Vec<u8>,
        reply_tx: oneshot::Sender<anyhow::Result<()>>,
    },
}
