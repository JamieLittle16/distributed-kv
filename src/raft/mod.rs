use async_trait::async_trait;

pub mod grpc_transport;
pub mod log;
pub mod node;
pub mod rpc;
pub mod sim_transport;
pub mod transport;

pub use log::Log;
pub use node::*;
pub use rpc::*;
pub use transport::PeerTransport;

#[async_trait]
pub trait RaftClient: Send + Sync {
    async fn request_vote(
        &mut self,
        req: RequestVoteRequest,
    ) -> anyhow::Result<RequestVoteResponse>;
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest,
    ) -> anyhow::Result<AppendEntriesResponse>;
    async fn install_snapshot(
        &mut self,
        req: InstallSnapshotRequest,
    ) -> anyhow::Result<InstallSnapshotResponse>;
}
