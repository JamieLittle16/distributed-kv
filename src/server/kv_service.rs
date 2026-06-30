use crate::proto::kv_server::Kv as KvService;
use crate::proto::{
    DeleteRequest, DeleteResponse, GetRequest, GetResponse, PutRequest, PutResponse,
};
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use super::AppEvent;

pub struct KvGrpcService {
    event_tx: mpsc::Sender<AppEvent>,
    leader_addr: String,
}

impl KvGrpcService {
    pub fn new(event_tx: mpsc::Sender<AppEvent>, leader_addr: String) -> Self {
        KvGrpcService {
            event_tx,
            leader_addr,
        }
    }
}

#[tonic::async_trait]
impl KvService for KvGrpcService {
    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let req = request.into_inner();
        let (reply_tx, reply_rx) = oneshot::channel();

        // Serialize command as JSON: {"op":"put","key":"...","value":"..."}
        let command = serde_json::json!({
            "op": "put",
            "key": req.key,
            "value": String::from_utf8_lossy(&req.value),
        });

        self.event_tx
            .send(AppEvent::Propose {
                command: command.to_string().into_bytes(),
                reply_tx,
            })
            .await
            .map_err(|_| Status::internal("raft node not running"))?;

        match reply_rx.await {
            Ok(Ok(())) => Ok(Response::new(PutResponse {
                success: true,
                error: String::new(),
                leader_addr: String::new(),
            })),
            Ok(Err(e)) => Ok(Response::new(PutResponse {
                success: false,
                error: e.to_string(),
                leader_addr: self.leader_addr.clone(),
            })),
            Err(_) => Err(Status::internal("raft node not running")),
        }
    }

    async fn get(&self, _request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        // Gets are currently not routed through Raft (read-your-writes not guaranteed)
        Err(Status::unimplemented(
            "Use the leader for consistent reads",
        ))
    }

    async fn delete(
        &self,
        _request: Request<DeleteRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        Err(Status::unimplemented("delete"))
    }
}
