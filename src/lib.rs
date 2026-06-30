pub mod app;
pub mod kv;
pub mod raft;
pub mod server;

pub mod proto {
    tonic::include_proto!("raft");
}
