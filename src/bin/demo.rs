use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use distributed_kv::kv::KvStore;
use distributed_kv::raft::node::{CommittedEntry, RaftEvent, RaftNode};
use distributed_kv::raft::sim_transport::SimulatedTransport;
use distributed_kv::raft::PeerTransport;
use distributed_kv::server::AppEvent;
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "distributed_kv=info".into()),
        )
        .init();

    println!("=== Distributed KV Store Demo ===\n");

    // Build a 3-node cluster with simulated in-memory transport
    let ids = ["node-a", "node-b", "node-c"];
    let peer_ids: Vec<String> = ids.iter().map(|s| s.to_string()).collect();

    // Create event channels for each node
    let mut event_txs: HashMap<String, mpsc::Sender<AppEvent>> = HashMap::new();
    let mut event_rxs: HashMap<String, mpsc::Receiver<AppEvent>> = HashMap::new();
    for id in &ids {
        let (tx, rx) = mpsc::channel::<AppEvent>(256);
        event_txs.insert(id.to_string(), tx);
        event_rxs.insert(id.to_string(), rx);
    }

    // Create nodes
    let mut nodes: HashMap<String, RaftNode> = HashMap::new();
    let mut commit_rxs: HashMap<String, mpsc::Receiver<CommittedEntry>> = HashMap::new();

    for id in &ids {
        let (commit_tx, commit_rx) = mpsc::channel::<CommittedEntry>(256);

        let mut peer_txs = HashMap::new();
        for (pid, tx) in &event_txs {
            if pid != id {
                peer_txs.insert(pid.clone(), tx.clone());
            }
        }

        let transport: Arc<dyn PeerTransport> = Arc::new(SimulatedTransport::new(peer_txs));

        let my_peers: Vec<String> = peer_ids
            .iter()
            .filter(|p| p.as_str() != *id)
            .cloned()
            .collect();

        nodes.insert(
            id.to_string(),
            RaftNode::new(id.to_string(), my_peers, transport, None, commit_tx).unwrap(),
        );
        commit_rxs.insert(id.to_string(), commit_rx);
    }

    let mut stores: HashMap<String, KvStore> = ids
        .iter()
        .map(|id| (id.to_string(), KvStore::new()))
        .collect();

    // Helper: run the cluster for a number of ticks, processing messages between nodes
    async fn tick_cluster(
        nodes: &mut HashMap<String, RaftNode>,
        event_rxs: &mut HashMap<String, mpsc::Receiver<AppEvent>>,
        stores: &mut HashMap<String, KvStore>,
        commit_rxs: &mut HashMap<String, mpsc::Receiver<CommittedEntry>>,
        rounds: usize,
    ) {
        for _ in 0..rounds {
            tokio::time::sleep(Duration::from_millis(1)).await;

            // Process incoming RPCs
            for id in nodes.keys().cloned().collect::<Vec<_>>() {
                let rx = event_rxs.get_mut(&id).unwrap();
                while let Ok(event) = rx.try_recv() {
                    let node = nodes.get_mut(&id).unwrap();
                    match event {
                        AppEvent::RequestVote { request, reply_tx } => {
                            node.step(RaftEvent::RequestVote { request, reply_tx })
                                .await
                                .unwrap();
                        }
                        AppEvent::AppendEntries { request, reply_tx } => {
                            node.step(RaftEvent::AppendEntries { request, reply_tx })
                                .await
                                .unwrap();
                        }
                        AppEvent::Propose { .. } => {}
                    }
                }
            }

            // Poll pending events and send heartbeats
            for id in nodes.keys().cloned().collect::<Vec<_>>() {
                let node = nodes.get_mut(&id).unwrap();
                node.poll_events().await.unwrap();
                if node.is_leader() {
                    node.send_heartbeats_on_leader().await.unwrap();
                }
            }

            // Apply commits
            for id in nodes.keys().cloned().collect::<Vec<_>>() {
                let rx = commit_rxs.get_mut(&id).unwrap();
                let store = stores.get_mut(&id).unwrap();
                while let Ok(committed) = rx.try_recv() {
                    store.apply(&committed.command).unwrap();
                }
            }
        }
    }

    // Phase 1: Leader election
    println!("1. Starting leader election...");
    for id in ["node-a", "node-b"] {
        nodes.get_mut(id).unwrap().step(RaftEvent::ElectionTimeout).await.unwrap();
        tick_cluster(
            &mut nodes,
            &mut event_rxs,
            &mut stores,
            &mut commit_rxs,
            10,
        )
        .await;
    }
    tick_cluster(&mut nodes, &mut event_rxs, &mut stores, &mut commit_rxs, 30).await;

    let leader = nodes
        .iter()
        .find(|(_, n)| n.is_leader())
        .map(|(id, _)| id.clone());

    match &leader {
        Some(id) => println!("   Leader elected: {}\n", id),
        None => {
            println!("   No leader elected - trying again...\n");
            // Try harder
            for id in ["node-a", "node-b"] {
                nodes.get_mut(id).unwrap().step(RaftEvent::ElectionTimeout).await.unwrap();
            }
            tick_cluster(&mut nodes, &mut event_rxs, &mut stores, &mut commit_rxs, 30).await;
        }
    }

    let leader = nodes.iter().find(|(_, n)| n.is_leader()).map(|(id, _)| id.clone());
    let leader = leader.expect("No leader was elected");
    println!("   Leader: {}\n", leader);

    println!("   Cluster state:");
    for id in &ids {
        let n = &nodes[*id];
        print!(
            "   {}: term={}, log_len={}, leader={}",
            id,
            n.term(),
            n.log.last_index(),
            if n.is_leader() { "yes" } else { "no" }
        );
        if let Some(v) = stores[*id].get("hello") {
            println!(" | hello={}", v);
        } else {
            println!();
        }
    }
    println!();

    // Phase 2: Propose some KV operations
    println!("2. Proposing KV operations...");
    let ops = vec![
        serde_json::json!({"op": "put", "key": "hello", "value": "world"}),
        serde_json::json!({"op": "put", "key": "raft", "value": "consensus"}),
        serde_json::json!({"op": "put", "key": "rust", "value": "async"}),
    ];

    for op in &ops {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let leader_node = nodes.get_mut(&leader).unwrap();
        leader_node
            .step(RaftEvent::Propose {
                command: op.to_string().into_bytes(),
                reply_tx,
            })
            .await
            .unwrap();

        // Let replication happen
        tick_cluster(&mut nodes, &mut event_rxs, &mut stores, &mut commit_rxs, 20).await;

        match reply_rx.await {
            Ok(Ok(())) => println!("   {}: committed", op),
            Ok(Err(e)) => println!("   {}: FAILED ({})", op, e),
            Err(_) => println!("   {}: no response", op),
        }
    }
    println!();

    // Phase 3: Show final state
    println!("3. Final cluster state:");
    for id in &ids {
        let n = &nodes[*id];
        let store = &stores[*id];
        println!("   {}: term={} commit_idx={}", id, n.term(), n.commit_index());
        for key in &["hello", "raft", "rust"] {
            if let Some(v) = store.get(key) {
                println!("      {} = {}", key, v);
            }
        }
    }

    println!("\n=== Demo complete ===");
    Ok(())
}
