use std::collections::HashMap;
use std::sync::Arc;

use distributed_kv::kv::KvStore;
use distributed_kv::raft::node::{CommittedEntry, RaftEvent, RaftNode};
use distributed_kv::raft::sim_transport::SimulatedTransport;
use distributed_kv::raft::PeerTransport;
use distributed_kv::server::AppEvent;
use tokio::sync::mpsc;

struct TestNode {
    node: RaftNode,
    event_rx: mpsc::Receiver<AppEvent>,
    commit_rx: mpsc::Receiver<CommittedEntry>,
}

struct TestCluster {
    nodes: HashMap<String, TestNode>,
}

impl TestCluster {
    async fn new(ids: &[&str]) -> Self {
        let mut all_event_txs: HashMap<String, mpsc::Sender<AppEvent>> = HashMap::new();
        let mut all_event_rxs: HashMap<String, mpsc::Receiver<AppEvent>> = HashMap::new();

        for id in ids {
            let (tx, rx) = mpsc::channel::<AppEvent>(256);
            all_event_txs.insert(id.to_string(), tx);
            all_event_rxs.insert(id.to_string(), rx);
        }

        let peer_ids: Vec<String> = ids.iter().map(|s| s.to_string()).collect();

        let mut nodes = HashMap::new();

        for id in ids {
            let (commit_tx, commit_rx) = mpsc::channel::<CommittedEntry>(256);

            let mut peer_txs = HashMap::new();
            for (pid, tx) in &all_event_txs {
                if pid != id {
                    peer_txs.insert(pid.clone(), tx.clone());
                }
            }

            let transport: Arc<dyn PeerTransport> =
                Arc::new(SimulatedTransport::new(peer_txs));

            let my_peer_ids: Vec<String> =
                peer_ids.iter().filter(|p| p.as_str() != *id).cloned().collect();

            let node = RaftNode::new(
                id.to_string(),
                my_peer_ids,
                transport,
                None,
                commit_tx,
            )
            .unwrap();

            let _event_tx = all_event_txs.remove(*id).unwrap();
            let event_rx = all_event_rxs.remove(*id).unwrap();

            nodes.insert(
                id.to_string(),
                TestNode {
                    node,
                    event_rx,
                    commit_rx,
                },
            );
        }

        TestCluster { nodes }
    }

    async fn process_incoming(&mut self) {
        let ids: Vec<String> = self.nodes.keys().cloned().collect();
        for _round in 0..20 {
            tokio::time::sleep(tokio::time::Duration::from_millis(1)).await;
            for id in &ids {
                let n = self.nodes.get_mut(id).unwrap();
                while let Ok(event) = n.event_rx.try_recv() {
                    match event {
                        AppEvent::RequestVote { request, reply_tx } => {
                            n.node
                                .step(RaftEvent::RequestVote { request, reply_tx })
                                .await
                                .unwrap();
                        }
                        AppEvent::AppendEntries { request, reply_tx } => {
                            n.node
                                .step(RaftEvent::AppendEntries { request, reply_tx })
                                .await
                                .unwrap();
                        }
                        AppEvent::Propose { .. } => {}
                    }
                }
            }
            // Poll pending operations on all nodes
            for id in &ids {
                let n = self.nodes.get_mut(id).unwrap();
                n.node.poll_events().await.unwrap();
                if n.node.is_leader() {
                    n.node.send_heartbeats_on_leader().await.unwrap();
                }
            }
        }
    }

    async fn step_node(&mut self, id: &str, event: RaftEvent) -> anyhow::Result<()> {
        let node = self.nodes.get_mut(id).unwrap();
        node.node.step(event).await
    }

    fn leader(&self) -> Option<String> {
        for (id, node) in &self.nodes {
            if node.node.is_leader() {
                return Some(id.clone());
            }
        }
        None
    }

    async fn drain_commits(&mut self, id: &str) -> Vec<CommittedEntry> {
        let mut entries = Vec::new();
        if let Some(node) = self.nodes.get_mut(id) {
            while let Ok(entry) = node.commit_rx.try_recv() {
                entries.push(entry);
            }
        }
        entries
    }
}

#[tokio::test]
async fn test_leader_election_succeeds_with_majority() {
    let mut cluster = TestCluster::new(&["a", "b", "c"]).await;

    // Trigger election on 'a' (non-blocking - just starts the process)
    cluster
        .step_node("a", RaftEvent::ElectionTimeout)
        .await
        .unwrap();

    // Process vote requests on peers and vote results on 'a'
    for _ in 0..5 {
        cluster.process_incoming().await;
    }

    // Should have a leader
    assert!(
        cluster.leader().is_some(),
        "Should have elected a leader with 3 nodes"
    );
}

#[tokio::test]
async fn test_term_increments_on_election() {
    let mut cluster = TestCluster::new(&["a", "b", "c"]).await;

    let initial_term = cluster.nodes["a"].node.term();

    cluster
        .step_node("a", RaftEvent::ElectionTimeout)
        .await
        .unwrap();
    for _ in 0..5 {
        cluster.process_incoming().await;
    }

    assert!(
        cluster.nodes["a"].node.term() > initial_term,
        "Term should increment after election"
    );
}

#[tokio::test]
async fn test_only_one_leader_per_term() {
    let mut cluster = TestCluster::new(&["a", "b", "c"]).await;

    // Trigger elections on both 'a' and 'b'
    cluster
        .step_node("a", RaftEvent::ElectionTimeout)
        .await
        .unwrap();
    cluster
        .step_node("b", RaftEvent::ElectionTimeout)
        .await
        .unwrap();

    for _ in 0..10 {
        cluster.process_incoming().await;
    }

    let leader_count = cluster
        .nodes
        .values()
        .filter(|n| n.node.is_leader())
        .count();
    assert!(leader_count <= 1, "At most 1 leader: found {}", leader_count);
}

#[tokio::test]
async fn test_log_replication() {
    let mut cluster = TestCluster::new(&["a", "b", "c"]).await;

    // Elect 'a' as leader
    cluster
        .step_node("a", RaftEvent::ElectionTimeout)
        .await
        .unwrap();
    for _ in 0..5 {
        cluster.process_incoming().await;
    }

    let leader = cluster.leader().unwrap();

    // Propose a command through the leader  
    let cmd = serde_json::json!({"op": "put", "key": "hello", "value": "world"});
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    cluster
        .step_node(
            &leader,
            RaftEvent::Propose {
                command: cmd.to_string().into_bytes(),
                reply_tx,
            },
        )
        .await
        .unwrap();

    // Process replication so the proposal completes
    for _ in 0..20 {
        cluster.process_incoming().await;
    }

    let result = reply_rx.await.unwrap();
    assert!(result.is_ok(), "Propose should succeed: {:?}", result);

    // Process further replication on all nodes
    for _ in 0..10 {
        cluster.process_incoming().await;
    }

    // Check commits on all nodes
    for id in &["a", "b", "c"] {
        let commits = cluster.drain_commits(id).await;
        assert!(
            !commits.is_empty(),
            "Node {} should have committed entries",
            id
        );
    }
}

#[tokio::test]
async fn test_kv_store_operations() {
    let mut store = KvStore::new();

    let cmd = serde_json::json!({"op": "put", "key": "foo", "value": "bar"});
    store
        .apply(&cmd.to_string().into_bytes())
        .unwrap();

    assert_eq!(store.get("foo"), Some("bar".to_string()));

    let cmd = serde_json::json!({"op": "delete", "key": "foo"});
    store.apply(&cmd.to_string().into_bytes()).unwrap();

    assert_eq!(store.get("foo"), None);
}

#[tokio::test]
async fn test_log_persistence() {
    let mut log = distributed_kv::raft::Log::new();

    let index = log
        .append(1, b"command-1".to_vec())
        .unwrap();
    assert_eq!(index, 1);

    let index = log
        .append(1, b"command-2".to_vec())
        .unwrap();
    assert_eq!(index, 2);

    assert_eq!(log.last_index(), 2);
    assert_eq!(log.term_at(1), Some(1));
    assert_eq!(log.term_at(2), Some(1));
    assert_eq!(log.term_at(3), None);
}
