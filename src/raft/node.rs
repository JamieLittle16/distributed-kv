use anyhow::Result;
use rand::Rng;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, info};

use super::log::{Log, LogEntry};
use super::transport::PeerTransport;

const ELECTION_TIMEOUT_MIN_MS: u64 = 150;
const ELECTION_TIMEOUT_MAX_MS: u64 = 300;

pub enum Role {
    Follower {
        leader_id: Option<String>,
    },
    Candidate {
        votes_received: HashSet<String>,
    },
    Leader {
        next_index: HashMap<String, u64>,
        match_index: HashMap<String, u64>,
    },
}

pub struct RaftNode {
    pub id: String,
    peer_ids: Vec<String>,

    pub current_term: u64,
    voted_for: Option<String>,
    pub log: Log,

    commit_index: u64,
    last_applied: u64,

    role: Role,

    election_timeout: u64,
    election_deadline: tokio::time::Instant,

    commit_tx: mpsc::Sender<CommittedEntry>,
    transport: Arc<dyn PeerTransport>,

    pending_votes: Vec<tokio::task::JoinHandle<Option<(String, u64, bool)>>>,
    pending_proposals: Vec<(
        Vec<tokio::task::JoinHandle<Option<bool>>>,
        u64,
        u64,
        usize,
        oneshot::Sender<Result<()>>,
    )>,
}

#[derive(Debug, Clone)]
pub struct CommittedEntry {
    pub index: u64,
    pub command: Vec<u8>,
}

pub enum RaftEvent {
    ElectionTimeout,
    RequestVote {
        request: super::rpc::RequestVoteRequest,
        reply_tx: oneshot::Sender<super::rpc::RequestVoteResponse>,
    },
    AppendEntries {
        request: super::rpc::AppendEntriesRequest,
        reply_tx: oneshot::Sender<super::rpc::AppendEntriesResponse>,
    },
    Propose {
        command: Vec<u8>,
        reply_tx: oneshot::Sender<Result<()>>,
    },
}

impl RaftNode {
    pub fn new(
        id: String,
        peer_ids: Vec<String>,
        transport: Arc<dyn PeerTransport>,
        wal_path: Option<&Path>,
        commit_tx: mpsc::Sender<CommittedEntry>,
    ) -> Result<Self> {
        let log = match wal_path {
            Some(p) => Log::with_wal(p)?,
            None => Log::new(),
        };

        info!(
            node_id = %id,
            term = log.last_term().max(1),
            "Raft node initialised"
        );

        Ok(RaftNode {
            id,
            peer_ids,
            transport,
            current_term: 1,
            voted_for: None,
            log,
            commit_index: 0,
            last_applied: 0,
            role: Role::Follower { leader_id: None },
            election_timeout: Self::random_timeout(),
            election_deadline: tokio::time::Instant::now()
                + tokio::time::Duration::from_millis(Self::random_timeout()),
            commit_tx,
            pending_votes: Vec::new(),
            pending_proposals: Vec::new(),
        })
    }

    fn random_timeout() -> u64 {
        rand::thread_rng().gen_range(ELECTION_TIMEOUT_MIN_MS..=ELECTION_TIMEOUT_MAX_MS)
    }

    fn reset_election_timeout(&mut self) {
        self.election_timeout = Self::random_timeout();
        self.election_deadline =
            tokio::time::Instant::now() + tokio::time::Duration::from_millis(self.election_timeout);
    }

    pub fn next_election_check(&self) -> tokio::time::Instant {
        self.election_deadline
    }

    pub fn next_election_timeout_ms(&self) -> u64 {
        self.election_timeout
    }

    pub async fn step(&mut self, event: RaftEvent) -> Result<()> {
        self.poll_events().await?;
        match event {
            RaftEvent::ElectionTimeout => self.handle_election_timeout().await?,
            RaftEvent::RequestVote { request, reply_tx } => {
                let resp = self.handle_request_vote(&request);
                let _ = reply_tx.send(resp);
            }
            RaftEvent::AppendEntries { request, reply_tx } => {
                let resp = self.handle_append_entries(&request);
                let _ = reply_tx.send(resp);
                self.maybe_commit()?;
            }
            RaftEvent::Propose {
                command,
                reply_tx,
            } => {
                self.handle_propose(command, reply_tx).await?;
            }
        }
        Ok(())
    }

    pub async fn poll_events(&mut self) -> Result<()> {
        let mut i = 0;
        while i < self.pending_votes.len() {
            if self.pending_votes[i].is_finished() {
                let handle = self.pending_votes.swap_remove(i);
                if let Ok(Some((peer_id, resp_term, vote_granted))) = handle.await {
                    if resp_term > self.current_term {
                        self.step_down(resp_term);
                        break;
                    }
                    if vote_granted {
                        if let Role::Candidate {
                            ref mut votes_received,
                        } = self.role
                        {
                            votes_received.insert(peer_id);
                            let majority = (self.peer_ids.len() + 1) / 2 + 1;
                            if votes_received.len() >= majority {
                                self.become_leader();
                                break;
                            }
                        }
                    }
                }
            } else {
                i += 1;
            }
        }

        let mut pi = 0;
        while pi < self.pending_proposals.len() {
            let all_done = self.pending_proposals[pi]
                .0
                .iter()
                .all(|h| h.is_finished());
            if all_done {
                let (handles, _term, index, ref _count, reply_tx) =
                    self.pending_proposals.swap_remove(pi);
                let mut success_count: usize = 1;
                for handle in handles {
                    if let Ok(Some(true)) = handle.await {
                        success_count += 1;
                    }
                }
                let majority = (self.peer_ids.len() + 1) / 2 + 1;
                if success_count >= majority {
                    self.commit_index = index;
                    self.maybe_commit()?;
                    let _ = reply_tx.send(Ok(()));
                } else {
                    let _ = reply_tx.send(Err(anyhow::anyhow!(
                        "failed to replicate ({}/{})",
                        success_count,
                        majority
                    )));
                }
            } else {
                pi += 1;
            }
        }
        Ok(())
    }

    async fn handle_election_timeout(&mut self) -> Result<()> {
        self.current_term += 1;
        self.voted_for = Some(self.id.clone());
        self.reset_election_timeout();

        let last_index = self.log.last_index();
        let last_term = self.log.last_term();

        let mut votes = HashSet::new();
        votes.insert(self.id.clone());

        self.role = Role::Candidate {
            votes_received: votes,
        };

        info!(
            node_id = %self.id,
            term = self.current_term,
            "Starting election"
        );

        let req_vote = super::rpc::RequestVoteRequest {
            term: self.current_term,
            candidate_id: self.id.clone(),
            last_log_index: last_index,
            last_log_term: last_term,
        };

        let transport = self.transport.clone();
        let peer_ids = self.peer_ids.clone();

        for peer_id in peer_ids {
            let req = req_vote.clone();
            let peer_id_clone = peer_id.clone();
            let transport = transport.clone();

            let handle = tokio::spawn(async move {
                match transport.send_request_vote(&peer_id_clone, req).await {
                    Ok(resp) => Some((peer_id_clone, resp.term, resp.vote_granted)),
                    Err(e) => {
                        debug!("RequestVote to {} failed: {}", peer_id_clone, e);
                        None
                    }
                }
            });
            self.pending_votes.push(handle);
        }

        Ok(())
    }

    fn handle_request_vote(
        &mut self,
        req: &super::rpc::RequestVoteRequest,
    ) -> super::rpc::RequestVoteResponse {
        if req.term < self.current_term {
            return super::rpc::RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        }

        if req.term > self.current_term {
            self.step_down(req.term);
        }

        let can_vote =
            self.voted_for.is_none() || self.voted_for.as_deref() == Some(&req.candidate_id);

        let log_ok = {
            let last_index = self.log.last_index();
            let last_term = self.log.last_term();
            req.last_log_term > last_term
                || (req.last_log_term == last_term && req.last_log_index >= last_index)
        };

        let vote_granted = can_vote && log_ok;
        if vote_granted {
            self.voted_for = Some(req.candidate_id.clone());
        }

        super::rpc::RequestVoteResponse {
            term: self.current_term,
            vote_granted,
        }
    }

    fn handle_append_entries(
        &mut self,
        req: &super::rpc::AppendEntriesRequest,
    ) -> super::rpc::AppendEntriesResponse {
        if req.term < self.current_term {
            return super::rpc::AppendEntriesResponse {
                term: self.current_term,
                success: false,
                last_log_index: self.log.last_index(),
            };
        }

        self.reset_election_timeout();

        if req.term > self.current_term {
            self.step_down(req.term);
        }

        self.role = match self.role {
            Role::Follower { .. } => Role::Follower {
                leader_id: Some(req.leader_id.clone()),
            },
            Role::Candidate { .. } => Role::Follower {
                leader_id: Some(req.leader_id.clone()),
            },
            _ => {
                return super::rpc::AppendEntriesResponse {
                    term: self.current_term,
                    success: false,
                    last_log_index: self.log.last_index(),
                };
            }
        };

        if req.prev_log_index > 0 {
            let term_at_prev = self.log.term_at(req.prev_log_index);
            if term_at_prev != Some(req.prev_log_term) {
                return super::rpc::AppendEntriesResponse {
                    term: self.current_term,
                    success: false,
                    last_log_index: self.log.last_index(),
                };
            }
        }

        let entries: Vec<LogEntry> = req
            .entries
            .iter()
            .map(|e| LogEntry {
                term: e.term,
                index: e.index,
                command: e.command.clone(),
            })
            .collect();

        if !entries.is_empty() {
            if let Err(e) = self.log.append_entries_from(&entries, req.prev_log_index) {
                error!("Failed to append entries: {}", e);
                return super::rpc::AppendEntriesResponse {
                    term: self.current_term,
                    success: false,
                    last_log_index: self.log.last_index(),
                };
            }
        }

        if req.leader_commit > self.commit_index {
            self.commit_index = req.leader_commit.min(self.log.last_index());
        }

        super::rpc::AppendEntriesResponse {
            term: self.current_term,
            success: true,
            last_log_index: self.log.last_index(),
        }
    }

    async fn handle_propose(
        &mut self,
        command: Vec<u8>,
        reply_tx: oneshot::Sender<Result<()>>,
    ) -> Result<()> {
        if !matches!(self.role, Role::Leader { .. }) {
            let _ = reply_tx.send(Err(anyhow::anyhow!("not leader")));
            return Ok(());
        }

        let term = self.current_term;
        let index = self.log.append(term, command.clone())?;

        let transport = self.transport.clone();
        let peer_ids = self.peer_ids.clone();
        let role_snapshot = self.role_snapshot();
        let log_snapshot = self.log.clone();
        let commit_index = self.commit_index;
        let id = self.id.clone();

        let mut handles = vec![];
        for peer_id in peer_ids {
            let transport = transport.clone();
            let peer = peer_id.clone();
            let command = command.clone();

            let mut req = super::rpc::AppendEntriesRequest {
                term,
                leader_id: id.clone(),
                prev_log_index: index - 1,
                prev_log_term: self.log.term_at(index - 1).unwrap_or(0),
                entries: vec![super::rpc::LogEntry {
                    term,
                    index,
                    command,
                }],
                leader_commit: commit_index,
            };

            handle_peer_prep_static(&mut req, &peer, &role_snapshot, &log_snapshot);

            let handle = tokio::spawn(async move {
                match transport.send_append_entries(&peer, req).await {
                    Ok(resp) => Some(resp.success),
                    Err(e) => {
                        debug!("AppendEntries to {} failed: {}", peer, e);
                        None
                    }
                }
            });
            handles.push(handle);
        }

        self.pending_proposals
            .push((handles, term, index, 0, reply_tx));

        Ok(())
    }

    fn role_snapshot(&self) -> Role {
        match &self.role {
            Role::Leader {
                next_index,
                match_index,
            } => Role::Leader {
                next_index: next_index.clone(),
                match_index: match_index.clone(),
            },
            _ => Role::Follower { leader_id: None },
        }
    }

    pub fn maybe_commit(&mut self) -> Result<()> {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            if let Some(entry) = self
                .log
                .entries_from(self.last_applied)
                .first()
                .filter(|e| e.index == self.last_applied)
            {
                debug!(
                    node_id = %self.id,
                    index = self.last_applied,
                    "Committing entry"
                );
                let committed = CommittedEntry {
                    index: self.last_applied,
                    command: entry.command.clone(),
                };
                let _ = self.commit_tx.try_send(committed);
            }
        }
        Ok(())
    }

    pub fn step_down(&mut self, term: u64) {
        self.current_term = term;
        self.voted_for = None;
        self.role = Role::Follower { leader_id: None };
        self.reset_election_timeout();
        info!(
            node_id = %self.id,
            term = self.current_term,
            "Stepping down"
        );
    }

    fn become_leader(&mut self) {
        let mut next_index = HashMap::new();
        let mut match_index = HashMap::new();
        for peer_id in &self.peer_ids {
            next_index.insert(peer_id.clone(), self.log.last_index() + 1);
            match_index.insert(peer_id.clone(), 0);
        }

        self.role = Role::Leader {
            next_index,
            match_index,
        };

        info!(
            node_id = %self.id,
            term = self.current_term,
            "Became leader"
        );
    }

    pub async fn send_heartbeats_on_leader(&mut self) -> Result<()> {
        if !matches!(self.role, Role::Leader { .. }) {
            return Ok(());
        }

        let transport = self.transport.clone();
        let peer_ids = self.peer_ids.clone();
        let role_snapshot = self.role_snapshot();
        let log_snapshot = self.log.clone();
        let term = self.current_term;
        let id = self.id.clone();
        let commit_index = self.commit_index;

        for peer_id in peer_ids {
            let transport = transport.clone();
            let peer = peer_id.clone();
            let role = role_snapshot.clone_leader();
            let log = log_snapshot.clone();
            let id = id.clone();

            let mut req = super::rpc::AppendEntriesRequest {
                term,
                leader_id: id,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: commit_index,
            };
            handle_peer_prep_static(&mut req, &peer, &role, &log);

            let peer_id_clone = peer.clone();
            tokio::spawn(async move {
                if let Err(e) = transport.send_append_entries(&peer, req).await {
                    debug!("Heartbeat to {} failed: {}", peer_id_clone, e);
                }
            });
        }
        Ok(())
    }

    pub fn is_leader(&self) -> bool {
        matches!(self.role, Role::Leader { .. })
    }

    pub fn term(&self) -> u64 {
        self.current_term
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }
}

impl Role {
    fn clone_leader(&self) -> Role {
        match self {
            Role::Leader {
                next_index,
                match_index,
            } => Role::Leader {
                next_index: next_index.clone(),
                match_index: match_index.clone(),
            },
            _ => Role::Follower { leader_id: None },
        }
    }
}

fn handle_peer_prep_static(
    req: &mut super::rpc::AppendEntriesRequest,
    peer_id: &str,
    role: &Role,
    log: &Log,
) {
    if let Role::Leader {
        ref next_index, ..
    } = role
    {
        let ni = *next_index.get(peer_id).unwrap_or(&1);
        req.prev_log_index = ni - 1;
        req.prev_log_term = log.term_at(ni - 1).unwrap_or(0);

        let entries: Vec<super::rpc::LogEntry> = log
            .entries_from(ni)
            .iter()
            .map(|e| super::rpc::LogEntry {
                term: e.term,
                index: e.index,
                command: e.command.clone(),
            })
            .collect();
        req.entries = entries;
    }
}

impl std::fmt::Debug for RaftNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftNode")
            .field("id", &self.id)
            .field("current_term", &self.current_term)
            .field("voted_for", &self.voted_for)
            .field("commit_index", &self.commit_index)
            .field("last_applied", &self.last_applied)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::sim_transport::SimulatedTransport;
    use tokio::sync::mpsc;

    async fn setup_nodes(
        ids: &[&str],
    ) -> (
        HashMap<String, mpsc::Sender<crate::server::AppEvent>>,
        Vec<(String, mpsc::Sender<CommittedEntry>, mpsc::Receiver<CommittedEntry>)>,
    ) {
        let mut txs = HashMap::new();
        let mut nodes = Vec::new();

        for id in ids {
            let (tx, _rx) = mpsc::channel::<crate::server::AppEvent>(256);
            txs.insert(id.to_string(), tx);
        }

        for id in ids {
            let (commit_tx, commit_rx) = mpsc::channel::<CommittedEntry>(256);
            nodes.push((id.to_string(), commit_tx, commit_rx));
        }

        (txs, nodes)
    }

    fn create_transport_for(
        my_id: &str,
        all_txs: &HashMap<String, mpsc::Sender<crate::server::AppEvent>>,
    ) -> SimulatedTransport {
        let mut peer_txs = HashMap::new();
        for (id, tx) in all_txs {
            if id != my_id {
                peer_txs.insert(id.clone(), tx.clone());
            }
        }
        SimulatedTransport::new(peer_txs)
    }

    #[tokio::test]
    async fn test_leader_election() {
        let ids = &["node-1", "node-2", "node-3"];
        let (all_txs, nodes_info) = setup_nodes(ids).await;

        let _peer_ids: Vec<String> = ids.iter().filter(|&&id| id != "node-1").map(|s| s.to_string()).collect();
        let transport = create_transport_for("node-1", &all_txs);
        let transport = Arc::new(transport);

        let (commit_tx, _commit_rx) = nodes_info.into_iter().find(|(id, _, _)| id == "node-1").map(|(_, tx, rx)| (tx, rx)).unwrap();

        let mut node = RaftNode::new(
            "node-1".to_string(),
            ids.iter().filter(|&&id| id != "node-1").map(|s| s.to_string()).collect(),
            transport,
            None,
            commit_tx,
        )
        .unwrap();

        // Node should start as follower
        assert!(!node.is_leader());
        assert_eq!(node.current_term, 1);

        // Simulate election timeout - should become candidate
        node.step(RaftEvent::ElectionTimeout).await.unwrap();
        assert!(matches!(node.role, Role::Candidate { .. }));
        assert_eq!(node.current_term, 2);
    }
}
