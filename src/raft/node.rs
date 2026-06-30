use anyhow::Result;
use rand::Rng;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, info};

use super::log::{Log, LogEntry};
use super::RaftClient;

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
    peer_addrs: HashMap<String, String>,

    pub current_term: u64,
    voted_for: Option<String>,
    pub log: Log,

    commit_index: u64,
    last_applied: u64,

    role: Role,

    election_timeout: u64,
    election_deadline: tokio::time::Instant,

    commit_tx: mpsc::Sender<CommittedEntry>,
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
        peer_addrs: HashMap<String, String>,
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
            peer_addrs,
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

    pub async fn step(&mut self, event: RaftEvent) -> Result<()> {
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
                let result = self.handle_propose(command).await;
                let _ = reply_tx.send(result);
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

        self.role = Role::Candidate { votes_received: votes };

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

        let mut handles = vec![];
        for peer_id in self.peer_ids.clone() {
            let addr = match self.peer_addrs.get(&peer_id) {
                Some(a) => a.clone(),
                None => continue,
            };
            let req = req_vote.clone();
            let peer_id_clone = peer_id.clone();

            let handle = tokio::spawn(async move {
                match crate::server::grpc_client::RemoteRaftClient::connect(&addr).await {
                    Ok(mut client) => match client.request_vote(req).await {
                        Ok(resp) => Some((peer_id_clone, resp.term, resp.vote_granted)),
                        Err(e) => {
                            debug!("RequestVote to {} failed: {}", peer_id_clone, e);
                            None
                        }
                    },
                    Err(e) => {
                        debug!("Failed to connect to {}: {}", peer_id_clone, e);
                        None
                    }
                }
            });
            handles.push(handle);
        }

        for handle in handles {
            if let Ok(Some((peer_id, resp_term, vote_granted))) = handle.await {
                if resp_term > self.current_term {
                    self.step_down(resp_term);
                    return Ok(());
                }
                if vote_granted {
                    if let Role::Candidate { ref mut votes_received } = self.role {
                        votes_received.insert(peer_id);
                        let majority = (self.peer_ids.len() + 1) / 2 + 1;
                        if votes_received.len() >= majority {
                            self.become_leader();
                            return Ok(());
                        }
                    }
                }
            }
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
                if req.term >= self.current_term {
                    error!(
                        node_id = %self.id,
                        "Received AppendEntries from {} for term {} but we are leader",
                        req.leader_id, req.term
                    );
                }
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

    async fn handle_propose(&mut self, command: Vec<u8>) -> Result<()> {
        if !matches!(self.role, Role::Leader { .. }) {
            anyhow::bail!("not leader");
        }

        let term = self.current_term;
        let index = self.log.append(term, command.clone())?;

        let mut success_count: usize = 1;

        let mut handles = vec![];
        for peer_id in self.peer_ids.clone() {
            let addr = match self.peer_addrs.get(&peer_id) {
                Some(a) => a.clone(),
                None => continue,
            };

            let mut req = super::rpc::AppendEntriesRequest {
                term: self.current_term,
                leader_id: self.id.clone(),
                prev_log_index: index - 1,
                prev_log_term: self.log.term_at(index - 1).unwrap_or(0),
                entries: vec![super::rpc::LogEntry {
                    term,
                    index,
                    command: command.clone(),
                }],
                leader_commit: self.commit_index,
            };

            handle_peer_prep(&mut req, &peer_id, &self.role, &self.log);

            let handle = tokio::spawn(async move {
                match crate::server::grpc_client::RemoteRaftClient::connect(&addr).await {
                    Ok(mut client) => match client.append_entries(req).await {
                        Ok(resp) => {
                            if resp.success {
                                Some(true)
                            } else {
                                Some(false)
                            }
                        }
                        Err(e) => {
                            debug!("AppendEntries to peer failed: {}", e);
                            None
                        }
                    },
                    Err(e) => {
                        debug!("Failed to connect to peer: {}", e);
                        None
                    }
                }
            });
            handles.push(handle);
        }

        for handle in handles {
            if let Ok(Some(success)) = handle.await {
                if success {
                    success_count += 1;
                }
            }
        }

        let majority = (self.peer_ids.len() + 1) / 2 + 1;
        if success_count >= majority {
            self.commit_index = index;
            self.maybe_commit()?;
            Ok(())
        } else {
            anyhow::bail!("failed to replicate to majority ({}/{})", success_count, majority)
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

    fn step_down(&mut self, term: u64) {
        self.current_term = term;
        self.voted_for = None;
        self.role = Role::Follower { leader_id: None };
        self.reset_election_timeout();
        info!(node_id = %self.id, term = self.current_term, "Stepping down");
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

        info!(node_id = %self.id, term = self.current_term, "Became leader");
    }

    pub async fn send_heartbeats_on_leader(&mut self) -> Result<()> {
        if !matches!(self.role, Role::Leader { .. }) {
            return Ok(());
        }

        for peer_id in self.peer_ids.clone() {
            let addr = match self.peer_addrs.get(&peer_id) {
                Some(a) => a.clone(),
                None => continue,
            };

            let mut req = super::rpc::AppendEntriesRequest {
                term: self.current_term,
                leader_id: self.id.clone(),
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: self.commit_index,
            };
            handle_peer_prep(&mut req, &peer_id, &self.role, &self.log);

            let peer_id_clone = peer_id.clone();
            tokio::spawn(async move {
                match crate::server::grpc_client::RemoteRaftClient::connect(&addr).await {
                    Ok(mut client) => {
                        if let Err(e) = client.append_entries(req).await {
                            debug!("Heartbeat to {} failed: {}", peer_id_clone, e);
                        }
                    }
                    Err(e) => {
                        debug!("Heartbeat connect to {} failed: {}", peer_id_clone, e);
                    }
                }
            });
        }
        Ok(())
    }

    pub fn is_leader(&self) -> bool {
        matches!(self.role, Role::Leader { .. })
    }
}

fn handle_peer_prep(
    req: &mut super::rpc::AppendEntriesRequest,
    peer_id: &str,
    role: &Role,
    log: &Log,
) {
    if let Role::Leader {
        ref next_index,
        ..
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
