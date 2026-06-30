use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub command: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct Log {
    entries: Vec<LogEntry>,
    snapshot: Option<Snapshot>,
    wal_path: Option<String>,
}

impl Log {
    pub fn new() -> Self {
        Log {
            entries: Vec::new(),
            snapshot: None,
            wal_path: None,
        }
    }

    pub fn with_wal(path: &Path) -> Result<Self> {
        let mut log = Log {
            entries: Vec::new(),
            snapshot: None,
            wal_path: Some(path.to_string_lossy().to_string()),
        };
        log.restore_from_wal()?;
        Ok(log)
    }

    pub fn last_index(&self) -> u64 {
        if let Some(ref snap) = self.snapshot {
            if self.entries.is_empty() {
                return snap.last_included_index;
            }
            return self.entries.last().map(|e| e.index).unwrap_or(0);
        }
        self.entries.last().map(|e| e.index).unwrap_or(0)
    }

    pub fn last_term(&self) -> u64 {
        if let Some(ref snap) = self.snapshot {
            if self.entries.is_empty() {
                return snap.last_included_term;
            }
            return self.entries.last().map(|e| e.term).unwrap_or(0);
        }
        self.entries.last().map(|e| e.term).unwrap_or(0)
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if let Some(ref snap) = self.snapshot {
            if index == snap.last_included_index {
                return Some(snap.last_included_term);
            }
            if index < snap.last_included_index {
                return None;
            }
        }
        self.entries
            .iter()
            .find(|e| e.index == index)
            .map(|e| e.term)
    }

    pub fn entries_from(&self, index: u64) -> &[LogEntry] {
        let start = self
            .entries
            .iter()
            .position(|e| e.index >= index)
            .unwrap_or(self.entries.len());
        &self.entries[start..]
    }

    pub fn append(&mut self, term: u64, command: Vec<u8>) -> Result<u64> {
        let index = self.last_index() + 1;
        let entry = LogEntry {
            term,
            index,
            command,
        };
        self.entries.push(entry.clone());
        self.append_to_wal(&entry)?;
        Ok(index)
    }

    pub fn conflict_at(&self, prev_log_index: u64, prev_log_term: u64) -> Option<u64> {
        if prev_log_index == 0 {
            return None;
        }
        let term = self.term_at(prev_log_index);
        if term == Some(prev_log_term) {
            None
        } else {
            Some(prev_log_index)
        }
    }

    pub fn truncate_from(&mut self, index: u64) {
        self.entries.retain(|e| e.index < index);
    }

    pub fn append_entries_from(&mut self, entries: &[LogEntry], prev_index: u64) -> Result<()> {
        let mut idx = prev_index;
        for entry in entries {
            idx += 1;
            if let Some(existing) = self.entries.iter().find(|e| e.index == idx) {
                if existing.term != entry.term {
                    self.truncate_from(idx);
                    let new_entry = LogEntry {
                        term: entry.term,
                        index: idx,
                        command: entry.command.clone(),
                    };
                    self.entries.push(new_entry.clone());
                    self.append_to_wal(&new_entry)?;
                }
            } else {
                let new_entry = LogEntry {
                    term: entry.term,
                    index: idx,
                    command: entry.command.clone(),
                };
                self.entries.push(new_entry.clone());
                self.append_to_wal(&new_entry)?;
            }
        }
        Ok(())
    }

    pub fn create_snapshot(&mut self, index: u64, term: u64, data: Vec<u8>) -> Result<()> {
        let snapshot = Snapshot {
            last_included_index: index,
            last_included_term: term,
            data,
        };
        self.snapshot = Some(snapshot.clone());
        self.entries.retain(|e| e.index > index);
        self.write_snapshot_to_wal(&snapshot)?;
        if let Some(ref path) = self.wal_path {
            self.rewrite_wal_after_snapshot(Path::new(path))?;
        }
        Ok(())
    }

    pub fn snapshot(&self) -> Option<&Snapshot> {
        self.snapshot.as_ref()
    }

    fn append_to_wal(&self, entry: &LogEntry) -> Result<()> {
        if let Some(ref path) = self.wal_path {
            let p = Path::new(path);
            let line = serde_json::to_string(entry)? + "\n";
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(p)?
                .write_all(line.as_bytes())
                .ok();
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(p)?;
            f.write_all(line.as_bytes())?;
        }
        Ok(())
    }

    fn write_snapshot_to_wal(&self, snap: &Snapshot) -> Result<()> {
        if let Some(ref path) = self.wal_path {
            let snap_path = format!("{}.snap", path);
            let data = serde_json::to_string(snap)?;
            std::fs::write(&snap_path, data)?;
        }
        Ok(())
    }

    fn restore_from_wal(&mut self) -> Result<()> {
        if let Some(ref path) = self.wal_path {
            let p = Path::new(path);
            let snap_path = format!("{}.snap", path);
            if Path::new(&snap_path).exists() {
                let data = std::fs::read_to_string(&snap_path)?;
                self.snapshot = Some(serde_json::from_str(&data)?);
            }
            if p.exists() {
                let content = std::fs::read_to_string(p)?;
                for line in content.lines() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let entry: LogEntry = serde_json::from_str(line)?;
                    self.entries.push(entry);
                }
            }
        }
        Ok(())
    }

    fn rewrite_wal_after_snapshot(&self, path: &Path) -> Result<()> {
        if path.exists() {
            let content = std::fs::read_to_string(path)?;
            let entries_to_keep: Vec<&str> = content
                .lines()
                .filter(|line| {
                    if line.trim().is_empty() {
                        return false;
                    }
                    if let Ok(entry) = serde_json::from_str::<LogEntry>(line) {
                        if let Some(ref snap) = self.snapshot {
                            return entry.index > snap.last_included_index;
                        }
                    }
                    false
                })
                .collect();
            std::fs::write(path, entries_to_keep.join("\n") + "\n")?;
        }
        Ok(())
    }
}

impl Default for Log {
    fn default() -> Self {
        Self::new()
    }
}
