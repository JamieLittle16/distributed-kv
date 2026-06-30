use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tracing::info;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KvCommand {
    pub op: String,
    pub key: String,
    pub value: Option<String>,
}

pub struct KvStore {
    data: DashMap<String, String>,
    last_applied_index: u64,
}

impl KvStore {
    pub fn new() -> Self {
        KvStore {
            data: DashMap::new(),
            last_applied_index: 0,
        }
    }

    pub fn apply(&mut self, command: &[u8]) -> anyhow::Result<()> {
        let cmd: KvCommand = serde_json::from_slice(command)?;
        match cmd.op.as_str() {
            "put" => {
                let value = cmd.value.unwrap_or_default();
                info!("PUT {} = {}", cmd.key, value);
                self.data.insert(cmd.key, value);
            }
            "delete" => {
                info!("DELETE {}", cmd.key);
                self.data.remove(&cmd.key);
            }
            _ => {
                anyhow::bail!("unknown command: {}", cmd.op);
            }
        }
        self.last_applied_index += 1;
        Ok(())
    }

    pub fn get(&self, key: &str) -> Option<String> {
        self.data.get(key).map(|v| v.clone())
    }

    pub fn snapshot(&self) -> Vec<u8> {
        let mut entries = Vec::new();
        for entry in self.data.iter() {
            entries.push((entry.key().clone(), entry.value().clone()));
        }
        serde_json::to_vec(&entries).unwrap_or_default()
    }

    pub fn restore_snapshot(&self, data: &[u8]) -> anyhow::Result<()> {
        let entries: Vec<(String, String)> = serde_json::from_slice(data)?;
        self.data.clear();
        for (k, v) in entries {
            self.data.insert(k, v);
        }
        Ok(())
    }

    pub fn stats(&self) -> String {
        format!("KVStore: {} keys", self.data.len())
    }
}
