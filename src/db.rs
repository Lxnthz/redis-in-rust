use std::collections::HashMap;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::types::*;

pub struct Db {
    pub store: HashMap<String, StoreValue>,
    pub key_versions: HashMap<String, u64>,
}

impl Db {
    pub fn new() -> Self {
        Db {
            store: HashMap::new(),
            key_versions: HashMap::new(),
        }
    }

    fn touch_key(&mut self, key: &str) {
        let v = self.key_versions.entry(key.to_string()).or_insert(0);
        *v += 1;
    }

    pub fn get_key_version(&mut self, key: &str) -> u64 {
        // side-effect: expire check
        self.get_entry(key);
        *self.key_versions.get(key).unwrap_or(&0)
    }

    /// Returns a live entry (expires expired entries)
    pub fn get_entry(&mut self, key: &str) -> Option<&StoreValue> {
        let expired = match self.store.get(key) {
            None => return None,
            Some(entry) => match entry.expires_at() {
                Some(exp) if Instant::now() >= exp => true,
                _ => false,
            },
        };

        if expired {
            self.touch_key(key);
            self.store.remove(key);
            return None;
        }

        self.store.get(key)
    }

    pub fn get_entry_mut(&mut self, key: &str) -> Option<&mut StoreValue> {
        let expired = match self.store.get(key) {
            None => return None,
            Some(entry) => match entry.expires_at() {
                Some(exp) if Instant::now() >= exp => true,
                _ => false,
            },
        };

        if expired {
            self.touch_key(key);
            self.store.remove(key);
            return None;
        }

        self.store.get_mut(key)
    }

    /// Get string value or None
    pub fn get_string(&mut self, key: &str) -> Option<String> {
        match self.get_entry(key)? {
            StoreValue::StringVal(e) => Some(e.value.clone()),
            _ => None,
        }
    }

    /// SET key value [EX seconds | PX ms]
    pub fn set_string(&mut self, key: &str, value: String, expires_at: Option<Instant>) {
        self.store.insert(
            key.to_string(),
            StoreValue::StringVal(StringEntry { value, expires_at }),
        );
        self.touch_key(key);
    }

    /// INCR — returns new value or error string
    pub fn incr(&mut self, key: &str) -> Result<i64, String> {
        match self.get_entry_mut(key) {
            None => {
                self.store.insert(
                    key.to_string(),
                    StoreValue::StringVal(StringEntry { value: "1".to_string(), expires_at: None }),
                );
                self.touch_key(key);
                Ok(1)
            }
            Some(StoreValue::StringVal(e)) => {
                let n: i64 = e.value.parse().map_err(|_| "ERR value is not an integer or out of range".to_string())?;
                let new = n + 1;
                e.value = new.to_string();
                let k = key.to_string();
                self.touch_key(&k);
                Ok(new)
            }
            _ => Err("ERR value is not an integer or out of range".to_string()),
        }
    }

    // ---- List helpers ----

    pub fn get_list_ref(&mut self, key: &str) -> Option<&Vec<String>> {
        match self.get_entry(key)? {
            StoreValue::ListVal(e) => Some(&e.value),
            _ => None,
        }
    }

    /// Get list for write; creates if absent; returns Err for wrong type
    pub fn get_or_create_list(&mut self, key: &str) -> Result<&mut Vec<String>, &'static str> {
        let expired = match self.store.get(key) {
            None => false,
            Some(entry) => match entry.expires_at() {
                Some(exp) if Instant::now() >= exp => true,
                _ => false,
            },
        };

        if expired {
            self.touch_key(key);
            self.store.remove(key);
        }

        if !self.store.contains_key(key) {
            self.store.insert(
                key.to_string(),
                StoreValue::ListVal(ListEntry { value: vec![], expires_at: None }),
            );
            self.touch_key(key);
        }

        match self.store.get_mut(key).unwrap() {
            StoreValue::ListVal(e) => Ok(&mut e.value),
            _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        }
    }

    pub fn lpop(&mut self, key: &str, count: Option<usize>) -> Option<Vec<String>> {
        let expired = match self.store.get(key) {
            None => return None,
            Some(entry) => match entry.expires_at() {
                Some(exp) if Instant::now() >= exp => true,
                _ => false,
            },
        };
        if expired {
            self.touch_key(key);
            self.store.remove(key);
            return None;
        }

        let list = match self.store.get_mut(key)? {
            StoreValue::ListVal(e) => &mut e.value,
            _ => return None,
        };

        if list.is_empty() {
            return None;
        }

        let n = count.unwrap_or(1).min(list.len());
        let popped: Vec<String> = list.drain(0..n).collect();

        let key_str = key.to_string();
        self.touch_key(&key_str);

        if self.store.get(&key_str).map(|e| match e { StoreValue::ListVal(l) => l.value.is_empty(), _ => false }).unwrap_or(false) {
            self.store.remove(&key_str);
        }

        Some(popped)
    }

    // ---- Stream helpers ----

    pub fn get_or_create_stream(&mut self, key: &str) -> Result<&mut StoreValue, &'static str> {
        let expired = match self.store.get(key) {
            None => false,
            Some(entry) => match entry.expires_at() {
                Some(exp) if Instant::now() >= exp => true,
                _ => false,
            },
        };
        if expired {
            self.touch_key(key);
            self.store.remove(key);
        }

        if !self.store.contains_key(key) {
            self.store.insert(
                key.to_string(),
                StoreValue::StreamVal(StreamEntry {
                    value: vec![],
                    expires_at: None,
                    last_ms: 0,
                    last_seq: 0,
                }),
            );
            self.touch_key(key);
        }

        match self.store.get_mut(key).unwrap() {
            StoreValue::StreamVal(_) => Ok(self.store.get_mut(key).unwrap()),
            _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        }
    }

    // ---- ZSet helpers ----

    pub fn get_or_create_zset(&mut self, key: &str) -> Result<&mut StoreValue, &'static str> {
        let expired = match self.store.get(key) {
            None => false,
            Some(entry) => match entry.expires_at() {
                Some(exp) if Instant::now() >= exp => true,
                _ => false,
            },
        };
        if expired {
            self.touch_key(key);
            self.store.remove(key);
        }

        if !self.store.contains_key(key) {
            self.store.insert(
                key.to_string(),
                StoreValue::ZSetVal(ZSetEntry { scores: HashMap::new(), geo: HashMap::new(), expires_at: None }),
            );
            self.touch_key(key);
        }

        match self.store.get_mut(key).unwrap() {
            StoreValue::ZSetVal(_) => Ok(self.store.get_mut(key).unwrap()),
            _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        }
    }

    pub fn touch(&mut self, key: &str) {
        self.touch_key(key);
    }

    pub fn remove(&mut self, key: &str) {
        self.store.remove(key);
        self.touch_key(key);
    }
}

/// Parse stream ID string into (ms, seq). Handles "-", "+" sentinels.
pub fn parse_stream_id(id: &str) -> Option<StreamId> {
    if id == "-" { return Some(StreamId::Min); }
    if id == "+" { return Some(StreamId::Max); }

    let parts: Vec<&str> = id.splitn(2, '-').collect();
    if parts.len() != 2 { return None; }

    let ms: u64 = parts[0].parse().ok()?;
    if parts[1] == "*" {
        return Some(StreamId::PartialMs(ms));
    }
    let seq: u64 = parts[1].parse().ok()?;
    Some(StreamId::Full(ms, seq))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum StreamId {
    Min,
    Full(u64, u64),
    PartialMs(u64),
    Max,
}

impl StreamId {
    pub fn as_full(&self) -> Option<(u64, u64)> {
        match self {
            StreamId::Full(ms, seq) => Some((*ms, *seq)),
            _ => None,
        }
    }
}

pub fn generate_stream_id(entry: &mut StreamEntry, requested_ms: Option<u64>) -> String {
    let current_ms = requested_ms.unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    });
    let current_ms = current_ms.max(entry.last_ms);

    if current_ms == entry.last_ms {
        entry.last_seq += 1;
    } else {
        entry.last_ms = current_ms;
        entry.last_seq = 0;
    }

    format!("{}-{}", entry.last_ms, entry.last_seq)
}

pub fn trim_lrange(values: &[String], mut start: i64, mut stop: i64) -> Vec<String> {
    let len = values.len() as i64;
    if len == 0 { return vec![]; }

    if start < 0 { start += len; }
    if stop < 0 { stop += len; }

    let start = (start.max(0)) as usize;
    let stop = (stop.min(len - 1)) as usize;

    if start > stop || start >= values.len() {
        return vec![];
    }

    values[start..=stop].to_vec()
}

pub fn unix_ms_to_instant(unix_ms: u64) -> Option<Instant> {
    let now_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    if unix_ms <= now_unix_ms {
        return None;
    }

    let remaining_ms = unix_ms - now_unix_ms;
    Some(Instant::now() + std::time::Duration::from_millis(remaining_ms))
}