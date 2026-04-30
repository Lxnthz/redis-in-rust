use std::collections::HashMap;
use std::net::TcpStream;
use std::io::Write;
use std::time::{Instant, Duration};

use crate::db::{Db, parse_stream_id, generate_stream_id, trim_lrange, StreamId};
use crate::encoding::*;
use crate::geo::*;
use crate::persistence::{apply_replicated_write_internal, is_aof_write_command, parse_set_expiry};
use crate::types::*;

/// Result of executing a command — what to send back, and any side-effects.
pub enum CmdResult {
    /// Send these bytes to the client
    Reply(Vec<u8>),
    /// Don't send anything (e.g. BLPOP blocks, replica REPLCONF ACK)
    NoReply,
    /// Command is a write that should be propagated to replicas + AOF
    WriteReply(Vec<u8>, Vec<u8>), // (response_bytes, raw_command)
    /// Not handled by this module; caller should check further
    NotHandled,
}

pub struct CommandContext<'a> {
    pub db: &'a mut Db,
    pub auth_state: &'a mut AuthState,
    pub transaction: &'a mut TransactionState,
    pub pubsub: &'a mut PubSubState,
}

#[derive(Default)]
pub struct AuthState {
    pub default_user_nopass: bool,
    pub password_hashes: Vec<String>,
}

impl AuthState {
    pub fn new() -> Self {
        AuthState { default_user_nopass: true, password_hashes: vec![] }
    }

    pub fn is_required(&self) -> bool {
        !self.default_user_nopass && !self.password_hashes.is_empty()
    }

    pub fn check_password(&self, password: &str) -> bool {
        let hash = hash_password(password);
        self.password_hashes.contains(&hash)
    }
}

pub fn hash_password(password: &str) -> String {
    // SHA-256 via stdlib (no deps) — manual implementation
    sha256_hex(password.as_bytes())
}

// Tiny standalone SHA-256 (no external crate)
fn sha256_hex(data: &[u8]) -> String {
    let hash = sha256(data);
    hash.iter().map(|b| format!("{:02x}", b)).collect()
}

fn sha256(data: &[u8]) -> [u8; 32] {
    let k: [u32; 64] = [
        0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
        0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
        0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
        0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
        0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
        0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
        0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
        0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2,
    ];

    let mut h: [u32; 8] = [
        0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,
        0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19,
    ];

    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64) * 8;
    msg.push(0x80);
    while msg.len() % 64 != 56 { msg.push(0); }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.chunks(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i*4..i*4+4].try_into().unwrap());
        }
        for i in 16..64 {
            let s0 = w[i-15].rotate_right(7) ^ w[i-15].rotate_right(18) ^ (w[i-15] >> 3);
            let s1 = w[i-2].rotate_right(17) ^ w[i-2].rotate_right(19) ^ (w[i-2] >> 10);
            w[i] = w[i-16].wrapping_add(s0).wrapping_add(w[i-7]).wrapping_add(s1);
        }
        let (mut a,mut b,mut c,mut d,mut e,mut f,mut g,mut hh) = (h[0],h[1],h[2],h[3],h[4],h[5],h[6],h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(k[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            hh=g; g=f; f=e; e=d.wrapping_add(temp1); d=c; c=b; b=a; a=temp1.wrapping_add(temp2);
        }
        h[0]=h[0].wrapping_add(a); h[1]=h[1].wrapping_add(b); h[2]=h[2].wrapping_add(c); h[3]=h[3].wrapping_add(d);
        h[4]=h[4].wrapping_add(e); h[5]=h[5].wrapping_add(f); h[6]=h[6].wrapping_add(g); h[7]=h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for i in 0..8 { out[i*4..i*4+4].copy_from_slice(&h[i].to_be_bytes()); }
    out
}

#[derive(Default)]
pub struct TransactionState {
    /// Connection id -> queued commands
    pub queues: HashMap<usize, Vec<Vec<String>>>,
    /// Connection id -> (watched_key -> version_at_watch_time)
    pub watched: HashMap<usize, HashMap<String, u64>>,
}

impl TransactionState {
    pub fn is_active(&self, conn_id: usize) -> bool {
        self.queues.contains_key(&conn_id)
    }

    pub fn begin(&mut self, conn_id: usize) {
        self.queues.entry(conn_id).or_insert_with(Vec::new);
    }

    pub fn enqueue(&mut self, conn_id: usize, parts: Vec<String>) {
        self.queues.entry(conn_id).or_insert_with(Vec::new).push(parts);
    }

    pub fn discard(&mut self, conn_id: usize) {
        self.queues.remove(&conn_id);
        self.watched.remove(&conn_id);
    }

    pub fn is_dirty(&self, conn_id: usize, db: &mut Db) -> bool {
        let Some(watched) = self.watched.get(&conn_id) else { return false; };
        for (key, &version) in watched {
            if db.get_key_version(key) != version { return true; }
        }
        false
    }

    pub fn watch(&mut self, conn_id: usize, keys: &[String], db: &mut Db) {
        let watched = self.watched.entry(conn_id).or_insert_with(HashMap::new);
        for key in keys {
            watched.insert(key.clone(), db.get_key_version(key));
        }
    }

    pub fn clear_watch(&mut self, conn_id: usize) {
        self.watched.remove(&conn_id);
    }
}

#[derive(Default)]
pub struct PubSubState {
    /// conn_id -> set of channels
    pub subscribed: HashMap<usize, std::collections::HashSet<String>>,
    /// channel -> set of conn_ids
    pub subscribers: HashMap<String, std::collections::HashSet<usize>>,
}

impl PubSubState {
    pub fn subscribe(&mut self, conn_id: usize, channel: &str) -> usize {
        self.subscribed.entry(conn_id).or_default().insert(channel.to_string());
        self.subscribers.entry(channel.to_string()).or_default().insert(conn_id);
        self.subscribed[&conn_id].len()
    }

    pub fn unsubscribe(&mut self, conn_id: usize, channel: &str) -> usize {
        if let Some(chans) = self.subscribed.get_mut(&conn_id) { chans.remove(channel); }
        if let Some(subs) = self.subscribers.get_mut(channel) { subs.remove(&conn_id); }
        self.subscribed.get(&conn_id).map(|s| s.len()).unwrap_or(0)
    }

    pub fn unsubscribe_all(&mut self, conn_id: usize) -> Vec<String> {
        let chans: Vec<String> = self.subscribed.remove(&conn_id).unwrap_or_default().into_iter().collect();
        for ch in &chans {
            if let Some(subs) = self.subscribers.get_mut(ch) { subs.remove(&conn_id); }
        }
        chans
    }

    pub fn count(&self, conn_id: usize) -> usize {
        self.subscribed.get(&conn_id).map(|s| s.len()).unwrap_or(0)
    }

    pub fn get_subscribers(&self, channel: &str) -> Vec<usize> {
        self.subscribers.get(channel).map(|s| s.iter().cloned().collect()).unwrap_or_default()
    }
}

// ===== Execute single transaction command (limited set) =====

pub fn exec_transaction_cmd(db: &mut Db, parts: &[String]) -> Vec<u8> {
    if parts.is_empty() { return encode_error("ERR unknown command"); }
    let cmd = parts[0].to_uppercase();
    match cmd.as_str() {
        "GET" if parts.len() >= 2 => encode_bulk_string(db.get_string(&parts[1]).as_deref()),
        "SET" if parts.len() >= 3 => {
            let expires_at = parse_set_expiry(parts);
            db.set_string(&parts[1], parts[2].clone(), expires_at);
            encode_simple_string("OK")
        }
        "INCR" if parts.len() >= 2 => {
            match db.incr(&parts[1]) {
                Ok(n) => encode_integer(n),
                Err(e) => encode_error(&e),
            }
        }
        "TYPE" if parts.len() >= 2 => {
            match db.get_entry(&parts[1]) {
                None => encode_simple_string("none"),
                Some(e) => encode_simple_string(e.type_name()),
            }
        }
        "PING" => encode_simple_string("PONG"),
        "ECHO" if parts.len() >= 2 => encode_bulk_string(Some(&parts[1])),
        _ => encode_error("ERR unknown command"),
    }
}

// ===== ZSET helpers =====

pub fn zset_sorted_items(scores: &HashMap<String, f64>) -> Vec<(String, f64)> {
    let mut items: Vec<(String, f64)> = scores.iter().map(|(k, &v)| (k.clone(), v)).collect();
    items.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0)));
    items
}

// ===== Stream helpers =====

pub fn build_stream_entries(stream: &[StreamItem], cursor: Option<(u64, u64)>) -> Vec<RespValue> {
    let mut result = Vec::new();
    for item in stream {
        let item_id = match parse_stream_id(&item.id) {
            Some(StreamId::Full(ms, seq)) => (ms, seq),
            _ => continue,
        };
        if let Some(cur) = cursor {
            if item_id <= cur { continue; }
        }
        let mut fields = Vec::new();
        for (k, v) in &item.fields {
            fields.push(RespValue::BulkString(Some(k.clone())));
            fields.push(RespValue::BulkString(Some(v.clone())));
        }
        result.push(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(item.id.clone())),
            RespValue::Array(Some(fields)),
        ])));
    }
    result
}

pub fn stream_last_id(items: &[StreamItem]) -> Option<(u64, u64)> {
    items.last().and_then(|i| match parse_stream_id(&i.id) {
        Some(StreamId::Full(ms, seq)) => Some((ms, seq)),
        _ => None,
    })
}

/// geo helper: get (lon, lat) from zset entry by member name
pub fn get_geo_coordinates(entry: &ZSetEntry, member: &str) -> Option<(f64, f64)> {
    if let Some(&(lon, lat)) = entry.geo.get(member) {
        return Some((lon, lat));
    }
    // fallback: decode from score
    entry.scores.get(member).map(|&score| decode_geo_score(score))
}

pub fn run_geosearch(query: &GeoSearchQuery, entry: &ZSetEntry) -> Result<Vec<RespValue>, String> {
    let (center_lon, center_lat) = if let Some(ref member) = query.from_member {
        match get_geo_coordinates(entry, member) {
            Some(c) => c,
            None => return Ok(vec![]),
        }
    } else {
        (query.center_lon.unwrap(), query.center_lat.unwrap())
    };

    let multiplier = unit_to_meters_multiplier(&query.unit)
        .ok_or_else(|| "ERR unsupported unit provided. please use m, km, ft, mi".to_string())?;

    let radius_meters = query.radius * multiplier;
    let mut distances: Vec<(String, f64, f64, f64)> = Vec::new();

    for (member, &(lon, lat)) in &entry.geo {
        let dist = geo_distance_meters(center_lon, center_lat, lon, lat);
        if dist <= radius_meters {
            distances.push((member.clone(), dist, lon, lat));
        }
    }

    distances.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    if query.sort_desc { distances.reverse(); }
    if let Some(count) = query.count { distances.truncate(count); }

    let mut results = Vec::new();
    for (member, dist, lon, lat) in distances {
        if !query.withdist && !query.withcoord {
            results.push(RespValue::BulkString(Some(member)));
        } else {
            let mut item = vec![RespValue::BulkString(Some(member))];
            if query.withdist {
                item.push(RespValue::BulkString(Some(format_float(dist / multiplier))));
            }
            if query.withcoord {
                item.push(RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(format_float(lon))),
                    RespValue::BulkString(Some(format_float(lat))),
                ])));
            }
            results.push(RespValue::Array(Some(item)));
        }
    }

    Ok(results)
}

/// fnmatch-style pattern matching (supports * and ?)
pub fn pattern_matches(pattern: &str, key: &str) -> bool {
    fn matches(p: &[u8], s: &[u8]) -> bool {
        match (p.first(), s.first()) {
            (None, None) => true,
            (Some(&b'*'), _) => {
                matches(&p[1..], s) || (!s.is_empty() && matches(p, &s[1..]))
            }
            (Some(&b'?'), Some(_)) => matches(&p[1..], &s[1..]),
            (Some(pc), Some(sc)) if pc == sc => matches(&p[1..], &s[1..]),
            _ => false,
        }
    }
    matches(pattern.as_bytes(), key.as_bytes())
}

/// Replication info text (mirrors Python replication_info_text)
pub fn replication_info_text(
    role: &str,
    master_replid: &str,
    master_repl_offset: i64,
    master_host: Option<&str>,
    master_port: Option<u16>,
) -> String {
    let mut lines = vec![format!("role:{}", role)];
    if role == "master" {
        lines.push(format!("master_replid:{}", master_replid));
        lines.push(format!("master_repl_offset:{}", master_repl_offset));
    } else {
        lines.push(format!("master_host:{}", master_host.unwrap_or("")));
        lines.push(format!("master_port:{}", master_port.unwrap_or(0)));
        lines.push("master_link_status:up".to_string());
    }
    lines.join("\r\n") + "\r\n"
}