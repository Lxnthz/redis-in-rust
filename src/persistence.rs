use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::config::ServerConfig;
use crate::db::{Db, unix_ms_to_instant, parse_stream_id};
use crate::types::*;
use crate::encoding::extract_resp_commands;

// ===== RDB =====

pub fn load_rdb(cfg: &ServerConfig, db: &mut Db) {
    let path = cfg.rdb_path();
    let data = match fs::read(&path) {
        Ok(d) => d,
        Err(_) => return,
    };

    if !data.starts_with(b"REDIS") {
        return;
    }

    let mut index = 9usize;
    let mut expires_unix_ms: Option<u64> = None;

    while index < data.len() {
        let opcode = data[index];
        index += 1;

        match opcode {
            0xFF => break,
            0xFA => {
                // auxiliary field key + value — skip both strings
                let (_, i) = read_rdb_string(&data, index);
                let (_, i) = read_rdb_string(&data, i);
                index = i;
            }
            0xFE => {
                // database selector
                let (_, i, _) = read_rdb_length(&data, index);
                index = i;
            }
            0xFB => {
                // resize db
                let (_, i, _) = read_rdb_length(&data, index);
                let (_, i, _) = read_rdb_length(&data, i);
                index = i;
            }
            0xFC => {
                // expire time milliseconds
                if index + 8 > data.len() { break; }
                expires_unix_ms = Some(u64::from_le_bytes(data[index..index+8].try_into().unwrap()));
                index += 8;
            }
            0xFD => {
                // expire time seconds
                if index + 4 > data.len() { break; }
                let secs = u32::from_le_bytes(data[index..index+4].try_into().unwrap()) as u64;
                expires_unix_ms = Some(secs * 1000);
                index += 4;
            }
            0x00 => {
                // string value type
                let (key, i) = read_rdb_string(&data, index);
                let (value, i) = read_rdb_string(&data, i);
                index = i;

                let expires_at = expires_unix_ms.and_then(unix_ms_to_instant);

                if expires_unix_ms.is_none() || expires_at.is_some() {
                    db.set_string(&key, value, expires_at);
                }
                expires_unix_ms = None;
            }
            _ => {
                // unsupported type — stop
                break;
            }
        }
    }
}

fn read_rdb_length(data: &[u8], index: usize) -> (u64, usize, bool) {
    let first = data[index];
    let mode = (first & 0b1100_0000) >> 6;

    match mode {
        0 => ((first & 0b0011_1111) as u64, index + 1, false),
        1 => {
            let second = data[index + 1];
            let value = (((first & 0b0011_1111) as u64) << 8) | second as u64;
            (value, index + 2, false)
        }
        2 => {
            let value = u32::from_be_bytes(data[index+1..index+5].try_into().unwrap()) as u64;
            (value, index + 5, false)
        }
        3 => ((first & 0b0011_1111) as u64, index + 1, true), // encoded
        _ => unreachable!(),
    }
}

fn read_rdb_string(data: &[u8], index: usize) -> (String, usize) {
    let (value, index, is_encoded) = read_rdb_length(data, index);

    if is_encoded {
        match value {
            0 => {
                let n = i8::from_le_bytes([data[index]]);
                (n.to_string(), index + 1)
            }
            1 => {
                let n = i16::from_le_bytes(data[index..index+2].try_into().unwrap());
                (n.to_string(), index + 2)
            }
            2 => {
                let n = i32::from_le_bytes(data[index..index+4].try_into().unwrap());
                (n.to_string(), index + 4)
            }
            _ => ("".to_string(), index),
        }
    } else {
        let len = value as usize;
        let s = String::from_utf8_lossy(&data[index..index+len]).into_owned();
        (s, index + len)
    }
}

// ===== AOF =====

pub struct AofPaths {
    pub dir: PathBuf,
    pub incr_file: PathBuf,
    pub manifest_file: PathBuf,
}

pub fn initialize_aof(cfg: &ServerConfig) {
    if !cfg.appendonly { return; }

    let dir = cfg.aof_dir_path();
    fs::create_dir_all(&dir).ok();

    let manifest = dir.join(cfg.aof_manifest_file_name());
    let incr = dir.join(cfg.aof_incr_file_name());

    // If manifest already has entries, don't recreate
    if manifest.exists() {
        if let Ok(content) = fs::read_to_string(&manifest) {
            if !content.trim().is_empty() { return; }
        }
    }

    // Create empty incr file
    OpenOptions::new().create(true).append(true).open(&incr).ok();

    // Write manifest
    let manifest_content = format!(
        "file {} seq 1 type i\n",
        cfg.aof_incr_file_name()
    );
    fs::write(&manifest, manifest_content).ok();
}

pub fn get_aof_paths(cfg: &ServerConfig) -> Option<AofPaths> {
    if !cfg.appendonly { return None; }
    let dir = cfg.aof_dir_path();
    let manifest = dir.join(cfg.aof_manifest_file_name());
    let incr = aof_incr_path_from_manifest(cfg, &dir).unwrap_or_else(|| dir.join(cfg.aof_incr_file_name()));
    Some(AofPaths { dir, incr_file: incr, manifest_file: manifest })
}

fn aof_incr_path_from_manifest(cfg: &ServerConfig, dir: &PathBuf) -> Option<PathBuf> {
    let manifest = dir.join(cfg.aof_manifest_file_name());
    let content = fs::read_to_string(&manifest).ok()?;

    let mut incr_entries: Vec<(u64, String)> = vec![];
    for line in content.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() != 6 { continue; }
        if parts[4] != "type" || parts[5] != "i" { continue; }
        let seq: u64 = parts[3].parse().ok()?;
        incr_entries.push((seq, parts[1].to_string()));
    }
    incr_entries.sort_by_key(|(seq, _)| *seq);
    incr_entries.last().map(|(_, name)| dir.join(name))
}

pub fn append_to_aof(paths: &AofPaths, raw: &[u8]) {
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(&paths.incr_file) {
        f.write_all(raw).ok();
    }
}

pub fn replay_aof(config: &Arc<Mutex<ServerConfig>>, db: &Arc<Mutex<Db>>) {
    let cfg = config.lock().unwrap();
    if !cfg.appendonly { return; }

    let dir = cfg.aof_dir_path();
    let manifest = dir.join(cfg.aof_manifest_file_name());
    drop(cfg);

    let cfg = config.lock().unwrap();
    let replay_paths = collect_replay_paths(&cfg, &dir);
    drop(cfg);

    for path in &replay_paths {
        let data = match fs::read(path) {
            Ok(d) => d,
            Err(_) => continue,
        };
        if data.is_empty() { continue; }

        let mut buf = Vec::new();
        let commands = extract_resp_commands(&mut buf, &data);
        let mut db = db.lock().unwrap();
        for (parts, _raw) in commands {
            if parts.is_empty() { continue; }
            if is_aof_write_command(&parts[0]) {
                apply_replicated_write_internal(&mut db, &parts);
            }
        }
    }
}

fn collect_replay_paths(cfg: &ServerConfig, dir: &PathBuf) -> Vec<PathBuf> {
    let manifest = dir.join(cfg.aof_manifest_file_name());
    let content = match fs::read_to_string(&manifest) {
        Ok(c) => c,
        Err(_) => return vec![dir.join(cfg.aof_incr_file_name())],
    };

    let mut entries: Vec<(u64, PathBuf)> = vec![];
    for line in content.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() != 6 { continue; }
        let seq: u64 = match parts[3].parse() { Ok(s) => s, Err(_) => continue };
        entries.push((seq, dir.join(parts[1])));
    }
    entries.sort_by_key(|(seq, _)| *seq);
    entries.into_iter().map(|(_, p)| p).collect()
}

pub fn is_aof_write_command(cmd: &str) -> bool {
    matches!(
        cmd.to_uppercase().as_str(),
        "SET" | "INCR" | "RPUSH" | "LPUSH" | "LPOP" | "XADD" | "ZADD" | "ZREM" | "GEOADD"
    )
}

/// Minimal replicated write for AOF replay — mirrors Python's apply_replicated_write
pub fn apply_replicated_write_internal(db: &mut Db, parts: &[String]) {
    if parts.is_empty() { return; }
    let command = parts[0].to_uppercase();

    match command.as_str() {
        "SET" if parts.len() >= 3 => {
            let key = &parts[1];
            let value = parts[2].clone();
            let expires_at = parse_set_expiry(parts);
            db.set_string(key, value, expires_at);
        }
        "INCR" if parts.len() >= 2 => {
            db.incr(&parts[1]).ok();
        }
        "RPUSH" if parts.len() >= 3 => {
            let key = &parts[1];
            let values = &parts[2..];
            if let Ok(list) = db.get_or_create_list(key) {
                list.extend(values.iter().cloned());
            }
            db.touch(key);
        }
        "LPUSH" if parts.len() >= 3 => {
            let key = &parts[1];
            let values = &parts[2..];
            if let Ok(list) = db.get_or_create_list(key) {
                for v in values { list.insert(0, v.clone()); }
            }
            db.touch(key);
        }
        "LPOP" if parts.len() >= 2 => {
            let count = parts.get(2).and_then(|s| s.parse().ok());
            db.lpop(&parts[1], count);
        }
        "XADD" if parts.len() >= 5 => {
            xadd_internal(db, parts);
        }
        "ZADD" if parts.len() >= 4 => {
            zadd_internal(db, parts);
        }
        "ZREM" if parts.len() >= 3 => {
            zrem_internal(db, parts);
        }
        "GEOADD" if parts.len() >= 5 => {
            geoadd_internal(db, parts);
        }
        _ => {}
    }
}

pub fn parse_set_expiry(parts: &[String]) -> Option<std::time::Instant> {
    if parts.len() < 5 { return None; }
    let option = parts[3].to_uppercase();
    let value: u64 = parts[4].parse().ok()?;
    match option.as_str() {
        "PX" => Some(std::time::Instant::now() + std::time::Duration::from_millis(value)),
        "EX" => Some(std::time::Instant::now() + std::time::Duration::from_secs(value)),
        _ => None,
    }
}

fn xadd_internal(db: &mut Db, parts: &[String]) {
    use crate::db::generate_stream_id;
    use crate::types::StreamEntry;

    let key = &parts[1];
    let id_token = &parts[2];
    let field_values = &parts[3..];
    if field_values.len() % 2 != 0 { return; }

    if db.get_or_create_stream(key).is_err() { return; }

    let entry_id = {
        let entry = match db.store.get_mut(key) {
            Some(StoreValue::StreamVal(e)) => e,
            _ => return,
        };

        if id_token == "*" {
            generate_stream_id(entry, None)
        } else if let Some(parsed) = parse_stream_id(id_token) {
            use crate::db::StreamId;
            match parsed {
                StreamId::PartialMs(ms) => generate_stream_id(entry, Some(ms)),
                StreamId::Full(ms, seq) => {
                    entry.last_ms = ms;
                    entry.last_seq = seq;
                    id_token.clone()
                }
                _ => return,
            }
        } else { return; }
    };

    if let Some(StoreValue::StreamVal(e)) = db.store.get_mut(key) {
        let mut fields = std::collections::HashMap::new();
        for i in (0..field_values.len()).step_by(2) {
            fields.insert(field_values[i].clone(), field_values[i+1].clone());
        }
        e.value.push(crate::types::StreamItem { id: entry_id, fields });
    }
    db.touch(key);
}

fn zadd_internal(db: &mut Db, parts: &[String]) {
    let key = &parts[1];
    let score_members = &parts[2..];
    if score_members.len() % 2 != 0 { return; }
    if db.get_or_create_zset(key).is_err() { return; }
    if let Some(StoreValue::ZSetVal(e)) = db.store.get_mut(key) {
        for i in (0..score_members.len()).step_by(2) {
            let score: f64 = match score_members[i].parse() { Ok(s) => s, Err(_) => return };
            e.scores.insert(score_members[i+1].clone(), score);
        }
    }
    db.touch(key);
}

fn zrem_internal(db: &mut Db, parts: &[String]) {
    let key = &parts[1];
    let removed: usize;
    if let Some(StoreValue::ZSetVal(e)) = db.store.get_mut(key) {
        let before = e.scores.len();
        for m in &parts[2..] {
            e.scores.remove(m);
            e.geo.remove(m);
        }
        removed = before - e.scores.len();
    } else { return; }

    if removed > 0 {
        db.touch(key);
        let empty = db.store.get(key).map(|e| match e { StoreValue::ZSetVal(z) => z.scores.is_empty(), _ => false }).unwrap_or(false);
        if empty { db.store.remove(key); }
    }
}

fn geoadd_internal(db: &mut Db, parts: &[String]) {
    use crate::geo::{validate_geo_coordinates, calculate_geo_score};
    let key = &parts[1];
    let triples = &parts[2..];
    if triples.len() % 3 != 0 { return; }
    if db.get_or_create_zset(key).is_err() { return; }
    if let Some(StoreValue::ZSetVal(e)) = db.store.get_mut(key) {
        for i in (0..triples.len()).step_by(3) {
            let lon: f64 = match triples[i].parse() { Ok(v) => v, Err(_) => return };
            let lat: f64 = match triples[i+1].parse() { Ok(v) => v, Err(_) => return };
            let member = &triples[i+2];
            if !validate_geo_coordinates(lon, lat) { return; }
            e.scores.insert(member.clone(), calculate_geo_score(lon, lat));
            e.geo.insert(member.clone(), (lon, lat));
        }
    }
    db.touch(key);
}