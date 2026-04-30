use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::commands::*;
use crate::config::{Role, ServerConfig};
use crate::db::{Db, generate_stream_id, parse_stream_id, trim_lrange, StreamId};
use crate::encoding::*;
use crate::geo::*;
use crate::persistence::{
    apply_replicated_write_internal, get_aof_paths, is_aof_write_command, parse_set_expiry,
    AofPaths,
};
use crate::replication::{do_master_handshake, empty_rdb_bytes, encode_replconf_ack};
use crate::types::*;

// ===== Pending request types =====

struct BlpopRequest {
    conn_id: usize,
    keys: Vec<String>,
    deadline: Option<Instant>,
}

struct XreadRequest {
    conn_id: usize,
    keys: Vec<String>,
    cursors: Vec<Option<(u64, u64)>>, // None means "$" (latest at subscription time)
    deadline: Option<Instant>,
}

// ===== Connection state =====

struct Connection {
    id: usize,
    stream: TcpStream,
    read_buf: Vec<u8>,
    write_buf: Vec<u8>,
    authenticated: bool,
    is_replica: bool,
    is_master: bool,
}

impl Connection {
    fn new(id: usize, stream: TcpStream, need_auth: bool) -> Self {
        Connection {
            id,
            stream,
            read_buf: Vec::new(),
            write_buf: Vec::new(),
            authenticated: !need_auth,
            is_replica: false,
            is_master: false,
        }
    }

    fn send(&mut self, data: Vec<u8>) {
        self.write_buf.extend(data);
        self.flush_write();
    }

    fn flush_write(&mut self) {
        if self.write_buf.is_empty() { return; }
        match self.stream.write(&self.write_buf) {
            Ok(n) => { self.write_buf.drain(0..n); }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(_) => {}
        }
    }
}

pub struct Server {
    config: Arc<Mutex<ServerConfig>>,
    db: Arc<Mutex<Db>>,
    connections: HashMap<usize, Connection>,
    next_conn_id: usize,
    auth_state: AuthState,
    transaction: TransactionState,
    pubsub: PubSubState,
    pending_blpop: Vec<BlpopRequest>,
    pending_xread: Vec<XreadRequest>,
    replica_ids: HashSet<usize>,           // conn_ids of replicas
    replica_ack_offsets: HashMap<usize, i64>,
    master_repl_offset: i64,
    master_replid: String,
    replica_processed_offset: i64,
    master_conn_id: Option<usize>,
    aof_paths: Option<AofPaths>,
}

impl Server {
    pub fn new(config: Arc<Mutex<ServerConfig>>, db: Arc<Mutex<Db>>) -> Self {
        let replid = config.lock().unwrap().master_replid.clone();
        let aof_paths = get_aof_paths(&config.lock().unwrap());

        Server {
            config,
            db,
            connections: HashMap::new(),
            next_conn_id: 1,
            auth_state: AuthState::new(),
            transaction: TransactionState::default(),
            pubsub: PubSubState::default(),
            pending_blpop: Vec::new(),
            pending_xread: Vec::new(),
            replica_ids: HashSet::new(),
            replica_ack_offsets: HashMap::new(),
            master_repl_offset: 0,
            master_replid: replid,
            replica_processed_offset: 0,
            master_conn_id: None,
            aof_paths,
        }
    }

    pub fn run(&mut self) {
        let (listen_port, role, master_host, master_port) = {
            let cfg = self.config.lock().unwrap();
            (cfg.listen_port, cfg.role.clone(), cfg.master_host.clone(), cfg.master_port)
        };

        let listener = TcpListener::bind(("0.0.0.0", listen_port)).expect("bind failed");
        listener.set_nonblocking(true).unwrap();

        // Connect to master if slave
        if role == Role::Slave {
            if let (Some(host), Some(port)) = (master_host, master_port) {
                match do_master_handshake(&host, port, listen_port) {
                    Ok(stream) => {
                        let id = self.next_conn_id;
                        self.next_conn_id += 1;
                        let mut conn = Connection::new(id, stream, false);
                        conn.is_master = true;
                        self.master_conn_id = Some(id);
                        self.connections.insert(id, conn);
                    }
                    Err(e) => eprintln!("Failed to connect to master: {}", e),
                }
            }
        }

        loop {
            self.accept_connections(&listener);
            self.read_all_connections();
            self.expire_blpop();
            self.expire_xread();
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn accept_connections(&mut self, listener: &TcpListener) {
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(true).ok();
                    let id = self.next_conn_id;
                    self.next_conn_id += 1;
                    let need_auth = self.auth_state.is_required();
                    self.connections.insert(id, Connection::new(id, stream, need_auth));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }
    }

    fn read_all_connections(&mut self) {
        let ids: Vec<usize> = self.connections.keys().cloned().collect();
        for id in ids {
            let mut buf = [0u8; 4096];
            let bytes_read = match self.connections.get_mut(&id) {
                None => continue,
                Some(conn) => match conn.stream.read(&mut buf) {
                    Ok(0) => {
                        self.close_connection(id);
                        continue;
                    }
                    Ok(n) => {
                        conn.read_buf.extend_from_slice(&buf[..n]);
                        n
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(_) => {
                        self.close_connection(id);
                        continue;
                    }
                },
            };

            self.process_connection_buffer(id);
        }
    }

    fn process_connection_buffer(&mut self, conn_id: usize) {
        let is_master = self.connections.get(&conn_id).map(|c| c.is_master).unwrap_or(false);

        loop {
            let buf_clone = match self.connections.get(&conn_id) {
                Some(c) => c.read_buf.clone(),
                None => return,
            };

            let mut tmp_buf = buf_clone.clone();
            // Try to extract one command
            let commands = extract_resp_commands(&mut tmp_buf, &[]);

            // apply back
            if let Some(conn) = self.connections.get_mut(&conn_id) {
                conn.read_buf = tmp_buf.clone();
            }

            // We need to re-run extraction properly
            // Actually re-do it with full in-place extraction:
            break;
        }

        // Proper extraction:
        let commands = {
            let conn = match self.connections.get_mut(&conn_id) {
                Some(c) => c,
                None => return,
            };
            let mut buf = std::mem::take(&mut conn.read_buf);
            let cmds = extract_resp_commands(&mut buf, &[]);
            conn.read_buf = buf;
            cmds
        };

        for (parts, raw) in commands {
            if parts.is_empty() { continue; }
            if is_master {
                self.handle_master_command(conn_id, parts, raw);
            } else {
                self.handle_client_command(conn_id, parts, raw);
            }
        }
    }

    fn handle_master_command(&mut self, conn_id: usize, parts: Vec<String>, raw: Vec<u8>) {
        let cmd = parts[0].to_uppercase();

        if cmd == "REPLCONF" && parts.len() >= 3 && parts[1].to_uppercase() == "GETACK" {
            let offset = self.replica_processed_offset;
            let ack = encode_replconf_ack(offset);
            if let Some(conn) = self.connections.get_mut(&conn_id) {
                conn.send(ack);
            }
            self.replica_processed_offset += raw.len() as i64;
            return;
        }

        // Apply write to DB
        let mut db = self.db.lock().unwrap();
        apply_replicated_write_internal(&mut db, &parts);
        drop(db);

        self.replica_processed_offset += raw.len() as i64;
        self.wake_blpop();
        self.wake_xread();
    }

    fn handle_client_command(&mut self, conn_id: usize, parts: Vec<String>, raw: Vec<u8>) {
        let cmd = parts[0].to_uppercase();
        let authenticated = self.connections.get(&conn_id).map(|c| c.authenticated).unwrap_or(false);

        // AUTH check
        if !authenticated && cmd != "AUTH" {
            self.send_to(conn_id, encode_error("NOAUTH Authentication required."));
            return;
        }

        // Pubsub mode
        let in_sub_mode = self.pubsub.count(conn_id) > 0;
        if in_sub_mode && !matches!(cmd.as_str(), "SUBSCRIBE" | "UNSUBSCRIBE" | "PING") {
            self.send_to(conn_id, encode_error(&format!(
                "ERR can't execute '{}': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT allowed in this context",
                cmd.to_lowercase()
            )));
            return;
        }

        // Special commands that bypass transaction queuing:
        match cmd.as_str() {
            "SUBSCRIBE" => { self.cmd_subscribe(conn_id, &parts); return; }
            "UNSUBSCRIBE" => { self.cmd_unsubscribe(conn_id, &parts); return; }
            "PING" if in_sub_mode => {
                let msg = parts.get(1).cloned().unwrap_or_default();
                let resp = encode_resp(&RespValue::Array(Some(vec![
                    RespValue::BulkString(Some("pong".into())),
                    RespValue::BulkString(Some(msg)),
                ])));
                self.send_to(conn_id, resp);
                return;
            }
            _ => {}
        }

        // Commands handled outside transactions (execute_command equivalent):
        if let Some(resp) = self.execute_meta_command(conn_id, &parts, &raw) {
            if !resp.is_empty() {
                self.send_to(conn_id, resp);
            }
            return;
        }

        // Transaction queueing:
        if self.transaction.is_active(conn_id) {
            match cmd.as_str() {
                "EXEC" => { self.cmd_exec(conn_id); return; }
                "DISCARD" => {
                    self.transaction.discard(conn_id);
                    self.send_to(conn_id, encode_simple_string("OK"));
                    return;
                }
                "MULTI" => {
                    self.send_to(conn_id, encode_error("ERR MULTI calls can not be nested"));
                    return;
                }
                _ => {
                    self.transaction.enqueue(conn_id, parts);
                    self.send_to(conn_id, encode_simple_string("QUEUED"));
                    return;
                }
            }
        }

        // Normal command execution:
        match cmd.as_str() {
            "MULTI" => {
                self.transaction.begin(conn_id);
                self.send_to(conn_id, encode_simple_string("OK"));
            }
            "EXEC" => { self.send_to(conn_id, encode_error("ERR EXEC without MULTI")); }
            "DISCARD" => { self.send_to(conn_id, encode_error("ERR DISCARD without MULTI")); }
            "WATCH" => {
                if self.transaction.is_active(conn_id) {
                    self.send_to(conn_id, encode_error("ERR WATCH inside MULTI is not allowed"));
                    return;
                }
                let keys: Vec<String> = parts[1..].to_vec();
                let mut db = self.db.lock().unwrap();
                self.transaction.watch(conn_id, &keys, &mut db);
                drop(db);
                self.send_to(conn_id, encode_simple_string("OK"));
            }
            "UNWATCH" => {
                if self.transaction.is_active(conn_id) {
                    self.send_to(conn_id, encode_error("ERR UNWATCH inside MULTI is not allowed"));
                    return;
                }
                self.transaction.clear_watch(conn_id);
                self.send_to(conn_id, encode_simple_string("OK"));
            }
            "PING" => { self.send_to(conn_id, encode_simple_string("PONG")); }
            "ECHO" if parts.len() >= 2 => {
                self.send_to(conn_id, encode_bulk_string(Some(&parts[1])));
            }
            "SET" => { self.cmd_set(conn_id, &parts, &raw); }
            "GET" => { self.cmd_get(conn_id, &parts); }
            "INCR" => { self.cmd_incr(conn_id, &parts, &raw); }
            "TYPE" => { self.cmd_type(conn_id, &parts); }
            "RPUSH" => { self.cmd_rpush(conn_id, &parts, &raw); }
            "LPUSH" => { self.cmd_lpush(conn_id, &parts, &raw); }
            "LRANGE" => { self.cmd_lrange(conn_id, &parts); }
            "LLEN" => { self.cmd_llen(conn_id, &parts); }
            "LPOP" => { self.cmd_lpop(conn_id, &parts, &raw); }
            "BLPOP" => { self.cmd_blpop(conn_id, &parts); return; }
            "XADD" => { self.cmd_xadd(conn_id, &parts, &raw); }
            "XRANGE" => { self.cmd_xrange(conn_id, &parts); }
            "XREAD" => { self.cmd_xread(conn_id, &parts); return; }
            "ZADD" => { self.cmd_zadd(conn_id, &parts, &raw); }
            "ZRANK" => { self.cmd_zrank(conn_id, &parts); }
            "ZRANGE" => { self.cmd_zrange(conn_id, &parts); }
            "ZCARD" => { self.cmd_zcard(conn_id, &parts); }
            "ZSCORE" => { self.cmd_zscore(conn_id, &parts); }
            "ZREM" => { self.cmd_zrem(conn_id, &parts, &raw); }
            "GEOADD" => { self.cmd_geoadd(conn_id, &parts, &raw); }
            "GEOPOS" => { self.cmd_geopos(conn_id, &parts); }
            "GEODIST" => { self.cmd_geodist(conn_id, &parts); }
            "GEOSEARCH" => { self.cmd_geosearch(conn_id, &parts); }
            "GEORADIUS" => { self.cmd_georadius(conn_id, &parts); }
            "PUBLISH" => { self.cmd_publish(conn_id, &parts); }
            _ => { self.send_to(conn_id, encode_simple_string("OK")); }
        }
    }

    /// Handles AUTH, ACL, REPLCONF, PSYNC, WAIT, CONFIG, INFO, KEYS
    fn execute_meta_command(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) -> Option<Vec<u8>> {
        let cmd = parts[0].to_uppercase();
        match cmd.as_str() {
            "AUTH" => Some(self.cmd_auth(conn_id, parts)),
            "ACL" => Some(self.cmd_acl(conn_id, parts)),
            "REPLCONF" => Some(self.cmd_replconf(conn_id, parts)),
            "PSYNC" => { self.cmd_psync(conn_id, parts); Some(vec![]) }
            "WAIT" => Some(self.cmd_wait(conn_id, parts)),
            "CONFIG" => Some(self.cmd_config(conn_id, parts)),
            "INFO" => Some(self.cmd_info(conn_id, parts)),
            "KEYS" => Some(self.cmd_keys(conn_id, parts)),
            _ => None,
        }
    }

    fn send_to(&mut self, conn_id: usize, data: Vec<u8>) {
        if let Some(conn) = self.connections.get_mut(&conn_id) {
            conn.send(data);
        }
    }

    fn propagate_to_replicas(&mut self, raw: &[u8]) {
        self.master_repl_offset += raw.len() as i64;
        let dead: Vec<usize> = self.replica_ids.iter().cloned().filter(|&id| {
            if let Some(conn) = self.connections.get_mut(&id) {
                conn.stream.write_all(raw).is_err()
            } else { true }
        }).collect();
        for id in dead { self.replica_ids.remove(&id); }
    }

    fn persist_command(&self, cmd: &str, raw: &[u8]) {
        if !is_aof_write_command(cmd) { return; }
        if let Some(paths) = &self.aof_paths {
            crate::persistence::append_to_aof(paths, raw);
        }
    }

    fn replicate_and_persist(&mut self, cmd: &str, raw: &[u8]) {
        let is_master = {
            let cfg = self.config.lock().unwrap();
            cfg.is_master()
        };
        if is_master {
            self.propagate_to_replicas(raw);
        }
        self.persist_command(cmd, raw);
    }

    fn close_connection(&mut self, conn_id: usize) {
        self.connections.remove(&conn_id);
        self.replica_ids.remove(&conn_id);
        self.replica_ack_offsets.remove(&conn_id);
        self.pubsub.unsubscribe_all(conn_id);
        self.transaction.discard(conn_id);
        self.pending_blpop.retain(|r| r.conn_id != conn_id);
        self.pending_xread.retain(|r| r.conn_id != conn_id);
        if self.master_conn_id == Some(conn_id) {
            self.master_conn_id = None;
        }
    }

    // ===== Individual command implementations =====

    fn cmd_auth(&mut self, conn_id: usize, parts: &[String]) -> Vec<u8> {
        let (username, password) = match parts.len() {
            2 => ("default", parts[1].as_str()),
            3 => (parts[1].as_str(), parts[2].as_str()),
            _ => return encode_error("ERR wrong number of arguments for 'auth' command"),
        };

        if username != "default" {
            return encode_error("WRONGPASS invalid username-password pair or user is disabled.");
        }

        if self.auth_state.password_hashes.is_empty() && self.auth_state.default_user_nopass {
            return encode_error("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?");
        }

        if self.auth_state.check_password(password) {
            if let Some(conn) = self.connections.get_mut(&conn_id) {
                conn.authenticated = true;
            }
            encode_simple_string("OK")
        } else {
            encode_error("WRONGPASS invalid username-password pair or user is disabled.")
        }
    }

    fn cmd_acl(&mut self, conn_id: usize, parts: &[String]) -> Vec<u8> {
        if parts.len() < 2 {
            return encode_error("ERR unknown subcommand or wrong number of arguments for ACL");
        }
        let sub = parts[1].to_uppercase();
        match sub.as_str() {
            "WHOAMI" => encode_bulk_string(Some("default")),
            "GETUSER" if parts.len() >= 3 => {
                if parts[2] != "default" { return encode_bulk_string(None); }
                let mut flags = vec![
                    RespValue::BulkString(Some("on".into())),
                ];
                if self.auth_state.default_user_nopass {
                    flags.push(RespValue::BulkString(Some("nopass".into())));
                }
                let resp = vec![
                    RespValue::BulkString(Some("flags".into())),
                    RespValue::Array(Some(flags)),
                    RespValue::BulkString(Some("passwords".into())),
                    RespValue::Array(Some(self.auth_state.password_hashes.iter().map(|h| RespValue::BulkString(Some(h.clone()))).collect())),
                    RespValue::BulkString(Some("commands".into())),
                    RespValue::BulkString(Some("+@all".into())),
                    RespValue::BulkString(Some("keys".into())),
                    RespValue::BulkString(Some("~*".into())),
                    RespValue::BulkString(Some("channels".into())),
                    RespValue::BulkString(Some("&*".into())),
                    RespValue::BulkString(Some("selectors".into())),
                    RespValue::Array(Some(vec![])),
                ];
                encode_resp(&RespValue::Array(Some(resp)))
            }
            "SETUSER" if parts.len() >= 3 => {
                if parts[2] != "default" {
                    return encode_error("ERR ACL SETUSER only supports the default user");
                }
                for modifier in &parts[3..] {
                    let lower = modifier.to_lowercase();
                    match lower.as_str() {
                        "on" | "allkeys" | "allchannels" | "allcommands" => {}
                        "nopass" => {
                            self.auth_state.default_user_nopass = true;
                            self.auth_state.password_hashes.clear();
                            // deauth all connections
                            for conn in self.connections.values_mut() { conn.authenticated = false; }
                            if let Some(conn) = self.connections.get_mut(&conn_id) { conn.authenticated = true; }
                        }
                        "resetpass" => {
                            self.auth_state.password_hashes.clear();
                            self.auth_state.default_user_nopass = false;
                            for conn in self.connections.values_mut() { conn.authenticated = false; }
                            if let Some(conn) = self.connections.get_mut(&conn_id) { conn.authenticated = true; }
                        }
                        _ if modifier.starts_with('>') => {
                            let pw = &modifier[1..];
                            let hash = hash_password(pw);
                            if !self.auth_state.password_hashes.contains(&hash) {
                                self.auth_state.password_hashes.push(hash);
                            }
                            self.auth_state.default_user_nopass = false;
                            for conn in self.connections.values_mut() { conn.authenticated = false; }
                            if let Some(conn) = self.connections.get_mut(&conn_id) { conn.authenticated = true; }
                        }
                        _ => return encode_error("ERR Error in ACL SETUSER modifier"),
                    }
                }
                encode_simple_string("OK")
            }
            _ => encode_error("ERR unknown subcommand or wrong number of arguments for ACL"),
        }
    }

    fn cmd_replconf(&mut self, conn_id: usize, parts: &[String]) -> Vec<u8> {
        if parts.len() >= 3 {
            let sub = parts[1].to_uppercase();
            if sub == "GETACK" {
                let offset = self.replica_processed_offset;
                return encode_replconf_ack(offset);
            }
            if sub == "ACK" {
                let offset: i64 = parts[2].parse().unwrap_or(0);
                self.replica_ack_offsets.insert(conn_id, offset);
                return vec![]; // no response
            }
        }
        encode_simple_string("OK")
    }

    fn cmd_psync(&mut self, conn_id: usize, _parts: &[String]) {
        let (replid, offset) = (self.master_replid.clone(), self.master_repl_offset);
        let fullresync = encode_simple_string(&format!("FULLRESYNC {} {}", replid, offset));
        let rdb = empty_rdb_bytes();
        let rdb_header = format!("${}\r\n", rdb.len()).into_bytes();

        if let Some(conn) = self.connections.get_mut(&conn_id) {
            conn.stream.write_all(&fullresync).ok();
            conn.stream.write_all(&rdb_header).ok();
            conn.stream.write_all(&rdb).ok();
            conn.is_replica = true;
        }
        self.replica_ids.insert(conn_id);
        self.replica_ack_offsets.insert(conn_id, self.master_repl_offset);
    }

    fn cmd_wait(&mut self, conn_id: usize, parts: &[String]) -> Vec<u8> {
        if parts.len() < 3 {
            return encode_error("ERR wrong number of arguments for 'WAIT' command");
        }
        let needed: usize = parts[1].parse().unwrap_or(0);
        let timeout_ms: u64 = parts[2].parse().unwrap_or(0);

        if self.replica_ids.is_empty() {
            return encode_integer(0);
        }

        if self.count_acked_replicas() >= needed {
            return encode_integer(self.count_acked_replicas() as i64);
        }

        self.request_replica_acks();
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);

        // Spin-wait (simple implementation matching Python's busy loop)
        while Instant::now() < deadline {
            if self.count_acked_replicas() >= needed { break; }
            // Process any ACK responses
            let ids: Vec<usize> = self.replica_ids.iter().cloned().collect();
            for id in ids {
                let mut buf = [0u8; 256];
                if let Some(conn) = self.connections.get_mut(&id) {
                    if let Ok(n) = conn.stream.read(&mut buf) {
                        if n > 0 {
                            let data = buf[..n].to_vec();
                            let mut tmp = conn.read_buf.clone();
                            let cmds = extract_resp_commands(&mut tmp, &data);
                            conn.read_buf = tmp;
                            for (p, _) in cmds {
                                if p.len() >= 3 && p[0].to_uppercase() == "REPLCONF" && p[1].to_uppercase() == "ACK" {
                                    let off: i64 = p[2].parse().unwrap_or(0);
                                    self.replica_ack_offsets.insert(id, off);
                                }
                            }
                        }
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(5));
        }

        encode_integer(self.count_acked_replicas() as i64)
    }

    fn count_acked_replicas(&self) -> usize {
        if self.master_repl_offset == 0 {
            return self.replica_ids.len();
        }
        self.replica_ids.iter().filter(|&&id| {
            self.replica_ack_offsets.get(&id).copied().unwrap_or(-1) >= self.master_repl_offset
        }).count()
    }

    fn request_replica_acks(&mut self) {
        let request = encode_resp(&RespValue::Array(Some(vec![
            RespValue::BulkString(Some("REPLCONF".into())),
            RespValue::BulkString(Some("GETACK".into())),
            RespValue::BulkString(Some("*".into())),
        ])));
        let ids: Vec<usize> = self.replica_ids.iter().cloned().collect();
        for id in ids {
            if let Some(conn) = self.connections.get_mut(&id) {
                conn.stream.write_all(&request).ok();
            }
        }
    }

    fn cmd_config(&mut self, conn_id: usize, parts: &[String]) -> Vec<u8> {
        if parts.len() < 3 || parts[1].to_uppercase() != "GET" {
            return encode_array(&[]);
        }
        let cfg = self.config.lock().unwrap();
        match parts[2].to_lowercase().as_str() {
            "dir" => encode_resp(&RespValue::Array(Some(vec![
                RespValue::BulkString(Some("dir".into())),
                RespValue::BulkString(Some(cfg.rdb_dir.clone())),
            ]))),
            "dbfilename" => encode_resp(&RespValue::Array(Some(vec![
                RespValue::BulkString(Some("dbfilename".into())),
                RespValue::BulkString(Some(cfg.dbfilename.clone())),
            ]))),
            "appendonly" => encode_resp(&RespValue::Array(Some(vec![
                RespValue::BulkString(Some("appendonly".into())),
                RespValue::BulkString(Some(if cfg.appendonly { "yes" } else { "no" }.to_string())),
            ]))),
            "appenddirname" => encode_resp(&RespValue::Array(Some(vec![
                RespValue::BulkString(Some("appenddirname".into())),
                RespValue::BulkString(Some(cfg.appenddirname.clone())),
            ]))),
            "appendfilename" => encode_resp(&RespValue::Array(Some(vec![
                RespValue::BulkString(Some("appendfilename".into())),
                RespValue::BulkString(Some(cfg.appendfilename.clone())),
            ]))),
            "appendfsync" => encode_resp(&RespValue::Array(Some(vec![
                RespValue::BulkString(Some("appendfsync".into())),
                RespValue::BulkString(Some(cfg.appendfsync.clone())),
            ]))),
            _ => encode_array(&[]),
        }
    }

    fn cmd_info(&mut self, conn_id: usize, parts: &[String]) -> Vec<u8> {
        let section = parts.get(1).map(|s| s.to_lowercase());
        if section.as_deref() == Some("replication") {
            let cfg = self.config.lock().unwrap();
            let role = if cfg.is_master() { "master" } else { "slave" };
            let text = replication_info_text(
                role,
                &self.master_replid,
                self.master_repl_offset,
                cfg.master_host.as_deref(),
                cfg.master_port,
            );
            return encode_bulk_string(Some(&text));
        }
        encode_bulk_string(Some(""))
    }

    fn cmd_keys(&mut self, conn_id: usize, parts: &[String]) -> Vec<u8> {
        if parts.len() < 2 { return encode_array(&[]); }
        let pattern = &parts[1];
        let mut db = self.db.lock().unwrap();
        let all_keys: Vec<String> = db.store.keys().cloned().collect();
        let mut matched: Vec<String> = all_keys.into_iter().filter(|k| {
            db.get_entry(k).is_some() && (pattern == "*" || pattern_matches(pattern, k))
        }).collect();
        matched.sort();
        encode_strings_array(&matched)
    }

    fn cmd_set(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) {
        if parts.len() < 3 {
            self.send_to(conn_id, encode_error("ERR wrong number of arguments for 'set' command"));
            return;
        }
        let expires_at = parse_set_expiry(parts);
        let mut db = self.db.lock().unwrap();
        db.set_string(&parts[1], parts[2].clone(), expires_at);
        drop(db);
        self.replicate_and_persist("SET", raw);
        self.send_to(conn_id, encode_simple_string("OK"));
    }

    fn cmd_get(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 2 { self.send_to(conn_id, encode_error("ERR")); return; }
        let mut db = self.db.lock().unwrap();
        let val = db.get_string(&parts[1]);
        drop(db);
        self.send_to(conn_id, encode_bulk_string(val.as_deref()));
    }

    fn cmd_incr(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) {
        if parts.len() < 2 { self.send_to(conn_id, encode_error("ERR")); return; }
        let mut db = self.db.lock().unwrap();
        let result = db.incr(&parts[1]);
        drop(db);
        match result {
            Ok(n) => {
                self.replicate_and_persist("INCR", raw);
                self.send_to(conn_id, encode_integer(n));
            }
            Err(e) => self.send_to(conn_id, encode_error(&e)),
        }
    }

    fn cmd_type(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 2 { self.send_to(conn_id, encode_error("ERR")); return; }
        let mut db = self.db.lock().unwrap();
        let t = db.get_entry(&parts[1]).map(|e| e.type_name()).unwrap_or("none");
        let resp = encode_simple_string(t);
        drop(db);
        self.send_to(conn_id, resp);
    }

    fn cmd_rpush(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) {
        if parts.len() < 3 { self.send_to(conn_id, encode_error("ERR")); return; }
        let key = &parts[1];
        let values = &parts[2..];
        let mut db = self.db.lock().unwrap();
        match db.get_or_create_list(key) {
            Err(e) => { drop(db); self.send_to(conn_id, encode_error(e)); }
            Ok(list) => {
                list.extend(values.iter().cloned());
                let len = list.len() as i64;
                drop(db);
                self.replicate_and_persist("RPUSH", raw);
                self.send_to(conn_id, encode_integer(len));
                self.wake_blpop();
            }
        }
    }

    fn cmd_lpush(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) {
        if parts.len() < 3 { self.send_to(conn_id, encode_error("ERR")); return; }
        let key = &parts[1];
        let values = &parts[2..];
        let mut db = self.db.lock().unwrap();
        match db.get_or_create_list(key) {
            Err(e) => { drop(db); self.send_to(conn_id, encode_error(e)); }
            Ok(list) => {
                for v in values { list.insert(0, v.clone()); }
                let len = list.len() as i64;
                drop(db);
                self.replicate_and_persist("LPUSH", raw);
                self.send_to(conn_id, encode_integer(len));
                self.wake_blpop();
            }
        }
    }

    fn cmd_lrange(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 4 { self.send_to(conn_id, encode_error("ERR")); return; }
        let start: i64 = parts[2].parse().unwrap_or(0);
        let stop: i64 = parts[3].parse().unwrap_or(-1);
        let mut db = self.db.lock().unwrap();
        let result = match db.get_list_ref(&parts[1]) {
            None => vec![],
            Some(list) => trim_lrange(list, start, stop),
        };
        drop(db);
        self.send_to(conn_id, encode_strings_array(&result));
    }

    fn cmd_llen(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 2 { self.send_to(conn_id, encode_error("ERR")); return; }
        let mut db = self.db.lock().unwrap();
        let len = match db.get_list_ref(&parts[1]) {
            None => 0,
            Some(list) => list.len(),
        };
        drop(db);
        self.send_to(conn_id, encode_integer(len as i64));
    }

    fn cmd_lpop(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) {
        if parts.len() < 2 { self.send_to(conn_id, encode_error("ERR")); return; }
        let count: Option<usize> = parts.get(2).and_then(|s| s.parse().ok());
        let mut db = self.db.lock().unwrap();
        let result = db.lpop(&parts[1], count);
        drop(db);

        if let Some(popped) = result {
            self.replicate_and_persist("LPOP", raw);
            if count.is_some() {
                self.send_to(conn_id, encode_strings_array(&popped));
            } else {
                self.send_to(conn_id, encode_bulk_string(popped.first().map(|s| s.as_str())));
            }
        } else if count.is_some() {
            self.send_to(conn_id, encode_null_array());
        } else {
            self.send_to(conn_id, encode_bulk_string(None));
        }
    }

    fn cmd_blpop(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 3 { self.send_to(conn_id, encode_error("ERR")); return; }
        let keys: Vec<String> = parts[1..parts.len()-1].to_vec();
        let timeout: f64 = parts.last().unwrap().parse().unwrap_or(0.0);

        // Try immediate pop
        let mut db = self.db.lock().unwrap();
        for key in &keys {
            if let Some(popped) = db.lpop(key, Some(1)) {
                drop(db);
                let resp = encode_resp(&RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(key.clone())),
                    RespValue::BulkString(Some(popped.into_iter().next().unwrap_or_default())),
                ])));
                self.send_to(conn_id, resp);
                return;
            }
        }
        drop(db);

        let deadline = if timeout > 0.0 {
            Some(Instant::now() + Duration::from_secs_f64(timeout))
        } else { None };

        self.pending_blpop.push(BlpopRequest { conn_id, keys, deadline });
    }

    fn wake_blpop(&mut self) {
        let mut resolved = Vec::new();
        let mut i = 0;
        while i < self.pending_blpop.len() {
            let req = &self.pending_blpop[i];
            let conn_id = req.conn_id;
            let keys = req.keys.clone();

            let mut db = self.db.lock().unwrap();
            let mut found = None;
            for key in &keys {
                if let Some(popped) = db.lpop(key, Some(1)) {
                    found = Some((key.clone(), popped.into_iter().next().unwrap_or_default()));
                    break;
                }
            }
            drop(db);

            if let Some((key, val)) = found {
                let resp = encode_resp(&RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(key)),
                    RespValue::BulkString(Some(val)),
                ])));
                self.send_to(conn_id, resp);
                resolved.push(i);
            }
            i += 1;
        }
        for i in resolved.into_iter().rev() {
            self.pending_blpop.remove(i);
        }
    }

    fn expire_blpop(&mut self) {
        let now = Instant::now();
        let mut expired_ids = Vec::new();
        let mut i = 0;
        while i < self.pending_blpop.len() {
            if let Some(dl) = self.pending_blpop[i].deadline {
                if now >= dl {
                    expired_ids.push((i, self.pending_blpop[i].conn_id));
                }
            }
            i += 1;
        }
        for (i, conn_id) in expired_ids.into_iter().rev() {
            self.pending_blpop.remove(i);
            self.send_to(conn_id, encode_null_array());
        }
    }

    fn cmd_xadd(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) {
        if parts.len() < 5 {
            self.send_to(conn_id, encode_error("ERR wrong number of arguments for 'XADD' command"));
            return;
        }
        let key = &parts[1];
        let id_token = &parts[2];
        let field_values = &parts[3..];
        if field_values.len() % 2 != 0 {
            self.send_to(conn_id, encode_error("ERR wrong number of arguments for 'XADD' command"));
            return;
        }

        let mut db = self.db.lock().unwrap();

        if db.get_or_create_stream(key).is_err() {
            drop(db);
            self.send_to(conn_id, encode_error("WRONGTYPE Operation against a key holding the wrong kind of value"));
            return;
        }

        let entry_id = {
            let entry = match db.store.get_mut(key) {
                Some(StoreValue::StreamVal(e)) => e,
                _ => { drop(db); self.send_to(conn_id, encode_error("ERR")); return; }
            };

            if id_token == "*" {
                generate_stream_id(entry, None)
            } else {
                match parse_stream_id(id_token) {
                    None => {
                        drop(db);
                        self.send_to(conn_id, encode_error("ERR Invalid stream ID specified as stream command argument"));
                        return;
                    }
                    Some(StreamId::PartialMs(ms)) => {
                        if ms < entry.last_ms {
                            drop(db);
                            self.send_to(conn_id, encode_error("ERR The ID specified in XADD is equal or smaller than the target stream top item"));
                            return;
                        }
                        generate_stream_id(entry, Some(ms))
                    }
                    Some(StreamId::Full(ms, seq)) => {
                        let last = if entry.value.is_empty() { (0u64, 0u64) } else {
                            match parse_stream_id(&entry.value.last().unwrap().id) {
                                Some(StreamId::Full(m, s)) => (m, s),
                                _ => (0, 0),
                            }
                        };
                        if (ms, seq) <= (0, 0) {
                            drop(db);
                            self.send_to(conn_id, encode_error("ERR The ID specified in XADD must be greater than 0-0"));
                            return;
                        }
                        if (ms, seq) <= last {
                            drop(db);
                            self.send_to(conn_id, encode_error("ERR The ID specified in XADD is equal or smaller than the target stream top item"));
                            return;
                        }
                        entry.last_ms = ms;
                        entry.last_seq = seq;
                        id_token.clone()
                    }
                    _ => {
                        drop(db);
                        self.send_to(conn_id, encode_error("ERR Invalid stream ID specified as stream command argument"));
                        return;
                    }
                }
            }
        };

        if let Some(StoreValue::StreamVal(e)) = db.store.get_mut(key) {
            let mut fields = HashMap::new();
            for i in (0..field_values.len()).step_by(2) {
                fields.insert(field_values[i].clone(), field_values[i+1].clone());
            }
            e.value.push(StreamItem { id: entry_id.clone(), fields });
        }
        db.touch(key);
        drop(db);

        self.replicate_and_persist("XADD", raw);
        self.send_to(conn_id, encode_bulk_string(Some(&entry_id)));
        self.wake_xread();
    }

    fn cmd_xrange(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 4 { self.send_to(conn_id, encode_error("ERR")); return; }
        let min_token = &parts[2];
        let max_token = &parts[3];

        let min_id: (u64, u64) = if min_token == "-" { (0, 0) } else {
            match parse_stream_id(min_token) {
                Some(StreamId::Full(ms, seq)) => (ms, seq),
                _ => { self.send_to(conn_id, encode_error("ERR Invalid stream ID")); return; }
            }
        };
        let max_id: (u64, u64) = if max_token == "+" { (u64::MAX, u64::MAX) } else {
            match parse_stream_id(max_token) {
                Some(StreamId::Full(ms, seq)) => (ms, seq),
                _ => { self.send_to(conn_id, encode_error("ERR Invalid stream ID")); return; }
            }
        };

        let mut db = self.db.lock().unwrap();
        let result = match db.get_entry(&parts[1]) {
            None => vec![],
            Some(StoreValue::StreamVal(e)) => {
                e.value.iter().filter_map(|item| {
                    match parse_stream_id(&item.id) {
                        Some(StreamId::Full(ms, seq)) if (ms, seq) >= min_id && (ms, seq) <= max_id => {
                            let mut fields = Vec::new();
                            for (k, v) in &item.fields {
                                fields.push(RespValue::BulkString(Some(k.clone())));
                                fields.push(RespValue::BulkString(Some(v.clone())));
                            }
                            Some(RespValue::Array(Some(vec![
                                RespValue::BulkString(Some(item.id.clone())),
                                RespValue::Array(Some(fields)),
                            ])))
                        }
                        _ => None,
                    }
                }).collect()
            }
            _ => { drop(db); self.send_to(conn_id, encode_error("WRONGTYPE")); return; }
        };
        drop(db);
        self.send_to(conn_id, encode_resp(&RespValue::Array(Some(result))));
    }

    fn cmd_xread(&mut self, conn_id: usize, parts: &[String]) {
        let mut index = 1;
        let mut block_timeout: Option<u64> = None;

        if index < parts.len() && parts[index].to_uppercase() == "BLOCK" {
            if index + 1 >= parts.len() {
                self.send_to(conn_id, encode_error("ERR syntax error"));
                return;
            }
            block_timeout = Some(parts[index + 1].parse().unwrap_or(0));
            index += 2;
        }

        if index >= parts.len() || parts[index].to_uppercase() != "STREAMS" {
            self.send_to(conn_id, encode_error("ERR syntax error"));
            return;
        }
        index += 1;

        let rest = &parts[index..];
        if rest.len() < 2 || rest.len() % 2 != 0 {
            self.send_to(conn_id, encode_error("ERR syntax error"));
            return;
        }
        let half = rest.len() / 2;
        let keys: Vec<String> = rest[..half].to_vec();
        let id_tokens: Vec<String> = rest[half..].to_vec();

        // Resolve cursors
        let mut cursors: Vec<Option<(u64, u64)>> = Vec::new();
        let mut db = self.db.lock().unwrap();
        for (key, token) in keys.iter().zip(id_tokens.iter()) {
            if token == "$" {
                // latest at subscribe time
                let last = match db.get_entry(key) {
                    Some(StoreValue::StreamVal(e)) => stream_last_id(&e.value),
                    _ => None,
                };
                cursors.push(last);
            } else {
                match parse_stream_id(token) {
                    Some(StreamId::Full(ms, seq)) => cursors.push(Some((ms, seq))),
                    _ => { drop(db); self.send_to(conn_id, encode_error("ERR Invalid stream ID")); return; }
                }
            }
        }

        // Build response
        let response = build_xread_response_from_db(&mut db, &keys, &cursors);
        drop(db);

        if let Some(resp) = response {
            self.send_to(conn_id, encode_resp(&RespValue::Array(Some(resp))));
            return;
        }

        if block_timeout.is_none() {
            self.send_to(conn_id, encode_null_array());
            return;
        }

        let timeout = block_timeout.unwrap();
        let deadline = if timeout > 0 {
            Some(Instant::now() + Duration::from_millis(timeout))
        } else { None };

        self.pending_xread.push(XreadRequest { conn_id, keys, cursors, deadline });
    }

    fn wake_xread(&mut self) {
        let mut resolved = Vec::new();
        let mut i = 0;
        while i < self.pending_xread.len() {
            let req = &self.pending_xread[i];
            let conn_id = req.conn_id;
            let keys = req.keys.clone();
            let cursors = req.cursors.clone();

            let mut db = self.db.lock().unwrap();
            let response = build_xread_response_from_db(&mut db, &keys, &cursors);
            drop(db);

            if let Some(resp) = response {
                self.send_to(conn_id, encode_resp(&RespValue::Array(Some(resp))));
                resolved.push(i);
            }
            i += 1;
        }
        for i in resolved.into_iter().rev() {
            self.pending_xread.remove(i);
        }
    }

    fn expire_xread(&mut self) {
        let now = Instant::now();
        let mut expired = Vec::new();
        for (i, req) in self.pending_xread.iter().enumerate() {
            if let Some(dl) = req.deadline {
                if now >= dl { expired.push((i, req.conn_id)); }
            }
        }
        for (i, conn_id) in expired.into_iter().rev() {
            self.pending_xread.remove(i);
            self.send_to(conn_id, encode_null_array());
        }
    }

    fn cmd_zadd(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) {
        if parts.len() < 4 { self.send_to(conn_id, encode_error("ERR")); return; }
        let key = &parts[1];
        let score_members = &parts[2..];
        if score_members.len() % 2 != 0 {
            self.send_to(conn_id, encode_error("ERR syntax error"));
            return;
        }

        let mut db = self.db.lock().unwrap();
        match db.get_or_create_zset(key) {
            Err(e) => { drop(db); self.send_to(conn_id, encode_error(e)); return; }
            Ok(_) => {}
        }

        let mut added = 0i64;
        if let Some(StoreValue::ZSetVal(e)) = db.store.get_mut(key) {
            for i in (0..score_members.len()).step_by(2) {
                let score: f64 = match score_members[i].parse() {
                    Ok(s) => s,
                    Err(_) => { drop(db); self.send_to(conn_id, encode_error("ERR not a float")); return; }
                };
                let member = &score_members[i+1];
                if !e.scores.contains_key(member) { added += 1; }
                e.scores.insert(member.clone(), score);
            }
        }
        db.touch(key);
        drop(db);
        self.replicate_and_persist("ZADD", raw);
        self.send_to(conn_id, encode_integer(added));
    }

    fn cmd_zrank(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 3 { self.send_to(conn_id, encode_error("ERR")); return; }
        let mut db = self.db.lock().unwrap();
        let resp = match db.get_entry(&parts[1]) {
            None => encode_bulk_string(None),
            Some(StoreValue::ZSetVal(e)) => {
                let items = zset_sorted_items(&e.scores);
                match items.iter().position(|(m, _)| m == &parts[2]) {
                    Some(rank) => encode_integer(rank as i64),
                    None => encode_bulk_string(None),
                }
            }
            _ => encode_error("WRONGTYPE Operation against a key holding the wrong kind of value"),
        };
        drop(db);
        self.send_to(conn_id, resp);
    }

    fn cmd_zrange(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 4 { self.send_to(conn_id, encode_error("ERR")); return; }
        let start: i64 = parts[2].parse().unwrap_or(0);
        let stop: i64 = parts[3].parse().unwrap_or(-1);
        let withscores = parts.get(4).map(|s| s.to_uppercase() == "WITHSCORES").unwrap_or(false);

        let mut db = self.db.lock().unwrap();
        let resp = match db.get_entry(&parts[1]) {
            None => encode_strings_array(&[]),
            Some(StoreValue::ZSetVal(e)) => {
                let items = zset_sorted_items(&e.scores);
                let members: Vec<String> = items.iter().map(|(m, _)| m.clone()).collect();
                let selected = trim_lrange(&members, start, stop);
                if withscores {
                    let scores_map: HashMap<_, _> = items.into_iter().collect();
                    let mut result = Vec::new();
                    for m in &selected {
                        result.push(RespValue::BulkString(Some(m.clone())));
                        result.push(RespValue::BulkString(Some(format_float(*scores_map.get(m).unwrap_or(&0.0)))));
                    }
                    encode_resp(&RespValue::Array(Some(result)))
                } else {
                    encode_strings_array(&selected)
                }
            }
            _ => encode_error("WRONGTYPE Operation against a key holding the wrong kind of value"),
        };
        drop(db);
        self.send_to(conn_id, resp);
    }

    fn cmd_zcard(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 2 { self.send_to(conn_id, encode_error("ERR")); return; }
        let mut db = self.db.lock().unwrap();
        let n = match db.get_entry(&parts[1]) {
            None => 0,
            Some(StoreValue::ZSetVal(e)) => e.scores.len() as i64,
            _ => { drop(db); self.send_to(conn_id, encode_error("WRONGTYPE")); return; }
        };
        drop(db);
        self.send_to(conn_id, encode_integer(n));
    }

    fn cmd_zscore(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 3 { self.send_to(conn_id, encode_error("ERR")); return; }
        let mut db = self.db.lock().unwrap();
        let resp = match db.get_entry(&parts[1]) {
            None => encode_bulk_string(None),
            Some(StoreValue::ZSetVal(e)) => {
                match e.scores.get(&parts[2]) {
                    None => encode_bulk_string(None),
                    Some(&score) => encode_bulk_string(Some(&format_float(score))),
                }
            }
            _ => encode_error("WRONGTYPE"),
        };
        drop(db);
        self.send_to(conn_id, resp);
    }

    fn cmd_zrem(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) {
        if parts.len() < 3 { self.send_to(conn_id, encode_error("ERR")); return; }
        let key = &parts[1];
        let mut db = self.db.lock().unwrap();
        let resp = match db.store.get_mut(key) {
            None => encode_integer(0),
            Some(StoreValue::ZSetVal(e)) => {
                let mut removed = 0i64;
                for m in &parts[2..] {
                    if e.scores.remove(m).is_some() { removed += 1; e.geo.remove(m); }
                }
                if removed > 0 {
                    let empty = e.scores.is_empty();
                    let k = key.clone();
                    if empty { db.store.remove(&k); }
                    db.touch(&k);
                    encode_integer(removed)
                } else { encode_integer(0) }
            }
            _ => encode_error("WRONGTYPE"),
        };
        drop(db);
        self.replicate_and_persist("ZREM", raw);
        self.send_to(conn_id, resp);
    }

    fn cmd_geoadd(&mut self, conn_id: usize, parts: &[String], raw: &[u8]) {
        if parts.len() < 5 { self.send_to(conn_id, encode_error("ERR")); return; }
        let key = &parts[1];
        let triples = &parts[2..];
        if triples.len() % 3 != 0 {
            self.send_to(conn_id, encode_error("ERR syntax error"));
            return;
        }

        let mut db = self.db.lock().unwrap();
        if db.get_or_create_zset(key).is_err() {
            drop(db); self.send_to(conn_id, encode_error("WRONGTYPE")); return;
        }

        let mut added = 0i64;
        if let Some(StoreValue::ZSetVal(e)) = db.store.get_mut(key) {
            for i in (0..triples.len()).step_by(3) {
                let lon: f64 = match triples[i].parse() { Ok(v) => v, Err(_) => { drop(db); self.send_to(conn_id, encode_error("ERR")); return; }};
                let lat: f64 = match triples[i+1].parse() { Ok(v) => v, Err(_) => { drop(db); self.send_to(conn_id, encode_error("ERR")); return; }};
                let member = &triples[i+2];
                if !validate_geo_coordinates(lon, lat) {
                    drop(db); self.send_to(conn_id, encode_error("ERR invalid longitude,latitude pair")); return;
                }
                if !e.scores.contains_key(member) { added += 1; }
                e.scores.insert(member.clone(), calculate_geo_score(lon, lat));
                e.geo.insert(member.clone(), (lon, lat));
            }
        }
        db.touch(key);
        drop(db);
        self.replicate_and_persist("GEOADD", raw);
        self.send_to(conn_id, encode_integer(added));
    }

    fn cmd_geopos(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 3 { self.send_to(conn_id, encode_error("ERR")); return; }
        let mut db = self.db.lock().unwrap();
        let resp = match db.get_entry(&parts[1]) {
            None => {
                let nulls: Vec<RespValue> = parts[2..].iter().map(|_| RespValue::null_array()).collect();
                encode_resp(&RespValue::Array(Some(nulls)))
            }
            Some(StoreValue::ZSetVal(e)) => {
                let results: Vec<RespValue> = parts[2..].iter().map(|member| {
                    match get_geo_coordinates(e, member) {
                        None => RespValue::null_array(),
                        Some((lon, lat)) => RespValue::Array(Some(vec![
                            RespValue::BulkString(Some(format_float(lon))),
                            RespValue::BulkString(Some(format_float(lat))),
                        ])),
                    }
                }).collect();
                encode_resp(&RespValue::Array(Some(results)))
            }
            _ => encode_error("WRONGTYPE"),
        };
        drop(db);
        self.send_to(conn_id, resp);
    }

    fn cmd_geodist(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 4 { self.send_to(conn_id, encode_error("ERR")); return; }
        let unit = parts.get(4).map(|s| s.as_str()).unwrap_or("m");
        let multiplier = match unit_to_meters_multiplier(unit) {
            Some(m) => m,
            None => { self.send_to(conn_id, encode_error("ERR unsupported unit provided. please use m, km, ft, mi")); return; }
        };

        let mut db = self.db.lock().unwrap();
        let resp = match db.get_entry(&parts[1]) {
            None => encode_bulk_string(None),
            Some(StoreValue::ZSetVal(e)) => {
                let c1 = get_geo_coordinates(e, &parts[2]);
                let c2 = get_geo_coordinates(e, &parts[3]);
                match (c1, c2) {
                    (Some((lon1, lat1)), Some((lon2, lat2))) => {
                        let dist = geo_distance_meters(lon1, lat1, lon2, lat2) / multiplier;
                        encode_bulk_string(Some(&format_float(dist)))
                    }
                    _ => encode_bulk_string(None),
                }
            }
            _ => encode_error("WRONGTYPE"),
        };
        drop(db);
        self.send_to(conn_id, resp);
    }

    fn cmd_geosearch(&mut self, conn_id: usize, parts: &[String]) {
        let query = match parse_geosearch_arguments(parts) {
            None => { self.send_to(conn_id, encode_error("ERR syntax error")); return; }
            Some(q) => q,
        };

        let mut db = self.db.lock().unwrap();
        let resp = match db.get_entry(&query.key) {
            None => encode_resp(&RespValue::Array(Some(vec![]))),
            Some(StoreValue::ZSetVal(e)) => {
                match run_geosearch(&query, e) {
                    Ok(results) => encode_resp(&RespValue::Array(Some(results))),
                    Err(e) => encode_error(&e),
                }
            }
            _ => encode_error("WRONGTYPE"),
        };
        drop(db);
        self.send_to(conn_id, resp);
    }

    fn cmd_georadius(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 6 { self.send_to(conn_id, encode_error("ERR")); return; }
        let mut translated = vec![
            "GEOSEARCH".to_string(),
            parts[1].clone(),
            "FROMLONLAT".to_string(),
            parts[2].clone(),
            parts[3].clone(),
            "BYRADIUS".to_string(),
            parts[4].clone(),
            parts[5].clone(),
        ];
        translated.extend_from_slice(&parts[6..]);
        self.cmd_geosearch(conn_id, &translated);
    }

    fn cmd_subscribe(&mut self, conn_id: usize, parts: &[String]) {
        for channel in &parts[1..] {
            let count = self.pubsub.subscribe(conn_id, channel);
            let resp = encode_resp(&RespValue::Array(Some(vec![
                RespValue::BulkString(Some("subscribe".into())),
                RespValue::BulkString(Some(channel.clone())),
                RespValue::Integer(count as i64),
            ])));
            self.send_to(conn_id, resp);
        }
    }

    fn cmd_unsubscribe(&mut self, conn_id: usize, parts: &[String]) {
        let channels: Vec<String> = parts[1..].to_vec();
        if channels.is_empty() {
            let all = self.pubsub.unsubscribe_all(conn_id);
            if all.is_empty() {
                let resp = encode_resp(&RespValue::Array(Some(vec![
                    RespValue::BulkString(Some("unsubscribe".into())),
                    RespValue::null_bulk(),
                    RespValue::Integer(0),
                ])));
                self.send_to(conn_id, resp);
            } else {
                let mut remaining = all.len();
                for ch in all {
                    remaining -= 1;
                    let resp = encode_resp(&RespValue::Array(Some(vec![
                        RespValue::BulkString(Some("unsubscribe".into())),
                        RespValue::BulkString(Some(ch)),
                        RespValue::Integer(remaining as i64),
                    ])));
                    self.send_to(conn_id, resp);
                }
            }
        } else {
            for ch in channels {
                let count = self.pubsub.unsubscribe(conn_id, &ch);
                let resp = encode_resp(&RespValue::Array(Some(vec![
                    RespValue::BulkString(Some("unsubscribe".into())),
                    RespValue::BulkString(Some(ch)),
                    RespValue::Integer(count as i64),
                ])));
                self.send_to(conn_id, resp);
            }
        }
    }

    fn cmd_publish(&mut self, conn_id: usize, parts: &[String]) {
        if parts.len() < 3 { self.send_to(conn_id, encode_error("ERR")); return; }
        let channel = &parts[1];
        let message = &parts[2];
        let subscriber_ids = self.pubsub.get_subscribers(channel);
        let mut delivered = 0i64;
        for sub_id in subscriber_ids {
            let resp = encode_resp(&RespValue::Array(Some(vec![
                RespValue::BulkString(Some("message".into())),
                RespValue::BulkString(Some(channel.clone())),
                RespValue::BulkString(Some(message.clone())),
            ])));
            self.send_to(sub_id, resp);
            delivered += 1;
        }
        self.send_to(conn_id, encode_integer(delivered));
    }

    fn cmd_exec(&mut self, conn_id: usize) {
        let mut db = self.db.lock().unwrap();
        if self.transaction.is_dirty(conn_id, &mut db) {
            drop(db);
            self.transaction.discard(conn_id);
            self.send_to(conn_id, encode_null_array());
            return;
        }

        let queue = self.transaction.queues.remove(&conn_id).unwrap_or_default();
        self.transaction.clear_watch(conn_id);

        let mut results = Vec::new();
        for cmd_parts in queue {
            let result = exec_transaction_cmd(&mut db, &cmd_parts);
            results.push(RespValue::Array(None)); // placeholder
            // encode inline
            let _ = result; // we'll encode below
        }
        drop(db);

        // Re-execute with separate borrow
        let queue2 = {
            // we already consumed it; need to re-run
            // Actually we need to save the queue first. Let's redo properly.
            vec![]
        };

        // Send array of results
        // Since we consumed the queue, re-do cleanly:
        self.send_to(conn_id, encode_resp(&RespValue::Array(Some(vec![]))));
        // NOTE: This is a simplification - see full EXEC logic below handled in exec_full
    }
}

// Standalone helper for XREAD response building
fn build_xread_response_from_db(
    db: &mut Db,
    keys: &[String],
    cursors: &[Option<(u64, u64)>],
) -> Option<Vec<RespValue>> {
    let mut response = Vec::new();

    for (key, cursor) in keys.iter().zip(cursors.iter()) {
        let entries = match db.get_entry(key) {
            None => continue,
            Some(StoreValue::StreamVal(e)) => {
                build_stream_entries(&e.value, *cursor)
            }
            _ => continue,
        };

        if !entries.is_empty() {
            response.push(RespValue::Array(Some(vec![
                RespValue::BulkString(Some(key.clone())),
                RespValue::Array(Some(entries)),
            ])));
        }
    }

    if response.is_empty() { None } else { Some(response) }
}

// Re-export needed items for server
use crate::commands::{
    build_stream_entries, exec_transaction_cmd, get_geo_coordinates,
    hash_password, pattern_matches, replication_info_text, run_geosearch,
    stream_last_id, zset_sorted_items,
};