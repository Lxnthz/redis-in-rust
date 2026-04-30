use std::io::{Read, Write};
use std::net::TcpStream;
use std::collections::{HashMap, HashSet};
use std::time::Instant;

use crate::encoding::{encode_array, extract_resp_commands};
use crate::types::RespValue;

pub struct ReplicationState {
    pub master_replid: String,
    pub master_repl_offset: i64,
    pub replica_processed_offset: i64,
    pub replica_ack_offsets: HashMap<usize, i64>, // connection id -> offset
    pub replica_connections: HashSet<usize>,       // connection ids
}

impl ReplicationState {
    pub fn new(replid: String) -> Self {
        ReplicationState {
            master_replid: replid,
            master_repl_offset: 0,
            replica_processed_offset: 0,
            replica_ack_offsets: HashMap::new(),
            replica_connections: HashSet::new(),
        }
    }
}

pub const EMPTY_RDB_HEX: &str = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2";

pub fn empty_rdb_bytes() -> Vec<u8> {
    hex_decode(EMPTY_RDB_HEX)
}

fn hex_decode(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i+2], 16).unwrap_or(0))
        .collect()
}

/// Do the replication handshake with master. Returns the TcpStream ready to use non-blocking.
pub fn do_master_handshake(master_host: &str, master_port: u16, listen_port: u16) -> std::io::Result<TcpStream> {
    let mut conn = TcpStream::connect((master_host, master_port))?;
    conn.set_read_timeout(Some(std::time::Duration::from_secs(5)))?;

    send_cmd(&mut conn, &["PING"])?;
    read_simple_response(&mut conn)?;

    send_cmd(&mut conn, &["REPLCONF", "listening-port", &listen_port.to_string()])?;
    read_simple_response(&mut conn)?;

    send_cmd(&mut conn, &["REPLCONF", "capa", "psync2"])?;
    read_simple_response(&mut conn)?;

    send_cmd(&mut conn, &["PSYNC", "?", "-1"])?;
    read_simple_response(&mut conn)?; // FULLRESYNC ...
    read_bulk_payload(&mut conn)?;   // RDB dump

    conn.set_read_timeout(None)?;
    conn.set_nonblocking(true)?;
    Ok(conn)
}

fn send_cmd(conn: &mut TcpStream, args: &[&str]) -> std::io::Result<()> {
    let mut buf = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        buf.extend(format!("${}\r\n{}\r\n", arg.len(), arg).into_bytes());
    }
    conn.write_all(&buf)
}

fn read_simple_response(conn: &mut TcpStream) -> std::io::Result<String> {
    let mut buf = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        conn.read_exact(&mut byte)?;
        buf.push(byte[0]);
        let len = buf.len();
        if len >= 2 && &buf[len-2..] == b"\r\n" {
            let line = String::from_utf8_lossy(&buf[..len-2]).into_owned();
            return Ok(line);
        }
    }
}

fn read_bulk_payload(conn: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let header = read_simple_response(conn)?;
    if !header.starts_with('$') {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "Expected bulk"));
    }
    let len: usize = header[1..].parse().unwrap_or(0);
    let mut payload = vec![0u8; len];
    conn.read_exact(&mut payload)?;
    // skip optional trailing \r\n
    let mut crlf = [0u8; 2];
    let _ = conn.read_exact(&mut crlf);
    Ok(payload)
}

pub fn encode_replconf_ack(offset: i64) -> Vec<u8> {
    let args = vec![
        RespValue::BulkString(Some("REPLCONF".to_string())),
        RespValue::BulkString(Some("ACK".to_string())),
        RespValue::BulkString(Some(offset.to_string())),
    ];
    crate::encoding::encode_resp(&RespValue::Array(Some(args)))
}