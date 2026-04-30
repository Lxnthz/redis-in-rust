use std::collections::HashMap;
use std::time::Instant;

#[derive(Debug, Clone)]
pub struct StringEntry {
    pub value: String,
    pub expires_at: Option<Instant>,
}

#[derive(Debug, Clone)]
pub struct ListEntry {
    pub value: Vec<String>,
    pub expires_at: Option<Instant>,
}

#[derive(Debug, Clone)]
pub struct StreamItem {
    pub id: String,
    pub fields: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct StreamEntry {
    pub value: Vec<StreamItem>,
    pub expires_at: Option<Instant>,
    pub last_ms: u64,
    pub last_seq: u64,
}

#[derive(Debug, Clone)]
pub struct ZSetEntry {
    pub scores: HashMap<String, f64>,
    pub geo: HashMap<String, (f64, f64)>,
    pub expires_at: Option<Instant>,
}

#[derive(Debug, Clone)]
pub enum StoreValue {
    StringVal(StringEntry),
    ListVal(ListEntry),
    StreamVal(StreamEntry),
    ZSetVal(ZSetEntry),
}

impl StoreValue {
    pub fn expires_at(&self) -> Option<Instant> {
        match self {
            StoreValue::StringVal(e) => e.expires_at,
            StoreValue::ListVal(e) => e.expires_at,
            StoreValue::StreamVal(e) => e.expires_at,
            StoreValue::ZSetVal(e) => e.expires_at,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            StoreValue::StringVal(_) => "string",
            StoreValue::ListVal(_) => "list",
            StoreValue::StreamVal(_) => "stream",
            StoreValue::ZSetVal(_) => "zset",
        }
    }
}

#[derive(Debug, Clone)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<String>),
    Array(Option<Vec<RespValue>>),
}

impl RespValue {
    pub fn ok() -> Self {
        RespValue::SimpleString("OK".to_string())
    }
    pub fn null_bulk() -> Self {
        RespValue::BulkString(None)
    }
    pub fn null_array() -> Self {
        RespValue::Array(None)
    }
    pub fn err(msg: &str) -> Self {
        RespValue::Error(msg.into())
    }
}