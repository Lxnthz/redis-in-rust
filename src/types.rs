pub struct ZSetEntry {
  // member -> score
  pub scores: HashMap<String, f64>,
  // member -> (lon, lat)
  pub geo: HashMap<String, (f64, f64)>,
  pub expired_at: Option<Instant>,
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
  // Helper methods to create common RESP values
  pub fn ok() -> Self {
    RespValue::SimpleString("OK".to_string())
  }
  // Null bulk string and null array are represented as None
  pub fn null_bulk() -> Self {
    RespValue::BulkString(None)
  }
  // Null array is represented as None
  pub fn null_array() -> Self {
    RespValue::Array(None)
  }
  // Helper method to create an error response
  pub fn err(msg: &str) -> Self {
    RespValue::Error(msg.into())
  }
}