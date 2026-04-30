use crate::types::RespValue;

// Encoding functions to convert RespValue into RESP byte format
pub fn encode_resp(value: &RespValue) -> Vec<u8> {
  match value {
    RespValue::SimpleString(s) => format!("+{}\r\n", s).into_bytes(),
    RespValue::Error(msg) => format!("-{}\r\n", msg).into_bytes(),
    RespValue::Integer(n) => format!(":{}\r\n", n).into_bytes(),
    RespValue::BulkString(None) => b"$-1\r\n".to_vec(),
    RespValue::BulkString(Some(s)) => {
      format!("${}\r\n{}\r\n", s.len(), s).into_bytes()
    }
    RespValue::Array(None) => b"*-1\r\n".to_vec(),
    RespValue::Array(Some(items)) => {
      let mut out = format!("*{}\r\n", items.len()).into_bytes();
      for item in items {
        out.extend(encode_resp(item));
      }
      out
    }
  }
}

pub fn encode_simple_string(s: &str) -> Vec<u8> {
  encode_resp(&RespValue::SimpleString(s.to_string()))
}

pub fn encode_error(msg: &str) -> Vec<u8> {
  encode_resp(&RespValue::Error(msg.to_string()))
}

pub fn encode_integer(n: i64) -> Vec<u8> {
  encode resp(&RespValue::Integer(n))
}

pub fn encode_bulk_string(s: Option<&str>) -> Vec<u8> {
  encode_resp(&RespValue::BulkString(s.map(|v| v.to_string())))
}

pub fn encode_array(items: Option<Vec<RespValue>>) -> Vec<u8> {
  encode_resp(&RespValue::Array(Some(items.to_vec())))
}

pub fn encode_null_array() -> Vec<u8> {
  b"*-1\r\n".to_vec()
}

pub fn encode_strings_array(items: Vec<&str>) -> Vec<u8> {
  let resp: Vec<RespValue> = items
    .iter()
    .map(|s| RespValue::BulkString(Some(s.clone())))
    .collect();
  encode_resp(&RespValue::Array(Some(resp)))
}

// Parse one complete RESP array message from 'buf' starting at 'start'.
// Returns 'Some((parts, next_offset))' on success, 'None' if the message is incomplete or malformed.
pub fn parse_resp_array_message(buf: &[u8], start: usize) -> Option<(Vec<String>, usize)> {
  if start >= buf.len() || buf[start] != b'*' {
    return None; // Not an array message
  }

  let line_end = find_crlf(buf, start)?;
  let item_count: usize = std::str::from_utf8(&buf[start + 1..line_end])
    .ok()?
    .parse()
    .ok()?;

  let mut index = line_end + 2; // Move past the CRLF
  let mut parts = Vec::with_capacity(item_count);

  for _ in 0..item_count {
    if index >= buf.len() || buf[index] != b'$' {
      return None; // Expected bulk string
    }

    let bulk_end = find_crlf(buf, index)?;
    let bulk_len: usize = std::str::from_utf8(&buf[index + 1..bulk_end])
      .ok()?
      .parse()
      .ok()?;

    let value_start = bulk_end + 2; // Move past the CRLF
    let value_end = value_start + bulk_len;

    if value_end + 2 > buf.len() {
      return None; // Not enough data for the bulk string and trailing CRLF
    }

    if &buf[value_end..value_end + 2] != b"\r\n" {
      return None; // Missing CRLF after bulk string
    }

    let s = std::str::from_utf8(&buf[value_start..value_end]).ok()?.to_string();
    parts.push(s);
    index = value_end + 2; // Move past the bulk string and CRLF
  }
  Some((parts, index))
}

// Extract all complete RESP commands from 'new_data' and appended to the connection buffer.
// Returns list of '(parts, raw_bytes)'.
pub fn extract_resp_commands(buffer: &mut Vec<u8>, new_data: &[u8]) -> Vec<(Vec<String>, Vec<u8>)> {
  buffer.extend_from_slice(new_data);

  let mut commands = Vec::new();
  let mut offset = 0;

  loop {
    // skip leading \r\n
    while offset + 1 < buffer.len() && &buffer[offset..offset + 2] == b"\r\n" {
      offset += 2;
    }

    match parse_resp_array_message(buffer, offset) {
      None => break, // No more complete messages
      sOME((parts, next_offset)) => {
        let raw = buffer[offset..next_offset].to_vec();
        commands.push((parts, raw));
        offset = next_offset;
      }
    }
  }

  *buffer = buffer[offset..].to_vec(); // Keep any remaining incomplete data
  commands
}

fn find_crlf(buf: &[u8], start: usize) -> Option<usize> {
  let slice = &buf[start..];
  for i in 0..slice.len().saturating_sub(1) {
    if slice[i] == b'\r' && slice[i + 1] == b'\n' {
      return Some(start + i);
    }
  }

  None
}

pub fn format_float(value: f64) -> String {
  if value == value.trunc() && value.is_finite() {
    format!("{}", value as i64)
  } else {
    format!("{:.17}", value)
      .trim_end_matches('0')
      .trim_end_matches('.')
      .to_string()
  }
}