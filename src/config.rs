use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct ServerConfig {
  pub role: Role,
  pub listen_port: u16,
  pub rdb_dir: String,
  pub dbfilename: String,
  pub master_host: Option<String>,
  pub master_port: Option<u16>,
  pub master_replid: String,
  pub master_repl_offset: i64,
  pub appendonly: bool,
  pub appendfilename: String,
  pub appenddirname: String,
  pub appendfsync: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Role {
  Master,
  Slave,
}

impl ServerConfig {
  pub fn from_args(args: &[String]) -> Self {
    let mut cfg = ServerConfig {
      role: Role::Master,
      listen_port: 6379,
      rdb_dir: "./".to_string(),
      dbfilename: "dump.rdb".to_string(),
      master_host: None,
      master_port: None,
      master_replid: random_replid(),
      master_repl_offset: 0,
      appendonly: false,
      appenddirname: "appendonlydir".to_string(),
      appendfilename: "appendonly.aof".to_string(),
      appendfsync: "everysec".to_string(),
    };

    let mut i = 1usize;

    while i < args.len() {
      match args[i].as_str() {
        // --port is used to specify the port the server listens on
        "--port" if i + 1 < args.len() => {
          cfg.listen_port = args[i + 1].parse().unwrap_or(6379);
          i += 2;
        }

        // --dir is used to specify the directory where the RDB file is stored
        "--dir" if i + 1 < args.len() => {
          cfg.rdb_dir = args[i + 1].clone();
          i += 2;
        }

        // --dbfilename is used to specify the name of the RDB file
        "--dbfilename" if i + 1 < args.len() => {
          cfg.dbfilename = args[i + 1].clone();
          i += 2;
        }

        // --replica-of is used to specify the master host and port for replication
        "--replica-of" if i + 2 < args.len() => {
          // Either "host port" as one arg split by space, or two separate args
          let next = &args[i + 1];
          let parts: Vec<&str> = next.split_whitespace().collect();

          if parts.len() == 2 {
            cfg.master_host = Some(args[i + 1].clone());
            cfg.master_port = Some(args[i + 2].parse().unwrap_or(6379));
            i += 3;
          } else {
            i += 1;
          }

          cfg.role = Role::Slave;
        }

        // --appendonly is used to enable AOF persistence
        "--appendonly" if i + 1 < args.len() => {
          cfg.appendonly = args[i + 1].to_lowercase() == "yes";
          i += 2;
        }

        // --appenddirname is used to specify the directory where AOF files are stored
        "--appenddirname" if i + 1 < args.len() => {
          cfg.appenddirname = args[i + 1].clone();
          i += 2;
        }

        // --appendfilename is used to specify the name of the AOF file
        "--appendfilename" if i + 1 < args.len() => {
          cfg.appendfilename = args[i + 1].clone();
          i += 2;
        }

        // --appendfsync is used to specify the fsync policy for AOF persistence
        "--appendfsync" if i + 1 < args.len() => {
          cfg.appendfsync = args[i + 1].to_lowercase();
          i += 2;
        }
        
        // Unrecognized arguments are ignored for now
        _ => i += 1,
      }
    }
    cfg
  }

  pub fn rdb_path(&self) -> PathBuf {
    PathBuf::from(&self.rdb_dir).join(&self.dbfilename)
  }

  pub fn aof_dir_path(&self) -> PathBuf {
    PathBuf::from(&self.rdb_dir).join(&self.appenddirname)
  }

  pub fn aof_incr_file_name(&self) -> String {
    format!("{}.1.incr.aof", self.appendfilename)
  }

  pub fn aof_manifest_file_name(&self) -> String {
    format!("{}.manifest", self.appendfilename)
  }

  pub fn is_master(&self) -> bool {
    self.role == Role::Master
  }
}

pub fn random_replid() -> String {
  use std::time::{SystemTime, UNIX_EPOCH};

  let seed = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .subsec_nanos() as u64
    ^ (std::process::id() as u64 * 6364136223846793005);
    
  let mut state = seed.wrapping_add(1442695040888963407);
  let alphabet = b"0123456789abcdef";
  let mut result = String::with_capacity(40);

  for _ in 0..40 {
    state = state
      .wrapping_mul(6364136223846793005)
      .wrapping_add(1442695040888963407);
    let idx = ((state >> 33) as usize) % alphabet.len();
    result.push(alphabet[idx] as char);
  } 
  
  result
}
