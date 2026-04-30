#![allow(unused_imports)]
mod config;
mod db;
mod encoding;
mod persistence;
mod replication;
mod server;
mod commands;
mod types;
mod geo;

use std::net::{TcpListener, TcpStream};
use std::io::{self, Read};
use std::time::{Duration, Instant};
use std::collections:HashMap;
use std::sync::{Arc, Mutex};
use std::thread;

use config::ServerConfig;
use db::Db;
use persistence::{load_rdb, initialize_aof, replay_aof};
use replication::connect_to_master;
use server::Server;

fn main() {
    eprintln!("Logs from your program will appear here!");

    let args: Vec<String> = std::env::args().collect();
    let config = Arc::new(Mutex::new(ServerConfig::from_args(&args)));
    let db = Arc::new(Mutex::new(Db::new()));

    {
      let cfg = config.lock().unwrap();
      load_rdb(&cfg, &mut db.lock().unwrap());
      initialize_aof(&cfg);
    }

    replay_aof(&config, &db);

    let mut srv = Server::new(config.clone(), db.clone());

    srv.run();
}
