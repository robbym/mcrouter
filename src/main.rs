// main.rs
use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::HashMap;
use std::ffi::CStr;
use std::fs;
use std::net::SocketAddr;
use std::ops::Shl;
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};

#[derive(Debug, Deserialize, Clone)]
struct ProxyConfig {
    listen_address: String,
    handshake_timeout_secs: u64,
    default_backend: String,
}

#[derive(Debug, Deserialize, Clone)]
struct Config {
    proxy: ProxyConfig,
    backends: HashMap<String, String>,
}

impl Config {
    fn load(path: &str) -> Result<Self> {
        let content =
            fs::read_to_string(path).context(format!("Failed to read config file: {}", path))?;

        let config: Config = toml::from_str(&content).context("Failed to parse TOML config")?;

        info!(
            "Loaded config with {} backend mappings",
            config.backends.len()
        );
        Ok(config)
    }
}

fn spawn_config_watcher(config: Arc<RwLock<Config>>, config_path: &str) {
    let config_path = config_path.to_string();

    tokio::spawn(async move {
        let (tx, mut rx) = tokio::sync::mpsc::channel(100);

        // Spawn blocking task for file watcher (notify uses sync APIs)
        let watch_path = config_path.clone();
        std::thread::spawn(move || {
            let tx = tx.clone();
            let mut watcher: RecommendedWatcher =
                notify::recommended_watcher(move |res: Result<Event, notify::Error>| {
                    if let Ok(event) = res {
                        // Trigger on any modify or create event
                        match event.kind {
                            EventKind::Modify(_) | EventKind::Create(_) => {
                                let _ = tx.blocking_send(());
                            }
                            _ => {}
                        }
                    }
                })
                .expect("Failed to create file watcher");

            watcher
                .watch(Path::new(&watch_path), RecursiveMode::NonRecursive)
                .expect("Failed to watch config file");

            info!("👀 Watching {} for changes...", watch_path);

            // Keep the watcher alive
            loop {
                std::thread::park();
            }
        });

        // Debounce and reload on file changes
        while let Some(_) = rx.recv().await {
            // Debounce: editors often write multiple times
            tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

            // Drain any additional events that came in during debounce
            while rx.try_recv().is_ok() {}

            info!("📝 Config file changed, reloading...");

            match Config::load(&config_path) {
                Ok(new_config) => {
                    let mut cfg = config.write().await;
                    *cfg = new_config.clone();
                    info!("✅ Configuration reloaded successfully");
                    info!("   Backend mappings:");
                    for (name, addr) in &new_config.backends {
                        info!("     {} -> {}", name, addr);
                    }
                }
                Err(e) => {
                    error!("❌ Failed to reload config: {:?}", e);
                    error!("   Keeping previous configuration");
                }
            }
        }
    });
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let config_path = "config.toml";

    // Load initial configuration
    let config = Config::load(config_path)?;
    let config = Arc::new(RwLock::new(config));

    info!("🚀 Starting Minecraft proxy");
    info!("Backend mappings:");
    for (name, addr) in &config.read().await.backends {
        info!("  {} -> {}", name, addr);
    }

    // Spawn file watcher
    spawn_config_watcher(Arc::clone(&config), config_path);

    let listen_addr = {
        let cfg = config.read().await;
        cfg.proxy.listen_address.clone()
    };

    let listener = TcpListener::bind(&listen_addr)
        .await
        .context("Failed to bind listener")?;

    info!("🎮 Minecraft proxy listening on {}", listen_addr);

    loop {
        match listener.accept().await {
            Ok((client_stream, client_addr)) => {
                let config = Arc::clone(&config);
                tokio::spawn(async move {
                    // Clone config while holding read lock briefly
                    let cfg = config.read().await.clone();

                    if let Err(e) =
                        handle_connection(client_stream, client_addr, Arc::new(cfg)).await
                    {
                        error!("Connection error from {}: {:?}", client_addr, e);
                    }
                });
            }
            Err(e) => {
                error!("Failed to accept connection: {:?}", e);
            }
        }
    }
}

#[derive(Debug)]
struct Handshake {
    protocol_version: u64,
    server_address: String,
    server_port: u16,
    next_state: u64,
}

impl Handshake {
    pub fn from_bytes(buf: &[u8]) -> Handshake {
        let mut index = 0;

        let (packet_length, size) = dbg!(Self::read_varint(&buf[index..]));
        index += size;

        let packet_id = buf[index];
        index += 1;

        let (protocol_version, size) = dbg!(Self::read_varint(&buf[index..]));
        index += size;

        let (server_address_size, size) = dbg!(Self::read_varint(&buf[index..]));
        index += size;

        let server_address =
            CStr::from_bytes_until_nul(&buf[index..(index + server_address_size as usize)])
                .unwrap()
                .to_str()
                .unwrap()
                .to_string();
        index += server_address_size as usize;

        let server_port = u16::from_be_bytes([buf[index], buf[index + 1]]);
        index += 2;

        let (next_state, size) = Self::read_varint(&buf[index..]);
        index += size;

        Handshake {
            protocol_version,
            server_address,
            server_port,
            next_state,
        }
    }

    fn read_varint(buf: &[u8]) -> (u64, usize) {
        let mut value: u64 = 0;
        for i in 0..buf.len() {
            let byte = buf[i];
            value |= ((byte & 0b01111111) as u64).shl(i * 7); // Mask out the continuation bit!
            if byte & 0b10000000 == 0 {
                return (value, i + 1);
            }
        }
        panic!("Varint too large or malformed")
    }
}

async fn handle_connection(
    mut client_stream: TcpStream,
    client_addr: SocketAddr,
    config: Arc<Config>,
) -> Result<()> {
    info!("New connection from {}", client_addr);

    let mut handshake_buf = vec![0u8; 512];

    let handshake_data = tokio::time::timeout(
        tokio::time::Duration::from_secs(config.proxy.handshake_timeout_secs),
        client_stream.read(&mut handshake_buf),
    )
    .await
    .context("Handshake timeout")?
    .context("Failed to read handshake")?;

    if handshake_data == 0 {
        warn!("Client closed connection during handshake");
        return Ok(());
    }

    let handshake_bytes = &handshake_buf[..handshake_data];
    let handshake = Handshake::from_bytes(handshake_bytes);

    info!(
        "Handshake from {}: protocol={}, address='{}', port={}, next_state={}",
        client_addr,
        handshake.protocol_version,
        handshake.server_address,
        handshake.server_port,
        handshake.next_state
    );

    let backend_addr = select_backend(&handshake, &config)?;
    info!("Routing {} to backend {}", client_addr, backend_addr);

    let mut backend_stream = TcpStream::connect(&backend_addr)
        .await
        .context(format!("Failed to connect to backend {}", backend_addr))?;

    backend_stream
        .write_all(handshake_bytes)
        .await
        .context("Failed to forward handshake")?;

    proxy_streams(client_stream, backend_stream).await?;

    info!("Connection from {} closed", client_addr);
    Ok(())
}

fn select_backend(handshake: &Handshake, config: &Config) -> Result<String> {
    // Look up the server address in the backends map
    if let Some(backend) = config.backends.get(&handshake.server_address) {
        info!(
            "Matched '{}' to backend {}",
            handshake.server_address, backend
        );
        return Ok(backend.clone());
    }

    // Fall back to default backend
    warn!(
        "No mapping found for '{}', using default backend: {}",
        handshake.server_address, config.proxy.default_backend
    );
    Ok(config.proxy.default_backend.clone())
}

async fn proxy_streams(mut client_stream: TcpStream, mut backend_stream: TcpStream) -> Result<()> {
    let (mut client_read, mut client_write) = client_stream.split();
    let (mut backend_read, mut backend_write) = backend_stream.split();

    let client_to_backend = tokio::io::copy(&mut client_read, &mut backend_write);
    let backend_to_client = tokio::io::copy(&mut backend_read, &mut client_write);

    tokio::select! {
        result = client_to_backend => {
            result.context("Client to backend copy failed")?;
        }
        result = backend_to_client => {
            result.context("Backend to client copy failed")?;
        }
    };

    Ok(())
}
