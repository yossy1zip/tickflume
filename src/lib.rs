//! Public market-data WebSocket fan-in, local HTTP/WS/UDS redistribution, and daily zstd recording.
//! Usage: `tickflume serve --config tickflume.toml`.
pub mod budget;
pub mod config;
pub mod recorder;
pub mod server;
pub mod state;
pub mod venues;
pub mod ws_manager;
pub fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}
