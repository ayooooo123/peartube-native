#![cfg_attr(not(feature = "c-abi"), forbid(unsafe_code))]

pub mod cache;
pub mod config;
pub mod engine;
#[cfg(feature = "c-abi")]
pub mod ffi;
pub mod select;
pub mod stream;

pub use config::{
    MAX_CACHE_MAX_MB, MAX_CONNECTIONS, MIN_CACHE_MAX_MB, MIN_CONNECTIONS, ResolveOpts,
    ResolvedTorrentSession, TorrentEngineConfig, TorrentEngineStatus, default_cache_max_mb,
};
pub use engine::TorrentEngine;
pub use stream::TorrentRangeReader;
