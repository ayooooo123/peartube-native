#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

pub mod account_apply;
pub mod cast;
pub mod control_channel;
pub mod control_protocol;
pub mod lan;
pub mod mnemonic;
pub mod pairing;
pub mod protocol;

pub use mnemonic::{
    Identity, MnemonicError, derive_identity, derive_identity_from_seed,
    derive_identity_from_seed_hex, generate_recovery_phrase, mnemonic_to_master_seed,
    seal_for_public_key, unseal_with_keypair,
};
pub use protocol::{ParsedUri, UriError};
pub mod acquire;
pub mod adapters;
pub mod app;
pub mod app_settings;
pub mod art;
pub mod backend;
pub mod diagnostics;
pub mod discover;
pub mod discover_audio;
pub mod discover_channels;
pub mod discover_platforms;
pub mod discover_storyboard;
pub mod discover_video;
pub mod external;
pub mod hiverelay;
pub mod hrpc_server;
pub mod http;
pub mod identify;
pub mod identity;
pub mod ipc;
pub mod lifecycle;
pub mod magnet_index;
pub mod media_check;
pub mod media_session;
pub mod mirror;
pub mod node;
pub mod peer_commands;
pub mod private_overlay;
pub mod providers;
pub mod relay;
pub mod replicate;
pub mod resolution;
pub mod saved_account;
pub mod search;
pub mod settings;
pub mod ssrf;
#[cfg(test)]
mod state_quarantine_tests;
pub mod storage_format;
mod suspend;
pub mod tags;
pub mod traffic;
pub mod ts_rebase;
pub mod vault;
pub mod virtual_webm;
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/peartube_wire.rs"));
}
pub mod ipc_schema {
    include!(concat!(env!("OUT_DIR"), "/peartube_ipc_schema.rs"));
}
#[allow(clippy::single_match)]
pub mod ipc_hrpc {
    include!(concat!(env!("OUT_DIR"), "/peartube_ipc_hrpc.rs"));
}
pub mod meta_http;
pub mod meta_image;
pub mod meta_mirror;
pub mod meta_peer;
pub mod meta_segments;
pub mod meta_transcode;
pub mod meta_tsv;
pub mod meta_wire;
