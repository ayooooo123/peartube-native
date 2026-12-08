#![forbid(unsafe_code)]

pub mod bencode;
pub mod dht;
pub mod magnet;
pub mod metainfo;
pub mod peer;
pub mod pex;
pub mod piece_store;
pub mod scheduler;
pub mod session;
pub mod tracker_http;
pub mod tracker_udp;
pub mod ut_metadata;
pub mod wire;

pub use magnet::{MagnetLink, parse_magnet};
pub use metainfo::{
    CreatedTorrent, FileEntry, InfoHash, PieceLayout, TorrentMetadata, create_torrent_bytes,
    parse_torrent_bytes,
};
pub use piece_store::{PieceCache, PieceStatus, PinGuard, TorrentPieceStore};
pub use session::{BtSession, BtSessionConfig, PieceRangeReader, TorrentHandle};
