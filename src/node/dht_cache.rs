//! Persistent DHT routing-table node cache (`<storage>/dht-nodes.json`).
//!
//! Matches PearTube JS's `dht-nodes.json` format (`[{"host":"1.2.3.4","port":12345}]`)
//! with at most 64 validated IPv4 entries and atomic write via `.tmp` + rename.

use std::collections::HashSet;
use std::fs;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};

use peeroxide_dht::messages::Ipv4Peer;
use serde::{Deserialize, Serialize};

/// Cache filename stored directly inside the node's storage directory.
pub const DHT_CACHE_FILE: &str = "dht-nodes.json";

/// Maximum number of routing-table peers persisted across restarts.
pub const MAX_DHT_NODES: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct DhtNodeEntry {
    host: String,
    port: u16,
}

/// Returns `<storage_dir>/dht-nodes.json`.
pub fn cache_path(storage_dir: &Path) -> PathBuf {
    storage_dir.join(DHT_CACHE_FILE)
}

fn valid_ipv4_host(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let ip: Ipv4Addr = trimmed.parse().ok()?;
    if ip.is_unspecified() {
        return None;
    }
    Some(ip.to_string())
}

/// Filters, deduplicates, and caps a slice of DHT peers to at most [`MAX_DHT_NODES`]
/// valid IPv4 entries (`port > 0`, non-empty non-unspecified IPv4 host).
pub fn sanitize_nodes(nodes: &[Ipv4Peer]) -> Vec<Ipv4Peer> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(nodes.len().min(MAX_DHT_NODES));
    for node in nodes {
        if out.len() >= MAX_DHT_NODES {
            break;
        }
        if node.port == 0 {
            continue;
        }
        let Some(host) = valid_ipv4_host(&node.host) else {
            continue;
        };
        if seen.insert((host.clone(), node.port)) {
            out.push(Ipv4Peer {
                host,
                port: node.port,
            });
        }
    }
    out
}

/// Parses a `dht-nodes.json` payload, skipping malformed entries while preserving
/// every valid IPv4 entry up to [`MAX_DHT_NODES`].
pub fn parse_dht_nodes_json(raw: &str) -> Vec<Ipv4Peer> {
    let Ok(serde_json::Value::Array(items)) = serde_json::from_str::<serde_json::Value>(raw) else {
        return Vec::new();
    };
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(items.len().min(MAX_DHT_NODES));
    for item in items {
        if out.len() >= MAX_DHT_NODES {
            break;
        }
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(raw_host) = obj.get("host").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let Some(raw_port) = obj.get("port").and_then(serde_json::Value::as_u64) else {
            continue;
        };
        if raw_port == 0 || raw_port > u64::from(u16::MAX) {
            continue;
        }
        let Some(host) = valid_ipv4_host(raw_host) else {
            continue;
        };
        let port = raw_port as u16;
        if seen.insert((host.clone(), port)) {
            out.push(Ipv4Peer { host, port });
        }
    }
    out
}

/// Loads cached DHT routing-table nodes from `<storage_dir>/dht-nodes.json`.
///
/// Missing or unreadable files quietly return an empty list so startup never fails.
pub fn load_dht_nodes(storage_dir: &Path) -> Vec<Ipv4Peer> {
    let path = cache_path(storage_dir);
    let raw = match fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(err) => {
            eprintln!("dht-cache: failed to read {}: {err}", path.display());
            return Vec::new();
        }
    };
    parse_dht_nodes_json(&raw)
}

/// Atomically writes up to [`MAX_DHT_NODES`] validated DHT peers to
/// `<storage_dir>/dht-nodes.json` via a sibling `.tmp` file and rename.
///
/// All I/O errors are logged and swallowed so suspend and close never fail.
pub fn save_dht_nodes(storage_dir: &Path, nodes: &[Ipv4Peer]) {
    let clean = sanitize_nodes(nodes);
    if clean.is_empty() {
        return;
    }
    let entries: Vec<DhtNodeEntry> = clean
        .into_iter()
        .map(|node| DhtNodeEntry {
            host: node.host,
            port: node.port,
        })
        .collect();
    let payload = match serde_json::to_string(&entries) {
        Ok(payload) => payload,
        Err(err) => {
            eprintln!("dht-cache: failed to serialize nodes: {err}");
            return;
        }
    };
    if let Err(err) = fs::create_dir_all(storage_dir) {
        eprintln!(
            "dht-cache: failed to create directory {}: {err}",
            storage_dir.display()
        );
        return;
    }
    let target = cache_path(storage_dir);
    let tmp = storage_dir.join(format!("{DHT_CACHE_FILE}.tmp"));
    if let Err(err) = fs::write(&tmp, payload.as_bytes()) {
        eprintln!("dht-cache: failed to write {}: {err}", tmp.display());
        if let Err(rm_err) = fs::remove_file(&tmp)
            && rm_err.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("dht-cache: failed to remove {}: {rm_err}", tmp.display());
        }
        return;
    }
    if let Err(err) = fs::rename(&tmp, &target) {
        eprintln!(
            "dht-cache: failed to rename {} -> {}: {err}",
            tmp.display(),
            target.display()
        );
        if let Err(rm_err) = fs::remove_file(&tmp)
            && rm_err.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("dht-cache: failed to remove {}: {rm_err}", tmp.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_file_returns_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(load_dht_nodes(dir.path()).is_empty());
    }

    #[test]
    fn round_trip_preserves_valid_nodes_and_json_shape() {
        let dir = tempfile::tempdir().expect("tempdir");
        let input = vec![
            Ipv4Peer {
                host: "1.2.3.4".to_owned(),
                port: 12345,
            },
            Ipv4Peer {
                host: "8.8.8.8".to_owned(),
                port: 49737,
            },
        ];
        save_dht_nodes(dir.path(), &input);

        let raw = fs::read_to_string(cache_path(dir.path())).expect("read cache");
        assert_eq!(
            raw,
            r#"[{"host":"1.2.3.4","port":12345},{"host":"8.8.8.8","port":49737}]"#
        );
        assert!(
            !dir.path().join("dht-nodes.json.tmp").exists(),
            "temporary file must be renamed away"
        );

        let loaded = load_dht_nodes(dir.path());
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0].host, "1.2.3.4");
        assert_eq!(loaded[0].port, 12345);
        assert_eq!(loaded[1].host, "8.8.8.8");
        assert_eq!(loaded[1].port, 49737);
    }

    #[test]
    fn caps_at_64_entries_and_deduplicates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut input = Vec::new();
        for i in 1..=90u16 {
            let peer = Ipv4Peer {
                host: format!("198.51.100.{}", (i % 250) + 1),
                port: 10_000 + i,
            };
            input.push(peer.clone());
            // Insert duplicates to verify dedup does not eat into the 64-entry budget.
            input.push(peer);
        }
        save_dht_nodes(dir.path(), &input);
        let loaded = load_dht_nodes(dir.path());
        assert_eq!(loaded.len(), MAX_DHT_NODES);
        assert_eq!(loaded[0].port, 10_001);
        assert_eq!(loaded[MAX_DHT_NODES - 1].port, 10_064);
    }

    #[test]
    fn filters_malformed_entries_on_load_and_save() {
        let dir = tempfile::tempdir().expect("tempdir");
        let messy = r#"[
            {"host": "", "port": 1234},
            {"host": "not-an-ip", "port": 1234},
            {"host": "2001:db8::1", "port": 1234},
            {"host": "0.0.0.0", "port": 1234},
            {"host": "1.2.3.4", "port": 0},
            {"host": "1.2.3.4", "port": 70000},
            {"host": "1.2.3.4", "port": "49737"},
            42,
            null,
            {"host": " 203.0.113.10 ", "port": 49737},
            {"host": "203.0.113.10", "port": 49737},
            {"host": "203.0.113.11", "port": 51000}
        ]"#;
        fs::write(cache_path(dir.path()), messy).expect("write messy cache");
        let loaded = load_dht_nodes(dir.path());
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0].host, "203.0.113.10");
        assert_eq!(loaded[0].port, 49737);
        assert_eq!(loaded[1].host, "203.0.113.11");
        assert_eq!(loaded[1].port, 51000);

        let sanitized = sanitize_nodes(&[
            Ipv4Peer {
                host: String::new(),
                port: 1000,
            },
            Ipv4Peer {
                host: "1.1.1.1".to_owned(),
                port: 0,
            },
            Ipv4Peer {
                host: "0.0.0.0".to_owned(),
                port: 1234,
            },
            Ipv4Peer {
                host: "::1".to_owned(),
                port: 1234,
            },
            Ipv4Peer {
                host: "1.1.1.1".to_owned(),
                port: 49737,
            },
        ]);
        assert_eq!(sanitized.len(), 1);
        assert_eq!(sanitized[0].host, "1.1.1.1");
        assert_eq!(sanitized[0].port, 49737);
    }

    #[test]
    fn corrupt_non_array_json_returns_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        fs::write(cache_path(dir.path()), "{not json").expect("write corrupt json");
        assert!(load_dht_nodes(dir.path()).is_empty());
        fs::write(cache_path(dir.path()), r#"{"host":"1.2.3.4","port":1234}"#)
            .expect("write non-array json");
        assert!(load_dht_nodes(dir.path()).is_empty());
    }
}
