//! `src/mirror.js`'s `media-check` plugin. Global search offers only files whose first bytes are
//! media (`search`). Each held public file is read once, its first block from local disk, and the
//! verdict kept in `media-checked.json`, keyed by `<blobs>:<blockOffset>` (the bytes at a pointer
//! never change). It reads 2 files a second at most, and one every 5 s while viewers are served.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::mirror::{Ctx, MirrorError, MirrorPlugin};
use crate::node::core::CoreNode;
use crate::protocol::media_format;
use crate::traffic::TrafficGate;

/// The file beside `mirror-watch.json`.
pub const FILE: &str = "media-checked.json";
const IDLE_PACE: Duration = Duration::from_millis(500);
const VIEWER_PACE: Duration = Duration::from_secs(5);
const SAVE_EVERY: Duration = Duration::from_secs(10);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

/// `readJsonState(mediaCheckedFile, { validate })`: `{ version: 1, checked: { <key>: <bool> } }`.
/// Anything else is a corrupt file, quarantined rather than read as no verdicts and overwritten.
fn verdicts_from_bytes(bytes: &[u8]) -> Result<HashMap<String, bool>, String> {
    let saved: Value = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
    if saved.get("version").and_then(Value::as_u64) != Some(1)
        || !saved.get("checked").is_some_and(Value::is_object)
    {
        return Err("media-checked.json failed schema validation".to_owned());
    }
    let mut verdicts = HashMap::new();
    if let Some(checked) = saved.get("checked").and_then(Value::as_object) {
        for (key, value) in checked {
            if let Some(flag) = value.as_bool() {
                verdicts.insert(key.clone(), flag);
            }
        }
    }
    Ok(verdicts)
}

pub struct MediaCheck {
    node: Arc<CoreNode>,
    traffic: TrafficGate,
    file: PathBuf,
    verdicts: Mutex<HashMap<String, bool>>,
    enabled: AtomicBool,
    checking: AtomicBool,
    closed: AtomicBool,
}

impl MediaCheck {
    pub fn new(
        node: Arc<CoreNode>,
        traffic: TrafficGate,
        storage: PathBuf,
        enabled: bool,
    ) -> Arc<Self> {
        let file = storage.join(FILE);
        // A corrupt or unreadable file is quarantined (or kept) and reads as no verdicts; later
        // saves refuse to overwrite it.
        let verdicts =
            crate::external::store::load_json_state(&file, HashMap::new, verdicts_from_bytes)
                .unwrap_or_else(|error| {
                    eprintln!("media check load failed: {}", error.message());
                    HashMap::new()
                });
        Arc::new(Self {
            node,
            traffic,
            file,
            verdicts: Mutex::new(verdicts),
            enabled: AtomicBool::new(enabled),
            checking: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        })
    }

    /// Whether the file at `<blobs>:<blockOffset>` has been checked and is media.
    pub fn is_media(&self, key: &str) -> bool {
        lock(&self.verdicts).get(key).copied() == Some(true)
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub fn set_enabled(&self, on: bool) -> bool {
        let was = self.enabled.swap(on, Ordering::AcqRel);
        on && !was
    }

    fn save(&self) {
        let checked: serde_json::Map<String, Value> = lock(&self.verdicts)
            .iter()
            .map(|(key, value)| (key.clone(), Value::Bool(*value)))
            .collect();
        // `writeJsonState` appends a trailing newline; keep the bytes byte-equal to the app's.
        let mut text = json!({ "version": 1, "checked": checked }).to_string();
        text.push('\n');
        if let Err(error) = crate::external::store::write_json_state(&self.file, text.as_bytes()) {
            eprintln!("media check save failed: {}", error.message());
        }
    }

    async fn pass(&self) -> Value {
        let mut checked = 0u64;
        let mut whole = true;
        let mut held = HashSet::new();
        let mut saved_at = Instant::now();
        for entry in self.node.public_entries().await {
            let key = format!("{}:{}", entry.blobs, entry.blob.block_offset);
            held.insert(key.clone());
            if lock(&self.verdicts).contains_key(&key) {
                continue;
            }
            let pace = if self.traffic.info().serving_viewers {
                VIEWER_PACE
            } else {
                IDLE_PACE
            };
            tokio::time::sleep(pace).await;
            if self.closed.load(Ordering::Acquire) || !self.enabled() {
                whole = false;
                break;
            }
            // Not on this disk after all: the next run tries again.
            let Some(head) = self
                .node
                .first_block(&entry.blobs, entry.blob.block_offset)
                .await
            else {
                continue;
            };
            lock(&self.verdicts).insert(key, media_format(&head).is_some());
            checked += 1;
            if saved_at.elapsed() > SAVE_EVERY {
                self.save();
                saved_at = Instant::now();
            }
        }
        let mut dropped = 0u64;
        if whole {
            lock(&self.verdicts).retain(|key, _| {
                let keep = held.contains(key);
                if !keep {
                    dropped += 1;
                }
                keep
            });
        }
        if checked > 0 || dropped > 0 {
            self.save();
        }
        json!({ "checked": checked, "dropped": dropped })
    }
}

impl MirrorPlugin<CoreNode> for MediaCheck {
    fn name(&self) -> &str {
        "media-check"
    }

    fn description(&self) -> &str {
        "Checks once that each held public file is media, so global search can offer it"
    }

    fn run<'a>(
        &'a self,
        _payload: Value,
        _ctx: &'a Ctx<CoreNode>,
    ) -> Pin<Box<dyn Future<Output = Result<Value, MirrorError>> + Send + 'a>> {
        Box::pin(async move {
            if !self.enabled() || self.checking.swap(true, Ordering::AcqRel) {
                return Ok(
                    json!({ "busy": self.checking.load(Ordering::Acquire) && self.enabled() }),
                );
            }
            let result = self.pass().await;
            self.checking.store(false, Ordering::Release);
            Ok(result)
        })
    }

    fn poll<'a>(
        &'a self,
        ctx: &'a Ctx<CoreNode>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Value>, MirrorError>> + Send + 'a>> {
        Box::pin(async move {
            if !self.enabled() || self.checking.load(Ordering::Acquire) {
                return Ok(None);
            }
            self.run(Value::Null, ctx).await.map(Some)
        })
    }

    fn stop<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            self.closed.store(true, Ordering::Release);
        })
    }

    fn info(&self) -> Value {
        let verdicts = lock(&self.verdicts);
        json!({
            "enabled": self.enabled(),
            "checking": self.checking.load(Ordering::Acquire),
            "checkedFiles": verdicts.len(),
            "mediaFiles": verdicts.values().filter(|value| **value).count(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn media_check_saves_only_after_recovery_or_on_first_run() {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = crate::node::core::create_node(json!({
            "storage":dir.path(),"bootstrap":["127.0.0.1:9"],"worklet":true,"streamServer":false
        }))
        .await
        .expect("node");
        let open = || {
            MediaCheck::new(
                node.clone(),
                TrafficGate::new(Default::default()),
                dir.path().to_owned(),
                true,
            )
        };
        let file = dir.path().join(FILE);
        let first = open();
        lock(&first.verdicts).insert("a:0".to_owned(), true);
        first.save();
        assert!(open().is_media("a:0"));
        let original = std::fs::read(&file).expect("first save");
        std::fs::write(&file, "[]").expect("bad schema");
        for _ in 0..2 {
            let failed = open();
            lock(&failed.verdicts).insert("b:0".to_owned(), true);
            failed.save();
            assert!(!file.exists());
        }
        let backup = crate::external::store::find_quarantine_backup(&file)
            .expect("scan")
            .expect("backup");
        std::fs::write(&file, original).expect("repair");
        let restored = open();
        assert!(restored.is_media("a:0"));
        lock(&restored.verdicts).insert("b:0".to_owned(), true);
        restored.save();
        assert!(open().is_media("b:0"));
        assert_eq!(std::fs::read(backup).expect("retained backup"), b"[]");
        node.close().await.expect("close");
    }

    /// `validate` in `src/mirror.js`: version 1 and a `checked` object, else the file is corrupt.
    #[test]
    fn wrong_version_missing_or_non_object_checked_is_rejected() {
        assert!(verdicts_from_bytes(b"{\"version\":2,\"checked\":{}}").is_err());
        assert!(verdicts_from_bytes(b"{\"version\":1}").is_err());
        assert!(verdicts_from_bytes(b"{\"version\":1,\"checked\":[]}").is_err());
        assert!(verdicts_from_bytes(b"[]").is_err());
        assert!(verdicts_from_bytes(b"{ not json").is_err());
    }

    #[test]
    fn a_valid_state_reads_bool_verdicts_only() {
        let verdicts = verdicts_from_bytes(
            br#"{"version":1,"checked":{"a:0":true,"b:1":false,"c":"ignored"}}"#,
        )
        .expect("valid state");
        assert_eq!(verdicts.len(), 2, "non-bool entries are skipped");
        assert_eq!(verdicts.get("a:0"), Some(&true));
        assert_eq!(verdicts.get("b:1"), Some(&false));
    }
}
