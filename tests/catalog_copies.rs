//! A title owns the bytes this node holds of every copy of its file. After a failover between two
//! publishers' copies the node holds bytes of both, and the listing keeps one entry: that entry
//! carries the other copy's bytes, so the Library's "Saved here" adds up to the status total.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use corestore::{Corestore, GetOptions as StoreGetOptions};
use peartube_native::node::api::{Announce, SearchOptions, SourceObject, SourceSpec};
use peartube_native::node::apply::Apply;
use peartube_native::node::catalog::{Catalog, CatalogBlobs};
use peartube_native::node::channel::{Channel, Hooks};
use peartube_native::node::replication::ScopedReplication;
use peartube_native::node::sources::{Sources, SourcesDeps};
use serde_json::{Value, json};

const FILM_SHA: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const FIRST_COPY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const FOLLOWED: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const SECOND_COPY: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const TIMEOUT: Duration = Duration::from_secs(15);

fn film(blobs: &str) -> Value {
    json!({
        "type": "announce",
        "id": "imdb:tt0133093",
        "title": "The Matrix",
        "size": 4_000_000u64,
        "sha256": FILM_SHA,
        "blobs": blobs,
        "blob": {
            "blockOffset": 0,
            "blockLength": 62,
            "byteOffset": 0,
            "byteLength": 4_000_000u64
        }
    })
}

/// Blob cores holding the given bytes of the film.
struct HeldCopies(HashMap<[u8; 32], u64>);

impl CatalogBlobs for HeldCopies {
    fn owned(&self, _blob: &[u8; 32]) -> bool {
        false
    }

    fn slot_contains(&self, _blob: &[u8; 32]) -> bool {
        false
    }

    fn slot_keys(&self) -> Vec<[u8; 32]> {
        Vec::new()
    }

    fn open_core(&self, blob: &[u8; 32]) -> bool {
        self.0.contains_key(blob)
    }

    fn cached_meta(&self, _blob: &[u8; 32]) -> Option<(u64, u64, u64)> {
        None
    }

    fn absent(&self, _discovery: &[u8; 32]) -> bool {
        false
    }

    fn blob_disc(&self, blob: &[u8; 32]) -> [u8; 32] {
        *blob
    }

    fn infos(&self, discovery: &[[u8; 32]]) -> Option<Vec<Option<(u64, u64)>>> {
        Some(vec![None; discovery.len()])
    }

    fn mark_absent(&self, _discovery: &[u8; 32]) {}

    fn record_probe(&self, _blob: [u8; 32], _length: u64, _byte_length: u64, _blocks: u64) {}

    fn blob_core<'a>(
        &'a self,
        _blob: &'a [u8; 32],
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }

    fn probe_blocks<'a>(
        &'a self,
        _blob: &'a [u8; 32],
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }

    fn entry_cached_bytes<'a>(
        &'a self,
        blob: &'a [u8; 32],
        _entry: &'a Announce,
    ) -> Pin<Box<dyn Future<Output = u64> + Send + 'a>> {
        let held = self.0.get(blob).copied().unwrap_or(0);
        Box::pin(async move { held })
    }

    fn resolve_video_key(&self, _source: &str, _entry: &Announce) -> bool {
        false
    }

    fn offer_copy(&self, _blob: &[u8; 32]) {}

    fn private_routing(&self) -> bool {
        false
    }

    fn join_source_swarm(&self, _source: &[u8; 32]) {}

    fn leave_source_swarm(&self, _source: &[u8; 32]) {}

    fn stream_url(&self, entry: &Announce) -> String {
        format!("http://127.0.0.1:8174/blob/{}", entry.blobs)
    }

    fn warm<'a>(&'a self, _entry: &'a Announce) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn a_failed_over_film_owns_the_bytes_of_both_copies() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Corestore::open(dir.path()).expect("corestore");
    let closing = Arc::new(AtomicBool::new(false));
    let replication = ScopedReplication::new(store.clone(), closing.clone());
    let tracker_store = store.namespace("tracker");
    let probe = tokio::time::timeout(TIMEOUT, tracker_store.get(StoreGetOptions::name("local")))
        .await
        .expect("probe timeout")
        .expect("probe local core");
    let primary_key = *probe.key();
    probe.close();
    let primary_hex: String = primary_key.iter().map(|b| format!("{b:02x}")).collect();
    let wakeup = replication.wakeup_for(&format!("channel:{primary_hex}"));
    let channel = tokio::time::timeout(
        TIMEOUT,
        Channel::open(
            tracker_store,
            None,
            primary_key,
            None,
            Apply::new(primary_hex),
            Hooks::default(),
            wakeup,
            closing.clone(),
            true,
        ),
    )
    .await
    .expect("channel open timeout")
    .expect("channel open");
    channel.mark_use_primary();

    // The node played the first publisher's copy, then failed over to the second one.
    let blobs = Arc::new(HeldCopies(HashMap::from([
        ([0xbb; 32], 1_000_000),
        ([0xdd; 32], 3_000_000),
    ])));
    let mut alias = film(FIRST_COPY);
    alias["id"] = json!("imdb:tt0133094");
    let mut other = film(FIRST_COPY);
    other["id"] = json!("imdb:tt0133095");
    other["blob"]["blockOffset"] = json!(62);
    let cache = json!({
        "version": 1,
        "channels": {
            FOLLOWED: {
                "syncedAt": 1_700_000_000_000u64,
                "entries": [["first", film(FIRST_COPY)], ["second", film(SECOND_COPY)],
                            ["alias", alias], ["other", other]],
                "discovered": []
            }
        }
    });
    let cache_file = dir.path().join("catalog-cache.json");
    std::fs::write(&cache_file, serde_json::to_vec(&cache).expect("serialize"))
        .expect("write cache");
    let sources = Sources::new(
        Arc::new(SourcesDeps {
            store: store.clone(),
            replication: replication.clone(),
            closing: closing.clone(),
            update: Arc::new(|| {}),
            join_topic: Arc::new(|_| {}),
            leave_topic: Arc::new(|_| Box::pin(async {})),
            add_access_key: Arc::new(|_, _, _| Box::pin(async { Ok(()) })),
            make_apply: Arc::new(|key| Apply::new(key.to_owned())),
            flush: Arc::new(|| Box::pin(async {})),
            release_landing: Arc::new(|_, _| Box::pin(async {})),
            cache_file,
            worklet: true,
            cap: 4,
            max_active: Some(4),
            local_db: None,
        }),
        &[SourceSpec::Object(SourceObject {
            uri: None,
            key: Some(FOLLOWED.to_owned()),
            kind: Some("channel".to_owned()),
            alias: Some("Publishers".to_owned()),
        })],
    );
    let catalog = Catalog::new(channel.clone(), sources, blobs, None, None, false);

    let results = tokio::time::timeout(TIMEOUT, catalog.search(None, SearchOptions::default()))
        .await
        .expect("catalog search timeout");
    assert_eq!(results.len(), 3, "three titles, one with failover");
    let listed: u64 = results
        .iter()
        .map(|r| r.listed_bytes.unwrap_or(r.cached_bytes + r.copy_bytes))
        .sum();
    assert_eq!(
        listed, 5_000_000,
        "two distinct ranges plus the second copy"
    );
    assert!(results.iter().all(|r| r.cached_bytes > 0));
    let entry = results.iter().find(|r| r.id == "imdb:tt0133093").unwrap();
    assert_eq!(
        (entry.cached_bytes, entry.copy_bytes),
        (3_000_000, 1_000_000),
        "the listed copy and the copy it failed over from"
    );
    let wire = serde_json::to_value(entry).expect("serialize entry");
    assert_eq!(wire["copyBytes"], json!(1_000_000));

    tokio::time::timeout(TIMEOUT, channel.close())
        .await
        .expect("channel close timeout");
}
