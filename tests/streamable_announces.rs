//! Regression tests proving unstreamable (zero-byte, zero-block, invalid-blob) announces are
//! excluded from catalog search and catalog-cache hydration and rejected by `put` /
//! `publish_channel`, while genuine remote uncached P2P entries remain visible and streamable.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use corestore::{Corestore, GetOptions as StoreGetOptions};
use hypercore::storage::Alias;
use peartube_native::node::Node;
use peartube_native::node::api::{Announce, PutMeta, SearchOptions, SourceObject, SourceSpec};
use peartube_native::node::apply::Apply;
use peartube_native::node::blobs::{
    BlobHost, Blobs, ChannelView, Compact, ContentSwarm, SendFuture, ViewEntries,
};
use peartube_native::node::catalog::{Catalog, CatalogBlobs};
use peartube_native::node::channel::{Channel, Hooks};
use peartube_native::node::core::{NodeSource, create_node};
use peartube_native::node::replication::ScopedReplication;
use peartube_native::node::sources::{Sources, SourcesDeps};
use protomux::{Mux, StreamInfo};
use serde_json::{Map, Value, json};

const HEX_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const HEX_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const HEX_C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const HEX_D: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const HEX_E: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const TIMEOUT: Duration = Duration::from_secs(15);

fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(future)
}

fn hex_key_bytes(hex: &str) -> [u8; 32] {
    assert_eq!(hex.len(), 64);
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        let pair = hex.get(i * 2..i * 2 + 2).expect("hex64");
        *byte = u8::from_str_radix(pair, 16).expect("hex64");
    }
    out
}

fn make_announce(
    id: &str,
    title: &str,
    size: u64,
    sha256: &str,
    blobs: Value,
    block_length: u64,
    byte_length: u64,
) -> Value {
    json!({
        "type": "announce",
        "id": id,
        "title": title,
        "size": size,
        "sha256": sha256,
        "blobs": blobs,
        "blob": {
            "blockOffset": 0,
            "blockLength": block_length,
            "byteOffset": 0,
            "byteLength": byte_length
        }
    })
}

#[test]
fn catalog_search_filters_unstreamable_and_preserves_remote_uncached() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("node");
        let node = tokio::time::timeout(
            TIMEOUT,
            create_node(json!({
                "storage": storage.display().to_string(),
                "bootstrap": ["127.0.0.1:9"],
                "lanDiscovery": false,
                "worklet": true,
                "streamServer": true,
            })),
        )
        .await
        .expect("create_node timeout")
        .expect("create node");

        // Append zero-byte, zero-block, zero-byteLength, and valid remote uncached P2P announces
        // directly into the channel oplog to simulate historical or peer-authored entries.
        let zero_byte = make_announce(
            "mb:soadtox000001:s01e01",
            "System of a Down · Toxicity",
            0,
            HEX_A,
            json!(HEX_C),
            0,
            0,
        );
        let zero_block = make_announce(
            "mb:soadmez000001:s01e01",
            "System of a Down · Mezmerize",
            1024,
            HEX_A,
            json!(HEX_D),
            0,
            1024,
        );
        let zero_byte_len = make_announce(
            "mb:soadhyp000001:s01e01",
            "System of a Down · Hypnotize",
            1024,
            HEX_A,
            json!(HEX_E),
            1,
            0,
        );
        let valid_remote = make_announce(
            "mb:soadsteal0001:s01e01",
            "System of a Down · Steal This Album!",
            28_500_000,
            HEX_A,
            json!(HEX_B),
            55,
            28_500_000,
        );

        for op in [zero_byte, zero_block, zero_byte_len, valid_remote] {
            tokio::time::timeout(TIMEOUT, node.append(op))
                .await
                .expect("append timeout")
                .expect("append op");
        }

        // Full catalog search must hide all unstreamable entries and keep the remote uncached entry.
        let results = tokio::time::timeout(TIMEOUT, node.search(None, SearchOptions::default()))
            .await
            .expect("search timeout")
            .expect("search");
        assert_eq!(results.len(), 1, "unexpected catalog results: {results:?}");
        let remote = &results[0];
        assert_eq!(remote.id, "mb:soadsteal0001:s01e01");
        assert!(!remote.local, "remote uncached entry must have local=false");
        assert_eq!(remote.cached_bytes, 0);
        assert_eq!(remote.size, 28_500_000);
        assert!(
            remote.stream_url.starts_with("http://127.0.0.1:")
                && remote
                    .stream_url
                    .contains("?key=zq75zq75zq75zq75zq75zq75zq75zq75zq75zq75zq75zq75zq7o&blob="),
            "remote uncached entry must keep a valid stream_url: {}",
            remote.stream_url
        );
        assert!(
            remote.magnet_url.contains(HEX_B),
            "remote uncached entry must keep a valid magnet_url: {}",
            remote.magnet_url
        );

        // Direct ID range-read lookups must apply the exact same filter.
        for bad_id in [
            "mb:soadtox000001:s01e01",
            "mb:soadmez000001:s01e01",
            "mb:soadhyp000001:s01e01",
        ] {
            let bad =
                tokio::time::timeout(TIMEOUT, node.search(Some(bad_id), SearchOptions::default()))
                    .await
                    .expect("bad id search timeout")
                    .expect("bad id search");
            assert!(bad.is_empty(), "id {bad_id} should be excluded: {bad:?}");
        }
        let by_id = tokio::time::timeout(
            TIMEOUT,
            node.search(Some("mb:soadsteal0001:s01e01"), SearchOptions::default()),
        )
        .await
        .expect("valid id search timeout")
        .expect("valid id search");
        assert_eq!(by_id.len(), 1);
        assert_eq!(by_id[0].id, "mb:soadsteal0001:s01e01");
        assert!(!by_id[0].local);
        assert_eq!(by_id[0].cached_bytes, 0);

        // Local announce overlay on disk must only hold the streamable entry.
        let local_overlay_raw =
            std::fs::read_to_string(storage.join("local-announces.json")).expect("local overlay");
        let local_overlay: Value = serde_json::from_str(&local_overlay_raw).expect("parse overlay");
        let entries = local_overlay
            .get("entries")
            .and_then(Value::as_object)
            .expect("entries object");
        assert_eq!(entries.len(), 1, "local-announces overlay: {entries:?}");

        tokio::time::timeout(TIMEOUT, node.close())
            .await
            .expect("close timeout")
            .expect("close node");
    });
}

#[test]
fn catalog_cache_hydration_drops_unstreamable_and_preserves_remote_p2p() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("node");
        std::fs::create_dir_all(&storage).expect("mkdir storage");

        let followed_key = HEX_C;
        let valid_track = make_announce(
            "mb:soadsteal0001:s01e02",
            "System of a Down · Steal This Album!",
            24_000_000,
            HEX_A,
            json!(HEX_B),
            46,
            24_000_000,
        );
        let zero_track = make_announce(
            "mb:soadtox000001:s01e02",
            "System of a Down · Toxicity",
            0,
            HEX_A,
            json!(HEX_D),
            0,
            0,
        );
        let zero_block_track = make_announce(
            "mb:soadmez000001:s01e02",
            "System of a Down · Mezmerize",
            4096,
            HEX_A,
            json!(HEX_E),
            0,
            4096,
        );
        let invalid_blobs_track = make_announce(
            "mb:soadhyp000001:s01e02",
            "System of a Down · Hypnotize",
            10_000_000,
            HEX_A,
            json!("not-hex64"),
            20,
            10_000_000,
        );
        let missing_blobs_track = make_announce(
            "mb:soadhyp000001:s01e03",
            "System of a Down · Hypnotize 2",
            10_000_000,
            HEX_A,
            Value::Null,
            20,
            10_000_000,
        );

        let cache = json!({
            "version": 1,
            "channels": {
                followed_key: {
                    "syncedAt": 1_700_000_000_000u64,
                    "entries": [
                        ["sub-valid", valid_track],
                        ["sub-zero", zero_track],
                        ["sub-zero-block", zero_block_track],
                        ["sub-invalid-blobs", invalid_blobs_track],
                        ["sub-missing-blobs", missing_blobs_track],
                    ],
                    "discovered": []
                }
            }
        });
        std::fs::write(
            storage.join("catalog-cache.json"),
            serde_json::to_vec(&cache).expect("serialize cache"),
        )
        .expect("write catalog-cache.json");

        let node = tokio::time::timeout(
            TIMEOUT,
            create_node(json!({
                "storage": storage.display().to_string(),
                "sources": [{ "key": followed_key, "kind": "channel", "alias": "Followed" }],
                "bootstrap": ["127.0.0.1:9"],
                "lanDiscovery": false,
                "worklet": true,
                "streamServer": true,
            })),
        )
        .await
        .expect("create_node timeout")
        .expect("create node");

        let sources = tokio::time::timeout(TIMEOUT, node.list_sources())
            .await
            .expect("list_sources timeout");
        let followed = sources
            .iter()
            .find(|src| src.key == followed_key)
            .expect("followed source");
        assert_eq!(
            followed.entries,
            Some(1),
            "load_cached must only hydrate the 1 streamable entry, got: {followed:?}"
        );

        let results = tokio::time::timeout(TIMEOUT, node.search(None, SearchOptions::default()))
            .await
            .expect("search timeout")
            .expect("search");
        assert_eq!(results.len(), 1, "unexpected search results: {results:?}");
        assert_eq!(results[0].id, "mb:soadsteal0001:s01e02");
        assert!(!results[0].local);
        assert_eq!(results[0].cached_bytes, 0);
        assert_eq!(results[0].size, 24_000_000);
        assert!(
            results[0].stream_url.starts_with("http://127.0.0.1:")
                && results[0]
                    .stream_url
                    .contains("?key=zq75zq75zq75zq75zq75zq75zq75zq75zq75zq75zq75zq75zq7o&blob="),
            "cached remote entry must keep a valid stream_url: {}",
            results[0].stream_url
        );
        assert!(
            results[0].magnet_url.contains(HEX_B),
            "cached remote entry must keep a valid magnet_url: {}",
            results[0].magnet_url
        );

        let bad_lookup = tokio::time::timeout(
            TIMEOUT,
            node.search(Some("mb:soadtox000001:s01e02"), SearchOptions::default()),
        )
        .await
        .expect("bad lookup timeout")
        .expect("bad lookup");
        assert!(bad_lookup.is_empty());

        tokio::time::timeout(TIMEOUT, node.close())
            .await
            .expect("close timeout")
            .expect("close node");
    });
}

#[test]
fn put_and_publish_channel_reject_empty_and_invalid_announces() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("node");
        let node = tokio::time::timeout(
            TIMEOUT,
            create_node(json!({
                "storage": storage.display().to_string(),
                "bootstrap": ["127.0.0.1:9"],
                "lanDiscovery": false,
                "worklet": true,
                "streamServer": true,
            })),
        )
        .await
        .expect("create_node timeout")
        .expect("create node");

        // 1. Unnamed empty put must fail with Empty media stream and leave no owned blobs.
        let empty_put_err = tokio::time::timeout(
            TIMEOUT,
            node.put(
                PutMeta {
                    id: "mb:soadempty0001:s01e01".to_owned(),
                    title: "Empty Track".to_owned(),
                    store: None,
                    expected_size: None,
                    private_entry: None,
                    epoch: None,
                    extra: Map::new(),
                },
                NodeSource::bytes(Vec::new()),
            ),
        )
        .await
        .expect("put timeout")
        .expect_err("empty put must fail");
        assert!(
            empty_put_err.to_string().contains("Empty media stream"),
            "unexpected empty put error: {empty_put_err}"
        );

        // 2. Named empty put must also fail and purge its empty core cleanly.
        let empty_named_err = tokio::time::timeout(
            TIMEOUT,
            node.put(
                PutMeta {
                    id: "mb:soadempty0001:s01e02".to_owned(),
                    title: "Empty Named Track".to_owned(),
                    store: Some("job:empty-regression".to_owned()),
                    expected_size: None,
                    private_entry: None,
                    epoch: None,
                    extra: Map::new(),
                },
                NodeSource::bytes(Vec::new()),
            ),
        )
        .await
        .expect("named put timeout")
        .expect_err("named empty put must fail");
        assert!(
            empty_named_err.to_string().contains("Empty media stream"),
            "unexpected named empty put error: {empty_named_err}"
        );

        // 3. Empty publish must fail and never append an announce op.
        let empty_pub_err = tokio::time::timeout(
            TIMEOUT,
            node.publish(
                PutMeta {
                    id: "mb:soadempty0001:s01e03".to_owned(),
                    title: "Empty Publish".to_owned(),
                    store: None,
                    expected_size: None,
                    private_entry: None,
                    epoch: None,
                    extra: Map::new(),
                },
                NodeSource::bytes(Vec::new()),
            ),
        )
        .await
        .expect("publish timeout")
        .expect_err("empty publish must fail");
        assert!(
            empty_pub_err.to_string().contains("Empty media stream"),
            "unexpected empty publish error: {empty_pub_err}"
        );

        // 4. publish_channel with zero-byte, zero-block, zero-byteLength, or invalid-blobs
        // payloads must all fail with Invalid channel announce payload.
        let invalid_payloads = [
            make_announce(
                "mb:soadempty0001:s01e04",
                "Zero Size",
                0,
                HEX_A,
                json!(HEX_B),
                0,
                0,
            ),
            make_announce(
                "mb:soadempty0001:s01e05",
                "Zero Blocks",
                1024,
                HEX_A,
                json!(HEX_B),
                0,
                1024,
            ),
            make_announce(
                "mb:soadempty0001:s01e06",
                "Zero ByteLength",
                1024,
                HEX_A,
                json!(HEX_B),
                1,
                0,
            ),
            make_announce(
                "mb:soadempty0001:s01e07",
                "Invalid Blobs",
                1024,
                HEX_A,
                json!("not-hex64"),
                1,
                1024,
            ),
        ];
        for payload in invalid_payloads {
            let err = tokio::time::timeout(TIMEOUT, node.publish_channel(payload, None))
                .await
                .expect("publish_channel timeout")
                .expect_err("invalid publish_channel payload must fail");
            assert!(
                err.to_string().contains("Invalid channel announce payload"),
                "unexpected publish_channel error: {err}"
            );
        }

        let after_invalid =
            tokio::time::timeout(TIMEOUT, node.search(None, SearchOptions::default()))
                .await
                .expect("search timeout")
                .expect("search");
        assert!(
            after_invalid.is_empty(),
            "rejected uploads/announces must leave catalog empty: {after_invalid:?}"
        );
        let status = tokio::time::timeout(TIMEOUT, node.status())
            .await
            .expect("status timeout");
        assert_eq!(status.blob_bytes, 0);

        // 5. Positive control: non-empty publish and valid streamable publish_channel succeed.
        let valid_pub = tokio::time::timeout(
            TIMEOUT,
            node.publish(
                PutMeta {
                    id: "mb:soadvalid0001:s01e01".to_owned(),
                    title: "Valid Local Track".to_owned(),
                    store: None,
                    expected_size: None,
                    private_entry: None,
                    epoch: None,
                    extra: Map::new(),
                },
                NodeSource::bytes(vec![0x5a; 4096]),
            ),
        )
        .await
        .expect("valid publish timeout")
        .expect("valid publish must succeed");
        assert_eq!(valid_pub.announce.size, 4096);

        let valid_remote_op = make_announce(
            "mb:soadvalid0001:s01e02",
            "Valid Remote Track",
            8192,
            HEX_A,
            json!(HEX_B),
            1,
            8192,
        );
        let valid_channel_pub =
            tokio::time::timeout(TIMEOUT, node.publish_channel(valid_remote_op, None))
                .await
                .expect("valid publish_channel timeout")
                .expect("valid publish_channel must succeed");
        assert_eq!(valid_channel_pub.announce.size, 8192);

        let final_results =
            tokio::time::timeout(TIMEOUT, node.search(None, SearchOptions::default()))
                .await
                .expect("final search timeout")
                .expect("final search");
        assert_eq!(final_results.len(), 2);
        let local_entry = final_results
            .iter()
            .find(|e| e.id == "mb:soadvalid0001:s01e01")
            .expect("local entry");
        assert!(local_entry.local);
        assert_eq!(local_entry.cached_bytes, 4096);
        let remote_entry = final_results
            .iter()
            .find(|e| e.id == "mb:soadvalid0001:s01e02")
            .expect("remote entry");
        assert!(!remote_entry.local);
        assert_eq!(remote_entry.cached_bytes, 0);
        assert_eq!(remote_entry.size, 8192);

        tokio::time::timeout(TIMEOUT, node.close())
            .await
            .expect("close timeout")
            .expect("close node");

        // Verify the named empty upload actually removed its Corestore alias on disk.
        let store = Corestore::open(&storage.join("corestore")).expect("reopen corestore");
        let empty_alias = Alias {
            namespace: *store.namespace_key(),
            name: "job:empty-regression".to_owned(),
        };
        assert_eq!(
            store
                .storage()
                .get_alias(&empty_alias)
                .expect("read empty alias"),
            None,
            "named empty put must purge its Corestore alias"
        );
    });
}

struct TrapCatalogBlobs {
    kept_zero_blob: [u8; 32],
    probed: Mutex<Vec<[u8; 32]>>,
    cached_checked: Mutex<Vec<[u8; 32]>>,
}

impl CatalogBlobs for TrapCatalogBlobs {
    fn blob_gate(
        &self,
        _blob: [u8; 32],
    ) -> Pin<Box<dyn Future<Output = Option<tokio::sync::OwnedMutexGuard<()>>> + Send + '_>> {
        Box::pin(async { None })
    }

    fn owned(&self, _blob: &[u8; 32]) -> bool {
        false
    }

    fn slot_contains(&self, blob: &[u8; 32]) -> bool {
        *blob == self.kept_zero_blob
    }

    fn is_kept(&self, blob: &[u8; 32]) -> bool {
        *blob == self.kept_zero_blob
    }

    fn slot_keys(&self) -> Vec<[u8; 32]> {
        vec![self.kept_zero_blob]
    }

    fn open_core(&self, _blob: &[u8; 32]) -> bool {
        false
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
        self.probed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend_from_slice(discovery);
        Some(vec![None; discovery.len()])
    }

    fn mark_absent(&self, _discovery: &[u8; 32]) {}

    fn record_probe(&self, _blob: [u8; 32], _length: u64, _byte_length: u64, _blocks: u64) {}

    fn blob_core<'a>(
        &'a self,
        blob: &'a [u8; 32],
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        self.probed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(*blob);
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
        self.cached_checked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(*blob);
        Box::pin(async { 0 })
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

#[test]
fn catalog_search_never_probes_or_marks_local_zero_size_kept_blob() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Corestore::open(dir.path()).expect("corestore");
        let closing = Arc::new(AtomicBool::new(false));
        let replication = ScopedReplication::new(store.clone(), closing.clone());
        let tracker_store = store.namespace("tracker");
        let probe =
            tokio::time::timeout(TIMEOUT, tracker_store.get(StoreGetOptions::name("local")))
                .await
                .expect("probe timeout")
                .expect("probe local core");
        let primary_key = *probe.key();
        probe.close();
        let primary_hex = hex_encode(&primary_key);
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

        let zero_blob = hex_key_bytes(HEX_D);
        let valid_blob = hex_key_bytes(HEX_B);
        let blobs = Arc::new(TrapCatalogBlobs {
            kept_zero_blob: zero_blob,
            probed: Mutex::new(Vec::new()),
            cached_checked: Mutex::new(Vec::new()),
        });

        let followed_key = HEX_C;
        let cache = json!({
            "version": 1,
            "channels": {
                followed_key: {
                    "syncedAt": 1_700_000_000_000u64,
                    "entries": [
                        [
                            "sub-valid",
                            make_announce(
                                "mb:soadsteal0001:s01e03",
                                "Valid Remote",
                                28_500_000,
                                HEX_A,
                                json!(HEX_B),
                                55,
                                28_500_000,
                            )
                        ],
                        [
                            "sub-zero",
                            make_announce(
                                "mb:soadtox000001:s01e03",
                                "Zero Kept Trap",
                                0,
                                HEX_A,
                                json!(HEX_D),
                                0,
                                0,
                            )
                        ]
                    ],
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
                make_apply: Arc::new(|key| Apply::new(key.to_owned())),
                flush: Arc::new(|| Box::pin(async {})),
                release_landing: Arc::new(|_, _| Box::pin(async {})),
                add_access_key: Arc::new(|_, _, _| Box::pin(async { Ok(()) })),
                cache_file,
                worklet: true,
                cap: 4,
                max_active: Some(4),
                local_db: None,
            }),
            &[SourceSpec::Object(SourceObject {
                uri: None,
                key: Some(followed_key.to_owned()),
                kind: Some("channel".to_owned()),
                alias: Some("Trap Source".to_owned()),
            })],
        );

        let catalog = Catalog::new(channel.clone(), sources, blobs.clone(), None, None, false);

        // Also append the zero-byte kept-blob announce directly into the primary channel so it
        // reaches Catalog::collect's raw probe and emit loops even outside catalog-cache.json.
        tokio::time::timeout(
            TIMEOUT,
            Channel::append(
                &channel,
                make_announce(
                    "mb:soadtox000001:s01e04",
                    "Zero Kept Oplog Trap",
                    0,
                    HEX_A,
                    json!(HEX_D),
                    0,
                    0,
                ),
            ),
        )
        .await
        .expect("channel append timeout")
        .expect("channel append");

        let results = tokio::time::timeout(TIMEOUT, catalog.search(None, SearchOptions::default()))
            .await
            .expect("catalog search timeout");
        assert_eq!(
            results.len(),
            1,
            "zero-byte kept-blob entry must not appear: {results:?}"
        );
        assert_eq!(results[0].id, "mb:soadsteal0001:s01e03");
        assert!(!results[0].local);
        assert_eq!(results[0].cached_bytes, 0);

        {
            let probed = blobs.probed.lock().unwrap_or_else(|e| e.into_inner());
            assert!(
                !probed.contains(&zero_blob),
                "unstreamable announce blob must never be probed: {probed:?}"
            );
            assert!(
                probed.contains(&valid_blob),
                "valid remote uncached blob must still be probed: {probed:?}"
            );
            let checked = blobs
                .cached_checked
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            assert!(
                !checked.contains(&zero_blob),
                "unstreamable announce blob must never reach entry_cached_bytes"
            );
        }

        tokio::time::timeout(TIMEOUT, channel.close())
            .await
            .expect("channel close timeout");
    });
}

#[test]
fn named_empty_put_with_expected_size_purges_core_while_partial_preserves_resume() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("node");
        let node = tokio::time::timeout(
            TIMEOUT,
            create_node(json!({
                "storage": storage.display().to_string(),
                "bootstrap": ["127.0.0.1:9"],
                "lanDiscovery": false,
                "worklet": true,
                "streamServer": false,
            })),
        )
        .await
        .expect("create_node timeout")
        .expect("create node");

        // 1. Named empty upload with positive expected_size fails with Truncated AND must purge
        // its empty named core and alias.
        let empty_expected_err = tokio::time::timeout(
            TIMEOUT,
            node.put(
                PutMeta {
                    id: "mb:soadtrunc0001:s01e01".to_owned(),
                    title: "Empty Truncated".to_owned(),
                    store: Some("job:empty-with-expected".to_owned()),
                    expected_size: Some(Some(4096)),
                    private_entry: None,
                    epoch: None,
                    extra: Map::new(),
                },
                NodeSource::bytes(Vec::new()),
            ),
        )
        .await
        .expect("empty expected put timeout")
        .expect_err("empty upload with positive expected_size must fail");
        assert!(
            empty_expected_err
                .to_string()
                .contains("Truncated transfer"),
            "unexpected error for empty upload with expected_size: {empty_expected_err}"
        );

        // 2. Positive control: a nonempty partial named upload fails with Truncated AND MUST
        // keep its Corestore alias and written bytes so a retry can resume cleanly.
        let full_payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        let partial_err = tokio::time::timeout(
            TIMEOUT,
            node.put(
                PutMeta {
                    id: "mb:soadtrunc0001:s01e02".to_owned(),
                    title: "Partial Resumable".to_owned(),
                    store: Some("job:partial-resume".to_owned()),
                    expected_size: Some(Some(full_payload.len() as u64)),
                    private_entry: None,
                    epoch: None,
                    extra: Map::new(),
                },
                NodeSource::bytes(full_payload[..2048].to_vec()),
            ),
        )
        .await
        .expect("partial put timeout")
        .expect_err("partial upload must fail with Truncated");
        assert!(
            partial_err.to_string().contains("Truncated transfer"),
            "unexpected error for partial upload: {partial_err}"
        );

        tokio::time::timeout(TIMEOUT, node.close())
            .await
            .expect("close timeout")
            .expect("close node");

        // Inspect Corestore directly on disk to confirm alias/core removal vs preservation.
        {
            let store = Corestore::open(&storage.join("corestore")).expect("open corestore");
            let ns = *store.namespace_key();
            let empty_alias = Alias {
                namespace: ns,
                name: "job:empty-with-expected".to_owned(),
            };
            assert_eq!(
                store
                    .storage()
                    .get_alias(&empty_alias)
                    .expect("get empty alias"),
                None,
                "named empty upload with positive expected_size must remove its Corestore alias"
            );

            let partial_alias = Alias {
                namespace: ns,
                name: "job:partial-resume".to_owned(),
            };
            let partial_disc = store
                .storage()
                .get_alias(&partial_alias)
                .expect("get partial alias")
                .expect("nonempty partial upload must keep its Corestore alias");
            let reopened = tokio::time::timeout(
                TIMEOUT,
                store.get(StoreGetOptions::name("job:partial-resume")),
            )
            .await
            .expect("reopen partial core timeout")
            .expect("reopen partial core");
            assert_eq!(
                *reopened.discovery_key(),
                partial_disc,
                "alias must point to the partial resumable core"
            );
            assert!(
                reopened.length() > 0,
                "partial core must retain written blocks"
            );
            assert_eq!(
                reopened.byte_length(),
                2048,
                "partial core must retain its 2048 written bytes"
            );
            reopened.close();
        }

        // Reopen node and resume the preserved partial named upload to completion.
        let resumed_node = tokio::time::timeout(
            TIMEOUT,
            create_node(json!({
                "storage": storage.display().to_string(),
                "bootstrap": ["127.0.0.1:9"],
                "lanDiscovery": false,
                "worklet": true,
                "streamServer": false,
            })),
        )
        .await
        .expect("reopen node timeout")
        .expect("reopen node");

        let resumed = tokio::time::timeout(
            TIMEOUT,
            resumed_node.put(
                PutMeta {
                    id: "mb:soadtrunc0001:s01e02".to_owned(),
                    title: "Partial Resumable".to_owned(),
                    store: Some("job:partial-resume".to_owned()),
                    expected_size: Some(Some(full_payload.len() as u64)),
                    private_entry: None,
                    epoch: None,
                    extra: Map::new(),
                },
                NodeSource::bytes(full_payload.clone()),
            ),
        )
        .await
        .expect("resumed put timeout")
        .expect("resumed partial upload must succeed");
        assert_eq!(resumed.size, full_payload.len() as u64);

        tokio::time::timeout(TIMEOUT, resumed_node.close())
            .await
            .expect("close resumed node timeout")
            .expect("close resumed node");
    });
}

#[test]
fn find_entry_filters_unstreamable_and_preserves_remote_uncached() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("node");
        let node = tokio::time::timeout(
            TIMEOUT,
            create_node(json!({
                "storage": storage.display().to_string(),
                "bootstrap": ["127.0.0.1:9"],
                "lanDiscovery": false,
                "worklet": true,
                "streamServer": true,
            })),
        )
        .await
        .expect("create_node timeout")
        .expect("create node");

        let status = tokio::time::timeout(TIMEOUT, node.status())
            .await
            .expect("status timeout");
        let primary = status.channel;
        let writer = status.writer;

        let zero_op = make_announce(
            "mb:soadfind00001:s01e01",
            "Zero Direct Lookup",
            0,
            HEX_A,
            json!(HEX_C),
            0,
            0,
        );
        let zero_block_op = make_announce(
            "mb:soadfind00001:s01e02",
            "Zero Block Direct Lookup",
            1024,
            HEX_A,
            json!(HEX_D),
            0,
            1024,
        );
        let valid_remote_op = make_announce(
            "mb:soadfind00001:s01e03",
            "Valid Remote Direct Lookup",
            28_500_000,
            HEX_A,
            json!(HEX_B),
            55,
            28_500_000,
        );
        for op in [zero_op, zero_block_op, valid_remote_op] {
            tokio::time::timeout(TIMEOUT, node.append(op))
                .await
                .expect("append timeout")
                .expect("append");
        }

        let zero_sub = format!("mb:soadfind00001:s01e01/{writer}/{HEX_C}:0");
        let zero_block_sub = format!("mb:soadfind00001:s01e02/{writer}/{HEX_D}:0");
        let valid_sub = format!("mb:soadfind00001:s01e03/{writer}/{HEX_B}:0");

        // Check both before and after primary cache population, in unprefixed and channel: forms.
        for _ in 0..2 {
            for bad_key in [
                zero_sub.clone(),
                format!("channel:{primary}/{zero_sub}"),
                zero_block_sub.clone(),
                format!("channel:{primary}/{zero_block_sub}"),
            ] {
                let found = tokio::time::timeout(TIMEOUT, node.find_entry(&bad_key))
                    .await
                    .expect("find bad timeout")
                    .expect("find bad");
                assert!(
                    found.is_none(),
                    "find_entry must reject unstreamable key {bad_key}: {found:?}"
                );
            }
            for good_key in [valid_sub.clone(), format!("channel:{primary}/{valid_sub}")] {
                let found = tokio::time::timeout(TIMEOUT, node.find_entry(&good_key))
                    .await
                    .expect("find valid timeout")
                    .expect("find valid")
                    .expect("valid remote uncached P2P row must resolve in find_entry");
                assert_eq!(
                    found.get("id").and_then(Value::as_str),
                    Some("mb:soadfind00001:s01e03")
                );
                assert_eq!(found.get("blobs").and_then(Value::as_str), Some(HEX_B));
            }
            // Populate primary cache via search and re-check the cached find_entry path.
            let results =
                tokio::time::timeout(TIMEOUT, node.search(None, SearchOptions::default()))
                    .await
                    .expect("search timeout")
                    .expect("search");
            assert_eq!(results.len(), 1);
        }

        tokio::time::timeout(TIMEOUT, node.close())
            .await
            .expect("close timeout")
            .expect("close node");
    });
}

fn memory_mux_pair() -> (Mux, Mux) {
    struct ChanRead(tokio::sync::mpsc::UnboundedReceiver<Bytes>);
    struct ChanWrite(tokio::sync::mpsc::UnboundedSender<Bytes>);

    impl protomux::FrameRead for ChanRead {
        async fn read(&mut self) -> std::io::Result<Option<Bytes>> {
            Ok(self.0.recv().await)
        }
    }
    impl protomux::FrameWrite for ChanWrite {
        async fn write(&mut self, frame: Bytes) -> std::io::Result<()> {
            self.0
                .send(frame)
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "closed"))
        }

        async fn close(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let (tx_a, rx_b) = tokio::sync::mpsc::unbounded_channel();
    let (tx_b, rx_a) = tokio::sync::mpsc::unbounded_channel();
    let a = Mux::new(
        ChanRead(rx_a),
        ChanWrite(tx_a),
        StreamInfo {
            is_initiator: true,
            handshake_hash: Some([9u8; 64]),
            remote_public_key: Some([4u8; 32]),
        },
    );
    let b = Mux::new(
        ChanRead(rx_b),
        ChanWrite(tx_b),
        StreamInfo {
            is_initiator: false,
            handshake_hash: Some([9u8; 64]),
            remote_public_key: Some([3u8; 32]),
        },
    );
    (a, b)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sources_live_full_and_incremental_refresh_filter_unstreamable() {
    let writer_dir = tempfile::tempdir().expect("writer tempdir");
    let follower_dir = tempfile::tempdir().expect("follower tempdir");
    let writer_root = Corestore::open(writer_dir.path()).expect("writer corestore");
    let follower_store = Corestore::open(follower_dir.path()).expect("follower corestore");
    let closing = Arc::new(AtomicBool::new(false));
    let writer_rep = ScopedReplication::new(writer_root.clone(), closing.clone());
    let follower_rep = ScopedReplication::new(follower_store.clone(), closing.clone());

    // Create a writable source channel in its own Corestore and replicate it to the follower
    // over an in-memory Protomux link so Sources runs both scan_view_full and incremental diff.
    let writer_ns = writer_root.namespace("tracker");
    let writer_probe = tokio::time::timeout(TIMEOUT, writer_ns.get(StoreGetOptions::name("local")))
        .await
        .expect("writer probe timeout")
        .expect("writer probe");
    let source_primary = *writer_probe.key();
    let source_disc = hypercore::crypto::discovery_key(&source_primary);
    writer_probe.close();
    let source_hex = hex_encode(&source_primary);
    let scope_id = format!("channel:{source_hex}");
    let writer_wakeup = writer_rep.wakeup_for(&scope_id);
    let writer_channel = tokio::time::timeout(
        TIMEOUT,
        Channel::open(
            writer_ns,
            None,
            source_primary,
            None,
            Apply::new(source_hex.clone()),
            Hooks::default(),
            writer_wakeup,
            closing.clone(),
            true,
        ),
    )
    .await
    .expect("writer channel open timeout")
    .expect("writer channel open");
    writer_channel.mark_use_primary();
    let writer_hex = writer_channel.local_key();

    // Batch 1 (exercising scan_view_full on first live refresh):
    // 1 zero-byte, 1 zero-block, 1 valid remote uncached P2P entry.
    for op in [
        make_announce(
            "mb:soadlive00001:s01e01",
            "Live Full Zero",
            0,
            HEX_A,
            json!(HEX_C),
            0,
            0,
        ),
        make_announce(
            "mb:soadlive00001:s01e02",
            "Live Full Zero Block",
            4096,
            HEX_A,
            json!(HEX_D),
            0,
            4096,
        ),
        make_announce(
            "mb:soadlive00001:s01e03",
            "Live Full Valid",
            12_000_000,
            HEX_A,
            json!(HEX_B),
            24,
            12_000_000,
        ),
    ] {
        tokio::time::timeout(TIMEOUT, Channel::append(&writer_channel, op))
            .await
            .expect("batch1 append timeout")
            .expect("batch1 append");
    }
    tokio::time::timeout(TIMEOUT, writer_channel.applied())
        .await
        .expect("batch1 applied timeout");
    writer_rep.register_topic(source_disc, &scope_id);
    tokio::time::timeout(
        TIMEOUT,
        writer_rep.register_bee(&scope_id, writer_channel.auto().clone()),
    )
    .await
    .expect("writer register_bee timeout");

    let cache_file = follower_dir.path().join("catalog-cache.json");
    let sources = Sources::new(
        Arc::new(SourcesDeps {
            store: follower_store.clone(),
            replication: follower_rep.clone(),
            closing: closing.clone(),
            update: Arc::new(|| {}),
            join_topic: Arc::new(|_| {}),
            leave_topic: Arc::new(|_| Box::pin(async {})),
            make_apply: Arc::new(|key| Apply::new(key.to_owned())),
            flush: Arc::new(|| Box::pin(async {})),
            release_landing: Arc::new(|_, _| Box::pin(async {})),
            add_access_key: Arc::new(|_, _, _| Box::pin(async { Ok(()) })),
            cache_file: cache_file.clone(),
            worklet: true,
            cap: 4,
            max_active: Some(4),
            local_db: None,
        }),
        &[SourceSpec::Object(SourceObject {
            uri: None,
            key: Some(source_hex.clone()),
            kind: Some("channel".to_owned()),
            alias: Some("Live Source".to_owned()),
        })],
    );

    // Wake the followed source and attach an in-memory Protomux connection between writer & follower.
    let woken = tokio::time::timeout(TIMEOUT, sources.wake(&source_hex, true))
        .await
        .expect("wake timeout");
    assert!(woken.is_some(), "followed source must wake");

    let (writer_mux, follower_mux) = memory_mux_pair();
    writer_rep.replicate_conn(&writer_mux, &[source_disc]);
    follower_rep.replicate_conn(&follower_mux, &[source_disc]);
    writer_mux.ready();
    follower_mux.ready();

    // First refresh runs scan_view_full once the replicated view lands.
    let deadline1 = Instant::now() + TIMEOUT;
    loop {
        let ok = tokio::time::timeout(TIMEOUT, sources.refresh(&source_hex, true))
            .await
            .expect("full refresh timeout");
        if ok && sources.list(None)[0].entries == Some(1) {
            break;
        }
        assert!(
            Instant::now() < deadline1,
            "timed out waiting for initial live full refresh: {:?}",
            sources.list(None)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let listed_after_full = sources.list(None);
    assert_eq!(listed_after_full.len(), 1);
    assert_eq!(
        listed_after_full[0].entries,
        Some(1),
        "scan_view_full must only count the 1 streamable entry"
    );
    sources.flush();
    let saved_full: Value =
        serde_json::from_str(&std::fs::read_to_string(&cache_file).expect("read cache1"))
            .expect("parse cache1");
    let saved_full_entries = saved_full["channels"][&source_hex]["entries"]
        .as_array()
        .expect("cache1 entries array");
    assert_eq!(
        saved_full_entries.len(),
        1,
        "catalog-cache.json must only persist streamable entries after full scan: {saved_full_entries:?}"
    );
    assert_eq!(
        saved_full_entries[0][1]["id"].as_str(),
        Some("mb:soadlive00001:s01e03")
    );

    // Batch 2 (exercising try_incremental_diff -> apply_incremental_keys):
    // 1 new zero-byte announce + 1 new valid remote uncached announce.
    for op in [
        make_announce(
            "mb:soadlive00001:s01e04",
            "Live Inc Zero",
            0,
            HEX_A,
            json!(HEX_E),
            0,
            0,
        ),
        make_announce(
            "mb:soadlive00001:s01e05",
            "Live Inc Valid",
            16_000_000,
            HEX_A,
            json!(HEX_B),
            32,
            16_000_000,
        ),
    ] {
        tokio::time::timeout(TIMEOUT, Channel::append(&writer_channel, op))
            .await
            .expect("batch2 append timeout")
            .expect("batch2 append");
    }
    tokio::time::timeout(TIMEOUT, writer_channel.applied())
        .await
        .expect("batch2 applied timeout");
    tokio::time::timeout(
        TIMEOUT,
        writer_rep.sync_bee_cores(&scope_id, writer_channel.auto()),
    )
    .await
    .expect("writer sync_bee_cores timeout");

    let deadline2 = Instant::now() + TIMEOUT;
    loop {
        let ok = tokio::time::timeout(TIMEOUT, sources.refresh(&source_hex, true))
            .await
            .expect("incremental refresh timeout");
        if ok && sources.list(None)[0].entries == Some(2) {
            break;
        }
        assert!(
            Instant::now() < deadline2,
            "timed out waiting for incremental refresh: {:?}",
            sources.list(None)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let listed_after_inc = sources.list(None);
    assert_eq!(
        listed_after_inc[0].entries,
        Some(2),
        "apply_incremental_keys must ignore zero-byte announces and count only the 2 streamable entries"
    );
    sources.flush();
    let saved_inc: Value =
        serde_json::from_str(&std::fs::read_to_string(&cache_file).expect("read cache2"))
            .expect("parse cache2");
    let saved_inc_entries = saved_inc["channels"][&source_hex]["entries"]
        .as_array()
        .expect("cache2 entries array");
    assert_eq!(
        saved_inc_entries.len(),
        2,
        "catalog-cache.json must only persist the 2 streamable entries after incremental sync: {saved_inc_entries:?}"
    );
    let persisted_ids: HashSet<&str> = saved_inc_entries
        .iter()
        .filter_map(|pair| pair[1]["id"].as_str())
        .collect();
    assert_eq!(
        persisted_ids,
        HashSet::from(["mb:soadlive00001:s01e03", "mb:soadlive00001:s01e05"])
    );

    // Also verify Catalog::find_entry on the followed source rejects unstreamable rows and
    // preserves valid remote uncached rows.
    let primary_store = follower_store.namespace("tracker-primary");
    let primary_probe =
        tokio::time::timeout(TIMEOUT, primary_store.get(StoreGetOptions::name("local")))
            .await
            .expect("primary probe timeout")
            .expect("primary probe");
    let primary_key = *primary_probe.key();
    primary_probe.close();
    let primary_hex = hex_encode(&primary_key);
    let primary_wakeup = follower_rep.wakeup_for(&format!("channel:{primary_hex}"));
    let primary_channel = tokio::time::timeout(
        TIMEOUT,
        Channel::open(
            primary_store,
            None,
            primary_key,
            None,
            Apply::new(primary_hex),
            Hooks::default(),
            primary_wakeup,
            closing.clone(),
            true,
        ),
    )
    .await
    .expect("primary open timeout")
    .expect("primary open");
    let trap_blobs = Arc::new(TrapCatalogBlobs {
        kept_zero_blob: hex_key_bytes(HEX_C),
        probed: Mutex::new(Vec::new()),
        cached_checked: Mutex::new(Vec::new()),
    });
    let catalog = Catalog::new(
        primary_channel.clone(),
        sources.clone(),
        trap_blobs,
        None,
        None,
        false,
    );

    let bad_followed_key =
        format!("channel:{source_hex}/mb:soadlive00001:s01e04/{writer_hex}/{HEX_E}:0");
    assert!(
        tokio::time::timeout(TIMEOUT, catalog.find_entry(&bad_followed_key))
            .await
            .expect("find bad followed timeout")
            .is_none(),
        "followed find_entry must reject unstreamable row"
    );
    let good_followed_key =
        format!("channel:{source_hex}/mb:soadlive00001:s01e05/{writer_hex}/{HEX_B}:0");
    let found_followed = tokio::time::timeout(TIMEOUT, catalog.find_entry(&good_followed_key))
        .await
        .expect("find good followed timeout")
        .expect("followed find_entry must preserve valid remote uncached row");
    assert_eq!(
        found_followed.get("id").and_then(Value::as_str),
        Some("mb:soadlive00001:s01e05")
    );

    let record = sources.get(&source_hex).expect("source record");
    tokio::time::timeout(TIMEOUT, sources.hibernate(&record))
        .await
        .expect("hibernate timeout");
    tokio::time::timeout(TIMEOUT, primary_channel.close())
        .await
        .expect("primary close timeout");
    tokio::time::timeout(TIMEOUT, writer_channel.close())
        .await
        .expect("writer close timeout");
}

#[derive(Debug)]
struct FakeChannelError(String);

impl std::fmt::Display for FakeChannelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for FakeChannelError {}

struct FakeChannelView {
    primary: [u8; 32],
    writer: [u8; 32],
    entries: Mutex<ViewEntries>,
    appended: Mutex<Vec<Value>>,
}

#[derive(Clone)]
struct FakeChannelHandle(Arc<FakeChannelView>);

impl ChannelView for FakeChannelHandle {
    type Error = FakeChannelError;

    fn local_writer(&self) -> [u8; 32] {
        self.0.writer
    }

    fn primary_key(&self) -> [u8; 32] {
        self.0.primary
    }

    fn current_epoch(&self) -> SendFuture<'_, u64> {
        Box::pin(async { 0 })
    }

    fn local_role(&self) -> SendFuture<'_, String> {
        Box::pin(async { "owner".to_owned() })
    }

    fn update(&self) -> SendFuture<'_, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn entries(&self) -> SendFuture<'_, Result<ViewEntries, Self::Error>> {
        let entries = self
            .0
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Box::pin(async move { Ok(entries) })
    }

    fn append(&self, op: &Value) -> SendFuture<'_, Result<(), Self::Error>> {
        let op = op.clone();
        self.0
            .appended
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(op);
        Box::pin(async { Ok(()) })
    }

    fn mark_has_entries(&self) {}

    fn sync_writer_cores(&self) -> SendFuture<'_, ()> {
        Box::pin(async {})
    }
}

struct FakeSwarm {
    announced: Mutex<Vec<[u8; 32]>>,
}

#[derive(Clone)]
struct FakeSwarmHandle(Arc<FakeSwarm>);

impl ContentSwarm for FakeSwarmHandle {
    fn announce(&self, key: [u8; 32]) {
        self.0
            .announced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(key);
    }

    fn want(&self, _key: [u8; 32], _owned: bool, _holds_all: bool) {}

    fn leave(&self, _key: [u8; 32]) {}

    fn stop_announcing(&self, _key: [u8; 32]) {}

    fn down_bps(&self) -> f64 {
        0.0
    }

    fn up_bps(&self) -> f64 {
        0.0
    }

    fn inflight_range(&self) -> Option<(u32, u32)> {
        None
    }
}

struct FakeBlobHost {
    registered_channel_blobs: Mutex<Vec<[u8; 32]>>,
}

#[derive(Clone)]
struct FakeBlobHostHandle(Arc<FakeBlobHost>);

impl BlobHost for FakeBlobHostHandle {
    fn closing(&self) -> bool {
        false
    }

    fn update(&self) {}

    fn now_ms(&self) -> u64 {
        1_700_000_000_000
    }

    fn has_vault(&self) -> bool {
        false
    }

    fn epoch_key(&self, _channel_hex: &str, _epoch: u64) -> Option<[u8; 32]> {
        None
    }

    fn access_key(&self, _channel_hex: &str, _epoch: u64) -> Option<[u8; 32]> {
        None
    }

    fn find_announce(&self, _key: &str) -> SendFuture<'_, Option<Announce>> {
        Box::pin(async { None })
    }

    fn ephemeral_announces(&self) -> SendFuture<'_, Vec<Announce>> {
        Box::pin(async { Vec::new() })
    }

    fn refresh_catalog(&self) -> SendFuture<'_, ()> {
        Box::pin(async {})
    }

    fn db_disk_bytes(&self) -> u64 {
        0
    }

    fn free_bytes(&self) -> Option<u64> {
        None
    }

    fn flush(&self) -> SendFuture<'_, ()> {
        Box::pin(async {})
    }

    fn compact(&self, _policy: Compact) -> SendFuture<'_, ()> {
        Box::pin(async {})
    }

    fn register_channel_blob_key(&self, key: [u8; 32]) {
        self.0
            .registered_channel_blobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(key);
    }
}

#[test]
fn blobs_hydrate_owned_and_legacy_backfill_skip_unstreamable_announces() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Corestore::open(dir.path()).expect("corestore");
        let primary = [0x11; 32];
        let writer = [0x22; 32];
        let writer_hex = hex_encode(&writer);

        // Create two real writable cores in Corestore so hydrate_owned would otherwise mark both
        // owned if it did not check is_streamable_announce first.
        let valid_core = tokio::time::timeout(
            TIMEOUT,
            store.get(StoreGetOptions::name("video:hydrate-valid")),
        )
        .await
        .expect("valid core timeout")
        .expect("valid core");
        tokio::time::timeout(TIMEOUT, valid_core.append(&[b"audio-payload".as_slice()]))
            .await
            .expect("valid core append timeout")
            .expect("valid core append");
        let valid_key = *valid_core.key();
        let valid_hex = hex_encode(&valid_key);
        valid_core.close();

        let bad_core = tokio::time::timeout(
            TIMEOUT,
            store.get(StoreGetOptions::name("video:hydrate-bad")),
        )
        .await
        .expect("bad core timeout")
        .expect("bad core");
        tokio::time::timeout(TIMEOUT, bad_core.append(&[b"nonempty-trap".as_slice()]))
            .await
            .expect("bad core append timeout")
            .expect("bad core append");
        let bad_key = *bad_core.key();
        let bad_hex = hex_encode(&bad_key);
        bad_core.close();

        let zero_size_announce = make_announce(
            "mb:soadhyd000001:s01e01",
            "Hydrate Zero Size",
            0,
            HEX_A,
            json!(bad_hex),
            0,
            0,
        );
        let zero_block_announce = make_announce(
            "mb:soadhyd000001:s01e02",
            "Hydrate Zero Block",
            1024,
            HEX_A,
            json!(HEX_D),
            0,
            1024,
        );
        let valid_announce = make_announce(
            "mb:soadhyd000001:s01e03",
            "Hydrate Valid",
            13,
            HEX_A,
            json!(valid_hex),
            1,
            13,
        );

        let channel = Arc::new(FakeChannelView {
            primary,
            writer,
            entries: Mutex::new(vec![
                (
                    format!("mb:soadhyd000001:s01e01/{writer_hex}/{bad_hex}:0").into_bytes(),
                    serde_json::to_vec(&zero_size_announce).expect("json"),
                ),
                (
                    format!("mb:soadhyd000001:s01e02/{writer_hex}/{HEX_D}:0").into_bytes(),
                    serde_json::to_vec(&zero_block_announce).expect("json"),
                ),
                (
                    format!("mb:soadhyd000001:s01e03/{writer_hex}/{valid_hex}:0").into_bytes(),
                    serde_json::to_vec(&valid_announce).expect("json"),
                ),
            ]),
            appended: Mutex::new(Vec::new()),
        });
        let swarm = Arc::new(FakeSwarm {
            announced: Mutex::new(Vec::new()),
        });
        let host = Arc::new(FakeBlobHost {
            registered_channel_blobs: Mutex::new(Vec::new()),
        });

        let blobs = tokio::time::timeout(
            TIMEOUT,
            Blobs::open(
                dir.path().to_path_buf(),
                store.clone(),
                FakeChannelHandle(channel.clone()),
                FakeSwarmHandle(swarm.clone()),
                FakeBlobHostHandle(host.clone()),
                true,
            ),
        )
        .await
        .expect("Blobs::open timeout")
        .expect("Blobs::open");

        // Part A: hydrate_owned must register and own only the valid announce's blob key.
        tokio::time::timeout(TIMEOUT, blobs.hydrate_owned())
            .await
            .expect("hydrate_owned timeout")
            .expect("hydrate_owned");
        {
            let registered = host
                .registered_channel_blobs
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let unique: HashSet<[u8; 32]> = registered.iter().copied().collect();
            assert_eq!(
                unique,
                HashSet::from([valid_key]),
                "hydrate_owned must register only the valid streamable blob key: {registered:?}"
            );
            assert!(!registered.contains(&bad_key));
            assert!(!registered.contains(&hex_key_bytes(HEX_D)));
        }
        assert!(
            blobs.is_owned_blob(&valid_key),
            "valid announce blob core must be marked owned"
        );
        assert!(
            !blobs.is_owned_blob(&bad_key),
            "zero-size announce must never be marked owned even if its core has blocks"
        );

        // Part B: sync_local_channel must skip zero-byte, zero-block, and invalid-blob entries
        // in the legacy Hyperbee while still backfilling valid entries.
        let legacy_store = store.namespace("channel");
        let legacy_bee = tokio::time::timeout(TIMEOUT, hyperbee::Bee::open(&legacy_store, None))
            .await
            .expect("legacy bee open timeout")
            .expect("legacy bee open");
        let legacy_zero = make_announce(
            "mb:soadleg000001:s01e01",
            "Legacy Zero",
            0,
            HEX_A,
            json!(HEX_C),
            0,
            0,
        );
        let legacy_zero_block = make_announce(
            "mb:soadleg000001:s01e02",
            "Legacy Zero Block",
            4096,
            HEX_A,
            json!(HEX_D),
            0,
            4096,
        );
        let legacy_bad_blobs = make_announce(
            "mb:soadleg000001:s01e03",
            "Legacy Bad Blobs",
            4096,
            HEX_A,
            json!("not-hex64"),
            1,
            4096,
        );
        let legacy_valid = make_announce(
            "mb:soadleg000001:s01e04",
            "Legacy Valid",
            4096,
            HEX_A,
            json!(HEX_B),
            1,
            4096,
        );
        let mut batch = legacy_bee.batch();
        batch.put(
            b"entry/mb:soadleg000001:s01e01".as_slice(),
            serde_json::to_vec(&legacy_zero).expect("json"),
        );
        batch.put(
            b"entry/mb:soadleg000001:s01e02".as_slice(),
            serde_json::to_vec(&legacy_zero_block).expect("json"),
        );
        batch.put(
            b"entry/mb:soadleg000001:s01e03".as_slice(),
            serde_json::to_vec(&legacy_bad_blobs).expect("json"),
        );
        batch.put(
            b"entry/mb:soadleg000001:s01e04".as_slice(),
            serde_json::to_vec(&legacy_valid).expect("json"),
        );
        tokio::time::timeout(TIMEOUT, batch.flush())
            .await
            .expect("legacy flush timeout")
            .expect("legacy flush");
        tokio::time::timeout(TIMEOUT, legacy_bee.close())
            .await
            .expect("legacy bee close timeout");

        let sync = tokio::time::timeout(TIMEOUT, blobs.sync_local_channel())
            .await
            .expect("sync_local_channel timeout")
            .expect("sync_local_channel");
        assert_eq!(
            sync.backfilled, 1,
            "sync_local_channel must only backfill the 1 valid legacy announce"
        );
        assert_eq!(
            sync.total, 2,
            "sync_local_channel total must only count streamable existing + backfilled entries"
        );
        {
            let appended = channel.appended.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(
                appended.len(),
                1,
                "only 1 valid legacy announce must be appended: {appended:?}"
            );
            assert_eq!(
                appended[0].get("id").and_then(Value::as_str),
                Some("mb:soadleg000001:s01e04")
            );
            let announced = swarm.announced.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(
                *announced,
                vec![hex_key_bytes(HEX_B)],
                "only the valid legacy announce blob key may be announced"
            );
        }
    });
}

#[test]
fn unstreamable_same_key_replacement_evicts_local_overlay_across_refresh_and_restart() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("node");
        let node = tokio::time::timeout(
            TIMEOUT,
            create_node(json!({
                "storage": storage.display().to_string(),
                "bootstrap": ["127.0.0.1:9"],
                "lanDiscovery": false,
                "worklet": true,
                "streamServer": true,
            })),
        )
        .await
        .expect("create_node timeout")
        .expect("create node");

        let status = tokio::time::timeout(TIMEOUT, node.status())
            .await
            .expect("status timeout");
        let primary = status.channel;
        let writer = status.writer;

        let replaced_id = "mb:soadrepl00001:s01e01";
        let survivor_id = "mb:soadrepl00001:s01e02";
        let replaced_sub = format!("{replaced_id}/{writer}/{HEX_B}:0");
        let survivor_sub = format!("{survivor_id}/{writer}/{HEX_C}:0");

        // 1. Append two valid streamable rows so both enter the Autobee view and local overlay.
        let initial_valid = make_announce(
            replaced_id,
            "Replaced Track",
            12_000_000,
            HEX_A,
            json!(HEX_B),
            24,
            12_000_000,
        );
        let survivor_valid = make_announce(
            survivor_id,
            "Survivor Track",
            18_000_000,
            HEX_A,
            json!(HEX_C),
            36,
            18_000_000,
        );
        for op in [initial_valid, survivor_valid] {
            tokio::time::timeout(TIMEOUT, node.append(op))
                .await
                .expect("initial append timeout")
                .expect("initial append");
        }

        // Positive control: before replacement, both rows appear in search and find_entry.
        let before = tokio::time::timeout(TIMEOUT, node.search(None, SearchOptions::default()))
            .await
            .expect("before search timeout")
            .expect("before search");
        assert_eq!(before.len(), 2, "expected both initial rows: {before:?}");
        assert!(
            tokio::time::timeout(TIMEOUT, node.find_entry(&replaced_sub))
                .await
                .expect("before find timeout")
                .expect("before find")
                .is_some(),
            "positive control: valid row must resolve before replacement"
        );

        // 2. Append an unstreamable zero-size replacement with the EXACT same
        // (id, writer, blobs, blockOffset) key.
        let unstreamable_replacement =
            make_announce(replaced_id, "Replaced Track", 0, HEX_A, json!(HEX_B), 0, 0);
        tokio::time::timeout(TIMEOUT, node.append(unstreamable_replacement))
            .await
            .expect("replacement append timeout")
            .expect("replacement append");

        // Verify local-announces.json evicted ONLY the replaced key while keeping survivor.
        let overlay_raw =
            std::fs::read_to_string(storage.join("local-announces.json")).expect("read overlay");
        let overlay: Value = serde_json::from_str(&overlay_raw).expect("parse overlay");
        let overlay_entries = overlay
            .get("entries")
            .and_then(Value::as_object)
            .expect("overlay entries");
        assert!(
            !overlay_entries.contains_key(&replaced_sub),
            "replaced key must be evicted from local-announces.json: {overlay_entries:?}"
        );
        assert!(
            overlay_entries.contains_key(&survivor_sub),
            "unrelated survivor key must stay in local-announces.json: {overlay_entries:?}"
        );

        // 3. After refresh (full search, ID search, find_entry), replaced key must stay gone
        // while survivor stays visible and resolvable.
        let after_full = tokio::time::timeout(TIMEOUT, node.search(None, SearchOptions::default()))
            .await
            .expect("after full search timeout")
            .expect("after full search");
        assert_eq!(
            after_full.len(),
            1,
            "stale replaced row must not reappear in full search: {after_full:?}"
        );
        assert_eq!(after_full[0].id, survivor_id);

        let after_by_id = tokio::time::timeout(
            TIMEOUT,
            node.search(Some(replaced_id), SearchOptions::default()),
        )
        .await
        .expect("after id search timeout")
        .expect("after id search");
        assert!(
            after_by_id.is_empty(),
            "stale replaced row must not reappear in ID search: {after_by_id:?}"
        );

        for key in [
            replaced_sub.clone(),
            format!("channel:{primary}/{replaced_sub}"),
        ] {
            let found = tokio::time::timeout(TIMEOUT, node.find_entry(&key))
                .await
                .expect("after find replaced timeout")
                .expect("after find replaced");
            assert!(
                found.is_none(),
                "find_entry must reject replaced key {key}: {found:?}"
            );
        }
        assert!(
            tokio::time::timeout(TIMEOUT, node.find_entry(&survivor_sub))
                .await
                .expect("after find survivor timeout")
                .expect("after find survivor")
                .is_some(),
            "survivor must still resolve after refresh"
        );

        tokio::time::timeout(TIMEOUT, node.close())
            .await
            .expect("close timeout")
            .expect("close node");

        // 4. Restart the node from the same storage directory and re-verify full search,
        // ID search, and find_entry.
        let restarted = tokio::time::timeout(
            TIMEOUT,
            create_node(json!({
                "storage": storage.display().to_string(),
                "bootstrap": ["127.0.0.1:9"],
                "lanDiscovery": false,
                "worklet": true,
                "streamServer": true,
            })),
        )
        .await
        .expect("restarted create_node timeout")
        .expect("restarted create_node");

        let restarted_full =
            tokio::time::timeout(TIMEOUT, restarted.search(None, SearchOptions::default()))
                .await
                .expect("restarted full search timeout")
                .expect("restarted full search");
        assert_eq!(
            restarted_full.len(),
            1,
            "stale replaced row must stay absent after restart: {restarted_full:?}"
        );
        assert_eq!(restarted_full[0].id, survivor_id);

        let restarted_by_id = tokio::time::timeout(
            TIMEOUT,
            restarted.search(Some(replaced_id), SearchOptions::default()),
        )
        .await
        .expect("restarted id search timeout")
        .expect("restarted id search");
        assert!(
            restarted_by_id.is_empty(),
            "stale replaced row must stay absent in ID search after restart: {restarted_by_id:?}"
        );

        for key in [
            replaced_sub.clone(),
            format!("channel:{primary}/{replaced_sub}"),
        ] {
            let found = tokio::time::timeout(TIMEOUT, restarted.find_entry(&key))
                .await
                .expect("restarted find replaced timeout")
                .expect("restarted find replaced");
            assert!(
                found.is_none(),
                "find_entry must stay None for replaced key {key} after restart: {found:?}"
            );
        }
        let found_survivor = tokio::time::timeout(TIMEOUT, restarted.find_entry(&survivor_sub))
            .await
            .expect("restarted find survivor timeout")
            .expect("restarted find survivor")
            .expect("survivor must still resolve after restart");
        assert_eq!(
            found_survivor.get("id").and_then(Value::as_str),
            Some(survivor_id)
        );

        tokio::time::timeout(TIMEOUT, restarted.close())
            .await
            .expect("restarted close timeout")
            .expect("restarted close");
    });
}

#[test]
fn catalog_cache_hydration_enforces_decode_op_rules_and_allows_streamable_legacy_id() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("node");
        std::fs::create_dir_all(&storage).expect("mkdir storage");

        let followed_key = HEX_C;
        let bad_prefixed_id = make_announce(
            "mb:bad!",
            "Invalid Prefixed ID",
            24_000_000,
            HEX_A,
            json!(HEX_B),
            46,
            24_000_000,
        );
        let mut bad_claim = make_announce(
            "mb:valid",
            "Invalid Claim",
            24_000_000,
            HEX_A,
            json!(HEX_D),
            46,
            24_000_000,
        );
        bad_claim
            .as_object_mut()
            .expect("announce object")
            .insert("claim".to_owned(), json!("bad"));
        let bad_legacy_chars = make_announce(
            "bad!",
            "Invalid Legacy Chars",
            24_000_000,
            HEX_A,
            json!(HEX_E),
            46,
            24_000_000,
        );
        let mut legacy_bad_claim = make_announce(
            "deletedclaim",
            "Legacy Bad Claim",
            24_000_000,
            HEX_A,
            json!(HEX_E),
            46,
            24_000_000,
        );
        legacy_bad_claim
            .as_object_mut()
            .expect("announce object")
            .insert("claim".to_owned(), json!("bad"));
        let legacy_zero_size = make_announce(
            "deletedzero",
            "Legacy Zero Size",
            0,
            HEX_A,
            json!(HEX_E),
            0,
            0,
        );
        let valid_legacy = make_announce(
            "deleted",
            "Valid Legacy Hibernation Snapshot",
            24_000_000,
            HEX_A,
            json!(HEX_B),
            46,
            24_000_000,
        );

        let cache = json!({
            "version": 1,
            "channels": {
                followed_key: {
                    "syncedAt": 1_700_000_000_000u64,
                    "entries": [
                        ["sub-bad-id", bad_prefixed_id],
                        ["sub-bad-claim", bad_claim],
                        ["sub-bad-legacy-chars", bad_legacy_chars],
                        ["sub-legacy-bad-claim", legacy_bad_claim],
                        ["sub-legacy-zero", legacy_zero_size],
                        ["sub-valid-legacy", valid_legacy],
                    ],
                    "discovered": []
                }
            }
        });
        std::fs::write(
            storage.join("catalog-cache.json"),
            serde_json::to_vec(&cache).expect("serialize cache"),
        )
        .expect("write catalog-cache.json");

        let node = tokio::time::timeout(
            TIMEOUT,
            create_node(json!({
                "storage": storage.display().to_string(),
                "sources": [{ "key": followed_key, "kind": "channel", "alias": "Followed" }],
                "bootstrap": ["127.0.0.1:9"],
                "lanDiscovery": false,
                "worklet": true,
                "streamServer": true,
            })),
        )
        .await
        .expect("create_node timeout")
        .expect("create node");

        let sources = tokio::time::timeout(TIMEOUT, node.list_sources())
            .await
            .expect("list_sources timeout");
        let followed = sources
            .iter()
            .find(|src| src.key == followed_key)
            .expect("followed source");
        assert_eq!(
            followed.entries,
            Some(1),
            "only the valid streamable colon-free legacy entry must hydrate: {followed:?}"
        );

        let results = tokio::time::timeout(TIMEOUT, node.search(None, SearchOptions::default()))
            .await
            .expect("search timeout")
            .expect("search");
        assert_eq!(results.len(), 1, "unexpected search results: {results:?}");
        assert_eq!(results[0].id, "deleted");
        assert!(!results[0].local);
        assert_eq!(results[0].cached_bytes, 0);
        assert_eq!(results[0].size, 24_000_000);

        for rejected_id in ["mb:bad!", "mb:valid", "bad!", "deletedclaim", "deletedzero"] {
            let found = tokio::time::timeout(
                TIMEOUT,
                node.search(Some(rejected_id), SearchOptions::default()),
            )
            .await
            .expect("rejected id search timeout")
            .expect("rejected id search");
            assert!(
                found.is_empty(),
                "invalid cached entry {rejected_id} must not hydrate: {found:?}"
            );
        }

        tokio::time::timeout(TIMEOUT, node.close())
            .await
            .expect("close timeout")
            .expect("close node");
    });
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
