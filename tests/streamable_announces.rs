//! Regression tests proving unstreamable (zero-byte, zero-block, invalid-blob) announces are
//! excluded from catalog search and catalog-cache hydration and rejected by `put` /
//! `publish_channel`, while genuine remote uncached P2P entries remain visible and streamable.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use corestore::{Corestore, GetOptions as StoreGetOptions};
use peartube_native::node::Node;
use peartube_native::node::api::{Announce, PutMeta, SearchOptions, SourceObject, SourceSpec};
use peartube_native::node::apply::Apply;
use peartube_native::node::catalog::{Catalog, CatalogBlobs};
use peartube_native::node::channel::{Channel, Hooks};
use peartube_native::node::core::{NodeSource, create_node};
use peartube_native::node::replication::ScopedReplication;
use peartube_native::node::sources::{Sources, SourcesDeps};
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
    });
}

struct TrapCatalogBlobs {
    kept_zero_blob: [u8; 32],
    probed: Mutex<Vec<[u8; 32]>>,
    cached_checked: Mutex<Vec<[u8; 32]>>,
}

impl CatalogBlobs for TrapCatalogBlobs {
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

    fn resolve_video_key(&self, _entry: &Announce) -> bool {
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
                leave_topic: Arc::new(|_| {}),
                make_apply: Arc::new(|key| Apply::new(key.to_owned())),
                flush: Arc::new(|| Box::pin(async {})),
                release_landing: Arc::new(|_, _| Box::pin(async {})),
                cache_file,
                worklet: true,
                cap: 4,
                max_active: Some(4),
            }),
            &[SourceSpec::Object(SourceObject {
                uri: None,
                key: Some(followed_key.to_owned()),
                kind: Some("channel".to_owned()),
                alias: Some("Trap Source".to_owned()),
            })],
        );

        let catalog = Catalog::new(channel.clone(), sources, blobs.clone(), None);

        // Also append the zero-byte kept-blob announce directly into the primary channel so it
        // reaches Catalog::collect's raw probe and emit loops even outside catalog-cache.json.
        tokio::time::timeout(
            TIMEOUT,
            channel.append(make_announce(
                "mb:soadtox000001:s01e04",
                "Zero Kept Oplog Trap",
                0,
                HEX_A,
                json!(HEX_D),
                0,
                0,
            )),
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

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
