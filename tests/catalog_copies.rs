//! A title owns the bytes this node holds of every copy of its file. After a failover between two
//! publishers' copies the node holds bytes of both, and the listing keeps one entry: that entry
//! carries the other copy's bytes, so the Library's "Saved here" adds up to the status total.

use std::collections::HashMap;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use corestore::{Corestore, GetOptions as StoreGetOptions};
use peartube_native::node::api::{Announce, SearchOptions, SourceObject, SourceSpec};
use peartube_native::node::apply::Apply;
use peartube_native::node::blobs::CopyMember;
use peartube_native::node::catalog::{Catalog, CatalogBlobs};
use peartube_native::node::channel::{Channel, Hooks};
use peartube_native::node::replication::ScopedReplication;
use peartube_native::node::sources::{Sources, SourcesDeps};
use serde_json::{Value, json};

const FILM_SHA: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const FIRST_COPY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const FOLLOWED: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const SECOND_COPY: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const OTHER_DEVICE: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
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

/// Blob cores holding the given bytes of the film, the copy groups the catalog reported, and the
/// announces in the order it met them.
struct HeldCopies(
    HashMap<[u8; 32], u64>,
    Mutex<Vec<Vec<CopyMember>>>,
    Mutex<Vec<Announce>>,
);

impl CatalogBlobs for HeldCopies {
    fn owned(&self, _blob: &[u8; 32]) -> bool {
        false
    }

    fn slot_contains(&self, _blob: &[u8; 32]) -> bool {
        false
    }

    fn set_alternates(&self, group: Vec<CopyMember>) {
        self.1.lock().expect("groups").push(group);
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
        entry: &'a Announce,
    ) -> Pin<Box<dyn Future<Output = u64> + Send + 'a>> {
        self.2.lock().expect("announces").push(entry.clone());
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

/// A catalog over the followed channels saved in `cache`.
async fn open_catalog(
    dir: &Path,
    cache: &Value,
    followed: &[&str],
    blobs: Arc<HeldCopies>,
) -> (Arc<Channel>, Arc<Catalog>) {
    let store = Corestore::open(dir).expect("corestore");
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

    let cache_file = dir.join("catalog-cache.json");
    std::fs::write(&cache_file, serde_json::to_vec(cache).expect("serialize"))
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
        &followed
            .iter()
            .map(|key| {
                SourceSpec::Object(SourceObject {
                    uri: None,
                    key: Some((*key).to_owned()),
                    kind: Some("channel".to_owned()),
                    alias: Some("Publishers".to_owned()),
                })
            })
            .collect::<Vec<_>>(),
    );
    let catalog = Catalog::new(channel.clone(), sources, blobs, None, None, false);
    (channel, catalog)
}

#[tokio::test]
async fn a_failed_over_film_owns_the_bytes_of_both_copies() {
    let dir = tempfile::tempdir().expect("tempdir");
    // The node played the first publisher's copy, then failed over to the second one.
    let blobs = Arc::new(HeldCopies(
        HashMap::from([([0xbb; 32], 1_000_000), ([0xdd; 32], 3_000_000)]),
        Mutex::default(),
        Mutex::default(),
    ));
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
    let (channel, catalog) = open_catalog(dir.path(), &cache, &[FOLLOWED], blobs).await;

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

/// A public copy of `id` in the blob core `blobs`, at block `offset`. `file` names the bytes.
fn copy(id: &str, file: u8, blobs: u8, offset: u64) -> Value {
    let mut entry = film(&hex(blobs));
    entry["id"] = json!(id);
    entry["title"] = json!(format!("Title {id}"));
    entry["sha256"] = json!(hex(file));
    entry["blob"]["blockOffset"] = json!(offset);
    entry
}

fn hex(byte: u8) -> String {
    format!("{byte:02x}").repeat(32)
}

/// The groups by a plain scan for each announce: groups in the order of their first copy, eight
/// copies at most, a second announce of a core takes over its place, private titles in none.
fn scanned_groups(announces: &[Announce]) -> Vec<Vec<(String, u64)>> {
    let mut groups: Vec<(String, Vec<(String, u64)>)> = Vec::new();
    for announce in announces.iter().filter(|a| a.wrapped_key.is_none()) {
        let member = (announce.blobs.clone(), announce.blob.block_offset);
        match groups.iter_mut().find(|(sha, _)| *sha == announce.sha256) {
            Some((_, group)) => {
                if let Some(slot) = group.iter_mut().find(|(blobs, _)| *blobs == member.0) {
                    *slot = member;
                } else if group.len() < 8 {
                    group.push(member);
                }
            }
            None => groups.push((announce.sha256.clone(), vec![member])),
        }
    }
    groups.retain(|(_, group)| group.len() > 1);
    groups.into_iter().map(|(_, group)| group).collect()
}

/// A followed channel's rows have no fixed order between two starts, so the expected groups and
/// list come from the order the catalog met them in. Pages and searches are cuts of the list.
#[tokio::test]
async fn copy_groups_and_listings_keep_catalog_order() {
    let mut first = vec![
        ("a", copy("film:x", 0xa1, 0x01, 0)),
        ("b", copy("film:alone", 0xa2, 0x02, 0)),
    ];
    let keys: Vec<String> = (0..10).map(|index| format!("w{index}")).collect();
    for (index, key) in keys.iter().enumerate() {
        first.push((key, copy("film:w", 0xa3, 0x10 + index as u8, 0)));
    }
    // Every core of the full group again, now at another offset.
    let again: Vec<String> = (0..10).map(|index| format!("v{index}")).collect();
    for (index, key) in again.iter().enumerate() {
        first.push((key, copy("film:w", 0xa3, 0x10 + index as u8, 62)));
    }
    let locked = |blobs| {
        let mut entry = copy("film:private", 0xa4, blobs, 0);
        entry["wrappedKey"] = json!("ab".repeat(72));
        entry["epoch"] = json!(1);
        entry
    };
    first.push(("c", locked(0x21)));
    first.push(("d", locked(0x22)));
    // The core of the first copy again, now at another offset.
    first.push(("e", copy("film:x", 0xa1, 0x01, 62)));
    // The other device: the same films, one of them held here, and another cut of one title.
    let second = vec![
        ("a", copy("film:new", 0xa5, 0x31, 0)),
        ("b", copy("film:w", 0xa3, 0x32, 0)),
        ("c", copy("film:x", 0xa1, 0x33, 0)),
        ("d", copy("film:alone", 0xa6, 0x34, 0)),
    ];
    let rows = first.len() + second.len();
    let cache = json!({
        "version": 1,
        "channels": {
            FOLLOWED: { "syncedAt": 1_700_000_000_000u64, "entries": first, "discovered": [] },
            OTHER_DEVICE: { "syncedAt": 1_700_000_000_000u64, "entries": second, "discovered": [] }
        }
    });
    let dir = tempfile::tempdir().expect("tempdir");
    let blobs = Arc::new(HeldCopies(
        HashMap::from([([0x33; 32], 3_000_000)]),
        Mutex::default(),
        Mutex::default(),
    ));
    let (channel, catalog) =
        open_catalog(dir.path(), &cache, &[FOLLOWED, OTHER_DEVICE], blobs.clone()).await;
    let list = async |options: SearchOptions| {
        tokio::time::timeout(TIMEOUT, catalog.search(None, options))
            .await
            .expect("catalog search timeout")
            .into_iter()
            .map(|entry| (entry.id, entry.sha256, entry.source))
            .collect::<Vec<_>>()
    };

    let all = list(SearchOptions::default()).await;
    let met = blobs.2.lock().expect("announces").clone();
    assert_eq!(met.len(), rows);
    let mut expected: Vec<(String, String, String)> = Vec::new();
    for announce in &met {
        if expected
            .iter()
            .any(|(id, sha, _)| (id, sha) == (&announce.id, &announce.sha256))
        {
            continue;
        }
        // Film x is held from the other device, so that copy is listed, in the first one's place.
        let other = announce.id == "film:x"
            || [0x31, 0x32, 0x34]
                .iter()
                .any(|blobs| announce.blobs == hex(*blobs));
        let source = if other { OTHER_DEVICE } else { FOLLOWED };
        expected.push((
            announce.id.clone(),
            announce.sha256.clone(),
            source.to_owned(),
        ));
    }
    assert_eq!(expected.len(), 6);
    assert_eq!(all, expected);
    let groups: Vec<Vec<(String, u64)>> = blobs
        .1
        .lock()
        .expect("groups")
        .iter()
        .map(|group| {
            group
                .iter()
                .map(|member| (member.blobs.clone(), member.blob.block_offset))
                .collect()
        })
        .collect();
    let mut sizes: Vec<_> = groups.iter().map(Vec::len).collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [2, 8], "film x and film w");
    assert_eq!(groups, scanned_groups(&met));

    for (offset, limit) in [(0, 2), (1, 3), (4, 50), (6, 2)] {
        let page = list(SearchOptions {
            offset: Some(offset.into()),
            limit: Some(limit.into()),
            ..Default::default()
        })
        .await;
        let cut: Vec<_> = all.iter().skip(offset).take(limit).cloned().collect();
        assert_eq!(page, cut, "offset {offset}, limit {limit}");
    }
    let found = list(SearchOptions {
        query: Some(Some("ALONE".to_owned())),
        ..Default::default()
    })
    .await;
    let alone: Vec<_> = all
        .iter()
        .filter(|(id, _, _)| id == "film:alone")
        .cloned()
        .collect();
    assert_eq!(alone.len(), 2);
    assert_eq!(found, alone);

    tokio::time::timeout(TIMEOUT, channel.close())
        .await
        .expect("channel close timeout");
}
