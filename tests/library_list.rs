//! The library list of a whole node: its answers, and that it looks titles up in the ledger's
//! tables without copying a table for each title. This file has its own allocator, so it stays
//! apart from the other catalog tests.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use corestore::{Corestore, GetOptions};
use hypercore::storage::StoreOptions;
use peartube_native::node::Node;
use peartube_native::node::api::{Entry, SearchOptions};
use peartube_native::node::core::{CoreNode, create_node};
use serde_json::{Value, json};

const FOLLOWED: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const LIMIT: Duration = Duration::from_secs(60);
/// Followed titles with a block here, and as many with none.
const EACH: usize = 256;
/// A copy of the ledger's table of `EACH` cached films, or of `EACH` absent ones, is one
/// allocation of at least `EACH` 32-byte keys. The rows of one title are far smaller.
const TABLE_BYTES: usize = EACH * 32;

/// Counts the allocations big enough to hold a copy of a ledger table.
struct TableAllocations;

static TABLES: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for TableAllocations {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if layout.size() >= TABLE_BYTES {
            TABLES.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        unsafe { System.dealloc(block, layout) }
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        unsafe { System.realloc(block, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: TableAllocations = TableAllocations;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn film(id: &str, blobs: &str) -> Value {
    json!({
        "type": "announce", "id": id, "title": format!("Title {id}"), "size": 2000,
        "sha256": format!("{:0>64}", hex(id.as_bytes())), "blobs": blobs,
        "blob": { "blockOffset": 0, "blockLength": 2, "byteOffset": 0, "byteLength": 2000 }
    })
}

async fn search(node: &CoreNode, options: Value) -> Vec<Entry> {
    let options: SearchOptions = serde_json::from_value(options).expect("options");
    tokio::time::timeout(LIMIT, node.search(None, options))
        .await
        .expect("search timeout")
        .expect("search")
}

fn ids(list: &[Entry]) -> Vec<&str> {
    list.iter().map(|entry| entry.id.as_str()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_library_list_copies_no_ledger_table_for_each_title() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Film cores with their first block here, as playing a followed title leaves them.
    let store = Corestore::open_with_options(
        &dir.path().join("corestore"),
        StoreOptions {
            wal: true,
            memory: false,
            ..Default::default()
        },
    )
    .expect("store");
    let mut followed = Vec::new();
    for index in 0..EACH {
        let core = tokio::time::timeout(LIMIT, store.get(GetOptions::name(format!("f{index}"))))
            .await
            .expect("core timeout")
            .expect("core");
        core.append(&[vec![7u8; 1000]]).await.expect("append");
        let key = hex(core.key());
        core.close();
        followed.push(json!([
            format!("a{index}"),
            film(&format!("film:cached{index}"), &key)
        ]));
        followed.push(json!([
            format!("b{index}"),
            film(&format!("film:absent{index}"), &format!("{index:064x}"))
        ]));
    }
    tokio::time::timeout(LIMIT, store.close())
        .await
        .expect("store close timeout");
    let cache = json!({
        "version": 1,
        "channels": { FOLLOWED: { "entries": followed, "discovered": [] } }
    });
    std::fs::write(dir.path().join("catalog-cache.json"), cache.to_string()).expect("cache");

    let node = create_node(json!({
        "storage": dir.path(), "sources": [FOLLOWED], "bootstrap": ["127.0.0.1:9"],
        "worklet": true, "streamHost": "127.0.0.1", "streamPort": 0
    }))
    .await
    .expect("node");
    for (id, blobs) in [("own:1", "d1"), ("own:2", "d2"), ("own:3", "d3")] {
        node.append(film(id, &blobs.repeat(32)))
            .await
            .expect("announce");
    }
    let own = search(&node, json!({ "query": "own:" })).await;
    assert_eq!(ids(&own), ["own:1", "own:2", "own:3"]);
    node.remove(&own[0].key).await.expect("remove");
    node.remove(&own[1].key).await.expect("remove");
    let again = "d4".repeat(32);
    node.append(film("own:1", &again))
        .await
        .expect("announce again");

    // The first whole list fills the tables; every later one only reads them.
    let whole = search(&node, json!({})).await;
    assert_eq!(ids(&whole[..2]), ["own:1", "own:3"]);
    // A followed channel's rows have no fixed order between two starts.
    let mut listed = ids(&whole[2..]);
    listed.sort_unstable();
    let mut expected = Vec::new();
    for index in 0..EACH {
        expected.push(format!("film:cached{index}"));
        expected.push(format!("film:absent{index}"));
    }
    expected.sort_unstable();
    assert_eq!(listed, expected);
    assert!(
        whole[0].magnet_url.contains(&again),
        "the copy announced again"
    );
    for entry in &whole {
        let held = if entry.id.starts_with("film:cached") {
            1000
        } else {
            0
        };
        assert_eq!(entry.cached_bytes, held, "{}", entry.id);
    }

    let mut copied = Vec::new();
    for (options, rows) in [
        (json!({}), 0..whole.len()),
        (json!({ "limit": 50 }), 0..50),
        (json!({ "offset": 500, "limit": 50 }), 500..whole.len()),
        (json!({ "query": "TITLE OWN:" }), 0..2),
    ] {
        let before = TABLES.load(Ordering::Relaxed);
        let list = search(&node, options.clone()).await;
        let tables = TABLES.load(Ordering::Relaxed) - before;
        assert_eq!(list, whole[rows], "{options}");
        copied.push((options, tables));
    }
    println!("allocations the size of a table: {copied:?}");
    assert!(
        copied.iter().all(|(_, tables)| *tables < EACH / 2),
        "allocations the size of a table, for {} titles: {copied:?}",
        whole.len()
    );
    node.close().await.expect("close");
}
