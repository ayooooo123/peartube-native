//! The app's `test/own-files-kept.test.js`: a file that this device added itself is never cache. Not
//! after the device joined another channel, not with a locked vault, and not after it was played
//! like any other film.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use peartube_native::node::Node;
use peartube_native::node::api::{Announce, OpenUri, PutMeta};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use serde_json::{Map, json};

const ID: &str = "imdb:tt0000001";
const BLOCKS: u64 = 3;
const BLOCK: usize = 512 * 1024;

async fn open(storage: &Path, another_channel: bool) -> Arc<CoreNode> {
    let mut options = json!({
        "storage": storage, "bootstrap": ["127.0.0.1:9"], "worklet": true
    });
    if another_channel {
        options["tracker"] = json!("c".repeat(64));
        options["join"] = json!(true);
    }
    tokio::time::timeout(Duration::from_secs(60), create_node(options))
        .await
        .expect("the node starts in time")
        .expect("create_node")
}

async fn add_film(storage: &Path) -> Announce {
    let node = open(storage, false).await;
    let bytes: Vec<u8> = (0..BLOCKS as usize * BLOCK)
        .map(|index| (index * 31 % 251) as u8)
        .collect();
    let meta = PutMeta {
        id: ID.into(),
        title: "Own film".into(),
        private_entry: None,
        epoch: None,
        store: None,
        expected_size: None,
        extra: Map::new(),
    };
    let published = node
        .publish(meta, NodeSource::bytes(bytes))
        .await
        .expect("publish");
    node.close().await.expect("close node");
    published.announce
}

/// Plays the film from a watch link, as a guest does, and waits until the play is in the saved
/// record of cached files.
async fn play(node: &CoreNode, storage: &Path, film: &Announce) {
    let blob = &film.blob;
    let link = format!(
        "peartube://watch/{}:{}:{}:{}:{}?id={ID}&title=Own%20film",
        film.blobs, blob.block_offset, blob.block_length, blob.byte_offset, blob.byte_length
    );
    let OpenUri::Watch { entry } = node.open_uri(&link, true).await.expect("open link") else {
        panic!("a watch link opens a film");
    };
    let found = node.find_entry(&entry.key).await.expect("find entry");
    let announce: Announce =
        serde_json::from_value(found.expect("the film is found")).expect("an entry");
    let request = hyper::Request::builder()
        .uri(node.stream_url(&announce).await)
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .expect("request");
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http();
    let body = tokio::time::timeout(Duration::from_secs(60), async {
        let response = client.request(request).await.expect("stream request");
        http_body_util::BodyExt::collect(response.into_body())
            .await
            .expect("body")
            .to_bytes()
    })
    .await
    .expect("the film plays in time");
    assert_eq!(body.len() as u64, blob.byte_length, "the film plays");

    let record = storage.join("cache-lru.json");
    tokio::time::timeout(Duration::from_secs(20), async {
        while !std::fs::read_to_string(&record).is_ok_and(|text| text.contains(&film.blobs)) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the play is recorded");
}

async fn clean(node: &CoreNode, automatic: bool) {
    if automatic {
        node.set_cache_max_bytes(1.0).await;
        // Without a name, cleanup spares the film that was played last.
        node.enforce_cache_ceiling(Some(&"f".repeat(64)))
            .await
            .expect("cleanup");
    } else {
        node.clear_cache(None, None).await.expect("Clear Cache");
    }
}

async fn blocks_of(node: &CoreNode, film: &Announce) -> u64 {
    let core = node.blob_core(&film.blobs).await.expect("open core");
    core.count_local(0, core.length())
}

async fn cleanup_keeps_an_own_film(locked_vault: bool, another_channel: bool) {
    let mut lost = Vec::new();
    for played in [false, true] {
        for automatic in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let film = add_film(dir.path()).await;
            if locked_vault {
                let node = open(dir.path(), false).await;
                node.setup_vault(json!({
                    "passphrase": "correct horse battery", "iterations": 10_000
                }))
                .await
                .expect("vault");
                node.close().await.expect("close node");
            }
            if played {
                let node = open(dir.path(), another_channel).await;
                play(&node, dir.path(), &film).await;
                node.close().await.expect("close node");
            }
            let node = open(dir.path(), another_channel).await;
            // Before the film plays again: automatic cleanup spares any film that has a reader.
            clean(&node, automatic).await;
            let mut blocks = blocks_of(&node, &film).await;
            // A film that lost blocks would wait here for peers.
            if played && blocks == BLOCKS {
                play(&node, dir.path(), &film).await;
                clean(&node, automatic).await;
                blocks = blocks_of(&node, &film).await;
            }
            if blocks != BLOCKS {
                lost.push(format!(
                    "played: {played}, automatic: {automatic}: {blocks} blocks"
                ));
            }
            node.close().await.expect("close node");
        }
    }
    assert!(lost.is_empty(), "the whole film must stay: {lost:?}");
}

#[tokio::test]
async fn cleanup_keeps_an_own_film_in_the_same_channel() {
    cleanup_keeps_an_own_film(false, false).await;
}

#[tokio::test]
async fn cleanup_keeps_an_own_film_in_another_channel() {
    cleanup_keeps_an_own_film(false, true).await;
}

#[tokio::test]
async fn cleanup_keeps_an_own_film_with_a_locked_vault() {
    cleanup_keeps_an_own_film(true, false).await;
}

#[tokio::test]
async fn cleanup_keeps_an_own_film_with_a_locked_vault_in_another_channel() {
    cleanup_keeps_an_own_film(true, true).await;
}
