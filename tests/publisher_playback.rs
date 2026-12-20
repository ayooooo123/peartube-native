//! A followed channel, not the viewer or a copied announcement, selects the access key.
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use corestore::{Corestore, GetOptions};
use http_body_util::{BodyExt, Empty};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions, SourceSpec};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use peartube_native::node::meta_helpers::parse_hex32;
use serde_json::json;

const OTHER: &str = "cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34";

async fn play(url: &str, expected: &[u8]) {
    let body = tokio::time::timeout(Duration::from_secs(60), async {
        let client = Client::builder(TokioExecutor::new()).build_http::<Empty<Bytes>>();
        let response = client.get(url.parse().expect("URL")).await.expect("GET");
        assert!(response.status().is_success(), "{}", response.status());
        response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes()
    })
    .await
    .expect("playback answers in time");
    assert!(body.as_ref() == expected, "private playback bytes differ");
}

async fn open(options: serde_json::Value) -> std::sync::Arc<CoreNode> {
    tokio::time::timeout(Duration::from_secs(90), create_node(options))
        .await
        .expect("node opens in time")
        .expect("node opens")
}

// Replicate just the encrypted core, without handing the viewer the publisher's store or keys.
async fn replicate(from: &Path, to: &Path, key: [u8; 32]) {
    let writer = Corestore::open(&from.join("corestore")).expect("writer");
    let reader = Corestore::open(&to.join("corestore")).expect("reader");
    let source = writer.get(GetOptions::key(key)).await.expect("source");
    let dest = reader.get(GetOptions::key(key)).await.expect("dest");
    assert!(!dest.writable());
    let ((ar, aw), (br, bw)) = protomux::memory::duplex(64);
    let info = |is_initiator| protomux::StreamInfo {
        is_initiator,
        handshake_hash: Some([7; 64]),
        remote_public_key: None,
    };
    let a = protomux::Mux::new(ar, aw, info(true));
    let b = protomux::Mux::new(br, bw, info(false));
    source.core().replicate(&a);
    dest.core().replicate(&b);
    assert!(source.length() > 0);
    for i in 0..source.length() {
        let opts = hypercore::GetOptions {
            timeout: Some(Duration::from_secs(10)),
            ..Default::default()
        };
        let block = dest.get(i, opts).await.expect("replicate").expect("block");
        assert_eq!(Some(block), source.get_raw_local(i).expect("ciphertext"));
    }
    a.destroy();
    b.destroy();
    writer.close().await;
    reader.close().await;
}

async fn listing(node: &CoreNode, channel: &str) -> peartube_native::node::api::Entry {
    let opts = SearchOptions {
        source: Some(Some(channel.to_owned())),
        ..Default::default()
    };
    let mut rows = node.search(None, opts).await.expect("catalog");
    assert_eq!(rows.len(), 1);
    let row = rows.pop().expect("film");
    assert_eq!(row.source, channel);
    assert!(row.private_entry);
    row
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_playback_uses_only_the_followed_publisher() {
    let publisher = tempfile::tempdir().expect("publisher");
    let viewer = tempfile::tempdir().expect("viewer");
    let offline = json!(["127.0.0.1:9"]);
    let x = open(json!({
        "storage": publisher.path(), "bootstrap": offline, "lanDiscovery": false,
        "mnemonic": "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about"
    }))
    .await;
    let bytes = vec![37; 524_291];
    let meta = PutMeta {
        id: "imdb:tt0000998".into(),
        title: "Private film".into(),
        private_entry: Some(true),
        epoch: None,
        store: None,
        expected_size: Some(Some(bytes.len() as u64)),
        extra: Default::default(),
    };
    let film = x
        .publish(meta, NodeSource::bytes(bytes.as_slice()))
        .await
        .expect("publish");
    let link = x
        .identity(false)
        .await
        .expect("identity")
        .access_uri
        .expect("access");
    play(&film.stream_url, &bytes).await;
    x.close().await.expect("close X");
    drop(x);
    let channel = film.channel;
    let blob = parse_hex32(&film.announce.blobs).expect("blob");
    replicate(publisher.path(), viewer.path(), blob).await;
    let options = json!({
        "storage": viewer.path(), "bootstrap": offline, "lanDiscovery": false,
        "sources": [channel, OTHER], "streamServer": true
    });
    let snapshot = json!({"syncedAt": 1_700_000_000_000u64, "entries": [["film", film.announce]], "discovered": []});
    let cache = viewer.path().join("catalog-cache.json");
    let catalog =
        json!({"version": 1, "channels": { (channel.clone()): snapshot, (OTHER): snapshot }});
    std::fs::write(&cache, catalog.to_string()).expect("catalog");
    let b = open(options.clone()).await;
    assert_ne!(b.status().await.channel, channel);
    assert!(listing(&b, &channel).await.locked);
    b.add_source(SourceSpec::Uri(link), false)
        .await
        .expect("redeem");
    assert!(listing(&b, OTHER).await.locked);
    let row = listing(&b, &channel).await;
    assert!(!row.locked, "publisher grant must unlock the film");
    play(&row.stream_url, &bytes).await;
    // The warm key stays bound to X; a copy signed by another channel stays locked.
    assert!(listing(&b, OTHER).await.locked);
    play(&row.stream_url, &bytes).await;
    b.close().await.expect("close B");
    drop(b);

    // Direct lookup before search must also use the remote source, not a warm key cache.
    std::fs::write(cache, catalog.to_string()).expect("cold catalog");
    let cold = open(options).await;
    assert!(cold.find_entry(&row.key).await.expect("lookup").is_some());
    play(&cold.stream_url(&film.announce).await, &bytes).await;
    cold.close().await.expect("close cold B");
}
