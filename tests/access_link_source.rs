//! `addSource` and `openUri` parity for `peartube://access/` links (JS `src/node/sources.js`).

use std::path::Path;
use std::time::Duration;

use peartube_native::node::Node;
use peartube_native::node::api::{OpenUri, SourceSpec};
use peartube_native::node::core::{CoreNode, create_node};
use serde_json::{Value, json};

const PHRASE: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
/// A bootstrap address with no DHT behind it: the node runs offline.
const OFFLINE: &str = "127.0.0.1:9";
const CHANNEL: &str = "ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12";
const OTHER_CHANNEL: &str = "cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34cd34";
const EPOCH_KEY: &str = "ef56ef56ef56ef56ef56ef56ef56ef56ef56ef56ef56ef56ef56ef56ef56ef56";

async fn open(dir: &Path) -> std::sync::Arc<CoreNode> {
    let options = json!({
        "storage": dir.display().to_string(),
        "mnemonic": PHRASE,
        "bootstrap": [OFFLINE],
    });
    tokio::time::timeout(Duration::from_secs(90), create_node(options))
        .await
        .expect("node opens in time")
        .expect("node opens")
}

fn saved_access_keys(dir: &Path) -> Value {
    let text = std::fs::read(dir.join("identity.json")).expect("identity.json");
    let saved: Value = serde_json::from_slice(&text).expect("identity JSON");
    saved["accessKeys"].clone()
}

async fn followed(node: &CoreNode, key: &str) -> Option<String> {
    node.list_sources()
        .await
        .into_iter()
        .find(|source| source.key == key)
        .map(|source| source.alias)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn access_link_saves_its_epoch_key_and_follows_the_channel() {
    let dir = tempfile::tempdir().expect("dir");
    let node = open(dir.path()).await;

    let link = format!("peartube://access/{CHANNEL}:3:{EPOCH_KEY}?name=Paid%20Show");
    let added = node.add_source(SourceSpec::Uri(link), false).await;
    let source = match added {
        Ok(source) => source,
        Err(error) => panic!("an access link adds its channel, got: {error:?}"),
    };
    assert_eq!(source.key, CHANNEL);
    assert_eq!(source.kind, "channel");
    assert_eq!(followed(&node, CHANNEL).await.as_deref(), Some("Paid Show"));
    assert_eq!(
        saved_access_keys(dir.path())[format!("{CHANNEL}:3")],
        EPOCH_KEY
    );

    // openUri routes through the same addSource.
    let other = format!("peartube://access/{OTHER_CHANNEL}:7:{EPOCH_KEY}");
    match node.open_uri(&other, false).await {
        Ok(OpenUri::Access {
            channel,
            epoch,
            source,
        }) => {
            assert_eq!((channel.as_str(), epoch), (OTHER_CHANNEL, 7));
            assert_eq!(source.key, OTHER_CHANNEL);
        }
        other => panic!("openUri on an access link returns the access action, got: {other:?}"),
    }
    assert!(followed(&node, OTHER_CHANNEL).await.is_some());
    assert_eq!(
        saved_access_keys(dir.path())[format!("{OTHER_CHANNEL}:7")],
        EPOCH_KEY
    );
    node.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_or_wrong_epoch_access_links_and_watch_links_are_rejected() {
    let dir = tempfile::tempdir().expect("dir");
    let node = open(dir.path()).await;
    let before = saved_access_keys(dir.path());

    let rejected = [
        (
            format!("peartube://access/{CHANNEL}:3:not-a-key"),
            "Malformed peartube://access pass",
        ),
        (
            format!("peartube://access/{CHANNEL}:0:{EPOCH_KEY}"),
            "Malformed peartube://access epoch",
        ),
        (
            format!("peartube://access/{CHANNEL}:1.5:{EPOCH_KEY}"),
            "Malformed peartube://access epoch",
        ),
    ];
    for (link, message) in rejected {
        let added = node.add_source(SourceSpec::Uri(link.clone()), false).await;
        assert!(
            added
                .as_ref()
                .is_err_and(|error| format!("{error:?}").contains(message)),
            "{link} must be rejected with {message:?}, got {added:?}"
        );
    }
    assert_eq!(followed(&node, CHANNEL).await, None);
    assert_eq!(saved_access_keys(dir.path()), before);

    let watch =
        format!("peartube://watch/{EPOCH_KEY}:0:3:0:1200?id=imdb%3Att0133093&title=The%20Matrix");
    let error = node
        .add_source(SourceSpec::Uri(watch), false)
        .await
        .expect_err("a watch link is not a channel source");
    assert!(
        format!("{error:?}").contains("Expected a channel source, not a watch URI"),
        "watch link error: {error:?}"
    );
    node.close().await.expect("close");
}
