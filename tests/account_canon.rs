//! Account Sync writes on the Rust node go through the app's `canonicalizeAccountKey` and
//! `canonicalizeAccountWrite`: a write lands in the slot the app would use, and a key the app refuses
//! is refused with the app's message. The cases are `fixtures/account-canon-vectors.json`, shared
//! verbatim with the app's `spec/account-canon-vectors.json`.

use std::time::Duration;

use peartube_native::account_apply::derive_account_slot_key;
use peartube_native::account_sync::canonicalize_account_key;
use peartube_native::node::Node as _;
use peartube_native::node::core::create_node;
use serde_json::{Value, json};

const PHRASE: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
/// A bootstrap address with no DHT behind it: the node runs offline.
const OFFLINE: &str = "127.0.0.1:9";
const WAIT: Duration = Duration::from_secs(90);

#[test]
fn library_key_limits_count_utf16_units_including_the_prefix() {
    for (prefix, limit) in [("LiKe:", 12_288), ("ARTIST:", 12_288), ("watch:", 512)] {
        for units in [511, 512, 513, 12_288, 12_289] {
            // One supplementary character occupies two UTF-16 units but four UTF-8 bytes.
            let id = format!("{}𐀀", "x".repeat(units - prefix.len() - 2));
            let input = format!(" {prefix}{id} ");
            let canonical = canonicalize_account_key(&input);
            let slot = derive_account_slot_key(&[1; 32], &input);
            if units <= limit {
                assert_eq!(canonical, Ok(format!("{}{id}", prefix.to_lowercase())));
                assert_eq!(slot.expect("opaque slot").len(), 64);
            } else {
                assert_eq!(canonical, Err("Invalid logical account key".to_owned()));
                assert!(slot.is_err());
            }
        }
    }
    // Folding cannot rescue overlong input, nor expand a valid input past the limit.
    for id in [format!("x{}y", " ".repeat(12_280)), "İ".repeat(6141)] {
        assert_eq!(
            canonicalize_account_key(&format!("artist:{id}")),
            Err("Invalid logical account key".to_owned())
        );
    }
}

fn vectors() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/fixtures/account-canon-vectors.json"
    );
    serde_json::from_str(&std::fs::read_to_string(path).expect("read vectors")).expect("vectors")
}

fn expected(case: &Value, ok: &Value) -> Result<String, String> {
    match case["error"].as_str() {
        Some(error) => Err(error.to_owned()),
        None => Ok(ok.as_str().expect("canonical key").to_owned()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn account_writes_use_the_canonical_key_and_refuse_unknown_keys() {
    let dir = tempfile::tempdir().expect("dir");
    let options = json!({ "storage": dir.path().display().to_string(), "mnemonic": PHRASE, "bootstrap": [OFFLINE] });
    let node = tokio::time::timeout(WAIT, create_node(options))
        .await
        .expect("node opens in time")
        .expect("node opens");
    let vectors = vectors();

    for case in vectors["keys"].as_array().expect("keys") {
        let input = case["input"].as_str().expect("input");
        let got = node.account_delete(input).await.map(|done| done.key);
        assert_eq!(got, expected(case, &case["key"]), "delete {input:?}");
    }
    for case in vectors["writes"].as_array().expect("writes") {
        let key = case["key"].as_str().expect("key");
        let got = node
            .account_put(key, case["value"].clone())
            .await
            .map(|done| done.key);
        assert_eq!(got, expected(case, &case["out"]["key"]), "put {key:?}");
    }

    // A follow written in another spelling is the same record: the canonical delete removes it.
    let channel = "0123456789abcdef".repeat(4);
    let upper = format!("  SOURCE:{}", channel.to_uppercase());
    node.account_put(&upper, json!({ "alias": "Upper" }))
        .await
        .expect("put follow");
    let state = node.account_state().await.expect("state");
    let follows: Vec<&Value> = state
        .sources
        .iter()
        .filter(|s| s["key"] == channel.as_str())
        .collect();
    assert_eq!(follows.len(), 1, "one follow, in the canonical slot");
    assert_eq!(follows[0]["alias"], "Upper");
    node.account_delete(&format!("source:{channel}"))
        .await
        .expect("delete follow");
    let state = node.account_state().await.expect("state");
    assert!(
        !state.sources.iter().any(|s| s["key"] == channel.as_str()),
        "the canonical delete removed the upper-case follow"
    );
    assert!(
        state.raw.keys().all(|key| key != &upper),
        "no record under the raw spelling"
    );
    node.close().await.expect("close");
}
