//! Regression tests for the canonical single-store layout and primary channel persistence.

use peartube_native::app_settings::{app_settings_defaults, node_options};
use peartube_native::node::Node;
use peartube_native::node::api::SearchOptions;
use peartube_native::node::core::create_node;
use serde_json::json;

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(future)
}

#[test]
fn node_options_always_uses_single_store_directory() {
    let mut s = app_settings_defaults();
    let default_opts = node_options(&s, "/data/store", "node");
    assert_eq!(default_opts.storage, "/data/store/node");

    s.tracker = "a".repeat(64);
    let tracker_opts = node_options(&s, "/data/store", "node");
    assert_eq!(tracker_opts.storage, "/data/store/node");
    assert_eq!(tracker_opts.tracker.as_deref(), Some(s.tracker.as_str()));

    s.tracker.clear();
    s.mnemonic =
        "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about"
            .to_owned();
    let linked_opts = node_options(&s, "/data/store", "node");
    assert_eq!(linked_opts.storage, "/data/store/node");
    assert!(linked_opts.join);
}

#[test]
fn founder_channel_survives_restart_with_followed_sources_and_vault_lock() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("node");
        let storage_str = storage.display().to_string();
        let followed_key = "b".repeat(64);

        // 1. First boot: found a channel, announce an item, and configure an encrypted vault.
        let node1 = create_node(json!({
            "storage": storage_str,
            "bootstrap": ["127.0.0.1:9"],
            "lanDiscovery": false,
            "worklet": true,
            "streamServer": false,
        }))
        .await
        .expect("create initial node");
        let own_key = node1.channel().primary_key();
        node1
            .append(json!({
                "type": "announce",
                "id": "music:soadtoxicity",
                "title": "Toxicity",
                "blobs": "a".repeat(64),
                "blob": { "blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 1024 },
                "size": 1024,
                "sha256": "d".repeat(64),
            }))
            .await
            .expect("announce entry");
        let setup = node1
            .setup_vault(json!({
                "slotKind": "passphrase",
                "slotLabel": "Test",
                "passphrase": "test-passphrase-123",
                "iterations": 10000,
            }))
            .await
            .expect("setup vault");
        node1.close().await.expect("close node1");

        // 2. Restart with explicit `tracker == own_key` AND a followed source (like Dune 2).
        let node2 = create_node(json!({
            "storage": storage_str,
            "tracker": own_key,
            "vaultKey": setup.vmk_hex,
            "sources": [{ "key": followed_key, "kind": "channel", "alias": "Dune 2" }],
            "bootstrap": ["127.0.0.1:9"],
            "lanDiscovery": false,
            "worklet": true,
            "streamServer": false,
        }))
        .await
        .expect("reopen with tracker + sources");
        assert_eq!(node2.channel().primary_key(), own_key);
        assert!(
            node2.channel().use_primary(),
            "founder channel must remain active when tracker == own_key and sources is non-empty"
        );
        let found2 = node2
            .search(Some("music:soadtoxicity"), SearchOptions::default())
            .await
            .expect("search node2");
        assert!(
            found2.iter().any(|entry| entry.title == "Toxicity"),
            "saved item must remain visible after restart with tracker + followed sources"
        );
        node2.close().await.expect("close node2");

        // 3. Restart with empty `tracker` AND a followed source (content-driven primary activation).
        let node3 = create_node(json!({
            "storage": storage_str,
            "vaultKey": setup.vmk_hex,
            "sources": [{ "key": followed_key, "kind": "channel", "alias": "Dune 2" }],
            "bootstrap": ["127.0.0.1:9"],
            "lanDiscovery": false,
            "worklet": true,
            "streamServer": false,
        }))
        .await
        .expect("reopen with empty tracker + sources");
        assert_eq!(node3.channel().primary_key(), own_key);
        assert!(
            node3.channel().use_primary(),
            "founder channel with persisted entries must remain active when following other sources"
        );
        let found3 = node3
            .search(Some("music:soadtoxicity"), SearchOptions::default())
            .await
            .expect("search node3");
        assert!(
            found3.iter().any(|entry| entry.title == "Toxicity"),
            "saved item must remain visible when tracker is blank and sources is non-empty"
        );
        node3.close().await.expect("close node3");

        // 4. Restart with locked vault: must open the exact same `channel:<own_key>` namespace.
        let node4 = create_node(json!({
            "storage": storage_str,
            "sources": [{ "key": followed_key, "kind": "channel", "alias": "Dune 2" }],
            "bootstrap": ["127.0.0.1:9"],
            "lanDiscovery": false,
            "worklet": true,
            "streamServer": false,
        }))
        .await
        .expect("reopen with locked vault");
        assert!(node4.vault_status().await.locked);
        assert_eq!(node4.channel().primary_key(), own_key);
        node4.close().await.expect("close node4");
    });
}
