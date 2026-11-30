#![forbid(unsafe_code)]

use std::time::Duration;

use peartube_native::mnemonic::{derive_identity, generate_mnemonic};
use peartube_native::node::Node;
use peartube_native::node::core::create_node;
use serde_json::json;

#[tokio::test]
async fn fresh_onboarding_founds_channel_and_account_without_hanging_or_duplicating_writers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = dir.path().join("trackers/test-founder");
    let phrase = generate_mnemonic(12);
    let derived = derive_identity(&phrase).expect("derive identity");
    let channel_key = derived.channel_key.clone();

    // 1. Fresh onboarding: pass tracker=channel_key, mnemonic=phrase, found=true (exact Desktop & Mobile flow)
    let node = tokio::time::timeout(
        Duration::from_secs(10),
        create_node(json!({
            "storage": storage.to_string_lossy(),
            "tracker": channel_key,
            "mnemonic": phrase,
            "found": true,
            "join": false,
            "lan": false,
            "bootstrap": [],
            "worklet": true,
        })),
    )
    .await
    .expect("create_node timed out")
    .expect("create_node failed");

    let status = node.status().await;
    assert_eq!(
        status.channel, channel_key,
        "channel key must match derived key"
    );
    assert_eq!(
        status.writer, channel_key,
        "founder must be primary indexer (writer == channel)"
    );
    assert!(
        status.writable,
        "founder channel must be writable immediately"
    );

    // 2. Claim device + account sync claim (this is the exact call that used to hang forever!)
    let claim = tokio::time::timeout(
        Duration::from_secs(5),
        node.claim_with_mnemonic(&phrase, "Test Mac"),
    )
    .await
    .expect("claim_with_mnemonic deadlocked")
    .expect("claim_with_mnemonic failed");
    assert!(claim.claimed, "claim must succeed");
    assert!(!claim.reopen_needed, "founder must not need reopen");

    let acc_claim = tokio::time::timeout(
        Duration::from_secs(5),
        node.account_claim_device("Test Mac"),
    )
    .await
    .expect("account_claim_device deadlocked")
    .expect("account_claim_device failed");
    assert!(acc_claim.claimed, "account claim must succeed");

    // 3. Identity must respond immediately with EXACTLY ONE writer (no duplicate primary!)
    let ident = tokio::time::timeout(Duration::from_secs(5), node.identity(false))
        .await
        .expect("identity timed out")
        .expect("identity failed");
    assert_eq!(
        ident.writers.len(),
        1,
        "expected 1 writer (no duplicate primary), got {:?}",
        ident.writers
    );
    assert_eq!(ident.writers[0].key, channel_key);
    assert_eq!(ident.writers[0].role, "owner");

    let acc_st = node.account_sync_status().await;
    assert!(acc_st.open, "account sync must be open");
    assert!(acc_st.writable, "founder account sync must be writable");

    node.close().await.expect("close founder node");

    // 4. Restart the SAME storage with tracker=channel_key, mnemonic="", found=false
    let reopened = tokio::time::timeout(
        Duration::from_secs(10),
        create_node(json!({
            "storage": storage.to_string_lossy(),
            "tracker": channel_key,
            "found": false,
            "join": false,
            "lan": false,
            "bootstrap": [],
            "worklet": true,
        })),
    )
    .await
    .expect("reopen timed out")
    .expect("reopen failed");

    let status2 = reopened.status().await;
    assert_eq!(status2.channel, channel_key);
    assert_eq!(
        status2.writer, channel_key,
        "reopened founder must remain primary indexer"
    );
    assert!(status2.writable, "reopened founder must remain writable");

    let acc_st2 = reopened.account_sync_status().await;
    assert!(
        acc_st2.open && acc_st2.writable,
        "reopened founder account sync must remain writable"
    );

    reopened.close().await.expect("close reopened node");
}
