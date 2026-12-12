//! The same failure and recovery cases through each store's real mutation path.
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use crate::discover::DiscoverHost;
use crate::external::store::find_quarantine_backup;
use crate::http::{Api, DiscoverBridge, Options};
use crate::node::core::CoreNode;
use crate::node::meta_tombstones::TombstoneStore;
use crate::peer_commands::PeerCommands;

pub(crate) async fn assert_write_blocked<S>(
    name: &str,
    wrong_shapes: &[&[u8]],
    valid: &[u8],
    open: impl Fn(&Path) -> S,
    mutate: impl AsyncFn(&S),
) {
    for bytes in wrong_shapes
        .iter()
        .copied()
        .chain([b"{\xff".as_slice(), b""])
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join(name);
        fs::write(&file, bytes).expect("bad input");
        let store = open(&file);
        mutate(&store).await;
        drop(store);
        assert!(!file.exists(), "a save must not replace quarantined state");
        let backup = find_quarantine_backup(&file)
            .expect("scan")
            .expect("backup");
        assert_eq!(fs::read(&backup).expect("backup bytes"), bytes);

        // Reopen at a fresh path: only the on-disk marker can prevent this write.
        let fresh = tempfile::tempdir().expect("fresh directory");
        let live = fresh.path().join(name);
        let marker = fresh.path().join(backup.file_name().expect("marker name"));
        fs::copy(&backup, &marker).expect("preserve backup");
        let reopened = open(&live);
        mutate(&reopened).await;
        drop(reopened);
        assert!(!live.exists(), "reopen must not discard the recovery block");
        assert_eq!(fs::read(marker).expect("reopened backup"), bytes);
    }

    // EISDIR is deterministic even as root. A restored file must survive a stale writer.
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join(name);
    fs::create_dir(&file).expect("unreadable state");
    let store = open(&file);
    fs::rename(&file, dir.path().join("aside")).expect("move directory");
    fs::write(&file, valid).expect("restore original");
    mutate(&store).await;
    drop(store);
    assert_eq!(fs::read(&file).expect("restored bytes"), valid);
    assert!(find_quarantine_backup(&file).expect("scan").is_none());
    drop(open(&file));
    assert_eq!(fs::read(file).expect("reopened bytes"), valid);
}

fn discover(file: &Path) -> Arc<DiscoverHost> {
    DiscoverHost::open(
        file.parent().expect("storage"),
        false,
        Arc::new(|| None),
        Arc::new(|| None),
    )
}

fn creator() -> serde_json::Value {
    json!({"source":"youtube", "channelId":"new", "url":"https://example.org/new"})
}

const LEGACY: &[u8] =
    br#"{"creators":[{"source":"youtube","id":"youtube:old","url":"https://example.org/old"}]}"#;

#[tokio::test]
async fn discover_blocks_bad_state_and_stale_writes() {
    assert_write_blocked(
        "discover.json",
        &[br#"{"version":1}"#, b"[1,[]]"],
        LEGACY,
        discover,
        async |host| {
            let error = host
                .follow_creator(creator())
                .await
                .expect_err("blocked follow");
            assert_eq!(error.status(), 503);
            assert_eq!(host.list_creators()["creators"], json!([]));
        },
    )
    .await;
}

#[tokio::test]
async fn discover_preserves_legacy_creators_on_follow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("discover.json");
    fs::write(&file, LEGACY).expect("legacy creators");
    discover(&file)
        .follow_creator(creator())
        .await
        .expect("follow");
    let listed = discover(&file).list_creators();
    assert_eq!(listed["creators"][0]["id"], "youtube:new");
    assert_eq!(listed["creators"][1]["id"], "youtube:old");
}

#[tokio::test]
async fn discover_failed_delete_keeps_visible_and_saved_creator() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("discover.json");
    let host = discover(&file);
    host.follow_creator(creator()).await.expect("first save");
    let original = fs::read(&file).expect("first bytes");
    let api = Api::<CoreNode>::new(Options {
        discover: Some(host.clone()),
        ..Default::default()
    });
    let commands = PeerCommands::new();
    commands.set_api(Some(Arc::new(api)));
    let saved = dir.path().join("saved");
    fs::rename(&file, &saved).expect("save original");
    fs::create_dir(&file).expect("block writes");
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        commands.dispatch_control("discover.creators.delete", json!({"id":"youtube:new"})),
    )
    .await
    .expect("command deadline");
    assert_eq!(
        result.expect_err("failed delete"),
        "Failed to persist followed creators"
    );
    assert_eq!(host.list_creators()["creators"][0]["id"], "youtube:new");
    fs::rename(&file, dir.path().join("aside")).expect("move directory");
    fs::rename(saved, &file).expect("restore original");
    assert_eq!(
        discover(&file).list_creators()["creators"][0]["id"],
        "youtube:new"
    );
    assert_eq!(fs::read(&file).expect("reopened bytes"), original);
}

const SOURCE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[tokio::test]
async fn tombstones_block_bad_state_and_stale_writes() {
    assert_write_blocked(
        "meta-tombstones.json",
        &[b"{}"],
        b"[ ]",
        |path| TombstoneStore::open(path.to_owned(), None),
        async |store| {
            assert!(store.apply_batch(SOURCE, &[], &["card/tt1".to_owned()]));
            assert!(store.has("card/tt1", |_| true));
            assert!(store.clear_source(SOURCE));
        },
    )
    .await;
}

#[test]
fn tombstones_keep_valid_pairs_among_legacy_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("meta-tombstones.json");
    fs::write(
        &path,
        json!([null, [SOURCE, "card/tt1"], [SOURCE, "art/x"]]).to_string(),
    )
    .expect("legacy");
    let store = TombstoneStore::open(path.clone(), None);
    assert!(store.apply_batch(SOURCE, &[], &["detail/tt2".to_owned()]));
    drop(store);
    let reopened = TombstoneStore::open(path, None);
    assert_eq!(reopened.len(), 2);
    assert!(reopened.has("card/tt1", |_| true));
    assert!(reopened.has("detail/tt2", |_| true));
}
