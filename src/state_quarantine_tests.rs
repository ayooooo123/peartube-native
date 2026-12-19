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

/// `clearStateFileBlock`: a cleared path writes past its `.corrupt-*` backup, and reads as a first
/// run while missing; the next good write ends the clear, so a new corruption blocks again.
#[test]
fn a_cleared_block_lets_a_recovery_path_write_again() {
    use crate::external::store::{clear_state_file_block, load_json_state, write_json_state};
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("derived.json");
    fs::write(&path, b"{").expect("corrupt");
    let parse = |bytes: &[u8]| {
        serde_json::from_slice::<serde_json::Value>(bytes)
            .map(Some)
            .map_err(|err| err.to_string())
    };
    let error = load_json_state(&path, || None, parse).expect_err("corrupt");
    assert!(error.quarantine_path(&path).is_some());
    assert!(write_json_state(&path, b"{}\n").is_err(), "blocked");

    clear_state_file_block(&path);
    assert_eq!(
        load_json_state(&path, || None, parse).expect("first run"),
        None
    );
    write_json_state(&path, b"{}\n").expect("the recovery path writes");

    fs::remove_file(&path).expect("remove");
    assert!(
        load_json_state(&path, || None, parse).is_err(),
        "after a good write the backup blocks a missing file again"
    );
}

#[test]
fn a_corrupt_mirrored_list_is_kept_and_never_overwritten() {
    use crate::providers::staging::{MIRRORED_LIST, note_mirrored};
    let dir = tempfile::tempdir().expect("tempdir");
    let list = dir.path().join(MIRRORED_LIST);
    fs::write(&list, b"[\"01 - A.flac\",").expect("corrupt");
    note_mirrored(dir.path(), &["02 - B.flac".to_owned()]).expect_err("refused");
    assert!(
        !list.exists(),
        "the list is not rewritten without its old names"
    );
    let backup = find_quarantine_backup(&list)
        .expect("scan")
        .expect("backup");
    assert_eq!(fs::read(backup).expect("backup"), b"[\"01 - A.flac\",");

    let fresh = tempfile::tempdir().expect("tempdir");
    note_mirrored(fresh.path(), &["01 - A.flac".to_owned()]).expect("first");
    note_mirrored(
        fresh.path(),
        &["01 - A.flac".to_owned(), "02 - B.flac".to_owned()],
    )
    .expect("second");
    assert_eq!(
        fs::read(fresh.path().join(MIRRORED_LIST)).expect("list"),
        b"[\"01 - A.flac\",\"02 - B.flac\"]\n"
    );
}

#[test]
fn a_corrupt_meta_channel_file_keeps_the_owned_key() {
    use crate::node::meta_helpers::{PersistedMetaChannel, load_meta_channel, save_meta_channel};
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("meta-channel.json");
    fs::write(&path, b"[]").expect("wrong shape");
    assert!(load_meta_channel(dir.path()).is_err());
    let backup = find_quarantine_backup(&path)
        .expect("scan")
        .expect("backup");
    assert_eq!(fs::read(backup).expect("backup"), b"[]");
    let replacement = PersistedMetaChannel {
        key: "cc".repeat(32),
        alias: "Local Relay".to_owned(),
        writer_key: String::new(),
        paused: false,
    };
    assert!(
        save_meta_channel(dir.path(), &replacement).is_err(),
        "a new channel must not replace the quarantined key"
    );

    let fresh = tempfile::tempdir().expect("tempdir");
    assert_eq!(load_meta_channel(fresh.path()).expect("first setup"), None);
    fs::write(fresh.path().join("meta-channel.json"), b"{}").expect("no key");
    assert!(load_meta_channel(fresh.path()).is_err());
    assert!(save_meta_channel(fresh.path(), &replacement).is_err());
    fs::write(
        fresh.path().join("meta-channel.json"),
        serde_json::to_vec(&replacement).expect("encode"),
    )
    .expect("restore");
    assert_eq!(
        load_meta_channel(fresh.path())
            .expect("read")
            .expect("saved")
            .key,
        "cc".repeat(32)
    );
}
