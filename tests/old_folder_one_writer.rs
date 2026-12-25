//! The app's `test/old-folder-one-writer.test.js`: two folders that both write one log split a
//! channel for good. A start can move an old store folder into `node/`, and an old folder that is
//! only copied stays on disk. The old app is a process of its own, so its locks are real and it can
//! be killed.

use std::collections::BTreeMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use corestore::{Corestore, GetOptions};
use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use peartube_native::node::migrate::open_start_storage;
use serde_json::json;

const ROLE: &str = "PEARTUBE_ONE_WRITER_ROLE";
const DIR: &str = "PEARTUBE_ONE_WRITER_DIR";
/// Synthetic account seed.
const ACCOUNT: &str = "4444444444444444444444444444444444444444444444444444444444444444";
const FILMS: [&str; 3] = ["imdb:tt1", "imdb:tt2", "imdb:tt3"];

fn old_of(root: &Path) -> PathBuf {
    root.join("trackers").join("old")
}

/// `guest`: the first channel of a device without an account.
async fn open(dir: &Path, guest: bool) -> Result<Arc<CoreNode>, String> {
    let mut options =
        json!({ "storage": dir, "bootstrap": ["127.0.0.1:9"], "lanDiscovery": false });
    if guest {
        options["guest"] = json!(true);
    } else {
        options["masterSeed"] = json!(ACCOUNT);
    }
    create_node(options)
        .await
        .map_err(|error| error.to_string())
}

async fn publish(node: &CoreNode, id: &str) {
    let meta = PutMeta {
        id: id.to_owned(),
        title: id.to_owned(),
        private_entry: None,
        epoch: None,
        store: None,
        expected_size: None,
        extra: serde_json::Map::new(),
    };
    node.publish(meta, NodeSource::bytes([7; 9000]))
        .await
        .expect("publish");
}

async fn titles(node: &CoreNode) -> Vec<&'static str> {
    let mut out = Vec::new();
    for id in FILMS {
        let rows = node
            .search(Some(id), SearchOptions::default())
            .await
            .expect("search");
        out.extend(rows.iter().map(|_| id));
    }
    out
}

/// Opens `dir`, publishes `add` and closes.
async fn session(dir: &Path, guest: bool, add: &str) {
    let node = open(dir, guest).await.expect("open");
    publish(&node, add).await;
    node.close().await.expect("close");
}

/// The body of the second process; without a role this is an empty test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_process() {
    let (Ok(role), Some(dir)) = (
        std::env::var(ROLE),
        std::env::var_os(DIR).map(PathBuf::from),
    ) else {
        return;
    };
    if role == "copy" {
        let node = open(&dir.join("node"), false).await.expect("open node/");
        println!("held");
        let old = old_of(&dir).display().to_string();
        let copied = node.reclaim_legacy_storage(vec![old], None).await;
        copied.expect("copy");
        node.close().await.expect("close");
        return;
    }
    let node = open(&dir, role == "guest").await.expect("open old folder");
    publish(&node, "imdb:tt1").await;
    println!("held");
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).expect("go");
    publish(&node, "imdb:tt3").await;
    node.close().await.expect("close");
}

/// Starts the second process and returns once its node is open.
fn other(role: &str, dir: &Path) -> Child {
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "other_process", "--nocapture"])
        .env(ROLE, role)
        .env(DIR, dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("second process");
    let mut lines = BufReader::new(child.stdout.take().expect("stdout")).lines();
    assert!(
        lines.any(|line| line.expect("line").contains("held")),
        "the second process opened its store"
    );
    // The pipe stays read, so the test harness of the child can print its result.
    std::thread::spawn(move || lines.for_each(drop));
    child
}

fn finish(mut child: Child) {
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(b"go\n")
        .expect("go");
    assert!(child.wait().expect("wait").success(), "the old app closed");
}

/// An old folder with the first channel of this device, which the account took over later.
fn give_account(dir: &Path) {
    let identity = json!({ "masterSeed": ACCOUNT }).to_string();
    std::fs::write(dir.join("identity.json"), identity).expect("identity");
}

/// The length of the log that the old folder's channel is written to.
async fn old_log(root: &Path) -> u64 {
    let store = Corestore::open(&old_of(root).join("corestore")).expect("old store");
    let mut opts = GetOptions::name("local");
    opts.inactive = true;
    let core = store
        .namespace("channel:guest")
        .get(opts)
        .await
        .expect("old log");
    let length = core.length();
    core.close();
    store.close().await;
    length
}

fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    for entry in std::fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            out.extend(files(&path));
        } else {
            out.insert(path.clone(), std::fs::read(&path).expect("read"));
        }
    }
    out
}

async fn copy(root: &Path) -> Vec<&'static str> {
    let node = open(&root.join("node"), false).await.expect("open node/");
    let old = old_of(root).display().to_string();
    // An old folder that is in use or not whole reports an error and waits for a later start.
    if let Err(error) = node.reclaim_legacy_storage(vec![old], None).await {
        eprintln!("copy: {error}");
    }
    let found = titles(&node).await;
    node.close().await.expect("close");
    found
}

/// The move is one rename, so a kill leaves either the state before it or the state after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_start_moves_the_same_folder() {
    // A kill after the empty `node/` went and before the rename leaves no `node/`.
    for empty_node in [true, false] {
        let root = tempfile::tempdir().expect("root");
        let (old, node_dir) = (old_of(root.path()), root.path().join("node"));
        std::fs::create_dir_all(&old).expect("mkdir");
        session(&old, false, "imdb:tt1").await;
        if empty_node {
            std::fs::create_dir(&node_dir).expect("mkdir node");
        }
        let inode = |dir: &Path| {
            let of = |path: &Path| std::fs::metadata(path).expect("metadata").ino();
            (of(dir), of(&dir.join("corestore")))
        };
        let before = inode(&old);
        for _ in 0..2 {
            open_start_storage(&node_dir, Some(("", ACCOUNT, ""))).expect("start");
            assert!(!old.exists(), "the source is gone: it is not a copy");
            assert_eq!(inode(&node_dir), before);
        }
        let node = open(&node_dir, false).await.expect("open node/");
        assert_eq!(titles(&node).await, ["imdb:tt1"]);
        node.close().await.expect("close");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn while_the_old_app_runs_a_start_neither_moves_nor_opens_its_store() {
    let root = tempfile::tempdir().expect("root");
    let (old, node_dir) = (old_of(root.path()), root.path().join("node"));
    std::fs::create_dir_all(&old).expect("mkdir");
    let app = other("account", &old);
    let refused = open_start_storage(&node_dir, Some(("", ACCOUNT, "")));
    assert!(refused.is_err(), "the second writer is refused");
    assert!(
        old.join("corestore").exists() && !node_dir.exists(),
        "one store"
    );
    finish(app);
    open_start_storage(&node_dir, Some(("", ACCOUNT, ""))).expect("start");
    assert!(!old.join("corestore").exists(), "one store");
    let node = open(&node_dir, false).await.expect("open node/");
    assert_eq!(titles(&node).await, ["imdb:tt1", "imdb:tt3"]);
    node.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn while_the_old_app_runs_the_copy_waits_for_a_later_start() {
    let root = tempfile::tempdir().expect("root");
    let old = old_of(root.path());
    std::fs::create_dir_all(&old).expect("mkdir");
    session(&root.path().join("node"), false, "imdb:tt2").await;
    let app = other("guest", &old);
    give_account(&old);
    assert_eq!(copy(root.path()).await, ["imdb:tt2"]);
    finish(app);
    give_account(&old);
    let before = old_log(root.path()).await;
    assert!(before > 0, "control: the old log holds blocks");
    assert_eq!(copy(root.path()).await, FILMS);
    assert_eq!(old_log(root.path()).await, before);
    let closed = files(&old);
    assert_eq!(copy(root.path()).await, FILMS);
    assert!(files(&old) == closed, "a later start does not open it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_during_the_copy_writes_to_no_log_of_the_old_folder() {
    for wait in [0, 10, 25, 50, 100] {
        let root = tempfile::tempdir().expect("root");
        let old = old_of(root.path());
        std::fs::create_dir_all(&old).expect("mkdir");
        session(&root.path().join("node"), false, "imdb:tt2").await;
        session(&old, true, "imdb:tt1").await;
        session(&old, true, "imdb:tt3").await;
        give_account(&old);
        let before = old_log(root.path()).await;
        let mut app = other("copy", root.path());
        std::thread::sleep(Duration::from_millis(wait));
        app.kill().expect("kill");
        app.wait().expect("wait");
        assert_eq!(old_log(root.path()).await, before, "{wait} ms");
        assert_eq!(copy(root.path()).await, FILMS, "{wait} ms");
        assert_eq!(old_log(root.path()).await, before, "{wait} ms");
    }
}
