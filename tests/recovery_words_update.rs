//! The update from 0.5.0, which kept the 12 words as text in `identity.json`.
//! `tests/fixtures/v0.5.0-folder` was written by the released 0.5.0 app (synthetic account, one
//! title), less the files RocksDB makes again: its logs and options.
#![cfg(unix)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

use peartube_native::backend::Backend;
use peartube_native::identity::{Channel, Identity, IdentityContext, WordsBackup};
use serde_json::{Value, json};

const KEY: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
const CHILD: &str = "PEARTUBE_TEST_FAULT_CHILD";

fn old_folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/v0.5.0-folder")
}

/// The 12 words and the channel key of the 0.5.0 account.
fn old_account() -> (String, String) {
    let text = fs::read_to_string(old_folder().join("identity.json")).expect("fixture");
    let saved: Value = serde_json::from_str(&text).expect("fixture JSON");
    let field = |name: &str| saved[name].as_str().expect(name).to_owned();
    (field("mnemonic"), field("founded"))
}

fn copy_folder(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("folder");
    for entry in fs::read_dir(from).expect("read folder") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_folder(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).expect("copy");
        }
    }
}

fn old_identity() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("temp dir");
    fs::copy(
        old_folder().join("identity.json"),
        dir.path().join("identity.json"),
    )
    .expect("copy");
    dir
}

/// The files under `dir` that hold the words as text.
fn hold_words(dir: &Path, words: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).expect("read folder") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            found.extend(hold_words(&path, words));
        } else if fs::read(&path)
            .expect("read")
            .windows(words.len())
            .any(|bytes| bytes == words.as_bytes())
        {
            found.push(path);
        }
    }
    found
}

struct NoChannel;

impl Channel for NoChannel {
    fn primary_key(&self) -> String {
        String::new()
    }
    fn writable(&self) -> bool {
        true
    }
    fn local_key(&self) -> String {
        String::new()
    }
    async fn append(&mut self, _op: Value) -> Result<(), String> {
        Ok(())
    }
    async fn current_channel_epoch(&mut self) -> u64 {
        1
    }
    async fn local_role(&mut self) -> Option<String> {
        None
    }
    async fn list_writers(&mut self) -> Vec<Value> {
        Vec::new()
    }
    fn update(&mut self) {}
}

fn open(dir: &Path, vault_key: Option<&str>) -> Identity<NoChannel> {
    Identity::new(IdentityContext {
        storage: dir.to_owned(),
        mnemonic: None,
        master_seed: None,
        vault_key: vault_key.map(str::to_owned),
        best_effort_vault_key: false,
        guest: false,
        channel: NoChannel,
    })
    .unwrap_or_else(|error| panic!("open: {}", error.message()))
}

fn assert_kept(dir: &Path, when: &str) {
    let (words, channel) = old_account();
    let id = open(dir, dir.join("vault.enc").exists().then_some(KEY));
    assert_eq!(id.words_backup(), WordsBackup::Needed, "{when}");
    let (kept, vault) = id
        .recovery_words()
        .unwrap_or_else(|error| panic!("{when}: {}", error.message()));
    assert_eq!(kept, words, "{when}");
    assert_eq!(vault.channel_key, channel, "{when}");
}

fn vault_on(id: &mut Identity<NoChannel>) -> bool {
    id.setup_vault(&json!({ "rawKeyHex": KEY })).is_ok()
}

/// One call to the engine as the app makes it, and its result.
fn call(backend: &Backend, lines: &mpsc::Receiver<String>, method: &str, params: Value) -> Value {
    backend
        .send(&json!({ "id": method, "method": method, "params": params }).to_string())
        .expect("send");
    loop {
        let line = lines
            .recv_timeout(Duration::from_secs(60))
            .unwrap_or_else(|_| panic!("no answer to {method}"));
        let reply: Value = serde_json::from_str(&line).expect("JSON line");
        if reply["id"] == method {
            return reply
                .get("result")
                .unwrap_or_else(|| panic!("{method}: {reply}"))
                .clone();
        }
    }
}

#[test]
fn a_0_5_0_folder_opens_as_the_same_account_with_the_same_titles_and_words() {
    let (words, channel) = old_account();
    let root = tempfile::tempdir().expect("temp dir");
    let trackers = root.path().join("trackers");
    copy_folder(&old_folder(), &trackers.join("channels-v2"));
    assert_eq!(hold_words(root.path(), &words).len(), 1, "control");

    for start in ["first start", "restart"] {
        let (tx, lines) = mpsc::channel();
        let backend = Backend::spawn(json!({ "apiPort": 0 }), move |line| {
            tx.send(line).expect("the test reads until shutdown");
        })
        .expect("backend");
        call(
            &backend,
            &lines,
            "start",
            json!({
                "trackersDir": trackers,
                "defaultFolder": "channels-v2",
                "storageDir": root.path().join("node"),
                "settings": { "join": false, "lanDiscovery": false, "bootstrap": [] },
                "guest": false
            }),
        );
        let identity = call(&backend, &lines, "identity", json!({}));
        assert_eq!(identity["channel"], json!(channel), "{start}");
        assert_eq!(identity["wordsBackup"], "needed", "{start}");
        let shown = call(&backend, &lines, "recoveryWords", json!({}));
        assert_eq!(shown["mnemonic"], json!(words), "{start}");
        let found = call(&backend, &lines, "search", json!({ "query": "fixture" }));
        assert!(
            found.to_string().contains("Fixture film"),
            "{start}: {found}"
        );
        backend.shutdown();
        assert_eq!(
            hold_words(root.path(), &words),
            [] as [PathBuf; 0],
            "{start}"
        );
    }
}

/// Not a test of its own: the process that `writes_that_stop_part_way_keep_the_words` starts. The
/// kernel lets it write no file past the limit.
#[test]
fn fault_child() {
    let Ok(spec) = std::env::var(CHILD) else {
        return;
    };
    let mut spec = spec.splitn(3, ' ');
    let (action, limit) = (spec.next().unwrap(), spec.next().unwrap());
    let mut id = open(Path::new(spec.next().unwrap()), None);
    rustix::process::setrlimit(
        rustix::process::Resource::Fsize,
        rustix::process::Rlimit {
            current: Some(limit.parse().unwrap()),
            maximum: None,
        },
    )
    .expect("setrlimit");
    let saved = match action {
        "vault" => vault_on(&mut id),
        _ => id.save_identity().is_ok(),
    };
    std::process::exit(if saved { 0 } else { 3 });
}

#[test]
fn writes_that_stop_part_way_keep_the_words() {
    use std::os::unix::process::ExitStatusExt;

    let (words, _) = old_account();
    for action in ["save", "vault"] {
        // A write past the limit kills the process, or fails once the signal is ignored: a crash
        // in the middle of a write, and a full disk.
        for (fault, script) in [
            ("crash", r#"ulimit -c 0; exec "$0" "$@""#),
            ("full", r#"trap '' XFSZ; exec "$0" "$@""#),
        ] {
            let (mut stopped, mut done) = (0, false);
            for limit in (0..8192).step_by(97) {
                let dir = old_identity();
                let status = Command::new("sh")
                    .args(["-c", script])
                    .arg(std::env::current_exe().expect("test binary"))
                    .args(["--exact", "fault_child"])
                    .env(CHILD, format!("{action} {limit} {}", dir.path().display()))
                    .output()
                    .expect("child")
                    .status;
                let when = format!("{action}, {fault} at {limit} bytes: {status}");
                assert_kept(dir.path(), &when);
                if status.code() == Some(0) {
                    assert_eq!(hold_words(dir.path(), &words), [] as [PathBuf; 0], "{when}");
                    done = true;
                    break;
                }
                assert!(
                    if fault == "crash" {
                        status.signal().is_some()
                    } else {
                        status.code() == Some(3)
                    },
                    "{when}"
                );
                stopped += 1;
            }
            assert!(done && stopped > 3, "control: {action}, {fault}: {stopped}");
        }
    }
}

#[test]
fn a_vault_is_not_turned_on_before_the_words_are_saved_sealed() {
    let dir = old_identity();
    let mut id = open(dir.path(), None);
    // A folder in the place of the file: its save fails, also for root.
    let file = dir.path().join("identity.json");
    let aside = dir.path().join("kept");
    fs::rename(&file, &aside).expect("aside");
    fs::create_dir(&file).expect("folder");
    assert!(!vault_on(&mut id));
    fs::remove_dir(&file).expect("remove");
    fs::rename(&aside, &file).expect("back");
    assert!(
        !dir.path().join("vault.enc").exists(),
        "no vault without the words"
    );
    assert_kept(dir.path(), "after the refused vault");
}

#[test]
fn a_0_5_0_account_whose_vault_is_on_and_locked_still_needs_a_backup() {
    let (words, _) = old_account();
    let dir = old_identity();
    assert!(vault_on(&mut open(dir.path(), None)));
    let locked = open(dir.path(), None);
    assert_eq!(locked.words_backup(), WordsBackup::Needed);
    assert!(
        locked.recovery_words().is_err(),
        "a locked vault gives no words"
    );
    assert_eq!(hold_words(dir.path(), &words), [] as [PathBuf; 0]);
    assert_kept(dir.path(), "unlocked");
}
