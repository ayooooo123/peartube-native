//! `StartReplacement` (`saved-account.js`'s `startReplacement()`): what an explicit replacement
//! start records, and what a rollback may put back.
//!
//! The rules these tests pin: a rollback restores ONLY the files this start wrote, and only while
//! they still hold what this start left; a later writer owns its state; a folder with a vault never
//! gets a plaintext copy of the seed back; and a rollback that cannot write reports it rather than
//! leaving the caller believing the old account is in place.
//!
//! `runNodeStart` (`saved-account.js:193-219`) runs `finishStart` inside the same `try`, so a
//! rejection that lands after `open()` still rolls the account back. The app-level rows drive
//! `Backend` with an `ApiServer` that cannot start, so the rejection lands after `create_node`
//! returned; one of them also writes another writer's bytes first, the way a second vault or a
//! second start does.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use peartube_native::backend::{Adapters, Backend, native_adapters};
use peartube_native::derive_identity;
use peartube_native::identity::StartReplacement;
use peartube_native::mnemonic::Identity;
use peartube_native::node::Node;
use peartube_native::node::api::{ApiServer, Source};
use peartube_native::node::core::{CoreNode, create_node};
use serde_json::{Value, json};

fn write(path: &Path, text: &str) {
    fs::write(path, text).expect("write");
}

fn read(path: &Path) -> Option<String> {
    fs::read_to_string(path).ok()
}

/// A start that replaced the account: both files staged before their write, both written.
fn replaced(identity: &Path, vault: &Path, sealed: &str, vault_bytes: &str) -> StartReplacement {
    let mut replacement = StartReplacement::default();
    replacement.begin(identity, vault).expect("begin");
    replacement
        .stage(identity, sealed.as_bytes())
        .expect("stage");
    write(identity, sealed);
    replacement
        .stage(vault, vault_bytes.as_bytes())
        .expect("stage");
    write(vault, vault_bytes);
    replacement
}

#[test]
fn a_rollback_puts_back_only_the_files_this_start_wrote() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (identity, vault, settings) = (
        dir.path().join("identity.json"),
        dir.path().join("vault.enc"),
        dir.path().join("settings.json"),
    );
    write(&identity, "{ \"masterSeed\": \"aa\" }\n");
    write(&settings, "untouched");

    let mut replacement = replaced(&identity, &vault, "{ \"masterSeed\": \"bb\" }\n", "new\n");
    replacement.rollback().expect("rollback");

    assert_eq!(
        read(&identity).as_deref(),
        Some("{ \"masterSeed\": \"aa\" }\n")
    );
    assert_eq!(
        read(&vault),
        None,
        "the vault file did not exist before the start"
    );
    assert_eq!(read(&settings).as_deref(), Some("untouched"));
}

#[test]
fn a_later_writer_owns_its_state() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (identity, vault) = (
        dir.path().join("identity.json"),
        dir.path().join("vault.enc"),
    );
    write(&identity, "aa\n");

    let mut replacement = replaced(&identity, &vault, "bb\n", "new\n");
    // Another writer (another vault, another start) replaced the file after this start's write.
    write(&identity, "later\n");

    let error = replacement.rollback().expect_err("the rollback refuses");
    assert_eq!(error.code(), Some("ACCOUNT_CHANGED"), "{}", error.message());
    assert_eq!(read(&identity).as_deref(), Some("later\n"));
}

#[cfg(unix)]
#[test]
fn a_rollback_that_cannot_write_reports_it() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let (identity, vault) = (
        dir.path().join("identity.json"),
        dir.path().join("vault.enc"),
    );
    write(&identity, "aa\n");

    let mut replacement = replaced(&identity, &vault, "bb\n", "new\n");
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o500)).expect("chmod");
    let error = replacement.rollback().expect_err("the rollback reports it");
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).expect("chmod");

    assert!(error.message().contains("denied"), "{}", error.message());
    assert_eq!(
        read(&identity).as_deref(),
        Some("bb\n"),
        "the start's write stands"
    );
}

#[test]
fn a_vault_never_gets_the_plaintext_seed_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (identity, vault) = (
        dir.path().join("identity.json"),
        dir.path().join("vault.enc"),
    );
    write(&vault, "{ \"ct\": \"old\" }\n");
    write(
        &identity,
        "{\n  \"masterSeed\": \"aa\",\n  \"previousSeeds\": [\"bb\"],\n  \"accessKeys\": { \"chan\": \"key\" },\n  \"mnemonic\": \"twelve words\",\n  \"founded\": \"cc\"\n}\n",
    );

    let mut replacement = replaced(&identity, &vault, "sealed\n", "new vault\n");
    replacement.rollback().expect("rollback");

    let back: Value = serde_json::from_str(&read(&identity).expect("identity.json")).expect("JSON");
    assert_eq!(
        back["masterSeed"],
        json!(""),
        "the seed is not put back in the clear"
    );
    assert_eq!(back["accessKeys"], json!({}));
    assert_eq!(back.get("mnemonic"), None);
    assert_eq!(back.get("previousSeeds"), None);
    assert_eq!(
        back["founded"],
        json!("cc"),
        "everything else comes back as found"
    );
    assert_eq!(read(&vault).as_deref(), Some("{ \"ct\": \"old\" }\n"));
}

#[test]
fn a_commit_forgets_the_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (identity, vault) = (
        dir.path().join("identity.json"),
        dir.path().join("vault.enc"),
    );
    write(&identity, "aa\n");

    let mut replacement = replaced(&identity, &vault, "bb\n", "new\n");
    replacement.clear();
    replacement.rollback().expect("nothing to undo");

    assert_eq!(read(&identity).as_deref(), Some("bb\n"));
    assert_eq!(read(&vault).as_deref(), Some("new\n"));
}

// ----------------------------------------------------------------------------------------------
// The app: a rejection after the node opened.
//
// `runNodeStart` (`saved-account.js:193-219`) runs `finishStart` inside the same `try`, so a
// rejection that lands after `open()` still rolls the account back. These rows drive `Backend`
// with an `ApiServer` that cannot start, so the rejection lands after `create_node` returned; one
// of them also writes another writer's bytes first, the way a second vault or a second start does.

/// The account this device founded.
const A_WORDS: &str = "legal winner thank year wave sausage worth useful legal winner thank yellow";
/// The account a link or a restore adopts.
const B_WORDS: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
/// The vault key the competing-writer row enrolls the vault with.
const VAULT_KEY: &str = "abababababababababababababababababababababababababababababababab";
/// A bootstrap address with no DHT behind it: the node runs offline.
const OFFLINE: &str = "127.0.0.1:9";
const WAIT: Duration = Duration::from_secs(120);

/// A loopback API that never starts, so the app rejects the start AFTER `create_node` returned.
/// With `compete`, another writer replaces a file first, the way a second vault or a second start
/// would, and the start still fails.
struct NoApi {
    compete: Option<(PathBuf, Vec<u8>)>,
}

impl ApiServer<CoreNode> for NoApi {
    type Error = std::io::Error;

    async fn start(
        &self,
        _node: Arc<CoreNode>,
        _on_sources: Arc<dyn Fn(Vec<Source>) + Send + Sync>,
    ) -> Result<Option<String>, std::io::Error> {
        if let Some((path, bytes)) = &self.compete {
            fs::write(path, bytes).expect("the competing write");
        }
        Err(std::io::Error::other("the loopback API is not configured"))
    }

    async fn close(&self) {}

    fn notify(&self, _event: &str) {}
}

/// The next reply for `id`, skipping events and other replies.
fn wait_for(lines: &Receiver<String>, id: u64) -> Value {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(!left.is_zero(), "no reply for {id}");
        let line = lines
            .recv_timeout(left)
            .unwrap_or_else(|_| panic!("no reply for {id}"));
        let value: Value = serde_json::from_str(line.trim()).expect("a JSON line");
        if value.get("id").and_then(Value::as_u64) == Some(id) {
            return value;
        }
    }
}

/// A folder with the account these rows start on, and backends over it.
struct Device {
    root: tempfile::TempDir,
}

impl Device {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("tempdir");
        fs::create_dir_all(root.path().join("node")).expect("the node folder");
        Self { root }
    }

    fn node_dir(&self) -> PathBuf {
        self.root.path().join("node")
    }

    fn identity(&self) -> Value {
        let bytes = fs::read(self.node_dir().join("identity.json")).expect("identity.json");
        serde_json::from_slice(&bytes).expect("identity.json is JSON")
    }

    fn file(&self, name: &str) -> Vec<u8> {
        fs::read(self.node_dir().join(name)).expect("read")
    }

    /// A backend whose loopback API cannot start.
    fn rejecting(&self, compete: Option<(PathBuf, Vec<u8>)>) -> Engine {
        let native = native_adapters(0);
        let adapters = Adapters {
            factory: native.factory,
            clock: native.clock,
            lan: native.lan,
            api: Some(Arc::new(NoApi { compete })),
            cast: native.cast,
        };
        let (tx, lines) = mpsc::channel();
        let backend =
            Backend::spawn_with(json!({}), adapters, forward(tx)).expect("the backend starts");
        Engine {
            backend,
            lines,
            next: 0,
            node_dir: self.node_dir(),
        }
    }

    /// A backend wired like the app's: the real loopback API starts, so a start can succeed.
    fn accepting(&self) -> Engine {
        let (tx, lines) = mpsc::channel();
        let backend = Backend::spawn_with(json!({}), native_adapters(0), forward(tx))
            .expect("the backend starts");
        Engine {
            backend,
            lines,
            next: 0,
            node_dir: self.node_dir(),
        }
    }
}

/// Passes the backend's lines to the test. A line can come after the test dropped its engine.
fn forward(tx: mpsc::Sender<String>) -> impl Fn(String) + Send + 'static {
    move |line| {
        if tx.send(line).is_err() {
            eprintln!("the backend wrote a line after the test ended");
        }
    }
}

/// One running backend, driven over the line protocol.
struct Engine {
    backend: Backend,
    lines: Receiver<String>,
    next: u64,
    node_dir: PathBuf,
}

impl Engine {
    fn call(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.next += 1;
        let id = self.next;
        self.backend
            .send(&json!({ "id": id, "method": method, "params": params }).to_string())
            .expect("the backend takes the line");
        let reply = wait_for(&self.lines, id);
        match reply.get("error").filter(|error| !error.is_null()) {
            Some(error) => Err(error
                .as_str()
                .map_or_else(|| error.to_string(), str::to_owned)),
            None => Ok(reply["result"].clone()),
        }
    }

    /// `start`: the app's settings form, plus the request's own fields.
    fn start(&mut self, settings: Value, extra: Value) -> Result<Value, String> {
        let mut params = json!({
            "storageDir": self.node_dir.to_string_lossy(),
            "defaultFolder": "node",
            "settings": { "lanDiscovery": false, "bootstrap": [OFFLINE] },
        });
        for (key, value) in settings.as_object().expect("settings") {
            params["settings"][key] = value.clone();
        }
        for (key, value) in extra.as_object().expect("extra") {
            params[key] = value.clone();
        }
        self.call("start", params)
    }

    fn close(self) {
        assert!(self.backend.shutdown(), "the backend stops in time");
    }
}

/// Creates account A in `node_dir` and returns its channel key.
async fn found_a(node_dir: &Path) -> String {
    let node = create_node(json!({
        "storage": node_dir,
        "mnemonic": A_WORDS,
        "found": true,
        "bootstrap": [OFFLINE],
    }))
    .await
    .expect("A's start");
    let channel = node.status_value().await.channel;
    node.close().await.expect("close");
    channel
}

/// Creates account A with a vault, and returns its channel key and the vault key.
async fn found_a_with_vault(node_dir: &Path) -> (String, String) {
    let node = create_node(json!({
        "storage": node_dir,
        "mnemonic": A_WORDS,
        "found": true,
        "bootstrap": [OFFLINE],
    }))
    .await
    .expect("A's start");
    let channel = node.status_value().await.channel;
    let vault = node
        .setup_vault(json!({
            "vmkHex": VAULT_KEY,
            "slotKind": "passphrase",
            "slotLabel": "Test",
            "passphrase": "start-replacement",
            "iterations": 10_000,
        }))
        .await
        .expect("vault setup");
    assert_eq!(vault.vmk_hex, VAULT_KEY, "the vault key");
    node.close().await.expect("close");
    (channel, VAULT_KEY.to_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_rejected_after_the_node_opened_puts_the_old_account_back() {
    let device = Device::new();
    let a: Identity = derive_identity(A_WORDS).expect("A's words");
    let channel = found_a(&device.node_dir()).await;
    assert_eq!(channel, a.channel_key, "A founded its own channel");

    let mut app = device.rejecting(None);
    let error = app
        .start(
            json!({ "mnemonic": B_WORDS }),
            json!({ "replaceAccount": true }),
        )
        .expect_err("the loopback API cannot start");
    assert!(
        !error.contains("ACCOUNT_ROLLBACK_FAILED"),
        "the rollback succeeded: {error}"
    );
    assert_eq!(
        device.identity()["masterSeed"],
        json!(a.master_seed_hex()),
        "the old account is back"
    );
    app.close();

    // The restart opens the old account, and its channel is writable again.
    let mut again = device.accepting();
    let report = again.start(json!({}), json!({})).expect("restart");
    assert_eq!(report["channel"], json!(a.channel_key), "{report}");
    assert_eq!(report["writable"], json!(true), "{report}");
    again.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_rejected_replacement_restores_only_the_vault_marker() {
    let device = Device::new();
    let (channel, key) = found_a_with_vault(&device.node_dir()).await;
    let vault = device.file("vault.enc");
    let marker = device.identity();
    // Enrollment reached vault.enc but left the plaintext account (including its
    // stale channel selection) on disk. Unlock must scrub it BEFORE the snapshot.
    let mut leftover = marker.clone();
    leftover["mnemonic"] = json!(A_WORDS);
    leftover["openChannel"] = json!(derive_identity(B_WORDS).expect("B").channel_key);
    write(
        &device.node_dir().join("identity.json"),
        &leftover.to_string(),
    );
    let mut app = device.rejecting(None);
    let error = app
        .start(
            json!({ "mnemonic": B_WORDS }),
            json!({ "replaceAccount": true, "vaultKey": key }),
        )
        .expect_err("API rejected start");
    assert!(error.contains("loopback API"), "{error}");
    app.close();
    assert_eq!(device.file("vault.enc"), vault);
    assert_eq!(
        device.identity(),
        marker,
        "only the clean marker comes back"
    );
    assert_eq!(marker["founded"], channel);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_competing_writer_leaves_both_files_and_reports_account_rollback_failed() {
    let device = Device::new();
    let (_channel, vault_key) = found_a_with_vault(&device.node_dir()).await;
    let before_vault = device.file("vault.enc");

    // Another writer replaces `identity.json` after this start wrote it, and the start still fails.
    let competing = b"{ \"masterSeed\": \"competing\" }\n".to_vec();
    let mut app = device.rejecting(Some((
        device.node_dir().join("identity.json"),
        competing.clone(),
    )));
    let error = app
        .start(
            json!({ "mnemonic": B_WORDS }),
            json!({ "replaceAccount": true, "vaultKey": vault_key }),
        )
        .expect_err("the loopback API cannot start");
    assert!(error.contains("ACCOUNT_ROLLBACK_FAILED"), "{error}");

    // Both files are left as they stand: the competitor's identity.json, and the vault this start
    // wrote. A rollback that cannot write does not touch either.
    assert_eq!(
        device.file("identity.json"),
        competing,
        "the competitor's identity.json is left"
    );
    assert_ne!(
        device.file("vault.enc"),
        before_vault,
        "the vault this start wrote is left"
    );
    app.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_accepted_start_keeps_the_new_account() {
    let device = Device::new();
    found_a(&device.node_dir()).await;
    let b: Identity = derive_identity(B_WORDS).expect("B's words");

    let mut app = device.accepting();
    let report = app
        .start(
            json!({ "mnemonic": B_WORDS }),
            json!({ "replaceAccount": true }),
        )
        .expect("the start is accepted");
    assert_eq!(
        device.identity()["masterSeed"],
        json!(b.master_seed_hex()),
        "the new account stays"
    );
    assert_eq!(report["accountChannel"], json!(b.channel_key), "{report}");
    app.close();
}
