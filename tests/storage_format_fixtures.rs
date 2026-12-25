//! Every storage-folder case in `fixtures/storage-format-reference.json` (the app's own
//! `test/fixtures/storage-format.json`, which the app's JS engine passes) must open, stay locked or
//! be refused here exactly as the table says, with the same error code. Each `preOpen` row runs one
//! way the app opens its folders (a start, a TV receiver, the relay), refused before any pre-open
//! step writes and before any node opens under a new key.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;

use peartube_native::app::{AppHost, NativeApp, ReceiverStartRequest, StartRequest};
use peartube_native::external::store::ExternalStore;
use peartube_native::identity::{Channel, Identity, IdentityContext};
use peartube_native::mnemonic::derive_identity;
use peartube_native::node::Node;
use peartube_native::node::core::create_node;
use peartube_native::relay::Relay;
use peartube_native::vault::decrypt_vault_payload;
use serde_json::{Value, json};

const FIXTURES: &str = include_str!("../fixtures/storage-format-reference.json");

#[derive(Clone)]
struct NoChannel;

impl Channel for NoChannel {
    fn primary_key(&self) -> String {
        String::new()
    }
    fn writable(&self) -> bool {
        false
    }
    fn local_key(&self) -> String {
        String::new()
    }
    fn append(&mut self, _op: Value) -> impl Future<Output = Result<(), String>> {
        std::future::ready(Ok(()))
    }
    fn current_channel_epoch(&mut self) -> impl Future<Output = u64> {
        std::future::ready(1)
    }
    fn local_role(&mut self) -> impl Future<Output = Option<String>> {
        std::future::ready(None)
    }
    fn list_writers(&mut self) -> impl Future<Output = Vec<Value>> {
        std::future::ready(Vec::new())
    }
    fn update(&mut self) {}
}

/// Every file and folder in the folder, by relative path: each file's bytes and each folder's
/// mtime, which moves when an entry is created and removed again (a probe), so a refused folder
/// shows that nothing wrote there at all.
fn snapshot(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(dir: &Path, base: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        let name = |path: &Path| {
            path.strip_prefix(base)
                .expect("relative")
                .display()
                .to_string()
        };
        let modified = fs::metadata(dir)
            .and_then(|stat| stat.modified())
            .expect("folder mtime");
        out.insert(
            format!("{}/", name(dir)),
            format!("{modified:?}").into_bytes(),
        );
        for entry in fs::read_dir(dir).expect("read dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, base, out);
            } else {
                out.insert(name(&path), fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = BTreeMap::new();
    if dir.exists() {
        walk(dir, dir, &mut out);
    }
    out
}

/// Writes each `files` entry under `dir`, creating its parent folders.
fn write_files(dir: &Path, files: &Value) {
    for (file, text) in files.as_object().expect("files") {
        let path = dir.join(file);
        fs::create_dir_all(path.parent().expect("parent")).expect("create parent");
        fs::write(path, text.as_str().expect("file text")).expect("write file");
    }
}

fn key32(hex: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        let pair = hex.get(i * 2..i * 2 + 2).expect("two hex digits");
        *byte = u8::from_str_radix(pair, 16).expect("hex key");
    }
    out
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

fn read_json(dir: &Path, name: &str) -> Option<Value> {
    let bytes = fs::read(dir.join(name)).ok()?;
    Some(serde_json::from_slice(&bytes).expect("json file"))
}

fn is_hex64(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// One case, as the app's `test/storage-format.test.js` runs it.
fn open_case(table: &Value, case: &Value) {
    let name = case["name"].as_str().expect("name");
    let expect = &case["expect"];
    let dir = tempfile::tempdir().expect("tempdir");
    write_files(dir.path(), &case["files"]);
    let before = snapshot(dir.path());
    let opened = Identity::new(IdentityContext {
        storage: dir.path().to_path_buf(),
        mnemonic: None,
        master_seed: None,
        vault_key: case["vaultKey"].as_str().map(str::to_owned),
        best_effort_vault_key: false,
        guest: false,
        channel: NoChannel,
    });
    let mut identity = match opened {
        Err(error) => {
            assert_eq!(expect["result"], "refuse", "{name}: refused: {error}");
            let code = expect["error"].as_str().expect("error");
            assert!(
                error.message().starts_with(&format!("{code}: ")),
                "{name}: {error}"
            );
            assert!(
                snapshot(dir.path()) == before,
                "{name}: a refused folder keeps every byte and gains no file"
            );
            return;
        }
        Ok(identity) => identity,
    };
    assert_ne!(
        expect["result"], "refuse",
        "{name}: opened a folder it must refuse with {}",
        expect["error"]
    );
    if expect["result"] == "locked" {
        assert!(identity.is_vault_locked(), "{name}: locked");
        assert!(
            identity.ensure_vault().is_none(),
            "{name}: a locked vault mints no seed"
        );
        let after = snapshot(dir.path());
        for file in case["files"].as_object().expect("files").keys() {
            assert!(
                after.get(file) == before.get(file),
                "{name}: {file} keeps its bytes"
            );
        }
    } else {
        let channel_key = identity
            .ensure_vault_persisted()
            .expect("persisted")
            .channel_key
            .clone();
        if !case["accessKey"].is_null() {
            runtime()
                .block_on(identity.add_access_key(&case["accessKey"]))
                .expect("access key");
        }
        if let Some(key) = case["enrollKey"].as_str() {
            // `enrollKey`: enroll and lock; the locked identity holds no seed or access key (it keeps
            // only the identity.json fields this engine does not read), and the save after unlocking
            // writes those from what it kept, not from the removed file.
            let creds = json!({ "rawKeyHex": key });
            identity.setup_vault(&creds).expect("setup vault");
            identity.lock_vault();
            assert!(identity.is_vault_locked(), "{name}: locked");
            assert!(
                identity.access_keys().is_empty(),
                "{name}: a locked vault holds no access key"
            );
            assert!(
                identity.ensure_vault().is_none(),
                "{name}: a locked vault holds no seed"
            );
            fs::remove_file(dir.path().join("identity.json")).expect("remove identity.json");
            identity.unlock_vault(&creds).expect("unlock vault");
        }
        identity.save_identity().expect("save");
        let mut saved = read_json(dir.path(), "identity.json").expect("identity.json");
        let recovery = saved
            .as_object_mut()
            .expect("object")
            .remove("recovery")
            .unwrap_or_default();
        if let Some(words) = expect["recoveryWords"].as_str() {
            // A seal differs on each write, so a second engine opens it from the file.
            let reopened = Identity::new(IdentityContext {
                storage: dir.path().to_path_buf(),
                mnemonic: None,
                master_seed: None,
                vault_key: case["vaultKey"].as_str().map(str::to_owned),
                best_effort_vault_key: false,
                guest: false,
                channel: NoChannel,
            })
            .expect("reopen");
            let (kept, _) = reopened.recovery_words().expect("recovery words");
            assert_eq!(recovery["channelKey"], json!(channel_key), "{name}");
            if words == "minted" {
                let seed = derive_identity(&kept).expect("derive").master_seed_hex();
                assert_eq!(saved["masterSeed"], json!(seed), "{name}: minted words");
            } else {
                assert_eq!(kept, words, "{name}: recovery words");
            }
        } else {
            assert_eq!(recovery, expect["recovery"], "{name}: recovery");
        }
        let mut want = expect["identity"].clone();
        if expect["channelKey"] == "minted" {
            assert!(is_hex64(&channel_key), "{name}: minted channel key");
            let seed = saved["masterSeed"].as_str().unwrap_or_default();
            assert!(is_hex64(seed), "{name}: minted seed");
            want["masterSeed"] = json!(seed);
        } else {
            assert_eq!(
                channel_key,
                expect["channelKey"].as_str().expect("channelKey"),
                "{name}"
            );
        }
        assert_eq!(saved, want, "{name}: identity.json");
        if !expect["vaultPayload"].is_null() {
            let envelope = read_json(dir.path(), "vault.enc").expect("vault.enc");
            let key = key32(case["vaultKey"].as_str().expect("vaultKey"));
            assert_eq!(
                decrypt_vault_payload(
                    envelope["nonce"].as_str().expect("nonce"),
                    envelope["ct"].as_str().expect("ct"),
                    &key
                ),
                Some(expect["vaultPayload"].clone()),
                "{name}: the re-sealed payload keeps the fields this engine does not read"
            );
        }
    }
    let marker = table["markerFile"].as_str().expect("markerFile");
    assert_eq!(
        read_json(dir.path(), marker),
        Some(json!({ "format": expect["format"] })),
        "{name}: marker"
    );
}

#[test]
fn every_storage_folder_case_matches_the_app() {
    // Each opened case's marker pins this engine's `STORAGE_FORMAT` to the app's.
    let table: Value = serde_json::from_str(FIXTURES).expect("storage-format-reference.json");
    let cases = table["cases"].as_array().expect("cases");
    assert!(!cases.is_empty());
    for case in cases {
        open_case(&table, case);
    }
}

type Task = Box<
    dyn for<'a> FnOnce(
            &'a mut NativeApp,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>
        + Send,
>;

/// Runs `task` in the app loop, as the host calls it, with cast storage `cast_storage`.
fn in_app(cast_storage: Option<String>, task: Task) -> Result<(), String> {
    let host = AppHost::spawn(cast_storage).expect("spawn");
    let opened = runtime().block_on(host.call(task));
    host.shutdown();
    opened
}

/// The relay binary's open: `listen` (settings, keys, API) and then `start` (the node).
fn open_relay(storage: String) -> Result<(), String> {
    let env: HashMap<String, String> = [
        ("PEARTUBE_STORAGE", storage),
        ("PEARTUBE_API_HOST", "127.0.0.1".into()),
        ("PEARTUBE_API_PORT", "0".into()),
        ("PEARTUBE_STREAM_HOST", "127.0.0.1".into()),
        ("PEARTUBE_STREAM_PORT", "0".into()),
        ("PEARTUBE_HTTPS_PORT", "0".into()),
        ("PEARTUBE_BOOTSTRAP", "127.0.0.1:9".into()),
        ("PEARTUBE_LAN", "0".into()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let relay = Relay::listen(env).await?;
        let started = relay.start().await.map(drop);
        relay.shutdown().await;
        started
    })
}

/// One `preOpen` row, as the app's `test/storage-format.test.js` runs it: what it got wrong.
fn open_before(row: &Value) -> Vec<String> {
    let name = row["name"].as_str().expect("name");
    let expect = &row["expect"];
    let root = tempfile::tempdir().expect("tempdir");
    write_files(root.path(), &row["files"]);
    let unchanged: Vec<&str> = expect["unchanged"]
        .as_array()
        .expect("unchanged")
        .iter()
        .map(|rel| rel.as_str().expect("folder"))
        .collect();
    let snapshots = || -> Vec<_> {
        unchanged
            .iter()
            .map(|rel| snapshot(&root.path().join(rel)))
            .collect()
    };
    let before = snapshots();
    let path = |rel: &str| root.path().join(rel).display().to_string();
    let settings = json!({ "join": false, "lan": false, "bootstrap": [] });
    let use_receiver_key = row["useReceiverKey"] == json!(true);
    let opened = match row["entry"].as_str() {
        Some("start") => {
            let mut request = json!({
                "trackersDir": path("trackers"),
                "defaultFolder": "channels-v2",
                "storageDir": path("node"),
                "settings": settings,
            });
            if use_receiver_key {
                request["useReceiverKey"] = json!(true);
            }
            let request: StartRequest = serde_json::from_value(request).expect("start request");
            in_app(
                use_receiver_key.then(|| path("cast")),
                Box::new(move |app| Box::pin(async move { app.start(request).await.map(drop) })),
            )
        }
        Some("receiver") => {
            let request: ReceiverStartRequest = serde_json::from_value(json!({
                "name": "Storage format TV",
                "settings": settings,
                "peerStorage": row["peerStorage"].as_str().map(path),
            }))
            .expect("receiverStart request");
            in_app(
                Some(path("cast")),
                Box::new(move |app| {
                    Box::pin(async move { app.receiver_start(request).await.map(drop) })
                }),
            )
        }
        Some("relay") => open_relay(path("relay")),
        entry => panic!("{name}: no entry {entry:?}"),
    };
    let code = expect["error"].as_str().expect("error");
    let mut wrong = Vec::new();
    match opened {
        Ok(()) => wrong.push(format!(
            "{name}: opened a folder it must refuse with {code}"
        )),
        Err(error) if !error.starts_with(&format!("{code}: ")) => {
            wrong.push(format!("{name}: refused with {error}, not {code}"));
        }
        Err(_) => {}
    }
    if snapshots() != before {
        wrong.push(format!(
            "{name}: every refused folder keeps every byte and gains no file or folder"
        ));
    }
    for rel in expect["absent"].as_array().into_iter().flatten() {
        let rel = rel.as_str().expect("absent path");
        if root.path().join(rel).exists() {
            wrong.push(format!(
                "{name}: no node opened under a new key, yet {rel} exists"
            ));
        }
    }
    wrong
}

#[test]
fn every_way_into_a_folder_refuses_a_newer_one_before_it_writes() {
    let table: Value = serde_json::from_str(FIXTURES).expect("storage-format-reference.json");
    let rows = table["preOpen"].as_array().expect("preOpen");
    assert!(!rows.is_empty());
    let wrong: Vec<String> = rows.iter().flat_map(open_before).collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn provider_recovery_checks_the_cast_folder_before_loading_or_writing() {
    let table: Value = serde_json::from_str(FIXTURES).expect("storage-format-reference.json");
    let rows = table["providers"].as_array().expect("providers");
    assert!(!rows.is_empty());
    let mut changed = Vec::new();
    for row in rows {
        let root = tempfile::tempdir().expect("tempdir");
        let cast = root.path().join("cast");
        let node = root.path().join("node");
        fs::create_dir(&cast).expect("cast");
        fs::create_dir(&node).expect("node");
        write_files(&cast, &row["files"]);
        fs::write(
            node.join("external-providers.json"),
            r#"{"debrid":[{"id":"one","type":"torbox","apiKey":"fixture"}]}"#,
        )
        .expect("legacy providers");
        let before = snapshot(&cast);
        ExternalStore::open_with_migration(&cast, &[node]).expect("recover providers");
        if row["allowed"].as_bool().expect("allowed") {
            let saved = read_json(&cast, "external-providers.json").expect("saved providers");
            assert_eq!(saved["debrid"][0]["id"], "one");
        } else if snapshot(&cast) != before {
            changed.push(&row["name"]);
        }
    }
    assert!(
        changed.is_empty(),
        "changed refused cast folders: {changed:?}"
    );
}

/// One `legacy` row: a node of `account` on node/ reclaims trackers/old. Returns what went wrong.
fn reclaim(legacy: &Value, row: &Value) -> Option<String> {
    let name = row["name"].as_str().expect("name");
    let root = tempfile::tempdir().expect("tempdir");
    let dir = root.path().join("trackers").join("old");
    fs::create_dir_all(dir.join("corestore")).expect("corestore");
    write_files(&dir, &row["files"]);
    let before = runtime().block_on(async {
        let node = create_node(json!({
            "storage": root.path().join("node"),
            "masterSeed": legacy["account"],
            "bootstrap": [],
            "worklet": true,
            "streamServer": false
        }))
        .await
        .expect("create_node");
        let to = node.status().await.channel;
        if row["migrated"] == true {
            let mut marker = legacy["migrationMarker"].clone();
            marker["to"] = json!(to);
            let file = format!(".migrated-to-{}", to.get(..16).unwrap_or(&to));
            fs::write(dir.join(file), marker.to_string()).expect("migration marker");
        }
        let before = snapshot(&dir);
        let reclaimed = node
            .reclaim_legacy_storage(vec![dir.display().to_string()], vec![], None)
            .await;
        node.close().await.expect("close");
        reclaimed.expect("reclaim_legacy_storage");
        before
    });
    match row["expect"].as_str() {
        Some("removed") if dir.exists() => Some(format!("{name}: the reclaim kept it")),
        Some("kept") if snapshot(&dir) != before => Some(format!(
            "{name}: a folder this engine cannot read keeps every byte and gains no file"
        )),
        _ => None,
    }
}

#[test]
fn a_legacy_folder_is_reclaimed_only_when_this_engine_reads_its_own_format() {
    let table: Value = serde_json::from_str(FIXTURES).expect("storage-format-reference.json");
    let legacy = &table["legacy"];
    let rows = legacy["rows"].as_array().expect("legacy rows");
    assert!(!rows.is_empty());
    let wrong: Vec<String> = rows.iter().filter_map(|row| reclaim(legacy, row)).collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
