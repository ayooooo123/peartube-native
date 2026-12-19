//! Every storage-folder case in `fixtures/storage-format-reference.json` (the app's own
//! `test/fixtures/storage-format.json`, which the app's JS engine passes) must open, stay locked or
//! be refused here exactly as the table says, with the same error code.

use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::path::Path;

use peartube_native::identity::{Channel, Identity, IdentityContext};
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

/// Every file in the folder, by relative path, with its bytes.
fn snapshot(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(dir: &Path, base: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for entry in fs::read_dir(dir).expect("read dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, base, out);
            } else {
                let name = path
                    .strip_prefix(base)
                    .expect("relative")
                    .display()
                    .to_string();
                out.insert(name, fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out);
    out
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
    for (file, text) in case["files"].as_object().expect("files") {
        fs::write(dir.path().join(file), text.as_str().expect("file text")).expect("write file");
    }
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
        identity.save_identity().expect("save");
        let saved = read_json(dir.path(), "identity.json").expect("identity.json");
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
