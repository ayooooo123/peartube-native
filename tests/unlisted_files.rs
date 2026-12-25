//! App test `unlisted-files` (#1064): files that no loaded channel lists can be named and opened,
//! so that a person can decide what to do with them. The worker's `unlistedFiles` answers, through
//! the same calls that the apps make.

use std::path::Path;
use std::time::Duration;

use corestore::{Corestore, GetOptions as StoreGetOptions};
use hypercore::storage::StoreOptions;
use peartube_native::backend::Backend;
use peartube_native::node::Node;
use peartube_native::node::core::create_node;
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

const WAIT: Duration = Duration::from_secs(60);
const BLOCK: u64 = 64 * 1024;
/// Whole files of these block counts. The small one is 16,960 bytes under the limit of 1,000,000.
const SAVED: u64 = 40;
const LOCKED: u64 = 30;
const LISTED: u64 = 25;
const STREAMED: u64 = 20;
const SMALL: u64 = 15;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn blocks(seed: u8, count: u64) -> Vec<Vec<u8>> {
    (0..count)
        .map(|block| {
            (0..BLOCK)
                .map(|i| seed.wrapping_add((i as u8).wrapping_mul(31)) ^ block as u8)
                .collect()
        })
        .collect()
}

/// Copies a file of another device into `reader` over an in-memory connection, so that `reader`
/// holds it whole and cannot write to it.
async fn copy_from_another_device(
    writer: &Corestore,
    reader: &Corestore,
    name: &str,
    blocks: &[Vec<u8>],
) -> [u8; 32] {
    let source = writer
        .get(StoreGetOptions::name(name))
        .await
        .expect("writer core");
    source.append(blocks).await.expect("append");
    let key = *source.key();
    let copy = reader
        .get(StoreGetOptions::key(key))
        .await
        .expect("reader core");

    let ((ar, aw), (br, bw)) = protomux::memory::duplex(256);
    let info = |is_initiator| protomux::StreamInfo {
        is_initiator,
        handshake_hash: Some([7u8; 64]),
        remote_public_key: None,
    };
    let ma = protomux::Mux::new(ar, aw, info(true));
    let mb = protomux::Mux::new(br, bw, info(false));
    writer.replicate(&ma);
    reader.replicate(&mb);
    tokio::time::timeout(Duration::from_secs(30), async {
        copy.update(Some(Duration::from_secs(10)))
            .await
            .expect("update the copy");
        copy.download(0, Some(blocks.len() as u64), true)
            .await
            .expect("download the copy");
    })
    .await
    .expect("the copy arrives in time");
    assert_eq!(
        copy.count_local(0, blocks.len() as u64),
        blocks.len() as u64
    );
    copy.close();
    source.close();
    reader.store().flush().expect("flush reader");
    key
}

fn announce(id: &str, title: &str, blobs: &[u8; 32], length: u64) -> Value {
    json!({
        "type": "announce", "id": id, "title": title, "sha256": "0".repeat(64),
        "size": length * BLOCK, "blobs": hex(blobs),
        "blob": {
            "blockOffset": 0, "blockLength": length, "byteOffset": 0, "byteLength": length * BLOCK
        }
    })
}

/// The files on a stopped device.
struct Device {
    dir: tempfile::TempDir,
    /// This device listed it once and removed it again: its own log still names it.
    saved: [u8; 32],
    /// The same, but the file is private: only its channel holds the key.
    locked: [u8; 32],
    /// The channel of this device still lists it.
    listed: [u8; 32],
    /// Streamed from a channel that this device does not follow any more: nothing names it.
    streamed: [u8; 32],
    /// Too small to be media.
    small: [u8; 32],
}

impl Device {
    /// `damaged_log`: one of the logs this device wrote cannot be read.
    async fn new(damaged_log: bool) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let writer_dir = tempfile::tempdir().expect("writer dir");
        let writer = Corestore::open(writer_dir.path()).expect("writer store");
        let store = Corestore::open_with_options(
            &dir.path().join("corestore"),
            StoreOptions {
                wal: true,
                memory: false,
                ..Default::default()
            },
        )
        .expect("open the device's store");
        let mut keys = Vec::new();
        for (seed, name, length) in [
            (1, "saved", SAVED),
            (2, "locked", LOCKED),
            (3, "listed", LISTED),
            (4, "streamed", STREAMED),
            (5, "small", SMALL),
        ] {
            let file = blocks(seed, length);
            keys.push(copy_from_another_device(&writer, &store, name, &file).await);
        }
        writer.close().await;
        store.close().await;
        let device = Self {
            dir,
            saved: keys[0],
            locked: keys[1],
            listed: keys[2],
            streamed: keys[3],
            small: keys[4],
        };

        let node = tokio::time::timeout(
            WAIT,
            create_node(json!({
                "storage": device.dir.path(),
                "bootstrap": ["127.0.0.1:9"],
                "worklet": true,
                "streamServer": false
            })),
        )
        .await
        .expect("the node starts in time")
        .expect("create_node");
        let writer = node.status().await.writer;
        let mut private = announce("imdb:tt0000002", "Secret", &device.locked, LOCKED);
        private["epoch"] = json!(1);
        private["wrappedKey"] = json!("ab".repeat(72));
        for entry in [
            announce("imdb:tt0000001", "Saved", &device.saved, SAVED),
            private,
            announce("imdb:tt0000003", "Listed", &device.listed, LISTED),
        ] {
            node.append(entry).await.expect("announce");
        }
        for (id, key) in [
            ("imdb:tt0000001", &device.saved),
            ("imdb:tt0000002", &device.locked),
        ] {
            let entry = format!("{id}/{writer}/{}:0", hex(key));
            node.append(json!({ "type": "remove", "key": entry }))
                .await
                .expect("remove");
        }
        if damaged_log {
            let log = node
                .store()
                .get(StoreGetOptions::name("damaged-log"))
                .await
                .expect("log core");
            log.append(&[vec![200u8]]).await.expect("append garbage");
            log.set_user_data("referrer", Some(&[0xcc; 32]))
                .await
                .expect("name the channel");
            log.close();
        }
        node.close().await.expect("close node");
        device
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }
}

struct Rpc {
    backend: Backend,
    next: u64,
    lines: UnboundedReceiver<Value>,
}

impl Rpc {
    /// Starts the worker on the device's folder, offline.
    async fn start(storage: &Path) -> Self {
        let (tx, lines) = unbounded_channel::<Value>();
        let backend = Backend::spawn(json!({ "apiPort": 0 }), move |line| {
            if let Ok(value) = serde_json::from_str::<Value>(line.trim())
                && tx.send(value).is_err()
            {
                eprintln!("a backend line arrived after the test stopped reading");
            }
        })
        .expect("spawn backend");
        let mut rpc = Self {
            backend,
            next: 0,
            lines,
        };
        rpc.call("init", json!({})).await.expect("init");
        rpc.call(
            "start",
            json!({
                "storageDir": storage.display().to_string(),
                "settings": { "bootstrap": ["127.0.0.1:9"], "lanDiscovery": false }
            }),
        )
        .await
        .expect("start");
        rpc
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.next += 1;
        let id = self.next;
        self.backend
            .send(&json!({ "id": id, "method": method, "params": params }).to_string())
            .expect("send rpc");
        tokio::time::timeout(WAIT, async {
            loop {
                let line = self.lines.recv().await.expect("backend open");
                if line.get("id").and_then(Value::as_u64) != Some(id) {
                    continue;
                }
                if let Some(error) = line.get("error").and_then(Value::as_str) {
                    break Err(error.to_owned());
                }
                break Ok(line.get("result").cloned().unwrap_or(Value::Null));
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{method} timed out"))
    }

    async fn unlisted_files(&mut self) -> Vec<Value> {
        let reply = self.call("unlistedFiles", json!({})).await;
        assert_eq!(
            reply.as_ref().err(),
            None,
            "the engine lists files without a channel"
        );
        reply
            .ok()
            .and_then(|files| files.as_array().cloned())
            .expect("a list of files")
    }

    /// The list once the channel of this device has loaded and `count` files are on it.
    async fn unlisted_once(&mut self, count: usize) -> Vec<Value> {
        let mut files = self.unlisted_files().await;
        let end = tokio::time::Instant::now() + WAIT;
        while files.len() != count && tokio::time::Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(200)).await;
            files = self.unlisted_files().await;
        }
        files
    }
}

/// Title, size and local bytes of each file.
fn rows(files: &[Value]) -> Vec<Value> {
    files
        .iter()
        .map(|file| json!([file["title"], file["size"], file["localBytes"]]))
        .collect()
}

fn fields(file: &Value) -> Vec<&str> {
    let mut names: Vec<&str> = file
        .as_object()
        .into_iter()
        .flat_map(|object| object.keys().map(String::as_str))
        .collect();
    names.sort_unstable();
    names
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_that_no_channel_lists_are_shown_with_a_name_if_one_is_known() {
    let device = Device::new(false).await;
    let mut rpc = Rpc::start(device.path()).await;

    let files = rpc.unlisted_once(3).await;
    assert_eq!(
        rows(&files),
        [
            json!(["Saved", SAVED * BLOCK, SAVED * BLOCK]),
            json!([null, LOCKED * BLOCK, LOCKED * BLOCK]),
            json!([null, STREAMED * BLOCK, STREAMED * BLOCK]),
        ],
        "largest first, a name only from evidence, no name of a private file, no small core and \
         no file that the channel lists"
    );
    for file in &files {
        assert_eq!(
            fields(file),
            ["lastUsedAt", "link", "localBytes", "size", "title"]
        );
        assert!(file["lastUsedAt"].is_u64(), "a time or 0: {file}");
    }
    // What `formatWatchUri` of the app gives for the announce in the log, and for a whole core
    // that nothing names.
    assert_eq!(
        files[0]["link"],
        json!(format!(
            "peartube://watch/{}:0:{SAVED}:0:{}?id=imdb%3Att0000001&title=Saved&sha256={}",
            hex(&device.saved),
            SAVED * BLOCK,
            "0".repeat(64)
        ))
    );
    assert_eq!(
        files[1]["link"],
        Value::Null,
        "a private file has no link: only its channel holds the key"
    );
    let streamed = hex(&device.streamed);
    assert_eq!(
        files[2]["link"],
        json!(format!(
            "peartube://watch/{streamed}:0:{STREAMED}:0:{}?id=clip%3A{}&title=Unnamed%20file",
            STREAMED * BLOCK,
            &streamed[..12]
        ))
    );
    let answer = Value::Array(files.clone()).to_string();
    assert!(
        !answer.contains("Secret") && !answer.contains(&hex(&device.locked)),
        "nothing of a private file but its size"
    );

    for index in [0, 2] {
        let opened = rpc
            .call("openUri", json!({ "uri": files[index]["link"] }))
            .await;
        assert_eq!(opened.err(), None, "the link opens");
    }
    assert_eq!(
        rows(&rpc.unlisted_files().await),
        rows(&files),
        "a file that was opened stays on the list"
    );

    let report = rpc
        .call("storageBreakdown", json!({}))
        .await
        .expect("storageBreakdown")
        .to_string();
    for key in [
        &device.saved,
        &device.locked,
        &device.listed,
        &device.streamed,
        &device.small,
    ] {
        assert!(
            !report.contains(&hex(key)),
            "the report that people share has no full key"
        );
    }
    assert!(
        !report.contains("peartube://"),
        "the report that people share has no link"
    );

    rpc.backend.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_are_shown_without_names_when_a_log_cannot_be_read() {
    let device = Device::new(true).await;
    let mut rpc = Rpc::start(device.path()).await;

    let files = rpc.unlisted_once(3).await;
    assert_eq!(
        rows(&files),
        [
            json!([null, SAVED * BLOCK, SAVED * BLOCK]),
            json!([null, LOCKED * BLOCK, LOCKED * BLOCK]),
            json!([null, STREAMED * BLOCK, STREAMED * BLOCK]),
        ],
        "a name is a help, not a condition"
    );
    for (file, key) in files
        .iter()
        .zip([&device.saved, &device.locked, &device.streamed])
    {
        let link = file["link"].as_str().expect("a link to the whole core");
        assert!(
            link.starts_with(&format!("peartube://watch/{}:0:", hex(key))),
            "{link}"
        );
    }

    rpc.backend.shutdown();
}
