//! App test `remove-staged-copy` (#863): the worker's `remove` (Android "Remove from channel")
//! runs the library's Delete, so the copy this device staged for the item goes with its announce.
//! Before, the copy stayed on disk with no library row, and Delete Copies could never reclaim it.

use std::path::Path;
use std::time::Duration;

use peartube_native::backend::Backend;
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

const WAIT: Duration = Duration::from_secs(60);
const SIZE: usize = 600 * 1024;

struct Rpc {
    backend: Backend,
    next: u64,
    lines: UnboundedReceiver<Value>,
}

impl Rpc {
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

    async fn titles(&mut self) -> Vec<(String, String)> {
        let rows = self.call("search", json!({})).await.expect("search");
        rows.as_array()
            .into_iter()
            .flatten()
            .map(|row| {
                let text = |field: &str| row[field].as_str().unwrap_or_default().to_owned();
                (text("title"), text("key"))
            })
            .collect()
    }

    async fn staged_files(&mut self) -> u64 {
        // Search can see both titles before the startup scan releases the staging folder.
        let res = tokio::time::timeout(WAIT, async {
            loop {
                match self.call("stagedCopies", json!({})).await {
                    Err(error) if error == "An import is running; try again when it finishes." => {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    result => break result.expect("stagedCopies"),
                }
            }
        })
        .await
        .expect("import did not release the staging folder");
        res["files"].as_u64().expect("files")
    }
}

fn payload(seed: u8) -> Vec<u8> {
    (0..SIZE)
        .map(|i| seed.wrapping_add((i as u8).wrapping_mul(31)))
        .collect()
}

fn staged(staging: &Path, name: &str) -> bool {
    staging.join(name).exists()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_deletes_the_staged_copy_of_the_removed_item_and_keeps_the_others() {
    let root = tempfile::tempdir().expect("root");
    let storage = root.path().join("storage");
    let staging = storage.join("staging");
    std::fs::create_dir_all(&staging).expect("staging");
    std::fs::write(staging.join("gone.mp4"), payload(1)).expect("write gone");
    std::fs::write(staging.join("kept.mp4"), payload(2)).expect("write kept");

    let (tx, lines) = unbounded_channel::<Value>();
    let backend = Backend::spawn(json!({ "apiPort": 0 }), move |line| {
        if let Ok(value) = serde_json::from_str::<Value>(line.trim())
            && tx.send(value).is_err()
        {
            eprintln!("a backend line arrived after the test stopped reading");
        }
    })
    .expect("spawn backend");
    let mut rpc = Rpc {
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

    // Startup imports the staged files.
    let gone = tokio::time::timeout(WAIT, async {
        loop {
            let titles = rpc.titles().await;
            let gone = titles.iter().find(|(title, _)| title == "gone").cloned();
            if let Some((_, key)) = gone
                && titles.iter().any(|(title, _)| title == "kept")
            {
                break key;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("startup imports the staged files");
    assert_eq!(rpc.staged_files().await, 2);

    let reply = rpc
        .call("remove", json!({ "key": gone }))
        .await
        .expect("remove");
    assert_eq!(reply, json!({ "removed": true, "key": gone }));

    assert!(
        !staged(&staging, "gone.mp4"),
        "the removed staged copy is deleted"
    );
    assert!(staged(&staging, "kept.mp4"), "the other staged copy stays");
    assert!(
        !rpc.titles().await.iter().any(|(title, _)| title == "gone"),
        "the item left the library"
    );
    assert_eq!(
        rpc.staged_files().await,
        1,
        "no staged copy is left without its library row"
    );

    rpc.backend.shutdown();
}
