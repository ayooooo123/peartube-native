//! `accountMergePlan` and `accountGet` over the line protocol, as the Android and iOS apps call
//! them: a phone with a vault saves no followed channels of its own and gets them back from the
//! account through the plan (`syncFromAccount`). Without the plan a followed channel, the watch
//! history, the music state, the followed creators and the Soulseek settings never reach the app.

use std::time::Duration;

use peartube_native::backend::Backend;
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

const WAIT: Duration = Duration::from_secs(60);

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
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_plan_gives_a_host_the_channels_and_history_the_account_holds() {
    let root = tempfile::tempdir().expect("root");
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
            "storageDir": root.path().join("storage").display().to_string(),
            "settings": { "bootstrap": ["127.0.0.1:9"], "lanDiscovery": false }
        }),
    )
    .await
    .expect("start");
    rpc.call(
        "vaultSetup",
        json!({
            "slotKind": "passphrase",
            "slotLabel": "Test",
            "passphrase": "merge-plan-pass",
            "iterations": 10_000,
        }),
    )
    .await
    .expect("vaultSetup");

    let followed = "ab".repeat(32);
    // A put is written under the canonical key, whatever the spelling of the call.
    let put = rpc
        .call(
            "accountPut",
            json!({
                "key": format!(" Source:{} ", followed.to_uppercase()),
                "value": { "alias": "Followed" },
            }),
        )
        .await
        .expect("accountPut source");
    rpc.call(
        "accountPut",
        json!({
            "key": "watch:tt0133093",
            "value": { "positionMs": 5000, "durationMs": 9000, "updatedAt": 1_700_000_000_000u64 },
        }),
    )
    .await
    .expect("accountPut watch");

    // The phone starts with an empty list of followed channels.
    let plan = rpc
        .call(
            "accountMergePlan",
            json!({ "localSnapshot": { "sources": [], "watchHistory": {} } }),
        )
        .await;
    assert_eq!(
        plan.as_ref().map(|plan| &plan["sources"]),
        Ok(&json!({
            "add": [{ "key": followed, "kind": "channel", "alias": "Followed" }],
            "updateAlias": [],
            "remove": [],
        })),
        "the plan adds the channel the account follows"
    );
    let plan = plan.expect("plan");
    assert_eq!(put["key"], format!("source:{followed}"));
    assert_eq!(
        plan["watchHistory"],
        json!({
            "put": [{
                "entryKey": "tt0133093",
                "key": "tt0133093",
                "id": "tt0133093",
                "positionMs": 5000,
                "durationMs": 9000,
                "updatedAt": 1_700_000_000_000u64,
            }],
            "remove": [],
        })
    );
    for (field, nothing) in [
        ("metaSources", json!([])),
        ("musicState", json!({ "apply": null, "deferred": false })),
        ("discoverCreators", json!({ "follow": [], "remove": [] })),
        ("accessKeys", json!({ "add": [], "remove": [] })),
        ("soulseek", json!({ "apply": null })),
        ("visitedShelves", json!({ "list": [], "changed": false })),
        (
            "networkPrefs",
            json!({ "apply": null, "restartNeeded": false }),
        ),
        ("externalConfig", Value::Null),
        ("albumArt", json!({})),
    ] {
        assert_eq!(plan[field], nothing, "{field}");
    }

    // A host that holds both already has nothing to do; `local` is the older name of the snapshot.
    let plan = rpc
        .call(
            "accountMergePlan",
            json!({ "local": {
                "sources": [{ "key": followed, "alias": "Followed" }],
                "watchHistory": { "tt0133093": { "updatedAt": 1_700_000_000_000u64 } },
            } }),
        )
        .await
        .expect("plan for a host in step");
    assert_eq!(
        plan["sources"],
        json!({ "add": [], "updateAlias": [], "remove": [] })
    );
    assert_eq!(plan["watchHistory"], json!({ "put": [], "remove": [] }));

    // A deleted channel leaves the host that still holds it.
    rpc.call(
        "accountDelete",
        json!({ "key": format!("source:{followed}") }),
    )
    .await
    .expect("accountDelete");
    let plan = rpc
        .call(
            "accountMergePlan",
            json!({ "localSnapshot": { "sources": [{ "key": followed }] } }),
        )
        .await
        .expect("plan after the delete");
    assert_eq!(
        plan["sources"],
        json!({ "add": [], "updateAlias": [], "remove": [followed] })
    );

    // `accountGet` reads one record under any spelling of its key.
    let record = rpc
        .call("accountGet", json!({ "key": " Watch:tt0133093 " }))
        .await
        .expect("accountGet");
    assert_eq!(record["key"], "watch:tt0133093");
    assert_eq!(record["value"]["positionMs"], 5000);
    assert_eq!(record["rev"], 1);
    assert_eq!(
        rpc.call("accountGet", json!({ "key": format!("source:{followed}") }))
            .await,
        Ok(Value::Null),
        "a deleted record reads as none"
    );
    assert_eq!(
        rpc.call("accountGet", json!({ "key": "watch:never" }))
            .await,
        Ok(Value::Null)
    );
    assert_eq!(
        rpc.call("accountGet", json!({})).await,
        Err("Account key must be a string".to_owned())
    );
    assert_eq!(
        rpc.call("accountGet", json!({ "key": "source:nope" }))
            .await,
        Err("Account source key must be 64 hex characters".to_owned())
    );

    // A locked vault refuses the plan with the account's own error.
    rpc.call("vaultLock", json!({})).await.expect("vaultLock");
    assert_eq!(
        rpc.call("accountMergePlan", json!({})).await,
        Err("Vault is locked".to_owned())
    );
}
