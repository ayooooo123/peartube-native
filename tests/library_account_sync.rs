//! The app's `test/library-account-sync.test.js` table on two Rust nodes of one account over a local HyperDHT
//! testnet. Each device keeps Liked Songs and followed artists in its own store and syncs them the way the apps
//! do, through the owner HTTP routes the web page uses: write each add or remove to the account, then apply
//! `POST /v1/account/merge-plan` (put, remove) and upload what only this device holds.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use peartube_native::http::{Api, ApiServer, Options};
use peartube_native::mnemonic::mnemonic_to_master_seed;
use peartube_native::node::Node;
use peartube_native::node::core::{CoreNode, create_node};
use serde_json::{Value, json};

const PHRASE: &str =
    "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
const TOKEN: &str = "library-sync-token";
/// The longest wait for one step over the test network.
const WAIT: Duration = Duration::from_secs(90);
/// How long two devices get to agree, as in the app's table.
const CONVERGE: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(150);

/// One library collection a device keeps in its own store and shares with the account's other devices.
struct Collection {
    name: &'static str,
    plan: &'static str,
    prefix: &'static str,
    at: &'static str,
    record: fn(&str, u64) -> Value,
    spellings: Spellings,
}

/// Two spellings of one id written on the two devices at once, and the ids both devices end with.
struct Spellings {
    row: &'static str,
    add: [&'static str; 2],
    want: &'static [&'static str],
}

const COLLECTIONS: [Collection; 2] = [
    Collection {
        name: "liked songs",
        plan: "likedSongs",
        prefix: "like:",
        at: "likedAt",
        record: |id, at| json!({ "id": id, "title": format!("Song {id}"), "artist": "Artist", "album": "Album", "likedAt": at }),
        // Song ids are stable ids the apps derive (vid:<video id> keeps its case): two spellings are two songs.
        spellings: Spellings {
            row: "ids that differ only in case are two songs",
            add: ["case:vid:AbC", "case:vid:abc"],
            want: &["case:vid:AbC", "case:vid:abc"],
        },
    },
    Collection {
        name: "followed artists",
        plan: "followedArtists",
        prefix: "artist:",
        at: "followedAt",
        record: |id, at| json!({ "id": id, "browseId": id, "name": format!("Artist {id}"), "followedAt": at }),
        // An artist id is the artist's name: case and spacing fold, so both devices follow one artist.
        spellings: Spellings {
            row: "one artist followed under two spellings is one artist",
            add: ["case:Daft Punk", "case:daft  PUNK"],
            want: &["case:daft punk"],
        },
    },
];

fn now_ms() -> u64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after 1970");
    u64::try_from(since.as_millis()).expect("milliseconds fit u64")
}

async fn testnet(udx: &libudx::UdxRuntime) -> Value {
    let mut config = peeroxide_dht::hyperdht::HyperDhtConfig::default();
    config.dht.bootstrap = Vec::new();
    config.dht.host = "127.0.0.1".to_owned();
    config.dht.port = 0;
    config.dht.firewalled = false;
    let (task, handle, _events) = peeroxide_dht::hyperdht::spawn(udx, config)
        .await
        .expect("testnet node");
    let port = handle.local_port().await.expect("testnet port");
    // The handle and task live for the test.
    std::mem::forget((task, handle));
    json!([format!("127.0.0.1:{port}")])
}

/// One owner HTTP call: its status and JSON body (`null` when the body is not JSON).
async fn call(addr: SocketAddr, method: Method, path: &str, body: &Value) -> (u16, Value) {
    let request = Request::builder()
        .method(method)
        .uri(format!("http://{addr}{path}"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("request");
    let client = Client::builder(TokioExecutor::new()).build_http();
    tokio::time::timeout(WAIT, async {
        let response = client.request(request).await.expect("response");
        let status = response.status().as_u16();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    })
    .await
    .unwrap_or_else(|_| panic!("timed out: {path}"))
}

/// One device: its node and the owner API the page talks to.
struct Device {
    node: Arc<CoreNode>,
    api: ApiServer,
}

impl Device {
    async fn open(options: Value) -> Self {
        let node = tokio::time::timeout(WAIT, create_node(options))
            .await
            .expect("node opens in time")
            .expect("node opens");
        let options = Options {
            api_token: Some(TOKEN.to_owned()),
            ..Options::default()
        };
        let api = Api::with_node(options, Arc::clone(&node))
            .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("owner API");
        Self { node, api }
    }

    async fn close(self) {
        self.api.close().await;
        self.node.close().await.expect("close node");
    }

    async fn put(&self, key: &str, value: &Value) -> Value {
        let body = json!({ "key": key, "value": value });
        let (status, res) = call(self.api.addr(), Method::PUT, "/v1/account/item", &body).await;
        assert_eq!(status, 200, "put {key}: {res}");
        res
    }

    async fn delete(&self, key: &str) {
        let body = json!({ "key": key });
        let (status, res) = call(self.api.addr(), Method::DELETE, "/v1/account/item", &body).await;
        assert_eq!(status, 200, "delete {key}: {res}");
    }

    async fn merge_plan(&self, local: Value) -> Value {
        let body = json!({ "localSnapshot": local });
        let (status, plan) = call(
            self.api.addr(),
            Method::POST,
            "/v1/account/merge-plan",
            &body,
        )
        .await;
        assert_eq!(status, 200, "merge plan: {plan}");
        plan
    }
}

/// One device's own store for a collection: account id to record.
#[derive(Default)]
struct Store {
    items: BTreeMap<String, Value>,
}

impl Store {
    fn keep_local_only(&mut self, c: &Collection, id: &str) {
        self.items.insert(id.to_owned(), (c.record)(id, now_ms()));
    }

    /// The item is kept under the id the account gives it, as the apps do.
    async fn add(&mut self, device: &Device, c: &Collection, id: &str) {
        let mut record = (c.record)(id, now_ms());
        let res = device.put(&format!("{}{id}", c.prefix), &record).await;
        let key = res["key"].as_str().expect("canonical key");
        let account_id = key.strip_prefix(c.prefix).expect("collection key");
        record["id"] = json!(account_id);
        self.items.insert(account_id.to_owned(), record);
    }

    async fn remove(&mut self, device: &Device, c: &Collection, id: &str) {
        self.items.remove(id);
        device.delete(&format!("{}{id}", c.prefix)).await;
    }

    async fn sync(&mut self, device: &Device, c: &Collection) {
        let local: Vec<Value> = self
            .items
            .values()
            .map(|r| json!({ "id": r["id"], c.at: r[c.at] }))
            .collect();
        let plan = device.merge_plan(json!({ c.plan: local })).await;
        let plan = &plan[c.plan];
        for id in plan["remove"].as_array().into_iter().flatten() {
            self.items.remove(id.as_str().expect("remove id"));
        }
        for record in plan["put"].as_array().into_iter().flatten() {
            let id = record["id"].as_str().expect("put id");
            self.items.insert(id.to_owned(), record.clone());
        }
        for id in plan["upload"].as_array().into_iter().flatten() {
            let id = id.as_str().expect("upload id");
            let record = self.items.get(id).expect("uploaded item").clone();
            device.put(&format!("{}{id}", c.prefix), &record).await;
        }
    }

    fn ids(&self, scope: &str) -> Vec<String> {
        self.items
            .keys()
            .filter(|id| id.starts_with(scope))
            .cloned()
            .collect()
    }
}

/// Syncs both devices until they hold `want`, then asserts both hold it; `row` names the table row.
async fn converge(
    row: &str,
    devices: [&Device; 2],
    stores: &mut [Store; 2],
    c: &Collection,
    scope: &str,
    want: &[&str],
) {
    let deadline = Instant::now() + CONVERGE;
    let seen = loop {
        for (device, store) in devices.iter().zip(stores.iter_mut()) {
            store.sync(device, c).await;
        }
        let seen = [stores[0].ids(scope), stores[1].ids(scope)];
        if (seen[0] == want && seen[1] == want) || Instant::now() >= deadline {
            break seen;
        }
        tokio::time::sleep(POLL).await;
    };
    assert_eq!(seen[0], want, "{}: {row}: device A", c.name);
    assert_eq!(seen[1], want, "{}: {row}: device B", c.name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_library_page_cannot_read_or_change_a_replacement_account() {
    let first = tempfile::tempdir().expect("first store");
    let second = tempfile::tempdir().expect("second store");
    let open = |dir: &Path, seed: &str| {
        create_node(json!({
            "storage": storage(dir), "masterSeed": seed.repeat(32), "bootstrap": ["127.0.0.1:9"]
        }))
    };
    let old = open(first.path(), "11").await.expect("first account");
    let new = open(second.path(), "22").await.expect("second account");
    let stale = old.status().await.channel;
    let current = new.status().await.channel;
    assert_ne!(stale, current);
    let api = Arc::new(Api::with_node(
        Options {
            api_token: Some(TOKEN.to_owned()),
            ..Options::default()
        },
        Arc::clone(&old),
    ));
    let server = Arc::clone(&api)
        .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("owner API");
    api.set_node(Arc::clone(&new));
    let addr = server.addr();
    let item = json!({"key":"like:x", "value":{"title":"Private", "likedAt":now_ms()}});
    let snapshot = json!({"localSnapshot":{}});
    let put = format!("/v1/account/item?libraryChannel={current}");
    let plan = format!("/v1/account/merge-plan?libraryChannel={current}");
    assert_eq!(call(addr, Method::PUT, &put, &item).await.0, 200);
    for channel in [stale.as_str(), ""] {
        let path = format!("/v1/account/item?libraryChannel={channel}");
        let read = format!("/v1/account/merge-plan?libraryChannel={channel}");
        let overwrite = json!({"key":"like:x", "value":{"title":"Wrong account"}});
        for (method, url, body) in [
            (Method::POST, &read, &snapshot),
            (Method::PUT, &path, &overwrite),
            (Method::DELETE, &path, &item),
        ] {
            assert_eq!(
                call(addr, method, url, body).await,
                (409, json!({"error":"Library channel changed"}))
            );
        }
    }
    let (status, before) = call(addr, Method::POST, &plan, &snapshot).await;
    assert_eq!(status, 200);
    assert_eq!(before["likedSongs"]["put"][0]["title"], "Private");
    assert_eq!(call(addr, Method::DELETE, &put, &item).await.0, 200);
    let (status, after) = call(addr, Method::POST, &plan, &snapshot).await;
    assert_eq!(status, 200);
    assert_eq!(after["likedSongs"]["put"], json!([]));
    server.close().await;
    new.close().await.expect("close second account");
    old.close().await.expect("close first account");
}

fn storage(dir: &Path) -> String {
    dir.display().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn library_collections_converge_per_item_on_every_device_of_one_account() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let seed: String = mnemonic_to_master_seed(PHRASE)
        .expect("seed")
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let dir_a = tempfile::tempdir().expect("dir a");
    let dir_b = tempfile::tempdir().expect("dir b");
    let a = Device::open(
        json!({ "storage": storage(dir_a.path()), "masterSeed": seed, "bootstrap": bootstrap }),
    )
    .await;
    let channel = a.node.status().await.channel;
    let b_options = json!({
        "storage": storage(dir_b.path()),
        "tracker": channel,
        "masterSeed": seed,
        "join": true,
        "bootstrap": bootstrap,
    });
    let open_b = || async {
        let b = Device::open(b_options.clone()).await;
        b.node.join_peer(&a.node.peer_key(), false).await;
        b
    };
    let mut b = open_b().await;
    b.node.claim_with_seed(&seed, "Phone").await.expect("claim");
    b.node
        .account_claim_device("Phone")
        .await
        .expect("account claim");
    let deadline = Instant::now() + WAIT;
    while a.node.account_sync_status().await.authenticated_peers == 0 {
        assert!(Instant::now() < deadline, "timed out: account peers");
        tokio::time::sleep(POLL).await;
    }

    for c in &COLLECTIONS {
        let mut stores = [Store::default(), Store::default()];

        let row = "an add and a remove on one device reach the other";
        stores[0].add(&a, c, "single:x").await;
        converge(row, [&a, &b], &mut stores, c, "single:", &["single:x"]).await;
        stores[1].remove(&b, c, "single:x").await;
        converge(row, [&a, &b], &mut stores, c, "single:", &[]).await;

        let row = "adds made on both devices at once both survive";
        let [on_a, on_b] = &mut stores;
        tokio::join!(on_a.add(&a, c, "both:a"), on_b.add(&b, c, "both:b"));
        converge(
            row,
            [&a, &b],
            &mut stores,
            c,
            "both:",
            &["both:a", "both:b"],
        )
        .await;

        // B's re-add is written after its own remove, so it is the item's latest record.
        let row = "a remove racing a remove and re-add keeps the re-add on both devices";
        let [on_a, on_b] = &mut stores;
        tokio::join!(on_a.add(&a, c, "race:x"), on_b.add(&b, c, "race:x"));
        converge(row, [&a, &b], &mut stores, c, "race:", &["race:x"]).await;
        let [on_a, on_b] = &mut stores;
        tokio::join!(on_a.remove(&a, c, "race:x"), async {
            on_b.remove(&b, c, "race:x").await;
            on_b.add(&b, c, "race:x").await;
        });
        converge(row, [&a, &b], &mut stores, c, "race:", &["race:x"]).await;

        let row = "a device that was offline catches up and uploads what only it held";
        stores[0].add(&a, c, "away:gone").await;
        converge(row, [&a, &b], &mut stores, c, "away:", &["away:gone"]).await;
        b.close().await;
        stores[0].add(&a, c, "away:new").await;
        stores[0].remove(&a, c, "away:gone").await;
        // Liked on this device before its likes synced: only its own store holds it.
        stores[1].keep_local_only(c, "away:mine");
        b = open_b().await;
        let want = ["away:mine", "away:new"];
        converge(row, [&a, &b], &mut stores, c, "away:", &want).await;

        let [first, second] = c.spellings.add;
        let [on_a, on_b] = &mut stores;
        tokio::join!(on_a.add(&a, c, first), on_b.add(&b, c, second));
        let (row, want) = (c.spellings.row, c.spellings.want);
        converge(row, [&a, &b], &mut stores, c, "case:", want).await;
    }

    b.close().await;
    a.close().await;
}
