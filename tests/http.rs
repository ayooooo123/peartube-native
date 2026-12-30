//! The ported API server replayed against the responses recorded from the app's own
//! `createApi`: same status, same headers that matter, same bodies.
//!
//! `fixtures/http-reference.json` is written by `fixtures/gen/http.mjs`, which runs the app's
//! `src/http.js` with the stub node below; every scenario here rebuilds that state and replays
//! the same requests.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use peartube_native::http::{
    Acquirer, Api, ArtLookup, BlobAddr, CastBridge, HttpError, Mirror, Options, ProviderCall,
};
use peartube_native::mirror::sources::{
    OnSource, SearchReply, SearchSummary, SourceError, SourcePart,
};
use peartube_native::node::api::*;
use peartube_native::node::{Node, PutSource, WriterOrder, WriterTurn};
use peartube_native::protocol::Music;
use serde::Deserialize;
use serde_json::{Map, Number, Value, json};
use tokio::sync::watch;

const HOST: &str = "relay.local:8174";
const STREAM: &str = "http://127.0.0.1:9/?key=aaa&blob=bbb&type=video%2Fmp4";
const KEY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PUBLIC: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
/// The master seed a `pairJoin` brings back from the inviter.
const JOINED_SEED: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

// ---------------------------------------------------------------- fixtures

#[derive(Deserialize)]
struct Reference {
    scenarios: Vec<Scenario>,
}

#[derive(Deserialize)]
struct Scenario {
    name: String,
    responses: Vec<Recorded>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Recorded {
    method: String,
    path: String,
    request_headers: BTreeMap<String, String>,
    request_body: Option<String>,
    status: u16,
    headers: BTreeMap<String, String>,
    body: String,
}

fn reference() -> Reference {
    serde_json::from_str(include_str!("../fixtures/http-reference.json")).expect("http reference")
}

// ---------------------------------------------------------------- the stub node

#[derive(Debug)]
struct FakeError(String);

impl FakeError {
    fn new() -> Self {
        Self("fake node error".to_owned())
    }
}

impl std::fmt::Display for FakeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for FakeError {}

struct FakeSource;

impl PutSource for FakeSource {
    type Error = FakeError;

    async fn open(
        &mut self,
        _offset: u64,
        _meta: &mut PutMeta,
    ) -> Result<std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send>>, FakeError> {
        Err(FakeError::new())
    }

    fn on_data(&mut self, _bytes: u64) {}

    fn on_hash_state(&mut self, _state: &[u8], _bytes: u64) {}
}

static UNIT: () = ();
static FAKE_SWARM: FakeSwarm = FakeSwarm;

struct Fake {
    stream: String,
    /// The entries a scenario removes from, when it has its own.
    library: Option<std::sync::Mutex<Vec<Entry>>>,
    /// Records every `clear_cache` selector, so dispatch can be asserted exactly.
    clear_calls: std::sync::Mutex<Vec<(Option<String>, Option<String>)>>,
    /// The order of writer changes, as the node keeps it.
    writer_order: WriterOrder,
    /// One writer's role, which grants set and renames read and write back, when a scenario
    /// races them.
    roles: Option<Roles>,
    /// Holds a node call between its first and its last step, when a scenario interrupts it
    /// there.
    steps: Option<Steps>,
}

/// A node call that did its first step (an unfollow removed its record, a revoke took the
/// writer out), waits for `go`, then does its last (close and purge, the device record).
struct Steps {
    entered: tokio::sync::Notify,
    go: tokio::sync::Semaphore,
    finished: tokio::sync::Notify,
}

impl Steps {
    fn new() -> Self {
        Self {
            entered: tokio::sync::Notify::new(),
            go: tokio::sync::Semaphore::new(0),
            finished: tokio::sync::Notify::new(),
        }
    }

    async fn run(&self) {
        self.entered.notify_one();
        drop(self.go.acquire().await);
        self.finished.notify_one();
    }
}

/// A writer's role that a grant sets once `grant_go` lets it, and a rename reads, then writes
/// back once `rename_go` lets it, as the channel's `renameWriter` grants the role it read.
struct Roles {
    role: std::sync::Mutex<String>,
    grant_entered: tokio::sync::Notify,
    grant_go: tokio::sync::Semaphore,
    rename_go: tokio::sync::Semaphore,
}

/// The node's native swarm handle, which the API server never touches.
struct FakeSwarm;

impl Swarm for FakeSwarm {
    type Error = FakeError;

    async fn suspend(&self) -> Result<(), FakeError> {
        Ok(())
    }

    async fn resume(&self) -> Result<(), FakeError> {
        Ok(())
    }

    fn on_update(&self, _callback: Arc<dyn Fn() + Send + Sync>) -> Box<dyn Fn() + Send + Sync> {
        Box::new(|| {})
    }
}

/// The fake has no store to suspend.
struct NoStore;

impl peartube_native::node::api::StoreSuspension for NoStore {
    fn suspend(&self) -> std::io::Result<()> {
        Ok(())
    }
    fn resume(&self) -> std::io::Result<()> {
        Ok(())
    }
    fn close(&self) {}
}

impl Fake {
    /// Holds a node call between its steps, when a scenario interrupts it there.
    async fn step(&self) {
        if let Some(steps) = &self.steps {
            steps.run().await;
        }
    }

    fn new(stream: &str) -> Self {
        Self {
            stream: stream.to_owned(),
            library: None,
            clear_calls: std::sync::Mutex::new(Vec::new()),
            writer_order: WriterOrder::default(),
            roles: None,
            steps: None,
        }
    }

    /// A library the owner removes from: this channel's album and films, and another channel's
    /// film. `stuck` and `unseen-stuck` cannot be removed.
    fn library(stream: &str) -> Self {
        let album = format!("mb:{}", "0".repeat(32));
        let own = |key: &str, id: &str, sha256: &str| Entry {
            key: key.to_owned(),
            id: id.to_owned(),
            sha256: sha256.to_owned(),
            source: "chan".to_owned(),
            ..movie(stream)
        };
        let track = |n: u64| Entry {
            title: "Album".to_owned(),
            series_key: album.clone(),
            base_title: "Album".to_owned(),
            year: None,
            season: Some(1),
            episode: Some(n),
            music: (n != 3).then(|| Music {
                title: Some(format!("Track {n}")),
                artist: Some("Artist".to_owned()),
                ..Music::default()
            }),
            ..own(
                &format!("t{n}"),
                &format!("{album}:s01e0{n}"),
                &format!("s{n}"),
            )
        };
        let theirs = Entry {
            source: "other".to_owned(),
            ..own("theirs", "imdb:tt0000003", "f3")
        };
        let rows = vec![
            track(1),
            track(2),
            track(3),
            own("own-film", "imdb:tt0000001", "f1"),
            own("stuck", "imdb:tt0000002", "f2"),
            theirs,
        ];
        Self {
            stream: stream.to_owned(),
            library: Some(std::sync::Mutex::new(rows)),
            clear_calls: std::sync::Mutex::new(Vec::new()),
            writer_order: WriterOrder::default(),
            roles: None,
            steps: None,
        }
    }
}

fn number(value: u64) -> Number {
    Number::from(value)
}

fn zero_route() -> Route {
    Route {
        peers: 0,
        rx_bytes: 0,
        tx_bytes: 0,
        down_bps: number(0),
        up_bps: number(0),
    }
}

fn status() -> Status {
    Status {
        guest: false,
        tracker: "trk".to_owned(),
        channel: "chan".to_owned(),
        writer: "wr".to_owned(),
        writable: true,
        blobs: "bl".to_owned(),
        blob_bytes: 3,
        cached_bytes: 4,
        pinned_bytes: None,
        cache_max_bytes: 5,
        peers: 1,
        lan_peers: 0,
        down_bps: number(0),
        up_bps: number(0),
        rx_bytes: 6,
        tx_bytes: 7,
        routes: Routes {
            private: Route {
                peers: 1,
                rx_bytes: 6,
                tx_bytes: 7,
                down_bps: number(0),
                up_bps: number(0),
            },
            public: zero_route(),
            lan: zero_route(),
        },
        inflight_blocks: 0,
        rtt: number(0),
        retransmits: 0,
        sources: Vec::new(),
        reciprocity: Reciprocity {
            tier: "leecher".to_owned(),
            seeded_bytes: 0,
            contributing_peers: 0,
            ratio: number(0),
            inflight_max: 0,
        },
    }
}

fn source(key: &str, alias: &str) -> Source {
    Source {
        key: key.to_owned(),
        kind: "channel".to_owned(),
        alias: alias.to_owned(),
        primary: true,
        writable: true,
        entries: None,
        active: None,
        hydrated: None,
    }
}

fn movie(stream: &str) -> Entry {
    Entry {
        availability: None,
        key: "k1".to_owned(),
        id: "imdb:tt1234567".to_owned(),
        title: "Film".to_owned(),
        size: 10_485_760,
        sha256: "h".to_owned(),
        local: false,
        pinned: None,
        cached_bytes: 0,
        copy_bytes: 0,
        listed_bytes: None,
        private_entry: false,
        epoch: 0,
        locked: false,
        source: "source-key-1".to_owned(),
        source_kind: "channel".to_owned(),
        music: None,
        season: None,
        episode: None,
        series_key: "film".to_owned(),
        base_title: "Film".to_owned(),
        year: Some("2019".to_owned()),
        stream_url: stream.to_owned(),
        magnet_url: "pear://watch/film".to_owned(),
    }
}

fn episode(stream: &str) -> Entry {
    Entry {
        availability: None,
        key: "k2".to_owned(),
        id: "imdb:tt7654321:s01e02".to_owned(),
        title: "Show".to_owned(),
        local: true,
        source: "source-key-2".to_owned(),
        source_kind: "followed".to_owned(),
        season: Some(1),
        episode: Some(2),
        series_key: "show".to_owned(),
        base_title: "Show".to_owned(),
        year: None,
        ..movie(stream)
    }
}

fn identity(_reveal: bool) -> Identity {
    Identity {
        channel: "chan".to_owned(),
        founded: "chan".to_owned(),
        writer: "wr".to_owned(),
        role: Some("owner".to_owned()),
        writable: true,
        guest: false,
        mnemonic_set: true,
        vault_configured: None,
        vault_locked: None,
        writers: vec![Writer {
            key: "wr".to_owned(),
            role: "owner".to_owned(),
            alias: "main".to_owned(),
            is_self: true,
            indexer: None,
        }],
        epoch: 1,
        epoch_key: None,
        access_uri: None,
    }
}

fn published(payload: &Value) -> Published {
    Published {
        announce: Announce {
            kind: "announce".to_owned(),
            id: payload
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            title: "Film".to_owned(),
            size: 3,
            sha256: "h".to_owned(),
            blobs: "bl".to_owned(),
            blob: Blob {
                block_offset: 0,
                block_length: 1,
                byte_offset: 0,
                byte_length: 3,
                extra: Map::new(),
            },
            music: None,
            epoch: None,
            wrapped_key: None,
            extra: Map::new(),
        },
        key: "k1".to_owned(),
        channel: "chan".to_owned(),
        stream_url: STREAM.to_owned(),
        magnet_url: "pear://watch/film".to_owned(),
    }
}

impl Node for Fake {
    type Error = FakeError;
    type Store = ();
    type Core = ();
    type Channel = ();
    type Swarm = FakeSwarm;
    type Dht = ();
    type Connection = ();
    type ConnectionSubscription = ();
    type Lan = ();
    type BlobServer = ();
    type PutSource = FakeSource;
    type RechunkOptions = ();

    fn store(&self) -> &() {
        &UNIT
    }
    fn channel(&self) -> &() {
        &UNIT
    }
    fn swarm(&self) -> &FakeSwarm {
        &FAKE_SWARM
    }
    fn store_suspension(&self) -> Arc<dyn peartube_native::node::api::StoreSuspension> {
        Arc::new(NoStore)
    }
    fn dht(&self) -> &() {
        &UNIT
    }
    fn blob_server(&self) -> &() {
        &UNIT
    }
    fn private_routing(&self) -> bool {
        false
    }
    fn bootstrap(&self) -> Option<Value> {
        None
    }
    fn relay_through(&self) -> Option<Value> {
        None
    }
    fn peer_key(&self) -> String {
        PUBLIC.to_owned()
    }
    fn closing(&self) -> bool {
        false
    }
    fn peer_connections(&self) -> Vec<()> {
        Vec::new()
    }
    fn on_connection(&self, _callback: Box<dyn Fn(()) + Send + Sync>) {}
    fn onchange(&self) -> watch::Receiver<u64> {
        watch::channel(0).1
    }

    async fn find_entry(&self, _key: &str) -> Result<Option<Value>, FakeError> {
        Ok(None)
    }
    async fn blob_core(&self, _key: &str) -> Result<(), FakeError> {
        Err(FakeError::new())
    }
    async fn seedable_cores(&self, _include_cached: bool) -> Result<Vec<SeedableCore>, FakeError> {
        Ok(Vec::new())
    }
    async fn has_lan(&self) -> bool {
        false
    }
    async fn lan_endpoint(&self) -> Option<LanEndpoint> {
        None
    }
    async fn dial_lan_peer(&self, _endpoint: LanEndpoint) {}
    async fn join_peer(&self, _key: &str, _lan_first: bool) {}
    async fn evict_behind(
        &self,
        _blobs: &str,
        _blob: Blob,
        _options: Value,
    ) -> Result<u64, FakeError> {
        Ok(0)
    }
    async fn refresh_block_count(&self, _core: &()) -> Result<(), FakeError> {
        Ok(())
    }
    async fn search(
        &self,
        id: Option<&str>,
        _options: SearchOptions,
    ) -> Result<Vec<Entry>, FakeError> {
        if let Some(rows) = &self.library {
            return Ok(rows.lock().unwrap().clone());
        }
        Ok(match id {
            None => vec![movie(&self.stream), episode(&self.stream)],
            Some("imdb:tt1234567") => vec![movie(&self.stream)],
            Some("imdb:tt1234567:s01e02") | Some("imdb:tt7654321") => vec![episode(&self.stream)],
            Some(_) => Vec::new(),
        })
    }
    async fn put(&self, _meta: PutMeta, _source: FakeSource) -> Result<Announce, FakeError> {
        Err(FakeError::new())
    }
    async fn drop_store(&self, _name: &str) -> Result<(), FakeError> {
        Ok(())
    }
    async fn append(&self, _op: Value) -> Result<(), FakeError> {
        Ok(())
    }
    async fn publish(&self, _meta: PutMeta, _source: FakeSource) -> Result<Published, FakeError> {
        Err(FakeError::new())
    }
    async fn publish_channel(
        &self,
        value: Value,
        _source: Option<FakeSource>,
    ) -> Result<Published, FakeError> {
        Ok(published(&value))
    }
    async fn remove(&self, key: &str) -> Result<(), FakeError> {
        self.step().await;
        if let Some(rows) = &self.library {
            if matches!(key, "stuck" | "unseen-stuck") {
                return Err(FakeError(format!("Cannot remove {key}")));
            }
            rows.lock().unwrap().retain(|row| row.key != key);
        }
        Ok(())
    }
    async fn publish_source(&self, source_key: &str, title: &str) -> Result<Value, FakeError> {
        self.step().await;
        Ok(json!({
            "type": "source",
            "sourceKey": source_key.to_lowercase(),
            "kind": "channel",
            "title": title,
        }))
    }
    async fn sync_local_channel(&self) -> Result<SyncResult, FakeError> {
        Ok(SyncResult {
            backfilled: 0,
            total: 0,
        })
    }
    async fn rechunk_legacy_blobs(&self, _options: ()) -> Result<RechunkResult, FakeError> {
        Ok(RechunkResult {
            total: 0,
            migrated: 0,
            deduped: 0,
            remaining: 0,
            migrated_bytes: 0,
        })
    }
    async fn unpublish_source(&self, key: &str) -> Result<Value, FakeError> {
        self.step().await;
        Ok(json!({ "unpublished": true, "key": key }))
    }
    async fn published_sources(&self) -> Result<Vec<PublishedSource>, FakeError> {
        Ok(vec![PublishedSource {
            key: PUBLIC.to_owned(),
            kind: "channel".to_owned(),
            title: "Pub".to_owned(),
        }])
    }
    async fn add_source(&self, spec: SourceSpec, _wake: bool) -> Result<Source, FakeError> {
        self.step().await;
        let alias = match &spec {
            SourceSpec::Object(object) => object.alias.clone().unwrap_or_default(),
            SourceSpec::Uri(_) => String::new(),
        };
        Ok(source(PUBLIC, &alias))
    }
    async fn remove_source(&self, key: &str) -> Result<Removed, FakeError> {
        self.step().await;
        Ok(Removed {
            removed: key == PUBLIC,
        })
    }
    async fn list_sources(&self) -> Vec<Source> {
        vec![source(KEY, "home")]
    }
    async fn focus_source(&self, _key: &str) -> Result<bool, FakeError> {
        Ok(true)
    }
    async fn set_player_active(&self, _active: bool) -> OkResult {
        OkResult { ok: true }
    }
    async fn active_source_count(&self) -> usize {
        0
    }
    async fn overlay_topic_count(&self) -> usize {
        0
    }
    async fn discovered_sources(&self) -> Result<Vec<DiscoveredSource>, FakeError> {
        Ok(vec![DiscoveredSource {
            key: PUBLIC.to_owned(),
            kind: "channel".to_owned(),
            title: "Disc".to_owned(),
            via: "trk".to_owned(),
        }])
    }
    async fn open_uri(&self, _uri: &str, _join_source: bool) -> Result<OpenUri, FakeError> {
        Ok(OpenUri::Watch {
            entry: movie(&self.stream),
        })
    }
    async fn warm(&self, _entry: &Value) -> Result<(), FakeError> {
        Ok(())
    }
    async fn identity(&self, reveal_mnemonic: bool) -> Result<Identity, FakeError> {
        Ok(identity(reveal_mnemonic))
    }
    async fn grant_writer(
        &self,
        writer: &str,
        role: &str,
        alias: &str,
    ) -> Result<Grant, FakeError> {
        self.step().await;
        if let Some(roles) = &self.roles {
            roles.grant_entered.notify_one();
            drop(roles.grant_go.acquire().await);
            *roles.role.lock().unwrap() = role.to_owned();
        }
        Ok(Grant {
            granted: true,
            writer: writer.to_owned(),
            role: role.to_owned(),
            alias: alias.to_owned(),
            indexer: None,
        })
    }
    async fn revoke_writer(&self, writer: &str, purge_entries: bool) -> Result<Revoke, FakeError> {
        self.step().await;
        Ok(Revoke {
            revoked: true,
            writer: writer.to_owned(),
            purge_entries,
            rotate_epoch: None,
            epoch: None,
            epoch_key: None,
            access_uri: None,
        })
    }
    async fn claim_with_seed(&self, _master_seed: &str, _alias: &str) -> Result<Claim, FakeError> {
        Ok(Claim {
            claimed: true,
            reopen_needed: false,
            channel: "chan".to_owned(),
            writer: None,
        })
    }
    fn writer_turn(&self) -> WriterTurn {
        self.writer_order.turn()
    }
    async fn rename_writer(&self, writer: &str, name: &str) -> Result<Rename, FakeError> {
        self.step().await;
        if let Some(roles) = &self.roles {
            let role = roles.role.lock().unwrap().clone();
            drop(roles.rename_go.acquire().await);
            *roles.role.lock().unwrap() = role;
        }
        Ok(Rename {
            renamed: true,
            writer: writer.to_owned(),
            name: name.to_owned(),
            private: false,
        })
    }
    async fn claim_with_mnemonic(&self, _mnemonic: &str, _alias: &str) -> Result<Claim, FakeError> {
        Ok(Claim {
            claimed: true,
            reopen_needed: false,
            channel: "chan".to_owned(),
            writer: None,
        })
    }
    async fn rotate_epoch(&self) -> Result<Epoch, FakeError> {
        self.step().await;
        Ok(Epoch {
            epoch: 2,
            epoch_key: "ek".to_owned(),
            access_uri: "pear://access".to_owned(),
        })
    }
    async fn set_allowed_peers(&self, _peers: Option<Vec<String>>) -> Result<(), FakeError> {
        Ok(())
    }
    async fn clear_cache(
        &self,
        key: Option<&str>,
        keep: Option<&str>,
    ) -> Result<CacheCleared, FakeError> {
        self.step().await;
        self.clear_calls
            .lock()
            .unwrap()
            .push((key.map(str::to_owned), keep.map(str::to_owned)));
        Ok(CacheCleared {
            cleared_bytes: 1,
            reclaimed_bytes: 2,
        })
    }
    async fn set_cache_max_bytes(&self, _bytes: f64) -> u64 {
        0
    }
    async fn enforce_cache_ceiling(
        &self,
        _keep_hex: Option<&str>,
    ) -> Result<CacheCeiling, FakeError> {
        Ok(CacheCeiling {
            evicted: 0,
            cached_bytes: 0,
        })
    }
    async fn gc_storage(&self, _full: bool, _streaming: bool) -> Result<StorageGc, FakeError> {
        Ok(StorageGc {
            before_bytes: 0,
            after_bytes: 0,
            reclaimed_bytes: 0,
        })
    }
    async fn status(&self) -> Status {
        status()
    }
    async fn stream_url(&self, _entry: &Announce) -> String {
        STREAM.to_owned()
    }
    async fn http_viewing(&self) -> bool {
        false
    }
    async fn mark_bulk_peer(&self, _key: &str, _on: bool) {}
    async fn is_source_peer(&self, _key: &str) -> bool {
        false
    }
    async fn set_lan(&self, _lan: Option<()>) -> Result<(), FakeError> {
        Ok(())
    }
    async fn lan_stats(&self) -> Option<Value> {
        None
    }
    async fn pair_join(&self, _opts: PairJoinOptions) -> Result<PairJoinResult, String> {
        self.step().await;
        Ok(PairJoinResult {
            paired: true,
            sas_code: "123456".to_owned(),
            master_seed: JOINED_SEED.to_owned(),
            channel_key: PUBLIC.to_owned(),
            account_key: String::new(),
            inviter_name: "Laptop".to_owned(),
            reopen_needed: false,
        })
    }
    async fn close(&self) -> Result<(), FakeError> {
        Ok(())
    }
}

// ---------------------------------------------------------------- the app's other hooks

/// `known_only`: any job but the one it knows is a provider's or nobody's.
struct FakeAcquirer {
    known_only: bool,
}

const KNOWN_JOB: &str = "0123456789abcdef0123456789abcdef0123";

impl Acquirer for FakeAcquirer {
    fn add<'a>(
        &'a self,
        request: Value,
    ) -> futures_util::future::BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            Ok(json!({
                "jobId": "job-1",
                "id": request.get("id").cloned().unwrap_or(Value::Null),
                "title": request.get("title").cloned().unwrap_or(Value::Null),
            }))
        })
    }

    fn list(&self) -> Value {
        json!([{ "jobId": "job-1", "state": "queued" }])
    }

    fn get(&self, id: &str) -> Value {
        if id == KNOWN_JOB {
            json!({ "jobId": id, "state": "queued" })
        } else {
            Value::Null
        }
    }

    fn cancel(&self, id: &str) -> Result<Value, HttpError> {
        if self.known_only && id != KNOWN_JOB {
            return Ok(Value::Null);
        }
        Ok(json!({ "jobId": id, "state": "cancelled" }))
    }
}

/// `library`: a mirror host with one provider, `soulseek`, one mirror under way, and files for
/// the first album track and the film (deleted) and for the second track (kept).
struct FakeMirror {
    library: bool,
    slow_source: Option<Arc<tokio::sync::Notify>>,
}

const PROVIDER_JOB: &str = "11111111-1111-1111-1111-111111111111";

fn provider_job(status: &str) -> Value {
    json!({ "jobId": PROVIDER_JOB, "plugin": "soulseek", "status": status })
}

impl peartube_native::http::SourceSearch for FakeMirror {
    fn search<'a>(
        &'a self,
        payload: Value,
        mut emit: Option<OnSource<'a>>,
    ) -> futures_util::future::BoxFuture<'a, Result<SearchReply, HttpError>> {
        Box::pin(async move {
            let query = payload["query"].as_str().unwrap_or_default();
            if query.is_empty() || payload.get("stream").is_some() {
                return Err(HttpError::new(400, "query is required"));
            }
            let fast = SourcePart {
                source: "youtube".into(),
                results: vec![json!({ "title": query, "source": "youtube" })],
                truncated: false,
                error: None,
            };
            if let Some(emit) = emit.as_mut() {
                emit(&fast);
            }
            if let Some(wait) = &self.slow_source {
                wait.notified().await;
            }
            if query == "interrupted" {
                return Err(HttpError::new(400, "Host closed"));
            }
            let slow = SourcePart {
                source: "soulseek".into(),
                results: Vec::new(),
                truncated: false,
                error: Some(SourceError {
                    source: "soulseek".into(),
                    status: 503,
                    message: "No peer".into(),
                }),
            };
            if let Some(emit) = emit {
                emit(&slow);
            }
            Ok(SearchReply {
                summary: SearchSummary {
                    query: query.into(),
                    sources: vec![slow.source, fast.source],
                    by_source: Map::from_iter([
                        ("soulseek".into(), 0.into()),
                        ("youtube".into(), 1.into()),
                    ]),
                    truncated: Map::from_iter([
                        ("soulseek".into(), false.into()),
                        ("youtube".into(), false.into()),
                    ]),
                    errors: slow.error.into_iter().collect(),
                },
                results: fast.results,
            })
        })
    }
}

impl Mirror for FakeMirror {
    fn list(&self) -> Value {
        json!([{ "name": "http-acquire" }])
    }

    fn run<'a>(
        &'a self,
        plugin: &'a str,
        payload: Value,
    ) -> futures_util::future::BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { Ok(json!({ "plugin": plugin, "payload": payload })) })
    }

    fn source_search(
        self: Arc<Self>,
    ) -> Result<Arc<dyn peartube_native::http::SourceSearch>, HttpError> {
        Ok(self)
    }

    fn provider<'a>(
        &'a self,
        call: ProviderCall,
        name: &'a str,
        payload: Value,
    ) -> futures_util::future::BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            if name != "soulseek" {
                return Err(HttpError::new(404, format!("Unknown provider: {name}")));
            }
            let call = match call {
                ProviderCall::Search => "search",
                ProviderCall::Browse => "browse",
                ProviderCall::Mirror => "mirror",
            };
            Ok(json!({ "call": call, "name": name, "payload": payload }))
        })
    }

    fn provider_jobs(&self) -> Vec<Value> {
        match self.library {
            true => vec![provider_job("transferring")],
            false => Vec::new(),
        }
    }

    fn provider_job(&self, id: &str) -> Option<Value> {
        (self.library && id == PROVIDER_JOB).then(|| provider_job("transferring"))
    }

    fn cancel_provider_job(&self, id: &str) -> Option<Value> {
        (self.library && id == PROVIDER_JOB).then(|| provider_job("removed"))
    }

    fn forget_imported<'a>(
        &'a self,
        gone: Vec<(String, String)>,
    ) -> futures_util::future::BoxFuture<'a, Vec<(String, &'static str)>> {
        Box::pin(async move {
            gone.iter()
                .filter_map(|(id, sha256)| {
                    let file = match sha256.as_str() {
                        "s1" | "f1" => "deleted",
                        "s2" => "kept",
                        _ => return None,
                    };
                    Some((format!("{id}/{sha256}"), file))
                })
                .collect()
        })
    }

    fn provider_thumb<'a>(
        &'a self,
        name: &'a str,
        id: &'a str,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<Option<peartube_native::providers::youtube::Picture>, HttpError>,
    > {
        Box::pin(async move {
            if id == "broken" {
                return Err(HttpError::new(503, "Picture unavailable"));
            }
            Ok(
                (self.library && name == "youtube" && id == "dQw4w9WgXcQ").then(|| {
                    peartube_native::providers::youtube::Picture {
                        content_type: "image/jpeg".to_owned(),
                        bytes: Bytes::from_static(b"\xff\xd8\0\xfe"),
                    }
                }),
            )
        })
    }
}

struct FakeCast;

impl CastBridge for FakeCast {
    fn status(&self) -> Value {
        json!({
            "receivers": [],
            "session": null,
            "receiverMode": null,
        })
    }

    fn pair_receiver<'a>(
        &'a self,
        _params: &'a Value,
    ) -> futures_util::future::BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { Ok(json!({ "deviceId": "d1", "name": "TV" })) })
    }

    fn remove_receiver(&self, id: &str) -> Value {
        json!({ "removed": true, "id": id })
    }

    fn cast_play<'a>(
        &'a self,
        _params: &'a Value,
    ) -> futures_util::future::BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { Ok(json!({ "ok": true, "action": "play" })) })
    }

    fn cast_control<'a>(
        &'a self,
        _params: &'a Value,
    ) -> futures_util::future::BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { Ok(json!({ "ok": true, "action": "control" })) })
    }

    fn cast_stop<'a>(
        &'a self,
        _params: &'a Value,
    ) -> futures_util::future::BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { Ok(json!({ "ok": true, "action": "stop" })) })
    }
}

fn poster() -> ArtLookup {
    Arc::new(|imdb: String| {
        Box::pin(
            async move { (imdb == "tt1234567").then(|| "https://img.test/poster.jpg".to_owned()) },
        )
    })
}

fn backdrop() -> ArtLookup {
    Arc::new(|_imdb: String| Box::pin(async { None }))
}

fn identify() -> Options {
    Options {
        identify: Some(Arc::new(|url: String| {
            Box::pin(async move { Ok(json!({ "title": "Identified", "url": url })) })
        })),
        ..Options::default()
    }
}

fn full_options(token: Option<&str>) -> Options {
    let mut options = identify();
    options.api_token = token.map(str::to_owned);
    options.blob = Some(BlobAddr::new("127.0.0.1", 0));
    options.poster = Some(poster());
    options.backdrop = Some(backdrop());
    options.extra_status = Some(Arc::new(
        || json!({ "lan": null, "apiUrl": "http://relay.local:8174" }),
    ));
    options.acquirer = Some(Arc::new(FakeAcquirer { known_only: false }));
    options.mirror = Some(Arc::new(FakeMirror {
        library: false,
        slow_source: None,
    }));
    options.cast = Some(Arc::new(FakeCast));
    options.on_sources_changed = Some(Arc::new(|_sources| {}));
    options
}

// ---------------------------------------------------------------- replay

async fn call(addr: SocketAddr, recorded: &Recorded) -> (u16, BTreeMap<String, String>, String) {
    let mut headers = HeaderMap::new();
    for (name, value) in &recorded.request_headers {
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) else {
            continue;
        };
        headers.insert(name, value);
    }
    let method = Method::from_bytes(recorded.method.as_bytes()).expect("method");
    let request = Request::builder()
        .method(method)
        .uri(format!("http://{addr}{}", recorded.path))
        .body(Full::new(Bytes::from(
            recorded.request_body.clone().unwrap_or_default(),
        )))
        .expect("request");
    let mut request = request;
    *request.headers_mut() = headers;
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let response = client.request(request).await.expect("response");
    let status = response.status().as_u16();
    let image = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|t| t.starts_with("image/"));
    let mut seen = BTreeMap::new();
    for (name, value) in response.headers() {
        let name = name.as_str();
        if matches!(
            name,
            "content-type"
                | "location"
                | "cache-control"
                | "vary"
                | "etag"
                | "content-disposition"
                | "access-control-allow-origin"
                | "access-control-allow-methods"
                | "access-control-allow-headers"
                | "access-control-expose-headers"
                | "cross-origin-resource-policy"
                | "cross-origin-opener-policy"
                | "cross-origin-embedder-policy"
        ) || (image && name == "content-length")
        {
            seen.insert(
                name.to_owned(),
                value.to_str().unwrap_or_default().to_owned(),
            );
        }
    }
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    let body = if image {
        peartube_native::private_overlay::to_hex(&body)
    } else {
        String::from_utf8_lossy(&body).into_owned()
    };
    (status, seen, body)
}

fn same_body(expected: &BTreeMap<String, String>, recorded: &str, actual: &str) -> bool {
    if expected.get("content-type").map(String::as_str) == Some("application/json") {
        let expected: Result<Value, _> = serde_json::from_str(recorded);
        let actual: Result<Value, _> = serde_json::from_str(actual);
        return expected.is_ok() && expected.ok() == actual.ok();
    }
    recorded == actual
}

async fn replay(scenario: &str, options: Options, node: Option<Arc<Fake>>) {
    let reference = reference();
    let recorded = reference
        .scenarios
        .iter()
        .find(|entry| entry.name == scenario)
        .unwrap_or_else(|| panic!("scenario {scenario}"));
    let api = match node {
        Some(node) => Api::with_node(options, node),
        None => Api::new(options),
    };
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();
    let mut failures = Vec::new();
    for response in &recorded.responses {
        let (status, headers, body) = call(addr, response).await;
        let mut wrong = Vec::new();
        if status != response.status {
            wrong.push(format!("status {} != {}", status, response.status));
        }
        for (name, expected) in &response.headers {
            match headers.get(name) {
                Some(actual) if actual == expected => {}
                other => wrong.push(format!("header {name}: {other:?} != {expected:?}")),
            }
        }
        for name in headers.keys() {
            if !response.headers.contains_key(name) {
                wrong.push(format!("extra header {name}"));
            }
        }
        let body_matches = same_body(&response.headers, &response.body, &body);
        if !body_matches {
            wrong.push(format!("body {body:?} != {:?}", response.body));
        }
        if !wrong.is_empty() {
            failures.push(format!(
                "{} {}: {}",
                response.method,
                response.path,
                wrong.join("; ")
            ));
        }
    }
    server.close().await;
    assert!(
        failures.is_empty(),
        "scenario {scenario}:\n{}",
        failures.join("\n")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn node_scenario_matches_the_app() {
    replay(
        "node",
        full_options(None),
        Some(Arc::new(Fake::new(STREAM))),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn token_scenario_matches_the_app() {
    replay(
        "token",
        full_options(Some("secret")),
        Some(Arc::new(Fake::new(STREAM))),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn library_scenario_matches_the_app() {
    let mut options = full_options(None);
    options.acquirer = Some(Arc::new(FakeAcquirer { known_only: true }));
    options.mirror = Some(Arc::new(FakeMirror {
        library: true,
        slow_source: None,
    }));
    replay("library", options, Some(Arc::new(Fake::library(STREAM)))).await;
}

#[tokio::test]
async fn fast_source_reaches_the_client_while_the_peer_is_still_searching() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let api = Api::<Fake>::new(Options {
        mirror: Some(Arc::new(FakeMirror {
            library: true,
            slow_source: Some(gate.clone()),
        })),
        ..Options::default()
    });
    let server = api.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let req = Request::post(format!("http://{}/v1/search/sources", server.addr()))
        .header("host", HOST)
        .body(Full::new(Bytes::from_static(
            br#"{"query":"music","stream":true}"#,
        )))
        .unwrap();
    let reference = reference();
    let wire = reference
        .scenarios
        .iter()
        .flat_map(|s| &s.responses)
        .find(|r| {
            r.path == "/v1/search/sources"
                && r.body.starts_with("event: source")
                && r.body.contains("event: done")
        })
        .unwrap();
    let (first, rest) = wire.body.split_at(wire.body.find("\n\n").unwrap() + 2);
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut body = client.request(req).await.unwrap().into_body();
        let mut received = Vec::new();
        while received.len() < first.len() {
            received.extend(body.frame().await.unwrap().unwrap().into_data().unwrap());
        }
        assert_eq!(received, first.as_bytes());
        gate.notify_one();
        assert_eq!(
            body.collect().await.unwrap().to_bytes().as_ref(),
            rest.as_bytes()
        );
    })
    .await
    .expect("the first complete event must arrive before the second source is released");
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bare_scenario_matches_the_app() {
    let options = Options {
        fallback_status: Some(json!({ "tracker": "trk" })),
        fallback_jobs: Some(Arc::new(|| {
            json!([
                { "jobId": "fallback" },
                { "jobId": "33333333-3333-3333-3333-333333333333", "state": "queued" },
            ])
        })),
        ..Options::default()
    };
    replay("bare", options, None).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cast_scenario_matches_the_app() {
    replay(
        "cast",
        full_options(None),
        Some(Arc::new(Fake::new(STREAM))),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cache_clear_requires_an_object_with_key_or_all() {
    let api = Api::<Fake>::with_node(full_options(None), Arc::new(Fake::new(STREAM)));
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();
    let host = &[("host", HOST)];

    // Empty body is not a valid clear: it must name a key or `{ "all": true }`.
    let (status, _, body) = request(addr, "POST", "/v1/cache/clear", host, "{}").await;
    assert_eq!(
        (status, body.as_str()),
        (
            400,
            r#"{"error":"Provide \"key\" or { \"all\": true } to clear cache"}"#
        )
    );

    // An array body is not a JSON object.
    let (status, _, body) = request(addr, "POST", "/v1/cache/clear", host, "[]").await;
    assert_eq!(
        (status, body.as_str()),
        (400, r#"{"error":"Body must be a JSON object"}"#)
    );

    // A blank key is rejected before any clear.
    let (status, _, body) = request(addr, "POST", "/v1/cache/clear", host, r#"{"key":""}"#).await;
    assert_eq!(
        (status, body.as_str()),
        (400, r#"{"error":"key must be a non-empty string"}"#)
    );

    // A key clears just that entry.
    let (status, _, body) = request(addr, "POST", "/v1/cache/clear", host, r#"{"key":"k1"}"#).await;
    assert_eq!(
        (status, body.as_str()),
        (200, r#"{"clearedBytes":1,"reclaimedBytes":2}"#)
    );

    // `all` must be exactly `true`.
    let (status, _, body) = request(addr, "POST", "/v1/cache/clear", host, r#"{"all":1}"#).await;
    assert_eq!(
        (status, body.as_str()),
        (
            400,
            r#"{"error":"Provide \"key\" or { \"all\": true } to clear cache"}"#
        )
    );

    // `{ "all": true }` clears everything.
    let (status, _, body) = request(addr, "POST", "/v1/cache/clear", host, r#"{"all":true}"#).await;
    assert_eq!(
        (status, body.as_str()),
        (200, r#"{"clearedBytes":1,"reclaimedBytes":2}"#)
    );

    // Malformed JSON answers 400 before any clear.
    let (status, _, body) = request(addr, "POST", "/v1/cache/clear", host, "{ not json").await;
    assert_eq!(
        (status, body.as_str()),
        (400, r#"{"error":"Body must be JSON"}"#)
    );

    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cache_clear_dispatches_the_exact_selector_and_rejects_null_and_oversize() {
    let fake = Arc::new(Fake::new(STREAM));
    let api = Api::<Fake>::with_node(full_options(None), fake.clone());
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();
    let host = &[("host", HOST)];

    // A key must dispatch exactly `clear_cache(Some(key), None)`.
    let (status, _, _) = request(addr, "POST", "/v1/cache/clear", host, r#"{"key":"k1"}"#).await;
    assert_eq!(status, 200);

    // `all: true` must dispatch exactly `clear_cache(None, None)`.
    let (status, _, _) = request(addr, "POST", "/v1/cache/clear", host, r#"{"all":true}"#).await;
    assert_eq!(status, 200);

    // An explicit null key is not a valid clear and must not reach the node.
    let (status, _, body) = request(addr, "POST", "/v1/cache/clear", host, r#"{"key":null}"#).await;
    assert_eq!(
        (status, body.as_str()),
        (
            400,
            r#"{"error":"Provide \"key\" or { \"all\": true } to clear cache"}"#
        )
    );

    // A body past the 64 KiB cap is rejected before any clear.
    let oversized = format!(r#"{{"key":"{}"}}"#, "x".repeat(70 * 1024));
    let (status, _, _) = request(addr, "POST", "/v1/cache/clear", host, &oversized).await;
    assert_eq!(status, 413);

    // Only the two accepted requests dispatched a clear, with the exact selectors.
    {
        let calls = fake.clear_calls.lock().unwrap();
        assert_eq!(
            *calls,
            vec![(Some("k1".to_owned()), None), (None, None)],
            "rejected requests must not clear and selectors must match"
        );
    }

    for body in ["{", "[]", "{}", r#"{"key":" ","all":true}"#, r#"{"all":1}"#] {
        let (status, _, _) = request(addr, "POST", "/v1/cache/clear", host, body).await;
        assert_eq!(status, 400, "{body}");
    }
    let mut at_limit = String::with_capacity(peartube_native::http::MAX_BODY);
    at_limit.push_str(r#"{"key":"scoped","all":true}"#);
    at_limit.extend(std::iter::repeat_n(
        ' ',
        peartube_native::http::MAX_BODY - at_limit.len(),
    ));
    for body in [at_limit.as_str(), r#"{"key":null,"all":true}"#] {
        let (status, _, _) = request(addr, "POST", "/v1/cache/clear", host, body).await;
        assert_eq!(status, 200);
    }
    assert_eq!(
        *fake.clear_calls.lock().unwrap(),
        vec![
            (Some("k1".to_owned()), None),
            (None, None),
            (Some("scoped".to_owned()), None),
            (None, None)
        ]
    );

    server.close().await;
}

// ---------------------------------------------------------------- settings and events

#[tokio::test(flavor = "multi_thread")]
async fn settings_are_private_and_gated_by_token() {
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        settings: Some(Arc::new(tokio::sync::Mutex::new(
            peartube_native::settings::Settings::new(dir.path(), Default::default()),
        ))),
        ..Options::default()
    };
    let api = Api::<Fake>::new(options);
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();
    let (status, _, body) = get(addr, "/v1/settings", &[("host", HOST)]).await;
    assert_eq!(status, 200);
    assert!(body.contains("\"settings\""));
    let (status, _, body) = get(
        addr,
        "/v1/settings",
        &[("host", HOST), ("origin", "http://evil.test")],
    )
    .await;
    assert_eq!(
        (status, body.as_str()),
        (
            403,
            "{\"error\":\"This relay can only be changed from its own page\"}"
        )
    );
    let (status, _, _) = get(
        addr,
        "/v1/settings",
        &[
            ("host", HOST),
            ("origin", format!("http://{HOST}").as_str()),
        ],
    )
    .await;
    assert_eq!(status, 200);
    let (status, _, body) = request(
        addr,
        "PUT",
        "/v1/settings",
        &[("host", HOST)],
        "{\"nope\":1}",
    )
    .await;
    assert_eq!(status, 400);
    assert!(body.contains("unknown setting"), "{body}");
    server.close().await;
}

async fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, BTreeMap<String, String>, String) {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        map.append(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    let mut build = Request::builder()
        .method(Method::from_bytes(method.as_bytes()).unwrap())
        .uri(format!("http://{addr}{path}"));
    if let Some(host) = map.get("host") {
        build = build.header("host", host);
    }
    let mut request = build.body(Full::new(Bytes::from(body.to_owned()))).unwrap();
    for (name, value) in &map {
        if name != "host" {
            request.headers_mut().append(name.clone(), value.clone());
        }
    }
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let response = client.request(request).await.unwrap();
    let status = response.status().as_u16();
    let mut seen = BTreeMap::new();
    for (name, value) in response.headers() {
        seen.insert(
            name.as_str().to_owned(),
            value.to_str().unwrap_or_default().to_owned(),
        );
    }
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, seen, String::from_utf8_lossy(&body).into_owned())
}

async fn get(
    addr: SocketAddr,
    path: &str,
    headers: &[(&str, &str)],
) -> (u16, BTreeMap<String, String>, String) {
    request(addr, "GET", path, headers, "").await
}

/// A response whose body is compared as bytes (video is not text).
async fn get_bytes(
    addr: SocketAddr,
    path: &str,
    headers: &[(&str, &str)],
) -> (u16, BTreeMap<String, String>, Vec<u8>) {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        map.insert(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    let mut build = Request::builder()
        .method(Method::GET)
        .uri(format!("http://{addr}{path}"));
    if let Some(host) = map.get("host") {
        build = build.header("host", host);
    }
    let mut request = build.body(Full::new(Bytes::new())).unwrap();
    for (name, value) in &map {
        if name != "host" {
            request.headers_mut().insert(name.clone(), value.clone());
        }
    }
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let response = client.request(request).await.unwrap();
    let status = response.status().as_u16();
    let mut seen = BTreeMap::new();
    for (name, value) in response.headers() {
        seen.insert(
            name.as_str().to_owned(),
            value.to_str().unwrap_or_default().to_owned(),
        );
    }
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, seen, body.to_vec())
}

#[tokio::test(flavor = "multi_thread")]
async fn events_stream_notifies_subscribers() {
    let api = Api::<Fake>::new(Options::default());
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let request = Request::builder()
        .uri(format!("http://{addr}/v1/events"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = client.request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut body = response.into_body();
    let first = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .expect("first frame")
        .expect("frame")
        .expect("body");
    assert_eq!(
        first.into_data().unwrap().as_ref(),
        b": connected\n\n".as_slice()
    );
    server.notify("update");
    let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .expect("frame")
        .expect("frame")
        .expect("body");
    assert_eq!(
        frame.into_data().unwrap().as_ref(),
        b"data: {\"event\":\"update\"}\n\n".as_slice()
    );
    drop(body);
    server.close().await;
}

// ---------------------------------------------------------------- the blob proxy

#[derive(Deserialize)]
struct ResolutionReference {
    media: Vec<MediaCase>,
}

#[derive(Deserialize)]
struct MediaCase {
    name: String,
    hex: String,
}

fn mp4_header() -> Vec<u8> {
    let reference: ResolutionReference =
        serde_json::from_str(include_str!("../fixtures/resolution-reference.json")).unwrap();
    let case = reference
        .media
        .into_iter()
        .find(|case| case.name == "mp4")
        .unwrap();
    case.hex
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair: &[u8; 2]| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

/// The node's blob server stand-in: one object, answered with ranges like `src/blob-server.js`.
async fn blob_upstream(
    data: Vec<u8>,
    mime: &'static str,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let data = Arc::new(data);
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let data = Arc::clone(&data);
            tokio::spawn(async move {
                let service =
                    hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
                        let data = Arc::clone(&data);
                        async move {
                            let total = data.len() as u64;
                            let range = request
                                .headers()
                                .get(hyper::header::RANGE)
                                .and_then(|value| value.to_str().ok())
                                .map(str::to_owned);
                            let (start, end) = match range
                                .as_deref()
                                .and_then(|value| value.strip_prefix("bytes="))
                            {
                                Some(spec) => {
                                    let mut parts = spec.split('-');
                                    let start = parts
                                        .next()
                                        .and_then(|v| v.parse::<u64>().ok())
                                        .unwrap_or(0);
                                    let end = parts
                                        .next()
                                        .and_then(|v| v.parse::<u64>().ok())
                                        .map(|end| end.min(total.saturating_sub(1)))
                                        .unwrap_or(total.saturating_sub(1));
                                    (start, end)
                                }
                                None => (0, total.saturating_sub(1)),
                            };
                            let slice = data
                                .get(
                                    start as usize
                                        ..=(end as usize).min(data.len().saturating_sub(1)),
                                )
                                .unwrap_or(&[])
                                .to_vec();
                            let mut response = Response::new(Full::new(Bytes::from(slice)));
                            response.headers_mut().insert(
                                hyper::header::CONTENT_TYPE,
                                HeaderValue::from_static(mime),
                            );
                            response.headers_mut().insert(
                                hyper::header::ACCEPT_RANGES,
                                HeaderValue::from_static("bytes"),
                            );
                            if range.is_some() {
                                *response.status_mut() = StatusCode::PARTIAL_CONTENT;
                                response.headers_mut().insert(
                                    hyper::header::CONTENT_RANGE,
                                    HeaderValue::from_str(&format!("bytes {start}-{end}/{total}"))
                                        .unwrap(),
                                );
                            }
                            Ok::<_, std::convert::Infallible>(response)
                        }
                    });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (addr, task)
}

#[tokio::test(flavor = "multi_thread")]
async fn blob_proxy_passes_ranges_and_names_downloads() {
    let data = mp4_header();
    let total = data.len();
    let (upstream, _task) = blob_upstream(data.clone(), "video/mp4").await;
    let options = Options {
        blob: Some(BlobAddr::new("127.0.0.1", upstream.port())),
        ..Options::default()
    };
    let api = Api::<Fake>::new(options);
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();
    let (status, headers, body) = get_bytes(
        addr,
        "/v1/blob?key=aaa&blob=bbb&type=video%2Fmp4",
        &[("host", HOST)],
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(headers["content-type"], "video/mp4");
    assert_eq!(headers["access-control-allow-origin"], "*");
    assert_eq!(body, data);
    let (status, headers, body) = get_bytes(
        addr,
        "/v1/blob?key=aaa&blob=bbb&type=video%2Fmp4",
        &[("host", HOST), ("range", "bytes=0-3")],
    )
    .await;
    assert_eq!(status, 206);
    assert_eq!(headers["content-range"], format!("bytes 0-3/{total}"));
    assert_eq!(body, data[..4]);
    let (status, headers, _) = get(
        addr,
        "/v1/blob?key=aaa&blob=bbb&type=video%2Fmp4&download=My%20Film",
        &[("host", HOST)],
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(headers["content-type"], "video/mp4");
    assert_eq!(
        headers["content-disposition"],
        "attachment; filename=\"My Film.mp4\"; filename*=UTF-8''My%20Film.mp4"
    );
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_names_carry_the_resolution_read_from_the_blob_server() {
    let data = mp4_header();
    let (upstream, _task) = blob_upstream(data, "video/mp4").await;
    let stream = format!(
        "http://127.0.0.1:{}/?key=aaa&blob=bbb&type=video%2Fmp4",
        upstream.port()
    );
    let options = Options {
        blob: Some(BlobAddr::new("127.0.0.1", upstream.port())),
        ..Options::default()
    };
    let api = Api::with_node(options, Arc::new(Fake::new(&stream)));
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let (status, _, body) = get(
        server.addr(),
        "/stream/movie/tt1234567.json",
        &[("host", HOST)],
    )
    .await;
    assert_eq!(status, 200);
    let value: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(value["streams"][0]["name"], "PearTube (channel)\n1080p");
    assert_eq!(
        value["streams"][0]["url"],
        format!("http://{HOST}/v1/blob?key=aaa&blob=bbb&type=video%2Fmp4")
    );
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn identity_endpoints_never_reveal_mnemonic_and_support_generate_phrase_and_seed_recover() {
    let api = Api::with_node(Options::default(), Arc::new(Fake::new(STREAM)));
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();

    // GET /v1/identity?reveal=1 must never include a `mnemonic` field.
    let (status, _, body) = get(addr, "/v1/identity?reveal=1", &[("host", HOST)]).await;
    assert_eq!(status, 200);
    let id: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(id["mnemonicSet"], true);
    assert!(id.get("mnemonic").is_none());

    // POST /v1/identity/generate-phrase returns { mnemonic, channelKey, accountKey }.
    let (status, _, body) = request(
        addr,
        "POST",
        "/v1/identity/generate-phrase",
        &[("host", HOST)],
        "{}",
    )
    .await;
    assert_eq!(status, 200);
    let generated: Value = serde_json::from_str(&body).unwrap();
    let phrase = generated["mnemonic"].as_str().unwrap();
    assert_eq!(phrase.split(' ').count(), 12);
    assert!(peartube_native::mnemonic::validate_mnemonic(phrase));
    let derived = peartube_native::mnemonic::derive_identity(phrase).unwrap();
    assert_eq!(generated["channelKey"], derived.channel_key);
    assert_eq!(generated["accountKey"], derived.account_key);

    // POST /v1/identity/generate-phrase supports 24 words too.
    let (status, _, body) = request(
        addr,
        "POST",
        "/v1/identity/generate-phrase",
        &[("host", HOST)],
        r#"{"wordCount":24}"#,
    )
    .await;
    assert_eq!(status, 200);
    let gen24: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(gen24["mnemonic"].as_str().unwrap().split(' ').count(), 24);

    // POST /v1/identity/recover accepts `masterSeed`.
    let (status, _, body) = request(
        addr,
        "POST",
        "/v1/identity/recover",
        &[("host", HOST)],
        &json!({ "masterSeed": derived.master_seed_hex(), "alias": "Phone" }).to_string(),
    )
    .await;
    assert_eq!(status, 200);
    let recovered: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(recovered["claimed"], true);
    assert!(recovered.get("mnemonic").is_none());

    server.close().await;
}

/// A rename sent while a grant of the same writer is still landing reads the role after it.
/// Outside the writer order, the rename read the owner role before a grant downgraded it and
/// granted it back after, so the downgrade was lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_rename_sent_after_a_grant_keeps_the_role_it_granted() {
    let node = Arc::new(Fake {
        roles: Some(Roles {
            role: std::sync::Mutex::new("owner".to_owned()),
            grant_entered: tokio::sync::Notify::new(),
            grant_go: tokio::sync::Semaphore::new(0),
            rename_go: tokio::sync::Semaphore::new(0),
        }),
        ..Fake::new(STREAM)
    });
    let api = Api::with_node(Options::default(), node.clone());
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();
    let roles = node.roles.as_ref().unwrap();
    let writer = "12".repeat(32);
    let granting = {
        let body = json!({ "writer": writer, "role": "writer", "alias": "Phone" }).to_string();
        tokio::spawn(async move {
            request(
                addr,
                "POST",
                "/v1/identity/writers",
                &[("host", HOST)],
                &body,
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(20), roles.grant_entered.notified())
        .await
        .expect("the grant lands");
    let renaming = {
        let path = format!("/v1/identity/writers/{writer}");
        tokio::spawn(async move {
            request(addr, "PATCH", &path, &[("host", HOST)], r#"{"name":"TV"}"#).await
        })
    };
    // A rename that does not wait reads the role here.
    tokio::time::sleep(Duration::from_millis(200)).await;
    roles.grant_go.add_permits(1);
    assert_eq!(granting.await.unwrap().0, 200, "the grant");
    roles.rename_go.add_permits(1);
    assert_eq!(renaming.await.unwrap().0, 200, "the rename");
    assert_eq!(
        *roles.role.lock().unwrap(),
        "writer",
        "the rename granted back the role the grant took away"
    );
    server.close().await;
}

/// A node whose calls hold between their first and last step.
fn stepped() -> Arc<Fake> {
    Arc::new(Fake {
        steps: Some(Steps::new()),
        ..Fake::new(STREAM)
    })
}

/// Sends `method path` with `body` to `node`, whose call holds between its steps, suspends the
/// server once the first step ran, then lets the call go on. Returns whether the call reached its
/// last step.
async fn finishes_after_a_suspend(
    node: Arc<Fake>,
    options: Options,
    method: &str,
    path: &str,
    body: &str,
) -> bool {
    let held = node.clone();
    let finished = async move {
        let steps = held.steps.as_ref().expect("a stepped node");
        tokio::time::timeout(Duration::from_secs(5), steps.finished.notified())
            .await
            .is_ok()
    };
    ends_after_a_suspend(node, options, method, path, body, finished).await
}

/// As [`finishes_after_a_suspend`], with the end to wait for, before the server closes.
async fn ends_after_a_suspend(
    node: Arc<Fake>,
    options: Options,
    method: &str,
    path: &str,
    body: &str,
    ended: impl std::future::Future<Output = bool>,
) -> bool {
    let api = Api::with_node(options, node.clone());
    let server = api
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();
    let steps = node.steps.as_ref().expect("a stepped node");
    // The suspend cuts this request's connection: its answer is lost, not its work.
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {HOST}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let asking = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
        stream.write_all(request.as_bytes()).await.expect("send");
        let mut reply = Vec::new();
        let cut = stream.read_to_end(&mut reply).await.is_err();
        (cut, reply)
    });
    tokio::time::timeout(Duration::from_secs(20), steps.entered.notified())
        .await
        .expect("the call starts");
    server.suspend().await;
    steps.go.add_permits(1);
    let ended = ended.await;
    asking.abort();
    server.close().await;
    ended
}

/// An unfollow that removed its record when the app suspended still closes and purges the
/// channel. A suspend that dropped it there lost the cleanup: the retry finds no record and
/// answers `removed: false`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unfollow_cut_off_by_a_suspend_still_closes_and_purges() {
    assert!(
        finishes_after_a_suspend(
            stepped(),
            Options::default(),
            "DELETE",
            &format!("/v1/sources/{PUBLIC}"),
            ""
        )
        .await,
        "the suspend stopped the unfollow after it removed the record"
    );
}

/// A revoke cut off by a suspend still finishes, as the app's running call does.
#[tokio::test(flavor = "multi_thread")]
async fn a_revoke_cut_off_by_a_suspend_still_finishes() {
    assert!(
        finishes_after_a_suspend(
            stepped(),
            Options::default(),
            "DELETE",
            &format!("/v1/identity/writers/{}", "12".repeat(32)),
            ""
        )
        .await,
        "the suspend stopped the revoke halfway"
    );
}

/// Every write runs to its end once its body is read, as a JS handler does, with no mark of its
/// own in its route. Each row's node call holds between its steps when the suspend cuts the
/// connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_cut_off_by_a_suspend_still_finishes() {
    let writer = "12".repeat(32);
    let writes = [
        (
            "POST",
            "/v1/sources".to_owned(),
            format!(r#"{{"key":"{PUBLIC}"}}"#),
        ),
        ("DELETE", format!("/v1/sources/{PUBLIC}"), String::new()),
        (
            "POST",
            "/v1/entries/remove".to_owned(),
            r#"{"key":"unlisted"}"#.to_owned(),
        ),
        (
            "POST",
            "/v1/cache/clear".to_owned(),
            r#"{"all":true}"#.to_owned(),
        ),
        (
            "POST",
            "/v1/channel/publish".to_owned(),
            format!(r#"{{"type":"source","sourceKey":"{PUBLIC}"}}"#),
        ),
        (
            "DELETE",
            format!("/v1/channel/sources/{PUBLIC}"),
            String::new(),
        ),
        ("POST", "/v1/identity/epoch".to_owned(), String::new()),
        (
            "POST",
            "/v1/identity/writers".to_owned(),
            format!(r#"{{"writer":"{writer}"}}"#),
        ),
        (
            "DELETE",
            format!("/v1/identity/writers/{writer}"),
            String::new(),
        ),
        (
            "PATCH",
            format!("/v1/identity/writers/{writer}"),
            r#"{"name":"Laptop"}"#.to_owned(),
        ),
        (
            "POST",
            "/v1/pair/join".to_owned(),
            r#"{"uri":"pear://pair"}"#.to_owned(),
        ),
    ];
    let mut stopped = Vec::new();
    for (method, path, body) in &writes {
        if !finishes_after_a_suspend(stepped(), Options::default(), method, path, body).await {
            stopped.push(format!("{method} {path}"));
        }
    }
    assert!(
        stopped.is_empty(),
        "the suspend stopped these writes halfway: {stopped:?}"
    );
}

/// A `pairJoin` cut off by a suspend still hands its seed to the relay's recovery. A suspend
/// that dropped it between the join and the recovery lost the seed, which only the request held.
#[tokio::test(flavor = "multi_thread")]
async fn a_pair_join_cut_off_by_a_suspend_still_saves_the_seed() {
    let (saved, mut seeds) = tokio::sync::mpsc::unbounded_channel();
    let options =
        Options {
            recover_mnemonic:
                Some(
                    Arc::new(
                        move |seed: String,
                              _alias: String|
                              -> futures_util::future::BoxFuture<
                            'static,
                            Result<Value, HttpError>,
                        > {
                            saved.send(seed).expect("the test waits for the seed");
                            Box::pin(async { Ok(json!({})) })
                        },
                    ),
                ),
            ..Options::default()
        };
    let saved_seed = async {
        tokio::time::timeout(Duration::from_secs(5), seeds.recv())
            .await
            .ok()
            .flatten()
            .as_deref()
            == Some(JOINED_SEED)
    };
    assert!(
        ends_after_a_suspend(
            stepped(),
            options,
            "POST",
            "/v1/pair/join",
            r#"{"uri":"pear://pair"}"#,
            saved_seed,
        )
        .await,
        "the suspend lost the joined seed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn wasm_gz_routes_serve_get_and_head_with_gzip_mime_and_versioned_cache_control() {
    let dir = tempfile::tempdir().expect("tempdir");
    let full_gz = b"\x1f\x8b\x08\x00full-wasm-gz-payload".to_vec();
    let lite_gz = b"\x1f\x8b\x08\x00lite-wasm-gz".to_vec();
    let h264_gz = b"\x1f\x8b\x08\x00h264-wasm-gz".to_vec();
    let h265_gz = b"\x1f\x8b\x08\x00h265-wasm-gz".to_vec();
    let vp9_gz = b"\x1f\x8b\x08\x00vp9-wasm-gz".to_vec();
    let av1_gz = b"\x1f\x8b\x08\x00av1-wasm-gz".to_vec();
    let pack_raw = b"\0asm\x01\0\0\0pack-raw".to_vec();
    std::fs::write(dir.path().join("peartube_web.wasm.gz"), &full_gz).expect("write full gz");
    std::fs::write(dir.path().join("peartube_web_lite.wasm.gz"), &lite_gz).expect("write lite gz");
    for (pack, gz) in [
        ("h264", &h264_gz),
        ("h265", &h265_gz),
        ("vp9", &vp9_gz),
        ("av1", &av1_gz),
    ] {
        std::fs::write(
            format!("{}/peartube_web_{pack}.wasm.gz", dir.path().display()),
            gz,
        )
        .expect("write pack gz");
        std::fs::write(
            format!("{}/peartube_web_{pack}.wasm", dir.path().display()),
            &pack_raw,
        )
        .expect("write pack wasm");
    }

    let api = Api::<Fake>::new(Options {
        web_dir: Some(dir.path().to_path_buf()),
        ..Options::default()
    });
    let server = tokio::time::timeout(
        Duration::from_secs(5),
        api.bind("127.0.0.1:0".parse().expect("addr")),
    )
    .await
    .expect("bind timeout")
    .expect("bind");
    let addr = server.addr();

    for (path, expected) in [
        ("/web/peartube_web.wasm.gz", &full_gz),
        ("/web/peartube_web_lite.wasm.gz", &lite_gz),
        ("/web/peartube_web_h264.wasm.gz", &h264_gz),
        ("/web/peartube_web_h265.wasm.gz", &h265_gz),
        ("/web/peartube_web_vp9.wasm.gz", &vp9_gz),
        ("/web/peartube_web_av1.wasm.gz", &av1_gz),
    ] {
        // Unversioned GET: application/gzip, no Content-Encoding, Cache-Control: no-cache.
        let (status, headers, body) = tokio::time::timeout(
            Duration::from_secs(5),
            get_bytes(
                addr,
                path,
                &[("host", HOST), ("accept-encoding", "br, gzip")],
            ),
        )
        .await
        .expect("unversioned GET timeout");
        assert_eq!(status, 200);
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("application/gzip")
        );
        assert_eq!(headers.get("content-encoding"), None);
        assert_eq!(
            headers.get("cache-control").map(String::as_str),
            Some("no-cache")
        );
        assert_eq!(
            headers.get("content-length").map(String::as_str),
            Some(expected.len().to_string().as_str())
        );
        assert_eq!(body, *expected);

        // Empty `?v=` still maps to no-cache, while non-empty `?v=` maps to immutable caching.
        let (status, headers, _) = tokio::time::timeout(
            Duration::from_secs(5),
            get_bytes(addr, &format!("{path}?v="), &[("host", HOST)]),
        )
        .await
        .expect("empty v GET timeout");
        assert_eq!(status, 200);
        assert_eq!(
            headers.get("cache-control").map(String::as_str),
            Some("no-cache")
        );

        let (status, headers, body) = tokio::time::timeout(
            Duration::from_secs(5),
            get_bytes(addr, &format!("{path}?v=build-782"), &[("host", HOST)]),
        )
        .await
        .expect("versioned GET timeout");
        assert_eq!(status, 200);
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("application/gzip")
        );
        assert_eq!(headers.get("content-encoding"), None);
        assert_eq!(
            headers.get("cache-control").map(String::as_str),
            Some("public, max-age=31536000, immutable")
        );
        assert_eq!(body, *expected);

        // Versioned HEAD: empty body, application/gzip, Content-Length, immutable Cache-Control.
        let (status, headers, body) = tokio::time::timeout(
            Duration::from_secs(5),
            request(
                addr,
                "HEAD",
                &format!("{path}?v=build-782"),
                &[("host", HOST), ("accept-encoding", "br, gzip")],
                "",
            ),
        )
        .await
        .expect("versioned HEAD timeout");
        assert_eq!(status, 200);
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("application/gzip")
        );
        assert_eq!(headers.get("content-encoding"), None);
        assert_eq!(
            headers.get("cache-control").map(String::as_str),
            Some("public, max-age=31536000, immutable")
        );
        assert_eq!(
            headers.get("content-length").map(String::as_str),
            Some(expected.len().to_string().as_str())
        );
        assert!(body.is_empty(), "HEAD response body must be empty");

        // Unversioned HEAD: no-cache and empty body.
        let (status, headers, body) = tokio::time::timeout(
            Duration::from_secs(5),
            request(addr, "HEAD", path, &[("host", HOST)], ""),
        )
        .await
        .expect("unversioned HEAD timeout");
        assert_eq!(status, 200);
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("application/gzip")
        );
        assert_eq!(
            headers.get("cache-control").map(String::as_str),
            Some("no-cache")
        );
        assert!(body.is_empty());
    }

    for pack in ["h264", "h265", "vp9", "av1"] {
        let path = format!("/web/peartube_web_{pack}.wasm");
        let (status, headers, body) = tokio::time::timeout(
            Duration::from_secs(5),
            get_bytes(addr, &path, &[("host", HOST)]),
        )
        .await
        .expect("raw pack GET timeout");
        assert_eq!(status, 200, "raw {path} must be served");
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("application/wasm")
        );
        assert_eq!(body, pack_raw);
    }

    tokio::time::timeout(Duration::from_secs(5), server.close())
        .await
        .expect("close timeout");
}

// ---------------------------------------------------------------- "you already have this" (304)
// The cases of the app's `test/http-etag.test.js`.

const PAGE: &str = "<!doctype html><title>PearTube</title>\n";
/// The tag that the app's `etagOf` gives `PAGE`.
const PAGE_TAG: &str = "\"17888b41d5bd3d4043f42f62de9396aa\"";

/// A relay with a page, web assets, settings and a library, behind the token `secret`.
async fn etag_relay(
    dir: &std::path::Path,
) -> (peartube_native::http::ApiServer, SocketAddr, Arc<Fake>) {
    for (name, text) in [
        ("index.html", PAGE),
        ("player-worker.js", "worker"),
        ("peartube_web_lite.wasm", "plain"),
        ("peartube_web_lite.wasm.br", "brotli"),
        ("peartube_web_lite.wasm.gz", "gzip"),
    ] {
        std::fs::write(dir.join(name), text).expect("write web file");
    }
    let mut options = full_options(Some("secret"));
    options.web_dir = Some(dir.to_path_buf());
    options.settings = Some(Arc::new(tokio::sync::Mutex::new(
        peartube_native::settings::Settings::new(dir, Default::default()),
    )));
    let node = Arc::new(Fake::library(STREAM));
    let server = Api::with_node(options, node.clone())
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind");
    let addr = server.addr();
    (server, addr, node)
}

fn header<'a>(headers: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
    headers.get(name).map(String::as_str)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_the_client_holds_is_a_304_and_any_other_gets_the_whole_body() {
    let dir = tempfile::tempdir().unwrap();
    let (server, addr, _node) = etag_relay(dir.path()).await;
    for (path, cache_control) in [
        ("/", "no-cache"),
        ("/v1/entries", "private, no-cache"),
        ("/web/player-worker.js", "no-cache"),
    ] {
        let (status, headers, body) = get(addr, path, &[("host", HOST)]).await;
        assert_eq!(status, 200, "{path}");
        assert_eq!(header(&headers, "cache-control"), Some(cache_control));
        let etag = header(&headers, "etag").unwrap_or_default().to_owned();
        assert_eq!(etag.len(), 34, "{path} has a tag: {etag:?}");
        if path == "/" {
            assert_eq!(etag, PAGE_TAG, "the same tag as the app's");
        }

        for held in [
            vec![etag.clone()],
            vec![format!("W/{etag}")],
            vec![format!("\"other\", {etag}")],
            vec![format!("\"other\",W/{etag} , \"b\"")],
            vec!["*".to_owned()],
            // A list may also come as more than one header line.
            vec!["\"other\"".to_owned(), etag.clone()],
        ] {
            let mut sent = vec![("host", HOST)];
            sent.extend(held.iter().map(|value| ("if-none-match", value.as_str())));
            let (status, headers, body) = get(addr, path, &sent).await;
            assert_eq!(status, 304, "{path} {held:?}");
            assert_eq!(body, "", "{path} {held:?}");
            assert_eq!(header(&headers, "etag"), Some(etag.as_str()));
            assert_eq!(header(&headers, "cache-control"), Some(cache_control));
            assert_eq!(header(&headers, "access-control-allow-origin"), Some("*"));
        }

        let zeros = "0".repeat(32);
        for stale in [
            format!("\"{zeros}\""),
            format!("W/\"{zeros}\""),
            etag.trim_matches('"').to_owned(),
            "\"\"".to_owned(),
            String::new(),
        ] {
            let sent = [("host", HOST), ("if-none-match", stale.as_str())];
            let (status, _, whole) = get(addr, path, &sent).await;
            assert_eq!(status, 200, "{path} {stale:?} names another version");
            assert_eq!(whole, body, "{path} {stale:?}");
        }
    }
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn head_of_the_page_answers_as_get_without_the_body() {
    let dir = tempfile::tempdir().unwrap();
    let (server, addr, _node) = etag_relay(dir.path()).await;
    let (status, mut head, body) = request(addr, "HEAD", "/", &[("host", HOST)], "").await;
    assert_eq!(status, 200);
    assert_eq!(body, "");
    let (status, mut got, body) = get(addr, "/", &[("host", HOST)]).await;
    assert_eq!(status, 200);
    assert_eq!(body, PAGE);
    head.remove("date");
    got.remove("date");
    assert_eq!(head, got);
    assert_eq!(
        header(&got, "content-type"),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(
        header(&got, "cross-origin-opener-policy"),
        Some("same-origin")
    );
    assert_eq!(
        header(&got, "cross-origin-embedder-policy"),
        Some("credentialless")
    );

    let held = [("host", HOST), ("if-none-match", PAGE_TAG)];
    let (status, headers, _) = request(addr, "HEAD", "/", &held, "").await;
    assert_eq!(status, 304);
    assert_eq!(
        header(&headers, "cross-origin-opener-policy"),
        Some("same-origin")
    );

    // A browser that kept half of the page asks for the rest. There are no ranges here: it gets all.
    let rest = [
        ("host", HOST),
        ("range", "bytes=9-"),
        ("if-range", PAGE_TAG),
    ];
    let (status, _, body) = get(addr, "/", &rest).await;
    assert_eq!((status, body.as_str()), (200, PAGE));
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_304_for_a_web_asset_names_the_same_variant_as_the_200() {
    let dir = tempfile::tempdir().unwrap();
    let (server, addr, _node) = etag_relay(dir.path()).await;
    let path = "/web/peartube_web_lite.wasm";
    let mut tags = std::collections::BTreeSet::new();
    for encoding in ["br", "gzip", "identity"] {
        let sent = [("host", HOST), ("accept-encoding", encoding)];
        let (status, full, _) = get(addr, path, &sent).await;
        assert_eq!(status, 200, "{encoding}");
        assert_eq!(header(&full, "vary"), Some("accept-encoding"));
        let etag = header(&full, "etag").expect("tag").to_owned();
        let held = [sent[0], sent[1], ("if-none-match", etag.as_str())];
        let (status, headers, _) = get(addr, path, &held).await;
        assert_eq!(status, 304, "{encoding}");
        assert_eq!(header(&headers, "etag"), Some(etag.as_str()));
        assert_eq!(
            header(&headers, "vary"),
            Some("accept-encoding"),
            "{encoding}: the 304 varies as its 200 does"
        );
        tags.insert(etag);
    }
    assert_eq!(tags.len(), 3, "each encoding has its own tag");
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_library_another_host_or_a_failed_read_is_never_a_304() {
    let dir = tempfile::tempdir().unwrap();
    let (server, addr, node) = etag_relay(dir.path()).await;
    let (_, headers, _) = get(addr, "/v1/entries", &[("host", HOST)]).await;
    let etag = header(&headers, "etag").unwrap_or_default().to_owned();
    assert_ne!(etag, "", "the library has a tag");

    let other = [
        ("host", "other.local:8174"),
        ("if-none-match", etag.as_str()),
    ];
    let (status, _, body) = get(addr, "/v1/entries", &other).await;
    assert_eq!(status, 200, "the links name another host");
    assert!(body.contains("http://other.local:8174/v1/blob"), "{body}");

    node.library.as_ref().unwrap().lock().unwrap()[0].cached_bytes += 1;
    let held = [("host", HOST), ("if-none-match", etag.as_str())];
    let (status, headers, _) = get(addr, "/v1/entries", &held).await;
    assert_eq!(status, 200, "one field of one row changed");
    assert_ne!(header(&headers, "etag"), Some(etag.as_str()));
    server.close().await;

    // A relay whose node is not up refuses the read.
    let server = Api::<Fake>::new(Options {
        restart: Some(Arc::new(|| Box::pin(async { Ok(()) }))),
        ..Options::default()
    })
    .bind("127.0.0.1:0".parse().unwrap())
    .await
    .expect("bind");
    let any = [("host", HOST), ("if-none-match", "*")];
    let (status, headers, body) = get(server.addr(), "/v1/entries", &any).await;
    assert_eq!(status, 503);
    assert_eq!(body, "{\"error\":\"The relay node is unavailable\"}");
    assert_eq!(header(&headers, "etag"), None);
    server.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn owner_routes_carry_no_tag_and_are_never_a_304() {
    let dir = tempfile::tempdir().unwrap();
    let (server, addr, _node) = etag_relay(dir.path()).await;
    for path in ["/v1/settings", "/v1/identity", "/v1/vault/status"] {
        let any = [
            ("host", HOST),
            ("if-none-match", "*"),
            ("accept-encoding", "gzip, br"),
        ];
        let owner = [any[0], any[1], any[2], ("authorization", "Bearer secret")];
        let (status, headers, body) = get(addr, path, &owner).await;
        assert_eq!(status, 200, "{path}");
        assert_ne!(body, "", "{path}");
        assert_eq!(header(&headers, "etag"), None, "{path}");
        assert_eq!(header(&headers, "content-encoding"), None, "{path}");
        let (status, _, _) = get(addr, path, &any).await;
        assert_eq!(status, 401, "{path}");
    }
    let any = [("host", HOST), ("if-none-match", "*")];
    let (status, _, _) = request(addr, "POST", "/v1/entries", &any, "").await;
    assert_eq!(status, 401);
    server.close().await;
}
