//! The adapters a bare `Backend::spawn` wires: the loopback API over the real node, LAN
//! discovery and the cast controller (`worker.js`'s `createApi`, `moveLan`, `ensureCast`).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};

use crate::acquire::{
    AcquireOptions, Acquirer, AddJob, HyperHttp, LocalJobFiles, OsRandom, SourceSpec, UbitPages,
};
use crate::app_settings::{js_string, js_truthy};
use crate::external::bridge::{
    CoreExternalAcquirer, CoreExternalNode, ExternalHttpOpen, LiveExternalSettings,
};
use crate::external::store::ExternalStore;
use crate::external::torrent::open_embedded_torrent_resolver;
use crate::external::{ExternalAcquirer, ExternalHost, ExternalNode, ExternalOptions};
use crate::http::{self, Api, ApiServer, ArtLookup, BlobAddr, HttpError, Options};
use crate::identify::{self, IdentifyOptions};
use crate::mirror::{
    ArtFeed, ArtPictures, LocalMirrorFiles, MirrorConfig, MirrorHost, MirrorOptions,
    SoulseekSettings, YoutubeSettings,
};
use crate::node::Node;
use crate::node::api::{ApiServer as ApiServerTrait, Source};
use crate::node::core::{CoreNode, NodeStreams};
use crate::protocol::API_PORT;
use crate::providers::{soulseek, youtube};
use crate::settings::{CINEMETA_URL, Settings};

/// The providers whose save jobs write `<name>-work`. Acquire jobs use their own `ubit-dl-*` folders and Soulseek
/// uses `.slsk-job-*`, so neither of them holds Clear Cache back.
const WORK_PROVIDERS: [&str; 3] = ["youtube", "rumble", "soundcloud"];

/// `state.posterUrl` / `state.backdropUrl`: Metahub's artwork host, addressed by IMDb id.
fn metahub(kind: &str, size: &str) -> ArtLookup {
    let base = format!("https://images.metahub.space/{kind}/{size}/");
    Arc::new(move |imdb: String| {
        let base = base.clone();
        Box::pin(async move { Some(format!("{base}{imdb}/img")) })
    })
}

/// `state.extraStatus`: the fields the API adds over the node's own status.
fn extra_status(
    url: Arc<Mutex<Option<String>>>,
    network: Arc<crate::node::network::Network>,
) -> Arc<dyn Fn() -> Value + Send + Sync> {
    Arc::new(move || {
        let url = url
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        json!({ "apiUrl": url, "connectedPeers": network.peer_connections() })
    })
}

fn text_setting(value: &Value) -> String {
    value.as_str().map(str::to_owned).unwrap_or_default()
}

fn string_list_setting(value: &Value) -> Vec<String> {
    value
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

async fn sync_meta_sources_setting(meta: &crate::node::meta::MetaStore, keys: Vec<String>) {
    let want: std::collections::HashSet<String> = keys.into_iter().collect();
    for src in meta.list_sources() {
        if !want.contains(&src.key) && !src.writable {
            let _ = meta.remove_source(&src.key).await;
        }
    }
    for key in want {
        let _ = meta.add_source(&key, None).await;
    }
}

struct PeerAcquirer(Acquirer<CoreNode>);

impl http::Acquirer for PeerAcquirer {
    fn add<'a>(&'a self, request: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            let source = &request["source"];
            let job = AddJob {
                id: js_string(&request["id"]),
                title: js_string(&request["title"]),
                source: SourceSpec {
                    url: source["url"].as_str().unwrap_or_default().to_owned(),
                    headers: source["headers"]
                        .as_object()
                        .map(|h| h.iter().map(|(k, v)| (k.clone(), js_string(v))).collect())
                        .unwrap_or_default(),
                    page: js_truthy(&source["page"]),
                    audio: js_truthy(&source["audio"]),
                    private: js_truthy(&source["private"]),
                },
                channel: (!request["channel"].is_null()).then(|| js_truthy(&request["channel"])),
                private: js_truthy(&request["private"]),
                plugin: None,
                existing: None,
                music: request.get("music").filter(|v| v.is_object()).cloned(),
            };
            self.0
                .add(job)
                .map_err(|error| HttpError::new(400, error.to_string()))
        })
    }

    fn list(&self) -> Value {
        Value::Array(self.0.list())
    }

    fn get(&self, id: &str) -> Value {
        self.0.get(id).unwrap_or(Value::Null)
    }

    fn cancel(&self, id: &str) -> Value {
        self.0.cancel(id).unwrap_or(Value::Null)
    }

    fn kick(&self) {
        self.0.kick();
    }
}

struct PeerMirror(Arc<MirrorHost<CoreNode>>);

fn mirror_err(error: crate::mirror::MirrorError) -> HttpError {
    HttpError::new(error.status.unwrap_or(500), error.message)
}

impl http::Mirror for PeerMirror {
    fn list(&self) -> Value {
        Value::Array(self.0.list())
    }

    fn run<'a>(
        &'a self,
        plugin: &'a str,
        payload: Value,
    ) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { self.0.run(plugin, payload).await.map_err(mirror_err) })
    }

    fn source_search(self: Arc<Self>) -> Result<Arc<dyn http::SourceSearch>, HttpError> {
        Ok(self.0.clone())
    }

    fn provider<'a>(
        &'a self,
        call: http::ProviderCall,
        name: &'a str,
        payload: Value,
    ) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            match call {
                http::ProviderCall::Search => self.0.search_provider(name, payload).await,
                http::ProviderCall::Browse => self.0.browse_provider(name, payload).await,
                http::ProviderCall::Mirror => self.0.mirror_provider(name, payload).await,
            }
            .map_err(mirror_err)
        })
    }

    fn provider_jobs(&self) -> Vec<Value> {
        self.0.list_provider_jobs()
    }

    fn provider_job(&self, id: &str) -> Option<Value> {
        self.0.get_provider_job(id)
    }

    fn cancel_provider_job(&self, id: &str) -> Option<Value> {
        self.0.cancel_provider_job(id)
    }

    fn retry_provider_job(&self, id: &str) -> Option<Value> {
        self.0.retry_provider_job(id)
    }

    fn wake_provider_jobs(&self) -> usize {
        self.0.wake_provider_jobs()
    }

    fn forget_imported<'a>(
        &'a self,
        gone: Vec<(String, String)>,
    ) -> BoxFuture<'a, Vec<(String, &'static str)>> {
        Box::pin(async move { self.0.forget_imported(&gone).await })
    }

    fn provider_thumb<'a>(
        &'a self,
        name: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, Result<Option<youtube::Picture>, HttpError>> {
        Box::pin(async move { Ok(self.0.provider_thumb(name, id).await) })
    }
}

/// Virtual non-TCP origin reported as `apiUrl` when the embedded app runs purely over
/// binary HRPC with no loopback HTTP socket bound.
pub const VIRTUAL_IPC_API_URL: &str = "http://peartube.ipc";

struct RunningApi {
    peer_storage: PathBuf,
    api: Arc<Api<CoreNode>>,
    node: Arc<CoreNode>,
    api_url: Arc<Mutex<Option<String>>>,
    server: Arc<Mutex<Option<ApiServer>>>,
    server_bind_all: Arc<std::sync::atomic::AtomicBool>,
    server_init: Arc<tokio::sync::Mutex<()>>,
    acquirer: Acquirer<CoreNode>,
    mirror: Arc<MirrorHost<CoreNode>>,
    external: Arc<ExternalHost>,
    discover: Arc<crate::discover::DiscoverHost>,
    account_sync: tokio::task::JoinHandle<()>,
    vault_unlock: tokio::task::JoinHandle<()>,
    pair_notify: tokio::task::JoinHandle<()>,
}

type LiveApiHook = Arc<dyn Fn(Option<Arc<Api<CoreNode>>>, Option<Arc<CoreNode>>) + Send + Sync>;

#[derive(Default)]
struct ExternalStorageConfig {
    config_dir: Option<PathBuf>,
    legacy_dirs: Vec<PathBuf>,
}

fn resolve_external_storage(
    configured: &ExternalStorageConfig,
    node_storage: &Path,
) -> (PathBuf, Vec<PathBuf>) {
    let config_dir = configured
        .config_dir
        .clone()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| node_storage.to_path_buf());
    let mut legacy = Vec::new();
    if node_storage != config_dir.as_path() {
        legacy.push(node_storage.to_path_buf());
    }
    for dir in &configured.legacy_dirs {
        if !dir.as_os_str().is_empty() && *dir != config_dir && !legacy.contains(dir) {
            legacy.push(dir.clone());
        }
    }
    (config_dir, legacy)
}

/// `createApi` + `listenLoopback`: the loopback HTTP service over the node the worker opened.
///
/// Every device runs the full peer HTTP API locally — `ubit` link identification and acquisition,
/// direct Soulseek, YouTube, SoundCloud, and Rumble source providers, staging import, and private
/// peer settings (`<storage>/settings.json`).
///
/// The app prefers [`API_PORT`] and falls back to an ephemeral port when it is taken; `0` asks for
/// an ephemeral port up front.
pub struct LoopbackApi {
    /// The first port `start` tries; `0` skips straight to an ephemeral one.
    preferred: u16,
    /// When `true`, skips binding any TCP socket at startup and reports [`VIRTUAL_IPC_API_URL`],
    /// binding an ephemeral HTTP bridge only on demand (external/discover proxy or Chromecast).
    lazy_http: bool,
    /// Stable internal storage pinning `external-providers.json` across node storage switches.
    external_storage: Mutex<ExternalStorageConfig>,
    /// Optional hook notified when the peer API / CoreNode opens or closes (used by HRPC IPC).
    on_live: Option<LiveApiHook>,
    /// The server, acquirer, and mirror host this adapter started; `start` replaces them.
    running: Mutex<Option<RunningApi>>,
}

impl Default for LoopbackApi {
    fn default() -> Self {
        Self::new(API_PORT)
    }
}

impl LoopbackApi {
    pub fn new(preferred: u16) -> Self {
        Self {
            preferred,
            lazy_http: false,
            external_storage: Mutex::new(ExternalStorageConfig::default()),
            on_live: None,
            running: Mutex::new(None),
        }
    }

    pub(crate) fn with_live_hook(preferred: u16, hook: LiveApiHook) -> Self {
        Self {
            preferred,
            lazy_http: false,
            external_storage: Mutex::new(ExternalStorageConfig::default()),
            on_live: Some(hook),
            running: Mutex::new(None),
        }
    }

    pub(crate) fn with_live_hook_lazy(hook: LiveApiHook) -> Self {
        Self {
            preferred: 0,
            lazy_http: true,
            external_storage: Mutex::new(ExternalStorageConfig::default()),
            on_live: Some(hook),
            running: Mutex::new(None),
        }
    }

    /// Ensures a live HTTP bridge listener is bound for callers that require an HTTP URL
    /// (such as Chromecast LAN receiver/media serving or local external/discover proxy streams).
    pub(crate) async fn ensure_http_bridge(
        &self,
        bind_all: bool,
        need_blob_server: bool,
    ) -> Result<String, String> {
        let (api, node, api_url, server_slot, server_bind_all, init_lock) = {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let Some(running) = guard.as_ref() else {
                return Err("Peer API not started".to_owned());
            };
            (
                Arc::clone(&running.api),
                Arc::clone(&running.node),
                Arc::clone(&running.api_url),
                Arc::clone(&running.server),
                Arc::clone(&running.server_bind_all),
                Arc::clone(&running.server_init),
            )
        };
        let _init = init_lock.lock().await;
        if need_blob_server {
            let bound = node.ensure_blob_server().await.map_err(|e| e.to_string())?;
            api.set_blob(Some(BlobAddr::new(bound.ip().to_string(), bound.port())));
        }
        {
            let guard = server_slot
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(existing) = guard.as_ref()
                && (!bind_all || server_bind_all.load(std::sync::atomic::Ordering::Acquire))
            {
                return Ok(existing.url());
            }
        }
        let addr = if bind_all {
            SocketAddr::from(([0, 0, 0, 0], 0))
        } else {
            SocketAddr::from(([127, 0, 0, 1], 0))
        };
        let server = api.serve(addr).await.map_err(|e| e.to_string())?;
        let url = server.url();
        let prev = {
            let mut guard = server_slot
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            guard.replace(server)
        };
        server_bind_all.store(bind_all, std::sync::atomic::Ordering::Release);
        *api_url.lock().unwrap_or_else(|error| error.into_inner()) = Some(url.clone());
        if let Some(old) = prev {
            old.close().await;
        }
        Ok(url)
    }

    pub fn current_api(&self) -> Option<Arc<Api<CoreNode>>> {
        self.running
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .map(|r| Arc::clone(&r.api))
    }
}

impl ApiServerTrait<CoreNode> for LoopbackApi {
    type Error = std::io::Error;

    async fn start(
        &self,
        node: Arc<CoreNode>,
        on_sources: Arc<dyn Fn(Vec<Source>) + Send + Sync>,
    ) -> Result<Option<String>, Self::Error> {
        // Select one account root before providers load, resume or sweep jobs.
        let storage = node.peer_storage()?;
        let ubit_config = storage.join("ubit").display().to_string();
        let settings = Arc::new(tokio::sync::Mutex::new(Settings::new(
            &storage,
            HashMap::new(),
        )));
        let (
            slsk_user,
            slsk_pass,
            slsk_server,
            slsk_share,
            slsk_share_max,
            p2p_only_meta,
            seed_full_meta,
            saved_meta_sources,
        ) = {
            let guard = settings.lock().await;
            (
                text_setting(&guard.get("slskUser")),
                text_setting(&guard.get("slskPass")),
                text_setting(&guard.get("slskServer")),
                js_truthy(&guard.get("slskShare")),
                guard
                    .get("slskShareMaxFiles")
                    .as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .unwrap_or(soulseek::DEFAULT_SHARE_MAX_FILES),
                js_truthy(&guard.get("p2pOnlyMetadata")),
                js_truthy(&guard.get("seedFullMetadata")),
                string_list_setting(&guard.get("metaSources")),
            )
        };
        let meta = node.meta();
        if p2p_only_meta {
            meta.set_p2p_only(true);
        }
        if seed_full_meta {
            meta.set_seed_full(true);
        }
        for key in saved_meta_sources {
            let _ = meta.add_source(&key, None).await;
        }

        let server_slot: Arc<Mutex<Option<ApiServer>>> = Arc::new(Mutex::new(None));
        let notify: Arc<dyn Fn() + Send + Sync> = {
            let slot = server_slot.clone();
            let node = Arc::downgrade(&node);
            Arc::new(move || {
                if let Some(server) = slot.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
                    server.notify("update");
                }
                if let Some(node) = node.upgrade() {
                    node.channel().changed();
                }
            })
        };

        let p2p_only_flag = Arc::new(std::sync::atomic::AtomicBool::new(
            p2p_only_meta || node.meta().p2p_only(),
        ));
        let (external_config_dir, legacy_external_dirs) = if storage != node.storage_dir() {
            (storage.clone(), Vec::new())
        } else {
            let guard = self
                .external_storage
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            resolve_external_storage(&guard, &storage)
        };
        let external_store = ExternalStore::open(&external_config_dir);
        if let Err(error) = external_store.recover_legacy_storage(&legacy_external_dirs) {
            eprintln!("external store legacy migration failed: {error}");
        }
        let initial_torrent_cfg = external_store.get().torrent;
        let torrent_resolver =
            open_embedded_torrent_resolver(&storage, &initial_torrent_cfg, node.private_routing())
                .await
                .map_err(std::io::Error::other)?;
        let acquirer_slot: Arc<Mutex<Option<Acquirer<CoreNode>>>> = Arc::new(Mutex::new(None));
        let external = ExternalHost::open_with_store(
            ExternalOptions {
                storage: external_config_dir,
                node: {
                    let node = node.clone();
                    Arc::new(move || {
                        Some(Arc::new(CoreExternalNode(node.clone())) as Arc<dyn ExternalNode>)
                    })
                },
                acquirer: {
                    let slot = acquirer_slot.clone();
                    Arc::new(move || {
                        slot.lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone()
                            .map(|a| Arc::new(CoreExternalAcquirer(a)) as Arc<dyn ExternalAcquirer>)
                    })
                },
                settings: LiveExternalSettings::new(p2p_only_flag.clone(), CINEMETA_URL.to_owned()),
                native_torrent_resolver: Some(torrent_resolver),
                allow_private_urls: false,
                onchange: Some(notify.clone()),
            },
            external_store,
        );

        let acquirer = Acquirer::new(
            node.clone(),
            Arc::new(LocalJobFiles::new(storage.join("jobs.json"))),
            Arc::new(UbitPages {
                ubit: String::new(),
            }),
            Arc::new(ExternalHttpOpen::new(
                Arc::downgrade(&external),
                HyperHttp::default(),
            )),
            Arc::new(NodeStreams),
            Arc::new(OsRandom),
            AcquireOptions {
                concurrency: 2,
                default_channel: true,
                ubit_config_dir: Some(ubit_config.clone()),
                on_done: Some({
                    let notify = notify.clone();
                    Arc::new(move |_, _| notify())
                }),
                ..AcquireOptions::default()
            },
        );
        *acquirer_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(acquirer.clone());

        let mirror = Arc::new(MirrorHost::open(
            node.clone(),
            Some(acquirer.clone()),
            Arc::new(LocalMirrorFiles),
            Arc::new(NodeStreams),
            Arc::new(NodeStreams),
            Arc::new(ArtFeed::default()),
            Vec::new(),
            MirrorOptions {
                storage: storage.display().to_string(),
                mirror_channel: false,
                rechunk: false,
                watch_dir: None,
                feeds: Vec::new(),
                soulseek: SoulseekSettings {
                    user: slsk_user,
                    pass: slsk_pass,
                    server: slsk_server,
                    listen_port: 0,
                    share: slsk_share,
                    share_max_files: slsk_share_max,
                    durable: true,
                    backend: soulseek::client::network(),
                    ..SoulseekSettings::default()
                },
                youtube: YoutubeSettings {
                    backend: Some(Arc::new(youtube::Ubit {
                        config_dir: ubit_config.clone(),
                        ubit: String::new(),
                    })),
                    fetch: Arc::new(ArtPictures::default()),
                    ..YoutubeSettings::default()
                },
                poll_interval_ms: 0,
                onchange: Some(notify.clone()),
                ..MirrorOptions::default()
            },
        ));
        tokio::spawn({
            let mirror = mirror.clone();
            async move {
                mirror.startup().await;
                mirror.reconcile_staging().await;
            }
        });

        let api_url = Arc::new(Mutex::new(None));
        let blob = node
            .blob_server_opt()
            .map(|b| BlobAddr::new(b.ip().to_string(), b.port()));
        let network = node.net();
        let identify_opts = IdentifyOptions {
            cinemeta_url: CINEMETA_URL.to_owned(),
            config_dir: ubit_config,
            ubit: String::new(),
            allow_private: false,
        };
        let discover = crate::discover::DiscoverHost::open(
            &storage,
            false,
            {
                let node = node.clone();
                Arc::new(move || Some(node.clone()))
            },
            {
                let mirror = mirror.clone();
                Arc::new(move || Some(mirror.clone()))
            },
        );
        let options = Options {
            blob,
            poster: Some(metahub("poster", "small")),
            backdrop: Some(metahub("background", "medium")),
            logo: Some(metahub("logo", "medium")),
            extra_status: Some(extra_status(api_url.clone(), network)),
            on_sources_changed: Some(on_sources),
            p2p_only_metadata: Some({
                let flag = p2p_only_flag.clone();
                Arc::new(move || flag.load(std::sync::atomic::Ordering::Acquire))
            }),
            on_meta_sources_changed: Some({
                let settings = settings.clone();
                Arc::new(move |list| {
                    let settings = settings.clone();
                    Box::pin(async move {
                        let keys: Vec<String> = list.into_iter().map(|s| s.key).collect();
                        let _ = settings
                            .lock()
                            .await
                            .update(&json!({ "metaSources": keys }));
                    })
                })
            }),
            settings: Some(settings.clone()),
            apply_settings: Some({
                let (settings, mirror, node, p2p_only_flag) = (
                    settings.clone(),
                    mirror.clone(),
                    node.clone(),
                    p2p_only_flag.clone(),
                );
                Arc::new(move |changed: Vec<String>| {
                    let (settings, mirror, node, p2p_only_flag) = (
                        settings.clone(),
                        mirror.clone(),
                        node.clone(),
                        p2p_only_flag.clone(),
                    );
                    Box::pin(async move {
                        let has = |key: &str| changed.iter().any(|k| k == key);
                        if has("p2pOnlyMetadata") {
                            let on = js_truthy(&settings.lock().await.get("p2pOnlyMetadata"));
                            p2p_only_flag.store(on, std::sync::atomic::Ordering::Release);
                            node.meta().set_p2p_only(on);
                        }
                        if has("seedFullMetadata") {
                            let on = js_truthy(&settings.lock().await.get("seedFullMetadata"));
                            node.meta().set_seed_full(on);
                        }
                        if has("metaSources") {
                            let keys =
                                string_list_setting(&settings.lock().await.get("metaSources"));
                            sync_meta_sources_setting(node.meta(), keys).await;
                        }
                        let has_slsk = changed.iter().any(|key| {
                            matches!(key.as_str(), "slskUser" | "slskPass" | "slskServer")
                        });
                        if has_slsk {
                            let guard = settings.lock().await;
                            mirror.configure(MirrorConfig {
                                slsk_user: Some(text_setting(&guard.get("slskUser"))),
                                slsk_pass: Some(text_setting(&guard.get("slskPass"))),
                                slsk_server: Some(text_setting(&guard.get("slskServer"))),
                                ..MirrorConfig::default()
                            });
                        }
                        Ok(())
                    }) as BoxFuture<'static, Result<(), String>>
                })
            }),
            identify: Some(Arc::new(move |link: String| {
                let opts = identify_opts.clone();
                Box::pin(async move {
                    identify::identify(&link, &opts)
                        .await
                        .map(|found| serde_json::to_value(found).unwrap_or(Value::Null))
                        .map_err(|error| {
                            HttpError::new(error.status().unwrap_or(500), error.to_string())
                        })
                }) as BoxFuture<'static, Result<Value, HttpError>>
            })),
            acquirer: Some(Arc::new(PeerAcquirer(acquirer.clone()))),
            mirror: Some(Arc::new(PeerMirror(mirror.clone()))),
            chromecast: Some(Arc::new(
                crate::cast::chromecast::ChromecastManager::with_direct_resolver({
                    let ext = external.clone();
                    let disc = discover.clone();
                    Arc::new(move |raw_url: &str| {
                        let path_owned = url::Url::parse(raw_url)
                            .map(|u| u.path().to_owned())
                            .unwrap_or_else(|_| {
                                raw_url.split('?').next().unwrap_or(raw_url).to_owned()
                            });
                        let path = path_owned.as_str();
                        if let Some(tok) = path.strip_prefix("/v1/external/stream/") {
                            let (url, filename, _size) = ext.direct_stream_info(tok)?;
                            let ct =
                                crate::external::proxy::guess_content_type(&filename).to_owned();
                            return Some(crate::cast::chromecast::DirectStreamInfo {
                                url,
                                content_type: Some(ct),
                                filename: Some(filename),
                                is_hls: false,
                                ..Default::default()
                            });
                        }
                        if let Some(tok) = path.strip_prefix("/v1/discover/stream/") {
                            let meta = disc.describe_stream_token(tok)?;
                            return Some(crate::cast::chromecast::DirectStreamInfo {
                                url: meta.url.unwrap_or_default(),
                                content_type: (!meta.content_type.is_empty())
                                    .then_some(meta.content_type),
                                filename: None,
                                is_hls: meta.hls,
                                container: (!meta.container.is_empty()).then_some(meta.container),
                                vcodec: meta.video,
                                acodec: meta.audio,
                                height: (meta.height > 0).then_some(meta.height),
                                title: (!meta.title.is_empty()).then_some(meta.title),
                                source: (!meta.source.is_empty()).then_some(meta.source),
                                kind: (!meta.kind.is_empty()).then_some(meta.kind),
                            });
                        }
                        None
                    })
                }),
            )),
            discover: Some(discover.clone()),
            external: Some(external.clone()),
            ..Options::default()
        };

        external.sync_from_account().await;
        external.apply_torrent_config().await;
        let mut acc_rx = node.on_account_change();
        let ext_sync = external.clone();
        let account_sync = tokio::spawn(async move {
            while acc_rx.changed().await.is_ok() {
                ext_sync.sync_from_account().await;
            }
        });
        let mut unlock_rx = node.on_vault_unlock();
        // `peer-api.js`: a pairing change or event tells the web UI to read the pair status again.
        let mut pair_rx = node.on_pair_change();
        let mut pair_event_rx = node.on_pair_event();

        let api_node = Arc::clone(&node);
        let api = Arc::new(Api::with_node(options, node));
        let url = if self.lazy_http {
            VIRTUAL_IPC_API_URL.to_owned()
        } else {
            let ephemeral = SocketAddr::from(([127, 0, 0, 1], 0));
            let server = if self.preferred == 0 {
                api.clone().serve(ephemeral).await?
            } else {
                let preferred = SocketAddr::from(([127, 0, 0, 1], self.preferred));
                match api.clone().serve(preferred).await {
                    Ok(server) => server,
                    Err(_) => api.clone().serve(ephemeral).await?,
                }
            };
            let bound_url = server.url();
            *server_slot
                .lock()
                .unwrap_or_else(|error| error.into_inner()) = Some(server);
            bound_url
        };
        *api_url.lock().unwrap_or_else(|error| error.into_inner()) = Some(url.clone());
        if let Some(hook) = &self.on_live {
            hook(Some(Arc::clone(&api)), Some(Arc::clone(&api_node)));
        }
        // An unlocked vault can sign the announces that waited for it. The task starts after the last step
        // that can fail, so a failed start leaves no task that holds the acquirer.
        let unlock_acquirer = acquirer.clone();
        let vault_unlock = tokio::spawn(async move {
            while unlock_rx.changed().await.is_ok() {
                unlock_acquirer.kick();
            }
        });
        // Started after the last step that can fail, as `vault_unlock` is.
        let pair_slot = server_slot.clone();
        let pair_notify = tokio::spawn(async move {
            loop {
                let open = tokio::select! {
                    changed = pair_rx.changed() => changed.is_ok(),
                    event = pair_event_rx.recv() => !matches!(
                        event,
                        Err(tokio::sync::broadcast::error::RecvError::Closed)
                    ),
                };
                if !open {
                    return;
                }
                if let Some(server) = pair_slot.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
                    server.notify("pair");
                }
            }
        });
        *self
            .running
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(RunningApi {
            peer_storage: storage,
            api,
            node: api_node,
            api_url,
            server: server_slot,
            server_bind_all: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            server_init: Arc::new(tokio::sync::Mutex::new(())),
            acquirer,
            mirror,
            external,
            discover,
            account_sync,
            vault_unlock,
            pair_notify,
        });
        Ok(Some(url))
    }

    async fn sync_external_storage(
        &self,
        config_storage: Option<PathBuf>,
        legacy_dirs: Vec<PathBuf>,
    ) -> Result<bool, String> {
        let legacy_to_try = {
            let mut guard = self
                .external_storage
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(dir) = config_storage.filter(|dir| !dir.as_os_str().is_empty()) {
                guard.config_dir = Some(dir);
            }
            for dir in legacy_dirs {
                if !dir.as_os_str().is_empty() && !guard.legacy_dirs.contains(&dir) {
                    guard.legacy_dirs.push(dir);
                }
            }
            guard.legacy_dirs.clone()
        };
        let external = {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            guard
                .as_ref()
                .filter(|running| running.peer_storage == running.node.storage_dir())
                .map(|running| Arc::clone(&running.external))
        };
        if let Some(external) = external {
            return external
                .recover_from_legacy_storage(&legacy_to_try)
                .await
                .map_err(|error| error.to_string());
        }
        Ok(false)
    }

    fn notify(&self, event: &str) {
        if let Some(running) = self
            .running
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            && let Some(server) = running
                .server
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .as_ref()
        {
            server.notify(event);
        }
    }

    async fn suspend(&self) {
        let task = {
            let running = self
                .running
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            running.as_ref().and_then(|running| {
                running
                    .server
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .as_ref()
                    .map(|server| server.suspend())
            })
        };
        if let Some(task) = task {
            task.await;
        }
    }

    async fn resume_server(&self) {
        let task = {
            let running = self
                .running
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            running.as_ref().and_then(|running| {
                running
                    .server
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .as_ref()
                    .map(|server| server.resume())
            })
        };
        if let Some(task) = task {
            task.await;
        }
    }

    fn resume(&self) {
        if let Some(running) = self
            .running
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
        {
            running.mirror.wake_provider_jobs();
        }
    }

    async fn staged_copies(
        &self,
        drop: bool,
    ) -> Result<Option<crate::node::api::StagedCopiesResult>, String> {
        let mirror = {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            guard.as_ref().map(|running| Arc::clone(&running.mirror))
        };
        let Some(mirror) = mirror else {
            return Ok(None);
        };
        mirror.staged_copies(drop).await.map(Some)
    }

    fn import_legacy_follows(&self, dir: &std::path::Path) -> bool {
        let discover = {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            guard.as_ref().map(|running| Arc::clone(&running.discover))
        };
        discover.is_some_and(|discover| discover.import_legacy_follows(dir))
    }

    async fn remove_entries(
        &self,
        node: Arc<CoreNode>,
        body: Value,
    ) -> Option<Result<Value, String>> {
        let api = {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            guard.as_ref().map(|running| Arc::clone(&running.api))
        }?;
        Some(
            Box::pin(api.remove_entries(&node, &body))
                .await
                .map_err(|error| error.to_string()),
        )
    }

    async fn diagnostics(&self, extra: Value) -> Option<Value> {
        let api = {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            guard.as_ref().map(|running| Arc::clone(&running.api))
        }?;
        Some(api.diagnostics_report(extra).await)
    }

    async fn clear_aux_cache(&self) -> u64 {
        let running = {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            guard.as_ref().map(|running| {
                (
                    Arc::clone(&running.external),
                    running.mirror.list_provider_jobs_of(&WORK_PROVIDERS),
                    running.peer_storage.clone(),
                )
            })
        };
        let Some((external, work_jobs, storage_dir)) = running else {
            return 0;
        };
        external
            .clear_cache()
            .await
            .saturating_add(clear_work_dirs(&storage_dir, &work_jobs))
    }

    async fn close(&self) {
        if let Some(hook) = &self.on_live {
            hook(None, None);
        }
        let running = self
            .running
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        if let Some(running) = running {
            running.account_sync.abort();
            running.vault_unlock.abort();
            running.pair_notify.abort();
            let server = running
                .server
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take();
            if let Some(server) = server {
                server.close().await;
            }
            running.mirror.close().await;
            running.acquirer.close();
            running.external.shutdown().await;
        }
    }
}

/// Empties the `<name>-work` folders of [`WORK_PROVIDERS`] unless one of `work_jobs` (their save jobs) is live, and
/// answers the bytes freed. A save job may still have files in its work folder until it ends: any status other than
/// done, failed or cancelled is live.
fn clear_work_dirs(storage_dir: &Path, work_jobs: &[Value]) -> u64 {
    let has_live_job = work_jobs.iter().any(|job| {
        !matches!(
            job.get("status").and_then(Value::as_str),
            Some("done" | "failed" | "cancelled")
        )
    });
    if has_live_job {
        return 0;
    }
    WORK_PROVIDERS.iter().fold(0u64, |freed, name| {
        freed.saturating_add(crate::node::safe_dir_scan::purge_dir_contents_safe(
            &storage_dir.join(format!("{name}-work")),
            8,
        ))
    })
}

#[cfg(test)]
mod clear_work_dirs_tests {
    use super::*;

    /// clear-cache-work-dirs.test.js `setup`: a 4096-byte partial in `youtube-work`, and the save jobs of each
    /// plugin by name, listed for [`WORK_PROVIDERS`] as `list_provider_jobs_of` does.
    fn clear(provider_jobs: &[(&str, Value)]) -> (tempfile::TempDir, PathBuf, u64) {
        let storage = tempfile::tempdir().expect("tempdir");
        let part = storage.path().join("youtube-work/job-1/video.part");
        std::fs::create_dir_all(part.parent().expect("part folder")).expect("work dir");
        std::fs::write(&part, vec![1u8; 4096]).expect("partial");
        let work_jobs: Vec<Value> = provider_jobs
            .iter()
            .filter(|(name, _)| WORK_PROVIDERS.contains(name))
            .map(|(_, job)| job.clone())
            .collect();
        let freed = clear_work_dirs(storage.path(), &work_jobs);
        (storage, part, freed)
    }

    #[test]
    fn clear_cache_keeps_the_work_folders_while_a_save_is_live() {
        for (name, provider, status) in [
            ("a YouTube save transfers", "youtube", "transferring"),
            ("a Rumble save is queued", "rumble", "queued"),
            ("a SoundCloud save announces", "soundcloud", "announcing"),
        ] {
            let (_storage, part, freed) =
                clear(&[(provider, json!({"jobId": "p", "status": status}))]);
            assert!(part.exists(), "the partial download stays while {name}");
            assert_eq!(freed, 0, "{name}");
        }
    }

    /// Neither an acquire job nor a Soulseek job writes a work folder; a queued Soulseek job is restored after every
    /// restart. (Acquire jobs are never listed here: the acquirer is not asked.)
    #[test]
    fn clear_cache_empties_the_work_folders_while_only_other_jobs_are_live() {
        let (_storage, part, freed) = clear(&[
            ("youtube", json!({"jobId": "y", "status": "done"})),
            ("rumble", json!({"jobId": "r", "status": "failed"})),
            ("soundcloud", json!({"jobId": "s", "status": "cancelled"})),
            ("soulseek", json!({"jobId": "q", "status": "queued"})),
        ]);
        assert!(!part.exists(), "the abandoned partial is gone");
        assert!(freed >= 4096, "{freed}");
    }

    /// storage-clear-aux.test.js, the work-folder half (the meta, art and torrent caches and the symlink refusal
    /// are in `tests/storage_clear_cache.rs`): while a provider save runs the work folders stay; once no save is
    /// live they are emptied; staging is never touched.
    #[test]
    fn idle_work_dirs_are_reclaimed_only_once_no_provider_save_runs_and_staging_stays() {
        let storage = tempfile::tempdir().expect("tempdir");
        let dir = storage.path();
        let yt_part = dir.join("youtube-work/abandoned.part");
        let rumble_part = dir.join("rumble-work/abandoned.ts");
        let staged = dir.join("staging/user-download.mkv");
        for (path, len) in [
            (&yt_part, 32 * 1024),
            (&rumble_part, 16 * 1024),
            (&staged, 24 * 1024),
        ] {
            std::fs::create_dir_all(path.parent().expect("parent dir")).expect("dir");
            std::fs::write(path, vec![7u8; len]).expect("file");
        }
        let first = clear_work_dirs(dir, &[json!({"jobId": "j1", "status": "transferring"})]);
        assert_eq!(first, 0);
        assert!(
            yt_part.exists(),
            "active provider save protects youtube-work"
        );
        assert!(staged.exists(), "staging file preserved");
        let second = clear_work_dirs(dir, &[]);
        assert!(
            second >= 48 * 1024,
            "expected idle work dirs reclaimed, got {second}"
        );
        assert!(!yt_part.exists(), "idle youtube-work cleared");
        assert!(!rumble_part.exists(), "idle rumble-work cleared");
        assert!(staged.exists(), "staging file still preserved");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_storage_pins_to_config_dir_and_dedupes_legacy_dirs() {
        let node_dir = PathBuf::from("/usb/peer-seed");
        let stable_dir = PathBuf::from("/data/app/no_backup/cast");
        let prev_peer = PathBuf::from("/data/app/no_backup/cast/peer");

        let (config_dir, legacy) = resolve_external_storage(
            &ExternalStorageConfig {
                config_dir: Some(stable_dir.clone()),
                legacy_dirs: vec![
                    node_dir.clone(),
                    stable_dir.clone(),
                    prev_peer.clone(),
                    PathBuf::new(),
                ],
            },
            &node_dir,
        );
        assert_eq!(config_dir, stable_dir);
        assert_eq!(legacy, vec![node_dir.clone(), prev_peer]);

        // Without a configured stable dir, falls back to node storage.
        let (fallback_dir, fallback_legacy) =
            resolve_external_storage(&ExternalStorageConfig::default(), &node_dir);
        assert_eq!(fallback_dir, node_dir);
        assert!(fallback_legacy.is_empty());
    }

    #[tokio::test]
    async fn sync_external_storage_accumulates_legacy_dirs_before_start() {
        let api = LoopbackApi::new(0);
        let stable_dir = PathBuf::from("/data/app/no_backup/cast");
        let usb_dir = PathBuf::from("/usb/peer-seed");
        let tracker_dir = PathBuf::from("/data/app/trackers/channels-v2");

        assert!(
            !api.sync_external_storage(Some(stable_dir.clone()), vec![usb_dir.clone()])
                .await
                .expect("pre-start sync 1")
        );
        assert!(
            !api.sync_external_storage(
                Some(stable_dir.clone()),
                vec![usb_dir.clone(), tracker_dir.clone()]
            )
            .await
            .expect("pre-start sync 2")
        );
        let guard = api
            .external_storage
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (resolved_dir, legacy) = resolve_external_storage(&guard, &tracker_dir);
        assert_eq!(resolved_dir, stable_dir);
        assert_eq!(legacy, vec![tracker_dir, usb_dir]);
    }
}
