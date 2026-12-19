//! Port of the relay process, `bin/relay.js`: the node, its acquirer and mirror plugins and the HTTP
//! API (with the relay UI) on `0.0.0.0`, opened from `settings.json` and the environment.
//!
//! The API stays up for the whole process. The node, acquirer and plugins open from the current
//! settings and reopen in this process when a setting that shapes the node changes; live settings
//! apply in place. Opens, reopens and live changes run one at a time, and each runs to its end once
//! it has started, whatever happens to the request that asked for it. The plugins start after the
//! node answers, outside those steps: a reopen or a stop closes their host and waits for one file
//! of a folder import, not for the whole import.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};

use crate::acquire::{
    AcquireOptions, Acquirer, AddJob, HyperHttp, LocalJobFiles, OsRandom, SourceSpec, UbitPages,
};
use crate::app_settings::{js_string, js_truthy};
use crate::cast::adapters::NodePeer;
use crate::cast::traits::CastPeer;
use crate::cast::{CastController, ControllerOptions};
use crate::external::bridge::{
    CoreExternalAcquirer, CoreExternalNode, ExternalHttpOpen, LiveExternalSettings,
};
use crate::external::store::ExternalStore;
use crate::external::torrent::open_embedded_torrent_resolver;
use crate::external::{ExternalAcquirer, ExternalHost, ExternalNode, ExternalOptions};
use crate::http::{self, Api, ApiServer, BlobAddr, HttpError, Options};
use crate::mirror::{
    ArtFeed, ArtPictures, LocalMirrorFiles, MirrorConfig, MirrorHost, MirrorOptions,
    SoulseekSettings, YoutubeSettings,
};
use crate::node::Node;
use crate::node::core::{CoreNode, NodeStreams, create_node};
use crate::private_overlay::dht::DhtOptions;
use crate::private_overlay::peeroxide::open_dht;
use crate::private_overlay::{GuardOptions, PrivateGuard, create_private_guard, to_hex};
use crate::protocol::API_PORT;
use crate::providers::{soulseek, youtube};
use crate::replicate::{ReplicateConfig, Replicator};
use crate::settings::Settings;
use crate::traffic::TrafficGate;

#[cfg(test)]
mod reopen_tests;

type Shared<T> = Arc<Mutex<Option<T>>>;

/// What one open of the node owns; a reopen closes it and opens a new one.
struct Open {
    node: Arc<CoreNode>,
    acquirer: Acquirer<CoreNode>,
    /// `mirrorHost`: the plugin host, from the moment its plugins are registered.
    mirror: Arc<MirrorHost<CoreNode>>,
    /// `mirrorStarting`: true once the host's start runs have ended, or a close has ended them.
    started: tokio::sync::watch::Receiver<bool>,
    changes: tokio::task::JoinHandle<()>,
    account_sync: tokio::task::JoinHandle<()>,
    replication: Replication,
    /// The files global search may offer.
    media_check: Arc<crate::media_check::MediaCheck>,
    /// Background auto-mirror metadata task, aborted in `close_locked`.
    auto_mirror: AutoMirror,
}

/// The auto-mirror's task: one run at a time, and a trigger during a run asks for one more after
/// it (`autoMirror.trigger`).
#[derive(Default)]
struct AutoMirrorSlot {
    handle: Option<tokio::task::JoinHandle<()>>,
    running: bool,
    queued_resume: Option<bool>,
}

type AutoMirror = Arc<Mutex<AutoMirrorSlot>>;

/// `p2p-replicate` and the traffic gate whose `peersBusy` it waits on.
struct Replication {
    replicator: Replicator,
    /// `scheduleReplicate`: catalog changes ask for a pass, 2 s later and one at a time.
    kick: Arc<tokio::sync::Notify>,
    kicker: tokio::task::JoinHandle<()>,
}

const RUNNING: u8 = 0;
const STOPPING: u8 = 1;
const STOPPED: u8 = 2;
/// `Promise.race([lifecycle, 2 s])` in `shutdown()`: how long a stop waits for the lifecycle step
/// in flight to end by itself before it closes the node under it.
const STEP_GRACE: Duration = Duration::from_secs(2);

struct Inner {
    env: HashMap<String, String>,
    storage: PathBuf,
    settings: Arc<tokio::sync::Mutex<Settings>>,
    api: Arc<Api<CoreNode>>,
    servers: Mutex<Vec<ApiServer>>,
    /// The serial lifecycle: `Some` while a node is open.
    open: tokio::sync::Mutex<Option<Open>>,
    acquirer: Shared<Acquirer<CoreNode>>,
    /// `state.mirror`: the plugin host once it has started; the API reaches the plugins through it.
    mirror: Shared<Arc<MirrorHost<CoreNode>>>,
    /// `mirrorHost`: the same host from the moment it exists, so that a shutdown can close it
    /// while it starts.
    host: Shared<Arc<MirrorHost<CoreNode>>>,
    /// `state.cast`: the cast stack, open with the node (`null` between opens).
    cast: Shared<Arc<CastController>>,
    /// `lanHost()` as the cast stack reads it: the setting, else the detected LAN address.
    cast_host: Arc<Mutex<Option<String>>>,
    /// `state.extraStatus`'s LAN endpoint and private-routing flag, refreshed on each open.
    extra: Arc<Mutex<Value>>,
    /// `autoMirror.status()`: `{ key, state: "ok" | "paused" | "lost", error }` once an auto-mirror
    /// run has looked at the relay's own metadata channel, else null.
    meta_channel: Arc<Mutex<Value>>,
    /// The running auto-mirror run's stop flag: an unfollow of the own channel sets it before it
    /// reports paused, so the scan starts no more outside requests.
    mirror_stop: Arc<Mutex<Arc<AtomicBool>>>,
    /// `privateGuard`: the forwarder for other peers' private routing, with the settings it runs.
    guard: Arc<Mutex<Option<(String, PrivateGuard)>>>,
    p2p_only_metadata: Arc<AtomicBool>,
    external: Arc<ExternalHost>,
    external_settings: Arc<LiveExternalSettings>,
    backfilled_sources_account: Mutex<Option<String>>,
    retry_pending: AtomicBool,
    shutdown_state: AtomicU8,
}

/// The relay process. Cloning shares it.
#[derive(Clone)]
pub struct Relay(Arc<Inner>);

impl Relay {
    /// Create the storage folder, read the settings and start the API; [`Relay::start`] opens the node.
    pub async fn listen(env: HashMap<String, String>) -> Result<Self, String> {
        if guard_mode(&env) {
            return Err(
                "PEARTUBE_PRIVATE_RELAY runs a standalone guard forwarder, not a content relay; call relay::guard_only"
                    .into(),
            );
        }
        let storage = PathBuf::from(
            env.get("PEARTUBE_STORAGE")
                .map_or("./peartube-data", String::as_str),
        );
        create_private_dir(&storage).map_err(|e| format!("storage {}: {e}", storage.display()))?;
        let settings = Settings::new(&storage, env.clone());
        let cinemeta = text(&settings.get("cinemetaUrl"));
        let channel = text(&settings.get("channel"));
        let p2p_only_metadata =
            Arc::new(AtomicBool::new(js_truthy(&settings.get("p2pOnlyMetadata"))));
        let settings = Arc::new(tokio::sync::Mutex::new(settings));
        let ubit_config = env
            .get("UBIT_CONFIG_DIR")
            .cloned()
            .unwrap_or_else(|| storage.join("ubit").display().to_string());
        let tls_ca = env
            .get("PEARTUBE_TLS_CA")
            .map(PathBuf::from)
            .unwrap_or_else(|| storage.join("ca.crt"));
        let tls_ca = std::fs::read(tls_ca).ok();
        let mut fallback_status =
            serde_json::to_value(crate::app::idle_status()).unwrap_or_else(|_| json!({}));
        fallback_status["tracker"] = json!(channel);
        let tls = read_tls(&env, &storage);
        let extra = Arc::new(Mutex::new(json!({ "lan": null, "privateRouting": false })));
        let meta_channel = Arc::new(Mutex::new(Value::Null));
        let mirror_stop = Arc::new(Mutex::new(Arc::new(AtomicBool::new(false))));
        let guard: Arc<Mutex<Option<(String, PrivateGuard)>>> = Arc::new(Mutex::new(None));
        let cast_host: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

        let allow_private_urls = matches!(
            env.get("PEARTUBE_ALLOW_PRIVATE_URLS").map(String::as_str),
            Some("1" | "true")
        );
        let private_routing = js_truthy(&settings.lock().await.get("privateRouting"));
        let initial_torrent_cfg = ExternalStore::open(&storage).get().torrent;
        let torrent_resolver =
            open_embedded_torrent_resolver(&storage, &initial_torrent_cfg, private_routing)
                .await
                .map_err(|e| format!("torrent engine: {e}"))?;
        let external_settings =
            LiveExternalSettings::new(p2p_only_metadata.clone(), cinemeta.clone());
        let relay = Arc::new_cyclic(|weak: &std::sync::Weak<Inner>| {
            let weak = weak.clone();
            let external = ExternalHost::open(ExternalOptions {
                storage: storage.clone(),
                node: {
                    let weak = weak.clone();
                    Arc::new(move || {
                        weak.upgrade()
                            .and_then(|inner| inner.api.node())
                            .map(|n| Arc::new(CoreExternalNode(n)) as Arc<dyn ExternalNode>)
                    })
                },
                acquirer: {
                    let weak = weak.clone();
                    Arc::new(move || {
                        weak.upgrade().and_then(|inner| {
                            inner
                                .acquirer
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone()
                                .map(|a| {
                                    Arc::new(CoreExternalAcquirer(a)) as Arc<dyn ExternalAcquirer>
                                })
                        })
                    })
                },
                settings: external_settings.clone(),
                native_torrent_resolver: Some(torrent_resolver),
                allow_private_urls,
                onchange: Some({
                    let weak = weak.clone();
                    Arc::new(move || {
                        if let Some(inner) = weak.upgrade() {
                            Relay(inner).notify("update");
                        }
                    })
                }),
            });
            let discover = crate::discover::DiscoverHost::open(
                &storage,
                allow_private_urls,
                {
                    let weak = weak.clone();
                    Arc::new(move || weak.upgrade().and_then(|inner| inner.api.node()))
                },
                {
                    let weak = weak.clone();
                    Arc::new(move || {
                        weak.upgrade().and_then(|inner| {
                            inner
                                .mirror
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone()
                        })
                    })
                },
            );
            let chromecast_direct: crate::cast::chromecast::DirectUrlResolver = {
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
                        let ct = crate::external::proxy::guess_content_type(&filename).to_owned();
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
            };
            let jobs_file = storage.join("jobs.json");
            let options = Options {
                api_token: env
                    .get("PEARTUBE_API_TOKEN")
                    .cloned()
                    .filter(|t| !t.is_empty()),
                fallback_status: Some(fallback_status),
                extra_status: Some({
                    let (extra, guard, meta_channel) =
                        (extra.clone(), guard.clone(), meta_channel.clone());
                    Arc::new(move |owner| {
                        let mut status = extra.lock().unwrap_or_else(|e| e.into_inner()).clone();
                        status["privateGuard"] = guard
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .as_ref()
                            .map_or(Value::Null, |(_, guard)| guard_status(guard));
                        status["metaChannel"] = meta_channel_view(
                            &meta_channel.lock().unwrap_or_else(|e| e.into_inner()),
                            owner,
                        );
                        status
                    })
                }),
                fallback_jobs: Some(Arc::new(move || {
                    let jobs: Vec<Value> = std::fs::read_to_string(&jobs_file)
                        .ok()
                        .and_then(|text| serde_json::from_str::<Vec<Value>>(&text).ok())
                        .unwrap_or_default();
                    Value::Array(jobs.iter().filter_map(crate::acquire::public_job).collect())
                })),
                settings: Some(settings.clone()),
                apply_settings: Some({
                    let weak = weak.clone();
                    Arc::new(move |changed: Vec<String>| {
                        let weak = weak.clone();
                        Box::pin(async move {
                            let inner = weak
                                .upgrade()
                                .ok_or_else(|| "The relay is shutting down".to_owned())?;
                            Relay(inner).apply_settings(changed).await
                        }) as BoxFuture<'static, _>
                    })
                }),
                restart: Some({
                    let weak = weak.clone();
                    Arc::new(move || {
                        let weak = weak.clone();
                        Box::pin(async move {
                            let inner = weak
                                .upgrade()
                                .ok_or_else(|| HttpError::new(503, "The relay is shutting down"))?;
                            Relay(inner)
                                .restart()
                                .await
                                .map_err(|e| HttpError::new(400, e))
                        }) as BoxFuture<'static, _>
                    })
                }),
                recover_mnemonic: Some({
                    let weak = weak.clone();
                    Arc::new(move |mnemonic: String, alias: String| {
                        let weak = weak.clone();
                        Box::pin(async move {
                            let inner = weak
                                .upgrade()
                                .ok_or_else(|| HttpError::new(503, "The relay is shutting down"))?;
                            Relay(inner).recover_mnemonic(mnemonic, alias).await
                        }) as BoxFuture<'static, _>
                    })
                }),
                identify: Some({
                    let options = crate::identify::IdentifyOptions {
                        cinemeta_url: cinemeta.clone(),
                        config_dir: ubit_config.clone(),
                        ubit: ubit_bin(&env),
                        allow_private: allow_private_urls,
                    };
                    Arc::new(move |link: String| {
                        let options = options.clone();
                        Box::pin(async move {
                            crate::identify::identify(&link, &options)
                                .await
                                .map(|found| serde_json::to_value(found).unwrap_or(Value::Null))
                                .map_err(|e| {
                                    HttpError::new(e.status().unwrap_or(500), e.to_string())
                                })
                        }) as BoxFuture<'static, _>
                    })
                }),
                on_sources_changed: Some({
                    let weak = weak.clone();
                    Arc::new(move |list| {
                        if let Some(inner) = weak.upgrade() {
                            Relay(inner).save_sources(list);
                        }
                    })
                }),
                p2p_only_metadata: Some({
                    let flag = p2p_only_metadata.clone();
                    Arc::new(move || flag.load(Ordering::Acquire))
                }),
                on_meta_sources_changed: Some({
                    let storage = storage.clone();
                    let settings = settings.clone();
                    let meta_channel = meta_channel.clone();
                    let mirror_stop = mirror_stop.clone();
                    let weak = weak.clone();
                    Arc::new(move |list, change| {
                        let storage = storage.clone();
                        let settings = settings.clone();
                        let mirror_stop = mirror_stop.clone();
                        let meta_channel = meta_channel.clone();
                        let weak = weak.clone();
                        Box::pin(async move {
                            // Only an explicit unfollow of the relay's own channel pauses it, and
                            // only following it again resumes it, at once; any other change (a
                            // lost channel missing from the list) leaves it as it is. The saved key
                            // is never forgotten.
                            if let Some(key) = change.removed.as_deref().and_then(meta_key_of) {
                                let mut status =
                                    meta_channel.lock().unwrap_or_else(|e| e.into_inner());
                                if status["key"] == key {
                                    mirror_stop
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .store(true, Ordering::Release);
                                    *status = json!({ "key": key, "state": "paused", "error": "Pause not saved; retry unfollow" });
                                }
                            }
                            if let Some(mut saved) =
                                crate::node::meta_helpers::load_meta_channel(&storage)
                                    .map_err(|error| HttpError::new(500, error))?
                            {
                                let names = |spec: &Option<String>| {
                                    spec.as_deref().and_then(meta_key_of).as_ref()
                                        == Some(&saved.key)
                                };
                                let followed = if names(&change.added)
                                    && list.iter().any(|source| source.key == saved.key)
                                {
                                    Some(true)
                                } else if names(&change.removed) {
                                    Some(false)
                                } else {
                                    None
                                };
                                if let Some(followed) = followed {
                                    let mut status =
                                        meta_channel.lock().unwrap_or_else(|e| e.into_inner());
                                    if !followed {
                                        mirror_stop
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .store(true, Ordering::Release);
                                    }
                                    let resume =
                                        followed && (saved.paused || status["state"] == "paused");
                                    if !followed {
                                        *status = json!({ "key": saved.key, "state": "paused", "error": "" });
                                    }
                                    if saved.paused == followed {
                                        saved.paused = !followed;
                                        if let Err(error) =
                                            crate::node::meta_helpers::save_meta_channel(
                                                &storage, &saved,
                                            )
                                        {
                                            if !followed {
                                                status["error"] = json!(format!(
                                                    "Pause not saved; retry unfollow: {error}"
                                                ));
                                            }
                                            return Err(http::HttpError::new(500, error));
                                        }
                                    }
                                    if resume {
                                        *status = Value::Null;
                                    }
                                    if let Some(inner) = resume.then(|| weak.upgrade()).flatten() {
                                        // Its own task: the open lock may be held by the caller.
                                        tokio::spawn(Relay(inner).retrigger_auto_mirror());
                                    }
                                }
                            }
                            let keys: Vec<String> = list.into_iter().map(|s| s.key).collect();
                            let _ = settings
                                .lock()
                                .await
                                .update(&json!({ "metaSources": keys }));
                            Ok(())
                        })
                    })
                }),
                on_meta_source_removed: None,
                introdb: None,
                poster: Some(http::cinemeta_lookup_with(
                    &cinemeta,
                    http::Art::Poster,
                    allow_private_urls,
                )),
                backdrop: Some(http::cinemeta_lookup_with(
                    &cinemeta,
                    http::Art::Backdrop,
                    allow_private_urls,
                )),
                logo: Some(http::cinemeta_lookup_with(
                    &cinemeta,
                    http::Art::Logo,
                    allow_private_urls,
                )),
                // Set when the node opens: its blob server binds loopback on a fresh port.
                blob: None,
                tls_ca: tls_ca.map(Into::into),
                web_dir: Some(web_dir(&env)),
                acquirer: Some(Arc::new(AcquirerBridge(weak.clone()))),
                mirror: Some(Arc::new(MirrorBridge(weak.clone()))),
                cast: None,
                chromecast: Some(Arc::new(
                    crate::cast::chromecast::ChromecastManager::with_direct_resolver(
                        chromecast_direct,
                    ),
                )),
                discover: Some(discover),
                external: Some(external.clone()),
            };
            Inner {
                env: env.clone(),
                storage: storage.clone(),
                settings: settings.clone(),
                api: Arc::new(Api::new(options)),
                servers: Mutex::new(Vec::new()),
                open: tokio::sync::Mutex::new(None),
                acquirer: Arc::new(Mutex::new(None)),
                mirror: Arc::new(Mutex::new(None)),
                host: Arc::new(Mutex::new(None)),
                cast: Arc::new(Mutex::new(None)),
                cast_host: cast_host.clone(),
                extra: extra.clone(),
                meta_channel: meta_channel.clone(),
                mirror_stop,
                guard: guard.clone(),
                p2p_only_metadata: p2p_only_metadata.clone(),
                external,
                external_settings,
                backfilled_sources_account: Mutex::new(None),
                retry_pending: AtomicBool::new(false),
                shutdown_state: AtomicU8::new(RUNNING),
            }
        });
        let relay = Relay(relay);

        let host: Ipv4Addr = env
            .get("PEARTUBE_API_HOST")
            .map_or("0.0.0.0", String::as_str)
            .parse()
            .map_err(|_| "PEARTUBE_API_HOST must be an IPv4 address".to_owned())?;
        let api_port = port(&env, "PEARTUBE_API_PORT", API_PORT);
        let server = relay
            .0
            .api
            .clone()
            .serve(SocketAddr::from((host, api_port)))
            .await
            .map_err(|e| format!("API port {api_port}: {e}"))?;
        relay.0.servers.lock().unwrap().push(server);
        let https_port = port(&env, "PEARTUBE_HTTPS_PORT", 8443);
        if let (Some(acceptor), true) = (tls, https_port > 0) {
            let server = relay
                .0
                .api
                .clone()
                .serve_with(SocketAddr::from((host, https_port)), move |stream| {
                    let acceptor = acceptor.clone();
                    async move { acceptor.accept(stream).await.ok() }
                })
                .await
                .map_err(|e| format!("HTTPS port {https_port}: {e}"))?;
            relay.0.servers.lock().unwrap().push(server);
        }
        Ok(relay)
    }

    /// The first open; the process logs `relay ready` once it returns.
    pub async fn start(&self) -> Result<Value, String> {
        let relay = self.clone();
        run_to_end(async move {
            let started = {
                let mut open = relay.turn().await?;
                relay.open_locked(&mut open).await?;
                open.as_ref().map(|open| open.started.clone())
            };
            // `await mirrorStarting`, outside the serial lifecycle: the relay is ready once its
            // plugins have started, and a restart or a stop can end the start runs before that.
            if let Some(started) = started {
                wait_started(started).await;
            }
            // `serial(applyGuard)`: a step asked for after a shutdown refuses at once, and its
            // refusal is a guard failure the owner sees, like any other. A step admitted before
            // the signal runs to its end and reports what it finds.
            if let Err(error) = relay.start_guard().await {
                log("private guard failed to start", json!({ "error": error }));
            }
            Ok(relay.status().await.unwrap_or(Value::Null))
        })
        .await
    }

    /// Where the API listens: HTTP first, then HTTPS when a certificate is configured.
    pub fn addresses(&self) -> Vec<SocketAddr> {
        self.0
            .servers
            .lock()
            .unwrap()
            .iter()
            .map(ApiServer::addr)
            .collect()
    }

    /// The status the heartbeat logs, `None` between opens.
    pub async fn status(&self) -> Option<Value> {
        let node = self.0.api.node()?;
        Some(serde_json::to_value(node.status().await).unwrap_or(Value::Null))
    }

    /// SIGTERM: stop the API, close what is open and return.
    pub async fn shutdown(&self) {
        if self.0.shutdown_state.fetch_max(STOPPING, Ordering::SeqCst) != RUNNING {
            return;
        }
        let servers: Vec<ApiServer> = std::mem::take(&mut *self.0.servers.lock().unwrap());
        for server in servers {
            server.close().await;
        }
        // The plugins stop first, without a wait for the step in flight: a step that waits for the
        // start runs (a live setting for the plugins) then ends with them, between files.
        let host = self.0.host.lock().unwrap().clone();
        if let Some(host) = &host {
            // End a startup import between files before waiting for the step that uses it.
            host.close().await;
        }
        // A step in flight gets `STEP_GRACE` to end by itself. One that still waits, such as a
        // directory publication waiting for a grant that never comes (app #871), ends with the
        // close begun here, and then hands over the turn.
        let mut open = match tokio::time::timeout(STEP_GRACE, self.0.open.lock()).await {
            Ok(open) => open,
            Err(_) => {
                if let Some(node) = self.0.api.node() {
                    node.begin_close();
                }
                self.0.open.lock().await
            }
        };
        self.close_locked(&mut open, host.as_ref()).await;
        self.stop_guard().await;
        self.0.external.shutdown().await;
        // Still holding the node lock: nothing that arrives behind this stop may reopen storage.
        self.0.shutdown_state.store(STOPPED, Ordering::SeqCst);
    }

    /// `serial(applyGuard)` once the plugins start: the guard opens when the settings want one.
    /// A step asked for after a shutdown has begun refuses at once; a step admitted before the
    /// signal runs to its end and reports the error it then finds, whatever a shutdown does
    /// meanwhile.
    async fn start_guard(&self) -> Result<(), String> {
        let _turn = self.turn().await?;
        self.apply_guard().await
    }

    /// `applyGuard()`: the guard runs on its own HyperDHT and port with a fresh key each
    /// start, and opens no Corestore. JS runs it as a child process; here it is in-process.
    async fn apply_guard(&self) -> Result<(), String> {
        let port = self.cfg("privateGuardPort").await.as_u64().unwrap_or(0) as u16;
        let bootstrap = strings(&self.cfg("bootstrap").await);
        let want = js_truthy(&self.cfg("privateGuard").await)
            .then(|| json!([port, bootstrap]).to_string());
        let running = self
            .0
            .guard
            .lock()
            .unwrap()
            .as_ref()
            .map(|(config, _)| config.clone());
        if want == running {
            return Ok(());
        }
        self.stop_guard().await;
        let Some(want) = want else { return Ok(()) };
        if port != 0 && self.cfg("dhtPort").await.as_u64() == Some(u64::from(port)) {
            return Err("privateGuardPort: use a different port from the peer port".into());
        }
        let host = self.0.env.get("PEARTUBE_PRIVATE_HOST").cloned();
        // No `bootstrap` setting means the public DHT, as for the node.
        let bootstrap = crate::node::network::resolve_bootstrap(bootstrap);
        let dht = open_dht(DhtOptions {
            host: host.clone(),
            port,
            bootstrap: bootstrap.clone(),
        })
        .await
        .map_err(|e| format!("privateGuard: {e}"))?;
        let guard = create_private_guard(
            dht,
            GuardOptions {
                host,
                port,
                bootstrap,
                ..GuardOptions::default()
            },
        )
        .await
        .map_err(|e| format!("privateGuard: {e}"))?;
        log("private-guard ready", guard_status(&guard));
        *self.0.guard.lock().unwrap() = Some((want, guard));
        self.notify("update");
        Ok(())
    }

    async fn stop_guard(&self) {
        let running = self
            .0
            .guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some((_, guard)) = running {
            let _ = guard.close().await;
        }
    }

    fn notify(&self, event: &str) {
        for server in self.0.servers.lock().unwrap().iter() {
            server.notify(event);
        }
    }

    async fn cfg(&self, key: &str) -> Value {
        self.0.settings.lock().await.get(key)
    }

    /// The check `serial` makes when a step is asked for: after a shutdown has begun, no step
    /// starts any more work.
    fn running(&self) -> Result<(), String> {
        if self.0.shutdown_state.load(Ordering::SeqCst) == RUNNING {
            Ok(())
        } else {
            Err("The relay is shutting down".into())
        }
    }

    /// `serial(fn)`: the lifecycle steps run one at a time, in the order they were asked for. A
    /// step that is asked for after a shutdown has begun refuses at once; a step that was asked
    /// for before it runs when its turn comes.
    async fn turn(&self) -> Result<tokio::sync::MutexGuard<'_, Option<Open>>, String> {
        self.running()?;
        let open = self.0.open.lock().await;
        // A task can be preempted between admission and joining the queue. An admitted task
        // ahead of the final stop still runs; one behind it cannot reopen a closed relay.
        if self.0.shutdown_state.load(Ordering::SeqCst) == STOPPED {
            return Err("The relay is shutting down".into());
        }
        Ok(open)
    }

    async fn open_locked(&self, open: &mut Option<Open>) -> Result<(), String> {
        let snapshot = self.0.settings.lock().await.snapshot();
        // The snapshot holds each value JSON-encoded, the form `markApplied` compares.
        let cfg = |key: &str| {
            snapshot
                .get(key)
                .and_then(Value::as_str)
                .and_then(|encoded| serde_json::from_str(encoded).ok())
                .unwrap_or(Value::Null)
        };
        let list = |key: &str| match cfg(key) {
            Value::Array(items) if !items.is_empty() => Value::Array(items),
            _ => Value::Null,
        };
        let p2p_only_meta = js_truthy(&cfg("p2pOnlyMetadata"));
        self.0
            .p2p_only_metadata
            .store(p2p_only_meta, Ordering::Release);
        let vault_key = crate::vault::read_relay_env_vmk(&self.0.env).map_err(|e| e.to_string())?;
        let mut options = json!({
            "storage": self.0.storage.display().to_string(),
            "keyPair": relay_key_pair_seed(&self.0.storage)?,
            "tracker": non_empty(text(&cfg("channel"))),
            "vaultKey": non_empty(vault_key),
            "sources": self.saved_sources(),
            "allowedPeers": list("allowedPeers"),
            // The blob server stays on loopback; clients stream through /v1/blob on the API port.
            "privateRouting": js_truthy(&cfg("privateRouting")),
            "shareMagnetIndex": self.0.external.capabilities().p2p_magnet_index
                && !js_truthy(&cfg("privateRouting")),
            "relayThrough": list("relayThrough"),
            "metaSources": node_meta_sources(&self.0.storage, strings(&cfg("metaSources")))?,
            "p2pOnlyMetadata": p2p_only_meta,
            "seedFullMetadata": js_truthy(&cfg("seedFullMetadata")),
            // A relay's job: announce the complete copies it caches, not only what it published.
            "announceCache": true,
        });
        if let Value::Array(bootstrap) = list("bootstrap") {
            options["bootstrap"] = Value::Array(bootstrap);
        }
        if let Some(port) = cfg("dhtPort").as_u64().filter(|port| *port > 0) {
            options["dhtPort"] = json!(port);
        }
        // `createCastController({ storage, getNode, getLanHost, onchange })`: the sender side of a
        // cast. It opens with the node and browses the LAN for receivers.
        let lan_host = self.lan_host(&cfg("lanHost")).map(|host| host.to_string());
        let cast = {
            let cast = Arc::downgrade(&self.0);
            let host = Arc::downgrade(&self.0);
            let change = Arc::downgrade(&self.0);
            CastController::start(ControllerOptions {
                storage: self.0.storage.clone(),
                get_node: Arc::new(move || {
                    let node = cast.upgrade()?.api.node()?;
                    Some(Arc::new(NodePeer::new(node)) as Arc<dyn CastPeer>)
                }),
                get_lan_host: Arc::new(move || host.upgrade()?.cast_host.lock().unwrap().clone()),
                mdns: true,
                on_change: Some(Arc::new(move || {
                    if let Some(inner) = change.upgrade() {
                        Relay(inner).notify("cast");
                    }
                })),
            })
            .await
            .map_err(|error| error.message)?
        };
        let node = create_node(options).await.map_err(|e| e.to_string())?;
        // Recover before publishing this node. Live settings and follows must
        // never queue another open behind a DELETE that has not yet saved its pause.
        if let Some(saved) = crate::node::meta_helpers::load_meta_channel(&self.0.storage)?
            && !saved.paused
            && let Err(error) = node.meta().add_source(&saved.key, None).await
        {
            let error = lost_meta_channel_error(&self.0.storage, &saved.key, &error);
            *self
                .0
                .meta_channel
                .lock()
                .unwrap_or_else(|e| e.into_inner()) =
                json!({ "key": saved.key, "state": "lost", "error": error });
            log(
                "meta-channel lost",
                json!({ "key": saved.key, "error": error }),
            );
        }
        self.0.settings.lock().await.mark_applied(&snapshot);
        let blob = *node.blob_server();
        self.0
            .api
            .set_blob(Some(BlobAddr::new(blob.ip().to_string(), blob.port())));

        if js_truthy(&cfg("lan"))
            && let Some(host) = self.lan_host(&cfg("lanHost"))
        {
            match crate::lan::LanDiscovery::open(host, node.net().key_pair().clone()).await {
                Ok(lan) => {
                    if let Err(error) = node.net().set_lan(Some(lan)).await {
                        log(
                            "LAN discovery failed",
                            json!({ "error": error.to_string() }),
                        );
                    }
                }
                Err(error) => log(
                    "LAN discovery failed",
                    json!({ "error": error.to_string() }),
                ),
            }
        }

        // A relay started without a channel founds its own, keyed by its writer; saved sources
        // would otherwise replace it as the primary catalog on the next start.
        let status = node.status().await;
        if text(&cfg("channel")).is_empty() {
            let mut settings = self.0.settings.lock().await;
            if status.tracker == status.writer {
                let _ = settings.remember("channel", &json!(status.writer));
            } else {
                let _ = settings.update(&json!({ "channel": status.writer }));
            }
        }
        *self.0.extra.lock().unwrap() = json!({
            "lan": lan_status(&node).await,
            "privateRouting": node.private_routing(),
        });
        self.0.api.set_node(node.clone());
        let sources = node.list_sources().await;
        if self.running().is_ok()
            && let Err(error) = self.sync_directory(&node, &sources).await
        {
            log("directory sync failed", json!({ "error": error }));
        }
        // Shutdown may have interrupted publication before an Open exists for close_locked.
        // Release the resources already opened without starting plugins on a closing node.
        if self.running().is_err() {
            self.0.api.clear_node();
            self.0.api.set_blob(None);
            cast.close().await;
            node.close().await.map_err(|error| error.to_string())?;
            return Ok(());
        }

        *self.0.cast_host.lock().unwrap() = lan_host.clone();
        cast.set_lan_host(lan_host).await;
        let cast = Arc::new(cast);
        *self.0.cast.lock().unwrap() = Some(cast.clone());
        self.0.api.set_cast(Some(Arc::new(CastRoutes(cast))));

        let relay = self.clone();
        let acquirer = Acquirer::new(
            node.clone(),
            Arc::new(LocalJobFiles::new(self.0.storage.join("jobs.json"))),
            Arc::new(UbitPages {
                ubit: ubit_bin(&self.0.env),
            }),
            Arc::new(ExternalHttpOpen::new(
                Arc::downgrade(&self.0.external),
                HyperHttp {
                    allow_private_urls: matches!(
                        self.0
                            .env
                            .get("PEARTUBE_ALLOW_PRIVATE_URLS")
                            .map(String::as_str),
                        Some("1" | "true")
                    ),
                },
            )),
            Arc::new(NodeStreams),
            Arc::new(OsRandom),
            AcquireOptions {
                concurrency: cfg("acquireConcurrency").as_u64().unwrap_or(4).max(1) as usize,
                default_channel: js_truthy(&cfg("publishChannel")),
                ubit_config_dir: Some(self.ubit_config()),
                on_done: Some(Arc::new(move |_, _| relay.notify("update"))),
                ..AcquireOptions::default()
            },
        );
        *self.0.acquirer.lock().unwrap() = Some(acquirer.clone());

        let notify = {
            let relay = self.clone();
            Arc::new(move || relay.notify("update")) as Arc<dyn Fn() + Send + Sync>
        };
        // `hiverelayOpt()`: the HiveRelay seeder's relays, key and discovery, and whether it runs.
        let hiverelay = crate::hiverelay::seeder::HiverelayConfig {
            relays: strings(&cfg("hiverelays")),
            api_key: non_empty(text(&cfg("hiverelayApiKey"))),
            discover: js_truthy(&cfg("hiverelayDiscover"))
                || matches!(
                    self.0.env.get("PEARTUBE_HIVERELAY").map(String::as_str),
                    Some("1" | "true")
                ),
            replicas: cfg("hiverelayReplicas").as_u64().unwrap_or(3).clamp(1, 32),
            ttl_days: 30,
            include_cached: js_truthy(&cfg("replicate")),
        };
        let hiverelay_enabled = !hiverelay.relays.is_empty() || hiverelay.discover;
        // One gate for the relay's bulk work: `p2p-replicate` and the HiveRelay seeder.
        let (traffic, detach_traffic) =
            node.traffic_gate(cfg("hiverelayUploadMbps").as_f64().unwrap_or(0.0).max(0.0));
        let seeder = crate::hiverelay::seeder::plugin(
            node.clone(),
            traffic.clone(),
            hiverelay,
            Some(notify.clone()),
        );
        // `media-check`: the files global search may offer (src/search.js).
        let global_search = js_truthy(&cfg("globalSearch"));
        let media_check = crate::media_check::MediaCheck::new(
            node.clone(),
            traffic.clone(),
            self.0.storage.clone(),
            global_search,
        );
        let allow_private_urls = matches!(
            self.0
                .env
                .get("PEARTUBE_ALLOW_PRIVATE_URLS")
                .map(String::as_str),
            Some("1" | "true")
        );
        let mirror = Arc::new(MirrorHost::open(
            node.clone(),
            Some(acquirer.clone()),
            Arc::new(LocalMirrorFiles),
            Arc::new(NodeStreams),
            Arc::new(NodeStreams),
            Arc::new(ArtFeed { allow_private_urls }),
            vec![seeder, media_check.clone()],
            MirrorOptions {
                storage: self.0.storage.display().to_string(),
                mirror_channel: js_truthy(&cfg("publishChannel")),
                rechunk: js_truthy(&cfg("rechunk")),
                watch_dir: self
                    .0
                    .env
                    .get("PEARTUBE_WATCH_DIR")
                    .cloned()
                    .and_then(non_empty),
                feeds: strings(&cfg("feeds")),
                soulseek: SoulseekSettings {
                    user: text(&cfg("slskUser")),
                    pass: text(&cfg("slskPass")),
                    server: text(&cfg("slskServer")),
                    listen_port: cfg("slskListenPort")
                        .as_u64()
                        .and_then(|port| u16::try_from(port).ok())
                        .unwrap_or(soulseek::DEFAULT_LISTEN_PORT),
                    share: js_truthy(&cfg("slskShare")),
                    share_max_files: cfg("slskShareMaxFiles")
                        .as_u64()
                        .and_then(|files| u32::try_from(files).ok())
                        .unwrap_or(soulseek::DEFAULT_SHARE_MAX_FILES),
                    durable: true,
                    backend: soulseek::client::network(),
                    ..SoulseekSettings::default()
                },
                youtube: YoutubeSettings {
                    backend: Some(Arc::new(youtube::Ubit {
                        config_dir: self.ubit_config(),
                        ubit: ubit_bin(&self.0.env),
                    })),
                    fetch: Arc::new(ArtPictures { allow_private_urls }),
                    ..YoutubeSettings::default()
                },
                plugins_dir: None,
                start_runs: if hiverelay_enabled {
                    vec!["hiverelay-seed".to_owned()]
                } else {
                    Vec::new()
                },
                stop_traffic: Some(Box::new({
                    let gate = traffic.clone();
                    move || {
                        detach_traffic();
                        gate.stop();
                    }
                })),
                onchange: Some(notify.clone()),
                ..MirrorOptions::default()
            },
        ));
        // `onstarting`: from here on a stop can close the host, also while it starts.
        *self.0.host.lock().unwrap() = Some(mirror.clone());
        node.serve_search(search_serve(&media_check, global_search));
        let (done, started) = tokio::sync::watch::channel(false);
        let replication = self
            .start_replication(
                &node,
                &mirror,
                started.clone(),
                notify.clone(),
                traffic,
                hiverelay_enabled,
            )
            .await;
        // Plugins start after the node answers: the channel backfill and the folder import can
        // take a while on a large library.
        tokio::spawn({
            let (host, slot, notify) = (mirror.clone(), self.0.mirror.clone(), notify.clone());
            async move {
                host.startup().await;
                // `state.mirror = mirror`: the API reaches the plugins from here on.
                *slot.lock().unwrap() = Some(host.clone());
                if global_search && !host.is_closed() {
                    let host = host.clone();
                    tokio::spawn(async move {
                        let _ = host.run("media-check", json!({})).await;
                    });
                }
                let _ = done.send(true);
                notify();
            }
        });

        let mut changes = node.onchange();
        let kick = replication.kick.clone();
        let changes = tokio::spawn(async move {
            while changes.changed().await.is_ok() {
                notify();
                kick.notify_one();
            }
        });
        self.0.external.sync_from_account().await;
        self.0.external.apply_torrent_config().await;
        self.sync_sources_with_account(&node).await;
        let mut acc_rx = node.on_account_change();
        let ext_sync = self.0.external.clone();
        let relay_sync = self.clone();
        let node_sync = node.clone();
        let account_sync = tokio::spawn(async move {
            while acc_rx.changed().await.is_ok() {
                ext_sync.sync_from_account().await;
                relay_sync.sync_sources_with_account(&node_sync).await;
            }
        });
        let auto_mirror = AutoMirror::default();
        self.trigger_auto_mirror_metadata(&node, &auto_mirror, false)
            .await;
        *open = Some(Open {
            node,
            acquirer,
            mirror,
            started,
            changes,
            account_sync,
            replication,
            media_check,
            auto_mirror,
        });
        self.notify("update");
        Ok(())
    }

    async fn start_replication(
        &self,
        node: &Arc<CoreNode>,
        mirror: &Arc<MirrorHost<CoreNode>>,
        started: tokio::sync::watch::Receiver<bool>,
        onchange: Arc<dyn Fn() + Send + Sync>,
        traffic: TrafficGate,
        hiverelay: bool,
    ) -> Replication {
        let replicator = Replicator::new(
            node.clone(),
            self.0.storage.clone(),
            traffic,
            self.replicate_config().await,
            Some(onchange),
        );
        mirror.register(Arc::new(replicator.clone()));
        let kick = Arc::new(tokio::sync::Notify::new());
        let kicker = {
            let (mirror, kick, replicator) = (mirror.clone(), kick.clone(), replicator.clone());
            tokio::spawn(async move {
                // `scheduleReplicate` runs `state.mirror?.run(...)`: nothing while the plugins start.
                wait_started(started).await;
                loop {
                    kick.notified().await;
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    if replicator.enabled() {
                        let _ = mirror.run("p2p-replicate", json!({})).await;
                    }
                    // `scheduleReplicate`: catalog changes re-run the seeder too.
                    if hiverelay {
                        let _ = mirror.run("hiverelay-seed", json!({})).await;
                    }
                }
            })
        };
        kick.notify_one();
        Replication {
            replicator,
            kick,
            kicker,
        }
    }

    /// `mirrorConfig()`'s `replicate*` part.
    async fn replicate_config(&self) -> ReplicateConfig {
        ReplicateConfig::new(
            js_truthy(&self.cfg("replicate").await),
            &strings(&self.cfg("replicateSources").await),
            self.cfg("replicateFreeGb").await.as_f64().unwrap_or(0.0),
            self.cfg("replicateMbps").await.as_f64().unwrap_or(0.0),
        )
    }

    /// The node keeps serving until the plugins have stopped.
    async fn close_locked(
        &self,
        open: &mut Option<Open>,
        stopped_host: Option<&Arc<MirrorHost<CoreNode>>>,
    ) {
        let Some(Open {
            node,
            acquirer,
            mirror,
            started,
            changes,
            account_sync,
            replication,
            media_check: _,
            auto_mirror,
        }) = open.take()
        else {
            return;
        };
        {
            let mut slot = auto_mirror.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(handle) = slot.handle.take() {
                handle.abort();
            }
            slot.running = false;
        }
        if !stopped_host.is_some_and(|host| Arc::ptr_eq(host, &mirror)) {
            mirror.close().await;
        }
        // `await mirrorStarting`: the closed host starts nothing more, and a folder import in
        // flight ends between files.
        wait_started(started).await;
        // The cast stack closes before the node it drives, as `stop()` does.
        self.0.api.set_cast(None);
        let cast = self.0.cast.lock().unwrap().take();
        if let Some(cast) = cast {
            cast.close().await;
        }
        replication.kicker.abort();
        *self.0.mirror.lock().unwrap() = None;
        *self.0.host.lock().unwrap() = None;
        *self.0.acquirer.lock().unwrap() = None;
        acquirer.close();
        changes.abort();
        account_sync.abort();
        self.0.api.clear_node();
        self.0.api.set_blob(None);
        if let Err(error) = node.close().await {
            log("node close failed", json!({ "error": error.to_string() }));
        }
        self.notify("update");
    }

    async fn reopen(&self) -> Result<(), String> {
        let mut open = self.turn().await?;
        self.reopen_locked(&mut open).await
    }

    async fn reopen_locked(&self, open: &mut Option<Open>) -> Result<(), String> {
        self.close_locked(open, None).await;
        let result = self.open_locked(open).await;
        if let Err(error) = &result
            && self.running().is_ok()
        {
            log("restart failed", json!({ "error": error }));
            if !self.0.retry_pending.swap(true, Ordering::Relaxed) {
                let relay = self.clone();
                tokio::spawn(async move { relay.retry_open().await });
            }
        }
        self.notify("update");
        result
    }

    async fn retry_open(&self) {
        // Let the failed request return and give closing store users time to release their handles.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let mut open = self.0.open.lock().await;
        self.0.retry_pending.store(false, Ordering::Relaxed);
        if open.is_some() || self.running().is_err() {
            return;
        }
        if let Err(error) = self.open_locked(&mut open).await {
            log("restart recovery failed", json!({ "error": error }));
        } else if let Err(error) = self.apply_guard().await {
            log("private guard failed to start", json!({ "error": error }));
        }
    }

    /// `state.restart()`: reopens the node, then runs the guard step, which brings back a guard
    /// that is wanted and does not run. The client gets the reason when one of them fails.
    async fn restart(&self) -> Result<(), String> {
        let mut open = self.turn().await?;
        self.reopen_locked(&mut open).await?;
        self.apply_guard().await?;
        self.notify("update");
        Ok(())
    }

    /// `state.applySettings(changed)`: live settings apply in place; any other change reopens
    /// the node.
    async fn apply_settings(&self, changed: Vec<String>) -> Result<(), String> {
        let mut open = self.turn().await?;
        let live = {
            let settings = self.0.settings.lock().await;
            changed.iter().all(|key| settings.is_live(key))
        };
        let Some(current) = open.as_ref().filter(|_| live) else {
            self.reopen_locked(&mut open).await?;
            return self.apply_guard().await;
        };
        let (node, acquirer, mirror) = (
            current.node.clone(),
            current.acquirer.clone(),
            current.mirror.clone(),
        );
        let media_check = current.media_check.clone();
        let auto_mirror = current.auto_mirror.clone();
        let started = current.started.clone();
        let (replicator, kick) = (
            current.replication.replicator.clone(),
            current.replication.kick.clone(),
        );
        let has = |keys: &[&str]| changed.iter().any(|key| keys.contains(&key.as_str()));
        if has(&["allowedPeers"]) {
            let peers = strings(&self.cfg("allowedPeers").await);
            node.set_allowed_peers((!peers.is_empty()).then_some(peers))
                .await
                .map_err(|e| e.to_string())?;
        }
        if has(&["acquireConcurrency"]) {
            acquirer.set_concurrency(
                self.cfg("acquireConcurrency")
                    .await
                    .as_u64()
                    .unwrap_or(4)
                    .max(1) as usize,
            );
        }
        if has(&["cacheMaxGb"]) {
            node.set_cache_max_bytes(self.cfg("cacheMaxGb").await.as_f64().unwrap_or(0.0) * 1e9)
                .await;
        }
        if has(&["directory"]) {
            let sources = node.list_sources().await;
            self.sync_directory(&node, &sources).await?;
        }
        self.apply_meta_settings(&node, &changed, &auto_mirror)
            .await?;
        if has(&["cinemetaUrl"]) {
            self.0
                .external_settings
                .set_cinemeta_url(&text(&self.cfg("cinemetaUrl").await));
        }
        // `await mirrorStarting`: these changes go to the plugins, which must have started.
        let convert = has(&["rechunk"]) && js_truthy(&self.cfg("rechunk").await);
        if convert
            || has(&[
                "feeds",
                "replicate",
                "replicateSources",
                "replicateFreeGb",
                "replicateMbps",
                "globalSearch",
                "slskUser",
                "slskPass",
                "slskServer",
            ])
        {
            wait_started(started).await;
        }
        if convert {
            let mirror = mirror.clone();
            tokio::spawn(async move {
                let _ = mirror.run("blob-rechunk", Value::Null).await;
            });
        }
        if has(&["globalSearch"]) {
            let on = js_truthy(&self.cfg("globalSearch").await);
            if media_check.set_enabled(on) {
                let mirror = mirror.clone();
                tokio::spawn(async move {
                    let _ = mirror.run("media-check", json!({})).await;
                });
            }
            node.serve_search(search_serve(&media_check, on));
        }
        if has(&["feeds", "slskUser", "slskPass", "slskServer"]) {
            mirror.configure(MirrorConfig {
                feeds: Some(strings(&self.cfg("feeds").await)),
                slsk_user: Some(text(&self.cfg("slskUser").await)),
                slsk_pass: Some(text(&self.cfg("slskPass").await)),
                slsk_server: Some(text(&self.cfg("slskServer").await)),
            });
        }
        if has(&[
            "replicate",
            "replicateSources",
            "replicateFreeGb",
            "replicateMbps",
        ]) {
            // Turning it off stops the running pass at its next window check.
            replicator.configure(self.replicate_config().await);
            kick.notify_one();
        }
        if has(&["lan", "lanHost"]) {
            self.refresh_cast_lan().await;
            let lan = match js_truthy(&self.cfg("lan").await) {
                true => match self.lan_host(&self.cfg("lanHost").await) {
                    Some(host) => Some(
                        crate::lan::LanDiscovery::open(host, node.net().key_pair().clone())
                            .await
                            .map_err(|e| e.to_string())?
                            as Arc<dyn crate::node::network::LanBinding>,
                    ),
                    None => None,
                },
                false => None,
            };
            node.net().set_lan(lan).await.map_err(|e| e.to_string())?;
            self.0.extra.lock().unwrap()["lan"] = lan_status(&node).await;
        }
        self.apply_guard().await?;
        self.notify("update");
        Ok(())
    }

    async fn recover_mnemonic(&self, secret: String, alias: String) -> Result<Value, HttpError> {
        use zeroize::Zeroizing;
        let secret = Zeroizing::new(secret);
        let trimmed = Zeroizing::new(secret.trim().to_lowercase());
        let is_seed = crate::protocol::is_hex64(&trimmed);
        let claim_current = || async {
            let node = self
                .0
                .api
                .node()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            if is_seed {
                node.claim_with_seed(&trimmed, &alias).await
            } else {
                node.claim_with_mnemonic(&secret, &alias).await
            }
            .map_err(|error| HttpError::new(400, error.to_string()))
        };
        let claim = claim_current().await?;
        if claim.reopen_needed {
            // Finish reopening if the client leaves. The later claim may need a peer;
            // leave that wait with the request so it can release the identity lock.
            let patch = json!({ "channel": claim.channel });
            let relay = self.clone();
            http::finish_node_change(async move {
                relay
                    .0
                    .settings
                    .lock()
                    .await
                    .update(&patch)
                    .map_err(|error| error.to_string())?;
                relay.reopen().await
            })
            .await?
            .map_err(|error| HttpError::new(500, error))?;
            if claim_current().await?.reopen_needed {
                return Err(HttpError::new(
                    500,
                    "Reopened node did not adopt the channel",
                ));
            }
        }
        drop(trimmed);
        drop(secret);
        self.notify("update");
        self.0
            .api
            .node()
            .ok_or_else(|| HttpError::new(503, "Node still starting"))?
            .identity(false)
            .await
            .map(|id| serde_json::to_value(id).unwrap_or(Value::Null))
            .map_err(|e| HttpError::new(500, e.to_string()))
    }

    fn saved_sources(&self) -> Value {
        let mut list = read_relay_json(
            &self.0.storage.join("sources.json"),
            "sources.json",
            Vec::new,
            json_array,
        );
        if let Some(extra) = self.0.env.get("PEARTUBE_SOURCES") {
            list.extend(
                extra
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| json!(s)),
            );
        }
        Value::Array(list)
    }

    /// Reconciles followed channels bidirectionally with the private Account Sync Autobee:
    /// pulls remote followed channels, removes locally followed channels that were remotely
    /// unfollowed (tombstoned), and backfills existing local followed channels once per account.
    async fn sync_sources_with_account(&self, node: &Arc<CoreNode>) {
        let status = node.account_sync_status().await;
        if !status.open || status.blind_mirror {
            return;
        }
        let Ok(acc) = node.account_state().await else {
            return;
        };

        let mut remote_by_key: HashMap<String, (String, String)> = HashMap::new();
        for item in &acc.sources {
            let Some(key_raw) = item.get("key").and_then(Value::as_str) else {
                continue;
            };
            let key = key_raw.trim().to_ascii_lowercase();
            if !crate::protocol::is_hex64(&key) {
                continue;
            }
            let kind = item
                .get("kind")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("channel")
                .to_owned();
            let alias = item
                .get("alias")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_owned();
            remote_by_key.insert(key, (kind, alias));
        }

        let local_list = node.list_sources().await;
        let mut primary_key = String::new();
        let mut local_by_key: HashMap<String, crate::node::api::Source> = HashMap::new();
        for src in local_list {
            let key = src.key.trim().to_ascii_lowercase();
            if src.primary {
                primary_key = key;
            } else if crate::protocol::is_hex64(&key) {
                local_by_key.insert(key, src);
            }
        }

        let mut local_changed = false;
        for (key, (kind, alias)) in &remote_by_key {
            if key == &primary_key {
                continue;
            }
            let needs_add = match local_by_key.get(key) {
                None => true,
                Some(existing) => !alias.is_empty() && existing.alias != *alias,
            };
            if needs_add {
                let spec = crate::node::api::SourceSpec::Object(crate::node::api::SourceObject {
                    uri: None,
                    key: Some(key.clone()),
                    kind: Some(kind.clone()),
                    alias: (!alias.is_empty()).then(|| alias.clone()),
                });
                if node.add_source(spec, false).await.is_ok() {
                    local_changed = true;
                }
            }
        }

        for key in local_by_key.keys() {
            if !remote_by_key.contains_key(key)
                && acc.tombstones.contains_key(&format!("source:{key}"))
                && node.remove_source(key).await.is_ok_and(|res| res.removed)
            {
                local_changed = true;
            }
        }

        if status.writable && !status.account_key.is_empty() {
            let should_backfill = {
                let mut guard = self
                    .0
                    .backfilled_sources_account
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if guard.as_deref() == Some(status.account_key.as_str()) {
                    false
                } else {
                    *guard = Some(status.account_key.clone());
                    true
                }
            };
            if should_backfill {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as u64);
                for (key, src) in &local_by_key {
                    if remote_by_key.contains_key(key)
                        || acc.tombstones.contains_key(&format!("source:{key}"))
                    {
                        continue;
                    }
                    let kind = if src.kind.trim().is_empty() {
                        "channel"
                    } else {
                        src.kind.trim()
                    };
                    let _ = node
                        .account_put(
                            &format!("source:{key}"),
                            json!({
                                "key": key,
                                "kind": kind,
                                "alias": src.alias.trim(),
                                "addedAt": now_ms,
                            }),
                        )
                        .await;
                }
            }
        }

        if local_changed {
            let updated = node.list_sources().await;
            self.save_sources(updated);
            self.notify("update");
        }
    }

    /// `state.onSourcesChanged`: keep followed sources across restarts, then reconcile the directory.
    fn save_sources(&self, list: Vec<crate::node::api::Source>) {
        let keep = crate::app::followed_sources(&list);
        if let Err(error) = write_relay_json(&self.0.storage.join("sources.json"), &keep) {
            log("sources save failed", json!({ "error": error }));
        }
        let relay = self.clone();
        tokio::spawn(async move {
            if let Some(node) = relay.0.api.node()
                && let Err(error) = relay.sync_directory(&node, &list).await
            {
                log("directory sync failed", json!({ "error": error }));
            }
        });
    }

    /// The `directory` setting lists followed sources on this relay's channel; turning it off
    /// unlists exactly what it listed (`directory.json`), so hand-listed sources stay.
    async fn sync_directory(
        &self,
        node: &Arc<CoreNode>,
        list: &[crate::node::api::Source],
    ) -> Result<(), String> {
        let file = self.0.storage.join("directory.json");
        let mut auto: Option<Vec<String>> = read_relay_json(
            &file,
            "directory.json",
            || None,
            |bytes| {
                json_array(bytes).map(|list| {
                    Some(
                        list.into_iter()
                            .filter_map(|key| key.as_str().map(str::to_owned))
                            .collect(),
                    )
                })
            },
        );
        let save = |auto: &Vec<String>| write_relay_json(&file, auto);
        let published: Vec<String> = node
            .published_sources()
            .await
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|p| p.key)
            .collect();
        if !js_truthy(&self.cfg("directory").await) {
            let Some(mut listed) = auto else {
                save(&Vec::new())?;
                return Ok(());
            };
            while let Some(key) = listed.first().cloned() {
                if published.contains(&key) {
                    node.unpublish_source(&key)
                        .await
                        .map_err(|e| e.to_string())?;
                }
                listed.remove(0);
                save(&listed)?;
            }
            return Ok(());
        }
        // Before this file existed, a relay with the setting on listed every followed source itself.
        let listed = auto.get_or_insert_with(|| {
            list.iter()
                .filter(|s| !s.primary && published.contains(&s.key))
                .map(|s| s.key.clone())
                .collect()
        });
        save(listed)?;
        for source in list {
            if source.primary || published.contains(&source.key) {
                continue;
            }
            let title = if source.alias.is_empty() {
                source.key.chars().take(12).collect()
            } else {
                source.alias.clone()
            };
            node.publish_source(&source.key, &title)
                .await
                .map_err(|e| e.to_string())?;
            listed.push(source.key.clone());
            save(listed)?;
        }
        Ok(())
    }

    /// `state.cast.setLanHost(lanHost())`: the controller browses from the address LAN
    /// receivers answer on, and a local receiver advertises it.
    async fn refresh_cast_lan(&self) {
        let host = self
            .lan_host(&self.cfg("lanHost").await)
            .map(|host| host.to_string());
        *self.0.cast_host.lock().unwrap() = host.clone();
        let cast = self.0.cast.lock().unwrap().clone();
        if let Some(cast) = cast {
            cast.set_lan_host(host).await;
        }
    }

    fn lan_host(&self, setting: &Value) -> Option<Ipv4Addr> {
        if let Some(host) = non_empty(text(setting)) {
            return host.parse().ok();
        }
        detect_lan_host()
    }

    fn ubit_config(&self) -> String {
        self.0
            .env
            .get("UBIT_CONFIG_DIR")
            .cloned()
            .unwrap_or_else(|| self.0.storage.join("ubit").display().to_string())
    }

    async fn apply_meta_settings(
        &self,
        node: &Arc<CoreNode>,
        changed: &[String],
        auto_mirror: &AutoMirror,
    ) -> Result<(), String> {
        let has = |keys: &[&str]| changed.iter().any(|key| keys.contains(&key.as_str()));
        if has(&["metaSources"]) {
            let meta = node.meta();
            let want: std::collections::HashSet<String> =
                node_meta_sources(&self.0.storage, strings(&self.cfg("metaSources").await))?
                    .into_iter()
                    .collect();
            for src in meta.list_sources() {
                if !want.contains(&src.key) && !src.writable {
                    let _ = meta.remove_source(&src.key).await;
                }
            }
            for key in want {
                let _ = meta.add_source(&key, None).await;
            }
        }
        if has(&["p2pOnlyMetadata"]) {
            let p2p_only = js_truthy(&self.cfg("p2pOnlyMetadata").await);
            self.0.p2p_only_metadata.store(p2p_only, Ordering::Release);
            node.meta().set_p2p_only(p2p_only);
        }
        if has(&["seedFullMetadata"]) {
            let seed_full = js_truthy(&self.cfg("seedFullMetadata").await);
            node.meta().set_seed_full(seed_full);
        }
        if has(&["autoMirrorMetadata", "p2pOnlyMetadata"])
            && js_truthy(&self.cfg("autoMirrorMetadata").await)
        {
            self.trigger_auto_mirror_metadata(node, auto_mirror, false)
                .await;
        }
        Ok(())
    }

    /// Opens the relay's own metadata channel and, when the auto-mirror is on, mirrors into it.
    /// A trigger during a run runs once more after it.
    async fn trigger_auto_mirror_metadata(
        &self,
        node: &Arc<CoreNode>,
        slot: &AutoMirror,
        mut resume: bool,
    ) {
        if self.running().is_err() {
            return;
        }
        let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
        if guard.running {
            guard.queued_resume = Some(resume);
            return;
        }
        guard.running = true;
        let (relay, node, task_slot) = (self.clone(), node.clone(), slot.clone());
        guard.handle = Some(tokio::spawn(async move {
            loop {
                if let Err(error) = run_auto_mirror_metadata(&relay, &node, resume).await {
                    log("auto-mirror metadata failed", json!({ "error": error }));
                }
                let mut slot = task_slot.lock().unwrap_or_else(|e| e.into_inner());
                let Some(next) = slot
                    .queued_resume
                    .take()
                    .filter(|_| relay.running().is_ok())
                else {
                    slot.running = false;
                    break;
                };
                resume = next;
            }
        }));
    }

    /// Following the relay's own channel again: starts it and its mirroring on the open node.
    async fn retrigger_auto_mirror(self) {
        let current = self
            .0
            .open
            .lock()
            .await
            .as_ref()
            .map(|open| (open.node.clone(), open.auto_mirror.clone()));
        if let Some((node, slot)) = current {
            self.trigger_auto_mirror_metadata(&node, &slot, true).await;
        }
    }
}

/// `nodeMetaSources`: the followed metadata sources the node opens itself, every one but the
/// relay's own channel, which opens only through `run_auto_mirror_metadata`. A channel whose
/// corestore is gone is then reported as lost instead of stopping the open.
fn node_meta_sources(storage: &Path, mut keys: Vec<String>) -> Result<Vec<String>, String> {
    if let Some(own) = crate::node::meta_helpers::load_meta_channel(storage)? {
        keys.retain(|key| meta_key_of(key).as_ref() != Some(&own.key));
    }
    Ok(keys)
}

/// `metaKeyOf`: the key a metadata source spec names, as the node opens it (any case, a 64-hex key
/// or a `peartube://meta/` link), or `None` when the node would refuse it.
fn meta_key_of(spec: &str) -> Option<String> {
    crate::node::meta_helpers::parse_meta_spec(spec, None, None)
        .ok()
        .map(|parsed| parsed.key)
}

/// `autoMirror.status({ owner })`: the public sees the state and a fixed code; the key, the saved
/// file's path and the open error are the owner's.
fn meta_channel_view(status: &Value, owner: bool) -> Value {
    if owner || status.is_null() {
        return status.clone();
    }
    let state = status.get("state").cloned().unwrap_or(Value::Null);
    match state.as_str() {
        Some("lost") => json!({ "state": state, "code": "meta_channel_lost" }),
        Some("paused") => json!({ "state": state, "code": "meta_channel_paused" }),
        _ => json!({ "state": state }),
    }
}

async fn run_auto_mirror_metadata(
    relay: &Relay,
    node: &Arc<CoreNode>,
    resume: bool,
) -> Result<(), String> {
    let mirroring = js_truthy(&relay.cfg("autoMirrorMetadata").await)
        && !js_truthy(&relay.cfg("privateRouting").await)
        && !js_truthy(&relay.cfg("p2pOnlyMetadata").await);
    let cinemeta_url = text(&relay.cfg("cinemetaUrl").await);
    let allow_private = matches!(
        relay
            .0
            .env
            .get("PEARTUBE_ALLOW_PRIVATE_URLS")
            .map(String::as_str),
        Some("1" | "true")
    );
    let meta = node.meta().clone();
    let stop = Arc::new(AtomicBool::new(false));
    *relay
        .0
        .mirror_stop
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = stop.clone();
    // A channel is founded only on first setup, when none is saved; the operator asks for a new one
    // by deleting the saved record. A saved channel that is lost (its corestore gone) or paused is
    // reported in `status.metaChannel`, never replaced: subscribers follow its key.
    let set_status = |key: &str, state: &str, error: &str| {
        let mut status = relay
            .0
            .meta_channel
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !stop.load(Ordering::Acquire) {
            *status = json!({ "key": key, "state": state, "error": error });
        }
    };
    let meta_key = match crate::node::meta_helpers::load_meta_channel(&relay.0.storage)? {
        Some(saved)
            if {
                let status = relay
                    .0
                    .meta_channel
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                status["state"] == "paused" && status["key"] == saved.key
            } =>
        {
            return Ok(());
        }
        Some(saved) if saved.paused => {
            set_status(&saved.key, "paused", "");
            return Ok(());
        }
        Some(saved) => {
            let Some(source) = meta.list_sources().into_iter().find(|s| s.key == saved.key) else {
                return Ok(());
            };
            if !source.writable {
                let error =
                    lost_meta_channel_error(&relay.0.storage, &saved.key, "it opened read-only");
                set_status(&saved.key, "lost", &error);
                log(
                    "meta-channel lost",
                    json!({ "key": saved.key, "error": error }),
                );
                return Ok(());
            }
            saved.key
        }
        None if resume || !mirroring => return Ok(()),
        None => {
            let ch = meta.create_channel(Some("Local Relay")).await?;
            let persisted = crate::node::meta_helpers::PersistedMetaChannel {
                key: ch.key,
                alias: ch.alias,
                writer_key: ch.writer_key,
                paused: false,
            };
            crate::node::meta_helpers::save_meta_channel(&relay.0.storage, &persisted)?;
            persisted.key
        }
    };
    // Paused while it opened: the pause already reported it.
    if stop.load(Ordering::Acquire) {
        return Ok(());
    }
    set_status(&meta_key, "ok", "");
    if !mirroring
        || relay.running().is_err()
        || !relay
            .0
            .api
            .node()
            .is_some_and(|cur| Arc::ptr_eq(&cur, node))
    {
        return Ok(());
    }
    let mirror = crate::meta_mirror::MetaMirror::new(
        meta,
        &meta_key,
        crate::meta_mirror::MetaMirrorOptions {
            cinemeta_url: non_empty(cinemeta_url),
            allow_private,
            private_routing: node.private_routing(),
            stop: Some(stop.clone()),
            ..Default::default()
        },
    )?;
    let res = mirror.mirror_node_catalog(node.as_ref(), 25).await?;
    if res.mirrored > 0
        && !stop.load(Ordering::Acquire)
        && relay.running().is_ok()
        && relay
            .0
            .api
            .node()
            .is_some_and(|cur| Arc::ptr_eq(&cur, node))
    {
        let _ = mirror.rebuild_snapshot(Vec::new(), 0).await?;
    }
    Ok(())
}

/// `lostMetaChannelError`: why the saved own metadata channel cannot be used, and what the operator
/// can do about it.
fn lost_meta_channel_error(storage: &Path, key: &str, reason: &str) -> String {
    let file = storage.join("meta-channel.json");
    let file = file.display();
    format!(
        "The relay's metadata channel {key} is saved in {file} but is not writable here ({reason}). \
         Its signing key lives only in this relay's corestore, so subscribers still follow it. Restore the corestore \
         from a backup to keep it, or delete {file} to found a new channel (subscribers must then follow \
         the new key). Mirroring is stopped until then."
    )
}

/// Runs one lifecycle step on its own task and waits for it there. `bin/relay.js` gets this from
/// its promises: a step that has started runs to its end, even when what asked for it goes away.
/// The first open runs through it, so a signal while the node opens does not cut the open; the
/// API's routes get the same from `http::finish_node_change`. A step that is cut in the middle of
/// a close leaves a node that nothing closes.
async fn run_to_end<T: Send + 'static>(step: impl Future<Output = T> + Send + 'static) -> T {
    match tokio::spawn(step).await {
        Ok(output) => output,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        // Cancelled: the runtime is going away, and it drops this caller too.
        Err(_) => std::future::pending().await,
    }
}

/// `await mirrorStarting`: the plugin host's start runs have ended, or a close has ended them.
async fn wait_started(mut started: tokio::sync::watch::Receiver<bool>) {
    // A start that went away without a word has ended too.
    let _ = started.wait_for(|done| *done).await;
}

/// `lanAddress(os.networkInterfaces())`: Wi-Fi or Ethernet, never loopback.
fn detect_lan_host() -> Option<Ipv4Addr> {
    let interfaces = if_addrs::get_if_addrs().ok()?;
    let addresses: Vec<crate::lan::IfaceAddress<'_>> = interfaces
        .iter()
        .filter_map(|iface| match iface.ip() {
            std::net::IpAddr::V4(address) => Some(crate::lan::IfaceAddress {
                name: iface.name.as_str(),
                address: std::net::IpAddr::V4(address),
                internal: iface.is_loopback(),
            }),
            std::net::IpAddr::V6(_) => None,
        })
        .collect();
    crate::lan::lan_address(&addresses)
}

/// `status.privateGuard`: `{ publicKey, port, ...guard.stats() }`, as the JS relay reports it.
fn guard_status(guard: &PrivateGuard) -> Value {
    let stats = guard.stats();
    json!({
        "publicKey": to_hex(&guard.public_key()),
        "port": guard.address().map_or(0, |addr| addr.port()),
        "registeredRoutes": stats.registered_routes,
        "activeCircuits": stats.active_circuits,
        "rendezvousTopics": stats.rendezvous_topics,
        "putMutableCount": stats.put_mutable_count,
        "rvRegisterCount": stats.rv_register_count,
    })
}

/// `status.lan`: where LAN peers reach this relay, `{host, port}` as the JS relay reports it.
async fn lan_status(node: &CoreNode) -> Value {
    match node.lan_endpoint().await {
        Some(lan) => json!({ "host": lan.host, "port": lan.port }),
        None => Value::Null,
    }
}

/// `state.cast` on the API: the relay's cast controller answers every `/v1/cast/*` route while
/// the node (and so the controller) is open.
struct CastRoutes(Arc<CastController>);

impl http::CastBridge for CastRoutes {
    fn status(&self) -> Value {
        self.0.status()
    }

    fn pair_receiver<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { self.0.pair_receiver(params).await.map_err(cast_http) })
    }

    fn remove_receiver(&self, id: &str) -> Value {
        self.0.remove_receiver(id)
    }

    fn cast_play<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { self.0.cast_play(params).await.map_err(cast_http) })
    }

    fn cast_control<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move { self.0.cast_control(params).await.map_err(cast_http) })
    }

    fn cast_stop<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            // `castStop({ stopPlayback = true } = {})`
            let stop = params.get("stopPlayback").map(js_truthy).unwrap_or(true);
            self.0.cast_stop(stop).await.map_err(cast_http)
        })
    }
}

/// A cast failure with the status the app's handler answers with; a channel error is a 400.
fn cast_http(error: crate::cast::CastError) -> HttpError {
    HttpError::new(
        if error.status == 0 { 400 } else { error.status },
        error.message,
    )
}

/// `state.acquirer` behind the API; 404 while the node reopens, as on a read-only peer.
struct AcquirerBridge(std::sync::Weak<Inner>);

impl AcquirerBridge {
    fn current(&self) -> Option<Acquirer<CoreNode>> {
        self.0.upgrade()?.acquirer.lock().unwrap().clone()
    }
}

impl http::Acquirer for AcquirerBridge {
    fn add<'a>(&'a self, request: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            let acquirer = self
                .current()
                .ok_or_else(|| HttpError::new(404, "Acquire unavailable on read-only peer"))?;
            acquirer
                .add(add_job(&request))
                .map_err(|e| HttpError::new(500, e.to_string()))
        })
    }

    fn list(&self) -> Value {
        Value::Array(self.current().map(|a| a.list()).unwrap_or_default())
    }

    fn get(&self, id: &str) -> Value {
        self.current()
            .and_then(|a| a.get(id))
            .unwrap_or(Value::Null)
    }

    fn cancel(&self, id: &str) -> Value {
        self.current()
            .and_then(|a| a.cancel(id))
            .unwrap_or(Value::Null)
    }

    fn kick(&self) {
        if let Some(acquirer) = self.current() {
            acquirer.kick();
        }
    }
}

/// `acquirer.add({ id, title, source, channel, private, music })` from the API's JSON.
fn add_job(request: &Value) -> AddJob {
    let source = &request["source"];
    AddJob {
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
    }
}

/// `state.mirror` behind the API.
struct MirrorBridge(std::sync::Weak<Inner>);

impl MirrorBridge {
    fn current(&self) -> Option<Arc<MirrorHost<CoreNode>>> {
        self.0.upgrade()?.mirror.lock().unwrap().clone()
    }

    fn open(&self) -> Result<Arc<MirrorHost<CoreNode>>, HttpError> {
        self.current()
            .ok_or_else(|| HttpError::new(404, "Mirror host unavailable on read-only peer"))
    }
}

fn mirror_error(error: crate::mirror::MirrorError) -> HttpError {
    HttpError::new(error.status.unwrap_or(500), error.message)
}

impl http::SourceSearch for MirrorHost<CoreNode> {
    fn search<'a>(
        &'a self,
        query: Value,
        on_source: Option<crate::mirror::sources::OnSource<'a>>,
    ) -> BoxFuture<'a, Result<crate::mirror::sources::SearchReply, HttpError>> {
        Box::pin(async move {
            self.search_sources(query, on_source)
                .await
                .map_err(mirror_error)
        })
    }
}

impl http::Mirror for MirrorBridge {
    fn list(&self) -> Value {
        Value::Array(self.current().map(|m| m.list()).unwrap_or_default())
    }

    fn run<'a>(
        &'a self,
        plugin: &'a str,
        payload: Value,
    ) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            let mirror = self.open()?;
            mirror.run(plugin, payload).await.map_err(mirror_error)
        })
    }

    fn source_search(self: Arc<Self>) -> Result<Arc<dyn http::SourceSearch>, HttpError> {
        Ok(self.open()?)
    }

    fn provider<'a>(
        &'a self,
        call: http::ProviderCall,
        name: &'a str,
        payload: Value,
    ) -> BoxFuture<'a, Result<Value, HttpError>> {
        Box::pin(async move {
            let mirror = self.open()?;
            match call {
                http::ProviderCall::Search => mirror.search_provider(name, payload).await,
                http::ProviderCall::Browse => mirror.browse_provider(name, payload).await,
                http::ProviderCall::Mirror => mirror.mirror_provider(name, payload).await,
            }
            .map_err(mirror_error)
        })
    }

    fn provider_jobs(&self) -> Vec<Value> {
        self.current()
            .map(|mirror| mirror.list_provider_jobs())
            .unwrap_or_default()
    }

    fn provider_job(&self, id: &str) -> Option<Value> {
        self.current()?.get_provider_job(id)
    }

    fn cancel_provider_job(&self, id: &str) -> Option<Value> {
        self.current()?.cancel_provider_job(id)
    }

    fn retry_provider_job(&self, id: &str) -> Option<Value> {
        self.current()?.retry_provider_job(id)
    }

    fn wake_provider_jobs(&self) -> usize {
        self.current()
            .map(|mirror| mirror.wake_provider_jobs())
            .unwrap_or(0)
    }

    fn forget_imported<'a>(
        &'a self,
        gone: Vec<(String, String)>,
    ) -> BoxFuture<'a, Vec<(String, &'static str)>> {
        Box::pin(async move {
            match self.current() {
                Some(mirror) => mirror.forget_imported(&gone).await,
                None => Vec::new(),
            }
        })
    }

    fn provider_thumb<'a>(
        &'a self,
        name: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, Result<Option<youtube::Picture>, HttpError>> {
        Box::pin(async move {
            Ok(match self.current() {
                Some(mirror) => mirror.provider_thumb(name, id).await,
                None => None,
            })
        })
    }
}

/// `bin/private-relay.js`'s mode: the process is a Corestore-free 2-hop guard forwarder, never a
/// content relay. An empty variable is unset, as JS truthiness has it.
pub fn guard_mode(env: &HashMap<String, String>) -> bool {
    flag_on(env, "PEARTUBE_PRIVATE_RELAY") || present(env, "PEARTUBE_PRIVATE_RELAY_PORT")
}

fn present(env: &HashMap<String, String>, key: &str) -> bool {
    env.get(key).is_some_and(|value| !value.is_empty())
}

fn flag_on(env: &HashMap<String, String>, key: &str) -> bool {
    env.get(key)
        .is_some_and(|value| !value.is_empty() && value != "0" && value != "false")
}

/// The flags `bin/relay.js` refuses beside guard mode: a guard serves no channel and no content.
fn has_content_flags(env: &HashMap<String, String>) -> bool {
    present(env, "PEARTUBE_CHANNEL")
        || present(env, "PEARTUBE_SOURCES")
        || flag_on(env, "PEARTUBE_PRIVATE_ROUTING")
        || flag_on(env, "PEARTUBE_REPLICATE")
        || present(env, "PEARTUBE_WATCH_DIR")
        || present(env, "PEARTUBE_MIRROR_FEEDS")
}

/// A standalone guard, listening and announcing. No Corestore, no storage folder, no files.
pub struct StandaloneGuard {
    guard: PrivateGuard,
    host: String,
    port: u16,
    follow_parent: bool,
}

impl StandaloneGuard {
    /// `{"publicKey", "host", "port"}`, as `private-relay.js` prints its ready line.
    pub fn ready(&self) -> Value {
        json!({
            "publicKey": to_hex(&self.guard.public_key()),
            "host": self.host,
            "port": self.port,
        })
    }

    /// `{"publicKey", ...guard.stats()}`, the heartbeat line.
    pub fn heartbeat(&self) -> Value {
        heartbeat_line(&self.guard)
    }

    pub fn public_key(&self) -> [u8; 32] {
        self.guard.public_key()
    }

    pub fn address(&self) -> (String, u16) {
        (self.host.clone(), self.port)
    }

    /// How often `private-relay.js` reports: 10 s while following a parent, 60 s alone.
    pub fn heartbeat_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs(if self.follow_parent { 10 } else { 60 })
    }

    pub async fn close(self) {
        let _ = self.guard.close().await;
    }
}

/// `createPrivateGuard` over the environment `private-relay.js` reads: no storage is touched.
pub async fn start_standalone_guard(
    env: &HashMap<String, String>,
) -> Result<StandaloneGuard, String> {
    if has_content_flags(env) {
        return Err(
            "PEARTUBE_PRIVATE_RELAY runs a standalone Corestore-free guard forwarder and cannot be combined with channel or content flags; run peartube-private-relay separately"
                .to_owned(),
        );
    }
    let bootstrap = env
        .get("PEARTUBE_BOOTSTRAP")
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let bootstrap = crate::node::network::resolve_bootstrap(bootstrap);
    let port = ["PEARTUBE_PRIVATE_RELAY_PORT", "PEARTUBE_DHT_PORT"]
        .iter()
        .find_map(|var| {
            env.get(*var)
                .filter(|value| !value.is_empty())
                .and_then(|value| value.trim().parse().ok())
        })
        .unwrap_or(0);
    let host = env
        .get("PEARTUBE_PRIVATE_HOST")
        .filter(|host| !host.trim().is_empty())
        .cloned();
    let seed: Option<[u8; 32]> = env
        .get("PEARTUBE_GUARD_SEED")
        .map(|value| value.trim().to_owned())
        .and_then(|value| parse_hex32(&value));
    // `createPrivateGuard` binds loopback for a local bootstrap, as the guard's own swarm does.
    let bind = host.clone().or_else(|| {
        crate::private_overlay::is_local_bootstrap(host.as_deref(), &bootstrap)
            .then(|| "127.0.0.1".to_owned())
    });
    let dht = open_dht(DhtOptions {
        host: bind.clone(),
        port,
        bootstrap: bootstrap.clone(),
    })
    .await
    .map_err(|e| format!("private guard dht: {e}"))?;
    let guard = create_private_guard(
        dht,
        GuardOptions {
            host: bind,
            port,
            bootstrap,
            seed,
            ..GuardOptions::default()
        },
    )
    .await
    .map_err(|e| format!("private guard: {e}"))?;
    let address = guard.address();
    Ok(StandaloneGuard {
        host: address
            .map(|addr| addr.ip().to_string())
            .or(host)
            .unwrap_or_else(|| "0.0.0.0".to_owned()),
        port: address.map_or(port, |addr| addr.port()),
        follow_parent: present(env, "PEARTUBE_GUARD_FOLLOW_PARENT"),
        guard,
    })
}

/// Hard OS-thread deadline for relay shutdown in `peartube-relay`: slightly past the 3 s
/// cooperative Tokio timeout so normal timeout logging fires first, while still forcing exit well
/// before container stop timeouts (e.g. podman's 12 s SIGKILL) even if all Tokio workers are wedged.
pub const SHUTDOWN_WATCHDOG_TIMEOUT: Duration = Duration::from_secs(5);

/// Dedicated OS-thread shutdown watchdog that invokes a callback if not disarmed before `deadline`.
///
/// Uses a `Condvar` on its own OS thread so it fires even if every Tokio worker thread is blocked
/// synchronously, and exits immediately without sleeping when disarmed after a clean shutdown.
pub struct ShutdownWatchdog {
    state: Arc<(Mutex<bool>, Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl ShutdownWatchdog {
    pub fn arm(deadline: Duration, on_timeout: impl FnOnce() + Send + 'static) -> Self {
        let state = Arc::new((Mutex::new(false), Condvar::new()));
        let thread_state = Arc::clone(&state);
        let thread = std::thread::Builder::new()
            .name("relay-shutdown-watchdog".to_owned())
            .spawn(move || {
                let (lock, cvar) = &*thread_state;
                let mut disarmed = lock.lock().unwrap_or_else(|e| e.into_inner());
                let start = Instant::now();
                while !*disarmed {
                    let Some(remaining) = deadline.checked_sub(start.elapsed()) else {
                        break;
                    };
                    if remaining.is_zero() {
                        break;
                    }
                    let (guard, wait_res) = cvar
                        .wait_timeout(disarmed, remaining)
                        .unwrap_or_else(|e| e.into_inner());
                    disarmed = guard;
                    if wait_res.timed_out() {
                        break;
                    }
                }
                let fired = !*disarmed;
                drop(disarmed);
                if fired {
                    on_timeout();
                }
            })
            .ok();
        Self { state, thread }
    }

    pub fn disarm(mut self) {
        self.signal_disarm();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }

    fn signal_disarm(&self) {
        let (lock, cvar) = &*self.state;
        let mut disarmed = lock.lock().unwrap_or_else(|e| e.into_inner());
        *disarmed = true;
        cvar.notify_all();
    }
}

impl Drop for ShutdownWatchdog {
    fn drop(&mut self) {
        self.signal_disarm();
    }
}

/// The relay process, `bin/relay.js` without its guard-only branch: listen, open the node, serve
/// until `stop` resolves, then close what is open. Returns the exit code.
///
/// `stop` counts from the open on, not only once the relay is ready: a signal that arrives while
/// the node opens lets the open finish and then closes its node.
pub async fn run(env: HashMap<String, String>, stop: impl Future<Output = ()>) -> i32 {
    run_inner(env, stop, None).await
}

/// Same as [`run`], arming an OS-thread [`ShutdownWatchdog`] as soon as shutdown begins so a
/// wedged Tokio runtime or storage lock cannot hang process teardown past `watchdog_deadline`.
pub async fn run_with_shutdown_watchdog(
    env: HashMap<String, String>,
    stop: impl Future<Output = ()>,
    watchdog_deadline: Duration,
    on_watchdog_timeout: impl FnOnce() + Send + 'static,
) -> i32 {
    run_inner(
        env,
        stop,
        Some((watchdog_deadline, Box::new(on_watchdog_timeout))),
    )
    .await
}

async fn run_inner(
    env: HashMap<String, String>,
    stop: impl Future<Output = ()>,
    watchdog: Option<(Duration, Box<dyn FnOnce() + Send + 'static>)>,
) -> i32 {
    let api_port = port(&env, "PEARTUBE_API_PORT", API_PORT);
    let relay = match Relay::listen(env).await {
        Ok(relay) => relay,
        Err(error) => {
            log("relay failed to start", json!({ "error": error }));
            return 1;
        }
    };
    tokio::pin!(stop);
    let opened = tokio::select! {
        opened = relay.start() => Some(opened),
        () = &mut stop => None,
    };
    let heartbeat = match opened {
        Some(Ok(mut status)) => {
            if let Some(status) = status.as_object_mut() {
                status.insert("api".into(), json!(api_port));
            }
            log("relay ready", status);
            let relay = relay.clone();
            let heartbeat = tokio::spawn(async move {
                let mut every = tokio::time::interval(Duration::from_secs(60));
                every.tick().await;
                loop {
                    every.tick().await;
                    if let Some(status) = relay.status().await {
                        log("heartbeat", status);
                    }
                }
            });
            stop.await;
            Some(heartbeat)
        }
        Some(Err(error)) => {
            log("relay failed to open its node", json!({ "error": error }));
            let armed = watchdog.map(|(deadline, cb)| ShutdownWatchdog::arm(deadline, cb));
            let _ = tokio::time::timeout(Duration::from_secs(3), relay.shutdown()).await;
            if let Some(guard) = armed {
                guard.disarm();
            }
            return 1;
        }
        // The open goes on, on its own task: the shutdown waits for it and closes its node.
        None => None,
    };
    let armed = watchdog.map(|(deadline, cb)| ShutdownWatchdog::arm(deadline, cb));
    if let Some(heartbeat) = heartbeat {
        heartbeat.abort();
    }
    // A stuck close must not keep the container from stopping (JS: a 3 s kill timer). Only a
    // shutdown that hangs ends as a failure; a clean one exits 0.
    let code = match tokio::time::timeout(Duration::from_secs(3), relay.shutdown()).await {
        Ok(()) => 0,
        Err(_) => {
            log("relay shutdown timed out", json!({}));
            1
        }
    };
    if let Some(guard) = armed {
        guard.disarm();
    }
    code
}

/// `bin/relay.js`'s guard-only branch: run the forwarder until a signal or the parent leaves.
pub async fn guard_only(env: HashMap<String, String>) -> Result<(), String> {
    // Read before the first await: a relay that dies while the guard is still opening would
    // otherwise be recorded as the pid the guard was reparented to, and the watch never fires.
    let follow = present(&env, "PEARTUBE_GUARD_FOLLOW_PARENT");
    let pid = if follow { parent_pid() } else { None };
    let guard = start_standalone_guard(&env).await?;
    log("private-guard ready", guard.ready());
    let every = guard.heartbeat_interval();
    let heartbeat = {
        let guard = guard.guard.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(every);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                log("private-guard heartbeat", heartbeat_line(&guard));
            }
        })
    };
    // `private-relay.js`'s parent watch: leave with the relay that started us, even if it died
    // without saying so. Its `shutdown()` closes the guard, so the wait ends here, not only the
    // heartbeat above.
    tokio::select! {
        () = signals() => {}
        _ = parent_gone(pid), if follow => {}
    }
    heartbeat.abort();
    // JS clears the heartbeat and starts a 2 s kill timer before awaiting `guard.close()`: a close
    // that waits on the network must not keep a guard whose relay is gone.
    if tokio::time::timeout(std::time::Duration::from_secs(2), guard.close())
        .await
        .is_err()
    {
        log("private-guard close timed out", json!({}));
    }
    Ok(())
}

/// `{"publicKey", ...guard.stats()}`, the whole heartbeat line `private-relay.js` prints.
fn heartbeat_line(guard: &PrivateGuard) -> Value {
    let stats = guard.stats();
    json!({
        "publicKey": to_hex(&guard.public_key()),
        "registeredRoutes": stats.registered_routes,
        "activeCircuits": stats.active_circuits,
        "rendezvousTopics": stats.rendezvous_topics,
        "putMutableCount": stats.put_mutable_count,
        "rvRegisterCount": stats.rv_register_count,
    })
}

/// `process.ppid`, as `private-relay.js` captures it at start.
fn parent_pid() -> Option<u32> {
    #[cfg(unix)]
    {
        rustix::process::getppid().map(|pid| pid.as_raw_nonzero().get() as u32)
    }
    #[cfg(not(unix))]
    {
        None
    }
}

/// Resolves once the parent process is gone (the reparented pid changes).
async fn parent_gone(pid: Option<u32>) {
    let Some(pid) = pid else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(2_000)).await;
        if parent_pid() != Some(pid) {
            return;
        }
    }
}

/// A future that resolves at the first SIGTERM or SIGINT. This call installs the handlers, not the
/// future's first poll: a signal counts from here on.
pub fn signals() -> impl Future<Output = ()> {
    #[cfg(unix)]
    let handlers = {
        use tokio::signal::unix::{SignalKind, signal};
        (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        )
    };
    async move {
        #[cfg(unix)]
        if let (Ok(mut term), Ok(mut int)) = handlers {
            tokio::select! {
                _ = term.recv() => {}
                _ = int.recv() => {}
            }
            return;
        }
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn read_tls(env: &HashMap<String, String>, storage: &Path) -> Option<tokio_rustls::TlsAcceptor> {
    use tokio_rustls::rustls::pki_types::pem::PemObject;
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let path = |var: &str, file: &str| {
        env.get(var)
            .map(PathBuf::from)
            .unwrap_or_else(|| storage.join(file))
    };
    let certs: Vec<CertificateDer<'static>> =
        CertificateDer::pem_file_iter(path("PEARTUBE_TLS_CERT", "tls.crt"))
            .ok()?
            .collect::<Result<_, _>>()
            .ok()?;
    let key = PrivateKeyDer::from_pem_file(path("PEARTUBE_TLS_KEY", "tls.key")).ok()?;
    let config = tokio_rustls::rustls::ServerConfig::builder_with_provider(Arc::new(
        tokio_rustls::rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .ok()?
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .map_err(|error| {
        log(
            "TLS certificate rejected",
            json!({ "error": error.to_string() }),
        )
    })
    .ok()?;
    Some(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

/// The relay UI and the web player: `PEARTUBE_WEB_DIR`, else `web` beside the binary.
fn web_dir(env: &HashMap<String, String>) -> PathBuf {
    env.get("PEARTUBE_WEB_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::current_exe()
                .ok()
                .and_then(|exe| exe.parent().map(|dir| dir.join("web")))
                .unwrap_or_else(|| PathBuf::from("web"))
        })
}

fn ubit_bin(env: &HashMap<String, String>) -> String {
    env.get("UBIT_BIN").cloned().unwrap_or_default()
}

fn port(env: &HashMap<String, String>, var: &str, default: u16) -> u16 {
    env.get(var)
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

/// 64 hex characters as 32 bytes.
fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, chunk) in text.as_bytes().chunks(2).enumerate() {
        out[i] = u8::from_str_radix(std::str::from_utf8(chunk).ok()?, 16).ok()?;
    }
    Some(out)
}

/// What global search answers from (`searchServe()` in `bin/relay.js`): the files `media-check`
/// found to be media, while the setting is on.
fn search_serve(
    media_check: &Arc<crate::media_check::MediaCheck>,
    on: bool,
) -> Option<crate::search::IsMedia> {
    let media_check = media_check.clone();
    on.then(|| Arc::new(move |key: &str| media_check.is_media(key)) as crate::search::IsMedia)
}

fn non_empty(text: String) -> Option<String> {
    (!text.trim().is_empty()).then_some(text)
}

/// A string setting; `null` (unset) reads as empty.
fn text(value: &Value) -> String {
    value.as_str().map(str::to_owned).unwrap_or_default()
}

fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .map(|items| {
            items
                .iter()
                .map(js_string)
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

/// `mkdirSync(storage, { recursive: true, mode: 0o700 })`: the mode applies to what it creates.
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

/// `readRelayJson`: a relay state file through the durable quarantine. A corrupt file is moved
/// aside and later writes to it refuse; the failure is logged and the relay starts with the default.
fn read_relay_json<T>(
    path: &Path,
    label: &str,
    on_missing: impl Fn() -> T,
    parse: impl FnOnce(&[u8]) -> Result<T, String>,
) -> T {
    crate::external::store::load_json_state(path, &on_missing, parse).unwrap_or_else(|error| {
        log(
            &format!("{label} load failed"),
            json!({ "error": error.message() }),
        );
        on_missing()
    })
}

/// The `Array.isArray` check the relay applies to its list files.
fn json_array(bytes: &[u8]) -> Result<Vec<Value>, String> {
    match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Array(list)) => Ok(list),
        Ok(_) => Err("State file failed schema validation".to_owned()),
        Err(err) => Err(err.to_string()),
    }
}

/// `writeJsonState(file, value, { mode: 0o600, spaces: 0 })`: durable, and refused while the file
/// is quarantined.
fn write_relay_json<T: serde::Serialize + ?Sized>(path: &Path, value: &T) -> Result<(), String> {
    let mut bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    bytes.push(b'\n');
    crate::external::store::write_json_state(path, &bytes).map_err(|e| e.message())
}

/// Persistent swarm key seed for a relay (`<storage>/swarm-key.json`, mode 0600, matching
/// `relayKeyPair(storage)` in `src/settings.js`). Keeping one peer identity across restarts and
/// in-process reopens lets followers reconnect to the same key immediately.
///
/// A corrupt or invalid seed file is moved aside (the old seed stays recoverable from the
/// `.corrupt-*` backup) and a new seed is written. A file that cannot be read fails the start.
fn relay_key_pair_seed(storage: &Path) -> Result<String, String> {
    use crate::external::store::{clear_state_file_block, load_json_state, write_json_state};
    let path = storage.join("swarm-key.json");
    let saved = load_json_state(
        &path,
        || None,
        |bytes| {
            let seed = serde_json::from_slice::<Value>(bytes)
                .map_err(|err| err.to_string())?
                .get("seed")
                .and_then(Value::as_str)
                .map(str::to_lowercase)
                .filter(|seed| crate::protocol::is_hex64(seed));
            seed.map(Some)
                .ok_or_else(|| "State file failed schema validation".to_owned())
        },
    );
    match saved {
        Ok(Some(seed)) => return Ok(seed),
        Ok(None) => {}
        Err(error) if error.quarantine_path(&path).is_some() => {
            eprintln!(
                "swarm-key.json quarantined and regenerated: {}",
                error.message()
            );
            clear_state_file_block(&path);
        }
        Err(error) => return Err(format!("swarm-key.json: {}", error.message())),
    }
    let mut bytes = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut bytes);
    let seed = crate::protocol::hex_encode(&bytes);
    let mut text = serde_json::to_string_pretty(&json!({ "seed": seed }))
        .map_err(|e| format!("swarm-key.json: {e}"))?;
    text.push('\n');
    write_json_state(&path, text.as_bytes())
        .map_err(|e| format!("swarm-key.json: {}", e.message()))?;
    Ok(seed)
}

/// One JSON log line, as the JS relay prints (`{ msg, ... }`).
pub fn log(msg: &str, fields: Value) {
    let mut line = json!({ "msg": msg });
    if let (Some(line), Some(fields)) = (line.as_object_mut(), fields.as_object()) {
        line.extend(fields.clone());
    }
    println!("{line}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    /// `serial(applyGuard)`: a guard step asked for before a shutdown runs when its turn comes
    /// and reports the settings error it then finds; a step asked for after the shutdown refuses
    /// at once with the shutdown error, which the startup logs like any other failure.
    #[tokio::test]
    async fn a_queued_guard_step_finishes_and_a_new_one_refuses_after_a_shutdown() {
        let storage = tempfile::tempdir().expect("a temporary storage folder");
        let env = HashMap::from([
            ("PEARTUBE_API_HOST".to_owned(), "127.0.0.1".to_owned()),
            ("PEARTUBE_API_PORT".to_owned(), "0".to_owned()),
            ("PEARTUBE_HTTPS_PORT".to_owned(), "0".to_owned()),
            (
                "PEARTUBE_STORAGE".to_owned(),
                storage.path().display().to_string(),
            ),
            ("PEARTUBE_PRIVATE_GUARD".to_owned(), "1".to_owned()),
            ("PEARTUBE_PRIVATE_GUARD_PORT".to_owned(), "49001".to_owned()),
            ("PEARTUBE_DHT_PORT".to_owned(), "49001".to_owned()),
        ]);
        let relay = Relay::listen(env)
            .await
            .expect("the API listens on loopback");

        // Hold the settings without changing them: the first guard step stops at its first
        // setting read, with the lifecycle turn still in hand. The second is in line behind it.
        let settings = relay.0.settings.lock().await;
        let mut admitted = std::pin::pin!(relay.start_guard());
        assert!(admitted.as_mut().now_or_never().is_none());
        let mut queued = std::pin::pin!(relay.start_guard());
        assert!(queued.as_mut().now_or_never().is_none());
        assert!(
            relay.0.open.try_lock().is_err(),
            "the admitted step holds the lifecycle turn"
        );

        // One poll sets the shutdown flag, then waits for the turn that the steps hold.
        let mut shutdown = std::pin::pin!(relay.shutdown());
        assert!(shutdown.as_mut().now_or_never().is_none());
        assert!(relay.running().is_err());

        // A step asked for after the shutdown refuses at once, without waiting for the turn.
        let mut refused = std::pin::pin!(relay.start_guard());
        assert_eq!(
            refused.as_mut().now_or_never(),
            Some(Err("The relay is shutting down".to_owned())),
            "a step asked for after the shutdown did not refuse at once"
        );
        assert!(relay.0.open.try_lock().is_err());

        // Released settings let both admitted steps read the equal guard and peer ports and
        // report the configuration error, not a refusal.
        drop(settings);
        for step in [&mut admitted, &mut queued] {
            let error = tokio::time::timeout(std::time::Duration::from_secs(5), step.as_mut())
                .await
                .expect("an admitted guard step completes")
                .expect_err("the equal ports do not start a guard");
            assert_eq!(
                error,
                "privateGuardPort: use a different port from the peer port"
            );
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), shutdown.as_mut())
            .await
            .expect("the shutdown completes");
    }

    /// `shutdown()` in `bin/relay.js` gives the step in flight 2 s, then stops the node under it:
    /// a start whose directory publication waits for a grant that never comes (app #871), on a
    /// channel the relay follows but cannot write, must not hold the stop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shutdown_ends_a_start_whose_directory_publication_waits_for_a_grant() {
        let key = |seed: &str| {
            crate::mnemonic::derive_identity_from_seed_hex(&seed.repeat(32))
                .expect("derive a channel key")
                .channel_key
        };
        let storage = tempfile::tempdir().expect("a temporary storage folder");
        let env: HashMap<String, String> = [
            ("PEARTUBE_STORAGE", storage.path().display().to_string()),
            ("PEARTUBE_API_HOST", "127.0.0.1".into()),
            ("PEARTUBE_API_PORT", "0".into()),
            ("PEARTUBE_STREAM_HOST", "127.0.0.1".into()),
            ("PEARTUBE_STREAM_PORT", "0".into()),
            ("PEARTUBE_HTTPS_PORT", "0".into()),
            ("PEARTUBE_BOOTSTRAP", "127.0.0.1:9".into()),
            ("PEARTUBE_LAN", "0".into()),
            ("PEARTUBE_CHANNEL", key("55")),
            ("PEARTUBE_SOURCES", key("66")),
            ("PEARTUBE_DIRECTORY", "1".into()),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect();
        let relay = Relay::listen(env)
            .await
            .expect("the API listens on loopback");
        let starting = tokio::spawn({
            let relay = relay.clone();
            async move { relay.start().await }
        });

        // The directory sync saves its list just before it publishes the followed source.
        let listed = storage.path().join("directory.json");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while !listed.exists() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the start never reached the directory sync"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !starting.is_finished(),
            "the publication must wait for a grant"
        );

        let began = std::time::Instant::now();
        let stopped = tokio::time::timeout(Duration::from_secs(10), relay.shutdown()).await;
        assert!(
            stopped.is_ok(),
            "the shutdown waited {:?} behind the directory publication",
            began.elapsed()
        );
        tokio::time::timeout(Duration::from_secs(10), starting)
            .await
            .expect("the start ends after the shutdown")
            .expect("the start task")
            .expect("the start reports its status");
    }

    #[test]
    fn relay_key_pair_seed_persists_with_0600_and_recovers_from_corrupt_file() {
        let storage = tempfile::tempdir().expect("temp storage");
        let first = relay_key_pair_seed(storage.path()).expect("first seed");
        assert!(crate::protocol::is_hex64(&first));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(storage.path().join("swarm-key.json"))
                .expect("swarm-key.json exists")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let second = relay_key_pair_seed(storage.path()).expect("second seed");
        assert_eq!(first, second, "seed must persist across restarts");

        let path = storage.path().join("swarm-key.json");
        std::fs::write(&path, "{broken").expect("corrupt write");
        let recovered = relay_key_pair_seed(storage.path()).expect("recovered seed");
        assert!(crate::protocol::is_hex64(&recovered));
        assert_ne!(first, recovered);
        let backup = crate::external::store::find_quarantine_backup(&path)
            .expect("scan")
            .expect("the old seed file is kept aside");
        assert_eq!(std::fs::read(backup).expect("backup"), b"{broken");
        assert_eq!(
            relay_key_pair_seed(storage.path()).expect("third seed"),
            recovered,
            "the regenerated seed persists"
        );
    }

    #[test]
    fn a_corrupt_sources_file_is_kept_and_never_overwritten() {
        let storage = tempfile::tempdir().expect("temp storage");
        let path = storage.path().join("sources.json");
        std::fs::write(&path, b"[\"aa").expect("corrupt write");
        let list = read_relay_json(&path, "sources.json", Vec::new, json_array);
        assert!(list.is_empty());
        let backup = crate::external::store::find_quarantine_backup(&path)
            .expect("scan")
            .expect("the followed sources are kept aside");
        assert_eq!(std::fs::read(backup).expect("backup"), b"[\"aa");
        assert!(
            write_relay_json(&path, &["bb".repeat(32)]).is_err(),
            "a save must not replace the quarantined list"
        );
        assert!(!path.exists());
    }

    #[test]
    fn shutdown_watchdog_disarms_promptly_without_firing() {
        let fired = Arc::new(AtomicBool::new(false));
        let fired_flag = Arc::clone(&fired);
        let start = Instant::now();
        let watchdog = ShutdownWatchdog::arm(Duration::from_secs(5), move || {
            fired_flag.store(true, Ordering::Release);
        });
        watchdog.disarm();
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "disarm must wake the OS thread immediately instead of sleeping for the deadline"
        );
        assert!(
            !fired.load(Ordering::Acquire),
            "disarmed watchdog must not fire its timeout callback"
        );
    }

    #[test]
    fn shutdown_watchdog_fires_when_tokio_runtime_is_completely_wedged() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("single-worker runtime");

        let (wedged_tx, wedged_rx) = std::sync::mpsc::channel();
        let (unblock_tx, unblock_rx) = std::sync::mpsc::channel::<()>();
        let (fired_tx, fired_rx) = std::sync::mpsc::channel();

        // Arm the OS-thread watchdog, then synchronously wedge the runtime's ONLY Tokio worker
        // thread so even a 10 ms `tokio::time::timeout` cannot fire.
        let watchdog = ShutdownWatchdog::arm(Duration::from_millis(120), move || {
            let _ = fired_tx.send(Instant::now());
        });

        let rt_thread = std::thread::spawn(move || {
            rt.block_on(async move {
                let _ = tokio::time::timeout(Duration::from_millis(10), async move {
                    let _ = wedged_tx.send(());
                    let _ = unblock_rx.recv_timeout(Duration::from_secs(5));
                })
                .await;
            });
        });

        wedged_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("tokio worker entered wedged state");

        let fired_at = fired_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("OS-thread watchdog must fire even while Tokio runtime is completely wedged");
        assert!(fired_at <= Instant::now());

        let _ = unblock_tx.send(());
        watchdog.disarm();
        rt_thread
            .join()
            .expect("runtime thread exits after unblock");
    }
}
