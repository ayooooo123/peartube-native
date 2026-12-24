//! Transport-agnostic peer command, streaming search, and binary-art router
//! mirroring JS `src/peer-commands.js` over a live `Arc<http::Api<CoreNode>>`.

use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use hyper::Method;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;
use url::Url;

use crate::app_settings::js_truthy;
use crate::http::{Api, Art, ProviderCall, finish_node_change};
use crate::ipc_schema::peartube_ipc::{ArtGetReq, ArtGetRes};
use crate::meta_http::{MetaRouteCtx, handle_meta_api_route, is_clearnet_meta_blocked, title_art};
use crate::mirror::sources::SourcePart;
use crate::node::Node;
use crate::node::api::{PairAcceptOptions, PairJoinOptions, PairStartOptions};
use crate::node::core::CoreNode;
use crate::protocol::{encode_uri_component, is_hex64};
use crate::providers::youtube::Picture;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn str_field<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn object_map(v: Value) -> Map<String, Value> {
    match v {
        Value::Object(m) => m,
        _ => Map::new(),
    }
}

fn serialize_val<T: serde::Serialize>(v: T) -> Result<Value, String> {
    serde_json::to_value(v).map_err(|e| e.to_string())
}

pub(crate) type HttpBridgeFn =
    Arc<dyn Fn(bool, bool) -> BoxFuture<'static, Result<String, String>> + Send + Sync>;

/// Relay paths the app opens over the HTTP bridge: streams and caption tracks.
fn is_bridge_path(s: &str) -> bool {
    [
        "/v1/external/stream/",
        "/v1/discover/stream/",
        "/v1/discover/sub/",
    ]
    .iter()
    .any(|prefix| s.starts_with(prefix))
}

fn has_proxy_stream_path(value: &Value) -> bool {
    match value {
        Value::String(s) => is_bridge_path(s),
        Value::Array(items) => items.iter().any(has_proxy_stream_path),
        Value::Object(map) => map.values().any(has_proxy_stream_path),
        _ => false,
    }
}

fn qualify_proxy_stream_urls(value: &mut Value, base: &str) {
    let base = base.trim_end_matches('/');
    match value {
        Value::String(s) => {
            if is_bridge_path(s) {
                *s = format!("{base}{s}");
            }
        }
        Value::Array(items) => {
            for item in items {
                qualify_proxy_stream_urls(item, base);
            }
        }
        Value::Object(map) => {
            for val in map.values_mut() {
                qualify_proxy_stream_urls(val, base);
            }
        }
        _ => {}
    }
}

fn rewrite_virtual_ipc_urls(value: &mut Value, base: &str) {
    let base = base.trim_end_matches('/');
    match value {
        Value::String(s) => {
            if let Some(rest) = s.strip_prefix("http://peartube.ipc") {
                *s = format!("{base}{rest}");
            }
        }
        Value::Array(items) => {
            for item in items {
                rewrite_virtual_ipc_urls(item, base);
            }
        }
        Value::Object(map) => {
            for val in map.values_mut() {
                rewrite_virtual_ipc_urls(val, base);
            }
        }
        _ => {}
    }
}

/// Thread-safe peer command dispatcher backed by the live `Api<CoreNode>`.
pub struct PeerCommands {
    api: Mutex<Option<Arc<Api<CoreNode>>>>,
    http_bridge: Mutex<Option<HttpBridgeFn>>,
}

impl Default for PeerCommands {
    fn default() -> Self {
        Self::new()
    }
}

impl PeerCommands {
    pub fn new() -> Self {
        Self {
            api: Mutex::new(None),
            http_bridge: Mutex::new(None),
        }
    }

    pub fn set_api(&self, api: Option<Arc<Api<CoreNode>>>) {
        *lock(&self.api) = api;
    }

    pub(crate) fn set_http_bridge(&self, bridge: Option<HttpBridgeFn>) {
        *lock(&self.http_bridge) = bridge;
    }

    async fn ensure_http_bridge(
        &self,
        bind_all: bool,
        need_blob_server: bool,
    ) -> Result<Option<String>, String> {
        let bridge = lock(&self.http_bridge).clone();
        match bridge {
            Some(f) => f(bind_all, need_blob_server).await.map(Some),
            None => Ok(None),
        }
    }

    pub fn current_api(&self) -> Option<Arc<Api<CoreNode>>> {
        lock(&self.api).clone()
    }

    pub fn is_peer_method(method: &str) -> bool {
        matches!(
            method,
            "settings.get"
                | "settings.update"
                | "identify"
                | "acquire"
                | "jobs.list"
                | "jobs.get"
                | "jobs.delete"
                | "jobs.retry"
                | "jobs.resume"
                | "plugins.list"
                | "plugins.run"
                | "mirror.run"
                | "providers.search"
                | "providers.browse"
                | "providers.mirror"
                | "discover.creators.list"
                | "discover.creators.add"
                | "discover.creators.delete"
                | "discover.feed"
                | "discover.browse"
                | "discover.watch"
                | "discover.audio"
                | "discover.channel"
                | "external.config.get"
                | "external.config.put"
                | "external.test"
                | "external.search"
                | "external.resolve"
                | "external.refresh"
                | "external.play"
                | "external.prewarm"
                | "external.save"
                | "catalog.browse"
                | "catalog.title"
                | "catalog.similar"
                | "meta.sources.list"
                | "meta.sources.add"
                | "meta.sources.delete"
                | "meta.search"
                | "meta.card"
                | "meta.detail"
                | "meta.list"
                | "meta.cache"
                | "meta.segments"
                | "chromecast.devices"
                | "chromecast.discover"
                | "chromecast.status"
                | "chromecast.play"
                | "chromecast.control"
                | "chromecast.stop"
                | "identity.get"
                | "identity.ensureVault"
                | "pair.status"
                | "pair.start"
                | "pair.cancel"
                | "pair.accept"
                | "pair.approve"
                | "pair.deny"
                | "pair.join"
        )
    }

    pub async fn dispatch_control(&self, method: &str, params: Value) -> Result<Value, String> {
        let api = self
            .current_api()
            .ok_or_else(|| "Peer state not started".to_owned())?;
        let opts = api.options_ref();

        match method {
            "settings.get" => {
                let settings = api
                    .settings_handle()
                    .ok_or_else(|| "Settings unavailable on this peer".to_owned())?;
                Ok(settings.lock().await.view())
            }
            "settings.update" => {
                let settings = api
                    .settings_handle()
                    .ok_or_else(|| "Settings unavailable on this peer".to_owned())?;
                let changed = settings
                    .lock()
                    .await
                    .save_patch(&params)
                    .map_err(|e| e.message().to_owned())?;
                let warning = if !changed.is_empty()
                    && let Some(apply) = &opts.apply_settings
                {
                    finish_node_change(apply(changed.clone()))
                        .await
                        .map_err(|e| e.message().to_owned())?
                        .err()
                } else {
                    None
                };
                let mut out = Map::new();
                out.insert("changed".into(), changed.into());
                out.extend(object_map(settings.lock().await.view()));
                if let Some(msg) = warning {
                    out.insert("warning".into(), Value::String(msg));
                }
                Ok(Value::Object(out))
            }

            "identify" => {
                let identify = opts
                    .identify
                    .as_ref()
                    .ok_or_else(|| "Identify unavailable on this peer".to_owned())?;
                let url = str_field(&params, "url").trim().to_owned();
                identify(url).await.map_err(|e| e.message().to_owned())
            }
            "acquire" => {
                let acq = opts
                    .acquirer
                    .as_ref()
                    .ok_or_else(|| "Acquirer unavailable on this peer".to_owned())?;
                acq.add(params).await.map_err(|e| e.message().to_owned())
            }
            "jobs.list" => {
                let jobs = opts
                    .acquirer
                    .as_ref()
                    .map(|a| a.list())
                    .unwrap_or_else(|| json!([]));
                let provider_jobs = opts
                    .mirror
                    .as_ref()
                    .map(|m| Value::Array(m.provider_jobs()))
                    .unwrap_or_else(|| json!([]));
                Ok(json!({ "jobs": jobs, "providerJobs": provider_jobs }))
            }
            "jobs.get" => {
                let id = str_field(&params, "id");
                if let Some(acq) = opts.acquirer.as_ref() {
                    let v = acq.get(id);
                    if !v.is_null() {
                        return Ok(v);
                    }
                }
                if let Some(mirror) = opts.mirror.as_ref()
                    && let Some(job) = mirror.provider_job(id)
                {
                    return Ok(job);
                }
                Err("Job not found".into())
            }
            "jobs.delete" => {
                let id = str_field(&params, "id");
                if let Some(acq) = opts.acquirer.as_ref() {
                    let v = acq.cancel(id).map_err(|error| error.to_string())?;
                    if !v.is_null() {
                        return Ok(json!({ "removed": true, "id": id }));
                    }
                }
                if let Some(mirror) = opts.mirror.as_ref()
                    && mirror.cancel_provider_job(id).is_some()
                {
                    return Ok(json!({ "removed": true, "id": id }));
                }
                Err("Job not found".into())
            }
            "jobs.retry" => {
                let id = str_field(&params, "id");
                if let Some(mirror) = opts.mirror.as_ref()
                    && let Some(job) = mirror.retry_provider_job(id)
                {
                    return Ok(job);
                }
                Err("Job not found".into())
            }
            "jobs.resume" => {
                if let Some(acquirer) = opts.acquirer.as_ref() {
                    acquirer.kick();
                }
                let resumed = opts
                    .mirror
                    .as_ref()
                    .map(|m| m.wake_provider_jobs())
                    .unwrap_or(0);
                Ok(json!({ "resumed": resumed }))
            }

            "plugins.list" => {
                let plugins = opts
                    .mirror
                    .as_ref()
                    .map(|m| m.list())
                    .unwrap_or_else(|| json!([]));
                Ok(json!({ "plugins": plugins }))
            }
            "plugins.run" => {
                let mirror = opts
                    .mirror
                    .as_ref()
                    .ok_or_else(|| "Mirror host unavailable on this peer".to_owned())?;
                let name = str_field(&params, "name").to_owned();
                let payload = params.get("params").cloned().unwrap_or_else(|| json!({}));
                mirror
                    .run(&name, payload)
                    .await
                    .map_err(|e| e.message().to_owned())
            }
            "mirror.run" => {
                let mirror = opts
                    .mirror
                    .as_ref()
                    .ok_or_else(|| "Mirror host unavailable on this peer".to_owned())?;
                mirror
                    .run("feed-mirror", params)
                    .await
                    .map_err(|e| e.message().to_owned())
            }
            "providers.search" | "providers.browse" | "providers.mirror" => {
                let mirror = opts
                    .mirror
                    .as_ref()
                    .ok_or_else(|| "Mirror host unavailable on this peer".to_owned())?;
                let mut map = object_map(params);
                let name = map
                    .shift_remove("name")
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_default();
                let call = match method {
                    "providers.search" => ProviderCall::Search,
                    "providers.browse" => ProviderCall::Browse,
                    _ => ProviderCall::Mirror,
                };
                mirror
                    .provider(call, &name, Value::Object(map))
                    .await
                    .map_err(|e| e.message().to_owned())
            }

            "discover.creators.list" => {
                let disc = opts
                    .discover
                    .as_ref()
                    .ok_or_else(|| "Discover unavailable on this peer".to_owned())?;
                Ok(disc.list_creators())
            }
            "discover.creators.add" => {
                let disc = opts
                    .discover
                    .as_ref()
                    .ok_or_else(|| "Discover unavailable on this peer".to_owned())?;
                let res = disc
                    .follow_creator(params)
                    .await
                    .map_err(|e| e.message().to_owned())?;
                api.notify_update();
                Ok(res)
            }
            "discover.creators.delete" => {
                let disc = opts
                    .discover
                    .as_ref()
                    .ok_or_else(|| "Discover unavailable on this peer".to_owned())?;
                let res = disc
                    .unfollow_creator(str_field(&params, "id"))
                    .map_err(|e| e.message().to_owned())?;
                api.notify_update();
                Ok(res)
            }
            "discover.feed" => {
                let disc = opts
                    .discover
                    .as_ref()
                    .ok_or_else(|| "Discover unavailable on this peer".to_owned())?;
                let source = str_field(&params, "source").to_owned();
                let creator = str_field(&params, "creator").to_owned();
                let refresh = params
                    .get("refresh")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let limit = params
                    .get("limit")
                    .and_then(Value::as_u64)
                    .and_then(|v| usize::try_from(v).ok())
                    .unwrap_or(40);
                disc.feed(source, creator, refresh, limit)
                    .await
                    .map_err(|e| e.message().to_owned())
            }
            "discover.browse" => {
                let disc = opts
                    .discover
                    .as_ref()
                    .ok_or_else(|| "Discover unavailable on this peer".to_owned())?;
                disc.browse(params)
                    .await
                    .map_err(|e| e.message().to_owned())
            }
            "discover.watch" => {
                // Storyboards are optional clearnet egress: refuse them while a privacy mode is on.
                if params.get("storyboardOnly").is_some_and(js_truthy)
                    && api.clearnet_meta_blocked()
                {
                    return Ok(json!({ "storyboard": null }));
                }
                let disc = opts
                    .discover
                    .as_ref()
                    .ok_or_else(|| "Discover unavailable on this peer".to_owned())?;
                let watched = disc
                    .watch(params)
                    .await
                    .map_err(|e| e.message().to_owned())?;
                let mut res = if api.clearnet_meta_blocked() {
                    crate::discover_video::without_subtitles(watched)
                } else {
                    watched
                };
                if has_proxy_stream_path(&res)
                    && let Some(base) = self.ensure_http_bridge(false, false).await?
                {
                    qualify_proxy_stream_urls(&mut res, &base);
                }
                Ok(res)
            }
            "discover.audio" => {
                if api.clearnet_meta_blocked() {
                    return Err(
                        "External audio streaming is blocked in private routing mode".to_owned(),
                    );
                }
                let disc = opts
                    .discover
                    .as_ref()
                    .ok_or_else(|| "Discover unavailable on this peer".to_owned())?;
                disc.resolve_audio(params)
                    .await
                    .map_err(|e| e.message().to_owned())
            }
            "discover.channel" => {
                let disc = opts
                    .discover
                    .as_ref()
                    .ok_or_else(|| "Discover unavailable on this peer".to_owned())?;
                disc.channel(params)
                    .await
                    .map_err(|e| e.message().to_owned())
            }

            "external.config.get"
            | "external.config.put"
            | "external.test"
            | "external.search"
            | "external.resolve"
            | "external.refresh"
            | "external.play"
            | "external.prewarm"
            | "external.save"
            | "catalog.browse"
            | "catalog.title"
            | "catalog.similar" => {
                let mut res = dispatch_external(&api, method, params).await?;
                if matches!(method, "external.resolve" | "external.play")
                    && has_proxy_stream_path(&res)
                    && let Some(base) = self.ensure_http_bridge(false, false).await?
                {
                    qualify_proxy_stream_urls(&mut res, &base);
                }
                Ok(res)
            }

            "meta.sources.list"
            | "meta.sources.add"
            | "meta.sources.delete"
            | "meta.search"
            | "meta.card"
            | "meta.detail"
            | "meta.list"
            | "meta.cache"
            | "meta.segments" => dispatch_meta(&api, method, params).await,

            "chromecast.devices"
            | "chromecast.discover"
            | "chromecast.status"
            | "chromecast.play"
            | "chromecast.control"
            | "chromecast.stop" => {
                let mut params = params;
                if method == "chromecast.play" {
                    let url_str = params
                        .get("url")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let need_blob =
                        !str_field(&params, "key").is_empty() || url_str.contains("/v1/blob");
                    if let Some(base) = self.ensure_http_bridge(true, need_blob).await? {
                        rewrite_virtual_ipc_urls(&mut params, &base);
                        if let Ok(parsed) = Url::parse(&base)
                            && let Some(port) = parsed.port()
                            && let Some(obj) = params.as_object_mut()
                        {
                            obj.entry("apiPort".to_owned())
                                .or_insert_with(|| json!(port));
                        }
                    }
                }
                dispatch_chromecast(&api, method, params).await
            }

            "identity.get"
            | "identity.ensureVault"
            | "pair.status"
            | "pair.start"
            | "pair.cancel"
            | "pair.accept"
            | "pair.approve"
            | "pair.deny"
            | "pair.join" => {
                let node = api
                    .node()
                    .ok_or_else(|| "Node unavailable on this peer".to_owned())?;
                dispatch_identity_pair(&node, method, &params).await
            }

            other => Err(format!("Unknown control method {other}")),
        }
    }

    pub async fn dispatch_stream(
        &self,
        method: &str,
        params: Value,
        mut out: bare_rpc::OutgoingStream,
        cancel: bare_rpc::CancelSignal,
    ) {
        if method != "search.sources" {
            let _ = out
                .abort(bare_rpc::RemoteError::new(format!(
                    "Unknown streaming method {method}"
                )))
                .await;
            return;
        }
        let Some(api) = self.current_api() else {
            let _ = out
                .abort(bare_rpc::RemoteError::new("Peer state not started"))
                .await;
            return;
        };
        let host = match api.options_ref().mirror.as_ref() {
            Some(mirror) => match Arc::clone(mirror).source_search() {
                Ok(h) => h,
                Err(err) => {
                    let _ = out
                        .abort(bare_rpc::RemoteError::new(err.message().to_owned()))
                        .await;
                    return;
                }
            },
            None => {
                let _ = out
                    .abort(bare_rpc::RemoteError::new(
                        "Mirror host unavailable on this peer",
                    ))
                    .await;
                return;
            }
        };

        let (tx, mut rx) = mpsc::unbounded_channel::<Result<Bytes, String>>();
        let task = tokio::spawn(async move {
            let mut emit = |part: &SourcePart| {
                if !tx.is_closed() {
                    let frame = json!({ "event": "source", "data": part }).to_string();
                    let _ = tx.send(Ok(Bytes::from(frame)));
                }
            };
            match host.search(params, Some(&mut emit)).await {
                Ok(all) => {
                    if !tx.is_closed() {
                        // The summary carries every row too: the apps' bridges build their
                        // answer from `done` alone.
                        let s = &all.summary;
                        let frame = json!({ "event": "done", "data": {
                            "query": s.query,
                            "sources": s.sources,
                            "results": all.results,
                            "bySource": s.by_source,
                            "truncated": s.truncated,
                            "errors": s.errors,
                        } })
                        .to_string();
                        let _ = tx.send(Ok(Bytes::from(frame)));
                    }
                }
                Err(err) => {
                    let _ = tx.send(Err(err.message().to_owned()));
                }
            }
        });

        loop {
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    task.abort();
                    return;
                }
                () = out.cancelled() => {
                    task.abort();
                    return;
                }
                item = rx.recv() => item,
            };
            match next {
                Some(Ok(bytes)) => {
                    if out.write(bytes).await.is_err() {
                        task.abort();
                        return;
                    }
                }
                Some(Err(msg)) => {
                    let _ = out.abort(bare_rpc::RemoteError::new(msg)).await;
                    return;
                }
                None => {
                    let _ = out.finish().await;
                    return;
                }
            }
        }
    }

    pub async fn get_art(&self, req: ArtGetReq) -> ArtGetRes {
        let empty = ArtGetRes {
            found: false,
            mime: String::new(),
            etag: String::new(),
            bytes: Bytes::new(),
        };
        if req.id.is_empty() {
            return empty;
        }
        let Some(api) = self.current_api() else {
            return empty;
        };

        match req.kind.as_str() {
            "p2p" | "" => {
                let hex = req.id.to_ascii_lowercase();
                if !is_hex64(&hex) {
                    return empty;
                }
                let Some(node) = api.node() else {
                    return empty;
                };
                let Some(art) = node.meta().get_art(&hex).await else {
                    return empty;
                };
                ArtGetRes {
                    found: true,
                    mime: art.mime,
                    etag: format!("\"{hex}\""),
                    bytes: art.bytes.into(),
                }
            }
            // A title's art by IMDb id: `id` is `<tt>` or `<tt>:<hash>`, where the hash is art
            // that the app already knows. When clearnet art is allowed, only bytes that this
            // device holds count, and a miss tells the app to load the clearnet copy. Privacy
            // modes wait for the peers.
            "poster" | "backdrop" | "logo" => {
                let kind = match req.kind.as_str() {
                    "poster" => Art::Poster,
                    "backdrop" => Art::Backdrop,
                    _ => Art::Logo,
                };
                let mut parts = req.id.split(':');
                let tt = parts.next().unwrap_or_default();
                let hint = parts.next().unwrap_or_default();
                let node = api.node();
                let meta = node.as_ref().map(|n| Arc::clone(n.meta()));
                let blocked = is_clearnet_meta_blocked(
                    node.as_ref().is_some_and(|n| n.private_routing()),
                    meta.as_deref(),
                    api.fallback_p2p_only_flag(),
                );
                match title_art(meta.as_deref(), kind, tt, !blocked, hint).await {
                    Some(art) => ArtGetRes {
                        found: true,
                        mime: if art.mime.is_empty() {
                            "image/webp".to_owned()
                        } else {
                            art.mime
                        },
                        etag: format!("\"{}\"", art.hash),
                        bytes: art.bytes.into(),
                    },
                    None => empty,
                }
            }
            "discover-thumb" => {
                let Some(disc) = api.options_ref().discover.as_ref() else {
                    return empty;
                };
                // Checked on each request, so a privacy mode that came on after the watch reply
                // still holds.
                if disc.is_storyboard_sheet_token(&req.id) && api.clearnet_meta_blocked() {
                    return empty;
                }
                match disc.thumb(&req.id).await {
                    Ok(Some(Picture {
                        content_type,
                        bytes,
                    })) => ArtGetRes {
                        found: true,
                        mime: content_type,
                        etag: String::new(),
                        bytes,
                    },
                    _ => empty,
                }
            }
            "provider-thumb" => {
                if req.provider.is_empty() {
                    return empty;
                }
                let Some(mirror) = api.options_ref().mirror.as_ref() else {
                    return empty;
                };
                match mirror.provider_thumb(&req.provider, &req.id).await {
                    Ok(Some(Picture {
                        content_type,
                        bytes,
                    })) => ArtGetRes {
                        found: true,
                        mime: content_type,
                        etag: String::new(),
                        bytes,
                    },
                    _ => empty,
                }
            }
            _ => empty,
        }
    }
}

/// `peer-commands.js` "Identity & Pairing": the node's identity and pairing calls.
async fn dispatch_identity_pair(
    node: &CoreNode,
    method: &str,
    params: &Value,
) -> Result<Value, String> {
    let text_or = |key: &str, fallback: &str| {
        params
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or(fallback)
            .to_owned()
    };
    match method {
        "identity.get" => serialize_val(node.identity(false).await.map_err(|e| e.to_string())?),
        "identity.ensureVault" => serialize_val(node.ensure_vault().await.map_err(String::from)?),
        "pair.status" => serialize_val(node.pair_status().await),
        "pair.start" => serialize_val(
            node.pair_start(PairStartOptions::from_value(params))
                .await
                .map_err(String::from)?,
        ),
        "pair.cancel" => serialize_val(node.pair_cancel(&text_or("reason", "cancelled")).await),
        "pair.accept" => serialize_val(
            node.pair_accept(PairAcceptOptions::from_value(params))
                .await
                .map_err(String::from)?,
        ),
        "pair.approve" => serialize_val(
            node.pair_approve(&text_or("requestId", ""))
                .await
                .map_err(String::from)?,
        ),
        "pair.deny" => serialize_val(
            node.pair_deny(&text_or("requestId", ""), &text_or("reason", "denied"))
                .await
                .map_err(String::from)?,
        ),
        "pair.join" => {
            let opts = if params.is_null() {
                PairJoinOptions::default()
            } else {
                serde_json::from_value(params.clone()).map_err(|e| e.to_string())?
            };
            serialize_val(node.pair_join(opts).await?)
        }
        other => Err(format!("Unknown control method {other}")),
    }
}

async fn dispatch_external(
    api: &Api<CoreNode>,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    let external = api
        .options_ref()
        .external
        .as_ref()
        .ok_or_else(|| "External streaming unavailable on this peer".to_owned())?;
    match method {
        "external.config.get" => Ok(external.get_config()),
        "external.config.put" => {
            let res = external
                .update_config(params)
                .await
                .map_err(|e| e.message)?;
            api.notify_update();
            Ok(res)
        }
        "external.test" => {
            serialize_val(external.test_target(params).await.map_err(|e| e.message)?)
        }
        "external.search" => {
            let mut res = external
                .search_streams(params)
                .await
                .map_err(|e| e.message)?;
            res.peartube_hits = crate::external::unified::format_peartube_hits(
                &res.peartube.library,
                &res.peartube.global,
            );
            serialize_val(res)
        }
        "external.resolve" => {
            let cid = str_field(&params, "candidateId");
            let avoid = str_field(&params, "avoidProvider");
            serialize_val(
                external
                    .resolve_candidate_with_options(cid, (!avoid.is_empty()).then_some(avoid))
                    .await
                    .map_err(|e| e.message)?,
            )
        }
        "external.refresh" => {
            let tok = str_field(&params, "token");
            let force = params.get("force").and_then(Value::as_bool).unwrap_or(true);
            serialize_val(
                external
                    .refresh_stream(tok, force)
                    .await
                    .map_err(|e| e.message)?,
            )
        }
        "external.play" => {
            serialize_val(external.resolve_play(params).await.map_err(|e| e.message)?)
        }
        "external.prewarm" => serialize_val(external.prewarm_play(params).await),
        "external.save" => {
            let res = external
                .save_to_peartube_with_origin(params, None)
                .await
                .map_err(|e| e.message)?;
            api.notify_update();
            serialize_val(res)
        }
        "catalog.browse" => {
            let browse = crate::external::catalog::CatalogBrowseQuery {
                media_type: str_field(&params, "type").to_owned(),
                list: params
                    .get("list")
                    .or_else(|| params.get("catalog"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                genre: str_field(&params, "genre").to_owned(),
                query: params
                    .get("q")
                    .or_else(|| params.get("query"))
                    .or_else(|| params.get("search"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                skip: params.get("skip").and_then(Value::as_u64).unwrap_or(0),
            };
            serialize_val(external.browse_catalog(browse).await)
        }
        "catalog.title" => {
            let id = str_field(&params, "id");
            let type_hint = str_field(&params, "type");
            serialize_val(
                external
                    .title_detail(id, type_hint)
                    .await
                    .map_err(|e| e.message)?,
            )
        }
        "catalog.similar" => {
            use crate::external::similar::{SimilarQuery, number_json};
            let id = str_field(&params, "id");
            let number = |name: &str| number_json(params.get(name));
            let query =
                SimilarQuery::new(str_field(&params, "type"), number("skip"), number("limit"));
            serialize_val(
                external
                    .similar_catalog(id, query)
                    .await
                    .map_err(|e| e.message)?,
            )
        }
        other => Err(format!("Unknown external method {other}")),
    }
}

fn build_meta_segments_url(params: &Value) -> String {
    let raw_imdb = params
        .get("imdbId")
        .or_else(|| params.get("imdb_id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let imdb_id = encode_uri_component(raw_imdb);
    let mut url = format!("/v1/meta/segments?imdbId={imdb_id}");
    if let Some(is_movie) = params.get("isMovie").or_else(|| params.get("is_movie"))
        && !is_movie.is_null()
    {
        let val = match is_movie {
            Value::Bool(true) => "1".to_owned(),
            Value::Bool(false) => "0".to_owned(),
            Value::Number(n) if n.as_u64() == Some(1) || n.as_f64() == Some(1.0) => "1".to_owned(),
            Value::String(s) => s.clone(),
            _ => "0".to_owned(),
        };
        url.push_str("&isMovie=");
        url.push_str(&encode_uri_component(&val));
    }
    for key in ["season", "episode"] {
        if let Some(v) = params.get(key)
            && !v.is_null()
        {
            let val = match v {
                Value::Number(n) => {
                    if let Some(u) = n.as_u64() {
                        u.to_string()
                    } else if let Some(f) = n.as_f64()
                        && f.is_finite()
                        && f.fract() == 0.0
                        && (1.0..=9999.0).contains(&f)
                    {
                        format!("{}", f as u32)
                    } else {
                        "invalid".to_owned()
                    }
                }
                Value::String(s) => s.clone(),
                _ => "invalid".to_owned(),
            };
            url.push('&');
            url.push_str(key);
            url.push('=');
            url.push_str(&encode_uri_component(&val));
        }
    }
    url
}

async fn dispatch_meta(api: &Api<CoreNode>, method: &str, params: Value) -> Result<Value, String> {
    let (http_method, path_and_query, body) = match method {
        "meta.sources.list" => (Method::GET, "/v1/meta/sources".to_owned(), None),
        "meta.sources.add" => (Method::POST, "/v1/meta/sources".to_owned(), Some(params)),
        "meta.sources.delete" => {
            let key = encode_uri_component(str_field(&params, "key"));
            (Method::DELETE, format!("/v1/meta/sources/{key}"), None)
        }
        "meta.search" => {
            let q = encode_uri_component(
                params
                    .get("q")
                    .or_else(|| params.get("query"))
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
            );
            let mut url = format!("/v1/meta/search?q={q}");
            if let Some(kind) = params
                .get("kind")
                .or_else(|| params.get("type"))
                .and_then(Value::as_str)
                && !kind.is_empty()
            {
                url.push_str("&kind=");
                url.push_str(&encode_uri_component(kind));
            }
            if let Some(limit) = params.get("limit").and_then(Value::as_u64) {
                url.push_str(&format!("&limit={limit}"));
            }
            (Method::GET, url, None)
        }
        "meta.card" => {
            let id = encode_uri_component(str_field(&params, "id"));
            (Method::GET, format!("/v1/meta/card/{id}"), None)
        }
        "meta.detail" => {
            let id = encode_uri_component(str_field(&params, "id"));
            (Method::GET, format!("/v1/meta/detail/{id}"), None)
        }
        "meta.list" => {
            let kind = encode_uri_component(str_field(&params, "kind"));
            let slug = encode_uri_component(str_field(&params, "slug"));
            (Method::GET, format!("/v1/meta/list/{kind}/{slug}"), None)
        }
        "meta.cache" => (Method::POST, "/v1/meta/cache".to_owned(), Some(params)),
        "meta.segments" => (Method::GET, build_meta_segments_url(&params), None),
        other => return Err(format!("Unknown meta method {other}")),
    };
    let url = Url::parse(&format!("http://ipc.local{path_and_query}"))
        .map_err(|e| format!("Invalid meta route: {e}"))?;
    let node = api.node();
    let opts = api.options_ref();
    let notify = || api.notify_update();
    let ctx = MetaRouteCtx {
        method: &http_method,
        url: &url,
        has_node: node.is_some(),
        private_routing: node.as_ref().is_some_and(|n| n.private_routing()),
        meta: node.as_ref().map(|n| Arc::clone(n.meta())),
        p2p_only_fn: opts.p2p_only_metadata.as_ref(),
        settings: api.settings_handle(),
        introdb: opts.introdb.as_ref(),
        segments_coordinator: api.segments_coordinator(),
        on_meta_sources_changed: opts.on_meta_sources_changed.as_ref(),
        on_meta_source_removed: opts.on_meta_source_removed.as_ref(),
        notify_update: &notify,
    };
    Ok(handle_meta_api_route(&ctx, body)
        .await
        .map_err(|e| e.message().to_owned())?
        .unwrap_or(Value::Null))
}

async fn dispatch_chromecast(
    api: &Api<CoreNode>,
    method: &str,
    mut params: Value,
) -> Result<Value, String> {
    let chromecast = api
        .chromecast_handle()
        .ok_or_else(|| "Chromecast unavailable on this peer".to_owned())?;
    match method {
        "chromecast.devices" => Ok(json!({ "devices": chromecast.devices() })),
        "chromecast.discover" => {
            let timeout_ms = params.get("timeoutMs").and_then(Value::as_u64);
            Ok(json!({ "devices": chromecast.discover(timeout_ms).await }))
        }
        "chromecast.status" => Ok(chromecast.status().await),
        "chromecast.play" => {
            api.enrich_chromecast_play(&mut params);
            chromecast
                .play(&params, None)
                .await
                .map_err(|e| e.to_json_body().to_string())
        }
        "chromecast.control" => chromecast.control(&params).await.map_err(|(_, msg)| msg),
        "chromecast.stop" => chromecast.stop(&params).await.map_err(|(_, msg)| msg),
        other => Err(format!("Unknown chromecast method {other}")),
    }
}
