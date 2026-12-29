//! Adapters connecting `ExternalHost` and `Acquirer` to `CoreNode` and `peartube-torrent`.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use futures_util::future::BoxFuture;
use serde_json::Value;

use crate::acquire::{
    Acquirer, AddJob, HttpOpen, SourceError, SourceRequest, SourceResponse, SourceSpec,
};
use crate::app_settings::{js_string, js_truthy};
use crate::node::Node;
use crate::node::account::AccountState;
use crate::node::api::{Entry, OpenUri, SearchOptions};
use crate::node::core::CoreNode;
use crate::node::network::HomeRelayEndpoint;
use crate::search::PlayRows;
use crate::settings::CINEMETA_URL;

use super::home_relay::HomeRelayConnection;
use super::{ExternalAcquirer, ExternalHost, ExternalMeta, ExternalNode, ExternalSettings, lock};

/// Exposes [`CoreNode`] to [`ExternalHost`] without creating module cycles.
pub struct CoreExternalNode(pub Arc<CoreNode>);

impl ExternalNode for CoreExternalNode {
    fn search<'a>(
        &'a self,
        id: Option<&'a str>,
        options: SearchOptions,
    ) -> BoxFuture<'a, Result<Vec<Entry>, String>> {
        Box::pin(async move { self.0.search(id, options).await.map_err(|e| e.to_string()) })
    }

    fn search_global<'a>(
        &'a self,
        query: &'a str,
        id: Option<&'a str>,
        limit: usize,
        background: bool,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
        let mode = if background {
            crate::search::SearchMode::Prewarm
        } else {
            crate::search::SearchMode::Foreground
        };
        let id_val = id.map(|s| Value::String(s.to_owned()));
        Box::pin(async move {
            self.0
                .search_global_with_mode(query, id_val.as_ref(), limit, mode)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn search_for_play<'a>(
        &'a self,
        query: &'a str,
        id: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<PlayRows, String>> {
        Box::pin(async move {
            let search = self.0.global_search();
            search.search_for_play(query, id, limit).await
        })
    }

    fn open_uri<'a>(
        &'a self,
        uri: &'a str,
        join_source: bool,
    ) -> BoxFuture<'a, Result<OpenUri, String>> {
        Box::pin(async move {
            self.0
                .open_uri(uri, join_source)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn private_routing(&self) -> bool {
        self.0.private_routing()
    }

    fn meta(&self) -> Option<Arc<dyn ExternalMeta>> {
        Some(self.0.meta().clone() as Arc<dyn ExternalMeta>)
    }

    fn vault_locked(&self) -> BoxFuture<'static, bool> {
        let node = Arc::clone(&self.0);
        Box::pin(async move { node.vault_status().await.locked })
    }

    fn committed_account_generation(&self) -> Option<u64> {
        self.0.committed_account_generation()
    }

    fn account_state(&self) -> BoxFuture<'static, Result<AccountState, String>> {
        let node = Arc::clone(&self.0);
        Box::pin(async move { node.account_state().await.map_err(|e| e.to_string()) })
    }

    fn account_state_committed(
        &self,
        expected_generation: u64,
    ) -> BoxFuture<'static, Result<AccountState, String>> {
        let node = Arc::clone(&self.0);
        Box::pin(async move {
            node.account_state_committed(expected_generation)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn account_put(&self, key: String, value: Value) -> BoxFuture<'static, Result<(), String>> {
        let node = Arc::clone(&self.0);
        Box::pin(async move {
            node.account_put(&key, value)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string())
        })
    }

    fn account_put_committed(
        &self,
        expected_generation: u64,
        key: String,
        value: Value,
    ) -> BoxFuture<'static, Result<(), String>> {
        let node = Arc::clone(&self.0);
        Box::pin(async move {
            node.account_put_committed(expected_generation, &key, value)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string())
        })
    }

    fn publish_magnets<'a>(
        &'a self,
        records: Vec<crate::magnet_index::MagnetRecord>,
        strict: bool,
    ) -> BoxFuture<'a, Result<crate::magnet_index::PublishStats, String>> {
        Box::pin(async move { self.0.publish_magnets(records, strict).await })
    }

    fn search_magnets<'a>(
        &'a self,
        query: crate::magnet_index::MagnetQuery,
    ) -> BoxFuture<'a, Result<Vec<crate::magnet_index::MagnetHit>, String>> {
        Box::pin(async move { self.0.search_magnets(query).await })
    }

    fn serve_magnet_index(&self, enabled: bool) {
        self.0.serve_magnet_index(enabled);
    }

    fn lan_address(&self) -> Option<(String, u16)> {
        let lan = self.0.net().lan_endpoint()?;
        Some((lan.host, lan.port))
    }

    fn connect_home_relay(
        &self,
        relay: HomeRelayEndpoint,
        link: tokio::sync::watch::Receiver<()>,
    ) -> BoxFuture<'_, Option<HomeRelayConnection>> {
        let net = self.0.net();
        Box::pin(async move {
            let connection = net.connect_home_relay(relay, link).await?;
            let mux = connection.mux().clone();
            let ours = net.is_home_connection(&connection);
            Some(HomeRelayConnection {
                key: connection.peer_key(),
                closed: Box::pin(async move { mux.closed().await }),
                close: Box::new(move || {
                    if ours {
                        connection.close();
                    }
                }),
            })
        })
    }

    fn identity(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }
}

/// Exposes [`Acquirer`] to [`ExternalHost::save_to_peartube`].
pub struct CoreExternalAcquirer(pub Acquirer<CoreNode>);

impl ExternalAcquirer for CoreExternalAcquirer {
    fn add<'a>(&'a self, request: Value) -> BoxFuture<'a, Result<Value, String>> {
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
            self.0.add(job).map_err(|e| e.to_string())
        })
    }
}

/// Shared live settings view for [`ExternalHost`].
pub struct LiveExternalSettings {
    p2p_only_metadata: Arc<AtomicBool>,
    cinemeta_url: Arc<Mutex<String>>,
}

impl LiveExternalSettings {
    pub fn new(p2p_only_metadata: Arc<AtomicBool>, cinemeta_url: String) -> Arc<Self> {
        let url = if cinemeta_url.is_empty() {
            CINEMETA_URL.to_owned()
        } else {
            cinemeta_url
        };
        Arc::new(Self {
            p2p_only_metadata,
            cinemeta_url: Arc::new(Mutex::new(url)),
        })
    }

    pub fn set_cinemeta_url(&self, url: &str) {
        let next = if url.is_empty() { CINEMETA_URL } else { url };
        *lock(&self.cinemeta_url) = next.to_owned();
    }
}

impl ExternalSettings for LiveExternalSettings {
    fn cinemeta_url(&self) -> String {
        lock(&self.cinemeta_url).clone()
    }

    fn p2p_only_metadata(&self) -> bool {
        self.p2p_only_metadata.load(Ordering::Acquire)
    }
}

/// [`HttpOpen`] decorator intercepting internal `http://peartube.internal/external/stream/<token>`
/// URLs for [`ExternalHost::save_to_peartube`] while forwarding all real URLs to `fallback`.
pub struct ExternalHttpOpen<F> {
    external: Weak<ExternalHost>,
    fallback: F,
}

impl<F> ExternalHttpOpen<F> {
    pub fn new(external: Weak<ExternalHost>, fallback: F) -> Self {
        Self { external, fallback }
    }
}

impl<F: HttpOpen + Clone + 'static> HttpOpen for ExternalHttpOpen<F> {
    fn open(
        &self,
        request: SourceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<SourceResponse, SourceError>> + Send>> {
        if ExternalHost::is_internal_stream_url(&request.url) {
            let external = self.external.clone();
            return Box::pin(async move {
                let Some(host) = external.upgrade() else {
                    return Err(SourceError {
                        message: "External host shut down".to_owned(),
                        status: Some(503),
                        retry_after: None,
                    });
                };
                let fut = host.open_acquire_stream(&request.url, &request.headers);
                if request.timeout.is_zero() {
                    fut.await
                } else {
                    tokio::time::timeout(request.timeout, fut)
                        .await
                        .map_err(|_| SourceError {
                            message: "Torrent stream open timed out".to_owned(),
                            status: Some(504),
                            retry_after: None,
                        })?
                }
            });
        }
        self.fallback.open(request)
    }
}
