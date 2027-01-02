//! The app's single HTTP surface (`src/http.js`), ported for relays and local client daemons.
//!
//! One server answers the `/v1` JSON API, the SSE event stream, the same-origin blob proxy, the
//! Stremio v3 addon documents and the M3U playlist. Node work goes through the [`Node`] trait;
//! everything the app keeps outside a node (settings, acquire jobs, the mirror host, cast, art
//! lookups) arrives as hooks on [`Options`].

use std::collections::HashMap;
use std::convert::Infallible;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{FutureExt, StreamExt};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Empty, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Map, Number, Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use url::Url;

use crate::art::{self, CINEMETA_URL};
use crate::cast::chromecast::ChromecastPlayError;
use crate::cast::source_resolver::{FormatCandidate, candidate_from_media_info};
use crate::mirror::sources::{OnSource, SearchReply, SourcePart};
use crate::node::Node;
use crate::node::api::{Announce, Entry, SearchOptions, Source, SourceSpec, Status};
use crate::protocol::{
    clean_text, encode_uri_component, ipv6_groups, is_media_file, js_trim, parse_uri, safe_equal,
};
use crate::providers::youtube::Picture;
use crate::resolution::{MediaInfo, VideoSize, media_info, resolution_label};
use crate::settings::Settings;

/// `MAX_BODY`: the largest JSON request body the app reads.
pub const MAX_BODY: usize = 64 * 1024;
/// A stream whose header gave no resolution is tried again after ten minutes.
const RESOLUTION_RETRY: Duration = Duration::from_secs(600);
/// Sniffed download formats kept before the map is cleared.
const DOWNLOAD_CACHE_MAX: usize = 512;
/// `readStream`'s budget for the bytes it asks the blob server for.
const STREAM_TIMEOUT: Duration = Duration::from_secs(4);

/// Every response body the API writes; a channel body keeps SSE and proxied video streaming.
pub type Body = UnsyncBoxBody<Bytes, io::Error>;

type HttpClient = Client<HttpConnector, Full<Bytes>>;

static CLIENT: LazyLock<HttpClient> =
    LazyLock::new(|| Client::builder(TokioExecutor::new()).build_http());

/// A failure that answers with `{"error": message}` (or a structured JSON `body`); the status is
/// the app's `err.status || 400`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpError {
    status: u16,
    message: String,
    body: Option<Value>,
}

impl HttpError {
    pub fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            body: None,
        }
    }

    pub fn with_body(status: u16, message: impl Into<String>, body: Value) -> Self {
        Self {
            status,
            message: message.into(),
            body: Some(body),
        }
    }

    pub fn status(&self) -> u16 {
        self.status
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for HttpError {}

/// Where the node's blob server listens. `host` is what the node advertises; `0.0.0.0`/`::`
/// mean loopback, the way the app rewrites them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobAddr {
    pub host: String,
    pub port: u16,
}

impl BlobAddr {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }

    fn host(&self) -> &str {
        match self.host.trim() {
            "" | "0.0.0.0" | "::" => "127.0.0.1",
            host => host,
        }
    }
}

/// Which Cinemeta image an art lookup wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Art {
    Poster,
    Backdrop,
    Logo,
}

/// `state.posterUrl` / `state.backdropUrl` / `state.logoUrl`: an IMDb id to a Cinemeta image URL.
pub type ArtLookup = Arc<dyn Fn(String) -> BoxFuture<'static, Option<String>> + Send + Sync>;
/// `state.applySettings(changed)`: an apply error becomes a warning on the saved settings.
pub type ApplySettings =
    Arc<dyn Fn(Vec<String>) -> BoxFuture<'static, Result<(), String>> + Send + Sync>;
/// `state.restart()`: an unsuccessful reopen or guard step keeps its error for the HTTP response.
pub type Restart = Arc<dyn Fn() -> BoxFuture<'static, Result<(), HttpError>> + Send + Sync>;
/// `state.recoverMnemonic(mnemonic, alias)`.
pub type RecoverMnemonic =
    Arc<dyn Fn(String, String) -> BoxFuture<'static, Result<Value, HttpError>> + Send + Sync>;
/// `state.identify(link)`.
pub type Identify =
    Arc<dyn Fn(String) -> BoxFuture<'static, Result<Value, HttpError>> + Send + Sync>;

/// Finish the node change even if the client that requested it disconnects.
pub(crate) async fn finish_node_change<T: Send + 'static>(
    change: impl Future<Output = T> + Send + 'static,
) -> Result<T, HttpError> {
    tokio::spawn(change)
        .await
        .map_err(|error| HttpError::new(500, error.to_string()))
}

/// The app's `metahub(kind, size)` lookups, which read Cinemeta through [`crate::art`].
pub fn cinemeta_lookup(base: &str, art: Art) -> ArtLookup {
    cinemeta_lookup_with(base, art, crate::ssrf::private_urls_allowed())
}

pub fn cinemeta_lookup_with(base: &str, art: Art, allow_private: bool) -> ArtLookup {
    let base = base.to_owned();
    Arc::new(move |imdb: String| {
        let base = base.clone();
        Box::pin(async move {
            match art {
                Art::Poster => art::poster_url_with(&base, &imdb, allow_private).await,
                Art::Backdrop => art::backdrop_url_with(&base, &imdb, allow_private).await,
                Art::Logo => art::logo_url_with(&base, &imdb, allow_private).await,
            }
        })
    })
}

/// The default art lookups: Cinemeta's small poster and medium backdrop.
pub fn metahub_lookups(art_base: &str) -> (ArtLookup, ArtLookup) {
    (
        cinemeta_lookup(art_base, Art::Poster),
        cinemeta_lookup(art_base, Art::Backdrop),
    )
}

/// A Cinemeta base URL, exported for callers that do not carry their own.
pub fn cinemeta_base() -> &'static str {
    CINEMETA_URL
}

/// `state.acquirer`: background downloads the `/v1/acquire` and `/v1/jobs` routes drive.
pub trait Acquirer: Send + Sync {
    fn add<'a>(&'a self, request: Value) -> BoxFuture<'a, Result<Value, HttpError>>;
    /// The job list, as `acquirer.list()` returns it.
    fn list(&self) -> Value;
    /// One job, or `null`.
    fn get(&self, id: &str) -> Value;
    /// The cancel result, or `null`. An error means that `jobs.json` could not hold the change, and
    /// the job stays as it was.
    fn cancel(&self, id: &str) -> Result<Value, HttpError>;
    /// `acquirer.kick?.()`: end the wait of every failed announce. An acquirer without one does nothing.
    fn kick(&self) {}
}

/// `state.mirror`: the plugin host behind `/v1/plugins`, `/v1/mirror` and `/v1/providers`, whose
/// providers' mirrors are listed with the acquirer's jobs under `/v1/jobs`.
pub trait Mirror: Send + Sync {
    fn list(&self) -> Value;
    fn run<'a>(
        &'a self,
        plugin: &'a str,
        payload: Value,
    ) -> BoxFuture<'a, Result<Value, HttpError>>;
    /// Take the current host before reading a search body. The relay can reopen while serving HTTP.
    fn source_search(self: Arc<Self>) -> Result<Arc<dyn SourceSearch>, HttpError>;
    /// `searchProvider`, `browseProvider` or `mirrorProvider`, of the provider `name`.
    fn provider<'a>(
        &'a self,
        call: ProviderCall,
        name: &'a str,
        payload: Value,
    ) -> BoxFuture<'a, Result<Value, HttpError>>;
    /// `listProviderJobs()`.
    fn provider_jobs(&self) -> Vec<Value>;
    /// `getProviderJob(id)`.
    fn provider_job(&self, id: &str) -> Option<Value>;
    /// `cancelProviderJob(id)`.
    fn cancel_provider_job(&self, id: &str) -> Option<Value>;
    /// `retryProviderJob(id)`: restart a failed durable provider job keeping partial progress.
    fn retry_provider_job(&self, _id: &str) -> Option<Value> {
        None
    }
    /// `wakeProviderJobs()`: wake backing-off or transient-failed provider jobs immediately.
    fn wake_provider_jobs(&self) -> usize {
        0
    }
    /// `forgetImported(gone)`: after announces were removed, what became of the file each
    /// `(id, sha256)` was imported from, as `id/sha256` with `deleted` or `kept`.
    fn forget_imported<'a>(
        &'a self,
        gone: Vec<(String, String)>,
    ) -> BoxFuture<'a, Vec<(String, &'static str)>>;
    /// `providerThumb(name, id)`: a source result's picture, as its content type and its bytes.
    fn provider_thumb<'a>(
        &'a self,
        name: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Picture>, HttpError>>;
}

/// A search on the host that was open when the owner made the request.
pub trait SourceSearch: Send + Sync {
    fn search<'a>(
        &'a self,
        query: Value,
        on_source: Option<OnSource<'a>>,
    ) -> BoxFuture<'a, Result<SearchReply, HttpError>>;
}

/// What `/v1/providers/<name>/…` asks of a provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderCall {
    Search,
    Browse,
    Mirror,
}

/// The cast stack the API server forwards `/v1/cast/*` to. The cast controller owns every one of
/// these; the API server only decides which routes reach it.
pub trait CastBridge: Send + Sync {
    fn status(&self) -> Value;
    fn pair_receiver<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, HttpError>>;
    fn remove_receiver(&self, id: &str) -> Value;
    fn cast_play<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, HttpError>>;
    fn cast_control<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, HttpError>>;
    fn cast_stop<'a>(&'a self, params: &'a Value) -> BoxFuture<'a, Result<Value, HttpError>>;
}

/// Creator discovery and feed bridge for `/v1/discover/*`.
pub trait DiscoverBridge: Send + Sync {
    fn list_creators(&self) -> Value;
    fn follow_creator<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>>;
    fn unfollow_creator(&self, id: &str) -> Result<Value, HttpError>;
    fn feed<'a>(
        &'a self,
        source: String,
        creator: String,
        refresh: bool,
        limit: usize,
    ) -> BoxFuture<'a, Result<Value, HttpError>>;
    fn browse<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>>;
    fn thumb<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Option<Picture>, HttpError>>;
    /// True for the thumb token of a storyboard sheet. A sheet is optional clearnet egress, so
    /// the API refuses it while a privacy mode is on.
    fn is_storyboard_sheet_token(&self, token: &str) -> bool {
        let _ = token;
        false
    }
    fn watch<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        let _ = payload;
        Box::pin(async {
            Err(HttpError::new(
                404,
                "Discover watch unavailable on this peer",
            ))
        })
    }
    fn resolve_audio<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        let _ = payload;
        Box::pin(async {
            Err(HttpError::new(
                404,
                "Discover audio unavailable on this peer",
            ))
        })
    }
    fn channel<'a>(&'a self, payload: Value) -> BoxFuture<'a, Result<Value, HttpError>> {
        let _ = payload;
        Box::pin(async {
            Err(HttpError::new(
                404,
                "Discover channel unavailable on this peer",
            ))
        })
    }
    fn stream<'a>(
        &'a self,
        method: &'a Method,
        token: &'a str,
        range: Option<&'a str>,
    ) -> BoxFuture<'a, crate::external::proxy::StreamProxyResponse> {
        let _ = (method, token, range);
        Box::pin(async {
            crate::external::proxy::StreamProxyResponse::json_error(
                404,
                "Discover streaming unavailable on this peer",
            )
        })
    }
    fn subtitle<'a>(
        &'a self,
        method: &'a Method,
        token: &'a str,
    ) -> BoxFuture<'a, crate::external::proxy::StreamProxyResponse> {
        let _ = (method, token);
        Box::pin(async {
            crate::external::proxy::StreamProxyResponse {
                status: 404,
                headers: Vec::new(),
                body: crate::external::proxy::ProxyBody::Empty,
            }
        })
    }
    fn describe_stream_token(
        &self,
        token: &str,
    ) -> Option<crate::discover_video::StreamTokenMetadata> {
        let _ = token;
        None
    }
}

/// Everything the app reads off `state` besides the node.
#[derive(Default)]
pub struct Options {
    /// `PEARTUBE_API_TOKEN`: when set, writes and settings reads need `Authorization: Bearer`.
    pub api_token: Option<String>,
    /// `state.fallbackStatus`: the status answered with before a node exists.
    pub fallback_status: Option<Value>,
    /// `state.extraStatus`: fields merged over the node status (`lan`, `apiUrl`, `lanStats`).
    pub extra_status: Option<Arc<dyn Fn() -> Value + Send + Sync>>,
    /// `state.fallbackJobs`: jobs answered with when no acquirer is attached.
    pub fallback_jobs: Option<Arc<dyn Fn() -> Value + Send + Sync>>,
    /// `state.settings`: the relay settings the `/v1/settings` routes read and write, shared
    /// with the relay that opens the node from them.
    pub settings: Option<Arc<tokio::sync::Mutex<Settings>>>,
    /// `state.applySettings(changed)`.
    pub apply_settings: Option<ApplySettings>,
    /// `state.restart`: reopens the node for the settings a restart applies, then runs the
    /// guard step.
    pub restart: Option<Restart>,
    /// `state.recoverMnemonic(mnemonic, alias)`.
    pub recover_mnemonic: Option<RecoverMnemonic>,
    /// `state.identify(link)`.
    pub identify: Option<Identify>,
    /// `state.onSourcesChanged(sources)`.
    pub on_sources_changed: Option<Arc<dyn Fn(Vec<Source>) + Send + Sync>>,
    /// `state.p2pOnlyMetadata()`: fallback flag used when no node/meta store is attached yet.
    pub p2p_only_metadata: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// `state.onMetaSourcesChanged(sources)`: persists subscribed metadata channels.
    pub on_meta_sources_changed: Option<crate::meta_http::OnMetaSourcesChanged>,
    /// Optional hook invoked after `DELETE /v1/meta/sources/<key>` with the removed key.
    pub on_meta_source_removed: Option<crate::meta_http::OnMetaSourceRemoved>,
    /// Optional IntroDB lookup override (base URL, timeout, private-URL allowlist for host tests).
    pub introdb: Option<crate::meta_segments::IntroDbConfig>,
    /// `state.posterUrl`, `state.backdropUrl` and `state.logoUrl`.
    pub poster: Option<ArtLookup>,
    pub backdrop: Option<ArtLookup>,
    pub logo: Option<ArtLookup>,
    /// The node's blob server, for `/v1/blob`, artwork-adjacent stream reads and resolutions.
    pub blob: Option<BlobAddr>,
    /// `state.tls.ca`, served at `/ca.crt`.
    pub tls_ca: Option<Bytes>,
    /// Where the packaged player lives: `index.html` and the two `/web/` assets.
    pub web_dir: Option<PathBuf>,
    pub acquirer: Option<Arc<dyn Acquirer>>,
    pub mirror: Option<Arc<dyn Mirror>>,
    pub cast: Option<Arc<dyn CastBridge>>,
    pub chromecast: Option<Arc<crate::cast::chromecast::ChromecastManager>>,
    pub discover: Option<Arc<dyn DiscoverBridge>>,
    pub external: Option<Arc<crate::external::ExternalHost>>,
}

enum ServerControl {
    Suspend(oneshot::Sender<()>),
    Resume(oneshot::Sender<()>),
    Shutdown,
}

fn bind_reusable(addr: SocketAddr) -> io::Result<TcpListener> {
    let domain = if addr.is_ipv4() {
        socket2::Domain::IPV4
    } else {
        socket2::Domain::IPV6
    };
    let socket = socket2::Socket::new(domain, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    TcpListener::from_std(socket.into())
}

/// A running API server: its address, its event subscribers and its accept task.
pub struct ApiServer {
    addr: SocketAddr,
    sse: Arc<Mutex<Vec<mpsc::Sender<Bytes>>>>,
    suspended: Arc<AtomicBool>,
    control: mpsc::UnboundedSender<ServerControl>,
    accept: tokio::task::JoinHandle<()>,
}

impl ApiServer {
    /// The URL the app hands to its UI and its log line.
    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn is_suspended(&self) -> bool {
        self.suspended.load(Ordering::Acquire)
    }

    /// `srv.notify(event)`: one `data: {"event":…}` frame to every open `/v1/events` client.
    pub fn notify(&self, event: &str) {
        broadcast(&self.sse, event);
    }

    /// Suspends the HTTP listener, closes SSE clients, and aborts all active/idle connections.
    ///
    /// Returns an owned `'static` future so callers holding a mutex around `ApiServer` can
    /// drop the lock before awaiting.
    pub fn suspend(&self) -> impl std::future::Future<Output = ()> + Send + 'static + use<> {
        let control = self.control.clone();
        async move {
            let (tx, rx) = oneshot::channel();
            if control.send(ServerControl::Suspend(tx)).is_ok()
                && tokio::time::timeout(Duration::from_secs(2), rx)
                    .await
                    .is_err()
            {
                eprintln!("http: ApiServer::suspend timed out waiting for listener ack");
            }
        }
    }

    /// Resumes the HTTP listener on its original address after [`Self::suspend`].
    pub fn resume(&self) -> impl std::future::Future<Output = ()> + Send + 'static + use<> {
        let control = self.control.clone();
        async move {
            let (tx, rx) = oneshot::channel();
            if control.send(ServerControl::Resume(tx)).is_ok()
                && tokio::time::timeout(Duration::from_secs(2), rx)
                    .await
                    .is_err()
            {
                eprintln!("http: ApiServer::resume timed out waiting for listener ack");
            }
        }
    }

    pub async fn close(self) {
        let _sent = self.control.send(ServerControl::Shutdown).is_ok();
        self.accept.abort();
        let _ = self.accept.await;
        let mut clients = self.sse.lock().unwrap_or_else(|e| e.into_inner());
        for client in clients.drain(..) {
            let _ = client.try_send(Bytes::new());
        }
    }
}

/// One cached stream media header: its info, or the retry deadline for a file that gave none.
struct CachedMedia {
    at: Instant,
    info: Option<Option<MediaInfo>>,
    shared: futures_util::future::Shared<BoxFuture<'static, Option<MediaInfo>>>,
}

/// The API server and its request state.
pub struct Api<N: Node> {
    node: Mutex<Option<Arc<N>>>,
    options: Options,
    settings: Option<Arc<tokio::sync::Mutex<Settings>>>,
    media_infos: Mutex<Vec<(String, CachedMedia)>>,
    downloads: Mutex<HashMap<String, (String, String)>>,
    /// `state.node.blobServer`: where `/v1/blob` proxies; the relay sets it on each open.
    blob: Mutex<Option<BlobAddr>>,
    /// `state.cast`: the cast stack, set when the node opens and cleared when it closes.
    cast: Mutex<Option<Arc<dyn CastBridge>>>,
    /// Google Cast (Chromecast) sender manager behind `/v1/chromecast/*`.
    chromecast: Mutex<Option<Arc<crate::cast::chromecast::ChromecastManager>>>,
    web_cache: Mutex<HashMap<String, (Bytes, String)>>,
    sse: Arc<Mutex<Vec<mpsc::Sender<Bytes>>>>,
    /// Client address -> (query, when) of its newest global search.
    global_searches: Mutex<HashMap<String, (String, std::time::Instant)>>,
    /// API-level single-flight & transient backoff coordinator for `/v1/meta/segments` and `meta.segments`.
    segments_coordinator: Arc<crate::meta_segments::SegmentsCoordinator>,
}

impl<N: Node> Api<N> {
    /// `createApi(state)` with no node yet; [`Api::set_node`] attaches one when it opens.
    pub fn new(mut options: Options) -> Self {
        let settings = options.settings.take();
        let blob = Mutex::new(options.blob.take());
        let cast = Mutex::new(options.cast.take());
        let chromecast = Mutex::new(options.chromecast.take());
        Self {
            node: Mutex::new(None),
            options,
            settings,
            blob,
            cast,
            chromecast,
            media_infos: Mutex::new(Vec::new()),
            downloads: Mutex::new(HashMap::new()),
            web_cache: Mutex::new(HashMap::new()),
            sse: Arc::new(Mutex::new(Vec::new())),
            global_searches: Mutex::new(HashMap::new()),
            segments_coordinator: crate::meta_segments::SegmentsCoordinator::new(),
        }
    }

    pub fn with_node(options: Options, node: Arc<N>) -> Self {
        let api = Self::new(options);
        api.set_node(node);
        api
    }

    /// The node once it is open; `None` answers the pre-start status and empty reads.
    pub fn set_node(&self, node: Arc<N>) {
        *self.node.lock().unwrap() = Some(node);
    }

    /// Back to the pre-start answers while the relay reopens its node (`state.node = null`).
    pub fn clear_node(&self) {
        *self.node.lock().unwrap() = None;
    }

    /// The blob server `/v1/blob` proxies to, `None` while no node serves blobs.
    pub fn set_blob(&self, blob: Option<BlobAddr>) {
        *self.blob.lock().unwrap() = blob;
    }

    /// `state.cast`: `None` while no node (and so no cast stack) is open, as the app's routes
    /// answer 404 until it exists.
    pub fn set_cast(&self, cast: Option<Arc<dyn CastBridge>>) {
        *self.cast.lock().unwrap_or_else(|e| e.into_inner()) = cast;
    }

    fn cast(&self) -> Option<Arc<dyn CastBridge>> {
        self.cast.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn set_chromecast(
        &self,
        chromecast: Option<Arc<crate::cast::chromecast::ChromecastManager>>,
    ) {
        *self.chromecast.lock().unwrap_or_else(|e| e.into_inner()) = chromecast;
    }

    fn chromecast(&self) -> Option<Arc<crate::cast::chromecast::ChromecastManager>> {
        self.chromecast
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn blob(&self) -> Option<BlobAddr> {
        self.blob.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Every stream URL the API hands out goes through `/v1/blob` on the address the client
    /// reached: one port for the relay, and clients that admit private addresses only for their
    /// configured add-on (MediaStorm) can play.
    fn request_origin(headers: &HeaderMap, remote: SocketAddr) -> Option<String> {
        let host = headers.get(header::HOST).and_then(|v| v.to_str().ok())?;
        let candidate = format!("{}://{host}", scheme(headers, remote));
        let parsed = Url::parse(&candidate).ok()?;
        (parsed.host_str().is_some()
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed.path() == "/"
            && parsed.query().is_none()
            && parsed.fragment().is_none())
        .then(|| parsed.origin().ascii_serialization())
    }

    fn via_api(&self, headers: &HeaderMap, remote: SocketAddr, entries: &mut [Entry]) {
        let host = headers.get(header::HOST).and_then(|v| v.to_str().ok());
        let (Some(host), true) = (host, self.blob().is_some()) else {
            return;
        };
        let origin = format!("{}://{host}/v1/blob", scheme(headers, remote));
        for entry in entries {
            if let Ok(stream) = Url::parse(&entry.stream_url) {
                let search = stream.query().map(|q| format!("?{q}")).unwrap_or_default();
                entry.stream_url = format!("{origin}{search}");
            }
        }
    }

    pub fn node(&self) -> Option<Arc<N>> {
        self.node.lock().unwrap().clone()
    }

    pub(crate) fn settings_handle(&self) -> Option<&Arc<tokio::sync::Mutex<Settings>>> {
        self.settings.as_ref()
    }

    pub(crate) fn options_ref(&self) -> &Options {
        &self.options
    }

    pub(crate) fn chromecast_handle(
        &self,
    ) -> Option<Arc<crate::cast::chromecast::ChromecastManager>> {
        self.chromecast()
    }

    /// `chromecast.play(payload)`: a library `key` plays the file of its entry; any other request
    /// names its own URL or formats.
    pub(crate) async fn play_chromecast(
        &self,
        chromecast: &crate::cast::chromecast::ChromecastManager,
        body: &mut Value,
        origin: Option<&str>,
    ) -> Result<Value, ChromecastPlayError> {
        let has_formats = ["formats", "streamingData", "adaptiveFormats"]
            .iter()
            .any(|name| body.get(name).is_some());
        let key = body
            .get("key")
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty() && !has_formats)
            .map(str::to_owned);
        let Some(key) = key else {
            self.enrich_chromecast_play_body(body);
            return chromecast.play(body, origin).await;
        };
        chromecast.check_target(body)?;
        let (file, title) = self.chromecast_library_file(&key, origin).await?;
        chromecast.play_library(body, origin, file, title).await
    }

    /// The `payload.key` part of `resolveChromecastMedia`: the entry's file at an address that the
    /// Chromecast reaches, with what the probe read from it. The Chromecast gets `/v1/blob` at the
    /// address the caller reached this API by, when that is a plain LAN address. Otherwise it gets
    /// the blob server's own link, which `play` relays on the LAN when it is a loopback one.
    ///
    /// As in the app, a private entry plays while this node can decrypt it: the route is the
    /// owner's. A locked one gives the probe nothing to read, so the gate refuses it.
    pub(crate) async fn chromecast_library_file(
        &self,
        key: &str,
        origin: Option<&str>,
    ) -> Result<(FormatCandidate, String), ChromecastPlayError> {
        let node = self
            .node()
            .ok_or_else(|| ChromecastPlayError::other(503, "Node is not ready"))?;
        let entry = node
            .find_entry(key)
            .await
            .map_err(|error| ChromecastPlayError::other(500, error.to_string()))?
            .and_then(|entry| serde_json::from_value::<Announce>(entry).ok())
            .filter(|entry| !entry.blobs.is_empty())
            .ok_or_else(|| ChromecastPlayError::other(404, "Library entry not found"))?;
        let stream_url = node.stream_url(&entry).await;
        let info = self.media_of(&stream_url).await;
        let lan_origin = origin.filter(|origin| {
            Url::parse(origin).is_ok_and(|url| {
                url.scheme() == "http"
                    && match url.host() {
                        Some(url::Host::Ipv4(ip)) => !ip.is_loopback(),
                        Some(url::Host::Ipv6(ip)) => !ip.is_loopback(),
                        _ => false,
                    }
            })
        });
        let query = Url::parse(&stream_url)
            .ok()
            .and_then(|url| url.query().map(str::to_owned));
        let url = match (lan_origin, query) {
            (Some(origin), Some(query)) => format!("{origin}/v1/blob?{query}"),
            _ => stream_url,
        };
        Ok((candidate_from_media_info(&url, info.as_ref()), entry.title))
    }

    pub(crate) fn notify_update(&self) {
        broadcast(&self.sse, "update");
    }

    pub(crate) fn fallback_p2p_only_flag(&self) -> bool {
        self.fallback_p2p_only()
    }

    /// `isClearnetMetaBlocked(state)`, read again on each call: true while private routing or
    /// P2P-only metadata is on, so optional clearnet requests are refused.
    pub(crate) fn clearnet_meta_blocked(&self) -> bool {
        let node = self.node();
        crate::meta_http::is_clearnet_meta_blocked(
            node.as_ref().is_some_and(|n| n.private_routing()),
            node.as_ref().and_then(|n| n.meta()).as_deref(),
            self.fallback_p2p_only(),
        )
    }

    /// `acquirer.list()` (or the fallback list) plus the providers' jobs: `GET /v1/jobs`.
    fn jobs(&self) -> Value {
        let mut jobs = match &self.options.acquirer {
            Some(acquirer) => acquirer.list(),
            None => self
                .options
                .fallback_jobs
                .as_ref()
                .map(|jobs| jobs())
                .unwrap_or_else(|| Value::Array(Vec::new())),
        };
        if let (Some(mirror), Value::Array(jobs)) = (&self.options.mirror, &mut jobs) {
            jobs.extend(mirror.provider_jobs());
        }
        jobs
    }

    /// `diagnosticsReport(state, extra)` over this API's node, acquirer and providers: the
    /// `GET /v1/diagnostics` reply, and the worker's `diagnostics` reply while the API runs.
    pub async fn diagnostics_report(&self, extra: Value) -> Value {
        let channel = match self.node() {
            Some(node) => Some(crate::diagnostics::channel(&node.status().await)),
            None => None,
        };
        let jobs = self.jobs();
        crate::diagnostics::report(channel, jobs.as_array().map_or(&[], Vec::as_slice), extra)
    }

    pub(crate) fn segments_coordinator(&self) -> &Arc<crate::meta_segments::SegmentsCoordinator> {
        &self.segments_coordinator
    }

    /// Binds `addr` and serves until [`ApiServer::close`].
    pub async fn bind(self, addr: SocketAddr) -> io::Result<ApiServer> {
        Arc::new(self).serve(addr).await
    }

    /// Binds `addr` and serves this shared API until [`ApiServer::close`]. The caller keeps the
    /// `Arc` to change the node.
    pub async fn serve(self: Arc<Self>, addr: SocketAddr) -> io::Result<ApiServer> {
        self.serve_with(addr, |stream| std::future::ready(Some(stream)))
            .await
    }

    /// [`Api::serve`] with a `handshake` that turns each accepted connection into the stream HTTP
    /// runs on, or `None` to drop it. The relay passes TLS for its second listener
    /// (`PEARTUBE_HTTPS_PORT`); this module names none, so the apps' engine links none.
    pub async fn serve_with<S, H, F>(
        self: Arc<Self>,
        addr: SocketAddr,
        handshake: H,
    ) -> io::Result<ApiServer>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
        H: Fn(TcpStream) -> F + Send + Sync + 'static,
        F: Future<Output = Option<S>> + Send + 'static,
    {
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let api = self;
        let handshake = Arc::new(handshake);
        let sse = Arc::clone(&api.sse);
        let suspended_flag = Arc::new(AtomicBool::new(false));
        let suspended_loop = Arc::clone(&suspended_flag);
        let (control, mut control_rx) = mpsc::unbounded_channel::<ServerControl>();
        // Dropped with the accept loop, which ends only at the server's close: the one end of
        // the requests in flight (see `answer`).
        let (open, open_rx) = watch::channel(());
        let accept = tokio::spawn(async move {
            let _open = open;
            let mut listener = Some(listener);
            let mut suspended = false;
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    cmd = control_rx.recv() => match cmd {
                        None | Some(ServerControl::Shutdown) => break,
                        Some(ServerControl::Suspend(ack)) => {
                            if !suspended {
                                suspended = true;
                                suspended_loop.store(true, Ordering::Release);
                                listener = None;
                                {
                                    let mut clients = api.sse.lock().unwrap_or_else(|e| e.into_inner());
                                    for client in clients.drain(..) {
                                        let _sent = client.try_send(Bytes::new()).is_ok();
                                    }
                                }
                                connections.abort_all();
                                while connections.join_next().await.is_some() {}
                            }
                            let _sent = ack.send(()).is_ok();
                        }
                        Some(ServerControl::Resume(ack)) => {
                            if suspended {
                                match bind_reusable(addr) {
                                    Ok(rebound) => {
                                        listener = Some(rebound);
                                        suspended = false;
                                        suspended_loop.store(false, Ordering::Release);
                                    }
                                    Err(err) => {
                                        eprintln!("http: failed to rebind {addr} on resume: {err}");
                                    }
                                }
                            }
                            let _sent = ack.send(()).is_ok();
                        }
                    },
                    accepted = async {
                        match listener.as_ref() {
                            Some(listener) => listener.accept().await,
                            None => std::future::pending().await,
                        }
                    }, if !suspended && listener.is_some() => {
                        let Ok((stream, remote)) = accepted else { continue };
                        let _ = stream.set_nodelay(true);
                        let api = Arc::clone(&api);
                        let handshake = Arc::clone(&handshake);
                        let open = open_rx.clone();
                        connections.spawn(async move {
                            let Some(stream) = handshake(stream).await else { return };
                            let service = service_fn(move |req| {
                                answer(Arc::clone(&api), req, remote, open.clone())
                            });
                            let http = hyper::server::conn::http1::Builder::new();
                            let _ = http.serve_connection(TokioIo::new(stream), service).await;
                        });
                    }
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        Ok(ApiServer {
            addr,
            sse,
            suspended: suspended_flag,
            control,
            accept,
        })
    }
}

/// Whether a request's handler has started the change it was asked for. Before that point a
/// client that goes away, or a suspend that cuts its connection, ends the handler. From that point
/// the handler runs to its end, as a running JS handler does, so an unfollow that removed its
/// record still closes and purges the channel. `handle` starts every write once its body is read,
/// except the few in [`starts_itself`]. A started handler can ask [`Start::client_left`].
#[derive(Default)]
struct Start(std::sync::atomic::AtomicU8);

impl Start {
    const WAITING: u8 = 0;
    const STARTED: u8 = 1;
    const LEFT: u8 = 2;
    const STARTED_THEN_LEFT: u8 = 3;

    /// Marks the start. `Err` when the client already left: the handler is being ended and must
    /// not begin.
    fn begin(&self) -> Result<(), HttpError> {
        match self.0.compare_exchange(
            Self::WAITING,
            Self::STARTED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) | Err(Self::STARTED | Self::STARTED_THEN_LEFT) => Ok(()),
            Err(_) => Err(HttpError::new(503, "The client went away")),
        }
    }

    /// The client went away: true when the handler had not started and may be ended.
    fn leave(&self) -> bool {
        let unstarted = self
            .0
            .compare_exchange(
                Self::WAITING,
                Self::LEFT,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        if !unstarted {
            self.0.store(Self::STARTED_THEN_LEFT, Ordering::Release);
        }
        unstarted
    }

    /// The client of a started handler went away.
    fn client_left(&self) -> bool {
        self.0.load(Ordering::Acquire) == Self::STARTED_THEN_LEFT
    }
}

/// Dropped with the wait for an answer: ends the handler if it has not started.
struct EndUnstarted {
    start: Arc<Start>,
    handler: tokio::task::AbortHandle,
}

impl Drop for EndUnstarted {
    fn drop(&mut self) {
        if self.start.leave() {
            self.handler.abort();
        }
    }
}

/// One request, answered by a task of its own, so that a handler past its [`Start`] outlives its
/// connection. Only the server's close ([`ApiServer::close`], which drops `open`'s sender) ends
/// a started handler.
fn answer<N: Node>(
    api: Arc<Api<N>>,
    req: Request<Incoming>,
    remote: SocketAddr,
    mut open: watch::Receiver<()>,
) -> impl Future<Output = Result<Response<Body>, Infallible>> + Send + 'static {
    let start = Arc::new(Start::default());
    let handler = tokio::spawn({
        let start = Arc::clone(&start);
        async move {
            tokio::select! {
                biased;
                // Nothing is ever sent: this ends when the sender drops.
                _ = open.changed() => error_response(StatusCode::SERVICE_UNAVAILABLE),
                response = api.handle(req, remote, &start) => response,
            }
        }
    });
    let ending = EndUnstarted {
        start,
        handler: handler.abort_handle(),
    };
    async move {
        let response = handler
            .await
            .unwrap_or_else(|_| error_response(StatusCode::INTERNAL_SERVER_ERROR));
        drop(ending);
        Ok(response)
    }
}

impl<N: Node> Api<N> {
    fn token(&self) -> Option<&str> {
        self.options
            .api_token
            .as_deref()
            .filter(|token| !token.is_empty())
    }

    async fn handle(
        self: Arc<Self>,
        req: Request<Incoming>,
        remote: SocketAddr,
        start: &Start,
    ) -> Response<Body> {
        let (parts, incoming) = req.into_parts();
        let method = parts.method;
        let url = Url::parse(&format!("http://127.0.0.1{}", parts.uri))
            .unwrap_or_else(|_| Url::parse("http://127.0.0.1/").unwrap());
        let path = url.path().to_owned();
        if method == Method::OPTIONS {
            let mut response = Response::new(empty_body());
            *response.status_mut() = StatusCode::NO_CONTENT;
            cors(response.headers_mut());
            return response;
        }
        if matches!(method, Method::GET | Method::HEAD) && path == "/" {
            let Some((page, etag)) = self.web_asset("index.html") else {
                return plain(StatusCode::NOT_FOUND, "not found");
            };
            let unchanged = not_modified(&parts.headers, &etag);
            let length = page.len();
            let mut response = if unchanged || method == Method::HEAD {
                Response::new(empty_body())
            } else {
                full(page)
            };
            let headers = response.headers_mut();
            cors(headers);
            isolation(headers);
            headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            headers.insert(header::ETAG, etag_value(&etag));
            if unchanged {
                *response.status_mut() = StatusCode::NOT_MODIFIED;
                return response;
            }
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/html; charset=utf-8"),
            );
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
            return response;
        }
        if let Some(ca) = &self.options.tls_ca
            && matches!(method, Method::GET | Method::HEAD)
            && path == "/ca.crt"
        {
            let mut response = Response::new(empty_body());
            let headers = response.headers_mut();
            cors(headers);
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/x-x509-ca-cert"),
            );
            headers.insert(
                header::CONTENT_DISPOSITION,
                HeaderValue::from_static("attachment; filename=\"peartube-ca.crt\""),
            );
            headers.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&ca.len().to_string()).unwrap(),
            );
            if method == Method::GET {
                *response.body_mut() = Full::new(ca.clone()).map_err(|e| match e {}).boxed_unsync();
            }
            return response;
        }
        if matches!(method, Method::GET | Method::HEAD)
            && (path == "/v1/chromecast/receiver" || path == "/v1/chromecast/receiver.js")
        {
            let (content_type, raw) = if path == "/v1/chromecast/receiver" {
                (
                    "text/html; charset=utf-8",
                    crate::cast::chromecast::RECEIVER_HTML.as_bytes(),
                )
            } else {
                (
                    "text/javascript; charset=utf-8",
                    crate::cast::chromecast::RECEIVER_JS.as_bytes(),
                )
            };
            let mut response = Response::new(if method == Method::HEAD {
                empty_body()
            } else {
                Full::new(Bytes::from_static(raw))
                    .map_err(|e| match e {})
                    .boxed_unsync()
            });
            let headers = response.headers_mut();
            cors(headers);
            headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(raw.len()));
            return response;
        }
        if matches!(method, Method::GET | Method::HEAD)
            && (path == "/web/peartube_web.wasm"
                || path == "/web/peartube_web.wasm.gz"
                || path == "/web/peartube_web_lite.wasm"
                || path == "/web/peartube_web_lite.wasm.gz"
                || path == "/web/peartube_web_h264.wasm"
                || path == "/web/peartube_web_h264.wasm.gz"
                || path == "/web/peartube_web_h265.wasm"
                || path == "/web/peartube_web_h265.wasm.gz"
                || path == "/web/peartube_web_vp9.wasm"
                || path == "/web/peartube_web_vp9.wasm.gz"
                || path == "/web/peartube_web_av1.wasm"
                || path == "/web/peartube_web_av1.wasm.gz"
                || path == "/web/player-worker.js")
        {
            let versioned = query(&url, "v").is_some_and(|v| !v.is_empty());
            return self.web_route(&method, &path, versioned, &parts.headers);
        }
        if matches!(method, Method::GET | Method::HEAD)
            && path == "/v1/blob"
            && self.blob().is_some()
        {
            return self
                .blob_route(&method, &url, parts.headers.get(header::RANGE))
                .await;
        }
        if matches!(method, Method::GET | Method::HEAD)
            && let Some(token) = external_stream_token(&path)
        {
            return self
                .external_stream_route(&method, token, parts.headers.get(header::RANGE))
                .await;
        }
        if matches!(method, Method::GET | Method::HEAD)
            && let Some(token) = discover_stream_token(&path)
        {
            return self
                .discover_stream_route(&method, token, parts.headers.get(header::RANGE))
                .await;
        }
        if matches!(method, Method::GET | Method::HEAD)
            && let Some(token) = discover_sub_token(&path)
        {
            return self.discover_sub_route(&method, token).await;
        }
        if method == Method::GET && path == "/v1/events" {
            return self.events_route();
        }
        if matches!(method, Method::GET | Method::HEAD)
            && path.starts_with("/v1/art/")
            && let Some(response) = crate::meta_http::handle_art_request(
                &method,
                &path,
                &parts.headers,
                self.node().and_then(|n| n.meta()).as_ref(),
            )
            .await
        {
            return response;
        }
        if method == Method::GET
            && let Some((kind, tt)) = art_match(&path)
        {
            return self.legacy_art_route(kind, tt, &url).await;
        }
        if method == Method::GET && path == "/v1/playlist.m3u" {
            let mut entries = match self.node() {
                Some(node) => node
                    .search(None, SearchOptions::default())
                    .await
                    .unwrap_or_default(),
                None => Vec::new(),
            };
            self.via_api(&parts.headers, remote, &mut entries);
            let mut lines = vec!["#EXTM3U".to_owned()];
            for entry in &entries {
                let title: String = entry
                    .title
                    .chars()
                    .map(|c| {
                        if matches!(c, '\r' | '\n' | ',') {
                            ' '
                        } else {
                            c
                        }
                    })
                    .collect();
                let source = first_units(&entry.source, 8);
                lines.push(format!(
                    "#EXTINF:-1 tvg-id=\"{}\" group-title=\"{}:{}\",{} ({})",
                    entry.id, entry.source_kind, source, title, entry.id
                ));
                lines.push(entry.stream_url.clone());
            }
            let body = format!("{}\n", lines.join("\n"));
            let mut response = full(Bytes::from(body));
            cors(response.headers_mut());
            response.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("audio/x-mpegurl; charset=utf-8"),
            );
            return response;
        }
        // A write starts once its whole body is here: a client that leaves while it sends holds
        // nothing up, and one that leaves later no longer stops the change.
        let mut body = if is_write(&method) {
            let read = read_all(incoming, MAX_READ).await;
            if read.is_ok()
                && !starts_itself(&method, &path)
                && let Err(error) = start.begin()
            {
                return json_response(
                    status(error.status()),
                    &json!({"error": error.message}),
                    true,
                );
            }
            RequestBody::Read(read)
        } else {
            RequestBody::Unread(incoming)
        };
        let mut request = RequestContext {
            method: &method,
            url: &url,
            headers: &parts.headers,
            remote,
            body: &mut body,
            start,
        };
        if method == Method::GET
            && let Some(token) = discover_thumb_path(&path)
        {
            return self
                .discover_thumbnail(&request, token)
                .await
                .unwrap_or_else(owner_error);
        }
        // A source result's picture, through the relay: the owner's browser never asks the source's
        // image host. 204 when there is none, so a missing picture is not a console error.
        if method == Method::GET
            && let Some((name, id)) = thumb_path(&path)
        {
            return self
                .thumbnail(&request, name, id)
                .await
                .unwrap_or_else(owner_error);
        }

        if method == Method::POST && path == "/v1/search/sources" {
            return self
                .search_sources(&mut request)
                .await
                .unwrap_or_else(owner_error);
        }

        let restricted = is_write(&method) || is_owner_path(&path);
        // `?optional=1` on a title, as for art: a page that only adds details asks this way, and a title that
        // no source knows is an empty answer (the app's `NO_CONTENT`), not a 404 in the browser console. Only
        // the lookup's own 404 becomes 204. Without a catalog, `route` answers as for every other request.
        let routed = if method == Method::GET
            && query(&url, "optional").as_deref() == Some("1")
            && let Some(id) = rest(&path, "/v1/catalog/title/")
            && let Some(external) = &self.options.external
        {
            let type_hint = query(&url, "type").unwrap_or_default();
            match external
                .title_detail(&percent_decode(&id), &type_hint)
                .await
            {
                Err(error) if error.status == 404 => {
                    return error_response(StatusCode::NO_CONTENT);
                }
                detail => detail.map_err(HttpError::from).and_then(value).map(Some),
            }
        } else {
            self.route(&mut request).await
        };
        let payload = match routed {
            Ok(Some(Value::Null)) | Ok(None) => {
                (StatusCode::NOT_FOUND, json!({"error": "not found"}))
            }
            Ok(Some(payload)) => (StatusCode::OK, payload),
            Err(error) => {
                let code = status(error.status());
                let body = error
                    .body
                    .unwrap_or_else(|| json!({"error": error.message}));
                (code, body)
            }
        };
        if payload.0 == StatusCode::OK && path == "/v1/entries" {
            return library_response(&parts.headers, &payload.1);
        }
        json_response(payload.0, &payload.1, restricted)
    }

    async fn search_sources(
        &self,
        req: &mut RequestContext<'_>,
    ) -> Result<Response<Body>, HttpError> {
        self.require_owner(req)?;
        let host = self
            .options
            .mirror
            .as_ref()
            .ok_or_else(|| HttpError::new(404, "Mirror host unavailable on read-only peer"))?
            .clone()
            .source_search()?;
        let payload = self.read_body(req.body).await?;
        if payload.is_null() {
            return Err(HttpError::new(
                400,
                "Cannot read properties of null (reading 'stream')",
            ));
        }
        let mut query = object(payload);
        let stream = query
            .shift_remove("stream")
            .as_ref()
            .is_some_and(crate::app_settings::js_truthy);
        let query = Value::Object(query);
        if !stream {
            let all = host.search(query, None).await?;
            return Ok(json_response(StatusCode::OK, &all, true));
        }

        // One frame per selected source, then one summary. Do not send the SSE headers until
        // the host has accepted the query. Even if the client goes away, its providers finish.
        let (tx, mut rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut emit = |part: &SourcePart| {
                if !tx.is_closed() {
                    let _ = tx.send(Ok(search_frame("source", part)));
                }
            };
            let result = host.search(query, Some(&mut emit)).await;
            if !tx.is_closed() {
                let _ = tx.send(result.map(|all| search_frame("done", &all.summary)));
            }
        });
        let first = rx
            .recv()
            .await
            .ok_or_else(|| HttpError::new(500, "Search ended without an answer"))??;
        let frames =
            futures_util::stream::once(async move { Ok::<_, io::Error>(Frame::data(first)) })
                .chain(futures_util::stream::unfold(rx, |mut rx| async move {
                    // An error after the first frame ends the stream without a `done` event.
                    rx.recv()
                        .await?
                        .ok()
                        .map(|bytes| (Ok(Frame::data(bytes)), rx))
                }));
        let mut response = Response::new(StreamBody::new(frames).boxed_unsync());
        let headers = response.headers_mut();
        corp(headers);
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        Ok(response)
    }

    async fn discover_thumbnail(
        &self,
        req: &RequestContext<'_>,
        token: &str,
    ) -> Result<Response<Body>, HttpError> {
        self.require_owner(req)?;
        let picture = match &self.options.discover {
            Some(discover) => {
                // Checked on each request, so a privacy mode that came on after the watch reply
                // still holds.
                let refused =
                    discover.is_storyboard_sheet_token(token) && self.clearnet_meta_blocked();
                if refused {
                    None
                } else {
                    discover.thumb(token).await?
                }
            }
            None => None,
        };
        let mut response = match picture {
            Some(Picture {
                content_type,
                bytes,
            }) => {
                let len = bytes.len();
                let mut res = full(bytes);
                let headers = res.headers_mut();
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_str(&content_type)
                        .map_err(|_| HttpError::new(400, "Invalid picture content type"))?,
                );
                headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
                headers.insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("private, max-age=86400"),
                );
                res
            }
            None => {
                let mut res = Response::new(empty_body());
                *res.status_mut() = StatusCode::NO_CONTENT;
                res
            }
        };
        corp(response.headers_mut());
        Ok(response)
    }

    async fn thumbnail(
        &self,
        req: &RequestContext<'_>,
        name: &str,
        id: &str,
    ) -> Result<Response<Body>, HttpError> {
        self.require_owner(req)?;
        let picture = match &self.options.mirror {
            Some(mirror) => mirror.provider_thumb(name, id).await?,
            None => None,
        };
        let mut response = match picture {
            Some(Picture {
                content_type,
                bytes,
            }) => {
                let len = bytes.len();
                let mut res = full(bytes);
                let headers = res.headers_mut();
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_str(&content_type)
                        .map_err(|_| HttpError::new(400, "Invalid picture content type"))?,
                );
                headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
                headers.insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("private, max-age=86400"),
                );
                res
            }
            None => {
                let mut res = Response::new(empty_body());
                *res.status_mut() = StatusCode::NO_CONTENT;
                res
            }
        };
        corp(response.headers_mut());
        Ok(response)
    }

    /// One `/v1` request: `None` is the app's `route` miss (a 404 `{"error":"not found"}`).
    async fn route(&self, req: &mut RequestContext<'_>) -> Result<Option<Value>, HttpError> {
        let method = req.method;
        let url = req.url;
        let path = url.path();
        let node = self.node();
        if is_write(method) || is_owner_path(path) {
            self.require_owner(req)?;
        }
        // Separate poll frames: the combined handler alone used over 1 MiB of
        // worker stack in debug builds, even for unrelated external requests.
        if let Some(reply) = self.account_routes(req, &node).await? {
            return Ok(Some(reply));
        }
        self.media_routes(req, node).await
    }

    async fn account_routes(
        &self,
        req: &mut RequestContext<'_>,
        node: &Option<Arc<N>>,
    ) -> Result<Option<Value>, HttpError> {
        let method = req.method;
        let url = req.url;
        let path = url.path();
        let host_header = req.headers.get(header::HOST).and_then(|v| v.to_str().ok());
        let settings_open =
            self.token().is_some() || (is_private(req.remote) && is_local_host(host_header));
        if *method == Method::GET && path == "/v1/status" {
            let mut status = match node {
                Some(node) => status_object(node.status().await),
                None => object(self.options.fallback_status.clone().unwrap_or(Value::Null)),
            };
            if let Some(extra) = &self.options.extra_status {
                for (key, value) in object(extra()) {
                    status.insert(key, value);
                }
            }
            status.insert(
                "tokenRequired".to_owned(),
                Value::Bool(self.token().is_some()),
            );
            status.insert("settingsOpen".to_owned(), Value::Bool(settings_open));
            return Ok(Some(Value::Object(status)));
        }
        if *method == Method::GET && path == "/v1/diagnostics" {
            return Ok(Some(self.diagnostics_report(json!({})).await));
        }
        if (path == "/v1/settings" || path == "/v1/restart")
            && let Some(settings) = self.settings.as_ref()
        {
            // Covered by require_owner above.
            if *method == Method::GET && path == "/v1/settings" {
                return Ok(Some(settings.lock().await.view()));
            }
            if *method == Method::PUT && path == "/v1/settings" {
                let patch = self.read_body(req.body).await?;
                let changed = settings
                    .lock()
                    .await
                    .save_patch(&patch)
                    .map_err(|error| HttpError::new(error.status(), error.message()))?;
                // Apply without the settings lock; the response must show what is applied now.
                let warning = if !changed.is_empty()
                    && let Some(apply) = &self.options.apply_settings
                {
                    finish_node_change(apply(changed.clone())).await?.err()
                } else {
                    None
                };
                let mut out = Map::new();
                out.insert("changed".to_owned(), changed.into());
                out.extend(object(settings.lock().await.view()));
                if let Some(message) = warning {
                    out.insert("warning".to_owned(), Value::String(message));
                }
                return Ok(Some(Value::Object(out)));
            }
            if *method == Method::POST
                && path == "/v1/restart"
                && let Some(restart) = &self.options.restart
            {
                finish_node_change(restart()).await??;
                return Ok(Some(settings.lock().await.view()));
            }
        }
        if path == "/v1/identity" || path.starts_with("/v1/identity/") {
            // Covered by require_owner above.
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            if *method == Method::GET && path == "/v1/identity" {
                return Ok(Some(value(
                    node.identity(false).await.map_err(node_error)?,
                )?));
            }
            if *method == Method::POST && path == "/v1/identity/generate-phrase" {
                let body = self.read_body(req.body).await?;
                let word_count = body
                    .get("wordCount")
                    .and_then(Value::as_u64)
                    .and_then(|n| usize::try_from(n).ok())
                    .unwrap_or(12);
                return Ok(Some(value(node.generate_recovery_phrase(word_count))?));
            }
            if *method == Method::POST && path == "/v1/identity/ensure-vault" {
                let res = value(node.ensure_vault().await.map_err(coded_error)?)?;
                broadcast(&self.sse, "update");
                return Ok(Some(res));
            }
            if *method == Method::POST && path == "/v1/identity/writers" {
                let body = self.read_body(req.body).await?;
                let writer = text(&body, "writer");
                let role = text_or(&body, "role", "writer");
                let alias = text(&body, "alias");
                // In the order of the node's writer changes: a rename reads the role a grant
                // changes and writes it back, so a grant beside it could be undone.
                let mut turn = node.writer_turn();
                turn.ready().await;
                req.start.begin()?;
                let granted = node.grant_writer(&writer, &role, &alias).await;
                drop(turn);
                let granted = value(granted.map_err(node_error)?)?;
                broadcast(&self.sse, "update");
                let identity = value(node.identity(false).await.map_err(node_error)?)?;
                return Ok(Some(merge(granted, identity)));
            }
            if *method == Method::DELETE
                && let Some(writer) = hex_tail(path, "/v1/identity/writers/", 64)
            {
                let purge = query(url, "purge").as_deref() == Some("1");
                // In the order of the node's writer changes, as the app loop runs them.
                let mut turn = node.writer_turn();
                turn.ready().await;
                req.start.begin()?;
                let revoked = node.revoke_writer(&writer, purge).await;
                drop(turn);
                let revoked = value(revoked.map_err(node_error)?)?;
                broadcast(&self.sse, "update");
                let identity = value(node.identity(false).await.map_err(node_error)?)?;
                return Ok(Some(merge(revoked, identity)));
            }
            if matches!(*method, Method::PATCH | Method::PUT)
                && let Some(writer) = hex_tail(path, "/v1/identity/writers/", 64)
            {
                let body = self.read_body(req.body).await?;
                let name = if !text(&body, "name").is_empty() {
                    text(&body, "name")
                } else {
                    text(&body, "alias")
                };
                let mut turn = node.writer_turn();
                turn.ready().await;
                req.start.begin()?;
                let renamed = node.rename_writer(&writer, &name).await;
                drop(turn);
                let renamed = value(renamed.map_err(node_error)?)?;
                broadcast(&self.sse, "update");
                let identity = value(node.identity(false).await.map_err(node_error)?)?;
                return Ok(Some(merge(renamed, identity)));
            }
            if *method == Method::POST && path == "/v1/identity/epoch" {
                let epoch = value(node.rotate_epoch().await.map_err(node_error)?)?;
                broadcast(&self.sse, "update");
                let identity = value(node.identity(false).await.map_err(node_error)?)?;
                return Ok(Some(merge(epoch, identity)));
            }
            if *method == Method::POST && path == "/v1/identity/recover" {
                let body = self.read_body(req.body).await?;
                let master_seed = text(&body, "masterSeed");
                let mnemonic = text(&body, "mnemonic");
                let alias = text(&body, "alias");
                if let Some(recover) = &self.options.recover_mnemonic {
                    let secret = if !master_seed.is_empty() {
                        master_seed
                    } else {
                        mnemonic
                    };
                    return recover(secret, alias).await.map(Some);
                }
                let claimed = if !master_seed.is_empty() {
                    value(
                        node.claim_with_seed(&master_seed, &alias)
                            .await
                            .map_err(node_error)?,
                    )?
                } else {
                    value(
                        node.claim_with_mnemonic(&mnemonic, &alias)
                            .await
                            .map_err(node_error)?,
                    )?
                };
                broadcast(&self.sse, "update");
                let identity = value(node.identity(false).await.map_err(node_error)?)?;
                return Ok(Some(merge(claimed, identity)));
            }
        }
        if path == "/v1/vault" || path.starts_with("/v1/vault/") {
            // Covered by require_owner above.
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            if *method == Method::GET && path == "/v1/vault/status" {
                return Ok(Some(value(node.vault_status().await)?));
            }
            if *method == Method::POST && path == "/v1/vault/passkey/challenge" {
                let challenge: [u8; 32] = rand::random();
                let salt: [u8; 32] = rand::random();
                return Ok(Some(json!({
                    "challengeHex": crate::protocol::hex_encode(&challenge),
                    "saltHex": crate::protocol::hex_encode(&salt),
                })));
            }
            if *method == Method::POST && path == "/v1/vault/setup" {
                let body = self.read_body(req.body).await?;
                let res = value(node.setup_vault(body).await.map_err(node_error)?)?;
                broadcast(&self.sse, "update");
                return Ok(Some(res));
            }
            if *method == Method::POST && path == "/v1/vault/unlock" {
                let body = self.read_body(req.body).await?;
                let res = value(node.unlock_vault(body).await.map_err(node_error)?)?;
                broadcast(&self.sse, "update");
                return Ok(Some(res));
            }
            if *method == Method::POST && path == "/v1/vault/lock" {
                let st = value(node.lock_vault().await)?;
                broadcast(&self.sse, "update");
                return Ok(Some(st));
            }
            if *method == Method::POST && path == "/v1/vault/slots" {
                let body = self.read_body(req.body).await?;
                let slot = value(node.add_vault_slot(body).await.map_err(node_error)?)?;
                broadcast(&self.sse, "update");
                let vault = value(node.vault_status().await)?;
                return Ok(Some(json!({ "slot": slot, "vault": vault })));
            }
            if *method == Method::DELETE
                && let Some(id) = rest(path, "/v1/vault/slots/")
            {
                let force = query(url, "force").as_deref() == Some("1");
                let res = value(
                    node.remove_vault_slot(&percent_decode(&id), force)
                        .await
                        .map_err(node_error)?,
                )?;
                broadcast(&self.sse, "update");
                let vault = value(node.vault_status().await)?;
                return Ok(Some(merge(res, json!({ "vault": vault }))));
            }
        }
        if path == "/v1/account" || path.starts_with("/v1/account/") {
            // Covered by require_owner above.
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            if *method == Method::GET && path == "/v1/account/status" {
                return Ok(Some(value(node.account_sync_status().await)?));
            }
            if *method == Method::GET && path == "/v1/account/state" {
                return Ok(Some(value(
                    node.account_state().await.map_err(node_error)?,
                )?));
            }
            if *method == Method::PUT && path == "/v1/account/item" {
                let body = self.read_body(req.body).await?;
                let key = text(&body, "key");
                let val = body.get("value").cloned().unwrap_or(Value::Null);
                let res = value(node.account_put(&key, val).await.map_err(node_error)?)?;
                broadcast(&self.sse, "update");
                return Ok(Some(res));
            }
            if *method == Method::DELETE && path == "/v1/account/item" {
                let key = match query(url, "key").filter(|k| !k.is_empty()) {
                    Some(k) => k,
                    None => {
                        let body = self.read_body(req.body).await?;
                        text(&body, "key")
                    }
                };
                let res = value(node.account_delete(&key).await.map_err(node_error)?)?;
                broadcast(&self.sse, "update");
                return Ok(Some(res));
            }
        }
        if path == "/v1/pair" || path.starts_with("/v1/pair/") {
            // Covered by require_owner above.
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            let with_qr = |st: crate::node::api::PairStatus| -> Result<Value, HttpError> {
                let qr = st
                    .active
                    .then(|| {
                        st.qr_payload
                            .as_deref()
                            .filter(|payload| !payload.is_empty())
                            .or_else(|| st.uri.as_deref().filter(|u| !u.is_empty()))
                    })
                    .flatten()
                    .map(crate::cast::qr::qr_svg);
                let mut out = object(value(st)?);
                if let Some(svg) = qr {
                    out.insert("qrSvg".to_owned(), Value::String(svg));
                }
                Ok(Value::Object(out))
            };
            if *method == Method::GET && path == "/v1/pair/status" {
                return Ok(Some(with_qr(node.pair_status().await)?));
            }
            if *method == Method::POST && path == "/v1/pair/start" {
                let body = self.read_body(req.body).await?;
                let opts = crate::node::api::PairStartOptions::from_value(&body);
                let st = node.pair_start(opts).await.map_err(coded_error)?;
                broadcast(&self.sse, "pair");
                broadcast(&self.sse, "update");
                return Ok(Some(with_qr(st)?));
            }
            if *method == Method::POST && path == "/v1/pair/cancel" {
                let body = self.read_body(req.body).await?;
                let st = node
                    .pair_cancel(&text_or(&body, "reason", "cancelled"))
                    .await;
                broadcast(&self.sse, "pair");
                broadcast(&self.sse, "update");
                return Ok(Some(value(st)?));
            }
            if *method == Method::POST && path == "/v1/pair/accept" {
                let body = self.read_body(req.body).await?;
                let opts = crate::node::api::PairAcceptOptions::from_value(&body);
                let res = value(node.pair_accept(opts).await.map_err(coded_error)?)?;
                broadcast(&self.sse, "pair");
                broadcast(&self.sse, "update");
                return Ok(Some(res));
            }
            if *method == Method::POST && path == "/v1/pair/approve" {
                let body = self.read_body(req.body).await?;
                let request_id = text(&body, "requestId");
                let res = value(node.pair_approve(&request_id).await.map_err(coded_error)?)?;
                broadcast(&self.sse, "pair");
                broadcast(&self.sse, "update");
                let pair = value(node.pair_status().await)?;
                return Ok(Some(merge(res, json!({ "pair": pair }))));
            }
            if *method == Method::POST && path == "/v1/pair/deny" {
                let body = self.read_body(req.body).await?;
                let request_id = text(&body, "requestId");
                let reason = text_or(&body, "reason", "denied");
                let res = value(
                    node.pair_deny(&request_id, &reason)
                        .await
                        .map_err(coded_error)?,
                )?;
                broadcast(&self.sse, "pair");
                broadcast(&self.sse, "update");
                let pair = with_qr(node.pair_status().await)?;
                return Ok(Some(merge(res, json!({ "pair": pair }))));
            }
            if *method == Method::POST && path == "/v1/pair/join" {
                let body = self.read_body(req.body).await?;
                let device_name = text(&body, "deviceName");
                let opts = crate::node::api::PairJoinOptions {
                    uri: body.get("uri").and_then(Value::as_str).map(str::to_owned),
                    code: body.get("code").and_then(Value::as_str).map(str::to_owned),
                    device_name: (!device_name.is_empty()).then(|| device_name.clone()),
                    timeout_ms: body.get("timeoutMs").and_then(Value::as_u64),
                    apply_now: Some(self.options.recover_mnemonic.is_none()),
                };
                let mut res = node.pair_join(opts).await.map_err(node_error)?;
                if let Some(recover) = &self.options.recover_mnemonic
                    && !res.master_seed.is_empty()
                {
                    let alias = if device_name.is_empty() {
                        "Relay".to_owned()
                    } else {
                        device_name
                    };
                    let recover_res = recover(res.master_seed.clone(), alias).await;
                    zeroize::Zeroize::zeroize(&mut res.master_seed);
                    recover_res?;
                } else {
                    zeroize::Zeroize::zeroize(&mut res.master_seed);
                }
                broadcast(&self.sse, "update");
                return Ok(Some(json!({
                    "paired": true,
                    "sasCode": res.sas_code,
                    "channelKey": res.channel_key,
                    "accountKey": res.account_key,
                    "inviterName": res.inviter_name,
                    "reopenNeeded": res.reopen_needed,
                })));
            }
        }
        Ok(None)
    }

    async fn media_routes(
        &self,
        req: &mut RequestContext<'_>,
        node: Option<Arc<N>>,
    ) -> Result<Option<Value>, HttpError> {
        let method = req.method;
        let url = req.url;
        let path = url.path();
        if path.starts_with("/v1/discover") {
            let discover = self
                .options
                .discover
                .as_ref()
                .ok_or_else(|| HttpError::new(404, "Discover unavailable on this peer"))?;
            if *method == Method::GET && path == "/v1/discover/creators" {
                return Ok(Some(discover.list_creators()));
            }
            if *method == Method::POST && path == "/v1/discover/creators" {
                let body = self.read_body(req.body).await?;
                let res = discover.follow_creator(body).await?;
                broadcast(&self.sse, "update");
                return Ok(Some(res));
            }
            if *method == Method::DELETE
                && let Some(id) = path.strip_prefix("/v1/discover/creators/")
                && !id.is_empty()
            {
                let res = discover.unfollow_creator(id)?;
                broadcast(&self.sse, "update");
                return Ok(Some(res));
            }
            if *method == Method::GET && path == "/v1/discover/feed" {
                let source = query(req.url, "source").unwrap_or_default();
                let creator = query(req.url, "creator").unwrap_or_default();
                let refresh = query(req.url, "refresh").as_deref() == Some("1");
                let limit = query(req.url, "limit")
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(40);
                return discover
                    .feed(source, creator, refresh, limit)
                    .await
                    .map(Some);
            }
            if *method == Method::POST && path == "/v1/discover/browse" {
                let body = self.read_body(req.body).await?;
                return discover.browse(body).await.map(Some);
            }
            if *method == Method::POST && path == "/v1/discover/watch" {
                let body = self.read_body(req.body).await?;
                // Storyboards are optional clearnet egress: refuse them while a privacy mode is on.
                if body.get("storyboardOnly").is_some_and(js_truthy) && self.clearnet_meta_blocked()
                {
                    return Ok(Some(json!({ "storyboard": null })));
                }
                let reply = discover.watch(body).await?;
                return Ok(Some(if self.clearnet_meta_blocked() {
                    crate::discover_video::without_subtitles(reply)
                } else {
                    reply
                }));
            }
            if *method == Method::POST && path == "/v1/discover/audio" {
                if self.clearnet_meta_blocked() {
                    return Err(HttpError::new(
                        403,
                        "External audio streaming is blocked in private routing mode",
                    ));
                }
                let body = self.read_body(req.body).await?;
                return discover.resolve_audio(body).await.map(Some);
            }
            if *method == Method::POST && path == "/v1/discover/channel" {
                let body = self.read_body(req.body).await?;
                return discover.channel(body).await.map(Some);
            }
        }
        if path.starts_with("/v1/external/") {
            return self.external_route(req).await;
        }
        if path.starts_with("/v1/catalog/") {
            return self.catalog_route(req).await;
        }
        if *method == Method::POST
            && path == "/v1/identify"
            && let Some(identify) = &self.options.identify
        {
            let body = self.read_body(req.body).await?;
            let link = body
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_owned();
            if !is_http_link(&link) {
                return Err(HttpError::new(400, "Paste an http(s) link"));
            }
            return identify(link).await.map(Some);
        }
        // Global search asks relays across the network (`search`), so only the relay's owner
        // starts one: the token when one is set, else a private address, and only from the relay's
        // own page. A new query at most every 3 s per address; the same query again within 10 s
        // returns the answers that arrived since, and after that asks again.
        if *method == Method::POST && path == "/v1/search/global" {
            // Covered by require_owner above.
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            let body = self.read_body(req.body).await?;
            let query_text = body
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let id = body.get("id").filter(|id| !id.is_null()).cloned();
            let limit = crate::search::request_limit(body.get("limit"));
            let key = format!(
                "{query_text}\n{}",
                id.as_ref().and_then(Value::as_str).unwrap_or_default()
            );
            {
                let addr = req.remote.ip().to_string();
                let mut searches = self.global_searches.lock().unwrap();
                let now = std::time::Instant::now();
                let last = searches.get(&addr).cloned();
                if let Some((last_key, at)) = &last
                    && last_key != &key
                    && now.duration_since(*at) < std::time::Duration::from_secs(3)
                {
                    return Err(HttpError::new(429, "Wait a moment before the next search"));
                }
                if searches.len() >= 256 {
                    searches.clear();
                }
                let at = match last {
                    Some((last_key, at)) if last_key == key => at,
                    _ => now,
                };
                searches.insert(addr, (key, at));
            }
            let results = node
                .search_global(&query_text, id.as_ref(), limit)
                .await
                .map_err(|message| HttpError::new(400, message))?;
            return Ok(Some(json!({ "results": results })));
        }
        if *method == Method::GET && path == "/v1/search" {
            let Some(id) = query(url, "id").filter(|id| !id.is_empty()) else {
                return Err(HttpError::new(400, "id is required"));
            };
            let options = SearchOptions {
                source: Some(query(url, "source").filter(|value| !value.is_empty())),
                query: None,
                limit: Some(js_number(query(url, "limit").as_deref())),
                offset: Some(js_number(query(url, "offset").as_deref())),
            };
            let results = match &node {
                Some(node) => {
                    let mut entries = node.search(Some(&id), options).await.map_err(node_error)?;
                    self.via_api(req.headers, req.remote, &mut entries);
                    value(entries)?
                }
                None => Value::Array(Vec::new()),
            };
            return Ok(Some(json!({ "results": results })));
        }
        if *method == Method::GET && path == "/v1/entries" {
            let options = SearchOptions {
                source: Some(query(url, "source").filter(|value| !value.is_empty())),
                query: Some(query(url, "q").filter(|value| !value.is_empty())),
                limit: Some(js_number(query(url, "limit").as_deref())),
                offset: Some(js_number(query(url, "offset").as_deref())),
            };
            let results = match &node {
                Some(node) => {
                    let mut entries = node.search(None, options).await.map_err(node_error)?;
                    self.via_api(req.headers, req.remote, &mut entries);
                    value(entries)?
                }
                None if self.options.restart.is_some() => {
                    return Err(HttpError::new(503, "The relay node is unavailable"));
                }
                None => Value::Array(Vec::new()),
            };
            return Ok(Some(json!({ "results": results })));
        }
        if *method == Method::GET && path == "/v1/entries/info" {
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            let key = query(url, "key").unwrap_or_default();
            let raw = if key.is_empty() {
                None
            } else {
                node.find_entry(&key).await.map_err(node_error)?
            };
            let Some(entry) = raw.and_then(|v| serde_json::from_value::<Announce>(v).ok()) else {
                return Err(HttpError::new(404, "No such entry"));
            };
            if entry.blobs.is_empty() {
                return Err(HttpError::new(404, "No such entry"));
            }
            let trusted = self.is_owner(req);
            let health = node.entry_health(&entry);
            let stream_url = node.stream_url(&entry).await;
            let search_query = Url::parse(&stream_url)
                .ok()
                .and_then(|u| u.query().map(str::to_owned));
            let cached_info = search_query.as_ref().is_some_and(|sq| {
                self.media_infos
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(k, rec)| k == sq && matches!(rec.info, Some(Some(_))))
            });
            let readable = health.open
                || cached_info
                || node.held_bytes(&entry).await >= entry.size
                || (trusted && query(url, "read").as_deref() == Some("1"));
            let mut out = Map::new();
            if readable
                && let Ok(media) =
                    tokio::time::timeout(Duration::from_secs(3), self.media_of(&stream_url)).await
            {
                out.insert(
                    "media".to_owned(),
                    media
                        .and_then(|m| serde_json::to_value(m).ok())
                        .unwrap_or(Value::Null),
                );
            }
            out.insert("mediaDeferred".to_owned(), Value::Bool(!readable));
            if trusted {
                out.insert("health".to_owned(), value(node.entry_health(&entry))?);
            }
            return Ok(Some(Value::Object(out)));
        }
        if *method == Method::POST && path == "/v1/entries/remove" {
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            let body = self.read_body(req.body).await?;
            return self.remove_entries(&node, &body).await.map(Some);
        }
        if path.starts_with("/v1/meta/") {
            return self.meta_route(req, node.as_ref()).await;
        }
        if *method == Method::GET && path == "/v1/sources" {
            let Some(node) = &node else {
                let tracker = self
                    .options
                    .fallback_status
                    .as_ref()
                    .and_then(|status| status.get("tracker"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                return Ok(Some(json!({
                    "tracker": tracker,
                    "channel": "",
                    "sources": [],
                    "discovered": [],
                    "published": [],
                })));
            };
            let status = node.status().await;
            let sources = value(node.list_sources().await)?;
            let discovered = value(node.discovered_sources().await.map_err(node_error)?)?;
            let published = value(node.published_sources().await.map_err(node_error)?)?;
            return Ok(Some(json!({
                "tracker": status.tracker,
                "channel": status.channel,
                "sources": sources,
                "discovered": discovered,
                "published": published,
            })));
        }
        if *method == Method::POST && path == "/v1/sources" {
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            let payload = self.read_body(req.body).await?;
            let spec: SourceSpec = serde_json::from_value(payload)
                .map_err(|error| HttpError::new(400, error.to_string()))?;
            let added = node.add_source(spec, false).await.map_err(node_error)?;
            self.sync_source_add_to_account(&node, &added).await;
            let source = value(added)?;
            self.sources_changed(&node).await;
            let sources = value(node.list_sources().await)?;
            return Ok(Some(json!({ "source": source, "sources": sources })));
        }
        if *method == Method::DELETE
            && let Some(key) = hex_tail(path, "/v1/sources/", 64)
        {
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            let removed_res = node.remove_source(&key).await.map_err(node_error)?;
            if removed_res.removed {
                self.sync_source_remove_from_account(&node, &key).await;
            }
            let removed = value(removed_res)?;
            self.sources_changed(&node).await;
            let mut out = object(removed);
            out.insert("sources".to_owned(), value(node.list_sources().await)?);
            return Ok(Some(Value::Object(out)));
        }
        if *method == Method::POST && path == "/v1/channel/publish" {
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            let payload = self.read_body(req.body).await?;
            let source_key = payload.get("sourceKey");
            let is_source = payload.get("type").and_then(Value::as_str) == Some("source")
                || source_key.is_some_and(js_truthy);
            if is_source {
                let key = source_key
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let title = clean_text(
                    payload.get("title").and_then(Value::as_str),
                    &first_units(&key, 12),
                );
                return node
                    .publish_source(&key, &title)
                    .await
                    .map(Some)
                    .map_err(node_error);
            }
            let published = node
                .publish_channel(payload, None)
                .await
                .map_err(node_error)?;
            return Ok(Some(value(published)?));
        }
        if *method == Method::DELETE
            && let Some(key) = hex_tail(path, "/v1/channel/sources/", 64)
        {
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            return node
                .unpublish_source(&key)
                .await
                .map(Some)
                .map_err(node_error);
        }
        if *method == Method::GET && path == "/v1/resolve" {
            let uri = query(url, "uri").unwrap_or_default();
            let parsed = parse_uri(&uri).map_err(|e| HttpError::new(400, e.to_string()))?;
            return Ok(Some(value(parsed)?));
        }
        if *method == Method::POST && path == "/v1/open" {
            let uri = self
                .read_body(req.body)
                .await?
                .get("uri")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            if let Some(cast) = self.cast() {
                // The app evaluates `parseUri(uri).action` only when cast is up, so a broken link
                // fails here rather than reaching the node.
                match parse_uri(&uri) {
                    Ok(crate::protocol::ParsedUri::Receiver { .. }) => {
                        let receiver = cast.pair_receiver(&json!({ "uri": uri })).await?;
                        return Ok(Some(json!({ "action": "receiver", "receiver": receiver })));
                    }
                    Ok(_) => {}
                    Err(error) => return Err(HttpError::new(400, error.to_string())),
                }
            }
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            let opened = node.open_uri(&uri, true).await.map_err(node_error)?;
            match &opened {
                crate::node::api::OpenUri::Source { source }
                | crate::node::api::OpenUri::Access { source, .. } => {
                    self.sync_source_add_to_account(&node, source).await;
                    self.sources_changed(&node).await;
                }
                crate::node::api::OpenUri::Meta { .. } => {
                    if let Some(meta) = node.meta() {
                        self.meta_sources_changed(&meta).await;
                    }
                    broadcast(&self.sse, "update");
                }
                crate::node::api::OpenUri::Watch { .. } => {}
            }
            return Ok(Some(value(opened)?));
        }
        if *method == Method::POST && path == "/v1/cache/clear" {
            let node = node
                .clone()
                .ok_or_else(|| HttpError::new(503, "Node still starting"))?;
            // A malformed or oversized body must answer 400/413 instead of clearing the cache.
            let payload = self.read_body(req.body).await?;
            if !payload.is_object() {
                return Err(HttpError::new(400, "Body must be a JSON object"));
            }
            let object = payload.as_object().expect("payload is an object");
            if object.contains_key("key") && !object.get("key").is_some_and(Value::is_null) {
                let key = object.get("key").and_then(Value::as_str);
                let Some(key) = key.filter(|key| !js_trim(key).is_empty()) else {
                    return Err(HttpError::new(400, "key must be a non-empty string"));
                };
                return Ok(Some(value(
                    node.clear_cache(Some(key), None)
                        .await
                        .map_err(node_error)?,
                )?));
            }
            if object.get("all").and_then(Value::as_bool) == Some(true) {
                let mut cleared = node.clear_cache(None, None).await.map_err(node_error)?;
                if let Some(external) = &self.options.external {
                    let extra = external.clear_cache().await;
                    cleared.reclaimed_bytes = cleared.reclaimed_bytes.saturating_add(extra);
                }
                return Ok(Some(value(cleared)?));
            }
            return Err(HttpError::new(
                400,
                "Provide \"key\" or { \"all\": true } to clear cache",
            ));
        }
        if *method == Method::POST && path == "/v1/acquire" {
            let acquirer = self
                .options
                .acquirer
                .as_ref()
                .ok_or_else(|| HttpError::new(404, "Acquire unavailable on read-only peer"))?;
            let body = self.read_body(req.body).await?;
            let request = json!({
                "id": body.get("id").cloned().unwrap_or(Value::Null),
                "title": body.get("title").cloned().unwrap_or(Value::Null),
                "source": body.get("source").cloned().unwrap_or(Value::Null),
                "channel": body.get("channel").cloned().unwrap_or(Value::Null),
                "private": body.get("private").cloned().unwrap_or(Value::Bool(false)),
                "music": body.get("music").cloned().unwrap_or(Value::Null),
            });
            return acquirer.add(request).await.map(Some);
        }
        if *method == Method::GET && path == "/v1/jobs" {
            return Ok(Some(json!({ "jobs": self.jobs() })));
        }
        if let Some(id) = job_id(path)
            && matches!(*method, Method::GET | Method::DELETE)
        {
            let get = *method == Method::GET;
            let job = match &self.options.acquirer {
                Some(acquirer) if get => acquirer.get(&id),
                Some(acquirer) => acquirer.cancel(&id)?,
                None if get => self
                    .options
                    .fallback_jobs
                    .as_ref()
                    .and_then(|jobs| {
                        let named = |job: &&Value| job["jobId"].as_str() == Some(&id);
                        jobs().as_array()?.iter().find(named).cloned()
                    })
                    .unwrap_or(Value::Null),
                None => Value::Null,
            };
            if js_truthy(&job) {
                return Ok(Some(job));
            }
            // A job that is not the acquirer's is a provider's mirror.
            return Ok(self.options.mirror.as_ref().and_then(|mirror| match get {
                true => mirror.provider_job(&id),
                false => mirror.cancel_provider_job(&id),
            }));
        }
        if *method == Method::POST && path == "/v1/jobs/resume" {
            if let Some(acquirer) = &self.options.acquirer {
                acquirer.kick();
            }
            let resumed = self
                .options
                .mirror
                .as_ref()
                .map(|mirror| mirror.wake_provider_jobs())
                .unwrap_or(0);
            return Ok(Some(json!({ "resumed": resumed })));
        }
        if *method == Method::POST
            && let Some(id) = job_retry_id(path)
        {
            let job = self
                .options
                .mirror
                .as_ref()
                .and_then(|mirror| mirror.retry_provider_job(&id));
            return Ok(job);
        }
        if *method == Method::GET && path == "/v1/plugins" {
            let plugins = self
                .options
                .mirror
                .as_ref()
                .map(|mirror| mirror.list())
                .unwrap_or_else(|| Value::Array(Vec::new()));
            return Ok(Some(json!({ "plugins": plugins })));
        }
        if *method == Method::POST
            && let Some(name) = plugin_name(path)
        {
            let mirror =
                self.options.mirror.as_ref().ok_or_else(|| {
                    HttpError::new(404, "Mirror host unavailable on read-only peer")
                })?;
            let payload = self.read_body(req.body).await?;
            return mirror.run(&percent_decode(&name), payload).await.map(Some);
        }
        if *method == Method::POST && path == "/v1/mirror" {
            let mirror =
                self.options.mirror.as_ref().ok_or_else(|| {
                    HttpError::new(404, "Mirror host unavailable on read-only peer")
                })?;
            let mut payload = object(self.read_body(req.body).await?);
            let plugin = payload
                .remove("plugin")
                .and_then(|plugin| plugin.as_str().map(str::to_owned))
                .unwrap_or_else(|| "http-acquire".to_owned());
            return mirror.run(&plugin, Value::Object(payload)).await.map(Some);
        }
        if *method == Method::POST
            && let Some((name, call)) = provider_call(path)
        {
            let mirror =
                self.options.mirror.as_ref().ok_or_else(|| {
                    HttpError::new(404, "Mirror host unavailable on read-only peer")
                })?;
            let name = percent_decode(name);
            let payload = self.read_body(req.body).await?;
            return mirror.provider(call, &name, payload).await.map(Some);
        }

        if let Some(cast) = self.cast()
            && path.starts_with("/v1/cast/")
        {
            if *method == Method::GET && path == "/v1/cast/status" {
                return Ok(Some(cast.status()));
            }
            if *method == Method::POST && path == "/v1/cast/pair" {
                return cast
                    .pair_receiver(&self.read_body(req.body).await?)
                    .await
                    .map(Some);
            }
            if *method == Method::DELETE
                && let Some(id) = rest(path, "/v1/cast/receivers/")
            {
                return Ok(Some(cast.remove_receiver(&percent_decode(&id))));
            }
            if *method == Method::POST && path == "/v1/cast/play" {
                return cast
                    .cast_play(&self.read_body(req.body).await?)
                    .await
                    .map(Some);
            }
            if *method == Method::POST && path == "/v1/cast/control" {
                return cast
                    .cast_control(&self.read_body(req.body).await?)
                    .await
                    .map(Some);
            }
            if *method == Method::POST && path == "/v1/cast/stop" {
                return cast
                    .cast_stop(&self.read_body(req.body).await?)
                    .await
                    .map(Some);
            }
        }
        if let Some(chromecast) = self.chromecast()
            && path.starts_with("/v1/chromecast/")
        {
            if *method == Method::GET && path == "/v1/chromecast/devices" {
                return Ok(Some(json!({ "devices": chromecast.devices() })));
            }
            if *method == Method::POST && path == "/v1/chromecast/discover" {
                let body = self.read_body(req.body).await?;
                let timeout_ms = body.get("timeoutMs").and_then(Value::as_u64);
                let devices = chromecast.discover(timeout_ms).await;
                return Ok(Some(json!({ "devices": devices })));
            }
            if *method == Method::GET && path == "/v1/chromecast/status" {
                return Ok(Some(chromecast.status().await));
            }
            if *method == Method::POST && path == "/v1/chromecast/play" {
                let mut body = self.read_body(req.body).await?;
                let origin = Self::request_origin(req.headers, req.remote);
                return self
                    .play_chromecast(&chromecast, &mut body, origin.as_deref())
                    .await
                    .map(Some)
                    .map_err(|err| {
                        let code = err.status();
                        let json_body = err.to_json_body();
                        let msg = json_body
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("Chromecast playback failed")
                            .to_owned();
                        HttpError::with_body(code, msg, json_body)
                    });
            }
            if *method == Method::POST && path == "/v1/chromecast/control" {
                let body = self.read_body(req.body).await?;
                return chromecast
                    .control(&body)
                    .await
                    .map(Some)
                    .map_err(|(code, msg)| HttpError::new(code, msg));
            }
            if *method == Method::POST && path == "/v1/chromecast/stop" {
                let body = self.read_body(req.body).await?;
                return chromecast
                    .stop(&body)
                    .await
                    .map(Some)
                    .map_err(|(code, msg)| HttpError::new(code, msg));
            }
        }
        if *method == Method::GET && path == "/manifest.json" {
            return Ok(Some(json!({
                "id": "org.peartube.p2p",
                "version": "1.0.0",
                "name": "PearTube P2P",
                "description": "Decentralized Holepunch P2P channels & trackers",
                "resources": ["catalog", "stream"],
                "types": ["movie", "series"],
                "idPrefixes": ["tt", "imdb:", "clip:"],
                "catalogs": [
                    { "type": "movie", "id": "peartube-movies", "name": "PearTube Movies" },
                    { "type": "series", "id": "peartube-series", "name": "PearTube Series" }
                ]
            })));
        }
        if *method == Method::GET
            && let Some(kind) = catalog_kind(path)
        {
            let entries = match &node {
                Some(node) => node
                    .search(None, SearchOptions::default())
                    .await
                    .unwrap_or_default(),
                None => Vec::new(),
            };
            let mut seen: Vec<(String, Value)> = Vec::new();
            for entry in entries {
                let Some(meta) = stremio_meta(&entry) else {
                    continue;
                };
                if meta.get("type").and_then(Value::as_str) != Some(kind) {
                    continue;
                }
                let id = meta
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                if !seen.iter().any(|(seen, _)| *seen == id) {
                    seen.push((id, meta));
                }
            }
            let host = req.headers.get(header::HOST).and_then(|v| v.to_str().ok());
            let has_poster =
                self.options.poster.is_some() || node.as_ref().is_some_and(|n| n.meta().is_some());
            let mut metas = Vec::with_capacity(seen.len());
            for (_, mut meta) in seen {
                if has_poster
                    && let Some(host) = host
                    && let Value::Object(map) = &mut meta
                    && let Some(id) = map.get("id").and_then(Value::as_str).map(str::to_owned)
                {
                    map.insert(
                        "poster".to_owned(),
                        Value::String(format!("{}://{host}/v1/poster/{id}", proto(req))),
                    );
                }
                metas.push(meta);
            }
            return Ok(Some(json!({ "metas": metas })));
        }
        if *method == Method::GET
            && let Some(raw) = stream_id(path)
        {
            let id = stremio_to_pear_id(&raw);
            let mut entries = match &node {
                Some(node) => node
                    .search(Some(&id), SearchOptions::default())
                    .await
                    .unwrap_or_default(),
                None => Vec::new(),
            };
            self.via_api(req.headers, req.remote, &mut entries);
            let labels = futures_util::future::join_all(
                entries.iter().map(|entry| self.resolution_of(entry)),
            )
            .await;
            let mut streams = Vec::with_capacity(entries.len());
            for (index, entry) in entries.iter().enumerate() {
                let label = match entry.id.rsplit_once(':') {
                    Some((_, suffix))
                        if is_episode_suffix(suffix) && !has_episode_tag(&entry.title) =>
                    {
                        format!("{} {}", entry.title, suffix.to_uppercase())
                    }
                    _ => entry.title.clone(),
                };
                let name = if entry.local {
                    "PearTube (Local)".to_owned()
                } else {
                    format!("PearTube ({})", entry.source_kind)
                };
                let name = match labels.get(index).and_then(Option::as_ref) {
                    Some(resolution) => format!("{name}\n{resolution}"),
                    None => name,
                };
                let source = first_units(&entry.source, 8);
                let url = entry.stream_url.clone();
                streams.push(json!({
                    "name": name,
                    "title": format!("{label}\n{:.1} MB · {source}…", entry.size as f64 / 1_048_576.0),
                    "url": url,
                    "behaviorHints": {
                        "bingeGroup": format!("peartube-{}", first_units(&entry.source, 12)),
                        "notWebReady": true,
                        "videoSize": entry.size,
                    }
                }));
            }
            return Ok(Some(json!({ "streams": streams })));
        }
        Ok(None)
    }

    /// `POST /v1/entries/remove` and the worker's `remove`: the module's `remove_entries` with
    /// this API's mirror. A removal tells the event stream.
    pub async fn remove_entries(&self, node: &N, body: &Value) -> Result<Value, HttpError> {
        // Boxed: the removal future holds the node's search and remove futures; inline it would
        // grow the route future of every request past a worker thread's stack.
        let res = Box::pin(remove_entries(node, self.options.mirror.as_deref(), body)).await?;
        broadcast(&self.sse, "update");
        Ok(res)
    }

    /// The bytes of one request body, as the app parses it.
    async fn read_body(&self, body: &mut RequestBody) -> Result<Value, HttpError> {
        self.read_body_limited(body, MAX_BODY).await
    }

    /// A second read of the same body finds it empty.
    async fn read_body_limited(
        &self,
        body: &mut RequestBody,
        max_bytes: usize,
    ) -> Result<Value, HttpError> {
        let data = match std::mem::replace(body, RequestBody::Read(Ok(Bytes::new()))) {
            RequestBody::Unread(incoming) => read_all(incoming, max_bytes).await?,
            RequestBody::Read(read) => read?,
        };
        if data.len() > max_bytes {
            return Err(HttpError::new(413, "Body too large"));
        }
        if data.is_empty() {
            return Ok(Value::Object(Map::new()));
        }
        serde_json::from_slice(&data).map_err(|_| HttpError::new(400, "Body must be JSON"))
    }

    async fn sources_changed(&self, node: &N) {
        if let Some(changed) = &self.options.on_sources_changed {
            changed(node.list_sources().await);
        }
    }

    async fn sync_source_add_to_account(&self, node: &N, source: &crate::node::api::Source) {
        if source.primary {
            return;
        }
        let key = source.key.trim().to_ascii_lowercase();
        if !crate::protocol::is_hex64(&key) {
            return;
        }
        let status = node.account_sync_status().await;
        if !status.open || !status.writable || status.blind_mirror {
            return;
        }
        let kind = if source.kind.trim().is_empty() {
            "channel"
        } else {
            source.kind.trim()
        };
        let added_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let _ = node
            .account_put(
                &format!("source:{key}"),
                json!({
                    "key": key,
                    "kind": kind,
                    "alias": source.alias.trim(),
                    "addedAt": added_at,
                }),
            )
            .await;
    }

    async fn sync_source_remove_from_account(&self, node: &N, key: &str) {
        let key = key.trim().to_ascii_lowercase();
        if !crate::protocol::is_hex64(&key) {
            return;
        }
        let status = node.account_sync_status().await;
        if !status.open || !status.writable || status.blind_mirror {
            return;
        }
        let _ = node.account_delete(&format!("source:{key}")).await;
    }

    async fn meta_sources_changed(&self, meta: &crate::node::meta::MetaStore) {
        if let Some(changed) = &self.options.on_meta_sources_changed {
            changed(meta.list_sources()).await;
        }
    }

    fn fallback_p2p_only(&self) -> bool {
        self.options
            .p2p_only_metadata
            .as_ref()
            .is_some_and(|flag| flag())
    }

    /// Privacy modes have no clearnet fallback: answer with the art's `/v1/art` address, which
    /// waits for the peers, or with `missing` when no hash is known.
    async fn p2p_art_redirect(
        &self,
        meta: Option<&crate::node::meta::MetaStore>,
        kind: Art,
        tt: &str,
        hint: &str,
        missing: StatusCode,
    ) -> Response<Body> {
        let hash = if crate::meta_http::is_lower_hex64(hint) {
            hint.to_owned()
        } else {
            crate::meta_http::title_art_hash(meta, kind, tt, false).await
        };
        let location = if hash.is_empty() {
            None
        } else {
            HeaderValue::from_str(&format!("/v1/art/{hash}")).ok()
        };
        let mut response = Response::new(empty_body());
        cors(response.headers_mut());
        let Some(location) = location else {
            *response.status_mut() = missing;
            return response;
        };
        *response.status_mut() = StatusCode::FOUND;
        let headers = response.headers_mut();
        headers.insert(header::LOCATION, location);
        headers.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static(LEGACY_ART_CACHE_CONTROL),
        );
        response
    }

    /// `/v1/(poster|backdrop|logo)/<tt>`: the title's P2P art when this device holds the bytes,
    /// else the clearnet art. Privacy modes never reach the clearnet.
    async fn legacy_art_route(&self, kind: Art, tt: &str, url: &Url) -> Response<Body> {
        let missing = if query(url, "optional").as_deref() == Some("1") {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::NOT_FOUND
        };
        let hint = query(url, "hash").unwrap_or_default();
        let node = self.node();
        let meta = node.as_ref().and_then(|n| n.meta());
        let meta = meta.as_deref();
        // The privacy settings can change while a lookup runs, so each step reads them again.
        let blocked = || {
            crate::meta_http::is_clearnet_meta_blocked(
                node.as_ref().is_some_and(|n| n.private_routing()),
                meta,
                self.fallback_p2p_only(),
            )
        };
        if blocked() {
            return self.p2p_art_redirect(meta, kind, tt, &hint, missing).await;
        }
        // The clearnet is allowed: serve the P2P art only when this device holds the bytes, so
        // a title whose seeders are offline gets the clearnet copy at once.
        if let Some(art) = crate::meta_http::title_art(meta, kind, tt, true, &hint).await {
            let etag = HeaderValue::from_str(&format!("\"{}\"", art.hash)).ok();
            let mime = HeaderValue::from_str(&art.mime)
                .ok()
                .filter(|mime| !mime.is_empty())
                .unwrap_or_else(|| HeaderValue::from_static("image/webp"));
            let len = art.bytes.len();
            let mut response = full(Bytes::from(art.bytes));
            let headers = response.headers_mut();
            cors(headers);
            headers.insert(header::CONTENT_TYPE, mime);
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static(LEGACY_ART_CACHE_CONTROL),
            );
            headers.insert(
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            );
            if let Some(etag) = etag {
                headers.insert(header::ETAG, etag);
            }
            return response;
        }
        if blocked() {
            return self.p2p_art_redirect(meta, kind, tt, &hint, missing).await;
        }
        let lookup = match kind {
            Art::Poster => &self.options.poster,
            Art::Backdrop => &self.options.backdrop,
            Art::Logo => &self.options.logo,
        };
        let art = match lookup {
            Some(lookup) => lookup(tt.to_owned()).await,
            None => None,
        };
        if blocked() {
            return self.p2p_art_redirect(meta, kind, tt, &hint, missing).await;
        }
        if let Some(location) = art.as_deref()
            && let Some((mime, bytes)) = parse_data_url(location)
        {
            let len = bytes.len();
            let mut response = full(Bytes::from(bytes));
            let headers = response.headers_mut();
            cors(headers);
            headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("max-age=86400"),
            );
            headers.insert(
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            );
            return response;
        }
        let redirect = art.filter(|location| {
            is_http_link(location)
                && location.bytes().all(|b| (0x20..=0x7e).contains(&b))
                && HeaderValue::from_str(location).is_ok()
        });
        let mut response = Response::new(empty_body());
        *response.status_mut() = if redirect.is_some() {
            StatusCode::FOUND
        } else {
            missing
        };
        let headers = response.headers_mut();
        cors(headers);
        if let Some(location) = redirect
            && let Ok(value) = HeaderValue::from_str(&location)
        {
            headers.insert(header::LOCATION, value);
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("max-age=86400"),
            );
        }
        response
    }

    async fn meta_route(
        &self,
        req: &mut RequestContext<'_>,
        node: Option<&Arc<N>>,
    ) -> Result<Option<Value>, HttpError> {
        let body = if *req.method == Method::POST && req.url.path() == "/v1/meta/sources" {
            Some(self.read_body(req.body).await?)
        } else if *req.method == Method::POST && req.url.path() == "/v1/meta/cache" {
            Some(
                self.read_body_limited(req.body, crate::meta_http::MAX_META_CACHE_BODY)
                    .await?,
            )
        } else {
            None
        };
        let notify = || broadcast(&self.sse, "update");
        let ctx = crate::meta_http::MetaRouteCtx {
            method: req.method,
            url: req.url,
            has_node: node.is_some(),
            private_routing: node.is_some_and(|n| n.private_routing()),
            meta: node.and_then(|n| n.meta()),
            p2p_only_fn: self.options.p2p_only_metadata.as_ref(),
            settings: self.settings.as_ref(),
            introdb: self.options.introdb.as_ref(),
            segments_coordinator: &self.segments_coordinator,
            on_meta_sources_changed: self.options.on_meta_sources_changed.as_ref(),
            on_meta_source_removed: self.options.on_meta_source_removed.as_ref(),
            notify_update: &notify,
        };
        crate::meta_http::handle_meta_api_route(&ctx, body).await
    }

    fn has_token(&self, headers: &HeaderMap) -> bool {
        let Some(token) = self.token() else {
            return false;
        };
        let expected = format!("Bearer {token}");
        let actual = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());
        safe_equal(actual, Some(&expected))
    }

    fn is_owner(&self, req: &RequestContext<'_>) -> bool {
        if !same_origin(req.headers) {
            return false;
        }
        if self.token().is_some() {
            self.has_token(req.headers)
        } else {
            let host = req.headers.get(header::HOST).and_then(|v| v.to_str().ok());
            is_private(req.remote) && is_local_host(host)
        }
    }

    fn require_owner(&self, req: &RequestContext<'_>) -> Result<(), HttpError> {
        if self.token().is_some() {
            if !self.has_token(req.headers) {
                return Err(HttpError::new(401, "Unauthorized"));
            }
        } else if !is_private(req.remote) {
            return Err(HttpError::new(
                403,
                "Set PEARTUBE_API_TOKEN to change this relay over the internet",
            ));
        } else {
            let host = req.headers.get(header::HOST).and_then(|v| v.to_str().ok());
            if !is_local_host(host) {
                return Err(HttpError::new(
                    403,
                    "Open this relay by its IP address or .local name, or set PEARTUBE_API_TOKEN",
                ));
            }
        }
        if !same_origin(req.headers) {
            return Err(HttpError::new(
                403,
                "This relay can only be changed from its own page",
            ));
        }
        Ok(())
    }

    async fn media_of(&self, stream_url: &str) -> Option<MediaInfo> {
        let blob = self.blob()?;
        if blob.port == 0 {
            return None;
        }
        let search = Url::parse(stream_url).ok()?.query()?.to_owned();
        let shared = {
            let mut infos = self.media_infos.lock().unwrap();
            if let Some((_, known)) = infos.iter().find(|(k, _)| *k == search)
                && (matches!(known.info, Some(Some(_))) || known.at.elapsed() < RESOLUTION_RETRY)
            {
                known.shared.clone()
            } else {
                let (host, port) = (blob.host().to_owned(), blob.port);
                let probe = search.clone();
                let shared: futures_util::future::Shared<BoxFuture<'static, Option<MediaInfo>>> =
                    Box::pin(async move {
                        let read = |start: u64, len: usize| {
                            let host = host.clone();
                            let probe = probe.clone();
                            async move {
                                if len == 0 {
                                    return Ok(Vec::new());
                                }
                                read_stream(&host, port, &probe, start, start + (len as u64) - 1)
                                    .await
                                    .map_err(|error| io::Error::other(error.message().to_owned()))
                            }
                        };
                        media_info(read).await.ok().flatten()
                    })
                    .boxed()
                    .shared();
                infos.retain(|(k, _)| k != &search);
                if infos.len() >= 512 {
                    infos.remove(0);
                }
                infos.push((
                    search.clone(),
                    CachedMedia {
                        at: Instant::now(),
                        info: None,
                        shared: shared.clone(),
                    },
                ));
                shared
            }
        };
        let info = shared.await;
        if let Some((_, known)) = self
            .media_infos
            .lock()
            .unwrap()
            .iter_mut()
            .find(|(k, _)| *k == search)
        {
            known.info = Some(info.clone());
            known.at = Instant::now();
        }
        info
    }

    /// `resolutionOf`: the stream's resolution label, read from the blob server and cached.
    async fn resolution_of(&self, entry: &Entry) -> Option<String> {
        let info = self.media_of(&entry.stream_url).await?;
        let picture = info
            .video
            .into_iter()
            .find_map(|v| match (v.width, v.height) {
                (Some(width), Some(height)) if width > 0 && height > 0 => {
                    Some(VideoSize { width, height })
                }
                _ => None,
            })?;
        Some(resolution_label(picture))
    }

    /// `/v1/blob`: the same-origin path to the node's blob server, so browsers and clients that
    /// only admit private addresses for their configured add-on can still play.
    async fn blob_route(
        &self,
        method: &Method,
        url: &Url,
        range: Option<&HeaderValue>,
    ) -> Response<Body> {
        let blob = self.blob().unwrap();
        let download = query(url, "download");
        let up = UriQuery::without(url, "download").unwrap_or_default();
        let mut meta = None;
        if let Some(title) = &download {
            let cached = self.downloads.lock().unwrap().get(&up).cloned();
            let format = match cached {
                Some(format) => format,
                None => {
                    let head = read_stream(blob.host(), blob.port, &up, 0, 255).await.ok();
                    let format = sniff_download_format(head.as_deref());
                    if head.as_ref().is_some_and(|head| head.len() >= 4) {
                        let mut formats = self.downloads.lock().unwrap();
                        if formats.len() >= DOWNLOAD_CACHE_MAX {
                            formats.clear();
                        }
                        formats.insert(up.clone(), format.clone());
                    }
                    format
                }
            };
            meta = Some((format.1, content_disposition(title, &format.0)));
        }
        let target = if up.is_empty() {
            "/".to_owned()
        } else {
            format!("/?{up}")
        };
        let mut request = Request::builder().method(method.clone()).uri(format!(
            "http://{}:{}{target}",
            blob.host(),
            blob.port
        ));
        if let Some(range) = range {
            request = request.header(header::RANGE, range.clone());
        }
        let Ok(request) = request.body(Full::new(Bytes::new())) else {
            return error_response(StatusCode::BAD_GATEWAY);
        };
        let upstream = match CLIENT.request(request).await {
            Ok(upstream) => upstream,
            Err(_) => return error_response(StatusCode::BAD_GATEWAY),
        };
        let status = upstream.status();
        let copied: Vec<(hyper::header::HeaderName, HeaderValue)> = [
            "content-type",
            "content-length",
            "content-range",
            "accept-ranges",
        ]
        .iter()
        .filter_map(|name| {
            let name = hyper::header::HeaderName::from_bytes(name.as_bytes()).ok()?;
            let value = upstream.headers().get(&name)?.clone();
            Some((name, value))
        })
        .collect();
        let mut response = Response::new(
            upstream
                .into_body()
                .map_err(io::Error::other)
                .boxed_unsync(),
        );
        *response.status_mut() = status;
        let headers = response.headers_mut();
        cors(headers);
        for (name, value) in copied {
            headers.insert(name, value);
        }
        if let Some((mime, disposition)) = meta {
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_str(&mime)
                    .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream")),
            );
            headers.insert(
                header::CONTENT_DISPOSITION,
                HeaderValue::from_str(&disposition)
                    .unwrap_or_else(|_| HeaderValue::from_static("attachment")),
            );
        }
        response
    }

    /// `/web/peartube_web{,_lite,_h264,_h265,_vp9,_av1}.wasm{,.gz}` and `/web/player-worker.js`, with Brotli > gzip > raw
    /// for `.wasm`, direct `application/gzip` serving for `.wasm.gz`, ETag, and immutable caching
    /// when versioned via `?v=`.
    fn web_route(
        &self,
        method: &Method,
        path: &str,
        versioned: bool,
        request: &HeaderMap,
    ) -> Response<Body> {
        let name = &path[5..];
        let enc_hdr = request
            .get(header::ACCEPT_ENCODING)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        let accepts = |tok: &str| {
            enc_hdr.split(',').any(|part| {
                let mut segs = part.split(';');
                let enc = segs.next().unwrap_or("").trim();
                if !enc.eq_ignore_ascii_case(tok) {
                    return false;
                }
                !segs.any(|p| p.trim().eq_ignore_ascii_case("q=0"))
            })
        };
        let mut encoding: Option<&'static str> = None;
        let mut asset = None;
        if name.ends_with(".wasm")
            && accepts("br")
            && let Some(br) = self.web_asset(&format!("{name}.br"))
        {
            asset = Some(br);
            encoding = Some("br");
        }
        if asset.is_none()
            && name.ends_with(".wasm")
            && accepts("gzip")
            && let Some(gz) = self.web_asset(&format!("{name}.gz"))
        {
            asset = Some(gz);
            encoding = Some("gzip");
        }
        let Some((asset, etag)) = asset.or_else(|| self.web_asset(name)) else {
            return plain(StatusCode::NOT_FOUND, "not found");
        };
        let mut response = Response::new(if *method == Method::HEAD {
            empty_body()
        } else {
            Full::new(asset.clone())
                .map_err(|e| match e {})
                .boxed_unsync()
        });
        cors(response.headers_mut());
        isolation(response.headers_mut());
        response
            .headers_mut()
            .insert(header::ETAG, etag_value(&etag));
        response
            .headers_mut()
            .insert(header::VARY, HeaderValue::from_static("accept-encoding"));
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static(if versioned {
                "public, max-age=31536000, immutable"
            } else {
                "no-cache"
            }),
        );
        if not_modified(request, &etag) {
            *response.status_mut() = StatusCode::NOT_MODIFIED;
            return response;
        }
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(if name.ends_with(".gz") {
                "application/gzip"
            } else if name.ends_with(".wasm") {
                "application/wasm"
            } else {
                "text/javascript; charset=utf-8"
            }),
        );
        headers.insert(
            header::CONTENT_LENGTH,
            HeaderValue::from_str(&asset.len().to_string()).unwrap(),
        );
        if let Some(enc) = encoding {
            headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(enc));
        }
        response
    }

    fn web_asset(&self, name: &str) -> Option<(Bytes, String)> {
        if let Some(cached) = self.web_cache.lock().unwrap().get(name) {
            return Some(cached.clone());
        }
        let dir = self.options.web_dir.as_ref()?;
        let bytes = Bytes::from(std::fs::read(dir.join(name)).ok()?);
        let etag = etag_of(&bytes);
        let pair = (bytes, etag);
        self.web_cache
            .lock()
            .unwrap()
            .insert(name.to_owned(), pair.clone());
        Some(pair)
    }

    /// `/v1/events`: `srv.notify(event)` frames, one subscriber per response.
    fn events_route(&self) -> Response<Body> {
        let (sender, receiver) = mpsc::channel::<Bytes>(16);
        let _ = sender.try_send(Bytes::from_static(b": connected\n\n"));
        self.sse.lock().unwrap().push(sender);
        let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
            receiver
                .recv()
                .await
                .map(|bytes| (Ok::<_, io::Error>(Frame::data(bytes)), receiver))
        });
        let mut response = Response::new(StreamBody::new(stream).boxed_unsync());
        let headers = response.headers_mut();
        cors(headers);
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
        response
    }

    async fn external_stream_route(
        &self,
        method: &Method,
        token: &str,
        range: Option<&HeaderValue>,
    ) -> Response<Body> {
        let Some(external) = self.options.external.as_ref() else {
            return json_response(
                StatusCode::NOT_FOUND,
                &json!({ "error": "External streaming unavailable on this peer" }),
                false,
            );
        };
        let range_str = range.and_then(|v| v.to_str().ok());
        let proxied = external.proxy_stream(token, method, range_str).await;
        let mut response = Response::new(proxied.body.into_http_body());
        *response.status_mut() = status(proxied.status);
        let headers = response.headers_mut();
        cors(headers);
        for (k, v) in proxied.headers {
            if let (Ok(name), Ok(val)) = (
                hyper::header::HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(&v),
            ) {
                headers.insert(name, val);
            }
        }
        response
    }

    async fn discover_stream_route(
        &self,
        method: &Method,
        token: &str,
        range: Option<&HeaderValue>,
    ) -> Response<Body> {
        let Some(discover) = self.options.discover.as_ref() else {
            return json_response(
                StatusCode::NOT_FOUND,
                &json!({ "error": "Discover streaming unavailable on this peer" }),
                false,
            );
        };
        let range_str = range.and_then(|v| v.to_str().ok());
        let proxied = discover.stream(method, token, range_str).await;
        let mut response = Response::new(proxied.body.into_http_body());
        *response.status_mut() = status(proxied.status);
        let headers = response.headers_mut();
        cors(headers);
        for (k, v) in proxied.headers {
            if let (Ok(name), Ok(val)) = (
                hyper::header::HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(&v),
            ) {
                headers.insert(name, val);
            }
        }
        response
    }

    async fn discover_sub_route(&self, method: &Method, token: &str) -> Response<Body> {
        let Some(discover) = self.options.discover.as_ref() else {
            let mut response = Response::new(empty_body());
            *response.status_mut() = StatusCode::NOT_FOUND;
            cors(response.headers_mut());
            return response;
        };
        // Checked per request, so a privacy mode turned on after the watch reply still holds.
        if self.clearnet_meta_blocked() {
            let mut response = Response::new(empty_body());
            *response.status_mut() = StatusCode::NO_CONTENT;
            cors(response.headers_mut());
            return response;
        }
        let proxied = discover.subtitle(method, token).await;
        let mut response = Response::new(proxied.body.into_http_body());
        *response.status_mut() = status(proxied.status);
        let headers = response.headers_mut();
        cors(headers);
        for (k, v) in proxied.headers {
            if let (Ok(name), Ok(val)) = (
                hyper::header::HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(&v),
            ) {
                headers.insert(name, val);
            }
        }
        response
    }

    async fn external_route(
        &self,
        req: &mut RequestContext<'_>,
    ) -> Result<Option<Value>, HttpError> {
        let external =
            self.options.external.as_ref().ok_or_else(|| {
                HttpError::new(404, "External streaming unavailable on this peer")
            })?;
        let method = req.method;
        let path = req.url.path();
        if *method == Method::GET && path == "/v1/external/config" {
            return Ok(Some(external.get_config()));
        }
        if *method == Method::PUT && path == "/v1/external/config" {
            let body = self.read_body(req.body).await?;
            let res = external.update_config(body).await?;
            broadcast(&self.sse, "update");
            return Ok(Some(res));
        }
        if *method != Method::POST {
            return Ok(None);
        }
        let body = self.read_body(req.body).await?;
        match path {
            "/v1/external/test" => Ok(Some(value(external.test_target(body).await?)?)),
            "/v1/external/search" => {
                let mut res = external.search_streams(body).await?;
                self.via_api(req.headers, req.remote, &mut res.peartube.library);
                res.peartube_hits = crate::external::unified::format_peartube_hits(
                    &res.peartube.library,
                    &res.peartube.global,
                );
                Ok(Some(value(res)?))
            }
            "/v1/external/resolve" => {
                let cid = text(&body, "candidateId");
                let avoid = text(&body, "avoidProvider");
                Ok(Some(value(
                    external
                        .resolve_candidate_with_options(
                            &cid,
                            (!avoid.is_empty()).then_some(avoid.as_str()),
                        )
                        .await?,
                )?))
            }
            "/v1/external/refresh" => {
                let tok = text(&body, "token");
                let force = body.get("force").and_then(Value::as_bool).unwrap_or(true);
                Ok(Some(value(external.refresh_stream(&tok, force).await?)?))
            }
            "/v1/external/play" => {
                let start = req.start;
                let mut play = external
                    .resolve_play_until(body, &|| start.client_left())
                    .await?;
                if let crate::external::PlayResponse::PearTube {
                    ref mut entry,
                    ref mut stream_url,
                    ..
                } = play
                {
                    self.via_api(req.headers, req.remote, std::slice::from_mut(entry));
                    *stream_url = entry.stream_url.clone();
                }
                Ok(Some(value(play)?))
            }
            "/v1/external/prewarm" => Ok(Some(value(external.prewarm_play(body).await)?)),
            "/v1/external/save" => {
                let origin = Self::request_origin(req.headers, req.remote);
                let res = external
                    .save_to_peartube_with_origin(body, origin.as_deref())
                    .await?;
                broadcast(&self.sse, "update");
                Ok(Some(value(res)?))
            }
            _ => Ok(None),
        }
    }

    async fn catalog_route(&self, req: &RequestContext<'_>) -> Result<Option<Value>, HttpError> {
        let external = self
            .options
            .external
            .as_ref()
            .ok_or_else(|| HttpError::new(404, "Catalog unavailable on this peer"))?;
        if *req.method != Method::GET {
            return Ok(None);
        }
        let path = req.url.path();
        if path == "/v1/catalog/browse" {
            let browse = crate::external::catalog::CatalogBrowseQuery {
                media_type: query(req.url, "type").unwrap_or_default(),
                list: query(req.url, "list")
                    .or_else(|| query(req.url, "catalog"))
                    .unwrap_or_default(),
                genre: query(req.url, "genre").unwrap_or_default(),
                query: query(req.url, "q")
                    .filter(|s| !s.is_empty())
                    .or_else(|| query(req.url, "query").filter(|s| !s.is_empty()))
                    .or_else(|| query(req.url, "search").filter(|s| !s.is_empty()))
                    .unwrap_or_default(),
                skip: query(req.url, "skip")
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0),
            };
            return Ok(Some(value(external.browse_catalog(browse).await)?));
        }
        if let Some(raw_id) = rest(path, "/v1/catalog/title/") {
            let id = percent_decode(&raw_id);
            let type_hint = query(req.url, "type").unwrap_or_default();
            return Ok(Some(value(external.title_detail(&id, &type_hint).await?)?));
        }
        if let Some(raw_id) = path.strip_prefix("/v1/catalog/similar/")
            && !raw_id.is_empty()
            && !raw_id.contains('/')
        {
            use crate::external::similar::{SimilarQuery, number_text};
            let id = percent_decode(raw_id);
            let number = |name: &str| number_text(query(req.url, name).as_deref());
            let similar = SimilarQuery::new(
                &query(req.url, "type").unwrap_or_default(),
                number("skip"),
                number("limit"),
            );
            return Ok(Some(value(external.similar_catalog(&id, similar).await?)?));
        }
        Ok(None)
    }
    fn enrich_chromecast_play_body(&self, body: &mut Value) {
        let Some(disc) = self.options.discover.as_ref() else {
            return;
        };
        let Some(obj) = body.as_object_mut() else {
            return;
        };
        if obj.contains_key("formats")
            || obj.contains_key("streamingData")
            || obj.contains_key("adaptiveFormats")
        {
            return;
        }
        let has_str = |k: &str| {
            obj.get(k)
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty())
        };
        if has_str("contentType")
            || has_str("mimeType")
            || has_str("container")
            || has_str("vcodec")
            || has_str("video")
            || has_str("acodec")
            || has_str("audio")
            || obj.get("hls").and_then(Value::as_bool) == Some(true)
        {
            return;
        }
        let has_title = has_str("title");
        let raw_url = obj
            .get("url")
            .or_else(|| obj.get("mediaUrl"))
            .or_else(|| obj.get("streamUrl"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let path_owned = Url::parse(raw_url)
            .map(|u| u.path().to_owned())
            .unwrap_or_else(|_| raw_url.split('?').next().unwrap_or(raw_url).to_owned());
        let Some(tok) = discover_stream_token(&path_owned) else {
            return;
        };
        let Some(meta) = disc.describe_stream_token(tok) else {
            return;
        };
        obj.insert("contentType".to_owned(), Value::String(meta.content_type));
        obj.insert("container".to_owned(), Value::String(meta.container));
        obj.insert("hls".to_owned(), Value::Bool(meta.hls));
        obj.insert("kind".to_owned(), Value::String(meta.kind));
        if !meta.source.is_empty() {
            obj.insert("source".to_owned(), Value::String(meta.source));
        }
        if let Some(v) = meta.video {
            obj.insert("vcodec".to_owned(), Value::String(v));
        } else {
            obj.insert("vcodec".to_owned(), Value::String("none".to_owned()));
        }
        if let Some(a) = meta.audio {
            obj.insert("acodec".to_owned(), Value::String(a));
        }
        if meta.height > 0 && !obj.contains_key("height") {
            obj.insert("height".to_owned(), Value::from(meta.height));
        }
        if !has_title && !meta.title.is_empty() {
            obj.insert("title".to_owned(), Value::String(meta.title));
        }
    }
}

/// `removeEntries`: one entry by `key`, every track of an album by `seriesKey`, or a list of
/// `ids` or of whole announce `keys`, in one request. Each file matched loses every announce this
/// node's channel holds for it; the node then reclaims the file's blocks unless another announce
/// still points at them. A file the `mirror` placed in its import folder or staging is deleted,
/// with its ledger row, so no later scan imports it again (`file: "deleted"`); one the owner put
/// in the import folder stays (`file: "kept"`). An entry from another channel is that channel's to
/// remove: it is listed in `notRemoved`, never touched. With no mirror no file is touched.
pub async fn remove_entries<N: Node>(
    node: &N,
    mirror: Option<&dyn Mirror>,
    body: &Value,
) -> Result<Value, HttpError> {
    let clean = |value: Option<&Value>| {
        js_trim(value.and_then(Value::as_str).unwrap_or_default()).to_owned()
    };
    let list = |value: Option<&Value>| -> Vec<String> {
        let items = value.and_then(Value::as_array).map(Vec::as_slice);
        items
            .unwrap_or_default()
            .iter()
            .map(|item| clean(Some(item)))
            .filter(|item| !item.is_empty())
            .take(2000)
            .collect()
    };
    let key = clean(body.get("key"));
    let series_key = clean(body.get("seriesKey")).to_lowercase();
    let (ids, keys) = (list(body.get("ids")), list(body.get("keys")));
    if key.is_empty() && series_key.is_empty() && ids.is_empty() && keys.is_empty() {
        return Err(HttpError::new(
            400,
            "key, seriesKey, ids or keys is required",
        ));
    }
    let own = node.status().await.channel;
    let rows = node
        .search(None, SearchOptions::default())
        .await
        .map_err(node_error)?;
    let picked: Vec<&Entry> = rows
        .iter()
        .filter(|row| {
            row.key == key
                || (!series_key.is_empty() && row.series_key == series_key)
                || ids.contains(&row.id)
                || keys.contains(&row.key)
        })
        .collect();
    // A key the listing does not show (a duplicate announce, or one written before it) is
    // still removed as asked.
    if !key.is_empty() && picked.is_empty() {
        node.remove(&key).await.map_err(node_error)?;
        return Ok(json!({ "removed": [{ "key": key }], "notRemoved": [], "filesDeleted": 0 }));
    }
    let reason = |error: N::Error| {
        Some(error.to_string())
            .filter(|message| !message.is_empty())
            .unwrap_or_else(|| "Remove failed".to_owned())
    };
    let mut not_removed: Vec<Value> = picked
        .iter()
        .filter(|row| row.source != own)
        .map(
            |row| json!({ "key": row.key, "id": row.id, "reason": "Published by another channel" }),
        )
        .collect();
    // One row for every announce removed, so the count the caller reports is the count done.
    // The reference tries again while a file it picked is still listed; each file is settled
    // by its first try, removed or not, so one pass over the picked rows is all of it.
    let mut removed: Vec<Map<String, Value>> = Vec::new();
    let mut gone: Vec<(String, String)> = Vec::new();
    for row in picked.iter().filter(|row| row.source == own) {
        match node.remove(&row.key).await {
            Ok(()) => {
                let named = row.music.as_ref().and_then(|music| music.title.as_ref());
                let title = named
                    .filter(|title| !title.is_empty())
                    .unwrap_or(&row.title);
                removed.push(object(json!({
                    "key": row.key, "id": row.id, "sha256": row.sha256, "title": title,
                })));
                gone.push((row.id.clone(), row.sha256.clone()));
            }
            Err(error) => not_removed.push(json!({
                "key": row.key, "id": row.id, "reason": reason(error),
            })),
        }
    }
    // A key the listing collapses away (a sibling announce for the same file, which the
    // catalog shows as one record) is still removed when the caller names it.
    for unseen in keys
        .iter()
        .filter(|key| !picked.iter().any(|row| row.key == **key))
    {
        match node.remove(unseen).await {
            Ok(()) => {
                removed.push(object(json!({
                    "key": unseen, "id": null, "sha256": null, "title": null,
                })));
                // Its file is unknown: the app asks about `null/null`, which names none.
                gone.push(("null".to_owned(), "null".to_owned()));
            }
            Err(error) => not_removed.push(json!({
                "key": unseen, "id": null, "reason": reason(error),
            })),
        }
    }
    let fate = match mirror {
        Some(mirror) => mirror.forget_imported(gone.clone()).await,
        None => Vec::new(),
    };
    let mut files_deleted = 0;
    for (row, (id, sha256)) in removed.iter_mut().zip(&gone) {
        let file_key = format!("{id}/{sha256}");
        let file = fate
            .iter()
            .find(|(key, _)| *key == file_key)
            .map(|(_, file)| *file);
        files_deleted += usize::from(file == Some("deleted"));
        row.insert("file".to_owned(), json!(file));
    }
    Ok(json!({ "removed": removed, "notRemoved": not_removed, "filesDeleted": files_deleted }))
}

fn external_stream_token(path: &str) -> Option<&str> {
    let tok = path.strip_prefix("/v1/external/stream/")?;
    (tok.len() == 48 && tok.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))).then_some(tok)
}

fn discover_stream_token(path: &str) -> Option<&str> {
    let tok = path.strip_prefix("/v1/discover/stream/")?;
    (tok.len() == 48 && tok.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))).then_some(tok)
}

fn discover_sub_token(path: &str) -> Option<&str> {
    let tok = path.strip_prefix("/v1/discover/sub/")?;
    (tok.len() == 48 && tok.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))).then_some(tok)
}

/// The parts of one request `route` reads.
struct RequestContext<'a> {
    method: &'a Method,
    url: &'a Url,
    headers: &'a HeaderMap,
    remote: SocketAddr,
    body: &'a mut RequestBody,
    start: &'a Start,
}

/// A request's body: a write's is read before its route runs (see [`Start`]), a read's when its
/// route asks for it.
enum RequestBody {
    Unread(Incoming),
    Read(Result<Bytes, HttpError>),
}

/// The largest body any route reads: `read_body_limited` answers 413 above the route's own limit.
const MAX_READ: usize = if MAX_BODY > crate::meta_http::MAX_META_CACHE_BODY {
    MAX_BODY
} else {
    crate::meta_http::MAX_META_CACHE_BODY
};

/// The bytes of one request body; 413 once they pass `max_bytes`.
async fn read_all(mut incoming: Incoming, max_bytes: usize) -> Result<Bytes, HttpError> {
    let mut data = Vec::new();
    while let Some(frame) = incoming.frame().await {
        let frame = frame.map_err(|error| HttpError::new(400, error.to_string()))?;
        let Some(chunk) = frame.data_ref() else {
            continue;
        };
        if data.len() + chunk.len() > max_bytes {
            return Err(HttpError::new(413, "Body too large"));
        }
        data.extend_from_slice(chunk);
    }
    Ok(data.into())
}

fn search_frame(event: &str, data: &impl serde::Serialize) -> Bytes {
    let mut bytes = Vec::from(b"event: ");
    bytes.extend_from_slice(event.as_bytes());
    bytes.extend_from_slice(b"\ndata: ");
    serde_json::to_writer(&mut bytes, data).expect("source events contain JSON values");
    bytes.extend_from_slice(b"\n\n");
    bytes.into()
}

fn owner_error(error: HttpError) -> Response<Body> {
    json_response(
        status(error.status()),
        &json!({"error": error.message}),
        true,
    )
}

fn discover_thumb_path(path: &str) -> Option<&str> {
    let token = path.strip_prefix("/v1/discover/thumb/")?;
    (token.len() == 20 && token.bytes().all(|byte| byte.is_ascii_hexdigit())).then_some(token)
}

/// `/^\/v1\/providers\/([a-z0-9-]+)\/thumb\/([\w-]{1,64})$/`: the provider's name and the result's
/// id in the path of a picture.
fn thumb_path(path: &str) -> Option<(&str, &str)> {
    let (name, id) = path.strip_prefix("/v1/providers/")?.split_once("/thumb/")?;
    let named = !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
    let identified = (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
    (named && identified).then_some((name, id))
}

fn broadcast(sse: &Mutex<Vec<mpsc::Sender<Bytes>>>, event: &str) {
    let frame = Bytes::from(format!("data: {}\n\n", json!({ "event": event })));
    let mut clients = sse.lock().unwrap();
    clients.retain(|sender| sender.try_send(frame.clone()).is_ok());
}

fn corp(headers: &mut HeaderMap) {
    headers.insert(
        header::HeaderName::from_static("cross-origin-resource-policy"),
        HeaderValue::from_static("cross-origin"),
    );
}

/// The app's `CORS`: GET/HEAD/OPTIONS only, exposing Range headers for players.
fn cors(headers: &mut HeaderMap) {
    corp(headers);
    for (name, value) in [
        (
            header::HeaderName::from_static("access-control-allow-origin"),
            "*",
        ),
        (
            header::HeaderName::from_static("access-control-allow-methods"),
            "GET, HEAD, OPTIONS",
        ),
        (
            header::HeaderName::from_static("access-control-allow-headers"),
            "content-type, authorization, range",
        ),
        (
            header::HeaderName::from_static("access-control-expose-headers"),
            "content-length, content-range, accept-ranges, content-disposition",
        ),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
}

fn is_owner_path(path: &str) -> bool {
    path == "/v1/settings"
        || path == "/v1/diagnostics"
        || path == "/v1/restart"
        || path.starts_with("/v1/identity")
        || path.starts_with("/v1/vault")
        || path.starts_with("/v1/account")
        || path.starts_with("/v1/pair")
        || (path.starts_with("/v1/discover")
            && !path.starts_with("/v1/discover/stream/")
            && !path.starts_with("/v1/discover/sub/"))
        || (path.starts_with("/v1/external") && !path.starts_with("/v1/external/stream/"))
        || path == "/v1/meta/sources"
        || path.starts_with("/v1/meta/sources/")
}

/// The writes that `handle` does not start once their body is read. The reasons are in
/// `docs/port-notes-01269456c.md`, "HTTP handlers across a suspend or a dropped client".
fn starts_itself(method: &Method, path: &str) -> bool {
    // The node change runs in `finish_node_change`. The wait for the settings lock before it, and
    // the answer after it, go with the client.
    let node_change = (*method == Method::PUT && path == "/v1/settings")
        || (*method == Method::POST && path == "/v1/restart");
    // The claim waits for the owner record and gives up the identity lock when its client leaves.
    // The relay's reopen after it runs in `finish_node_change`.
    let claim = *method == Method::POST && path == "/v1/identity/recover";
    // A writer change starts itself once its turn in the writer order comes: one still queued is
    // dropped, as before.
    let writer_change = (*method == Method::POST && path == "/v1/identity/writers")
        || (matches!(*method, Method::DELETE | Method::PATCH | Method::PUT)
            && path.starts_with("/v1/identity/writers/"));
    node_change || claim || writer_change
}

fn is_write(method: &Method) -> bool {
    matches!(
        *method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    )
}

fn is_local_host(raw: Option<&str>) -> bool {
    let Some(raw) = raw.filter(|s| !s.is_empty()) else {
        return false;
    };
    let Ok(parsed) = Url::parse(&format!("http://{raw}")) else {
        return false;
    };
    let Some(host) = parsed.host_str() else {
        return false;
    };
    let clean = host
        .strip_prefix('[')
        .unwrap_or(host)
        .strip_suffix(']')
        .unwrap_or(host)
        .to_lowercase();
    clean == "localhost"
        || clean.ends_with(".local")
        || crate::ssrf::ipv4_parts(&clean).is_some()
        || ipv6_groups(&clean).is_some()
}

/// The app's `ISOLATION`, for the pages and assets it serves itself.
fn isolation(headers: &mut HeaderMap) {
    headers.insert(
        header::HeaderName::from_static("cross-origin-opener-policy"),
        HeaderValue::from_static("same-origin"),
    );
    headers.insert(
        header::HeaderName::from_static("cross-origin-embedder-policy"),
        HeaderValue::from_static("credentialless"),
    );
}

fn empty_body() -> Body {
    Empty::new().map_err(|e| match e {}).boxed_unsync()
}

fn full(bytes: Bytes) -> Response<Body> {
    Response::new(Full::new(bytes).map_err(|e| match e {}).boxed_unsync())
}

/// The app's `etagOf`: the start of the bytes' 32-byte BLAKE2b hash. A 16-byte BLAKE2b hash is
/// another hash, not the start of this one.
fn etag_of(bytes: &[u8]) -> String {
    let hash = blake2b_simd::Params::new().hash_length(32).hash(bytes);
    format!("\"{}\"", &hash.to_hex()[..32])
}

fn etag_value(etag: &str) -> HeaderValue {
    HeaderValue::from_str(etag).expect("a quoted hex tag")
}

/// The app's `notModified`: `If-None-Match` may be `*`, a list, more than one line, or a tag that
/// a proxy made weak (`W/"…"`). A tag holds no quote inside, so finding the quoted tag anywhere is
/// a match.
fn not_modified(request: &HeaderMap, etag: &str) -> bool {
    let lines: Vec<_> = request
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .map(|line| String::from_utf8_lossy(line.as_bytes()))
        .collect();
    let sent = lines.join(", ");
    sent.trim() == "*" || sent.contains(etag)
}

/// The whole library on every visit: a browser that holds this exact answer gets 304 and no body.
/// The links in it name the host the client asked for, so the tag covers the finished bytes.
fn library_response(request: &HeaderMap, library: &Value) -> Response<Body> {
    let bytes = Bytes::from(serde_json::to_string(library).unwrap_or_else(|_| "{}".to_owned()));
    let etag = etag_of(&bytes);
    let mut response = if not_modified(request, &etag) {
        error_response(StatusCode::NOT_MODIFIED)
    } else {
        let mut response = full(bytes);
        cors(response.headers_mut());
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
    };
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-cache"),
    );
    headers.insert(header::ETAG, etag_value(&etag));
    response
}

fn json_response(
    status: StatusCode,
    value: &impl serde::Serialize,
    restricted: bool,
) -> Response<Body> {
    let text = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_owned());
    let mut response = full(Bytes::from(text));
    *response.status_mut() = status;
    if restricted {
        corp(response.headers_mut());
    } else {
        cors(response.headers_mut());
    }
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

/// `res.writeHead(status, CORS); res.end(text)`: no content type, as the app writes it.
fn plain(status: StatusCode, body: &str) -> Response<Body> {
    let mut response = full(Bytes::from(body.to_owned()));
    *response.status_mut() = status;
    cors(response.headers_mut());
    response
}

fn error_response(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(empty_body());
    *response.status_mut() = status;
    cors(response.headers_mut());
    response
}

fn status(code: u16) -> StatusCode {
    StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST)
}

fn object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        _ => Map::new(),
    }
}

/// `{...a, ...b}`: `b`'s keys overwrite `a`'s, keeping the position the first one had.
fn merge(a: Value, b: Value) -> Value {
    let mut map = object(a);
    for (key, value) in object(b) {
        map.insert(key, value);
    }
    Value::Object(map)
}

fn value<T: serde::Serialize>(value: T) -> Result<Value, HttpError> {
    serde_json::to_value(value).map_err(|error| HttpError::new(400, error.to_string()))
}

fn node_error<E: std::fmt::Display>(error: E) -> HttpError {
    HttpError::new(400, error.to_string())
}

/// An error with a `code` answers `{ error, code }` at `err.status || 400`, as `http.js` does.
fn coded_error(error: crate::node::api::CodedError) -> HttpError {
    match error.code {
        Some(code) => HttpError::with_body(
            error.status,
            error.message.clone(),
            json!({ "error": error.message, "code": code }),
        ),
        None => HttpError::new(error.status, error.message),
    }
}

/// A node status, with `Number` fields printed as JavaScript prints them.
fn status_object(status: Status) -> Map<String, Value> {
    object(serde_json::to_value(status).unwrap_or(Value::Null))
}

fn text(body: &Value, key: &str) -> String {
    body.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn text_or(body: &Value, key: &str, fallback: &str) -> String {
    body.get(key)
        .and_then(Value::as_str)
        .unwrap_or(fallback)
        .to_owned()
}

fn js_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0 && !n.is_nan()),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

fn is_http_link(link: &str) -> bool {
    let lower = link.to_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

/// `Number(raw) || 0`: NaN, empty and missing read as zero; integers keep their integer form.
fn js_number(raw: Option<&str>) -> Number {
    let parsed = raw
        .map(str::trim)
        .and_then(|raw| raw.parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .unwrap_or(0.0);
    if parsed.fract() == 0.0 && parsed.abs() <= 9_007_199_254_740_991.0 {
        Number::from(parsed as i64)
    } else {
        Number::from_f64(parsed).unwrap_or_else(|| Number::from(0))
    }
}

fn query(url: &Url, name: &str) -> Option<String> {
    url.query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

/// `PRIVATE_ADDR`: loopback, RFC 1918, CGNAT/Tailscale, link-local and IPv6 ULA/link-local.
fn is_private(remote: SocketAddr) -> bool {
    fn v4(ip: std::net::Ipv4Addr) -> bool {
        let [a, b, ..] = ip.octets();
        ip.is_loopback()
            || a == 10
            || (a == 192 && b == 168)
            || (a == 172 && (16..=31).contains(&b))
            || (a == 100 && (64..=127).contains(&b))
            || (a == 169 && b == 254)
    }
    match remote.ip() {
        IpAddr::V4(ip) => v4(ip),
        IpAddr::V6(ip) => {
            if let Some(mapped) = ip.to_ipv4_mapped() {
                return v4(mapped);
            }
            ip.is_loopback()
                || (ip.segments()[0] & 0xffc0) == 0xfe80
                || (ip.segments()[0] & 0xfe00) == 0xfc00
        }
    }
}

/// `reqProto`: `https` behind a local TLS terminator, `http` otherwise.
fn proto(req: &RequestContext<'_>) -> &'static str {
    scheme(req.headers, req.remote)
}

fn scheme(headers: &HeaderMap, remote: SocketAddr) -> &'static str {
    let forwarded = headers
        .get("x-forwarded-proto")
        .and_then(|value| value.to_str().ok());
    if is_private(remote) && forwarded == Some("https") {
        "https"
    } else {
        "http"
    }
}

/// Whether an `Origin` names this relay; a browser on another site is refused settings writes.
fn same_origin(headers: &HeaderMap) -> bool {
    let Some(origin) = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
    else {
        return true;
    };
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let Ok(url) = Url::parse(origin) else {
        return false;
    };
    let Some(name) = url.host_str() else {
        return false;
    };
    let name = if name.contains(':') {
        format!("[{name}]")
    } else {
        name.to_owned()
    };
    let own = match url.port() {
        Some(port) => format!("{name}:{port}"),
        None => name,
    };
    own == host
}

/// The first `len` UTF-16 units, as the app's `slice` counts.
fn first_units(text: &str, len: usize) -> String {
    let units: Vec<u16> = text.encode_utf16().take(len).collect();
    String::from_utf16_lossy(&units)
}

/// `path` without `prefix` and with exactly `len` hexadecimal units, case preserved.
fn hex_tail(path: &str, prefix: &str, len: usize) -> Option<String> {
    let tail = path.strip_prefix(prefix)?;
    (tail.len() == len && tail.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| tail.to_owned())
}

fn rest(path: &str, prefix: &str) -> Option<String> {
    let tail = path.strip_prefix(prefix)?;
    (!tail.is_empty() && !tail.contains('/')).then(|| tail.to_owned())
}

fn job_id(path: &str) -> Option<String> {
    let tail = path.strip_prefix("/v1/jobs/")?;
    is_job_uuid(tail).then(|| tail.to_owned())
}

fn job_retry_id(path: &str) -> Option<String> {
    let tail = path.strip_prefix("/v1/jobs/")?.strip_suffix("/retry")?;
    is_job_uuid(tail).then(|| tail.to_owned())
}

fn is_job_uuid(tail: &str) -> bool {
    tail.len() == 36
        && tail
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f' | b'-'))
}

fn plugin_name(path: &str) -> Option<String> {
    let tail = path.strip_prefix("/v1/plugins/")?.strip_suffix("/run")?;
    (!tail.is_empty() && !tail.contains('/')).then(|| tail.to_owned())
}

/// `/v1/providers/<name>/(search|browse|mirror)`, as the name still encoded and the call.
fn provider_call(path: &str) -> Option<(&str, ProviderCall)> {
    let (name, call) = path.strip_prefix("/v1/providers/")?.split_once('/')?;
    let call = match call {
        "search" => ProviderCall::Search,
        "browse" => ProviderCall::Browse,
        "mirror" => ProviderCall::Mirror,
        _ => return None,
    };
    (!name.is_empty()).then_some((name, call))
}

const LEGACY_ART_CACHE_CONTROL: &str = "public, max-age=86400";

/// `/v1/(poster|backdrop|logo)/(tt` + five to ten digits + `)`.
fn art_match(path: &str) -> Option<(Art, &str)> {
    let tail = path.strip_prefix("/v1/")?;
    let (kind, id) = tail.split_once('/')?;
    let kind = match kind {
        "poster" => Art::Poster,
        "backdrop" => Art::Backdrop,
        "logo" => Art::Logo,
        _ => return None,
    };
    crate::art::is_imdb_id(id).then_some((kind, id))
}

fn safe_raster_mime(mime: &str) -> Option<&'static str> {
    const ALLOWED: [&str; 9] = [
        "image/png",
        "image/jpeg",
        "image/jpg",
        "image/webp",
        "image/gif",
        "image/avif",
        "image/bmp",
        "image/x-icon",
        "image/vnd.microsoft.icon",
    ];
    ALLOWED
        .iter()
        .copied()
        .find(|allowed| mime.eq_ignore_ascii_case(allowed))
}

fn has_valid_base64_shape(b64: &str) -> bool {
    let mut data_len = 0usize;
    let mut pad_len = 0usize;
    for byte in b64.bytes() {
        match byte {
            b'\r' | b'\n' => {}
            b'=' => pad_len += 1,
            _ if pad_len > 0 => return false,
            _ => data_len += 1,
        }
    }
    data_len >= 2
        && data_len % 4 != 1
        && (pad_len == 0 || (pad_len <= 2 && (data_len + pad_len).is_multiple_of(4)))
}

fn parse_data_url(raw: &str) -> Option<(&'static str, Vec<u8>)> {
    let prefix = raw.get(..5)?;
    if !prefix.eq_ignore_ascii_case("data:") {
        return None;
    }
    let rest = raw.get(5..)?;
    let (meta, b64) = rest.split_once(',')?;
    if b64.is_empty() || !has_valid_base64_shape(b64) {
        return None;
    }
    let mut parts = meta.split(';');
    let mime = safe_raster_mime(parts.next()?)?;
    let params: Vec<&str> = parts.collect();
    if !params
        .last()
        .is_some_and(|p| p.eq_ignore_ascii_case("base64"))
    {
        return None;
    }
    let is_param_byte = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'=' | b'.' | b'+' | b'-');
    if params[..params.len() - 1]
        .iter()
        .any(|p| p.is_empty() || !p.bytes().all(is_param_byte))
    {
        return None;
    }
    let decoded = crate::node::hash_state::base64_decode(b64)?;
    (!decoded.is_empty()).then_some((mime, decoded))
}

/// `/catalog/(movie|series)/<anything>.json`.
fn catalog_kind(path: &str) -> Option<&'static str> {
    let tail = path.strip_prefix("/catalog/")?;
    let (kind, name) = tail.split_once('/')?;
    let kind = match kind {
        "movie" => "movie",
        "series" => "series",
        _ => return None,
    };
    (name.ends_with(".json") && !name.contains('/')).then_some(kind)
}

/// `/stream/<type>/<id>.json`, the id still percent-encoded.
fn stream_id(path: &str) -> Option<String> {
    let tail = path.strip_prefix("/stream/")?;
    let (_, id) = tail.split_once('/')?;
    let id = id.strip_suffix(".json")?;
    (!id.is_empty()).then(|| id.to_owned())
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let hex = |at: usize| {
            bytes
                .get(at)
                .and_then(|byte| (*byte as char).to_digit(16))
                .map(|digit| digit as u8)
        };
        if bytes[index] == b'%'
            && let (Some(high), Some(low)) = (hex(index + 1), hex(index + 2))
        {
            out.push((high << 4) | low);
            index += 3;
            continue;
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The query string without one parameter, re-serialized the way `URLSearchParams` writes it.
struct UriQuery;

impl UriQuery {
    fn without(url: &Url, name: &str) -> Option<String> {
        let pairs: Vec<(String, String)> = url
            .query_pairs()
            .filter(|(key, _)| key != name)
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
        if pairs.is_empty() {
            return None;
        }
        let mut form = url::form_urlencoded::Serializer::new(String::new());
        form.extend_pairs(pairs);
        Some(form.finish())
    }
}

/// `stremioToPearId`.
fn stremio_to_pear_id(raw: &str) -> String {
    let clean = percent_decode(raw);
    let clean = match clean
        .strip_suffix(".json")
        .or_else(|| clean.strip_suffix(".JSON"))
    {
        Some(stripped) => stripped.to_owned(),
        None => {
            let lower = clean.to_lowercase();
            if lower.ends_with(".json") {
                clean[..clean.len() - 5].to_owned()
            } else {
                clean
            }
        }
    };
    if let Some(imdb) = imdb_only(&clean) {
        return format!("imdb:{}", imdb.to_lowercase());
    }
    if let Some((imdb, season, episode)) = episode_link(&clean) {
        return format!("imdb:{}:s{:02}e{:02}", imdb.to_lowercase(), season, episode);
    }
    clean.to_lowercase()
}

fn digits(value: &str) -> Option<u64> {
    (!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| value.parse().ok())
        .flatten()
}

/// `tt` and digits only.
fn imdb_only(value: &str) -> Option<&str> {
    let rest = value
        .strip_prefix("tt")
        .or_else(|| value.strip_prefix("TT"))?;
    (rest.bytes().all(|byte| byte.is_ascii_digit()) && !rest.is_empty()).then_some(value)
}

/// `<tt-id>:<season>:<episode>`.
fn episode_link(value: &str) -> Option<(&str, u64, u64)> {
    let mut parts = value.split(':');
    let imdb = parts.next()?;
    imdb_only(imdb)?;
    let season = digits(parts.next()?)?;
    let episode = digits(parts.next()?)?;
    if parts.next().is_some() {
        return None;
    }
    Some((imdb, season, episode))
}

/// `\bS\d{2}E\d{2,3}\b`, case-insensitive: a release name states the episode.
fn has_episode_tag(title: &str) -> bool {
    let bytes = title.as_bytes();
    for index in 0..bytes.len() {
        if bytes[index] != b'S' && bytes[index] != b's' {
            continue;
        }
        if index > 0 {
            let previous = bytes[index - 1];
            if previous.is_ascii_alphanumeric() || previous == b'_' {
                continue;
            }
        }
        if let Some(end) = episode_tag_end(&bytes[index..]) {
            let next = bytes.get(index + end);
            if next.is_none_or(|next| !next.is_ascii_alphanumeric() && *next != b'_') {
                return true;
            }
        }
    }
    false
}

/// The length of an `S\d{2}E\d{2,3}` tag at the start of `tag`, upper or lower case.
fn episode_tag_end(tag: &[u8]) -> Option<usize> {
    if tag.len() < 6 || !matches!(tag[0], b'S' | b's') || !matches!(tag[3], b'E' | b'e') {
        return None;
    }
    if !tag[1..3].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let digits = tag[4..]
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    (2..=3).contains(&digits).then_some(4 + digits)
}

/// A trailing ` S\d{2}E\d{2,3}` on a series title, which names the show, not the episode.
fn strip_episode_tag(title: &str) -> String {
    let trimmed = title.trim_end();
    let Some(space) = trimmed.rfind(' ') else {
        return title.to_owned();
    };
    let tail = &trimmed[space + 1..];
    match episode_tag_end(tail.as_bytes()) {
        Some(end) if end == tail.len() => trimmed[..space].to_owned(),
        _ => title.to_owned(),
    }
}

/// `s\d{2}e\d{2,3}` lower-case, as the stream label matcher spells it.
fn is_episode_suffix(tag: &str) -> bool {
    let bytes = tag.as_bytes();
    (6..=7).contains(&bytes.len())
        && matches!(episode_tag_end(bytes), Some(end) if end == bytes.len())
}

/// `pearToStremioMeta`: catalog tiles must be ids another addon can describe.
fn stremio_meta(entry: &Entry) -> Option<Value> {
    let id = entry.id.as_str();
    if let Some(imdb) = catalog_series_id(id) {
        return Some(json!({
            "id": imdb,
            "type": "series",
            "name": strip_episode_tag(&entry.title),
        }));
    }
    let imdb = id.strip_prefix("imdb:")?;
    imdb_only(imdb)?;
    Some(json!({ "id": imdb, "type": "movie", "name": entry.title }))
}

/// `imdb:<tt-id>:s\d{2}e\d{2,3}`.
fn catalog_series_id(id: &str) -> Option<&str> {
    let rest = id.strip_prefix("imdb:")?;
    let mut parts = rest.split(':');
    let imdb = parts.next()?;
    imdb_only(imdb)?;
    let episode = parts.next()?;
    if parts.next().is_some() || !episode.starts_with('s') {
        return None;
    }
    match episode_tag_end(episode.as_bytes()) {
        Some(end) if end == episode.len() => Some(imdb),
        _ => None,
    }
}

/// `readStream`: `start` and `end` through the node's own blob server, only a 206 accepted.
async fn read_stream(
    host: &str,
    port: u16,
    search: &str,
    start: u64,
    end: u64,
) -> Result<Vec<u8>, HttpError> {
    // The app hands the read *length* as the range's last byte; the request is kept identical.
    let target = if search.is_empty() {
        "/".to_owned()
    } else {
        format!("/?{search}")
    };
    let request = Request::builder()
        .uri(format!("http://{host}:{port}{target}"))
        .header(header::RANGE, format!("bytes={start}-{end}"))
        .body(Full::new(Bytes::new()))
        .map_err(|error| HttpError::new(400, error.to_string()))?;
    let exchange = async {
        let response = CLIENT
            .request(request)
            .await
            .map_err(|error| HttpError::new(400, error.to_string()))?;
        if response.status() != StatusCode::PARTIAL_CONTENT {
            return Err(HttpError::new(
                400,
                format!("Stream read returned {}", response.status().as_u16()),
            ));
        }
        let mut body = response.into_body();
        let mut bytes = Vec::new();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|error| HttpError::new(400, error.to_string()))?;
            if let Some(chunk) = frame.data_ref() {
                bytes.extend_from_slice(chunk);
            }
        }
        Ok(bytes)
    };
    match tokio::time::timeout(STREAM_TIMEOUT, exchange).await {
        Ok(result) => result,
        Err(_) => Err(HttpError::new(400, "Stream read timed out")),
    }
}

/// `sniffDownloadFormat`: the name and type a download is saved with, from the container its
/// first bytes name (`media_format`).
fn sniff_download_format(head: Option<&[u8]>) -> (String, String) {
    let (ext, mime) = match head.and_then(crate::protocol::media_format) {
        Some("mkv") => (".mkv", "video/x-matroska"),
        Some("webm") => (".webm", "video/webm"),
        Some("mp4") => (".mp4", "video/mp4"),
        Some("mov") => (".mov", "video/quicktime"),
        Some("avi") => (".avi", "video/x-msvideo"),
        Some("wav") => (".wav", "audio/wav"),
        Some("ogg") => (".ogv", "video/ogg"),
        Some("flac") => (".flac", "audio/flac"),
        Some("mp3") => (".mp3", "audio/mpeg"),
        Some("aac") => (".aac", "audio/aac"),
        Some("flv") => (".flv", "video/x-flv"),
        Some("wmv") => (".wmv", "video/x-ms-wmv"),
        Some("mpg") => (".mpg", "video/mpeg"),
        Some("ts") => (".ts", "video/mp2t"),
        Some("m2ts") => (".m2ts", "video/mp2t"),
        _ => (".mkv", "application/octet-stream"),
    };
    (ext.to_owned(), mime.to_owned())
}

/// `contentDispositionFor`: a safe ASCII name plus the full one, so saves keep their title.
fn content_disposition(raw: &str, ext: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|')
                || (c as u32) < 0x20
            {
                ' '
            } else {
                c
            }
        })
        .collect();
    let mut base = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    base = first_units(&base, 180);
    if base.is_empty() {
        base = "video".to_owned();
    }
    let full = if is_media_file(&base) {
        base
    } else {
        format!("{base}{ext}")
    };
    let ascii: String = full
        .chars()
        .map(|c| {
            if (' '..='~').contains(&c) && c != '"' && c != '\\' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!(
        "attachment; filename=\"{ascii}\"; filename*=UTF-8''{}",
        encode_uri_component(&full)
    )
}

#[cfg(test)]
mod discover_route_tests {
    use super::*;

    #[test]
    fn discover_stream_and_sub_paths_are_exempt_from_owner_guard() {
        let tok = "a".repeat(48);
        let stream_path = format!("/v1/discover/stream/{tok}");
        let sub_path = format!("/v1/discover/sub/{tok}");

        assert!(!is_owner_path(&stream_path));
        assert!(!is_owner_path(&sub_path));
        assert_eq!(discover_stream_token(&stream_path), Some(tok.as_str()));
        assert_eq!(discover_sub_token(&sub_path), Some(tok.as_str()));

        assert!(is_owner_path("/v1/discover/watch"));
        assert!(is_owner_path("/v1/discover/channel"));
        assert!(is_owner_path("/v1/discover/creators"));
        assert!(is_owner_path("/v1/discover/feed"));
        assert!(is_owner_path("/v1/discover/browse"));
        assert!(is_owner_path("/v1/discover/thumb/0123456789abcdef0123"));
    }

    /// app #900: `GET /v1/diagnostics` is an owner path, so a token-guarded relay refuses it
    /// without the token and gives the owner the report.
    #[tokio::test]
    async fn diagnostics_route_answers_the_owner_only() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn get(addr: SocketAddr, auth: Option<&str>) -> String {
            let mut stream = TcpStream::connect(addr).await.expect("connect");
            let auth = auth.map_or_else(String::new, |auth| format!("Authorization: {auth}\r\n"));
            let request = format!(
                "GET /v1/diagnostics HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n{auth}\r\n"
            );
            stream.write_all(request.as_bytes()).await.expect("write");
            let mut reply = String::new();
            stream.read_to_string(&mut reply).await.expect("read");
            reply
        }

        let token = "t".repeat(32);
        let api = Arc::new(Api::<crate::node::core::CoreNode>::new(Options {
            api_token: Some(token.clone()),
            ..Options::default()
        }));
        let server = api
            .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("bind api server");

        let denied = get(server.addr(), None).await;
        assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");

        let reply = get(server.addr(), Some(&format!("Bearer {token}"))).await;
        assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
        let body =
            &reply[reply.find('{').expect("json body")..=reply.rfind('}').expect("json end")];
        let report: Value = serde_json::from_str(body).expect("report json");
        assert_eq!(report["format"], 1);
        assert_eq!(report["engine"]["runtime"]["name"], "rust");
        assert_eq!(report["channel"], Value::Null);
        assert_eq!(report["jobs"], json!([]));
        assert!(!reply.contains(&token));
    }

    #[tokio::test]
    async fn api_server_suspend_closes_listener_and_resume_rebinds() {
        let api = Arc::new(Api::<crate::node::core::CoreNode>::new(Options::default()));
        let server = api
            .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("bind api server");
        let addr = server.addr();

        // Active connection before suspend succeeds.
        assert!(TcpStream::connect(addr).await.is_ok());
        assert!(!server.is_suspended());

        server.suspend().await;
        assert!(server.is_suspended());
        // Listener is dropped while suspended.
        assert!(TcpStream::connect(addr).await.is_err());

        // Double suspend is idempotent.
        server.suspend().await;
        assert!(server.is_suspended());

        server.resume().await;
        assert!(!server.is_suspended());
        // Rebound on the same loopback address.
        assert!(TcpStream::connect(addr).await.is_ok());

        server.close().await;
    }
}
