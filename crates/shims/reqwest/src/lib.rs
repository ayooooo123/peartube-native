//! Slim drop-in `reqwest` shim for `librqbit` and `librqbit-tracker-comms`, backed directly by
//! `hyper` + `hyper-util` + `hyper-rustls` (`ring` + `webpki-roots`), which `peartube-native`
//! already links. Eliminates duplicate `aws-lc-rs`, `rustls-platform-verifier`, `tokio-socks`,
//! and `reqwest` machinery while preserving full HTTP/HTTPS tracker and `.torrent` URL fetches.

use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::Stream;
use http::header::{HeaderValue, LOCATION, USER_AGENT};
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Incoming};
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;

pub use http::StatusCode as HttpStatusCode;
pub use url::Url;

const MAX_REDIRECTS: usize = 5;

static HYPER_CLIENT: LazyLock<HyperClient<HttpsConnector<HttpConnector>, Full<Bytes>>> =
    LazyLock::new(|| {
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
        let https = hyper_rustls::HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .build();
        HyperClient::builder(TokioExecutor::new()).build(https)
    });

#[derive(Debug)]
pub struct Error {
    msg: String,
}

impl Error {
    fn new(msg: impl Into<String>) -> Self {
        Self { msg: msg.into() }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

pub trait IntoUrl {
    fn into_url(self) -> Result<Url>;
}

impl IntoUrl for Url {
    fn into_url(self) -> Result<Url> {
        Ok(self)
    }
}

impl IntoUrl for &Url {
    fn into_url(self) -> Result<Url> {
        Ok(self.clone())
    }
}

impl IntoUrl for &str {
    fn into_url(self) -> Result<Url> {
        Url::parse(self).map_err(|e| Error::new(format!("invalid URL: {e}")))
    }
}

impl IntoUrl for &String {
    fn into_url(self) -> Result<Url> {
        Url::parse(self).map_err(|e| Error::new(format!("invalid URL: {e}")))
    }
}

impl IntoUrl for String {
    fn into_url(self) -> Result<Url> {
        Url::parse(&self).map_err(|e| Error::new(format!("invalid URL: {e}")))
    }
}

#[derive(Debug, Clone)]
pub struct Proxy {
    _url: String,
}

impl Proxy {
    pub fn all<U: IntoUrl>(proxy_scheme: U) -> Result<Self> {
        let u = proxy_scheme.into_url()?;
        Ok(Self {
            _url: u.to_string(),
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct ClientBuilder {
    user_agent: Option<String>,
    proxy_configured: bool,
}

impl ClientBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn user_agent<V: AsRef<str>>(mut self, value: V) -> Self {
        self.user_agent = Some(value.as_ref().to_owned());
        self
    }

    pub fn proxy(mut self, _proxy: Proxy) -> Self {
        self.proxy_configured = true;
        self
    }

    #[cfg(not(windows))]
    pub fn interface(self, _interface: &str) -> Self {
        self
    }

    pub fn build(self) -> Result<Client> {
        Ok(Client {
            user_agent: self.user_agent.map(Arc::from),
            proxy_configured: self.proxy_configured,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct Client {
    user_agent: Option<Arc<str>>,
    proxy_configured: bool,
}

impl Client {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    pub fn get<U: IntoUrl>(&self, url: U) -> RequestBuilder {
        RequestBuilder {
            client: self.clone(),
            method: Method::GET,
            url: url.into_url(),
            body: Bytes::new(),
        }
    }

    pub fn post<U: IntoUrl>(&self, url: U) -> RequestBuilder {
        RequestBuilder {
            client: self.clone(),
            method: Method::POST,
            url: url.into_url(),
            body: Bytes::new(),
        }
    }
}

pub struct RequestBuilder {
    client: Client,
    method: Method,
    url: Result<Url>,
    body: Bytes,
}

impl RequestBuilder {
    pub fn body<T: Into<Bytes>>(mut self, body: T) -> Self {
        self.body = body.into();
        self
    }

    pub async fn send(self) -> Result<Response> {
        if self.client.proxy_configured {
            return Err(Error::new("HTTP proxy is not enabled in slim build"));
        }
        let mut current_url = self.url?;
        let mut method = self.method;
        let mut body = self.body;

        for redirects in 0..=MAX_REDIRECTS {
            let mut builder = Request::builder()
                .method(method.clone())
                .uri(current_url.as_str());
            if let Some(ua) = &self.client.user_agent
                && let Ok(val) = HeaderValue::from_str(ua)
            {
                builder = builder.header(USER_AGENT, val);
            }
            let req = builder
                .body(Full::new(body.clone()))
                .map_err(|e| Error::new(format!("build request: {e}")))?;

            let resp = HYPER_CLIENT
                .request(req)
                .await
                .map_err(|e| Error::new(format!("HTTP request failed: {e}")))?;
            let status = resp.status();

            if status.is_redirection()
                && redirects < MAX_REDIRECTS
                && let Some(loc) = resp.headers().get(LOCATION).and_then(|v| v.to_str().ok())
            {
                let next = current_url
                    .join(loc)
                    .map_err(|e| Error::new(format!("invalid redirect URL: {e}")))?;
                if status != StatusCode::TEMPORARY_REDIRECT
                    && status != StatusCode::PERMANENT_REDIRECT
                {
                    method = Method::GET;
                    body = Bytes::new();
                }
                current_url = next;
                continue;
            }

            return Ok(Response {
                url: current_url,
                status,
                body: resp.into_body(),
            });
        }

        Err(Error::new("too many redirects"))
    }
}

pub struct Response {
    url: Url,
    status: StatusCode,
    body: Incoming,
}

impl Response {
    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn url(&self) -> &Url {
        &self.url
    }

    pub async fn bytes(self) -> Result<Bytes> {
        let collected = self
            .body
            .collect()
            .await
            .map_err(|e| Error::new(format!("read response body: {e}")))?;
        Ok(collected.to_bytes())
    }

    pub async fn text(self) -> Result<String> {
        let raw = self.bytes().await?;
        Ok(String::from_utf8_lossy(&raw).into_owned())
    }

    pub fn bytes_stream(self) -> BytesStream {
        BytesStream { inner: self.body }
    }
}

pub struct BytesStream {
    inner: Incoming,
}

impl Stream for BytesStream {
    type Item = Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match Pin::new(&mut self.inner).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Ready(Some(Err(e))) => {
                    return Poll::Ready(Some(Err(Error::new(format!("stream error: {e}")))));
                }
                Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data()
                        && !data.is_empty()
                    {
                        return Poll::Ready(Some(Ok(data)));
                    }
                }
            }
        }
    }
}
