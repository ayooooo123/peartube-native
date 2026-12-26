//! Catalog search results must not wait on followed channels: with every followed channel's
//! holder offline, the first result arrives within a second of the catalog's answer.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use peartube_native::external::bridge::CoreExternalNode;
use peartube_native::external::catalog::{CatalogBrowseQuery, CatalogService};
use peartube_native::external::{ExternalNode, ExternalSettings, NodeGetter};
use peartube_native::node::Node;
use peartube_native::node::api::SourceSpec;
use peartube_native::node::core::{CoreNode, create_node};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct LocalTestnet {
    _udx: libudx::UdxRuntime,
    tasks: Vec<tokio::task::JoinHandle<Result<(), peeroxide_dht::hyperdht::HyperDhtError>>>,
    bootstrap: Value,
}

impl LocalTestnet {
    async fn start() -> Self {
        let udx = libudx::UdxRuntime::new().expect("udx");
        let mut tasks = Vec::new();
        let mut addrs: Vec<String> = Vec::new();
        for i in 0..3 {
            let mut config = peeroxide_dht::hyperdht::HyperDhtConfig::default();
            config.dht.bootstrap = if i == 0 {
                Vec::new()
            } else {
                vec![addrs[0].clone()]
            };
            config.dht.host = "127.0.0.1".to_owned();
            config.dht.port = 0;
            config.dht.firewalled = false;
            let (task, handle, _events) = peeroxide_dht::hyperdht::spawn(&udx, config)
                .await
                .expect("testnet node");
            let port = tokio::time::timeout(Duration::from_secs(5), handle.local_port())
                .await
                .expect("testnet port timeout")
                .expect("testnet port");
            tasks.push(task);
            addrs.push(format!("127.0.0.1:{port}"));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        Self {
            _udx: udx,
            tasks,
            bootstrap: json!(addrs),
        }
    }
}

impl Drop for LocalTestnet {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

struct Settings(String);

impl ExternalSettings for Settings {
    fn cinemeta_url(&self) -> String {
        self.0.clone()
    }
    fn p2p_only_metadata(&self) -> bool {
        false
    }
}

/// A Cinemeta stand-in that answers after 150 ms and records when each answer went out.
async fn cinemeta() -> (String, Arc<Mutex<Vec<Instant>>>) {
    let answered = Arc::new(Mutex::new(Vec::new()));
    let answered_srv = Arc::clone(&answered);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let answered = Arc::clone(&answered_srv);
            tokio::spawn(async move {
                let mut request = [0u8; 4096];
                let Ok(_read) = stream.read(&mut request).await else {
                    return;
                };
                tokio::time::sleep(Duration::from_millis(150)).await;
                let body = json!({ "metas": [
                    { "id": "tt0068149", "type": "series", "name": "The Waltons", "releaseInfo": "1972-1981" }
                ]})
                .to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.ok();
                answered.lock().expect("answered").push(Instant::now());
            });
        }
    });
    (format!("http://127.0.0.1:{port}"), answered)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catalog_results_arrive_within_a_second_with_every_followed_channel_offline() {
    let testnet = LocalTestnet::start().await;
    let mut keys = Vec::new();
    for _ in 0..2 {
        let dir = tempfile::tempdir().expect("tempdir");
        let holder: Arc<CoreNode> =
            create_node(json!({ "storage": dir.path(), "bootstrap": testnet.bootstrap }))
                .await
                .expect("holder");
        keys.push(holder.status_value().await.channel);
        holder.close().await.expect("close holder");
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let node: Arc<CoreNode> =
        create_node(json!({ "storage": dir.path(), "bootstrap": testnet.bootstrap }))
            .await
            .expect("node");
    for key in &keys {
        node.add_source(SourceSpec::Uri(key.clone()), true)
            .await
            .expect("follow an offline channel");
    }

    let (base, answered) = cinemeta().await;
    let ext: Arc<dyn ExternalNode> = Arc::new(CoreExternalNode(Arc::clone(&node)));
    let getter_ext = Arc::clone(&ext);
    let getter: NodeGetter = Arc::new(move || Some(Arc::clone(&getter_ext)));
    let svc = CatalogService::new(true).with_node_getter(getter);
    let settings = Settings(base);
    let query = |media_type: &str| CatalogBrowseQuery {
        media_type: media_type.to_owned(),
        query: "waltons".to_owned(),
        ..Default::default()
    };
    let timed = |media_type: &'static str| {
        let svc = &svc;
        let settings = &settings;
        let ext = &ext;
        async move {
            let res = svc
                .browse(query(media_type), Some(ext.as_ref()), settings)
                .await;
            (res, Instant::now())
        }
    };
    let ((series, series_at), (movie, movie_at)) =
        tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(timed("series"), timed("movie"))
        })
        .await
        .expect("browse finishes");
    let last_answer = answered
        .lock()
        .expect("answered")
        .iter()
        .copied()
        .max()
        .expect("the catalog answered");
    for (res, at) in [(series, series_at), (movie, movie_at)] {
        let since_answer = at.saturating_duration_since(last_answer);
        assert!(
            since_answer < Duration::from_secs(1),
            "results came {since_answer:?} after the catalog answered"
        );
        assert_eq!(res.items[0].title, "The Waltons");
    }
    node.close().await.expect("close node");
}
