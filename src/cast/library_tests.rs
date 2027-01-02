//! `POST /v1/chromecast/play` with a library `key`, as the web UI sends it: a real node, the real
//! blob server and probe, and small files that FFmpeg wrote (0.4 seconds, 64x48, AAC sound).

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};

use super::DeviceProfile;
use super::chromecast::ChromecastManager;
use super::source_resolver::{
    candidate_from_media_info, normalize_acodec, normalize_vcodec, resolve_for_profile,
};
use crate::http::{Api, ApiServer, BlobAddr, Options};
use crate::node::Node;
use crate::node::api::PutMeta;
use crate::node::core::{CoreNode, NodeSource, create_node};

const H264_MP4: &[u8] = include_bytes!("../../fixtures/media/h264.mp4");
const H264_MKV: &[u8] = include_bytes!("../../fixtures/media/h264.mkv");
const HEVC_MP4: &[u8] = include_bytes!("../../fixtures/media/hevc.mp4");

struct Relay {
    node: Arc<CoreNode>,
    chromecast: Arc<ChromecastManager>,
    api: Arc<Api<CoreNode>>,
    server: ApiServer,
    _dir: tempfile::TempDir,
}

impl Relay {
    async fn open() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let node = create_node(json!({
            "storage": dir.path(), "bootstrap": ["127.0.0.1:9"], "worklet": true,
            "streamHost": "127.0.0.1", "streamPort": 0,
        }))
        .await
        .expect("node");
        let blob = node.ensure_blob_server().await.expect("blob server");
        let chromecast = Arc::new(ChromecastManager::new());
        let api = Arc::new(Api::with_node(
            Options {
                chromecast: Some(Arc::clone(&chromecast)),
                ..Options::default()
            },
            Arc::clone(&node),
        ));
        api.set_blob(Some(BlobAddr::new(blob.ip().to_string(), blob.port())));
        let server = Arc::clone(&api)
            .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("server");
        Self {
            node,
            chromecast,
            api,
            server,
            _dir: dir,
        }
    }

    async fn publish(&self, id: &str, bytes: &[u8]) -> String {
        let meta = PutMeta {
            id: id.to_owned(),
            title: "Tiny".to_owned(),
            private_entry: None,
            epoch: None,
            store: None,
            expected_size: None,
            extra: serde_json::Map::new(),
        };
        self.node
            .publish(meta, NodeSource::bytes(bytes.to_vec()))
            .await
            .expect("publish")
            .key
    }

    /// Casts `key` to a 2nd-gen Chromecast that nothing answers for: 502 says that the file passed
    /// the gate and the relay called the TV.
    async fn play(&self, key: &str) -> (u16, Value) {
        let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
        let body = json!({ "host": "127.0.0.1", "port": 9, "key": key }).to_string();
        let request = Request::post(format!("{}/v1/chromecast/play", self.server.url()))
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(body)))
            .expect("request");
        let response = client.request(request).await.expect("response");
        let status = response.status().as_u16();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (status, serde_json::from_slice(&bytes).expect("a JSON body"))
    }

    async fn close(self) {
        self.server.close().await;
        self.node.close().await.expect("close");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_library_key_plays_an_h264_mp4_and_refuses_what_the_chromecast_cannot_play() {
    let relay = Relay::open().await;
    let mp4 = relay.publish("clip:mp4", H264_MP4).await;
    let mkv = relay.publish("clip:mkv", H264_MKV).await;
    let hevc = relay.publish("clip:hevc", HEVC_MP4).await;

    let (status, body) = relay.play(&mp4).await;
    assert_eq!(status, 502, "an H.264/AAC MP4 goes to the TV: {body}");

    for (key, container, vcodec) in [(&mkv, "mkv", "h264"), (&hevc, "mp4", "hevc")] {
        let (status, body) = relay.play(key).await;
        assert_eq!(status, 422, "{body}");
        assert_eq!(body["error"], "not playable on this device");
        assert_eq!(body["profile"]["id"], "chromecast-legacy");
        let format = &body["formats"][0];
        assert_eq!(format["container"], container, "{body}");
        assert_eq!(format["vcodec"], vcodec, "{body}");
        assert_eq!(format["acodec"], "aac", "{body}");
        assert_eq!(format["height"], 48, "{body}");
    }
    assert_eq!(relay.chromecast.loads_sent(), 0);
    relay.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_chromecast_gets_the_file_at_an_address_it_reaches() {
    let relay = Relay::open().await;
    let key = relay.publish("clip:mp4", H264_MP4).await;

    let from_lan = Some("http://192.0.2.10:8174");
    let (file, title) = relay
        .api
        .chromecast_library_file(&key, from_lan)
        .await
        .expect("file");
    assert_eq!(title, "Tiny");
    assert_eq!(file.mime_type, "video/mp4");
    let query = file
        .url
        .strip_prefix("http://192.0.2.10:8174/v1/blob?")
        .expect("the relay's blob route");
    // The same path on this relay serves the published bytes.
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let url = format!("{}/v1/blob?{query}", relay.server.url());
    let response = client.get(url.parse().expect("uri")).await.expect("blob");
    let served = response.into_body().collect().await.expect("bytes");
    assert_eq!(served.to_bytes(), H264_MP4);

    // A name may not resolve on the TV, and TLS there has no public certificate.
    for origin in [
        None,
        Some("http://127.0.0.1:8174"),
        Some("http://relay.local:8174"),
        Some("https://192.0.2.10:8175"),
    ] {
        let (file, _) = relay
            .api
            .chromecast_library_file(&key, origin)
            .await
            .expect("file");
        assert!(file.url.starts_with("http://127.0.0.1:"), "{}", file.url);
    }
    relay.close().await;
}

#[test]
fn a_file_that_the_probe_cannot_read_is_never_taken_for_an_mp4() {
    // A locked entry reads like this: the blob server has no key for it.
    let unread = candidate_from_media_info("http://192.0.2.10:8174/v1/blob?key=a", None);
    let refused = resolve_for_profile(&[unread], &DeviceProfile::ultra_4k()).expect_err("refused");
    assert_eq!(refused.formats[0].container, "unknown");

    // The probe's own names for the codecs.
    for (name, codec) in [("AC-3", "ac3"), ("E-AC-3", "eac3"), ("AAC", "aac")] {
        assert_eq!(normalize_acodec(Some(name)).as_deref(), Some(codec));
    }
    for (name, codec) in [("H.264", "h264"), ("HEVC", "hevc"), ("AV1", "av1")] {
        assert_eq!(normalize_vcodec(Some(name)).as_deref(), Some(codec));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_key_is_404_and_a_closed_node_503() {
    let relay = Relay::open().await;
    let (status, body) = relay.play("clip:none").await;
    assert_eq!(
        (status, &body["error"]),
        (404, &json!("Library entry not found"))
    );
    relay.api.clear_node();
    let (status, body) = relay.play("clip:none").await;
    assert_eq!((status, &body["error"]), (503, &json!("Node is not ready")));
    relay.close().await;
}
