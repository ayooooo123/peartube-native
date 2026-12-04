//! Verifies Rust `ipc_schema` fixture parity against JS `spec/ipc-fixtures.json`
//! and exercises `Backend::spawn_bytes` over both HRPC (`bare-rpc-rs`) and legacy NDJSON.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bare_rpc::{CommandRouter, Options, Rpc};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::timeout;

use peartube_native::backend::Backend;
use peartube_native::ipc_hrpc::HrpcClient;
use peartube_native::ipc_schema::peartube_ipc::{
    ArtGetReq, ArtGetRes, ControlReq, ControlRes, EventMsg, MediaCloseReq, MediaOpenReq,
    MediaOpenRes, MediaReadReq, OkRes,
};

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

const LIMIT: Duration = Duration::from_secs(5);

#[test]
fn canonical_ipc_fixtures_round_trip_byte_identically() {
    let raw = include_str!("../spec/ipc-fixtures.json");
    let doc: Value = serde_json::from_str(raw).expect("valid ipc-fixtures.json");
    let vectors = doc["vectors"].as_array().expect("vectors array");
    assert!(vectors.len() >= 10);

    for vec in vectors {
        let ty = vec["type"].as_str().expect("vector type");
        let hex = vec["hex"].as_str().expect("vector hex");
        let bytes = Bytes::from(hex_decode(hex).expect("valid hex"));
        let reencoded = match ty {
            "@peartube-ipc/media-open-req" => {
                let v: MediaOpenReq = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            "@peartube-ipc/media-open-res" => {
                let v: MediaOpenRes = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            "@peartube-ipc/media-read-req" => {
                let v: MediaReadReq = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            "@peartube-ipc/media-close-req" => {
                let v: MediaCloseReq = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            "@peartube-ipc/ok-res" => {
                let v: OkRes = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            "@peartube-ipc/art-get-req" => {
                let v: ArtGetReq = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            "@peartube-ipc/art-get-res" => {
                let v: ArtGetRes = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            "@peartube-ipc/control-req" => {
                let v: ControlReq = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            "@peartube-ipc/control-res" => {
                let v: ControlRes = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            "@peartube-ipc/event-msg" => {
                let v: EventMsg = compact_encoding::decode(bytes).expect("decode");
                compact_encoding::encode(&v)
            }
            other => panic!("unexpected fixture type {other}"),
        };
        assert_eq!(hex_encode(&reencoded), hex, "round-trip mismatch for {ty}");
    }
}

#[tokio::test]
async fn backend_spawn_bytes_serves_hrpc_calls() {
    let (from_backend_tx, from_backend_rx) = mpsc::unbounded_channel::<Bytes>();
    let backend = Arc::new(
        Backend::spawn_bytes(json!({ "apiPort": 0 }), move |chunk| {
            let _ = from_backend_tx.send(Bytes::from(chunk));
        })
        .expect("spawn bytes backend"),
    );

    let (to_backend_tx, mut to_backend_rx) = mpsc::unbounded_channel::<Bytes>();
    let sender_backend = Arc::clone(&backend);
    let forward = tokio::spawn(async move {
        while let Some(bytes) = to_backend_rx.recv().await {
            let _ = sender_backend.send_bytes(bytes.to_vec());
        }
    });

    let rpc = Rpc::from_channels(
        to_backend_tx,
        from_backend_rx,
        Arc::new(CommandRouter::new()),
        Options::default(),
    );
    let client = HrpcClient::new(rpc);

    let init_res = timeout(LIMIT, async {
        client
            .control_call(&ControlReq {
                method: "init".into(),
                params_json: "{}".into(),
            })
            .await
    })
    .await
    .expect("init timed out")
    .expect("init ok");
    let init_val: Value = serde_json::from_str(&init_res.result_json).expect("json");
    assert_eq!(init_val["ok"], Value::Bool(true));

    let status_res = timeout(LIMIT, async {
        client
            .control_call(&ControlReq {
                method: "status".into(),
                params_json: "{}".into(),
            })
            .await
    })
    .await
    .expect("status timed out")
    .expect("status ok");
    let status_val: Value = serde_json::from_str(&status_res.result_json).expect("json");
    assert!(status_val.is_object());

    let close_res = timeout(LIMIT, async {
        client.media_close(&MediaCloseReq { handle: 999 }).await
    })
    .await
    .expect("media_close timed out")
    .expect("media_close ok");
    assert!(!close_res.ok);

    let art_res = timeout(LIMIT, async {
        client
            .art_get(&ArtGetReq {
                kind: "p2p".into(),
                id: "a".repeat(64),
                provider: String::new(),
            })
            .await
    })
    .await
    .expect("art_get timed out")
    .expect("art_get ok");
    assert!(!art_res.found);

    client
        .host_event(&EventMsg {
            name: "bonjour".into(),
            payload_json: "{}".into(),
        })
        .expect("host_event send");

    forward.abort();
    backend.shutdown();
}

#[tokio::test]
async fn backend_spawn_bytes_preserves_legacy_ndjson() {
    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let buf = Arc::new(Mutex::new(String::new()));
    let backend = Backend::spawn_bytes(json!({ "apiPort": 0 }), move |chunk| {
        let _ = tx.send(chunk);
    })
    .expect("spawn bytes backend");

    backend
        .send_bytes(b"{\"id\":42,\"method\":\"init\"}\n".to_vec())
        .expect("send legacy ndjson");

    let reply = timeout(LIMIT, async {
        loop {
            let chunk = rx.recv().await.expect("backend output");
            let mut acc = buf.lock().unwrap();
            acc.push_str(&String::from_utf8_lossy(&chunk));
            if let Some((line, _)) = acc.split_once('\n') {
                break line.to_owned();
            }
        }
    })
    .await
    .expect("legacy ndjson reply timed out");

    let parsed: Value = serde_json::from_str(&reply).expect("valid json reply");
    assert_eq!(parsed["id"], json!(42));
    assert_eq!(parsed["result"]["ok"], json!(true));
    backend.shutdown();
}

#[tokio::test]
async fn core_node_stream_server_false_skips_tcp_bind_until_ensure() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node = peartube_native::node::core::create_node(json!({
        "storage": dir.path(),
        "bootstrap": ["127.0.0.1:9"],
        "worklet": true,
        "streamServer": false,
    }))
    .await
    .expect("create_node with streamServer: false");

    assert!(
        node.blob_server_opt().is_none(),
        "blob server must not bind at startup when streamServer is false"
    );

    let bound = node
        .ensure_blob_server()
        .await
        .expect("lazy ensure_blob_server");
    assert_ne!(bound.port(), 0);
    assert_eq!(node.blob_server_opt(), Some(bound));
    node.close().await.expect("close node");
}
