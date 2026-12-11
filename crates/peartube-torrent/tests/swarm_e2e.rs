use std::net::SocketAddr;
use std::time::{Duration, Instant};

use peartube_torrent::engine::create_local_torrent;
use peartube_torrent::{ResolveOpts, TorrentEngine, TorrentEngineConfig};
use tokio::io::AsyncReadExt;
use tokio::time::timeout;

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

fn deterministic_bytes(len: usize, seed: u8) -> Vec<u8> {
    let mut out = vec![0u8; len];
    for (i, b) in out.iter_mut().enumerate() {
        let v = (i as u64)
            .wrapping_mul(6364136223846793005)
            .wrapping_add(u64::from(seed) << 24)
            .wrapping_add(1442695040888963407);
        *b = (v >> 32) as u8;
    }
    out
}

fn magnet_with_peer(magnet: &str, peer: SocketAddr) -> String {
    let dial = if peer.ip().is_unspecified() {
        if peer.is_ipv6() {
            SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], peer.port()))
        } else {
            SocketAddr::from(([127, 0, 0, 1], peer.port()))
        }
    } else {
        peer
    };
    format!("{magnet}&x.pe={dial}")
}

fn test_engine_cfg(dir: &std::path::Path) -> TorrentEngineConfig {
    TorrentEngineConfig {
        storage_dir: dir.to_path_buf(),
        enabled: true,
        dht_enabled: false,
        lsd_enabled: false,
        trackers_enabled: false,
        listen_port: Some(0),
        seeding_enabled: false,
        prewarm_bytes: 512 * 1024,
        ..TorrentEngineConfig::default()
    }
}

fn seeder_engine_cfg(dir: &std::path::Path) -> TorrentEngineConfig {
    let mut cfg = test_engine_cfg(dir);
    cfg.seeding_enabled = true;
    cfg.seed_ratio_limit = 0.0;
    cfg
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_magnet_resolve_file_idx_and_episode_selection() {
    let seed_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let txt_bytes = deterministic_bytes(3 * 1024 * 1024, 1);
    let ep1_bytes = deterministic_bytes(1536 * 1024, 2);
    let ep2_bytes = deterministic_bytes(1024 * 1024, 3);

    std::fs::write(seed_dir.path().join("00_readme.txt"), &txt_bytes).unwrap();
    std::fs::write(seed_dir.path().join("Show.S01E01.1080p.mkv"), &ep1_bytes).unwrap();
    std::fs::write(seed_dir.path().join("Show.S01E02.1080p.mkv"), &ep2_bytes).unwrap();

    let artifact = create_local_torrent(seed_dir.path(), Some(65_536))
        .await
        .unwrap();

    let mut seeder_cfg = seeder_engine_cfg(seed_dir.path());
    seeder_cfg.storage_dir = tempfile::tempdir().unwrap().keep();
    let seeder = TorrentEngine::new(seeder_cfg).await.unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let peer = seeder.listen_addr().unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, peer);

    let leecher = TorrentEngine::new(test_engine_cfg(leech_dir.path()))
        .await
        .unwrap();

    let ep2_idx = artifact
        .files
        .iter()
        .find(|(_, name, _)| name == "Show.S01E02.1080p.mkv")
        .map(|(idx, _, _)| *idx)
        .unwrap();

    // 1. Explicit file_idx selection
    let res_ep2 = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(
            &magnet,
            ResolveOpts {
                file_idx: Some(ep2_idx),
                ..ResolveOpts::default()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(res_ep2.filename, "Show.S01E02.1080p.mkv");
    assert_eq!(res_ep2.size_bytes, ep2_bytes.len() as u64);

    let mut reader2 = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&res_ep2.session_id, 0, res_ep2.size_bytes - 1),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got2 = Vec::new();
    timeout(TEST_TIMEOUT, reader2.read_to_end(&mut got2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got2, ep2_bytes);
    drop(reader2);

    // 2. SxxEyy selection when file_idx is None
    let res_ep1 = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(
            &magnet,
            ResolveOpts {
                season: Some(1),
                episode: Some(1),
                ..ResolveOpts::default()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(res_ep1.filename, "Show.S01E01.1080p.mkv");
    assert_eq!(res_ep1.size_bytes, ep1_bytes.len() as u64);

    let mut reader1 = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&res_ep1.session_id, 0, res_ep1.size_bytes - 1),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got1 = Vec::new();
    timeout(TEST_TIMEOUT, reader1.read_to_end(&mut got1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got1, ep1_bytes);
    drop(reader1);

    // Verify unselected 3 MiB readme.txt was NOT downloaded into cache
    let st = leecher.status();
    assert!(
        st.cache_bytes <= (ep1_bytes.len() + ep2_bytes.len() + 2 * 65_536) as u64,
        "unexpectedly cached unselected file: {}",
        st.cache_bytes
    );

    leecher.release_session(&res_ep1.session_id).await.unwrap();
    leecher.release_session(&res_ep2.session_id).await.unwrap();
    assert_eq!(leecher.status().active_torrents, 0);

    leecher.shutdown().await;
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_header_tail_mid_seek_and_sequential_integrity() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let total_len = 16 * 1024 * 1024;
    let payload = deterministic_bytes(total_len, 42);
    let file_path = fixture_dir.path().join("feature.mp4");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(262_144))
        .await
        .unwrap();

    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    let leecher = TorrentEngine::new(test_engine_cfg(leech_dir.path()))
        .await
        .unwrap();
    let sess = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();

    // Header 64 KiB
    let mut head = Vec::new();
    let mut r_head = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, 65_535),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(TEST_TIMEOUT, r_head.read_to_end(&mut head))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head, payload[..65_536]);
    drop(r_head);

    // Tail 64 KiB (moov / Cues)
    let tail_start = (total_len - 65_536) as u64;
    let mut tail = Vec::new();
    let mut r_tail = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, tail_start, (total_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(TEST_TIMEOUT, r_tail.read_to_end(&mut tail))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tail, payload[total_len - 65_536..]);
    drop(r_tail);

    // Mid-file backward seek [8 MiB .. 8 MiB + 128 KiB)
    let mid_start = 8 * 1024 * 1024usize;
    let mid_end = mid_start + 131_072;
    let mut mid = Vec::new();
    let mut r_mid = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, mid_start as u64, (mid_end - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(TEST_TIMEOUT, r_mid.read_to_end(&mut mid))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mid, payload[mid_start..mid_end]);
    drop(r_mid);

    // Sequential 4 MiB read from start
    let mut seq = Vec::new();
    let mut r_seq = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, (4 * 1024 * 1024 - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(TEST_TIMEOUT, r_seq.read_to_end(&mut seq))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(seq, payload[..4 * 1024 * 1024]);
    drop(r_seq);

    leecher.shutdown().await;
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_cache_ceiling_lru_eviction_and_backward_seek_reload() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let total_len = 8 * 1024 * 1024;
    let payload = deterministic_bytes(total_len, 77);
    let file_path = fixture_dir.path().join("bounded.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(262_144))
        .await
        .unwrap();

    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    let mut leech_cfg = test_engine_cfg(leech_dir.path());
    leech_cfg.cache_max_bytes_override = Some(2 * 1024 * 1024);
    leech_cfg.prewarm_bytes = 0;
    let leecher = TorrentEngine::new(leech_cfg).await.unwrap();

    let sess = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();

    // Stream 4 x 2 MiB chunks sequentially so early pieces must evict under 2 MiB ceiling
    for chunk_idx in 0..4usize {
        let start = (chunk_idx * 2 * 1024 * 1024) as u64;
        let end = ((chunk_idx + 1) * 2 * 1024 * 1024 - 1) as u64;
        let mut buf = Vec::new();
        let mut r = timeout(
            TEST_TIMEOUT,
            leecher.open_range_stream(&sess.session_id, start, end),
        )
        .await
        .unwrap()
        .unwrap();
        timeout(TEST_TIMEOUT, r.read_to_end(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(buf, payload[start as usize..=end as usize]);
        drop(r);

        let st = leecher.status();
        assert!(
            st.cache_bytes <= st.cache_max_bytes,
            "cache_bytes {} exceeded cap {}",
            st.cache_bytes,
            st.cache_max_bytes
        );
    }

    // Backward seek to evicted piece 0 must transparently reload and fetch exact bytes
    let mut reloaded_head = Vec::new();
    let mut r_back = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, 65_535),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(TEST_TIMEOUT, r_back.read_to_end(&mut reloaded_head))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reloaded_head, payload[..65_536]);
    drop(r_back);

    let st = leecher.status();
    assert!(st.cache_bytes <= st.cache_max_bytes);

    leecher.shutdown().await;
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_seeding_controls_and_clean_teardown() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let total_len = 512 * 1024;
    let payload = deterministic_bytes(total_len, 99);
    let file_path = fixture_dir.path().join("seed_check.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(65_536))
        .await
        .unwrap();

    let mut seeder_cfg = seeder_engine_cfg(seed_state_dir.path());
    seeder_cfg.max_upload_kbps = 128; // clamps safely without governor error
    let seeder = TorrentEngine::new(seeder_cfg).await.unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    let mut leech_cfg = test_engine_cfg(leech_dir.path());
    leech_cfg.seeding_enabled = false;
    let leecher = TorrentEngine::new(leech_cfg.clone()).await.unwrap();
    assert!(!leecher.status().seeding_enabled);

    let sess = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();

    let mut all = Vec::new();
    let mut r = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, (total_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(TEST_TIMEOUT, r.read_to_end(&mut all))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(all, payload);
    drop(r);

    // Live update config: toggle seeding_enabled on -> off, verify status & release teardown
    leech_cfg.seeding_enabled = true;
    leech_cfg.max_upload_kbps = 1; // intentionally < 16 KB/s to exercise MIN_UPLOAD_BPS clamp
    leech_cfg.seed_ratio_limit = 0.5;
    leecher.update_config(leech_cfg.clone()).await.unwrap();
    assert!(leecher.status().seeding_enabled);

    leecher.release_session(&sess.session_id).await.unwrap();
    assert_eq!(leecher.status().active_torrents, 0);

    leecher.shutdown().await;
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_performance_benchmarks() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let total_len = 32 * 1024 * 1024;
    let payload = deterministic_bytes(total_len, 123);
    let file_path = fixture_dir.path().join("bench32m.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(524_288))
        .await
        .unwrap();

    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    let leecher = TorrentEngine::new(test_engine_cfg(leech_dir.path()))
        .await
        .unwrap();

    // 1. First-byte startup latency (resolve + first 64 KiB read)
    let t0 = Instant::now();
    let sess = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();
    let mut head = Vec::new();
    let mut r_head = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, 65_535),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(TEST_TIMEOUT, r_head.read_to_end(&mut head))
        .await
        .unwrap()
        .unwrap();
    drop(r_head);
    let startup_ms = t0.elapsed().as_millis();
    assert_eq!(head, payload[..65_536]);

    // 2. Seek-to-playable-bytes latency (24 MiB offset, read 256 KiB)
    let t_seek = Instant::now();
    let seek_start = 24 * 1024 * 1024usize;
    let mut seek_buf = Vec::new();
    let mut r_seek = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(
            &sess.session_id,
            seek_start as u64,
            (seek_start + 262_144 - 1) as u64,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(TEST_TIMEOUT, r_seek.read_to_end(&mut seek_buf))
        .await
        .unwrap()
        .unwrap();
    drop(r_seek);
    let seek_ms = t_seek.elapsed().as_millis();
    assert_eq!(seek_buf, payload[seek_start..seek_start + 262_144]);

    // 3. Sustained sequential throughput (24 MiB contiguous read from offset 0)
    let seq_len = 24 * 1024 * 1024usize;
    let t_seq = Instant::now();
    let mut seq_buf = Vec::with_capacity(seq_len);
    let mut r_seq = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, (seq_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(TEST_TIMEOUT, r_seq.read_to_end(&mut seq_buf))
        .await
        .unwrap()
        .unwrap();
    drop(r_seq);
    let seq_secs = t_seq.elapsed().as_secs_f64().max(0.000_001);
    let mib_per_sec = (seq_len as f64 / (1024.0 * 1024.0)) / seq_secs;
    assert_eq!(seq_buf, payload[..seq_len]);

    let st = leecher.status();
    assert!(st.cache_bytes <= st.cache_max_bytes);

    eprintln!(
        "BENCHMARK peartube-torrent: startup_ms={startup_ms}, seek_ms={seek_ms}, seq_mib_s={mib_per_sec:.2}, cache_bytes={}",
        st.cache_bytes
    );

    assert!(startup_ms <= 5000, "startup_ms {startup_ms} > 5000 ms");
    assert!(seek_ms <= 3000, "seek_ms {seek_ms} > 3000 ms");
    assert!(mib_per_sec >= 5.0, "seq_mib_s {mib_per_sec:.2} < 5.0 MiB/s");

    leecher.shutdown().await;
    seeder.shutdown().await;
}

#[cfg(feature = "c-abi")]
#[tokio::test(flavor = "multi_thread")]
async fn c_abi_smoke_and_loopback_http() {
    use std::ffi::{CStr, CString, c_char, c_void};
    use std::sync::{Arc, Mutex};
    use tokio::sync::Notify;

    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let payload = deterministic_bytes(512 * 1024, 55);
    let file_path = fixture_dir.path().join("cabi.mp4");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(65_536))
        .await
        .unwrap();
    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    let mut cfg = test_engine_cfg(leech_dir.path());
    cfg.enable_http_server = true;
    let cfg_json = CString::new(serde_json::to_string(&cfg).unwrap()).unwrap();

    let eng_addr = tokio::task::spawn_blocking(move || unsafe {
        peartube_torrent::ffi::pt_bt_create(cfg_json.as_ptr()) as usize
    })
    .await
    .unwrap();
    let eng = eng_addr as *mut peartube_torrent::ffi::PtBtEngine;
    assert!(!eng.is_null());
    let port = unsafe { peartube_torrent::ffi::pt_bt_http_port(eng) };
    assert!(port > 0);

    let st_ptr = unsafe { peartube_torrent::ffi::pt_bt_status(eng) };
    let st_str = unsafe { CStr::from_ptr(st_ptr) }
        .to_str()
        .unwrap()
        .to_owned();
    unsafe { peartube_torrent::ffi::pt_bt_string_free(st_ptr) };
    let st_val: serde_json::Value = serde_json::from_str(&st_str).unwrap();
    assert_eq!(st_val["mode"], "embedded");
    assert_eq!(st_val["httpPort"], port);

    struct JsonWait {
        done: Notify,
        result: Mutex<Option<(i32, String)>>,
    }
    extern "C" fn on_json(ctx: *mut c_void, status: i32, err: *const c_char, json: *const c_char) {
        let w = unsafe { &*(ctx as *const JsonWait) };
        let msg = if status == 0 {
            unsafe { CStr::from_ptr(json) }
                .to_string_lossy()
                .into_owned()
        } else {
            unsafe { CStr::from_ptr(err) }
                .to_string_lossy()
                .into_owned()
        };
        *w.result.lock().unwrap() = Some((status, msg));
        w.done.notify_one();
    }

    let wait = Arc::new(JsonWait {
        done: Notify::new(),
        result: Mutex::new(None),
    });
    let mag_c = CString::new(magnet).unwrap();
    let opts_c = CString::new("{}").unwrap();
    unsafe {
        peartube_torrent::ffi::pt_bt_resolve_magnet_async(
            eng,
            mag_c.as_ptr(),
            opts_c.as_ptr(),
            std::ptr::null_mut(),
            Some(on_json),
            Arc::as_ptr(&wait) as *mut c_void,
        );
    }
    timeout(TEST_TIMEOUT, wait.done.notified()).await.unwrap();
    let (status, json_str) = wait.result.lock().unwrap().take().unwrap();
    assert_eq!(status, 0, "resolve error: {json_str}");
    let sess: serde_json::Value = serde_json::from_str(&json_str).unwrap();
    let sid = sess["sessionId"].as_str().unwrap().to_owned();

    // Direct C ABI range read
    struct BytesWait {
        done: Notify,
        result: Mutex<Option<(i32, Vec<u8>)>>,
    }
    extern "C" fn on_bytes(
        ctx: *mut c_void,
        status: i32,
        _err: *const c_char,
        data: *const u8,
        len: usize,
    ) {
        let w = unsafe { &*(ctx as *const BytesWait) };
        let slice = if status == 0 && !data.is_null() {
            unsafe { std::slice::from_raw_parts(data, len) }.to_vec()
        } else {
            Vec::new()
        };
        *w.result.lock().unwrap() = Some((status, slice));
        w.done.notify_one();
    }
    let bwait = Arc::new(BytesWait {
        done: Notify::new(),
        result: Mutex::new(None),
    });
    let sid_c = CString::new(sid.clone()).unwrap();
    unsafe {
        peartube_torrent::ffi::pt_bt_read_range_async(
            eng,
            sid_c.as_ptr(),
            1000,
            4095,
            std::ptr::null_mut(),
            Some(on_bytes),
            Arc::as_ptr(&bwait) as *mut c_void,
        );
    }
    timeout(TEST_TIMEOUT, bwait.done.notified()).await.unwrap();
    let (bstatus, bdata) = bwait.result.lock().unwrap().take().unwrap();
    assert_eq!(bstatus, 0);
    assert_eq!(bdata, payload[1000..=4095]);

    // Loopback HTTP Range 206 request against pt_bt_http_port
    use tokio::io::AsyncWriteExt;
    let mut tcp = timeout(
        TEST_TIMEOUT,
        tokio::net::TcpStream::connect(("127.0.0.1", port)),
    )
    .await
    .unwrap()
    .unwrap();
    let req = format!(
        "GET /stream/{sid} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nRange: bytes=0-1023\r\nConnection: close\r\n\r\n"
    );
    tcp.write_all(req.as_bytes()).await.unwrap();
    let mut raw_resp = Vec::new();
    timeout(TEST_TIMEOUT, tcp.read_to_end(&mut raw_resp))
        .await
        .unwrap()
        .unwrap();
    let split = raw_resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let hdrs = std::str::from_utf8(&raw_resp[..split]).unwrap();
    assert!(hdrs.starts_with("HTTP/1.1 206"), "headers: {hdrs}");
    assert_eq!(&raw_resp[split + 4..], &payload[..1024]);

    let eng_addr = eng as usize;
    tokio::task::spawn_blocking(move || unsafe {
        peartube_torrent::ffi::pt_bt_destroy(eng_addr as *mut peartube_torrent::ffi::PtBtEngine);
    })
    .await
    .unwrap();
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_single_stream_exceeding_cache_cap_completes_without_error() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();

    let total_len = 2 * 1024 * 1024;
    let payload = deterministic_bytes(total_len, 19);
    let file_path = fixture_dir.path().join("overcap.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(65_536))
        .await
        .unwrap();
    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    for prewarm_bytes in [0u64, 512 * 1024] {
        let leech_dir = tempfile::tempdir().unwrap();
        let mut leech_cfg = test_engine_cfg(leech_dir.path());
        leech_cfg.cache_max_bytes_override = Some(512 * 1024);
        leech_cfg.prewarm_bytes = prewarm_bytes;
        let leecher = TorrentEngine::new(leech_cfg).await.unwrap();

        let sess = timeout(
            TEST_TIMEOUT,
            leecher.resolve_magnet(&magnet, ResolveOpts::default()),
        )
        .await
        .unwrap()
        .unwrap();

        let mut reader = timeout(
            TEST_TIMEOUT,
            leecher.open_range_stream(&sess.session_id, 0, (total_len - 1) as u64),
        )
        .await
        .unwrap()
        .unwrap();
        let mut got = Vec::with_capacity(total_len);
        timeout(TEST_TIMEOUT, reader.read_to_end(&mut got))
            .await
            .unwrap()
            .unwrap();
        drop(reader);

        assert_eq!(got, payload, "mismatch with prewarm_bytes={prewarm_bytes}");
        let st = leecher.status();
        assert!(
            st.cache_bytes <= st.cache_max_bytes,
            "cache_bytes {} > cache_max_bytes {}",
            st.cache_bytes,
            st.cache_max_bytes
        );

        leecher.shutdown().await;
    }

    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_concurrent_readers_survive_eviction_reload_and_multifile_sibling() {
    // Part 1: Concurrent readers on a 4 MiB single-file torrent under a 512 KiB cache cap.
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let total_len = 4 * 1024 * 1024;
    let payload = deterministic_bytes(total_len, 33);
    let file_path = fixture_dir.path().join("concurrent.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(65_536))
        .await
        .unwrap();
    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    let mut leech_cfg = test_engine_cfg(leech_dir.path());
    leech_cfg.cache_max_bytes_override = Some(512 * 1024);
    leech_cfg.prewarm_bytes = 0;
    let leecher = TorrentEngine::new(leech_cfg).await.unwrap();

    let sess = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();

    // Warm/evict head by streaming 1 MiB first so head pieces are evicted under 512 KiB cap.
    let mut r_warm = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, (1024 * 1024 - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut warm_buf = Vec::new();
    timeout(TEST_TIMEOUT, r_warm.read_to_end(&mut warm_buf))
        .await
        .unwrap()
        .unwrap();
    drop(r_warm);
    assert_eq!(warm_buf, payload[..1024 * 1024]);

    // Reader A opens tail [3 MiB .. 4 MiB) and reads 64 KiB, staying open across Reader B's reload.
    let tail_start = 3 * 1024 * 1024;
    let mut reader_a = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, tail_start as u64, (total_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut head_a = vec![0u8; 65_536];
    timeout(TEST_TIMEOUT, reader_a.read_exact(&mut head_a))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head_a, payload[tail_start..tail_start + 65_536]);

    // Reader B opens evicted head [0 .. 768 KiB), triggering reload_torrent_entry while A is open.
    let mut reader_b = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, (768 * 1024 - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_b = Vec::new();
    timeout(TEST_TIMEOUT, reader_b.read_to_end(&mut got_b))
        .await
        .unwrap()
        .unwrap();
    drop(reader_b);
    assert_eq!(got_b, payload[..768 * 1024]);

    // Reader A resumes and reads remaining tail bytes seamlessly via ReaderState::Reopening.
    let mut rest_a = Vec::new();
    timeout(TEST_TIMEOUT, reader_a.read_to_end(&mut rest_a))
        .await
        .unwrap()
        .unwrap();
    drop(reader_a);
    assert_eq!(rest_a, payload[tail_start + 65_536..]);

    leecher.shutdown().await;
    seeder.shutdown().await;

    // Part 2: Multi-file sibling sessions share SharedTorrent handle across reload.
    let mf_seed_dir = tempfile::tempdir().unwrap();
    let mf_seed_state = tempfile::tempdir().unwrap();
    let mf_leech_dir = tempfile::tempdir().unwrap();

    let ep1 = deterministic_bytes(1024 * 1024, 51);
    let ep2 = deterministic_bytes(1024 * 1024, 52);
    std::fs::write(mf_seed_dir.path().join("Show.S01E01.mkv"), &ep1).unwrap();
    std::fs::write(mf_seed_dir.path().join("Show.S01E02.mkv"), &ep2).unwrap();

    let mf_art = create_local_torrent(mf_seed_dir.path(), Some(65_536))
        .await
        .unwrap();
    let mf_seeder = TorrentEngine::new(seeder_engine_cfg(mf_seed_state.path()))
        .await
        .unwrap();
    mf_seeder
        .seed_local_directory(mf_art.torrent_bytes.clone(), &mf_art.output_folder)
        .await
        .unwrap();
    let mf_mag = magnet_with_peer(&mf_art.magnet, mf_seeder.listen_addr().unwrap());

    let mut mf_cfg = test_engine_cfg(mf_leech_dir.path());
    mf_cfg.cache_max_bytes_override = Some(512 * 1024);
    mf_cfg.prewarm_bytes = 0;
    let mf_leecher = TorrentEngine::new(mf_cfg).await.unwrap();

    let s1 = timeout(
        TEST_TIMEOUT,
        mf_leecher.resolve_magnet(
            &mf_mag,
            ResolveOpts {
                season: Some(1),
                episode: Some(1),
                ..ResolveOpts::default()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let s2 = timeout(
        TEST_TIMEOUT,
        mf_leecher.resolve_magnet(
            &mf_mag,
            ResolveOpts {
                season: Some(1),
                episode: Some(2),
                ..ResolveOpts::default()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();

    // Stream full s1 (1 MiB > 512 KiB cap, evicting early pieces of s1).
    let mut r1 = timeout(
        TEST_TIMEOUT,
        mf_leecher.open_range_stream(&s1.session_id, 0, (ep1.len() - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_ep1 = Vec::new();
    timeout(TEST_TIMEOUT, r1.read_to_end(&mut got_ep1))
        .await
        .unwrap()
        .unwrap();
    drop(r1);
    assert_eq!(got_ep1, ep1);

    // Stream full s2 (1 MiB, evicting remaining s1 pieces).
    let mut r2 = timeout(
        TEST_TIMEOUT,
        mf_leecher.open_range_stream(&s2.session_id, 0, (ep2.len() - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_ep2 = Vec::new();
    timeout(TEST_TIMEOUT, r2.read_to_end(&mut got_ep2))
        .await
        .unwrap()
        .unwrap();
    drop(r2);
    assert_eq!(got_ep2, ep2);

    // Re-read s1 head -> sibling reload must preserve s1 in only_files and update shared handle.
    let mut r1_again = timeout(
        TEST_TIMEOUT,
        mf_leecher.open_range_stream(&s1.session_id, 0, 65_535),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_ep1_head = Vec::new();
    timeout(TEST_TIMEOUT, r1_again.read_to_end(&mut got_ep1_head))
        .await
        .unwrap()
        .unwrap();
    drop(r1_again);
    assert_eq!(got_ep1_head, ep1[..65_536]);

    mf_leecher.shutdown().await;
    mf_seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_update_config_reload_clears_orphaned_cache() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let total_len = 512 * 1024;
    let payload = deterministic_bytes(total_len, 61);
    let file_path = fixture_dir.path().join("reload_cache.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(65_536))
        .await
        .unwrap();
    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    let mut leech_cfg = test_engine_cfg(leech_dir.path());
    leech_cfg.prewarm_bytes = 0;
    let leecher = TorrentEngine::new(leech_cfg.clone()).await.unwrap();

    let sess = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();
    let mut r = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, (total_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got = Vec::new();
    timeout(TEST_TIMEOUT, r.read_to_end(&mut got))
        .await
        .unwrap()
        .unwrap();
    drop(r);
    assert_eq!(got, payload);
    assert!(leecher.status().cache_bytes > 0);

    // Changing max_connections triggers Session reload; orphaned cache must be cleared.
    leech_cfg.max_connections = 32;
    leecher.update_config(leech_cfg.clone()).await.unwrap();
    assert_eq!(leecher.status().cache_bytes, 0);
    leecher.release_session(&sess.session_id).await.unwrap();

    leecher.shutdown().await;
    seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_seeding_disabled_pauses_unfinished_and_seed_ratio_limit_pauses_finished() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_a_dir = tempfile::tempdir().unwrap();
    let leech_b_dir = tempfile::tempdir().unwrap();
    let leech_c_dir = tempfile::tempdir().unwrap();

    let total_len = 1024 * 1024;
    let payload = deterministic_bytes(total_len, 88);
    let file_path = fixture_dir.path().join("policy.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(131_072))
        .await
        .unwrap();
    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet_s0 = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    // Part 1: seeding_enabled = false pauses an idle UNFINISHED torrent, and resumes on next read.
    let mut a_cfg = test_engine_cfg(leech_a_dir.path());
    a_cfg.seeding_enabled = false;
    a_cfg.prewarm_bytes = 0;
    let engine_a = TorrentEngine::new(a_cfg.clone()).await.unwrap();
    let sess_a = timeout(
        TEST_TIMEOUT,
        engine_a.resolve_magnet(&magnet_s0, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();

    let mut r_part = timeout(
        TEST_TIMEOUT,
        engine_a.open_range_stream(&sess_a.session_id, 0, 131_071),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_part = Vec::new();
    timeout(TEST_TIMEOUT, r_part.read_to_end(&mut got_part))
        .await
        .unwrap()
        .unwrap();
    drop(r_part);
    assert_eq!(got_part, payload[..131_072]);

    timeout(TEST_TIMEOUT, async {
        while engine_a.is_session_paused(&sess_a.session_id) != Some(true) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("unfinished idle torrent should pause when seeding_enabled=false");

    // Next open_range_stream must unpause and complete the rest of the file.
    let mut r_rest = timeout(
        TEST_TIMEOUT,
        engine_a.open_range_stream(&sess_a.session_id, 131_072, (total_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_rest = Vec::new();
    timeout(TEST_TIMEOUT, r_rest.read_to_end(&mut got_rest))
        .await
        .unwrap()
        .unwrap();
    drop(r_rest);
    assert_eq!(got_rest, payload[131_072..]);

    // Part 2: Finished torrent with seeding_enabled=true seeds Engine B and then pauses once
    // uploaded_bytes >= seed_ratio_limit * total_bytes. Engine A is Engine B's only source.
    // A limit that A reaches during B's read pauses A after a 250 ms grace and cuts B off, so
    // the limit stays off (0.0) until B has the whole file. A slow upload makes B's read last
    // longer than that grace, as on a loaded runner.
    seeder.shutdown().await;

    a_cfg.seeding_enabled = true;
    a_cfg.seed_ratio_limit = 0.0;
    a_cfg.max_upload_kbps = 512;
    engine_a.update_config(a_cfg.clone()).await.unwrap();
    let magnet_a = magnet_with_peer(&artifact.magnet, engine_a.listen_addr().unwrap());

    let mut b_cfg = test_engine_cfg(leech_b_dir.path());
    b_cfg.prewarm_bytes = 0;
    let engine_b = TorrentEngine::new(b_cfg).await.unwrap();
    let sess_b = timeout(
        TEST_TIMEOUT,
        engine_b.resolve_magnet(&magnet_a, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();
    let mut r_b = timeout(
        TEST_TIMEOUT,
        engine_b.open_range_stream(&sess_b.session_id, 0, (total_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_b = Vec::new();
    timeout(TEST_TIMEOUT, r_b.read_to_end(&mut got_b))
        .await
        .unwrap()
        .unwrap();
    drop(r_b);
    assert_eq!(got_b, payload);

    // Engine B stays connected while A reaches the limit.
    a_cfg.seed_ratio_limit = 0.5;
    engine_a.update_config(a_cfg).await.unwrap();

    timeout(TEST_TIMEOUT, async {
        while engine_a.is_session_paused(&sess_a.session_id) != Some(true) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("finished torrent should pause after reaching seed_ratio_limit=0.5");
    engine_b.shutdown().await;

    // Verify Engine C cannot resolve from paused Engine A.
    let engine_c = TorrentEngine::new(test_engine_cfg(leech_c_dir.path()))
        .await
        .unwrap();
    let c_res = timeout(
        TEST_TIMEOUT,
        engine_c.resolve_magnet(
            &magnet_a,
            ResolveOpts {
                timeout_ms: 1200,
                ..ResolveOpts::default()
            },
        ),
    )
    .await
    .unwrap();
    assert!(
        c_res.is_err(),
        "paused Engine A should not serve Engine C after hitting seed_ratio_limit"
    );

    engine_c.shutdown().await;
    engine_a.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_evicted_all_zeros_piece_survives_reload_and_restart() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    // 2 MiB file (64 KiB pieces = 32 pieces), with pieces 8..=11 (512 KiB..768 KiB) all 0x00.
    let total_len = 2 * 1024 * 1024;
    let mut payload = deterministic_bytes(total_len, 21);
    let zeros_start = 512 * 1024;
    let zeros_end = 768 * 1024;
    payload[zeros_start..zeros_end].fill(0);
    let file_path = fixture_dir.path().join("zeros_reload.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(65_536))
        .await
        .unwrap();
    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    let mut leech_cfg = test_engine_cfg(leech_dir.path());
    leech_cfg.cache_max_bytes_override = Some(512 * 1024);
    leech_cfg.prewarm_bytes = 0;
    let leecher = TorrentEngine::new(leech_cfg.clone()).await.unwrap();

    let sess = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();

    // Warm piece 0 and all-zero pieces 8..=11.
    let mut r_p0 = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, 65_535),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_p0 = Vec::new();
    timeout(TEST_TIMEOUT, r_p0.read_to_end(&mut got_p0))
        .await
        .unwrap()
        .unwrap();
    drop(r_p0);
    assert_eq!(got_p0, payload[..65_536]);

    let mut r_z1 = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, zeros_start as u64, (zeros_end - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_z1 = Vec::new();
    timeout(TEST_TIMEOUT, r_z1.read_to_end(&mut got_z1))
        .await
        .unwrap()
        .unwrap();
    drop(r_z1);
    assert_eq!(got_z1, vec![0u8; zeros_end - zeros_start]);

    // Stream tail [1 MiB .. 2 MiB), evicting piece 0 and pieces 8..=11 under 512 KiB cap.
    let tail_start = 1024 * 1024;
    let mut r_tail = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, tail_start as u64, (total_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_tail = Vec::new();
    timeout(TEST_TIMEOUT, r_tail.read_to_end(&mut got_tail))
        .await
        .unwrap()
        .unwrap();
    drop(r_tail);
    assert_eq!(got_tail, payload[tail_start..]);

    // Reading evicted piece 0 triggers reload_torrent_entry_locked (initial_check + clear_evicted).
    let mut r_p0_reload = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, 0, 65_535),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_p0_reload = Vec::new();
    timeout(TEST_TIMEOUT, r_p0_reload.read_to_end(&mut got_p0_reload))
        .await
        .unwrap()
        .unwrap();
    drop(r_p0_reload);
    assert_eq!(got_p0_reload, payload[..65_536]);

    // Evicted all-zeros pieces 8..=11 must NOT have been falsely marked `have` during reload.
    let mut r_z2 = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(&sess.session_id, zeros_start as u64, (zeros_end - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_z2 = Vec::new();
    timeout(TEST_TIMEOUT, r_z2.read_to_end(&mut got_z2))
        .await
        .unwrap()
        .unwrap();
    drop(r_z2);
    assert_eq!(got_z2, vec![0u8; zeros_end - zeros_start]);

    // Fill cache with tail [1.5 MiB .. 2 MiB) so 8..=11 are evicted before engine restart.
    let tail_512k_start = 1536 * 1024;
    let mut r_tail2 = timeout(
        TEST_TIMEOUT,
        leecher.open_range_stream(
            &sess.session_id,
            tail_512k_start as u64,
            (total_len - 1) as u64,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_tail2 = Vec::new();
    timeout(TEST_TIMEOUT, r_tail2.read_to_end(&mut got_tail2))
        .await
        .unwrap()
        .unwrap();
    drop(r_tail2);
    assert_eq!(got_tail2, payload[tail_512k_start..]);
    leecher.shutdown().await;

    // Engine restart #1 on same storage_dir: evicted 8..=11 must re-download cleanly.
    let leecher2 = TorrentEngine::new(leech_cfg.clone()).await.unwrap();
    assert!(leecher2.status().cache_bytes > 0);
    let sess2 = timeout(
        TEST_TIMEOUT,
        leecher2.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();
    let mut r_z3 = timeout(
        TEST_TIMEOUT,
        leecher2.open_range_stream(
            &sess2.session_id,
            zeros_start as u64,
            (zeros_end - 1) as u64,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_z3 = Vec::new();
    timeout(TEST_TIMEOUT, r_z3.read_to_end(&mut got_z3))
        .await
        .unwrap()
        .unwrap();
    drop(r_z3);
    assert_eq!(got_z3, vec![0u8; zeros_end - zeros_start]);

    // Re-fill cache with tail [1.75 MiB .. 2 MiB) (4 pieces = 256 KiB <= 512 KiB cap) and restart
    // again with seeder offline after resolve to prove initial_check preserved cached tail pieces
    // (is_broken stayed false).
    let tail_256k_start = 1792 * 1024;
    let mut r_tail3 = timeout(
        TEST_TIMEOUT,
        leecher2.open_range_stream(
            &sess2.session_id,
            tail_256k_start as u64,
            (total_len - 1) as u64,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_tail3 = Vec::new();
    timeout(TEST_TIMEOUT, r_tail3.read_to_end(&mut got_tail3))
        .await
        .unwrap()
        .unwrap();
    drop(r_tail3);
    assert_eq!(got_tail3, payload[tail_256k_start..]);
    leecher2.shutdown().await;

    let leecher3 = TorrentEngine::new(leech_cfg).await.unwrap();
    let sess3 = timeout(
        TEST_TIMEOUT,
        leecher3.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();
    seeder.shutdown().await;

    let mut r_cached_tail = timeout(
        TEST_TIMEOUT,
        leecher3.open_range_stream(
            &sess3.session_id,
            tail_256k_start as u64,
            (total_len - 1) as u64,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_cached_tail = Vec::new();
    timeout(
        TEST_TIMEOUT,
        r_cached_tail.read_to_end(&mut got_cached_tail),
    )
    .await
    .unwrap()
    .unwrap();
    drop(r_cached_tail);
    assert_eq!(got_cached_tail, payload[tail_256k_start..]);
    leecher3.shutdown().await;

    // Also verify short final all-zeros piece (non-multiple of piece_length) across reload.
    let short_dir = tempfile::tempdir().unwrap();
    let short_seed_dir = tempfile::tempdir().unwrap();
    let short_leech_dir = tempfile::tempdir().unwrap();
    let short_len = 640 * 1024 + 1234;
    let mut short_payload = deterministic_bytes(short_len, 45);
    short_payload[640 * 1024..].fill(0);
    let short_path = short_dir.path().join("short_last_zero.mkv");
    std::fs::write(&short_path, &short_payload).unwrap();

    let short_art = create_local_torrent(&short_path, Some(65_536))
        .await
        .unwrap();
    let short_seeder = TorrentEngine::new(seeder_engine_cfg(short_seed_dir.path()))
        .await
        .unwrap();
    short_seeder
        .seed_local_directory(short_art.torrent_bytes.clone(), &short_art.output_folder)
        .await
        .unwrap();
    let short_mag = magnet_with_peer(&short_art.magnet, short_seeder.listen_addr().unwrap());

    let mut short_cfg = test_engine_cfg(short_leech_dir.path());
    short_cfg.cache_max_bytes_override = Some(256 * 1024);
    short_cfg.prewarm_bytes = 0;
    let short_leecher = TorrentEngine::new(short_cfg).await.unwrap();
    let short_sess = timeout(
        TEST_TIMEOUT,
        short_leecher.resolve_magnet(&short_mag, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();

    let mut r_s0 = timeout(
        TEST_TIMEOUT,
        short_leecher.open_range_stream(&short_sess.session_id, 0, 65_535),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_s0 = Vec::new();
    timeout(TEST_TIMEOUT, r_s0.read_to_end(&mut got_s0))
        .await
        .unwrap()
        .unwrap();
    drop(r_s0);

    let mut r_slast = timeout(
        TEST_TIMEOUT,
        short_leecher.open_range_stream(&short_sess.session_id, 640 * 1024, (short_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_slast = Vec::new();
    timeout(TEST_TIMEOUT, r_slast.read_to_end(&mut got_slast))
        .await
        .unwrap()
        .unwrap();
    drop(r_slast);
    assert_eq!(got_slast, vec![0u8; 1234]);

    let mut r_smid = timeout(
        TEST_TIMEOUT,
        short_leecher.open_range_stream(
            &short_sess.session_id,
            128 * 1024,
            (512 * 1024 - 1) as u64,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_smid = Vec::new();
    timeout(TEST_TIMEOUT, r_smid.read_to_end(&mut got_smid))
        .await
        .unwrap()
        .unwrap();
    drop(r_smid);

    let mut r_s0_reload = timeout(
        TEST_TIMEOUT,
        short_leecher.open_range_stream(&short_sess.session_id, 0, 65_535),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_s0_reload = Vec::new();
    timeout(TEST_TIMEOUT, r_s0_reload.read_to_end(&mut got_s0_reload))
        .await
        .unwrap()
        .unwrap();
    drop(r_s0_reload);

    let mut r_slast2 = timeout(
        TEST_TIMEOUT,
        short_leecher.open_range_stream(&short_sess.session_id, 640 * 1024, (short_len - 1) as u64),
    )
    .await
    .unwrap()
    .unwrap();
    let mut got_slast2 = Vec::new();
    timeout(TEST_TIMEOUT, r_slast2.read_to_end(&mut got_slast2))
        .await
        .unwrap()
        .unwrap();
    drop(r_slast2);
    assert_eq!(got_slast2, vec![0u8; 1234]);

    short_leecher.shutdown().await;
    short_seeder.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn swarm_consecutive_ranges_under_seeding_disabled_do_not_thrash_pause() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let total_len = 2 * 1024 * 1024;
    let payload = deterministic_bytes(total_len, 73);
    let file_path = fixture_dir.path().join("grace_check.mkv");
    std::fs::write(&file_path, &payload).unwrap();

    let artifact = create_local_torrent(&file_path, Some(65_536))
        .await
        .unwrap();
    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let magnet = magnet_with_peer(&artifact.magnet, seeder.listen_addr().unwrap());

    let mut cfg = test_engine_cfg(leech_dir.path());
    cfg.seeding_enabled = false;
    cfg.prewarm_bytes = 0;
    let leecher = TorrentEngine::new(cfg).await.unwrap();

    let sess = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(&magnet, ResolveOpts::default()),
    )
    .await
    .unwrap()
    .unwrap();

    let chunk_size = 512 * 1024usize;
    for idx in 0..4usize {
        let start = idx * chunk_size;
        let end = start + chunk_size - 1;
        let mut reader = timeout(
            TEST_TIMEOUT,
            leecher.open_range_stream(&sess.session_id, start as u64, end as u64),
        )
        .await
        .unwrap()
        .unwrap();
        let mut got = Vec::new();
        timeout(TEST_TIMEOUT, reader.read_to_end(&mut got))
            .await
            .unwrap()
            .unwrap();
        drop(reader);
        assert_eq!(got, payload[start..=end]);
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(
            leecher.is_session_paused(&sess.session_id),
            Some(false),
            "torrent must remain live across short inter-chunk gaps under seeding_enabled=false"
        );
    }

    timeout(TEST_TIMEOUT, async {
        while leecher.is_session_paused(&sess.session_id) != Some(true) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("idle torrent must pause after idle grace expires when seeding_enabled=false");

    leecher.shutdown().await;
    seeder.shutdown().await;
}

/// With seeding off, the seeding monitor must not pause a magnet that still waits for its
/// metadata: the pause drops the peer, and the resolve then waits out its whole timeout. The
/// proxy holds the seeder back for 4 monitor ticks of 250 ms, so a tick lands in that wait.
#[tokio::test(flavor = "multi_thread")]
async fn swarm_resolve_under_seeding_disabled_survives_slow_metadata() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let seed_state_dir = tempfile::tempdir().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();

    let file_path = fixture_dir.path().join("slow_metadata.mkv");
    std::fs::write(&file_path, deterministic_bytes(256 * 1024, 91)).unwrap();
    let artifact = create_local_torrent(&file_path, Some(65_536))
        .await
        .unwrap();
    let seeder = TorrentEngine::new(seeder_engine_cfg(seed_state_dir.path()))
        .await
        .unwrap();
    seeder
        .seed_local_directory(artifact.torrent_bytes.clone(), &artifact.output_folder)
        .await
        .unwrap();
    let seeder_addr = SocketAddr::from(([127, 0, 0, 1], seeder.listen_addr().unwrap().port()));

    // Accept the leecher at once, but connect it to the seeder only after the delay.
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    let proxy_task = tokio::spawn(async move {
        while let Ok((mut inbound, _)) = proxy.accept().await {
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(seeder_addr).await {
                    // Either side may close first; the test checks the resolve, not the copy.
                    let _copied = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });

    let leecher = TorrentEngine::new(test_engine_cfg(leech_dir.path()))
        .await
        .unwrap();
    let started = Instant::now();
    let resolved = timeout(
        TEST_TIMEOUT,
        leecher.resolve_magnet(
            &magnet_with_peer(&artifact.magnet, proxy_addr),
            ResolveOpts {
                timeout_ms: 8_000,
                ..ResolveOpts::default()
            },
        ),
    )
    .await
    .expect("resolve must end within the test limit");
    let sess = resolved.unwrap_or_else(|err| {
        panic!(
            "resolve with seeding disabled failed after {:?}: {err:#}",
            started.elapsed()
        )
    });
    assert_eq!(sess.filename, "slow_metadata.mkv");

    proxy_task.abort();
    leecher.shutdown().await;
    seeder.shutdown().await;
}
