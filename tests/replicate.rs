//! `p2p-replicate` on a local testnet: a relay following a channel pulls every block of a
//! title it does not hold, and a free-disk reserve it cannot meet skips the title instead.

use std::sync::Arc;
use std::time::{Duration, Instant};

use peartube_native::node::Node;
use peartube_native::node::api::{PutMeta, SearchOptions};
use peartube_native::node::core::{CoreNode, NodeSource, create_node};
use peartube_native::replicate::{ReplicateConfig, Replicator};
use serde_json::{Value, json};

async fn testnet(udx: &libudx::UdxRuntime) -> Value {
    let mut config = peeroxide_dht::hyperdht::HyperDhtConfig::default();
    config.dht.bootstrap = Vec::new();
    config.dht.host = "127.0.0.1".to_owned();
    config.dht.port = 0;
    config.dht.firewalled = false;
    let (task, handle, _events) = peeroxide_dht::hyperdht::spawn(udx, config)
        .await
        .expect("testnet node");
    let port = handle.local_port().await.expect("testnet port");
    // The handle and task live for the test.
    std::mem::forget((task, handle));
    json!([format!("127.0.0.1:{port}")])
}

async fn node(dir: &std::path::Path, bootstrap: &Value, tracker: Option<&str>) -> Arc<CoreNode> {
    create_node(json!({
        "storage": dir.display().to_string(),
        "bootstrap": bootstrap,
        "tracker": tracker,
    }))
    .await
    .expect("node opens")
}

/// The follower copies a title from the seeder of its channel, which is connected and serves it,
/// so the pass never looks up the title's topic: as in the app's `src/mirror.js`, only a slice
/// that gets no block for 5 s is looked up. The title is two blocks, so that the seeder serves it
/// well inside those 5 s on a slow test machine too. A debug build on an Intel i7-10710U took 5.2
/// to 5.4 s to copy a title of 3 MB between two nodes in one process, on native main as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_replicates_a_title_and_respects_the_disk_reserve() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (seed_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());

    let seeder = node(seed_dir.path(), &bootstrap, None).await;
    let bytes: Vec<u8> = (0..(700 * 1024 + 13u64))
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 7) as u8)
        .collect();
    let published = seeder
        .publish(
            PutMeta {
                id: "imdb:tt0000003".into(),
                title: "Replica Fixture".into(),
                private_entry: None,
                epoch: None,
                store: None,
                expected_size: Some(Some(bytes.len() as u64)),
                extra: serde_json::Map::new(),
            },
            NodeSource::bytes(bytes.clone()),
        )
        .await
        .expect("publish");
    assert_eq!(
        published.announce.blob.block_length, 2,
        "premise: the title spans two blocks"
    );

    let replica = node(replica_dir.path(), &bootstrap, Some(&published.channel)).await;
    let topics = record_topics(&replica).await;
    let key = *seeder
        .blob_core(&published.announce.blobs)
        .await
        .unwrap()
        .key();
    let topic = hypercore::crypto::discovery_key(&key);
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let listed = replica
            .search(None, SearchOptions::default())
            .await
            .unwrap_or_default();
        if listed.iter().any(|entry| entry.id == "imdb:tt0000003") {
            break;
        }
        assert!(Instant::now() < deadline, "the follower lists the title");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let (traffic, detach) = replica.traffic_gate(0.0);
    let replicator = Replicator::new(
        replica.clone(),
        replica_dir.path().to_owned(),
        traffic.clone(),
        ReplicateConfig::new(true, &[], 0.0, 0.0),
        None,
    );

    let full = replicator
        .replicate(json!({ "once": true, "minFreeBytes": u64::MAX as f64 }))
        .await;
    assert_eq!(full["skippedDiskFull"], 1, "{full}");
    assert_eq!(full["replicatedEntries"], 0, "{full}");

    let copying = Instant::now();
    let done = replicator.replicate(json!({ "once": true })).await;
    let copy_time = copying.elapsed();
    assert_eq!(done["totalEntries"], 1, "{done}");
    assert_eq!(done["replicatedEntries"], 1, "{done}");
    assert_eq!(done["replicatedBytes"], bytes.len() as u64, "{done}");

    // The blocks are local: a second pass finds nothing to fetch.
    let again = replicator.replicate(json!({ "once": true })).await;
    assert_eq!(again["replicatedEntries"], 1, "{again}");
    assert_eq!(again["skippedUnavailable"], 0, "{again}");

    // The premise of the next check: the whole pass ended before a slice with no block is looked
    // up.
    assert!(
        copy_time < Duration::from_secs(5),
        "premise: the connected seeder served the title in {copy_time:?}"
    );
    assert!(
        topics.changes(&topic).is_empty(),
        "a serving peer needs no content lookup"
    );
    assert_eq!(
        local_bytes(&replica, &published.announce).await.as_deref(),
        Some(bytes.as_slice()),
        "the follower holds the title's bytes"
    );
    eprintln!(
        "replicate-connected: {} bytes copied in {copy_time:?}; 0 content-topic joins",
        done["replicatedBytes"]
    );

    detach();
    traffic.stop();
    replica.close().await.expect("replica closes");
    seeder.close().await.expect("seeder closes");
}

/// A relay wires `hiverelay-seed` on every connection with HiveRelay recruiting off, as the app
/// does, so it marks a replica relay bulk. Before, the source counted the replica's backfill as a
/// viewer and answered it over `peartube/bulk-busy`, and the replica's backfill then waited on its
/// own traffic: about 90% of the time on a LAN replica copying a whole library.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_relay_does_not_count_a_replicas_backfill_as_a_viewer() {
    use peartube_native::hiverelay::seeder::{HiverelayConfig, HiverelaySeeder};

    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (seed_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());

    let seeder = node(seed_dir.path(), &bootstrap, None).await;
    let (seed_traffic, seed_detach) = seeder.traffic_gate(0.0);
    let seed_plugin = HiverelaySeeder::new(
        seeder.clone(),
        seed_traffic.clone(),
        HiverelayConfig::default(),
        None,
    );
    // Eight blocks: well over the 1 Mbps-per-tick viewer threshold however the ticks fall.
    let bytes: Vec<u8> = (0..(4 * 1024 * 1024u64))
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 9) as u8)
        .collect();
    let published = publish_bytes(&seeder, "imdb:tt0000009", &bytes).await;

    let replica = node(replica_dir.path(), &bootstrap, Some(&published.channel)).await;
    let (traffic, detach) = replica.traffic_gate(0.0);
    let replica_plugin = HiverelaySeeder::new(
        replica.clone(),
        traffic.clone(),
        HiverelayConfig::default(),
        None,
    );
    wait_listed(&replica, &["imdb:tt0000009".to_owned()]).await;

    let deadline = Instant::now() + Duration::from_secs(20);
    while seed_traffic.info().bulk_peers == 0 {
        assert!(
            Instant::now() < deadline,
            "the source marks the replica relay bulk with HiveRelay recruiting off"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // The catalog sync before the mark may have tripped the 3 s hold; start from a quiet gate.
    while seed_traffic.info().serving_viewers {
        assert!(
            Instant::now() < deadline + Duration::from_secs(10),
            "the source goes quiet once the replica is bulk"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let watching = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sampler = {
        let (gate, watching) = (seed_traffic.clone(), watching.clone());
        tokio::spawn(async move {
            loop {
                if gate.info().serving_viewers {
                    watching.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    let replicator = Replicator::new(
        replica.clone(),
        replica_dir.path().to_owned(),
        traffic.clone(),
        ReplicateConfig::new(true, &[], 0.0, 0.0),
        None,
    );
    let done = replicator.replicate(json!({ "once": true })).await;
    assert_eq!(done["replicatedEntries"], 1, "{done}");
    // The tick after the last block still reads it.
    tokio::time::sleep(Duration::from_millis(600)).await;
    sampler.abort();
    assert!(
        !watching.load(std::sync::atomic::Ordering::SeqCst),
        "the replica's backfill never reads as a viewer on its source"
    );

    replica_plugin.stop().await;
    seed_plugin.stop().await;
    detach();
    seed_detach();
    traffic.stop();
    seed_traffic.stop();
    replica.close().await.expect("replica closes");
    seeder.close().await.expect("seeder closes");
}

/// A relay's own viewers come first: its backfill shares the disk and uplink with every block it
/// serves, so the copy stands down while the relay serves a viewer (here over HTTP) and resumes
/// once the 3 s viewer hold ends. Before, only a source relay's busy claim held it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backfill_stands_down_while_this_relay_serves_viewers() {
    viewer_hold(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backfill_resumes_after_eviction_during_playback() {
    viewer_hold(true).await;
}

async fn viewer_hold(evict: bool) {
    use peartube_native::mirror::MirrorPlugin;
    use peartube_native::traffic::{Options as TrafficOptions, TrafficGate};
    use std::sync::atomic::{AtomicBool, Ordering};

    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (seed_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let seeder = node(seed_dir.path(), &bootstrap, None).await;
    let size = if evict { 16 } else { 2 };
    let bytes: Vec<u8> = (0..(size * 1024 * 1024u64))
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 5) as u8)
        .collect();
    let published = publish_bytes(&seeder, "imdb:tt0000011", &bytes).await;
    let replica = node(replica_dir.path(), &bootstrap, Some(&published.channel)).await;
    wait_listed(&replica, &["imdb:tt0000011".to_owned()]).await;

    let viewing = Arc::new(AtomicBool::new(!evict));
    let gate = TrafficGate::new(TrafficOptions {
        auto_tick: false,
        http_viewing: Some({
            let viewing = viewing.clone();
            Arc::new(move || viewing.load(Ordering::SeqCst))
        }),
        ..TrafficOptions::default()
    });
    gate.tick();
    assert_eq!(gate.info().serving_viewers, !evict);
    let blob = &published.announce.blob;
    let held = async || {
        replica
            .blob_core(&published.announce.blobs)
            .await
            .unwrap()
            .count_local(blob.block_offset, blob.block_offset + blob.block_length)
    };
    let before = held().await;
    assert!(
        before < blob.block_length,
        "premise: the title is not local yet"
    );
    let replicator = Replicator::new(
        replica.clone(),
        replica_dir.path().to_owned(),
        gate.clone(),
        ReplicateConfig::new(true, &[], 0.0, 0.0),
        None,
    );
    let pass = tokio::spawn({
        let replicator = replicator.clone();
        async move { replicator.replicate(json!({ "once": true })).await }
    });

    if evict {
        let session = replica.blob_core(&published.announce.blobs).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            while session.core().pending_requests().await == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("backfill opened the range");
        viewing.store(true, Ordering::SeqCst);
        gate.tick();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(session.core().pending_requests().await, 0);
        assert!(held().await < blob.block_length, "partial film");
        for n in 0..32u8 {
            replica
                .blob_core(&format!("{n:02x}").repeat(32))
                .await
                .unwrap();
        }
        assert!(session.is_closed(), "the 24-core cap evicted the session");
    } else {
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(
            held().await,
            before,
            "no block is copied while this relay serves a viewer"
        );
    }
    assert_eq!(replicator.info()["waitingForViewers"], true);

    viewing.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(3100)).await;
    gate.tick();
    assert!(
        !gate.info().serving_viewers,
        "premise: the viewer hold ended"
    );
    let done = tokio::time::timeout(Duration::from_secs(60), pass)
        .await
        .expect("the pass resumes and ends")
        .expect("pass");
    assert_eq!(done["skippedUnavailable"], 0, "healthy source: {done}");
    assert_eq!(done["replicatedEntries"], 1, "{done}");
    assert_eq!(
        local_bytes(&replica, &published.announce).await.as_deref(),
        Some(bytes.as_slice()),
        "the replica holds the title's bytes"
    );

    gate.stop();
    replica.close().await.expect("replica closes");
    seeder.close().await.expect("seeder closes");
}

/// A viewer arriving while the next window waits on the pacer still closes the open window at
/// once, and replication switched off while it waits for the viewer ends the pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_viewer_closes_the_open_window_while_the_next_waits_on_the_pacer() {
    use peartube_native::mirror::MirrorPlugin;
    use peartube_native::traffic::{Options as TrafficOptions, TrafficGate};
    use std::sync::atomic::{AtomicBool, Ordering};

    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (seed_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let seeder = node(seed_dir.path(), &bootstrap, None).await;
    // 48 blocks of 512 KiB: a 32-block window, then a 16-block one.
    let bytes: Vec<u8> = (0..(24 * 1024 * 1024u64))
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 5) as u8)
        .collect();
    let published = publish_bytes(&seeder, "imdb:tt0000012", &bytes).await;
    let blob = &published.announce.blob;
    // A gap in the first window: it can never finish, so an open window keeps requesting blocks.
    seeder
        .blob_core(&published.announce.blobs)
        .await
        .unwrap()
        .clear(blob.block_offset + 4, blob.block_offset + 32)
        .await
        .expect("only four blocks of the first window remain available");
    let replica = node(replica_dir.path(), &bootstrap, Some(&published.channel)).await;
    wait_listed(&replica, &["imdb:tt0000012".to_owned()]).await;

    let viewing = Arc::new(AtomicBool::new(false));
    let gate = TrafficGate::new(TrafficOptions {
        auto_tick: false,
        http_viewing: Some({
            let viewing = viewing.clone();
            Arc::new(move || viewing.load(Ordering::SeqCst))
        }),
        ..TrafficOptions::default()
    });
    gate.tick();
    let core = replica.blob_core(&published.announce.blobs).await.unwrap();
    assert_eq!(
        core.core().pending_requests().await,
        0,
        "premise: nothing is requested before the pass"
    );
    // 2 Mbps books the next window more than a minute after the first one opens.
    let replicator = Replicator::new(
        replica.clone(),
        replica_dir.path().to_owned(),
        gate.clone(),
        ReplicateConfig::new(true, &[], 0.0, 2.0),
        None,
    );
    let pass = tokio::spawn({
        let replicator = replicator.clone();
        async move { replicator.replicate(json!({ "once": true })).await }
    });
    tokio::time::timeout(Duration::from_secs(60), async {
        while core.count_local(blob.block_offset, blob.block_offset + 4) < 4
            || core.core().pending_requests().await == 0
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("premise: the first window reaches the gap and keeps requesting");

    viewing.store(true, Ordering::SeqCst);
    gate.tick();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        core.core().pending_requests().await,
        0,
        "the open window closes as soon as this relay serves a viewer"
    );
    assert_eq!(replicator.info()["waitingForViewers"], true);

    viewing.store(false, Ordering::SeqCst);
    let resumed = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            gate.tick();
            if core.core().pending_requests().await > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(resumed.is_ok(), "cancelled windows leave no pacing debt");
    viewing.store(true, Ordering::SeqCst);
    gate.tick();
    tokio::time::sleep(Duration::from_secs(1)).await;
    replicator.configure(ReplicateConfig::new(false, &[], 0.0, 0.0));
    tokio::time::timeout(Duration::from_secs(5), pass)
        .await
        .expect("a pass switched off while it waits for a viewer ends")
        .expect("pass");
    viewing.store(false, Ordering::SeqCst);
    assert_eq!(
        core.core().pending_requests().await,
        0,
        "nothing is requested after the switch-off"
    );

    gate.stop();
    replica.close().await.expect("replica closes");
    seeder.close().await.expect("seeder closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_eviction_without_progress_retries_without_pacing_debt() {
    active_eviction(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_eviction_with_progress_paces_only_received_blocks() {
    active_eviction(true).await;
}

async fn active_eviction(partial: bool) {
    use peartube_native::traffic::{Connection, Options as TrafficOptions, TrafficGate};

    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (seed_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let seeder = node(seed_dir.path(), &bootstrap, None).await;
    let bytes = vec![55; 16 * 1024 * 1024];
    let published = publish_bytes(&seeder, "imdb:tt0000016", &bytes).await;
    let replica = node(replica_dir.path(), &bootstrap, Some(&published.channel)).await;
    wait_listed(&replica, &["imdb:tt0000016".to_owned()]).await;
    let key = &published.announce.blobs;
    let first = published.announce.blob.block_offset;
    let original = replica.blob_core(key).await.unwrap();
    let conns = seeder.net().connections();
    let pause = || {
        for conn in &conns {
            conn.pause();
        }
    };
    if !partial {
        pause();
        // Consume the read already parked before the gate was paused.
        for conn in replica.net().connections() {
            let _flush = conn
                .mux()
                .open_channel(protomux::ChannelOptions::new("peartube-test/flush"));
        }
    }
    let gate = TrafficGate::new(TrafficOptions {
        auto_tick: false,
        ..TrafficOptions::default()
    });
    let replicator = Replicator::new(
        replica.clone(),
        replica_dir.path().to_owned(),
        gate.clone(),
        ReplicateConfig::new(true, &[], 0.0, 2.0),
        None,
    );
    let started = Instant::now();
    let pass = tokio::spawn(async move { replicator.replicate(json!({"once":true})).await });
    tokio::time::timeout(Duration::from_secs(15), async {
        while original.core().pending_requests().await == 0
            || (partial && original.count_local(first, first + 32) == 0)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("active range");
    pause();
    for n in 0..32u8 {
        replica
            .blob_core(&format!("{n:02x}").repeat(32))
            .await
            .unwrap();
        if original.is_closed() {
            break;
        }
    }
    assert!(original.is_closed(), "the active session was evicted");
    let fresh = replica.blob_core(key).await.unwrap();
    let held = fresh.count_local(first, first + 32);
    assert_eq!(held > 0, partial, "progress at eviction: {held}");
    assert!(held < 32);
    let paid = Duration::from_millis(held * 2097);
    let retry = tokio::time::timeout(paid + Duration::from_secs(5), async {
        while fresh.core().pending_requests().await == 0 && !pass.is_finished() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    let elapsed = started.elapsed();
    let requested = fresh.core().pending_requests().await;
    for conn in &conns {
        conn.resume();
    }
    assert!(
        retry.is_ok() && requested > 0,
        "retry the interrupted range without a full-window charge"
    );
    assert!(elapsed >= paid, "received blocks still cost bandwidth");
    let result = tokio::time::timeout(Duration::from_secs(30), pass)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result["skippedUnavailable"], 0);
    assert_eq!(result["replicatedEntries"], 1);
    assert_eq!(fresh.count_local(first, first + 32), 32);
    gate.stop();
    replica.close().await.expect("replica closes");
    seeder.close().await.expect("seeder closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn playback_fills_a_queued_window_without_backfill_debt() {
    queued_playback(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn playback_partially_fills_a_queued_window_and_only_missing_bytes_are_paced() {
    queued_playback(3).await;
}

async fn queued_playback(missing: u64) {
    use peartube_native::traffic::{Options as TrafficOptions, TrafficGate};

    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (seed_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let seeder = node(seed_dir.path(), &bootstrap, None).await;
    // Two 16 MiB windows followed by one block, so the final block exposes the second charge.
    let bytes = vec![37; 65 * 512 * 1024];
    let published = publish_bytes(&seeder, "imdb:tt0000015", &bytes).await;
    let replica = node(replica_dir.path(), &bootstrap, Some(&published.channel)).await;
    wait_listed(&replica, &["imdb:tt0000015".to_owned()]).await;
    let core = replica.blob_core(&published.announce.blobs).await.unwrap();
    let first = published.announce.blob.block_offset;
    let fetch = async |start, end| {
        tokio::time::timeout(
            Duration::from_secs(30),
            core.download(start, Some(end), true),
        )
        .await
        .expect("playback completes")
        .expect("playback range");
        assert_eq!(core.count_local(start, end), end - start);
    };
    fetch(first, first + 26).await;
    let gate = TrafficGate::new(TrafficOptions {
        auto_tick: false,
        ..TrafficOptions::default()
    });
    let replicator = Replicator::new(
        replica.clone(),
        replica_dir.path().to_owned(),
        gate.clone(),
        ReplicateConfig::new(true, &[], 0.0, 2.0),
        None,
    );
    let started = Instant::now();
    let pass = tokio::spawn(async move { replicator.replicate(json!({"once": true})).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while core.count_local(first, first + 32) < 32 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("first range arrived");
    // Six missing blocks reserve 12.58 s. Playback fills the next range during that wait.
    fetch(first + 32, first + 64 - missing).await;
    assert!(!core.is_closed() && started.elapsed() < Duration::from_secs(12));
    let finished = tokio::time::timeout(Duration::from_secs(24), pass).await;
    assert!(
        finished.is_ok(),
        "playback blocks must not add a 67 s backfill charge"
    );
    let result = finished.unwrap().unwrap();
    assert_eq!(result["replicatedEntries"], 1, "{result}");
    assert_eq!(core.count_local(first, first + 65), 65);
    assert!(
        started.elapsed() >= Duration::from_millis((6 + missing) * 2097),
        "actual missing bytes remain paced"
    );
    gate.stop();
    replica.close().await.expect("replica closes");
    seeder.close().await.expect("seeder closes");
}

/// A low cap holds the next window on the pacer for longer than the stall limit. A source that
/// answers 1 s after that window opens is healthy: the slice must not count as stalled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_pacer_wait_does_not_count_as_a_stalled_source() {
    use peartube_native::traffic::{Connection, Options as TrafficOptions, TrafficGate};

    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (seed_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let seeder = node(seed_dir.path(), &bootstrap, None).await;
    // 48 blocks of 512 KiB: a 32-block window, then a 16-block one.
    let bytes: Vec<u8> = (0..(24 * 1024 * 1024u64))
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 7) as u8)
        .collect();
    let published = publish_bytes(&seeder, "imdb:tt0000013", &bytes).await;
    let blob = &published.announce.blob;
    let (first, last) = (blob.block_offset, blob.block_offset + blob.block_length);
    let replica = node(replica_dir.path(), &bootstrap, Some(&published.channel)).await;
    wait_listed(&replica, &["imdb:tt0000013".to_owned()]).await;

    let gate = TrafficGate::new(TrafficOptions {
        auto_tick: false,
        ..TrafficOptions::default()
    });
    // 8 Mbps opens the second window about 17 s after the first, which takes a few seconds.
    let replicator = Replicator::new(
        replica.clone(),
        replica_dir.path().to_owned(),
        gate.clone(),
        ReplicateConfig::new(true, &[], 0.0, 8.0),
        None,
    );
    let pass = tokio::spawn({
        let replicator = replicator.clone();
        async move {
            replicator
                .replicate(json!({ "once": true, "stallMs": 4500 }))
                .await
        }
    });
    let core = replica.blob_core(&published.announce.blobs).await.unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        while core.count_local(first, first + 32) < 32 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("premise: the first window arrives");
    let first_done = Instant::now();
    assert_eq!(
        core.count_local(first + 32, last),
        0,
        "premise: the second window waits on the pacer"
    );
    // The source stops answering until 1 s after the second window asks. Its reader already
    // waits on a frame when paused, so a channel open from the replica uses that read up first.
    let conns = seeder.net().connections();
    for conn in &conns {
        conn.pause();
    }
    let _flush: Vec<_> = replica
        .net()
        .connections()
        .iter()
        .filter_map(|conn| {
            conn.mux()
                .open_channel(protomux::ChannelOptions::new("peartube-test/flush"))
        })
        .collect();
    let asked = tokio::time::timeout(Duration::from_secs(30), async {
        while core.core().pending_requests().await == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let paced = first_done.elapsed();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let answered = core.count_local(first + 32, last);
    for conn in &conns {
        conn.resume();
    }
    asked.expect("premise: the second window asks the paused source");
    assert!(
        paced > Duration::from_millis(4500),
        "premise: the pacer holds the second window past the stall limit ({paced:?})"
    );
    assert_eq!(answered, 0, "premise: the paused source answered nothing");

    let result = tokio::time::timeout(Duration::from_secs(60), pass)
        .await
        .expect("the pass ends")
        .expect("pass");
    assert_eq!(
        result["skippedUnavailable"], 0,
        "a source that answers 1 s after a paced window opens is not stalled: {result}"
    );
    assert_eq!(result["replicatedEntries"], 1, "{result}");
    assert_eq!(core.count_local(first, last), last - first);

    gate.stop();
    replica.close().await.expect("replica closes");
    seeder.close().await.expect("seeder closes");
}

/// One HTTP response that streams for longer than 6 s holds this relay's viewer: before, only
/// the request's start counted, so backfill resumed while the film still played.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_long_http_response_keeps_the_relay_serving_a_viewer() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (seed_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let seeder = node(seed_dir.path(), &bootstrap, None).await;
    let bytes: Vec<u8> = (0..(24 * 1024 * 1024u64))
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 11) as u8)
        .collect();
    let published = publish_bytes(&seeder, "imdb:tt0000014", &bytes).await;
    // A connected peer keeps the gate ticking.
    let replica = node(replica_dir.path(), &bootstrap, Some(&published.channel)).await;
    wait_listed(&replica, &["imdb:tt0000014".to_owned()]).await;
    let (traffic, detach) = seeder.traffic_gate(0.0);
    let deadline = Instant::now() + Duration::from_secs(20);
    while traffic.serving_viewers() {
        assert!(
            Instant::now() < deadline,
            "premise: the relay goes quiet after the catalog sync"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let (addr, query) = published
        .stream_url
        .strip_prefix("http://")
        .and_then(|rest| rest.split_once('/'))
        .expect("stream URL");
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    socket
        .write_all(
            format!("GET /{query} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let mut reader = BufReader::new(socket);
    let mut head = String::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !head.ends_with("\r\n\r\n") {
            assert!(
                reader.read_line(&mut head).await.unwrap() > 0,
                "HTTP headers"
            );
        }
    })
    .await
    .expect("HTTP headers stalled");
    assert!(
        head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.1 206"),
        "{head}"
    );
    // The gate samples asynchronously; do not race its first tick.
    tokio::time::timeout(Duration::from_secs(2), async {
        while !traffic.serving_viewers() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the gate detects the HTTP viewer");
    // 64 KiB every 250 ms: the 24 MiB response is still streaming after 10 s.
    let started = Instant::now();
    let mut chunk = vec![0u8; 64 * 1024];
    let mut read = 0;
    let mut quiet_after = None;
    while started.elapsed() < Duration::from_secs(10) {
        let n = tokio::time::timeout(Duration::from_secs(5), reader.read(&mut chunk))
            .await
            .expect("HTTP body stalled")
            .unwrap();
        assert!(n > 0, "the response ended during playback");
        read += n;
        tokio::time::sleep(Duration::from_millis(250)).await;
        if quiet_after.is_none() && !traffic.serving_viewers() {
            quiet_after = Some(started.elapsed());
        }
    }
    assert!(
        read > 0 && read < bytes.len(),
        "premise: the response is still open"
    );
    assert_eq!(
        quiet_after, None,
        "one HTTP response streaming for 10 s keeps the relay serving a viewer"
    );

    drop(reader);
    detach();
    traffic.stop();
    replica.close().await.expect("replica closes");
    seeder.close().await.expect("seeder closes");
}

async fn publish_bytes(
    node: &CoreNode,
    id: &str,
    bytes: &[u8],
) -> peartube_native::node::api::Published {
    node.publish(
        PutMeta {
            id: id.to_owned(),
            title: format!("Film {id}"),
            private_entry: None,
            epoch: None,
            store: None,
            expected_size: Some(Some(bytes.len() as u64)),
            extra: serde_json::Map::new(),
        },
        NodeSource::bytes(bytes.to_vec()),
    )
    .await
    .expect("publish film")
}

async fn wait_listed(node: &CoreNode, ids: &[String]) {
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let listed = node
                .search(None, SearchOptions::default())
                .await
                .expect("search");
            if ids
                .iter()
                .all(|id| listed.iter().any(|entry| &entry.id == id))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("follower lists all titles within 120 seconds");
}

async fn local_bytes(
    node: &CoreNode,
    op: &peartube_native::node::api::Announce,
) -> Option<Vec<u8>> {
    let session = node.blob_core(&op.blobs).await.unwrap();
    let mut bytes = Vec::with_capacity(op.size as usize);
    for index in op.blob.block_offset..op.blob.block_offset + op.blob.block_length {
        bytes.extend_from_slice(&session.get_local(index).unwrap()?);
    }
    Some(bytes)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_films_replicate_across_more_than_twenty_four_cores() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (seed_dir, follower_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let seeder = node(seed_dir.path(), &bootstrap, None).await;

    let mut films = Vec::new();
    for i in 1..=25 {
        let bytes = vec![i as u8; 2048 + i];
        let published = publish_bytes(&seeder, &format!("imdb:tt00010{i:02}"), &bytes).await;
        assert_eq!(published.announce.blob.block_offset, 0);
        assert_eq!(published.announce.blob.block_length, 1);
        assert_eq!(published.announce.blob.byte_offset, 0);
        assert_eq!(published.announce.blob.byte_length, bytes.len() as u64);
        assert_eq!(published.announce.size, bytes.len() as u64);
        films.push((published, bytes));
    }
    let keys: std::collections::HashSet<_> = films
        .iter()
        .map(|(published, _)| published.announce.blobs.as_str())
        .collect();
    assert_eq!(keys.len(), 25, "each film has a distinct core");
    let channel = films[0].0.channel.as_str();
    assert!(
        films
            .iter()
            .all(|(published, _)| published.channel == channel)
    );
    assert_eq!(
        local_bytes(&seeder, &films[0].0.announce).await.as_deref(),
        Some(films[0].1.as_slice()),
        "the local reader returns the published bytes"
    );

    let dead_key = "00".repeat(32);
    assert!(
        films
            .iter()
            .all(|(published, _)| dead_key.as_str() < published.announce.blobs.as_str())
    );
    let mut dead = serde_json::to_value(&films[0].0.announce).unwrap();
    dead["id"] = json!("imdb:tt0001099");
    dead["title"] = json!("Listed, held by nobody");
    dead["blobs"] = json!(dead_key);
    dead["size"] = json!(4096);
    dead["blob"] = json!({"blockOffset": 0, "blockLength": 1, "byteOffset": 0, "byteLength": 4096});
    let missing = seeder
        .publish_channel(dead, None)
        .await
        .expect("publish unheld pointer");
    assert_eq!(missing.channel, channel);

    let follower = node(follower_dir.path(), &bootstrap, Some(channel)).await;
    let mut ids: Vec<String> = films
        .iter()
        .map(|(published, _)| published.announce.id.clone())
        .collect();
    ids.push(missing.announce.id);
    wait_listed(&follower, &ids).await;

    let (traffic, detach) = follower.traffic_gate(0.0);
    let replicator = Replicator::new(
        follower.clone(),
        follower_dir.path().to_owned(),
        traffic.clone(),
        ReplicateConfig::new(true, &[], 0.0, 0.0),
        None,
    );
    let started = Instant::now();
    let report = tokio::time::timeout(
        Duration::from_secs(240),
        replicator.replicate(json!({"once": true, "stallMs": 45_000, "minFreeBytes": 0})),
    )
    .await
    .expect("replication pass ends within 240 seconds");
    let elapsed = started.elapsed();
    let expected_bytes: u64 = films.iter().map(|(_, bytes)| bytes.len() as u64).sum();
    assert_eq!(report["totalEntries"].as_u64(), Some(26), "{report}");
    assert_eq!(report["replicatedEntries"].as_u64(), Some(25), "{report}");
    assert_eq!(
        report["replicatedBytes"].as_u64(),
        Some(expected_bytes),
        "{report}"
    );
    assert_eq!(
        report["targetBytes"].as_u64(),
        Some(expected_bytes + 4096),
        "{report}"
    );
    assert_eq!(report["skippedDiskFull"].as_u64(), Some(0), "{report}");
    assert_eq!(report["skippedUnavailable"].as_u64(), Some(1), "{report}");
    assert!(
        elapsed >= Duration::from_millis(45_000),
        "pass took {elapsed:?}: {report}"
    );

    // What the relay shows: `/v1/status` cachedBytes and each listed film's cachedBytes count every
    // copied film, also those whose core the pass evicted past the 24-core cap and opened again.
    // A reopened core once kept the count of its first opening and lost the listener that counts
    // downloads, so a replica's cache total stopped growing while it kept copying.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let cached = follower.status().await.cached_bytes;
        let listed = follower
            .search(None, SearchOptions::default())
            .await
            .expect("search");
        let short: Vec<&str> = films
            .iter()
            .filter(|(published, bytes)| {
                !listed.iter().any(|entry| {
                    entry.id == published.announce.id && entry.cached_bytes == bytes.len() as u64
                })
            })
            .map(|(published, _)| published.announce.id.as_str())
            .collect();
        if cached == expected_bytes && short.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "status counts {cached} cached bytes of {expected_bytes}; films short of their size: {short:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    seeder.close().await.expect("publisher closes");
    for (published, expected) in &films {
        assert_eq!(
            local_bytes(&follower, &published.announce).await.as_deref(),
            Some(expected.as_slice()),
            "local bytes for {}",
            published.announce.id
        );
    }
    eprintln!(
        "replicate-many: {} of {} films copied; {} unavailable; {} bytes verified locally after publisher closed",
        report["replicatedEntries"],
        report["totalEntries"],
        report["skippedUnavailable"],
        expected_bytes
    );
    replicator.close();
    detach();
    traffic.stop();
    follower.close().await.expect("follower closes");
}

#[derive(Default)]
struct TopicEvents {
    events: std::sync::Mutex<Vec<([u8; 32], bool, Instant)>>,
}

impl TopicEvents {
    fn changes(&self, topic: &[u8; 32]) -> Vec<(bool, Instant)> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _, _)| key == topic)
            .map(|(_, joined, at)| (*joined, *at))
            .collect()
    }
}

impl peartube_native::node::network::LanBinding for TopicEvents {
    fn join(&self, topic: [u8; 32]) {
        self.events
            .lock()
            .unwrap()
            .push((topic, true, Instant::now()));
    }

    fn leave(&self, topic: [u8; 32]) {
        self.events
            .lock()
            .unwrap()
            .push((topic, false, Instant::now()));
    }

    fn destroy(&self) -> futures_util::future::BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn host(&self) -> Option<String> {
        None
    }

    fn port(&self) -> Option<u16> {
        None
    }

    fn stats(&self) -> Option<Value> {
        None
    }

    fn dial_direct(&self, _: &str, _: &str, _: u16) {}

    fn on_connection(
        &self,
        _: Arc<dyn Fn(peartube_native::node::network::LanConnection) + Send + Sync>,
    ) -> Box<dyn Fn() + Send + Sync> {
        Box::new(|| {})
    }
}

async fn record_topics(node: &CoreNode) -> Arc<TopicEvents> {
    let events = Arc::new(TopicEvents::default());
    node.net().set_lan(Some(events.clone())).await.unwrap();
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_discovers_a_far_holder_after_the_content_topic_goes_quiet() {
    let udx = libudx::UdxRuntime::new().expect("udx");
    let bootstrap = testnet(&udx).await;
    let (holder_dir, pointer_dir, follower_dir) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let bytes: Vec<u8> = (0..(700 * 1024 + 13u64))
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 7) as u8)
        .collect();

    let holder = node(holder_dir.path(), &bootstrap, None).await;
    let published = publish_bytes(&holder, "imdb:tt0000004", &bytes).await;
    assert_eq!(published.announce.blob.block_offset, 0);
    assert_eq!(published.announce.blob.block_length, 2);
    assert_eq!(published.announce.blob.byte_length, bytes.len() as u64);
    assert_eq!(
        local_bytes(&holder, &published.announce).await.as_deref(),
        Some(bytes.as_slice())
    );
    let key = *holder
        .blob_core(&published.announce.blobs)
        .await
        .unwrap()
        .key();
    let target = hypercore::crypto::discovery_key(&key);
    assert!(holder.net().content_topics().contains(&key));

    let pointer = node(pointer_dir.path(), &bootstrap, None).await;
    let listed = pointer
        .publish_channel(serde_json::to_value(&published.announce).unwrap(), None)
        .await
        .unwrap();
    assert_ne!(listed.channel, published.channel);
    assert_eq!(listed.announce.blobs, published.announce.blobs);

    let follower = node(follower_dir.path(), &bootstrap, Some(&listed.channel)).await;
    let events = record_topics(&follower).await;
    wait_listed(&follower, std::slice::from_ref(&published.announce.id)).await;
    let sources = follower.list_sources().await;
    assert_eq!(follower.status_value().await.tracker, listed.channel);
    assert!(!sources.iter().any(|source| source.key == published.channel));
    assert_eq!(local_bytes(&pointer, &published.announce).await, None);
    assert_eq!(
        pointer
            .blob_core(&published.announce.blobs)
            .await
            .unwrap()
            .count_local(0, 2),
        0
    );
    assert_eq!(
        follower
            .blob_core(&published.announce.blobs)
            .await
            .unwrap()
            .count_local(0, 2),
        0
    );
    assert!(events.changes(&target).is_empty());
    assert!(!follower.net().lookup_topics().contains(&key));
    assert!(!follower.net().content_topics().contains(&key));

    let holder_key = holder.peer_key();
    let pointer_key = pointer.peer_key();
    let follower_key = follower.peer_key();
    let follower_peers = follower.peer_connections();
    assert!(
        follower_peers
            .iter()
            .any(|peer| !peer.destroyed() && peer.remote_public_key() == pointer_key)
    );
    assert!(
        !follower_peers
            .iter()
            .any(|peer| !peer.destroyed() && peer.remote_public_key() == holder_key)
    );
    assert!(
        !pointer
            .peer_connections()
            .iter()
            .any(|peer| !peer.destroyed() && peer.remote_public_key() == holder_key)
    );
    assert!(!holder.peer_connections().iter().any(|peer| {
        let key = peer.remote_public_key();
        !peer.destroyed() && (key == follower_key || key == pointer_key)
    }));

    let (traffic, detach) = follower.traffic_gate(0.0);
    let replicator = Replicator::new(
        follower.clone(),
        follower_dir.path().to_owned(),
        traffic.clone(),
        ReplicateConfig::new(true, &[], 0.0, 0.0),
        None,
    );
    let started = Instant::now();
    let done = tokio::time::timeout(
        Duration::from_secs(240),
        replicator.replicate(json!({"once": true, "stallMs": 120000})),
    )
    .await
    .expect("replication pass timed out");
    assert_eq!(done["totalEntries"], 1, "{done}");
    assert_eq!(done["replicatedEntries"], 1, "{done}");
    assert_eq!(done["replicatedBytes"], bytes.len() as u64, "{done}");
    assert_eq!(done["skippedUnavailable"], 0, "{done}");

    let changes = events.changes(&target);
    assert_eq!(
        changes
            .iter()
            .map(|(joined, _)| *joined)
            .collect::<Vec<_>>(),
        [true, false],
        "{changes:?}"
    );
    assert!(
        changes[0].1.duration_since(started) >= Duration::from_secs(5),
        "{changes:?}"
    );
    assert!(!follower.net().lookup_topics().contains(&key));
    assert!(!follower.net().content_topics().contains(&key));

    holder.close().await.expect("holder closes");
    assert_eq!(local_bytes(&pointer, &published.announce).await, None);
    assert_eq!(
        local_bytes(&follower, &published.announce).await.as_deref(),
        Some(bytes.as_slice())
    );
    eprintln!(
        "replicate-far: lookup after {} ms; 1 join, 1 leave; {} bytes verified locally after holder closed",
        changes[0].1.duration_since(started).as_millis(),
        bytes.len()
    );
    detach();
    traffic.stop();
    follower.close().await.expect("follower closes");
    pointer.close().await.expect("pointer closes");
}
