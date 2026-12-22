# Discover late-range probe: port notes for app PR #992

App PR #992 (`e5983fe7c`, on app main `7fcb9b082`) is ported ahead of `JS_REF`, which does not move here. `JS_REF` stays at `f323f9857`; the PR manager's train moves it once. `git diff f323f9857 e5983fe7c -- src bin worklet/worker.js` changes only `src/discover-formats.js`, `src/discover-platforms.js` and `src/virtual-webm.js`.

googlevideo refuses (HTTP 403) every range past about one minute of media in a player reply minted for a flagged visitor. The app now checks each playback mint and mints again with fresh visitors, and a virtual WebM track stops refreshing its URLs for every retry of a range that the fresh URL also refuses.

## Ported

| JS | Rust | Notes |
| --- | --- | --- |
| `lateRangeRefused` | `discover_platforms::late_range_refused`, `late_probe_target` | 1 KiB at `min(size − 1024, size × min(90 s, duration) / duration)` of the first sized audio format, else the first sized format; `range=` query through `virtual_webm::build_range_request_target`; user agent of the ladder client; 5 s, at most 64 KiB. Only a 403 counts as refused. |
| loop in `fetchYoutubeInnerTubePlayer` | `fetch_youtube_innertube_player_accepting` | Playback mints only (`prefer_seekable`). On refusal the cached visitor of the base is dropped, then up to 3 fresh visitors. The visitor is stored, and the reply cached, only when the last reply is not refused. The last successful reply is returned either way. |
| `refreshAt` / `served` in `createVirtualWebmSession`, `fetchRangeBytes(refresh(position))` | `UpstreamState::claim_refresh` / `served` | One set of refused positions per track. Claimed at every refresh site (range fetch, cold video cluster fetch, video slice); cleared by bytes read for a video cluster or written for a slice, and by a successful audio cluster read. |

## Deliberate differences

| JS | Rust | Why |
| --- | --- | --- |
| Video positions clear when `pipeVideoSlice` writes bytes to the client. | Video clusters at most `VIDEO_CLUSTER_SEG_CAP` go through the native cluster cache; their positions clear as the cluster's bytes arrive from upstream (cold fetch, including the tail that a background task reads after the client's part is sent) or when a cached-path read succeeds. | Native serves small video clusters through `VideoClusterCache`, which the app does not have. |
| The probe sends `data._ytUserAgent` as it is. | The probe sends `YT_ANDROID_UA` when the reply has no `_ytUserAgent`. | The ladder sets the field on every reply that it returns, so the fallback is not reached. `discover_video` reads the field the same way. |

## Not ported

- No fixture generator in `fixtures/gen` and no harness in `tests/js` drives a Discover watch or a virtual WebM session, so no reference and no ignored test runs the app over this behaviour.

## Tests

The probe goes only to a `*.googlevideo.com` `/videoplayback` URL. In a test build, `late_probe_url` sends `https://p<port>.googlevideo.com/...` to the local server on `<port>`; the shipped build sends the URL unchanged. The fake (`discover_platforms::fake_youtube`) signs its URLs that way. No other test mints a reply with a sized googlevideo format, so no other test sends a probe.

## Evidence

- 2026-12-21: Rust tests mirror `test/discover-youtube-late-probe.test.js` and `test/virtual-webm-refresh-once.test.js`: `discover_platforms::tests::a_playback_mint_cut_after_one_minute_mints_again_with_a_fresh_visitor_and_keeps_it`, `…a_visitor_still_cut_after_three_fresh_visitors_is_neither_kept_nor_cached`, `discover_video::tests::youtube_audio_only_and_mp4_watches_mint_again_when_cut_after_one_minute`, `virtual_webm::tests::a_range_the_fresh_url_also_refuses_refreshes_once_per_track_not_per_retry`, `…a_position_served_after_a_refusal_refreshes_again_when_its_url_expires_there_later`.
- 2026-12-21, Linux build host (rustc 1.100.1), at head: the five tests pass; `cargo fmt --check -p peartube-native` and `cargo clippy -p peartube-native --all-targets -- -D warnings` are clean; the module tests pass (`discover_platforms` 11, `virtual_webm` 18, `discover_video` 20).
- 2026-12-21, main's production code of `discover_platforms.rs` and `virtual_webm.rs` under the same test sections: four of the five fail by assertion. The mint and the audio-only watch keep `…itag=251&vis=VIS_1`. The still-cut mint sends `["VIS_1"]`, not `["VIS_1", "VIS_2", "VIS_3", "VIS_4"]`. Ten refused reads refresh 15 times, not 2. `a_position_served_after_a_refusal_refreshes_again…` passes there, because main refreshes on every refusal.
- 2026-12-21, mutation of head: with `served` clearing nothing, `a_position_served_after_a_refusal_refreshes_again…` fails (the second read answers `None`). With a refused reply stored and cached, `a_visitor_still_cut_after_three_fresh_visitors…` fails (`None`, not `Some("VIS_5")`). The other three pass.
- 2026-12-22: rebased onto native main `b2b107f11`. The source change has the same patch id as before the rebase; `JS_REF` stays at `f323f9857`.
- 2026-12-22: a cluster tail read clears its position. After the client's part of a cold video cluster is sent, a background task reads the rest of the cluster. A 403 on that read claimed its position and refreshed the URLs, but the bytes that it read did not clear the claim. When the URL expired there again, the tail read got no refresh and the cluster failed with the 403. The new test is `virtual_webm::tests::a_position_served_by_a_cluster_tail_read_refreshes_again_when_its_url_expires`. It and `…a_position_served_after_a_refusal_refreshes_again…` end with the refuse-again phase of the app test: when the fresh URL refuses the expired position too, three reads refresh once.
- 2026-12-22, Linux build host (rustc 1.100.1), at head: the three `virtual_webm` refresh tests pass; the 49 tests that match `virtual_webm`, `discover_platforms` or `discover_video` pass; `cargo fmt --check -p peartube-native` and `cargo clippy -p peartube-native --all-targets -- -D warnings` are clean.
- 2026-12-22, main's production code under the same test sections: the three fail by assertion. Ten refused reads refresh 15 times, not 2. The refuse-again phase refreshes 4 times, not 3. The cluster-tail test refreshes 5 times, not 3.
- 2026-12-22, mutations of head: with `served` clearing nothing, the two served-position tests fail (a read answers `None`). Without the `served` call of the tail read, only the cluster-tail test fails (`None`).
