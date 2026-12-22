//! Google Cast (Chromecast) discovery, device-aware playback manager, and embedded CAF v3 receiver.
//!
//! Combines:
//! - Pure UDP mDNS (`_googlecast._tcp.local.`) + SSDP (`urn:dial-multiscreen-org:service:dial:1`)
//!   LAN discovery without external daemon dependencies.
//! - Device capability profiling ([`super::device_profile`]) and strict fail-closed stream
//!   selection ([`super::source_resolver`]) BEFORE opening TLS or sending `LOAD`.
//! - CastV2 session control ([`super::castv2`]) supporting DashCast (`84912283`) + embedded CAF v3
//!   receiver page and Default Media Receiver (`CC1AD845`).

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use simple_dns::rdata::RData;
use simple_dns::{CLASS, Name, Packet, PacketFlag, Question, TYPE};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::{mpsc, watch};
use url::Url;

use crate::external::http_client::open_upstream_stream;

use super::castv2::{
    APP_DASHCAST, APP_DEFAULT_MEDIA_RECEIVER, CastV2Client, DEFAULT_CAST_PORT, NS_MEDIA, NS_PROBE,
};
use super::device_profile::{DeviceProfile, profile_for_device};
use super::pairing::{random_hex, safe_equal};
use super::source_resolver::{
    FormatCandidate, FormatSummary, ResolvedRendition, candidate_from_direct_url,
    candidates_from_value, normalize_container, resolve_for_profile,
};
use super::stream_relay::{is_http_stream_url, is_loopback_host, url_is_loopback};

pub const GOOGLECAST_SERVICE_DOMAIN: &str = "_googlecast._tcp.local.";
const MDNS_GROUP: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 251);
const MDNS_PORT: u16 = 5353;
const SSDP_GROUP: Ipv4Addr = Ipv4Addr::new(239, 255, 255, 250);
const SSDP_PORT: u16 = 1900;
const DEFAULT_DISCOVER_TIMEOUT_MS: u64 = 2_500;
const MAX_DISCOVER_TIMEOUT_MS: u64 = 10_000;

/// Embedded CAF v3 Web Receiver HTML served at `GET /v1/chromecast/receiver`.
pub const RECEIVER_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="icon" href="data:,">
<title>PearTube Cast Receiver</title>
<style>
  html, body {
    margin: 0;
    width: 100%;
    height: 100%;
    overflow: hidden;
    background: #000;
    color: #e6e8ec;
    font: 16px/1.4 system-ui, -apple-system, sans-serif;
  }
  #player {
    position: fixed;
    inset: 0;
    width: 100vw;
    height: 100vh;
    background: #000;
    object-fit: contain;
  }
  #hud {
    position: fixed;
    left: 24px;
    bottom: 24px;
    max-width: calc(100vw - 48px);
    padding: 12px 16px;
    border-radius: 8px;
    background: rgba(12, 16, 22, 0.78);
    border: 1px solid rgba(255, 255, 255, 0.12);
    font: 13px/1.45 ui-monospace, SFMono-Regular, Menlo, monospace;
    white-space: pre-wrap;
    pointer-events: none;
  }
</style>
<!-- Only external URL loaded by this page: Google Cast Application Framework (CAF) v3 Web Receiver SDK. -->
<script src="https://www.gstatic.com/cast/sdk/libs/caf_receiver/v3/cast_receiver_framework.js"></script>
</head>
<body>
<video id="player" class="castMediaElement" playsinline></video>
<div id="hud">PearTube Cast Receiver: initializing</div>
<script src="/v1/chromecast/receiver.js"></script>
</body>
</html>
"#;

/// Embedded Chrome-90-compatible CAF v3 Web Receiver script served at `GET /v1/chromecast/receiver.js`.
pub const RECEIVER_JS: &str = r#"'use strict'
// PearTube Cast Web Receiver (CAF v3).
//
// Self-contained receiver page using native HTML5 video through CAF PlayerManager.
// External URLs loaded by this page:
//   - https://www.gstatic.com/cast/sdk/libs/caf_receiver/v3/cast_receiver_framework.js
//     (skipPlayersLoad=true disables automatic loading of Shaka Player and MPL.)
//
// Namespaces:
//   - urn:x-cast:com.google.cast.media  (standard CAF v3 media session)
//   - urn:x-cast:com.peartube.probe     (custom launch, capability report, playback stats)
//
// Kept Chrome-90-compatible (CrKey/1.56) so legacy Cast OS dongles parse and run it cleanly.
;(function () {
  var PROBE_NS = 'urn:x-cast:com.peartube.probe'
  var CAF_SDK_URL = 'https://www.gstatic.com/cast/sdk/libs/caf_receiver/v3/cast_receiver_framework.js'
  var DEFAULT_STATS_INTERVAL_MS = 1000

  var video = document.getElementById('player')
  var hud = document.getElementById('hud')
  var bootAt = performance.now()
  var elapsedMs = function () { return Math.round(performance.now() - bootAt) }

  var state = {
    ready: false,
    appData: null,
    mediaSessionId: null,
    playerState: 'IDLE',
    srcPath: null,
    title: null,
    waits: 0,
    stalls: 0,
    rateBase: null,
    errors: [],
    senders: [],
    statsIntervalMs: DEFAULT_STATS_INTERVAL_MS,
    statsTimer: null,
    hudTimer: null,
    notes: []
  }

  var capabilities = null
  var capabilitiesReady = null
  var ctx = null
  var playerManager = null

  function errText (err) {
    if (!err) return 'unknown error'
    if (typeof err === 'string') return err
    return String(err.message || err.reason || err)
  }

  function recordError (msg) {
    state.errors.push(String(msg))
    if (state.errors.length > 8) state.errors.shift()
  }

  function note (line) {
    state.notes.push((elapsedMs() / 1000).toFixed(1) + 's ' + line)
    if (state.notes.length > 5) state.notes.shift()
    renderHud()
  }

  function sanitizePath (rawUrl) {
    try {
      var u = new URL(rawUrl)
      return u.pathname
    } catch (_) {
      return null
    }
  }

  function validateMediaUrl (rawUrl) {
    if (typeof rawUrl !== 'string' || !rawUrl.trim()) return null
    try {
      var u = new URL(rawUrl.trim())
      if (u.protocol !== 'http:' && u.protocol !== 'https:') return null
      return u.href
    } catch (_) {
      return null
    }
  }

  function inferContentType (rawUrl, explicit) {
    if (typeof explicit === 'string' && explicit.trim()) return explicit.trim()
    var path = (sanitizePath(rawUrl) || '').toLowerCase()
    if (path.endsWith('.webm')) return 'video/webm'
    if (path.endsWith('.ts') || path.endsWith('.m2ts')) return 'video/mp2t'
    if (path.endsWith('.mkv')) return 'video/x-matroska'
    if (path.endsWith('.mp3')) return 'audio/mpeg'
    if (path.endsWith('.ogg')) return 'audio/ogg'
    if (path.endsWith('.wav')) return 'audio/wav'
    return 'video/mp4'
  }

  function renderHud () {
    if (!hud) return
    var cur = Number.isFinite(video.currentTime) ? video.currentTime.toFixed(1) : '0.0'
    var dur = Number.isFinite(video.duration) ? video.duration.toFixed(1) : '?'
    var q = video.getVideoPlaybackQuality ? video.getVideoPlaybackQuality() : null
    var decoded = q ? q.totalVideoFrames : 0
    var dropped = q ? q.droppedVideoFrames : 0
    var head = 'PearTube Cast Receiver  ready=' + state.ready +
      '  state=' + state.playerState +
      '  session=' + (state.mediaSessionId !== null ? state.mediaSessionId : '-') + '\n' +
      'media ' + cur + 's / ' + dur + 's  ' +
      video.videoWidth + 'x' + video.videoHeight +
      '  frames=' + decoded + ' dropped=' + dropped +
      '  rs=' + video.readyState
    hud.textContent = head + (state.notes.length ? '\n' + state.notes.join('\n') : '')
  }

  function probeCapabilities () {
    if (capabilitiesReady) return capabilitiesReady
    capabilitiesReady = (async function () {
      var MS = window.MediaSource || window.ManagedMediaSource
      var probeVideo = document.createElement('video')

      var CODEC_TYPES = [
        'video/mp4; codecs="avc1.42E01E"',
        'video/mp4; codecs="avc1.4D401F"',
        'video/mp4; codecs="avc1.640028"',
        'video/mp4; codecs="avc1.640029"',
        'video/mp4; codecs="avc1.64002a"',
        'video/mp4; codecs="avc1.640033"; width=3840; height=2160; framerate=30',
        'video/mp4; codecs="hvc1.1.6.L150.90"',
        'video/mp4; codecs="av01.0.08M.08"',
        'video/webm; codecs="vp8"',
        'video/webm; codecs="vp9"',
        'audio/mp4; codecs="mp4a.40.2"',
        'audio/mp4; codecs="ac-3"',
        'audio/mp4; codecs="ec-3"',
        'audio/webm; codecs="opus"',
        'audio/mp4; codecs="flac"',
        'video/mp2t; codecs="avc1.640028,mp4a.40.2"',
        'video/x-matroska; codecs="avc1.640028"'
      ]

      var mediaTable = {}
      for (var i = 0; i < CODEC_TYPES.length; i++) {
        var mime = CODEC_TYPES[i]
        mediaTable[mime] = {
          mse: MS ? Boolean(MS.isTypeSupported(mime)) : false,
          canPlay: probeVideo.canPlayType(mime)
        }
      }

      var emptyWasm = new Uint8Array([0, 97, 115, 109, 1, 0, 0, 0])
      var simdWasm = new Uint8Array([0, 97, 115, 109, 1, 0, 0, 0, 1, 5, 1, 96, 0, 1, 123, 3, 2, 1, 0, 10, 10, 1, 8, 0, 65, 0, 253, 15, 253, 98, 11])
      var invalidWasm = new Uint8Array([0, 97, 115, 109, 1, 0, 0, 0, 1, 4, 1, 96, 0, 0, 3, 2, 1, 0, 10, 6, 1, 4, 0, 65, 0, 11])
      var refTypesWasm = new Uint8Array([0, 97, 115, 109, 1, 0, 0, 0, 4, 4, 1, 111, 0, 0])

      var wasm = { webAssembly: typeof WebAssembly === 'object' }
      if (wasm.webAssembly) {
        wasm.baselineValidate = WebAssembly.validate(emptyWasm)
        wasm.simdValidate = WebAssembly.validate(simdWasm)
        wasm.negativeControlValidate = WebAssembly.validate(invalidWasm)
        wasm.referenceTypesValidate = WebAssembly.validate(refTypesWasm)
        wasm.simdCompileOk = false
        try {
          await WebAssembly.compile(simdWasm)
          wasm.simdCompileOk = true
        } catch (err) {
          wasm.simdCompileError = errText(err)
        }
        wasm.wasmPlayerEligible = Boolean(wasm.simdCompileOk && wasm.referenceTypesValidate)
      }

      var castPlatform = { present: Boolean(window.cast && window.cast.__platform__) }
      if (castPlatform.present && typeof window.cast.__platform__.canDisplayType === 'function') {
        var displayTypes = [
          'video/mp4; codecs="avc1.640028"; width=1920; height=1080; framerate=30',
          'video/mp4; codecs="avc1.640029"; width=1920; height=1080; framerate=30',
          'video/mp4; codecs="avc1.64002a"; width=1920; height=1080; framerate=60',
          'video/mp4; codecs="hvc1.1.6.L150.90"',
          'video/webm; codecs="vp8"',
          'video/webm; codecs="vp9"'
        ]
        castPlatform.canDisplayType = {}
        for (var j = 0; j < displayTypes.length; j++) {
          var dt = displayTypes[j]
          try {
            castPlatform.canDisplayType[dt] = Boolean(window.cast.__platform__.canDisplayType(dt))
          } catch (err) {
            castPlatform.canDisplayType[dt] = errText(err)
          }
        }
      }

      var fw = window.cast && window.cast.framework
      capabilities = {
        ua: navigator.userAgent,
        isSecureContext: Boolean(window.isSecureContext),
        crossOriginIsolated: Boolean(window.crossOriginIsolated),
        screen: {
          width: screen.width,
          height: screen.height,
          dpr: window.devicePixelRatio || 1,
          innerWidth: window.innerWidth,
          innerHeight: window.innerHeight
        },
        hardwareConcurrency: navigator.hardwareConcurrency || null,
        deviceMemory: navigator.deviceMemory || null,
        wasm: wasm,
        media: {
          mediaSource: Boolean(window.MediaSource),
          managedMediaSource: Boolean(window.ManagedMediaSource),
          table: mediaTable
        },
        webCodecs: {
          videoDecoder: typeof VideoDecoder === 'function',
          audioDecoder: typeof AudioDecoder === 'function'
        },
        castPlatform: castPlatform,
        playerEngine: 'native-caf-video',
        sdkVersion: (fw && fw.VERSION) || null,
        externalUrls: [CAF_SDK_URL]
      }
      return capabilities
    })()
    return capabilitiesReady
  }

  function resetSessionTelemetry (srcPath, title) {
    state.mediaSessionId = null
    state.srcPath = srcPath || null
    state.title = title || null
    state.waits = 0
    state.stalls = 0
    state.rateBase = null
    state.errors = []
  }

  function collectStats () {
    var quality = video.getVideoPlaybackQuality ? video.getVideoPlaybackQuality() : null
    var b = video.buffered
    var cur = Number.isFinite(video.currentTime) ? video.currentTime : 0
    var dur = Number.isFinite(video.duration) ? video.duration : null
    var bufferAhead = (b && b.length > 0) ? +(b.end(b.length - 1) - cur).toFixed(2) : 0

    if (!state.rateBase && cur > 1.5 && !video.paused && video.readyState >= 3) {
      state.rateBase = { wallMs: performance.now(), mediaSec: cur }
    }
    var measuredRate = null
    if (state.rateBase && performance.now() - state.rateBase.wallMs >= 1500) {
      measuredRate = +(((cur - state.rateBase.mediaSec) / ((performance.now() - state.rateBase.wallMs) / 1000)).toFixed(2))
    }

    var cafState = playerManager && typeof playerManager.getPlayerState === 'function'
      ? playerManager.getPlayerState()
      : state.playerState
    var cafStats = null
    if (playerManager && typeof playerManager.getStats === 'function') {
      try { cafStats = playerManager.getStats() } catch (_) {}
    }

    return {
      ms: elapsedMs(),
      ready: state.ready,
      appId: state.appData ? state.appData.id : null,
      mediaSessionId: state.mediaSessionId,
      playerState: cafState || state.playerState,
      currentTime: +cur.toFixed(3),
      duration: dur !== null ? +dur.toFixed(3) : null,
      paused: Boolean(video.paused),
      muted: Boolean(video.muted),
      ended: Boolean(video.ended),
      readyState: video.readyState,
      width: video.videoWidth || 0,
      height: video.videoHeight || 0,
      decodedFrames: quality ? quality.totalVideoFrames : null,
      droppedFrames: quality ? quality.droppedVideoFrames : null,
      audioBytes: typeof video.webkitAudioDecodedByteCount === 'number' ? video.webkitAudioDecodedByteCount : null,
      videoBytes: typeof video.webkitVideoDecodedByteCount === 'number' ? video.webkitVideoDecodedByteCount : null,
      bufferAhead: bufferAhead,
      waits: state.waits,
      stalls: state.stalls,
      playbackRate: video.playbackRate,
      measuredRate: measuredRate,
      cafStats: cafStats,
      srcPath: state.srcPath,
      title: state.title,
      errors: state.errors.slice(-5)
    }
  }

  function sendProbe (senderId, payload) {
    if (!ctx || !state.ready) return
    try {
      ctx.sendCustomMessage(PROBE_NS, senderId || undefined, payload)
    } catch (err) {
      recordError('sendCustomMessage: ' + errText(err))
    }
  }

  function broadcastProbe (payload) {
    if (!ctx || !state.ready) return
    if (state.senders.length > 0) {
      for (var i = 0; i < state.senders.length; i++) {
        sendProbe(state.senders[i], payload)
      }
      return
    }
    sendProbe(undefined, payload)
  }

  function startStatsTimer (intervalMs) {
    var ms = Number(intervalMs)
    if (Number.isFinite(ms) && ms >= 250 && ms <= 10000) {
      state.statsIntervalMs = Math.round(ms)
    }
    if (state.statsTimer) clearInterval(state.statsTimer)
    state.statsTimer = setInterval(function () {
      renderHud()
      if (!state.ready) return
      if (state.mediaSessionId !== null || video.currentTime > 0 || !video.paused) {
        broadcastProbe({ type: 'stats', trigger: 'interval', stats: collectStats() })
      }
    }, state.statsIntervalMs)
  }

  function stopStatsTimer () {
    if (state.statsTimer) {
      clearInterval(state.statsTimer)
      state.statsTimer = null
    }
  }

  function loadMediaViaCaf (opts) {
    var fw = window.cast && window.cast.framework
    var mediaUrl = validateMediaUrl(opts.url)
    if (!mediaUrl) {
      return { ok: false, error: 'invalid or missing media URL (http/https required)' }
    }
    var contentType = inferContentType(mediaUrl, opts.contentType)
    var title = typeof opts.title === 'string' && opts.title.trim() ? opts.title.trim() : 'PearTube Stream'
    var autoplay = opts.autoplay !== false
    var currentTime = Number.isFinite(Number(opts.currentTime)) && Number(opts.currentTime) >= 0 ? Number(opts.currentTime) : 0

    var mediaInfo = new fw.messages.MediaInformation()
    mediaInfo.contentId = mediaUrl
    mediaInfo.contentUrl = mediaUrl
    mediaInfo.contentType = contentType
    mediaInfo.streamType = fw.messages.StreamType.BUFFERED
    var metadata = new fw.messages.GenericMediaMetadata()
    metadata.title = title
    mediaInfo.metadata = metadata

    var loadRequest = new fw.messages.LoadRequestData()
    loadRequest.media = mediaInfo
    loadRequest.autoplay = autoplay
    loadRequest.currentTime = currentTime

    resetSessionTelemetry(sanitizePath(mediaUrl), title)
    if (opts.statsIntervalMs) startStatsTimer(opts.statsIntervalMs)
    else if (!state.statsTimer) startStatsTimer(DEFAULT_STATS_INTERVAL_MS)

    note('CAF load ' + (state.srcPath || contentType))
    try {
      var res = playerManager.load(loadRequest)
      Promise.resolve(res).catch(function (err) {
        var msg = errText(err)
        recordError('load: ' + msg)
        note('load failed: ' + msg)
        broadcastProbe({ type: 'error', stage: 'load', message: msg, stats: collectStats() })
      })
    } catch (err) {
      var msg = errText(err)
      recordError('load: ' + msg)
      note('load failed: ' + msg)
      return { ok: false, error: msg }
    }
    return { ok: true, srcPath: state.srcPath, contentType: contentType, title: title }
  }

  video.addEventListener('waiting', function () { state.waits++; note('waiting') })
  video.addEventListener('stalled', function () { state.stalls++; note('stalled') })
  video.addEventListener('loadedmetadata', function () {
    note('meta ' + video.videoWidth + 'x' + video.videoHeight + ' ' +
      (Number.isFinite(video.duration) ? video.duration.toFixed(1) + 's' : '?'))
  })
  video.addEventListener('playing', function () {
    note('video playing')
    renderHud()
  })
  video.addEventListener('error', function () {
    var e = video.error
    var msg = e ? ('media code ' + e.code + (e.message ? ' ' + e.message : '')) : 'unknown media error'
    recordError(msg)
    note('error: ' + msg)
    broadcastProbe({ type: 'error', stage: 'video', message: msg, stats: collectStats() })
  })

  window.addEventListener('error', function (ev) {
    recordError(ev.message || 'window error')
    broadcastProbe({ type: 'error', stage: 'window', message: ev.message || 'window error' })
  })
  window.addEventListener('unhandledrejection', function (ev) {
    var msg = errText(ev.reason)
    recordError(msg)
    broadcastProbe({ type: 'error', stage: 'rejection', message: msg })
  })

  async function initReceiver () {
    await probeCapabilities()

    var fw = window.cast && window.cast.framework
    if (!fw || !fw.CastReceiverContext) {
      var msg = 'CAF v3 SDK did not load from ' + CAF_SDK_URL
      recordError(msg)
      note(msg)
      return
    }

    ctx = fw.CastReceiverContext.getInstance()
    playerManager = ctx.getPlayerManager()
    if (typeof playerManager.setMediaElement === 'function') {
      playerManager.setMediaElement(video)
    }

    playerManager.setMessageInterceptor(fw.messages.MessageType.LOAD, function (loadRequestData) {
      var media = loadRequestData && loadRequestData.media
      var rawUrl = media && (media.contentUrl || media.contentId)
      var validUrl = validateMediaUrl(rawUrl)
      if (!validUrl) {
        var err = new fw.messages.ErrorData(fw.messages.ErrorType.LOAD_FAILED)
        err.reason = fw.messages.ErrorReason.INVALID_REQUEST
        recordError('LOAD rejected: invalid media URL')
        note('LOAD rejected: invalid URL')
        return err
      }
      media.contentUrl = validUrl
      media.contentId = media.contentId || validUrl
      media.contentType = inferContentType(validUrl, media.contentType)
      if (!media.streamType) media.streamType = fw.messages.StreamType.BUFFERED
      if (loadRequestData.autoplay === undefined) loadRequestData.autoplay = true

      var title = (media.metadata && media.metadata.title) || 'PearTube Stream'
      resetSessionTelemetry(sanitizePath(validUrl), title)
      var custom = loadRequestData.customData || media.customData
      if (custom && custom.statsIntervalMs) startStatsTimer(custom.statsIntervalMs)
      else if (!state.statsTimer) startStatsTimer(DEFAULT_STATS_INTERVAL_MS)

      note('LOAD interceptor ' + (state.srcPath || media.contentType))
      return loadRequestData
    })

    playerManager.setMessageInterceptor(fw.messages.MessageType.MEDIA_STATUS, function (mediaStatus) {
      if (mediaStatus) {
        if (typeof mediaStatus.mediaSessionId === 'number') {
          state.mediaSessionId = mediaStatus.mediaSessionId
        }
        if (mediaStatus.playerState) {
          state.playerState = mediaStatus.playerState
        }
      }
      return mediaStatus
    })

    var evTypes = fw.events.EventType
    playerManager.addEventListener(evTypes.MEDIA_STATUS, function (ev) {
      if (ev && ev.mediaStatus) {
        if (typeof ev.mediaStatus.mediaSessionId === 'number') {
          state.mediaSessionId = ev.mediaStatus.mediaSessionId
        }
        if (ev.mediaStatus.playerState) {
          state.playerState = ev.mediaStatus.playerState
        }
      }
      renderHud()
      broadcastProbe({ type: 'stats', trigger: 'MEDIA_STATUS', stats: collectStats() })
    })

    var lifecycleEvents = [
      evTypes.PLAYER_LOAD_COMPLETE,
      evTypes.PLAYING,
      evTypes.PAUSE,
      evTypes.BUFFERING,
      evTypes.MEDIA_FINISHED
    ]
    for (var k = 0; k < lifecycleEvents.length; k++) {
      (function (evName) {
        if (!evName) return
        playerManager.addEventListener(evName, function () {
          state.playerState = playerManager.getPlayerState() || state.playerState
          note('CAF ' + evName)
          broadcastProbe({ type: 'stats', trigger: evName, stats: collectStats() })
        })
      })(lifecycleEvents[k])
    }

    playerManager.addEventListener(evTypes.ERROR, function (ev) {
      var detail = ev && (ev.detailedErrorCode || ev.reason || ev.error)
      var msg = 'CAF player error: ' + errText(detail)
      recordError(msg)
      note(msg)
      broadcastProbe({
        type: 'error',
        stage: 'caf-player',
        detailedErrorCode: ev && ev.detailedErrorCode ? ev.detailedErrorCode : null,
        reason: ev && ev.reason ? ev.reason : null,
        message: msg,
        stats: collectStats()
      })
    })

    var sysEv = fw.system.EventType
    ctx.addEventListener(sysEv.READY, function (ev) {
      state.ready = true
      var d = (ev && ev.data) || {}
      state.appData = {
        id: d.id || null,
        name: d.name || null,
        sessionId: d.sessionId || null
      }
      note('CAF READY app=' + (state.appData.id || 'unknown'))
      broadcastProbe({
        type: 'ready',
        appData: state.appData,
        capabilities: capabilities,
        stats: collectStats()
      })
    })

    ctx.addEventListener(sysEv.SENDER_CONNECTED, function (ev) {
      var sid = ev && ev.senderId
      if (sid && state.senders.indexOf(sid) === -1) state.senders.push(sid)
      note('sender connected ' + (sid || '?'))
      sendProbe(sid, {
        type: 'capabilities',
        ready: state.ready,
        appData: state.appData,
        capabilities: capabilities,
        stats: collectStats()
      })
    })

    ctx.addEventListener(sysEv.SENDER_DISCONNECTED, function (ev) {
      var sid = ev && ev.senderId
      state.senders = state.senders.filter(function (s) { return s !== sid })
      note('sender disconnected ' + (sid || '?'))
    })

    ctx.addEventListener(sysEv.SHUTDOWN, function () {
      stopStatsTimer()
      if (state.hudTimer) clearInterval(state.hudTimer)
      note('CAF SHUTDOWN')
    })

    ctx.addCustomMessageListener(PROBE_NS, function (ev) {
      var senderId = ev && ev.senderId
      if (senderId && state.senders.indexOf(senderId) === -1) state.senders.push(senderId)

      var msg = ev && ev.data
      if (typeof msg === 'string') {
        try { msg = JSON.parse(msg) } catch (_) { msg = { type: 'raw', value: msg } }
      }
      if (!msg || typeof msg !== 'object') {
        sendProbe(senderId, { type: 'error', message: 'invalid custom message payload' })
        return
      }

      var reqId = msg.requestId !== undefined ? msg.requestId : null
      switch (msg.type) {
        case 'ping':
          sendProbe(senderId, { type: 'pong', requestId: reqId, ms: elapsedMs(), got: msg })
          break

        case 'capabilities':
          probeCapabilities().then(function (caps) {
            sendProbe(senderId, {
              type: 'capabilities',
              requestId: reqId,
              ready: state.ready,
              appData: state.appData,
              capabilities: caps
            })
          })
          break

        case 'stats':
          sendProbe(senderId, { type: 'stats', requestId: reqId, trigger: 'request', stats: collectStats() })
          break

        case 'launch':
        case 'load': {
          var mediaUrl = msg.url || msg.src || msg.mediaUrl || msg.contentUrl
          var res = loadMediaViaCaf({
            url: mediaUrl,
            contentType: msg.contentType,
            title: msg.title,
            autoplay: msg.autoplay,
            currentTime: msg.currentTime,
            statsIntervalMs: msg.statsIntervalMs
          })
          if (res.ok) {
            sendProbe(senderId, {
              type: 'launch-ack',
              ok: true,
              requestId: reqId,
              srcPath: res.srcPath,
              contentType: res.contentType,
              title: res.title
            })
          } else {
            sendProbe(senderId, {
              type: 'launch-ack',
              ok: false,
              requestId: reqId,
              error: res.error
            })
          }
          break
        }

        case 'pause':
          playerManager.pause()
          sendProbe(senderId, { type: 'ack', action: 'pause', requestId: reqId })
          break

        case 'play':
          playerManager.play()
          sendProbe(senderId, { type: 'ack', action: 'play', requestId: reqId })
          break

        case 'seek':
          if (Number.isFinite(Number(msg.currentTime))) {
            playerManager.seek(Number(msg.currentTime))
            sendProbe(senderId, { type: 'ack', action: 'seek', currentTime: Number(msg.currentTime), requestId: reqId })
          } else {
            sendProbe(senderId, { type: 'error', requestId: reqId, message: 'seek requires numeric currentTime' })
          }
          break

        case 'stop':
          playerManager.stop()
          stopStatsTimer()
          sendProbe(senderId, { type: 'ack', action: 'stop', requestId: reqId })
          break

        default:
          sendProbe(senderId, { type: 'error', requestId: reqId, message: 'unknown message type: ' + String(msg.type) })
          break
      }
    })

    var opts = new fw.CastReceiverOptions()
    opts.disableIdleTimeout = true
    opts.skipPlayersLoad = true
    opts.customNamespaces = {}
    opts.customNamespaces[PROBE_NS] = fw.system.MessageType.JSON

    note('starting CAF v3')
    ctx.start(opts)
    state.hudTimer = setInterval(renderHud, 1000)
  }

  initReceiver()
})()
"#;

/// A discovered or configured Google Cast (Chromecast) target device on the LAN.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChromecastDevice {
    pub id: String,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub model: String,
    pub profile: DeviceProfile,
    pub online: bool,
}

/// Failure from [`ChromecastManager::play`].
#[derive(Debug, Clone)]
pub enum ChromecastPlayError {
    /// Fail-closed incompatibility error (HTTP 422); zero `LOAD` sent.
    Incompatible {
        error: String,
        formats: Vec<FormatSummary>,
        profile: Box<DeviceProfile>,
    },
    /// Transport, validation, or device lookup error.
    Other { status: u16, message: String },
}

impl ChromecastPlayError {
    pub fn other(status: u16, message: impl Into<String>) -> Self {
        Self::Other {
            status,
            message: message.into(),
        }
    }

    pub fn status(&self) -> u16 {
        match self {
            Self::Incompatible { .. } => 422,
            Self::Other { status, .. } => *status,
        }
    }

    pub fn to_json_body(&self) -> Value {
        match self {
            Self::Incompatible {
                error,
                formats,
                profile,
            } => json!({
                "error": error,
                "formats": formats,
                "profile": profile,
            }),
            Self::Other { message, .. } => json!({ "error": message }),
        }
    }
}

// ---------------------------------------------------------------------------
// Pure UDP mDNS (_googlecast._tcp.local.) + SSDP Discovery
// ---------------------------------------------------------------------------

/// Build a standard mDNS PTR query packet for `_googlecast._tcp.local.`.
pub fn build_mdns_googlecast_query() -> Vec<u8> {
    let mut packet = Packet::new_query(0);
    packet.questions.push(Question::new(
        Name::new_unchecked(GOOGLECAST_SERVICE_DOMAIN),
        TYPE::PTR.into(),
        CLASS::IN.into(),
        true,
    ));
    packet
        .build_bytes_vec()
        .expect("constant _googlecast._tcp.local. mDNS query")
}

/// Parse an mDNS response packet for `_googlecast._tcp.local.` service records.
pub fn parse_mdns_googlecast_packet(
    bytes: &[u8],
    fallback_ip: Option<IpAddr>,
) -> Vec<ChromecastDevice> {
    if bytes.len() < 12 || (bytes[2] & 0x80) == 0 {
        return Vec::new();
    }
    let Ok(packet) = Packet::parse(bytes) else {
        return Vec::new();
    };
    if !packet.has_flags(PacketFlag::RESPONSE) {
        return Vec::new();
    }
    let records = || packet.answers.iter().chain(&packet.additional_records);
    let domain = Name::new_unchecked(GOOGLECAST_SERVICE_DOMAIN);
    let mut out = Vec::new();

    for ptr in records() {
        let RData::PTR(target) = &ptr.rdata else {
            continue;
        };
        if ptr.ttl == 0 || ptr.name != domain {
            continue;
        }
        let srv = records().find_map(|r| {
            if r.ttl > 0
                && r.name == target.0
                && let RData::SRV(s) = &r.rdata
            {
                return Some(s);
            }
            None
        });
        let txt_pairs: Vec<(String, String)> = records()
            .filter(|r| r.ttl > 0 && r.name == target.0)
            .filter_map(|r| match &r.rdata {
                RData::TXT(t) => Some(t),
                _ => None,
            })
            .flat_map(|t| t.iter_raw())
            .map(|(k, v)| {
                (
                    String::from_utf8_lossy(k).into_owned(),
                    String::from_utf8_lossy(v.unwrap_or_default()).into_owned(),
                )
            })
            .collect();
        let txt = |key: &str| -> String {
            txt_pairs
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .map(|(_, v)| v.trim().to_owned())
                .unwrap_or_default()
        };

        let host_ip = srv
            .and_then(|s| {
                records().find_map(|r| {
                    if r.ttl > 0
                        && r.name == s.target
                        && let RData::A(a) = &r.rdata
                    {
                        return Some(IpAddr::V4(Ipv4Addr::from(a.address)));
                    }
                    None
                })
            })
            .or(fallback_ip);

        let Some(host_ip) = host_ip else {
            continue;
        };
        let port = srv
            .map(|s| s.port)
            .filter(|&p| p > 0)
            .unwrap_or(DEFAULT_CAST_PORT);
        let instance = target
            .without(&domain)
            .map(|n| n.to_string())
            .unwrap_or_else(|| target.to_string());
        let id = {
            let raw = txt("id");
            if raw.is_empty() {
                format!("cast-{}", host_ip.to_string().replace('.', "-"))
            } else {
                raw
            }
        };
        let model = {
            let raw = txt("md");
            if raw.is_empty() {
                "Chromecast".to_owned()
            } else {
                raw
            }
        };
        let name = {
            let raw = txt("fn");
            if raw.is_empty() {
                if instance.is_empty() {
                    model.clone()
                } else {
                    instance
                }
            } else {
                raw
            }
        };
        let profile = profile_for_device(Some(&model), None, Some(&name));
        out.push(ChromecastDevice {
            id,
            name,
            host: host_ip.to_string(),
            port,
            model,
            profile,
            online: true,
        });
    }
    out
}

/// Build an SSDP M-SEARCH payload for DIAL / Cast receivers.
pub fn build_ssdp_search_packet() -> &'static [u8] {
    b"M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: urn:dial-multiscreen-org:service:dial:1\r\n\r\n"
}

/// Parse one SSDP `HTTP/1.1 200 OK` response from a Cast/DIAL device.
pub fn parse_ssdp_response(raw: &str, peer_ip: Option<IpAddr>) -> Option<ChromecastDevice> {
    let mut lines = raw.lines();
    let status_line = lines.next()?.trim();
    if !status_line.to_ascii_uppercase().contains("200 OK") {
        return None;
    }
    let mut location = String::new();
    let mut usn = String::new();
    let mut server = String::new();
    let mut st = String::new();
    for line in lines {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim();
        match key.as_str() {
            "location" => location = val.to_owned(),
            "usn" => usn = val.to_owned(),
            "server" => server = val.to_owned(),
            "st" => st = val.to_owned(),
            _ => {}
        }
    }
    let is_dial = st.to_ascii_lowercase().contains("dial-multiscreen")
        || usn.to_ascii_lowercase().contains("dial-multiscreen")
        || server.to_ascii_lowercase().contains("chromecast")
        || server.to_ascii_lowercase().contains("crkey");
    if !is_dial {
        return None;
    }

    let host = Url::parse(&location)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .or_else(|| peer_ip.map(|ip| ip.to_string()))?;

    let id = usn
        .strip_prefix("uuid:")
        .and_then(|rest| rest.split("::").next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.replace('-', ""))
        .unwrap_or_else(|| format!("cast-{}", host.replace('.', "-")));

    let model = if server.to_ascii_lowercase().contains("ultra") {
        "Chromecast Ultra".to_owned()
    } else if server.to_ascii_lowercase().contains("google tv") {
        "Chromecast with Google TV".to_owned()
    } else if server.to_ascii_lowercase().contains("shield") {
        "SHIELD Android TV".to_owned()
    } else {
        "Chromecast".to_owned()
    };
    let name = format!("{model} ({host})");
    let profile = profile_for_device(Some(&model), Some(&server), Some(&name));

    Some(ChromecastDevice {
        id,
        name,
        host,
        port: DEFAULT_CAST_PORT,
        model,
        profile,
        online: true,
    })
}

fn private_lan_ipv4_addrs() -> Vec<Ipv4Addr> {
    let mut out = Vec::new();
    if let Ok(ifaces) = if_addrs::get_if_addrs() {
        for iface in ifaces {
            if iface.is_loopback() {
                continue;
            }
            if let if_addrs::IfAddr::V4(v4) = iface.addr {
                let ip = v4.ip;
                if ip.is_private() && !out.contains(&ip) {
                    out.push(ip);
                }
            }
        }
    }
    out
}

async fn run_mdns_probe(timeout: Duration) -> Vec<ChromecastDevice> {
    let Ok(raw) = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)) else {
        return Vec::new();
    };
    let _ = raw.set_reuse_address(true);
    if raw
        .bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0).into())
        .is_err()
    {
        return Vec::new();
    }
    let _ = raw.set_multicast_ttl_v4(255);
    let _ = raw.set_nonblocking(true);
    let std_sock: std::net::UdpSocket = raw.into();
    let Ok(sock) = UdpSocket::from_std(std_sock) else {
        return Vec::new();
    };
    let query = build_mdns_googlecast_query();
    let dest = SocketAddr::V4(SocketAddrV4::new(MDNS_GROUP, MDNS_PORT));
    let lan_ips = private_lan_ipv4_addrs();
    if lan_ips.is_empty() {
        let _ = sock.send_to(&query, dest).await;
    } else {
        for ip in &lan_ips {
            let _ = socket2::SockRef::from(&sock).set_multicast_if_v4(ip);
            let _ = sock.send_to(&query, dest).await;
        }
    }

    let mut found = Vec::new();
    let mut buf = [0u8; 8192];
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let rem = deadline.saturating_duration_since(now);
        match tokio::time::timeout(rem, sock.recv_from(&mut buf)).await {
            Ok(Ok((len, peer))) => {
                found.extend(parse_mdns_googlecast_packet(&buf[..len], Some(peer.ip())));
            }
            _ => break,
        }
    }
    found
}

async fn run_ssdp_probe(timeout: Duration) -> Vec<ChromecastDevice> {
    let Ok(sock) = UdpSocket::bind("0.0.0.0:0").await else {
        return Vec::new();
    };
    let dest = SocketAddr::V4(SocketAddrV4::new(SSDP_GROUP, SSDP_PORT));
    let lan_ips = private_lan_ipv4_addrs();
    if lan_ips.is_empty() {
        let _ = sock.send_to(build_ssdp_search_packet(), dest).await;
    } else {
        for ip in &lan_ips {
            let _ = socket2::SockRef::from(&sock).set_multicast_if_v4(ip);
            let _ = sock.send_to(build_ssdp_search_packet(), dest).await;
        }
    }

    let mut found = Vec::new();
    let mut buf = [0u8; 4096];
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let rem = deadline.saturating_duration_since(now);
        match tokio::time::timeout(rem, sock.recv_from(&mut buf)).await {
            Ok(Ok((len, peer))) => {
                let text = String::from_utf8_lossy(&buf[..len]);
                if let Some(dev) = parse_ssdp_response(&text, Some(peer.ip())) {
                    found.push(dev);
                }
            }
            _ => break,
        }
    }
    found
}

fn merge_discovered(
    existing: &mut HashMap<String, ChromecastDevice>,
    mdns_list: Vec<ChromecastDevice>,
    ssdp_list: Vec<ChromecastDevice>,
) {
    // Prefer richer mDNS entries over SSDP fallbacks when matching the same host.
    let mut by_host: HashMap<String, ChromecastDevice> = HashMap::new();
    for dev in ssdp_list {
        by_host.insert(dev.host.clone(), dev);
    }
    for dev in mdns_list {
        by_host.insert(dev.host.clone(), dev);
    }
    for (_, dev) in by_host {
        existing.insert(dev.id.clone(), dev);
    }
}

// ---------------------------------------------------------------------------
// Ephemeral LAN HTTP Bridge for Desktop loopback streams & CAF v3 receiver
// ---------------------------------------------------------------------------

type BridgeBody = UnsyncBoxBody<Bytes, io::Error>;

#[derive(Clone)]
struct BridgeMediaRoute {
    token: String,
    target_url: String,
    transcode_max_height: Option<u32>,
}

fn find_ffmpeg_bin() -> Option<String> {
    if let Ok(custom) = std::env::var("PEARTUBE_FFMPEG_BIN") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() && std::path::Path::new(trimmed).is_file() {
            return Some(trimmed.to_owned());
        }
    }
    for candidate in [
        "/opt/homebrew/bin/ffmpeg",
        "/usr/local/bin/ffmpeg",
        "/usr/bin/ffmpeg",
    ] {
        if std::path::Path::new(candidate).is_file() {
            return Some(candidate.to_owned());
        }
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let p = dir.join("ffmpeg");
            if p.is_file() {
                return Some(p.to_string_lossy().into_owned());
            }
        }
    }
    None
}

struct BridgeRunning {
    port: u16,
    stop: watch::Sender<bool>,
}

struct ChromecastLanBridge {
    route: Arc<Mutex<Option<BridgeMediaRoute>>>,
    running: tokio::sync::Mutex<Option<BridgeRunning>>,
}

impl ChromecastLanBridge {
    fn new() -> Self {
        Self {
            route: Arc::new(Mutex::new(None)),
            running: tokio::sync::Mutex::new(None),
        }
    }

    async fn ensure_port(&self) -> Result<u16, String> {
        let mut guard = self.running.lock().await;
        if let Some(r) = guard.as_ref() {
            return Ok(r.port);
        }
        let listener = TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], 0)))
            .await
            .map_err(|e| format!("Could not bind Chromecast LAN bridge: {e}"))?;
        let port = listener
            .local_addr()
            .map_err(|e| format!("Could not read Chromecast LAN bridge port: {e}"))?
            .port();
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let route = Arc::clone(&self.route);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let route = Arc::clone(&route);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let route = Arc::clone(&route);
                                async move { Ok::<_, hyper::Error>(handle_bridge_req(req, &route).await) }
                            });
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        });
        *guard = Some(BridgeRunning {
            port,
            stop: stop_tx,
        });
        Ok(port)
    }

    async fn receiver_url(&self, lan_ip: &str) -> Result<String, String> {
        let port = self.ensure_port().await?;
        Ok(format!("http://{lan_ip}:{port}/v1/chromecast/receiver"))
    }

    async fn expose_loopback(&self, target_url: &str, lan_ip: &str) -> Result<String, String> {
        let port = self.ensure_port().await?;
        let token = random_hex(16);
        *self.route.lock().unwrap_or_else(|e| e.into_inner()) = Some(BridgeMediaRoute {
            token: token.clone(),
            target_url: target_url.to_owned(),
            transcode_max_height: None,
        });
        Ok(format!("http://{lan_ip}:{port}/cc-stream/{token}"))
    }

    async fn expose_transcode(
        &self,
        target_url: &str,
        lan_ip: &str,
        max_height: u32,
    ) -> Result<String, String> {
        let port = self.ensure_port().await?;
        let token = random_hex(16);
        *self.route.lock().unwrap_or_else(|e| e.into_inner()) = Some(BridgeMediaRoute {
            token: token.clone(),
            target_url: target_url.to_owned(),
            transcode_max_height: Some(if max_height == 0 { 1080 } else { max_height }),
        });
        Ok(format!("http://{lan_ip}:{port}/cc-stream/{token}"))
    }

    fn clear(&self) {
        *self.route.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    async fn close(&self) {
        self.clear();
        if let Some(r) = self.running.lock().await.take() {
            let _ = r.stop.send(true);
        }
    }
}

fn lan_ip_for_peer(host: &str, port: u16) -> Option<String> {
    let sock = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    let p = if port == 0 { DEFAULT_CAST_PORT } else { port };
    sock.connect((host, p)).ok()?;
    let ip = sock.local_addr().ok()?.ip();
    if ip.is_loopback() || ip.is_unspecified() {
        return None;
    }
    Some(ip.to_string())
}

fn bridge_full(
    status: StatusCode,
    ct: &str,
    body: &'static str,
    head_only: bool,
) -> Response<BridgeBody> {
    let len = body.len().to_string();
    let payload = if head_only {
        Full::new(Bytes::new())
    } else {
        Full::new(Bytes::from_static(body.as_bytes()))
    };
    Response::builder()
        .status(status)
        .header("content-type", ct)
        .header("content-length", len)
        .header("access-control-allow-origin", "*")
        .header("access-control-allow-methods", "GET, HEAD, OPTIONS")
        .header("access-control-allow-headers", "range, content-type")
        .header(
            "access-control-expose-headers",
            "content-length, content-range, accept-ranges",
        )
        .body(payload.map_err(|never| match never {}).boxed_unsync())
        .expect("static bridge response")
}

async fn handle_bridge_req(
    req: Request<Incoming>,
    route: &Arc<Mutex<Option<BridgeMediaRoute>>>,
) -> Response<BridgeBody> {
    let method = req.method().clone();
    if method == Method::OPTIONS {
        return bridge_full(StatusCode::NO_CONTENT, "text/plain", "", true);
    }
    if !matches!(method, Method::GET | Method::HEAD) {
        return bridge_full(
            StatusCode::METHOD_NOT_ALLOWED,
            "text/plain",
            "Method Not Allowed",
            false,
        );
    }
    let head_only = method == Method::HEAD;
    let path = req.uri().path();
    if path == "/v1/chromecast/receiver" || path == "/v1/chromecast/receiver.html" {
        return bridge_full(
            StatusCode::OK,
            "text/html; charset=utf-8",
            RECEIVER_HTML,
            head_only,
        );
    }
    if path == "/v1/chromecast/receiver.js" {
        return bridge_full(
            StatusCode::OK,
            "application/javascript; charset=utf-8",
            RECEIVER_JS,
            head_only,
        );
    }
    let Some(token) = path.strip_prefix("/cc-stream/") else {
        return bridge_full(StatusCode::NOT_FOUND, "text/plain", "Not Found", head_only);
    };
    let active_route = {
        let guard = route.lock().unwrap_or_else(|e| e.into_inner());
        match guard.as_ref() {
            Some(r) if safe_equal(Some(token), Some(&r.token)) => r.clone(),
            _ => return bridge_full(StatusCode::NOT_FOUND, "text/plain", "Not Found", head_only),
        }
    };
    if let Some(max_h) = active_route.transcode_max_height {
        let Some(ffmpeg_bin) = find_ffmpeg_bin() else {
            return bridge_full(
                StatusCode::BAD_GATEWAY,
                "text/plain",
                "Transcoder unavailable",
                head_only,
            );
        };
        let builder = Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "video/mp4")
            .header("access-control-allow-origin", "*")
            .header("access-control-allow-methods", "GET, HEAD, OPTIONS")
            .header("access-control-allow-headers", "range, content-type")
            .header(
                "access-control-expose-headers",
                "content-length, content-range, accept-ranges",
            );
        if head_only {
            return builder
                .body(
                    Full::new(Bytes::new())
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .expect("transcode head response");
        }
        let mut cmd = tokio::process::Command::new(&ffmpeg_bin);
        cmd.kill_on_drop(true)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-i",
                &active_route.target_url,
                "-vf",
                &format!("scale=-2:'min({max_h},ih)'"),
            ]);
        #[cfg(target_os = "macos")]
        cmd.args([
            "-c:v",
            "h264_videotoolbox",
            "-b:v",
            "4500k",
            "-maxrate",
            "6000k",
            "-bufsize",
            "9000k",
        ]);
        #[cfg(not(target_os = "macos"))]
        cmd.args(["-c:v", "libx264", "-preset", "ultrafast", "-crf", "22"]);
        cmd.args([
            "-pix_fmt",
            "yuv420p",
            "-profile:v",
            "high",
            "-level",
            "4.1",
            "-c:a",
            "aac",
            "-b:a",
            "192k",
            "-ac",
            "2",
            "-movflags",
            "frag_keyframe+empty_moov+default_base_moof",
            "-f",
            "mp4",
            "pipe:1",
        ]);
        let Ok(mut child) = cmd.spawn() else {
            return bridge_full(
                StatusCode::BAD_GATEWAY,
                "text/plain",
                "Failed to spawn transcoder",
                false,
            );
        };
        let Some(mut stdout) = child.stdout.take() else {
            return bridge_full(
                StatusCode::BAD_GATEWAY,
                "text/plain",
                "Transcoder stdout unavailable",
                false,
            );
        };
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(8);
        tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let _child_guard = child;
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                match stdout.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        let chunk = Bytes::copy_from_slice(&buf[..n]);
                        if tx.send(Ok(Frame::data(chunk))).await.is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err)).await;
                        break;
                    }
                }
            }
        });
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        return builder
            .body(StreamBody::new(stream).boxed_unsync())
            .expect("transcode stream response");
    }
    let target_url = active_route.target_url;
    let mut up_headers = Vec::new();
    if let Some(range) = req
        .headers()
        .get(hyper::header::RANGE)
        .and_then(|v| v.to_str().ok())
    {
        up_headers.push(("range".to_owned(), range.to_owned()));
    }
    let Ok(up) = open_upstream_stream(
        &target_url,
        method,
        up_headers,
        Duration::from_secs(20),
        true,
    )
    .await
    else {
        return bridge_full(
            StatusCode::BAD_GATEWAY,
            "text/plain",
            "Upstream unavailable",
            head_only,
        );
    };
    let status = StatusCode::from_u16(up.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut builder = Response::builder()
        .status(status)
        .header("access-control-allow-origin", "*")
        .header("access-control-allow-methods", "GET, HEAD, OPTIONS")
        .header("access-control-allow-headers", "range, content-type")
        .header(
            "access-control-expose-headers",
            "content-length, content-range, accept-ranges",
        )
        .header("accept-ranges", "bytes");
    for name in ["content-type", "content-length", "content-range"] {
        if let Some(val) = up.header(name) {
            builder = builder.header(name, val);
        }
    }
    if head_only {
        drop(up.body);
        return builder
            .body(
                Full::new(Bytes::new())
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .expect("bridge head response");
    }
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, io::Error>>(8);
    let mut up_body = up.body;
    tokio::spawn(async move {
        while let Some(next) = up_body.frame().await {
            match next {
                Ok(frame) => {
                    if let Ok(data) = frame.into_data()
                        && !data.is_empty()
                        && tx.send(Ok(Frame::data(data))).await.is_err()
                    {
                        break;
                    }
                }
                Err(err) => {
                    let _ = tx.send(Err(io::Error::other(err.to_string()))).await;
                    break;
                }
            }
        }
    });
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    builder
        .body(StreamBody::new(stream).boxed_unsync())
        .expect("bridge stream response")
}

async fn probe_loopback_content_type(url: &str) -> Option<String> {
    if !is_http_stream_url(url) || !url_is_loopback(url) {
        return None;
    }
    let up = open_upstream_stream(url, Method::HEAD, Vec::new(), Duration::from_secs(5), true)
        .await
        .ok()?;
    let ct = up.header("content-type").map(str::to_owned);
    drop(up.body);
    // The blob server names no container. Without this, a Matroska file passes for an MP4.
    if ct.as_deref() == Some("application/octet-stream") && is_matroska(url).await {
        return Some("video/x-matroska".to_owned());
    }
    ct
}

async fn is_matroska(url: &str) -> bool {
    let range = vec![("range".to_owned(), "bytes=0-127".to_owned())];
    let timeout = Duration::from_secs(5);
    let read = async {
        let mut up = open_upstream_stream(url, Method::GET, range, timeout, true)
            .await
            .ok()?;
        let mut head = Vec::new();
        while head.len() < 128 {
            let Some(Ok(frame)) = up.body.frame().await else {
                break;
            };
            if let Some(data) = frame.data_ref() {
                head.extend_from_slice(data);
            }
        }
        crate::protocol::media_format(&head)
    };
    tokio::time::timeout(timeout, read).await == Ok(Some("mkv"))
}

// ---------------------------------------------------------------------------
// Direct URL Passthrough Helpers
// ---------------------------------------------------------------------------

/// Direct upstream stream metadata unwrapped from an internal stream proxy token
/// (`/v1/external/stream/<token>` or `/v1/discover/stream/<token>`).
#[derive(Debug, Clone, Default)]
pub struct DirectStreamInfo {
    pub url: String,
    pub content_type: Option<String>,
    pub filename: Option<String>,
    pub is_hls: bool,
    pub container: Option<String>,
    pub vcodec: Option<String>,
    pub acodec: Option<String>,
    pub height: Option<u32>,
    pub title: Option<String>,
    pub source: Option<String>,
    pub kind: Option<String>,
}

/// Callback that unwraps an internal loopback stream proxy URL to its direct public upstream URL
/// when the stream requires no local muxing or custom request headers.
pub type DirectUrlResolver = Arc<dyn Fn(&str) -> Option<DirectStreamInfo> + Send + Sync>;

fn ipv4_is_private_or_local(ip: Ipv4Addr) -> bool {
    let oct = ip.octets();
    let is_cgnat = oct[0] == 100 && (oct[1] & 0xc0) == 64;
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
        || is_cgnat
}

/// Returns `true` when `raw` is a public `http://` or `https://` URL that a Chromecast can fetch
/// directly from the internet without going through this device.
pub fn is_public_passthrough_url(raw: &str) -> bool {
    let Ok(parsed) = Url::parse(raw.trim()) else {
        return false;
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return false;
    }
    match parsed.host() {
        Some(url::Host::Ipv4(ip)) => !ipv4_is_private_or_local(ip),
        Some(url::Host::Ipv6(ip)) => {
            let seg = ip.segments();
            let is_ula = (seg[0] & 0xfe00) == 0xfc00;
            let is_link_local = (seg[0] & 0xffc0) == 0xfe80;
            let mapped_local = ip.to_ipv4_mapped().is_some_and(ipv4_is_private_or_local);
            !(ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_multicast()
                || is_ula
                || is_link_local
                || mapped_local)
        }
        Some(url::Host::Domain(host)) => {
            let low = host.trim_end_matches('.').to_ascii_lowercase();
            !(low.is_empty()
                || low == "localhost"
                || low.ends_with(".localhost")
                || low.ends_with(".local")
                || low.ends_with(".lan")
                || low.ends_with(".home.arpa")
                || !low.contains('.'))
        }
        None => false,
    }
}

#[derive(Default)]
struct FilenameHints {
    container: Option<String>,
    mime_type: Option<String>,
    vcodec: Option<String>,
    acodec: Option<String>,
    height: Option<u32>,
}

fn infer_hints_from_filename(name: &str) -> FilenameHints {
    let mut hints = FilenameHints::default();
    let low = name.trim().to_ascii_lowercase();
    if low.is_empty() {
        return hints;
    }
    if low.ends_with(".mp4") || low.ends_with(".m4v") || low.ends_with(".mov") {
        hints.container = Some("mp4".to_owned());
        hints.mime_type = Some("video/mp4".to_owned());
    } else if low.ends_with(".m4a") {
        hints.container = Some("mp4".to_owned());
        hints.mime_type = Some("audio/mp4".to_owned());
    } else if low.ends_with(".mkv") {
        hints.container = Some("mkv".to_owned());
        hints.mime_type = Some("video/x-matroska".to_owned());
    } else if low.ends_with(".webm") {
        hints.container = Some("webm".to_owned());
        hints.mime_type = Some("video/webm".to_owned());
    } else if low.ends_with(".m3u8") {
        hints.container = Some("ts".to_owned());
        hints.mime_type = Some("application/x-mpegURL".to_owned());
    } else if low.ends_with(".ts") || low.ends_with(".m2ts") {
        hints.container = Some("ts".to_owned());
        hints.mime_type = Some("video/mp2t".to_owned());
    } else if low.ends_with(".avi") {
        hints.container = Some("avi".to_owned());
        hints.mime_type = Some("video/x-msvideo".to_owned());
    }

    if low.contains("h.265") {
        hints.vcodec = Some("hevc".to_owned());
    } else if low.contains("h.264") {
        hints.vcodec = Some("h264".to_owned());
    }

    for tok in low.split(|c: char| !c.is_ascii_alphanumeric()) {
        if tok.is_empty() {
            continue;
        }
        if hints.height.is_none() {
            hints.height = match tok {
                "2160p" | "4k" | "uhd" => Some(2160),
                "1440p" => Some(1440),
                "1080p" => Some(1080),
                "720p" => Some(720),
                "480p" => Some(480),
                "360p" => Some(360),
                _ => None,
            };
        }
        if hints.vcodec.is_none() {
            hints.vcodec = match tok {
                "hevc" | "h265" | "x265" => Some("hevc".to_owned()),
                "av1" | "av01" => Some("av1".to_owned()),
                "vp9" | "vp09" => Some("vp9".to_owned()),
                "h264" | "x264" | "avc" | "avc1" => Some("h264".to_owned()),
                _ => None,
            };
        }
        if hints.acodec.is_none() {
            hints.acodec = match tok {
                "truehd" | "dts" | "dtshd" | "atmos" => Some("dts".to_owned()),
                "eac3" | "ddp" | "ddp5" | "ddp51" | "ddp20" => Some("eac3".to_owned()),
                "ac3" | "dd5" | "dd51" => Some("ac3".to_owned()),
                "opus" => Some("opus".to_owned()),
                "aac" | "aac2" | "aac20" | "aac51" => Some("aac".to_owned()),
                _ => None,
            };
        }
    }
    hints
}

fn apply_direct_info(
    candidate: &mut FormatCandidate,
    info: &DirectStreamInfo,
    rewrite_url: bool,
    authoritative: bool,
) {
    if rewrite_url && !info.url.is_empty() {
        candidate.url = info.url.clone();
    }
    if info.is_hls {
        candidate.is_hls = true;
        candidate.container = "ts".to_owned();
        candidate.mime_type = "application/x-mpegURL".to_owned();
    }
    if let Some(cont) = info.container.as_deref().filter(|s| !s.is_empty())
        && (authoritative || candidate.container.is_empty())
    {
        candidate.container =
            normalize_container(Some(cont), None, &candidate.url, candidate.is_hls);
    }
    if let Some(ct) = info.content_type.as_deref().filter(|s| !s.is_empty()) {
        if authoritative || candidate.mime_type.is_empty() {
            candidate.mime_type = ct.to_owned();
        }
        if (authoritative && info.container.is_none()) || candidate.container.is_empty() {
            candidate.container =
                normalize_container(None, Some(ct), &candidate.url, candidate.is_hls);
        }
    }
    let is_audio_ct = info
        .content_type
        .as_deref()
        .is_some_and(|ct| ct.trim().to_ascii_lowercase().starts_with("audio/"));
    if authoritative {
        if info.vcodec.is_some() || is_audio_ct {
            candidate.vcodec = info.vcodec.clone();
        }
        if info.acodec.is_some() {
            candidate.acodec = info.acodec.clone();
        }
    } else {
        if candidate.vcodec.is_none() {
            candidate.vcodec = info.vcodec.clone();
        }
        if candidate.acodec.is_none() {
            candidate.acodec = info.acodec.clone();
        }
    }
    if let Some(h) = info.height.filter(|&h| h > 0)
        && (authoritative || candidate.height == 0)
    {
        candidate.height = h;
    }
    if let Some(fname) = info.filename.as_deref().filter(|s| !s.is_empty()) {
        let hints = infer_hints_from_filename(fname);
        if let Some(cont) = hints.container {
            candidate.container = cont;
        }
        if let Some(mime) = hints.mime_type {
            candidate.mime_type = mime;
        }
        if (authoritative || candidate.vcodec.is_none()) && hints.vcodec.is_some() {
            candidate.vcodec = hints.vcodec;
        }
        if (authoritative || candidate.acodec.is_none()) && hints.acodec.is_some() {
            candidate.acodec = hints.acodec;
        }
        if candidate.height == 0
            && let Some(h) = hints.height
        {
            candidate.height = h;
        }
    }
    if candidate.container.is_empty() {
        candidate.container = normalize_container(
            None,
            (!candidate.mime_type.is_empty()).then_some(candidate.mime_type.as_str()),
            &candidate.url,
            candidate.is_hls,
        );
    }
}

// ---------------------------------------------------------------------------
// ChromecastManager
// ---------------------------------------------------------------------------

struct ActiveSession {
    device: ChromecastDevice,
    client: Arc<CastV2Client>,
    app_id: String,
    session_id: String,
    transport_id: String,
    use_probe_ns: bool,
    passthrough: bool,
    title: String,
    rendition: ResolvedRendition,
}

/// Manages Chromecast LAN discovery and active CastV2 playback sessions.
pub struct ChromecastManager {
    devices: Mutex<HashMap<String, ChromecastDevice>>,
    active: tokio::sync::Mutex<Option<ActiveSession>>,
    bridge: ChromecastLanBridge,
    direct_resolver: Option<DirectUrlResolver>,
    loads_sent: AtomicU64,
}

impl Default for ChromecastManager {
    fn default() -> Self {
        Self::new()
    }
}

impl ChromecastManager {
    pub fn new() -> Self {
        Self {
            devices: Mutex::new(HashMap::new()),
            active: tokio::sync::Mutex::new(None),
            bridge: ChromecastLanBridge::new(),
            direct_resolver: None,
            loads_sent: AtomicU64::new(0),
        }
    }

    /// Construct a `ChromecastManager` that unwraps internal loopback stream tokens
    /// (`/v1/external/stream/...`, `/v1/discover/stream/...`) to direct public URLs whenever
    /// possible so playback runs directly on the TV without proxying through this device.
    pub fn with_direct_resolver(resolver: DirectUrlResolver) -> Self {
        Self {
            devices: Mutex::new(HashMap::new()),
            active: tokio::sync::Mutex::new(None),
            bridge: ChromecastLanBridge::new(),
            direct_resolver: Some(resolver),
            loads_sent: AtomicU64::new(0),
        }
    }

    /// Number of media `LOAD` / probe `launch` commands sent by this manager.
    pub fn loads_sent(&self) -> u64 {
        self.loads_sent.load(Ordering::Acquire)
    }

    /// Manually register or update a Chromecast device (useful for known LAN hosts and tests).
    pub fn register_device(&self, device: ChromecastDevice) {
        self.devices
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(device.id.clone(), device);
    }

    /// Return the current list of known Chromecast devices, sorted stably by name then id.
    pub fn devices(&self) -> Vec<ChromecastDevice> {
        let mut list: Vec<ChromecastDevice> = self
            .devices
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        list.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
        list
    }

    /// Run an active mDNS (`_googlecast._tcp.local.`) + SSDP LAN discovery sweep.
    pub async fn discover(&self, timeout_ms: Option<u64>) -> Vec<ChromecastDevice> {
        let ms = timeout_ms
            .unwrap_or(DEFAULT_DISCOVER_TIMEOUT_MS)
            .clamp(200, MAX_DISCOVER_TIMEOUT_MS);
        let timeout = Duration::from_millis(ms);
        let (mdns_found, ssdp_found) =
            tokio::join!(run_mdns_probe(timeout), run_ssdp_probe(timeout));
        {
            let mut guard = self.devices.lock().unwrap_or_else(|e| e.into_inner());
            merge_discovered(&mut guard, mdns_found, ssdp_found);
        }
        self.devices()
    }

    /// Return the current Chromecast session and device listing status JSON.
    pub async fn status(&self) -> Value {
        let dmr_poll = {
            let active = self.active.lock().await;
            active
                .as_ref()
                .filter(|s| !s.use_probe_ns)
                .map(|s| (Arc::clone(&s.client), s.transport_id.clone()))
        };
        if let Some((client, transport_id)) = dmr_poll {
            let _ = tokio::time::timeout(
                Duration::from_millis(1_500),
                client.media_get_status(&transport_id),
            )
            .await;
        }
        let devices = self.devices();
        let active = self.active.lock().await;
        match active.as_ref() {
            Some(sess) => {
                let snap = sess.client.media_status();
                json!({
                    "connected": true,
                    "device": sess.device,
                    "profile": sess.device.profile,
                    "appId": sess.app_id,
                    "sessionId": sess.session_id,
                    "transportId": sess.transport_id,
                    "mediaSessionId": snap.media_session_id,
                    "playerState": snap.player_state,
                    "currentTime": snap.current_time,
                    "duration": snap.duration,
                    "idleReason": snap.idle_reason,
                    "volume": snap.volume,
                    "muted": snap.muted,
                    "title": sess.title,
                    "mediaUrl": sess.rendition.url,
                    "rendition": sess.rendition,
                    "passthrough": sess.passthrough,
                    "mode": if sess.use_probe_ns { "dashcast" } else { "dmr" },
                    "devices": devices,
                })
            }
            None => json!({
                "connected": false,
                "device": null,
                "appId": null,
                "sessionId": null,
                "transportId": null,
                "mediaSessionId": null,
                "playerState": "IDLE",
                "currentTime": 0.0,
                "duration": null,
                "volume": null,
                "muted": null,
                "title": null,
                "mediaUrl": null,
                "passthrough": false,
                "mode": null,
                "devices": devices,
            }),
        }
    }

    fn resolve_target_device(
        &self,
        params: &Value,
    ) -> Result<ChromecastDevice, ChromecastPlayError> {
        let device_id = params
            .get("deviceId")
            .or_else(|| params.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let host_param = params
            .get("host")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let model_override = params
            .get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let ua_override = params
            .get("userAgent")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let name_override = params
            .get("name")
            .or_else(|| params.get("friendlyName"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let existing = {
            let guard = self.devices.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(id) = device_id {
                guard.get(id).cloned()
            } else if let Some(h) = host_param {
                guard.values().find(|d| d.host == h).cloned()
            } else if guard.len() == 1 {
                guard.values().next().cloned()
            } else {
                None
            }
        };

        let mut device = if let Some(dev) = existing {
            dev
        } else if let Some(host) = host_param {
            let port = params
                .get("port")
                .and_then(Value::as_u64)
                .and_then(|p| u16::try_from(p).ok())
                .filter(|&p| p > 0)
                .unwrap_or(DEFAULT_CAST_PORT);
            let model = model_override.unwrap_or("Chromecast").to_owned();
            let name = name_override.unwrap_or(host).to_owned();
            let profile = profile_for_device(Some(&model), ua_override, Some(&name));
            ChromecastDevice {
                id: device_id
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("cast-{}", host.replace('.', "-"))),
                name,
                host: host.to_owned(),
                port,
                model,
                profile,
                online: true,
            }
        } else if device_id.is_some() {
            return Err(ChromecastPlayError::other(
                404,
                "Chromecast device not found",
            ));
        } else {
            return Err(ChromecastPlayError::other(
                400,
                "deviceId or host is required",
            ));
        };

        // Allow explicit profile or model/userAgent refinement on the play request.
        if let Some(raw_profile) = params.get("profile")
            && let Ok(parsed) = serde_json::from_value::<DeviceProfile>(raw_profile.clone())
        {
            device.profile = parsed;
        } else if model_override.is_some() || ua_override.is_some() {
            let model_hint = model_override.unwrap_or(&device.model);
            let name_hint = name_override.unwrap_or(&device.name);
            device.profile = profile_for_device(Some(model_hint), ua_override, Some(name_hint));
        }

        Ok(device)
    }

    async fn resolve_single_url_candidate(
        &self,
        params: &Value,
        raw_url: &str,
        request_origin: Option<&str>,
        fallback_urls: &mut HashMap<String, String>,
    ) -> (FormatCandidate, Option<String>) {
        let non_empty = |key: &str| -> Option<&str> {
            params
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        };
        let explicit_ct = non_empty("contentType").or_else(|| non_empty("mimeType"));
        let explicit_vc = non_empty("vcodec").or_else(|| non_empty("video"));
        let explicit_ac = non_empty("acodec")
            .or_else(|| non_empty("audio"))
            .or_else(|| non_empty("audioCodec"));
        let explicit_container = non_empty("container");
        let explicit_hls = params
            .get("hls")
            .or_else(|| params.get("isHls"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let explicit_meta = explicit_ct.is_some()
            || explicit_vc.is_some()
            || explicit_ac.is_some()
            || explicit_container.is_some()
            || explicit_hls;

        let token_info = self
            .direct_resolver
            .as_ref()
            .and_then(|resolve| resolve(raw_url));

        let effective_url = if raw_url.starts_with('/')
            && let Some(origin) = request_origin
        {
            format!("{}{raw_url}", origin.trim_end_matches('/'))
        } else {
            raw_url.to_owned()
        };

        let probed_ct = if token_info.is_none() && !explicit_meta {
            probe_loopback_content_type(&effective_url).await
        } else {
            None
        };
        let ct = explicit_ct.or(probed_ct.as_deref());
        let h = params
            .get("height")
            .and_then(Value::as_u64)
            .map(|n| n as u32);
        let mut cand = candidate_from_direct_url(&effective_url, ct, explicit_vc, explicit_ac, h);
        if explicit_hls {
            cand.is_hls = true;
            cand.container = "ts".to_owned();
            if explicit_ct.is_none() {
                cand.mime_type = "application/x-mpegURL".to_owned();
            }
        }
        if let Some(cont) = explicit_container {
            cand.container = normalize_container(Some(cont), ct, &cand.url, cand.is_hls);
            if cand.container == "ts"
                && (cont.eq_ignore_ascii_case("hls") || cont.eq_ignore_ascii_case("m3u8"))
            {
                cand.is_hls = true;
            }
        }

        let mut token_title = None;
        if let Some(info) = token_info {
            let passthrough = !info.url.is_empty() && is_public_passthrough_url(&info.url);
            if passthrough {
                fallback_urls.insert(info.url.clone(), effective_url);
            }
            token_title = info.title.clone().filter(|t| !t.trim().is_empty());
            apply_direct_info(&mut cand, &info, passthrough, !explicit_meta);
        }
        (cand, token_title)
    }

    /// Resolve a playable stream for the target Chromecast's capability profile and start playback.
    ///
    /// Fails closed with `ChromecastPlayError::Incompatible` (HTTP 422) BEFORE opening TLS or
    /// sending any `LAUNCH`/`LOAD` message when no format matches the target device profile.
    pub async fn play(
        &self,
        params: &Value,
        request_origin: Option<&str>,
    ) -> Result<Value, ChromecastPlayError> {
        let device = self.resolve_target_device(params)?;

        let mut fallback_urls: HashMap<String, String> = HashMap::new();
        let mut token_title: Option<String> = None;
        let mut candidates = if params.get("formats").is_some()
            || params.get("streamingData").is_some()
            || params.get("adaptiveFormats").is_some()
        {
            candidates_from_value(params)
        } else if let Some(url) = params
            .get("url")
            .or_else(|| params.get("mediaUrl"))
            .or_else(|| params.get("streamUrl"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let (cand, title_hint) = self
                .resolve_single_url_candidate(params, url, request_origin, &mut fallback_urls)
                .await;
            token_title = title_hint;
            vec![cand]
        } else {
            return Err(ChromecastPlayError::other(
                400,
                "url or formats is required",
            ));
        };

        // Unwrap proxy tokens inside multi-format ladders too (e.g. Discover Video
        // Rumble/MP4/HLS qualities) so compatible public streams pass directly to the TV.
        if let Some(resolve) = &self.direct_resolver {
            for cand in &mut candidates {
                if let Some(info) = resolve(&cand.url) {
                    let passthrough = !info.url.is_empty() && is_public_passthrough_url(&info.url);
                    if passthrough {
                        let orig = cand.url.clone();
                        fallback_urls.insert(info.url.clone(), orig);
                    }
                    if token_title.is_none() {
                        token_title = info.title.clone().filter(|t| !t.trim().is_empty());
                    }
                    apply_direct_info(cand, &info, passthrough, false);
                }
            }
        }

        let lan_ip = lan_ip_for_peer(&device.host, device.port);
        let auto_transcode = params
            .get("autoTranscode")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        // Fail closed BEFORE any TCP/TLS connection or CastV2 LAUNCH/LOAD unless autoTranscode
        // is explicitly enabled and a local transcoder can convert the source to H.264/AAC fMP4.
        let mut is_transcoded = false;
        let mut rendition = match resolve_for_profile(&candidates, &device.profile) {
            Ok(r) => r,
            Err(err) => {
                let best_src = candidates
                    .iter()
                    .filter(|c| {
                        !c.url.is_empty() && c.height > 0 && c.height <= device.profile.max_height
                    })
                    .max_by_key(|c| c.height)
                    .or_else(|| candidates.iter().find(|c| !c.url.is_empty()));
                if auto_transcode
                    && find_ffmpeg_bin().is_some()
                    && let Some(ref ip) = lan_ip
                    && !is_loopback_host(ip)
                    && let Some(src) = best_src
                {
                    let transcode_input = fallback_urls
                        .get(&src.url)
                        .map(String::as_str)
                        .unwrap_or(&src.url);
                    let live_url = self
                        .bridge
                        .expose_transcode(transcode_input, ip, device.profile.max_height)
                        .await
                        .map_err(|e| ChromecastPlayError::other(500, e))?;
                    is_transcoded = true;
                    ResolvedRendition {
                        url: live_url,
                        audio_url: None,
                        content_type: "video/mp4".to_owned(),
                        container: "mp4".to_owned(),
                        vcodec: Some("h264".to_owned()),
                        acodec: Some("aac".to_owned()),
                        height: src.height.min(device.profile.max_height),
                        fps: src.fps,
                        is_hls: false,
                        muxed: true,
                        video_id: "transcode".to_owned(),
                        audio_id: None,
                    }
                } else {
                    return Err(ChromecastPlayError::Incompatible {
                        error: err.error,
                        formats: err.formats,
                        profile: Box::new(device.profile.clone()),
                    });
                }
            }
        };

        let title = params
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(token_title)
            .unwrap_or_else(|| "PearTube Stream".to_owned());
        let autoplay = params
            .get("autoplay")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let current_time = params
            .get("currentTime")
            .or_else(|| params.get("position"))
            .and_then(Value::as_f64)
            .filter(|t| t.is_finite() && *t >= 0.0)
            .unwrap_or(0.0);

        if url_is_loopback(&rendition.url)
            && let Some(ref ip) = lan_ip
            && !is_loopback_host(ip)
        {
            rendition.url = self
                .bridge
                .expose_loopback(&rendition.url, ip)
                .await
                .map_err(|e| ChromecastPlayError::other(500, e))?;
        }

        let is_direct_passthrough = !is_transcoded && is_public_passthrough_url(&rendition.url);

        let explicit_receiver = params
            .get("receiverUrl")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let receiver_url = match explicit_receiver.clone().or_else(|| {
            request_origin
                .filter(|origin| !origin.contains("127.0.0.1") && !origin.contains("localhost"))
                .map(|origin| format!("{origin}/v1/chromecast/receiver"))
        }) {
            Some(u) => Some(u),
            None => match lan_ip.as_deref() {
                Some(ip) if !is_loopback_host(ip) => self.bridge.receiver_url(ip).await.ok(),
                _ => None,
            },
        };
        let mode_param = params
            .get("mode")
            .and_then(Value::as_str)
            .map(|m| m.trim().to_ascii_lowercase());
        let use_dashcast = match mode_param.as_deref() {
            Some("dmr") => false,
            Some("dashcast") => receiver_url.is_some(),
            _ => {
                if explicit_receiver.is_some() {
                    receiver_url.is_some()
                } else if is_direct_passthrough {
                    // Direct public stream: launch Google's Default Media Receiver (CC1AD845)
                    // so playback has zero dependency on this device and survives sleep/lid-close.
                    false
                } else {
                    receiver_url.is_some()
                }
            }
        };

        let client = Arc::new(
            CastV2Client::connect(&device.host, device.port, None)
                .await
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?,
        );
        client
            .connect_receiver()
            .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;

        let (app_id, session_id, transport_id, use_probe_ns) = if use_dashcast {
            let page_url = receiver_url.expect("checked Some");
            let app = client
                .launch_app(APP_DASHCAST)
                .await
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;
            client
                .connect_transport(&app.transport_id)
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;
            client
                .dashcast_load(&app.transport_id, &page_url, true)
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;
            // Wait for our embedded CAF v3 receiver to announce READY on urn:x-cast:com.peartube.probe.
            client
                .wait_for(
                    |msg| {
                        msg.namespace == NS_PROBE
                            && msg
                                .payload_json()
                                .and_then(|p| {
                                    p.get("type").and_then(Value::as_str).map(str::to_owned)
                                })
                                .as_deref()
                                == Some("ready")
                    },
                    Duration::from_secs(20),
                    "CAF v3 receiver ready",
                )
                .await
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;

            self.loads_sent.fetch_add(1, Ordering::AcqRel);
            let req_id = self.loads_sent.load(Ordering::Acquire);
            client
                .probe_send(
                    &app.transport_id,
                    &json!({
                        "type": "launch",
                        "url": rendition.url,
                        "contentType": rendition.content_type,
                        "title": title,
                        "autoplay": autoplay,
                        "currentTime": current_time,
                        "requestId": req_id,
                    }),
                )
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;
            let ack = client
                .wait_for(
                    |msg| {
                        msg.namespace == NS_PROBE
                            && msg.payload_json().is_some_and(|p| {
                                p.get("type").and_then(Value::as_str) == Some("launch-ack")
                                    && p.get("requestId").and_then(Value::as_u64) == Some(req_id)
                            })
                    },
                    Duration::from_secs(15),
                    "CAF v3 launch-ack",
                )
                .await
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;
            if let Some(payload) = ack.payload_json()
                && payload.get("ok").and_then(Value::as_bool) == Some(false)
            {
                let reason = payload
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("receiver rejected launch");
                return Err(ChromecastPlayError::other(502, reason));
            }
            (
                APP_DASHCAST.to_owned(),
                app.session_id,
                app.transport_id,
                true,
            )
        } else {
            let app = client
                .launch_app(APP_DEFAULT_MEDIA_RECEIVER)
                .await
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;
            client
                .connect_transport(&app.transport_id)
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;
            self.loads_sent.fetch_add(1, Ordering::AcqRel);
            let reply = client
                .media_load(
                    &app.transport_id,
                    &rendition.url,
                    &rendition.content_type,
                    &title,
                    autoplay,
                    current_time,
                )
                .await
                .map_err(|e| ChromecastPlayError::other(502, e.to_string()))?;
            if reply.get("type").and_then(Value::as_str) == Some("LOAD_FAILED") {
                return Err(ChromecastPlayError::other(
                    502,
                    "Chromecast reported LOAD_FAILED",
                ));
            }
            (
                APP_DEFAULT_MEDIA_RECEIVER.to_owned(),
                app.session_id,
                app.transport_id,
                false,
            )
        };

        let snap = client.media_status();
        let response = json!({
            "ok": true,
            "connected": true,
            "device": device,
            "profile": device.profile,
            "rendition": rendition,
            "appId": app_id,
            "sessionId": session_id,
            "transportId": transport_id,
            "mediaSessionId": snap.media_session_id,
            "playerState": snap.player_state,
            "title": title,
            "passthrough": is_direct_passthrough,
            "mode": if use_probe_ns { "dashcast" } else { "dmr" },
        });

        let mut active = self.active.lock().await;
        if let Some(prev) = active.take() {
            prev.client.close();
        }
        *active = Some(ActiveSession {
            device,
            client,
            app_id,
            session_id,
            transport_id,
            use_probe_ns,
            passthrough: is_direct_passthrough,
            title,
            rendition,
        });

        Ok(response)
    }

    /// Control active playback (`play`, `pause`, `seek`, `volume`, `mute`, `unmute`, `status`).
    pub async fn control(&self, params: &Value) -> Result<Value, (u16, String)> {
        let action = params
            .get("action")
            .or_else(|| params.get("command"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| (400, "action is required".to_owned()))?;

        let (client, transport_id, use_probe_ns, media_session_id) = {
            let guard = self.active.lock().await;
            let sess = guard
                .as_ref()
                .ok_or_else(|| (404, "No active Chromecast session".to_owned()))?;
            (
                Arc::clone(&sess.client),
                sess.transport_id.clone(),
                sess.use_probe_ns,
                sess.client.media_status().media_session_id.unwrap_or(1),
            )
        };

        match action.as_str() {
            "play" => {
                if use_probe_ns {
                    client
                        .probe_send(&transport_id, &json!({ "type": "play" }))
                        .map_err(|e| (502, e.to_string()))?;
                } else {
                    client
                        .media_play(&transport_id, media_session_id)
                        .await
                        .map_err(|e| (502, e.to_string()))?;
                }
            }
            "pause" => {
                if use_probe_ns {
                    client
                        .probe_send(&transport_id, &json!({ "type": "pause" }))
                        .map_err(|e| (502, e.to_string()))?;
                } else {
                    client
                        .media_pause(&transport_id, media_session_id)
                        .await
                        .map_err(|e| (502, e.to_string()))?;
                }
            }
            "seek" => {
                let pos = params
                    .get("currentTime")
                    .or_else(|| params.get("position"))
                    .or_else(|| params.get("time"))
                    .and_then(Value::as_f64)
                    .filter(|v| v.is_finite() && *v >= 0.0)
                    .ok_or_else(|| (400, "seek requires numeric currentTime".to_owned()))?;
                if use_probe_ns {
                    client
                        .probe_send(
                            &transport_id,
                            &json!({ "type": "seek", "currentTime": pos }),
                        )
                        .map_err(|e| (502, e.to_string()))?;
                } else {
                    client
                        .media_seek(&transport_id, media_session_id, pos)
                        .await
                        .map_err(|e| (502, e.to_string()))?;
                }
            }
            "volume" => {
                let level = params
                    .get("level")
                    .or_else(|| params.get("volume"))
                    .and_then(Value::as_f64)
                    .filter(|v| v.is_finite());
                let muted = params.get("muted").and_then(Value::as_bool);
                if level.is_none() && muted.is_none() {
                    return Err((400, "volume requires level or muted".to_owned()));
                }
                client
                    .set_volume(level, muted)
                    .await
                    .map_err(|e| (502, e.to_string()))?;
            }
            "mute" => {
                client
                    .set_volume(None, Some(true))
                    .await
                    .map_err(|e| (502, e.to_string()))?;
            }
            "unmute" => {
                client
                    .set_volume(None, Some(false))
                    .await
                    .map_err(|e| (502, e.to_string()))?;
            }
            "status" => {
                let _ = client.media_get_status(&transport_id).await;
            }
            other => {
                return Err((400, format!("Unsupported Chromecast action '{other}'")));
            }
        }

        let snap = client.media_status();
        Ok(json!({
            "ok": true,
            "action": action,
            "mediaSessionId": snap.media_session_id,
            "playerState": snap.player_state,
            "currentTime": snap.current_time,
            "duration": snap.duration,
            "volume": snap.volume,
            "muted": snap.muted,
        }))
    }

    /// Stop active Chromecast playback and optionally stop the receiver app session.
    pub async fn stop(&self, params: &Value) -> Result<Value, (u16, String)> {
        let stop_app = params
            .get("stopApp")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let prev = self.active.lock().await.take();
        self.bridge.clear();
        let Some(sess) = prev else {
            return Ok(json!({ "ok": true, "stopped": false }));
        };
        if sess.use_probe_ns {
            let _ = sess
                .client
                .probe_send(&sess.transport_id, &json!({ "type": "stop" }));
        } else if let Some(msid) = sess.client.media_status().media_session_id {
            let _ = sess.client.media_stop(&sess.transport_id, msid).await;
        }
        if stop_app && !sess.session_id.is_empty() {
            let _ = sess.client.stop_app(&sess.session_id).await;
        }
        sess.client.close();
        Ok(json!({
            "ok": true,
            "stopped": true,
            "sessionId": sess.session_id,
            "namespace": NS_MEDIA,
        }))
    }

    /// Close any active CastV2 session cleanly.
    pub async fn close(&self) {
        if let Some(sess) = self.active.lock().await.take() {
            if !sess.session_id.is_empty() {
                let _ = sess.client.stop_app(&sess.session_id).await;
            }
            sess.client.close();
        }
        self.bridge.close().await;
    }
}

#[cfg(test)]
mod tests {
    use simple_dns::ResourceRecord;
    use simple_dns::rdata::{A, PTR, SRV, TXT};

    use super::*;
    use crate::cast::source_resolver::NOT_PLAYABLE_ERROR;

    fn build_googlecast_mdns_reply(
        instance: &str,
        target_host: &str,
        ip: Ipv4Addr,
        port: u16,
        id: &str,
        friendly_name: &str,
        model: &str,
    ) -> Vec<u8> {
        let mut packet = Packet::new_reply(0);
        let svc = Name::new_unchecked(GOOGLECAST_SERVICE_DOMAIN);
        let full = Name::new_unchecked(instance);
        let host = Name::new_unchecked(target_host);

        packet.answers.push(ResourceRecord::new(
            svc,
            CLASS::IN,
            120,
            RData::PTR(PTR(full.clone())),
        ));
        packet.additional_records.push(ResourceRecord::new(
            full.clone(),
            CLASS::IN,
            120,
            RData::SRV(SRV {
                priority: 0,
                weight: 0,
                port,
                target: host.clone(),
            }),
        ));
        let id_kv = format!("id={id}");
        let fn_kv = format!("fn={friendly_name}");
        let md_kv = format!("md={model}");
        let mut txt = TXT::new();
        txt.add_string(&id_kv).unwrap();
        txt.add_string(&fn_kv).unwrap();
        txt.add_string(&md_kv).unwrap();
        packet
            .additional_records
            .push(ResourceRecord::new(full, CLASS::IN, 120, RData::TXT(txt)));
        packet.additional_records.push(ResourceRecord::new(
            host,
            CLASS::IN,
            120,
            RData::A(A {
                address: u32::from(ip),
            }),
        ));
        packet.build_bytes_vec().unwrap()
    }

    #[test]
    fn mdns_googlecast_query_and_reply_parsing() {
        let q = build_mdns_googlecast_query();
        let parsed_q = Packet::parse(&q).expect("valid query");
        assert_eq!(parsed_q.questions.len(), 1);
        assert_eq!(
            parsed_q.questions[0].qname,
            Name::new_unchecked(GOOGLECAST_SERVICE_DOMAIN)
        );

        let reply_gen2 = build_googlecast_mdns_reply(
            "Chromecast-abc._googlecast._tcp.local.",
            "cast-gen2.local.",
            Ipv4Addr::new(192, 168, 8, 152),
            8009,
            "abc123",
            "Living Room TV",
            "Chromecast",
        );
        let devices = parse_mdns_googlecast_packet(&reply_gen2, None);
        assert_eq!(devices.len(), 1);
        assert_eq!(devices[0].id, "abc123");
        assert_eq!(devices[0].name, "Living Room TV");
        assert_eq!(devices[0].host, "192.168.8.152");
        assert_eq!(devices[0].port, 8009);
        assert_eq!(devices[0].profile, DeviceProfile::legacy_cast());

        let reply_ultra = build_googlecast_mdns_reply(
            "Chromecast-Ultra._googlecast._tcp.local.",
            "cast-ultra.local.",
            Ipv4Addr::new(192, 168, 8, 153),
            8009,
            "ultra99",
            "Den TV",
            "Chromecast Ultra",
        );
        let ultra_devs = parse_mdns_googlecast_packet(&reply_ultra, None);
        assert_eq!(ultra_devs.len(), 1);
        assert_eq!(ultra_devs[0].profile, DeviceProfile::ultra_4k());
    }

    #[test]
    fn ssdp_response_parsing() {
        let raw = "HTTP/1.1 200 OK\r\n\
            LOCATION: http://192.168.8.152:8008/ssdp/device-desc.xml\r\n\
            SERVER: Linux/3.8.13+ UPnP/1.0 Portable SDK for UPnP devices/1.6.18\r\n\
            ST: urn:dial-multiscreen-org:service:dial:1\r\n\
            USN: uuid:11223344-5566-7788-99aa-bbccddeeff00::urn:dial-multiscreen-org:service:dial:1\r\n\r\n";
        let dev = parse_ssdp_response(raw, None).expect("parse DIAL SSDP");
        assert_eq!(dev.host, "192.168.8.152");
        assert_eq!(dev.port, 8009);
        assert_eq!(dev.id, "112233445566778899aabbccddeeff00");
        assert_eq!(dev.profile, DeviceProfile::legacy_cast());
    }

    #[tokio::test]
    async fn manager_play_fails_closed_before_load_on_webm_and_hls_for_gen2() {
        let mgr = ChromecastManager::new();
        mgr.register_device(ChromecastDevice {
            id: "gen2-tv".to_owned(),
            name: "Living Room TV".to_owned(),
            host: "192.0.2.10".to_owned(), // TEST-NET unreachable: proves no network attempt happens!
            port: 8009,
            model: "Chromecast".to_owned(),
            profile: DeviceProfile::legacy_cast(),
            online: true,
        });

        let webm_err = mgr
            .play(
                &json!({
                    "deviceId": "gen2-tv",
                    "formats": [
                        {
                            "id": "248",
                            "url": "https://cdn.example/video.webm",
                            "ext": "webm",
                            "vcodec": "vp09.00.40.08",
                            "acodec": "opus",
                            "height": 1080
                        }
                    ]
                }),
                None,
            )
            .await
            .expect_err("WebM-only must fail closed");
        match webm_err {
            ChromecastPlayError::Incompatible {
                error,
                formats,
                profile,
            } => {
                assert_eq!(error, NOT_PLAYABLE_ERROR);
                assert_eq!(formats.len(), 1);
                assert_eq!(*profile, DeviceProfile::legacy_cast());
            }
            other => panic!("expected Incompatible, got {other:?}"),
        }
        assert_eq!(mgr.loads_sent(), 0, "zero LOAD sent for WebM-only");

        let hls_err = mgr
            .play(
                &json!({
                    "deviceId": "gen2-tv",
                    "url": "https://cdn.example/live/playlist.m3u8"
                }),
                None,
            )
            .await
            .expect_err("HLS-only must fail closed");
        assert_eq!(hls_err.status(), 422);
        let body = hls_err.to_json_body();
        assert_eq!(body["error"], NOT_PLAYABLE_ERROR);
        assert!(body["formats"].as_array().is_some_and(|a| !a.is_empty()));
        assert_eq!(mgr.loads_sent(), 0, "zero LOAD sent for HLS-only");
    }

    #[test]
    fn embedded_receiver_assets_match_caf_v3_contract() {
        assert!(RECEIVER_HTML.contains("caf_receiver/v3/cast_receiver_framework.js"));
        assert!(RECEIVER_HTML.contains("/v1/chromecast/receiver.js"));
        assert!(RECEIVER_JS.contains("urn:x-cast:com.peartube.probe"));
        assert!(RECEIVER_JS.contains("opts.skipPlayersLoad = true"));
    }

    #[tokio::test]
    async fn http_routes_serve_receiver_publicly_protect_mutations_and_fail_closed_422() {
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::{Method, Request};
        use hyper_util::client::legacy::Client;
        use hyper_util::rt::TokioExecutor;

        use crate::backend::MissingNode;
        use crate::http::{Api, Options};

        let mgr = Arc::new(ChromecastManager::new());
        mgr.register_device(ChromecastDevice {
            id: "gen2-http".to_owned(),
            name: "Living Room TV".to_owned(),
            host: "192.0.2.20".to_owned(),
            port: 8009,
            model: "Chromecast".to_owned(),
            profile: DeviceProfile::legacy_cast(),
            online: true,
        });

        let api = Arc::new(Api::<MissingNode>::new(Options {
            api_token: Some("secret-token".to_owned()),
            chromecast: Some(Arc::clone(&mgr)),
            ..Options::default()
        }));
        let server = api
            .serve(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("bind http server");
        let base = server.url();
        let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();

        let send = |method: Method, path: &str, token: Option<&str>, body: Option<Value>| {
            let url = format!("{base}{path}");
            let client = client.clone();
            let token = token.map(str::to_owned);
            async move {
                let mut builder = Request::builder().method(method).uri(&url);
                if let Some(t) = token {
                    builder = builder.header("authorization", format!("Bearer {t}"));
                }
                let raw = match body {
                    Some(v) => {
                        builder = builder.header("content-type", "application/json");
                        Bytes::from(v.to_string())
                    }
                    None => Bytes::new(),
                };
                let req = builder.body(Full::new(raw)).unwrap();
                let res = client.request(req).await.unwrap();
                let status = res.status().as_u16();
                let headers = res.headers().clone();
                let bytes = res.into_body().collect().await.unwrap().to_bytes();
                (
                    status,
                    headers,
                    String::from_utf8_lossy(&bytes).into_owned(),
                )
            }
        };

        // 1. Receiver HTML & JS are public GET with CORS even when api_token is set.
        let (st, headers, html) = send(Method::GET, "/v1/chromecast/receiver", None, None).await;
        assert_eq!(st, 200);
        assert_eq!(
            headers
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("*")
        );
        assert!(html.contains("caf_receiver/v3/cast_receiver_framework.js"));

        let (st, headers, js) = send(Method::GET, "/v1/chromecast/receiver.js", None, None).await;
        assert_eq!(st, 200);
        assert_eq!(
            headers
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("*")
        );
        assert!(js.contains("urn:x-cast:com.peartube.probe"));

        // 2. Devices & status endpoints return JSON.
        let (st, _, body) = send(Method::GET, "/v1/chromecast/devices", None, None).await;
        assert_eq!(st, 200);
        let devs: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(devs["devices"].as_array().unwrap().len(), 1);
        assert_eq!(devs["devices"][0]["id"], "gen2-http");

        let (st, _, body) = send(Method::GET, "/v1/chromecast/status", None, None).await;
        assert_eq!(st, 200);
        let status_json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(status_json["connected"], false);
        assert_eq!(status_json["playerState"], "IDLE");

        // 3. Mutations require owner auth when api_token is set.
        let (st, _, _) = send(
            Method::POST,
            "/v1/chromecast/play",
            None,
            Some(json!({ "deviceId": "gen2-http", "url": "https://cdn.example/video.webm" })),
        )
        .await;
        assert_eq!(st, 401);

        // 4. Incompatible WebM-only play returns HTTP 422 with { error, formats, profile } and zero LOAD.
        let (st, _, body) = send(
            Method::POST,
            "/v1/chromecast/play",
            Some("secret-token"),
            Some(json!({
                "deviceId": "gen2-http",
                "formats": [{
                    "id": "248",
                    "url": "https://cdn.example/video.webm",
                    "ext": "webm",
                    "vcodec": "vp09.00.40.08",
                    "acodec": "opus",
                    "height": 1080
                }]
            })),
        )
        .await;
        assert_eq!(st, 422);
        let err_json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(err_json["error"], NOT_PLAYABLE_ERROR);
        assert!(err_json["formats"].as_array().is_some_and(|a| a.len() == 1));
        assert_eq!(err_json["profile"]["maxHeight"], 1080);
        assert_eq!(err_json["profile"]["hls"], false);
        assert_eq!(mgr.loads_sent(), 0);

        // 5. Stop while idle succeeds cleanly.
        let (st, _, body) = send(
            Method::POST,
            "/v1/chromecast/stop",
            Some("secret-token"),
            Some(json!({})),
        )
        .await;
        assert_eq!(st, 200);
        let stop_json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(stop_json["ok"], true);
        assert_eq!(stop_json["stopped"], false);

        server.close().await;
    }

    #[test]
    fn public_passthrough_url_filters_private_and_local_hosts() {
        assert!(is_public_passthrough_url(
            "https://cdn.example.com/movies/film.mp4"
        ));
        assert!(is_public_passthrough_url("http://93.184.216.34/video.mp4"));
        assert!(!is_public_passthrough_url(
            "http://127.0.0.1:8174/v1/blob?key=abc"
        ));
        assert!(!is_public_passthrough_url("http://localhost:8174/v1/blob"));
        assert!(!is_public_passthrough_url(
            "http://192.168.8.50:5555/cc-stream/tok"
        ));
        assert!(!is_public_passthrough_url("http://10.0.0.5/file.mp4"));
        assert!(!is_public_passthrough_url("http://172.16.0.9/file.mp4"));
        assert!(!is_public_passthrough_url("http://169.254.1.1/file.mp4"));
        assert!(!is_public_passthrough_url("http://100.64.0.1/file.mp4"));
        assert!(!is_public_passthrough_url(
            "http://livingroom.local/video.mp4"
        ));
        assert!(!is_public_passthrough_url("http://nas/video.mp4"));
        assert!(!is_public_passthrough_url("file:///tmp/movie.mp4"));
    }

    #[test]
    fn filename_hints_detect_container_codecs_and_height() {
        let mkv = infer_hints_from_filename("Dune.2021.2160p.WEB-DL.H.265.DTS-HD.mkv");
        assert_eq!(mkv.container.as_deref(), Some("mkv"));
        assert_eq!(mkv.vcodec.as_deref(), Some("hevc"));
        assert_eq!(mkv.acodec.as_deref(), Some("dts"));
        assert_eq!(mkv.height, Some(2160));

        let mp4 = infer_hints_from_filename("Big.Buck.Bunny.2008.1080p.WEB-DL.x264.AAC.mp4");
        assert_eq!(mp4.container.as_deref(), Some("mp4"));
        assert_eq!(mp4.vcodec.as_deref(), Some("h264"));
        assert_eq!(mp4.acodec.as_deref(), Some("aac"));
        assert_eq!(mp4.height, Some(1080));
    }

    /// A library file, as the blob server sends it: with no container in its URL or its type.
    async fn serve_library_file(head: &'static [u8]) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    let mut byte = [0u8; 1];
                    if socket.read(&mut byte).await.unwrap_or(0) == 0 {
                        break;
                    }
                    request.push(byte[0]);
                }
                let mut reply = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    head.len()
                )
                .into_bytes();
                if request.starts_with(b"GET") {
                    reply.extend_from_slice(head);
                }
                socket.write_all(&reply).await.expect("send the file");
            }
        });
        format!("http://127.0.0.1:{port}/v1/blob?key=abc")
    }

    /// The whole answer of the LAN bridge to one GET: its head and its body.
    async fn bridge_get(url: &str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let url = url::Url::parse(url).expect("bridge URL");
        let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", url.port().expect("port")))
            .await
            .expect("the bridge listens");
        let request = format!(
            "GET {} HTTP/1.1\r\nhost: tv\r\nconnection: close\r\n\r\n",
            url.path()
        );
        socket.write_all(request.as_bytes()).await.expect("ask");
        let mut answer = Vec::new();
        socket.read_to_end(&mut answer).await.expect("answer");
        String::from_utf8(answer).expect("text")
    }

    /// A cast from an app gives the TV a random URL that names no title. It answers any client
    /// that has it while the cast runs, and `stop` and the next cast end it.
    #[tokio::test]
    async fn a_cast_url_is_random_and_ends_with_the_cast() {
        let mgr = ChromecastManager::new();
        let file = serve_library_file(b"private-title-bytes").await;
        let first = mgr
            .bridge
            .expose_loopback(&file, "127.0.0.1")
            .await
            .expect("expose");
        let token = first.rsplit('/').next().expect("token");
        assert_eq!(token.len(), 32, "16 random bytes");
        assert!(!first.contains("key="));
        assert!(bridge_get(&first).await.ends_with("private-title-bytes"));
        let guess = first.replace(token, &"0".repeat(32));
        assert!(bridge_get(&guess).await.starts_with("HTTP/1.1 404"));

        let second = mgr
            .bridge
            .expose_loopback(&file, "127.0.0.1")
            .await
            .expect("expose");
        assert_ne!(first, second);
        assert!(bridge_get(&first).await.starts_with("HTTP/1.1 404"));
        assert!(bridge_get(&second).await.ends_with("private-title-bytes"));

        mgr.stop(&json!({})).await.expect("stop");
        assert!(bridge_get(&second).await.starts_with("HTTP/1.1 404"));
        mgr.close().await;
    }

    #[tokio::test]
    async fn a_library_matroska_file_is_refused_before_the_tv_is_called() {
        let mgr = ChromecastManager::new();
        mgr.register_device(ChromecastDevice {
            id: "ultra".to_owned(),
            name: "Living Room TV".to_owned(),
            host: "127.0.0.1".to_owned(),
            port: 1, // Nothing listens here: a load that passes the gate ends with 502.
            model: "Chromecast Ultra".to_owned(),
            profile: profile_for_device(Some("Chromecast Ultra"), None, None),
            online: true,
        });
        let mut statuses = Vec::new();
        for head in [
            &b"\x1a\x45\xdf\xa3\x8b\x42\x82\x88matroska"[..],
            &b"\x00\x00\x00\x18ftypisom\x00\x00\x02\x00"[..],
        ] {
            let url = serve_library_file(head).await;
            let err = mgr
                .play(&json!({ "deviceId": "ultra", "url": url }), None)
                .await
                .expect_err("no TV answers");
            statuses.push(err.status());
        }
        assert_eq!(
            statuses,
            [422, 502],
            "Matroska is refused, MP4 goes to the TV"
        );
    }

    #[tokio::test]
    async fn direct_resolver_unwraps_loopback_and_enforces_profile_on_inferred_mkv_hevc() {
        let mgr = ChromecastManager::with_direct_resolver(Arc::new(|url| {
            if url.contains("/v1/external/stream/hevc_mkv") {
                Some(DirectStreamInfo {
                    url: "https://rd.example.com/d/abc/Movie.2024.2160p.HEVC.mkv".to_owned(),
                    content_type: Some("video/x-matroska".to_owned()),
                    filename: Some("Movie.2024.2160p.HEVC.mkv".to_owned()),
                    is_hls: false,
                    ..Default::default()
                })
            } else {
                None
            }
        }));
        mgr.register_device(ChromecastDevice {
            id: "gen2-direct".to_owned(),
            name: "Guest room TV".to_owned(),
            host: "192.0.2.30".to_owned(),
            port: 8009,
            model: "Chromecast".to_owned(),
            profile: DeviceProfile::legacy_cast(),
            online: true,
        });

        // Must fail closed 422 on gen-2 Chromecast because the unwrapped file is 2160p HEVC MKV!
        let err = mgr
            .play(
                &json!({
                    "deviceId": "gen2-direct",
                    "url": "http://127.0.0.1:8174/v1/external/stream/hevc_mkv"
                }),
                None,
            )
            .await
            .expect_err("unwrapped 2160p HEVC MKV must fail closed on gen-2");
        assert_eq!(err.status(), 422);
        assert_eq!(mgr.loads_sent(), 0);
    }

    #[tokio::test]
    async fn discover_stream_token_metadata_resolves_mp4_hls_and_webm_without_false_422() {
        let tok_mp4 = "a".repeat(48);
        let tok_hls = "b".repeat(48);
        let tok_webm = "c".repeat(48);
        let t_mp4 = tok_mp4.clone();
        let t_hls = tok_hls.clone();
        let t_webm = tok_webm.clone();

        let mgr = ChromecastManager::with_direct_resolver(Arc::new(move |url| {
            if url.contains(&t_mp4) {
                Some(DirectStreamInfo {
                    url: "https://cdn.example.com/video.mp4".to_owned(),
                    content_type: Some("video/mp4".to_owned()),
                    filename: None,
                    is_hls: false,
                    container: Some("mp4".to_owned()),
                    vcodec: Some("h264".to_owned()),
                    acodec: Some("aac".to_owned()),
                    height: Some(720),
                    title: Some("Direct MP4 Title".to_owned()),
                    source: Some("youtube".to_owned()),
                    kind: Some("http".to_owned()),
                })
            } else if url.contains(&t_hls) {
                Some(DirectStreamInfo {
                    url: "https://cdn.example.com/chunklist.m3u8".to_owned(),
                    content_type: Some("application/x-mpegURL".to_owned()),
                    filename: None,
                    is_hls: true,
                    container: Some("ts".to_owned()),
                    vcodec: Some("h264".to_owned()),
                    acodec: Some("aac".to_owned()),
                    height: Some(1080),
                    title: Some("Rumble HLS Title".to_owned()),
                    source: Some("rumble".to_owned()),
                    kind: Some("hls-ts".to_owned()),
                })
            } else if url.contains(&t_webm) {
                Some(DirectStreamInfo {
                    url: String::new(),
                    content_type: Some("video/webm".to_owned()),
                    filename: None,
                    is_hls: false,
                    container: Some("webm".to_owned()),
                    vcodec: Some("vp9".to_owned()),
                    acodec: Some("opus".to_owned()),
                    height: Some(1080),
                    title: Some("YouTube WebM Title".to_owned()),
                    source: Some("youtube".to_owned()),
                    kind: Some("virtual-webm".to_owned()),
                })
            } else {
                None
            }
        }));

        let mut fallbacks = HashMap::new();
        let (mp4_cand, mp4_title) = mgr
            .resolve_single_url_candidate(
                &json!({ "url": format!("http://192.168.8.10:8174/v1/discover/stream/{tok_mp4}") }),
                &format!("http://192.168.8.10:8174/v1/discover/stream/{tok_mp4}"),
                None,
                &mut fallbacks,
            )
            .await;
        assert_eq!(mp4_title.as_deref(), Some("Direct MP4 Title"));
        assert_eq!(mp4_cand.url, "https://cdn.example.com/video.mp4");
        let mp4_gen2 = resolve_for_profile(&[mp4_cand], &DeviceProfile::legacy_cast())
            .expect("MP4 token must resolve on gen-2 without 422");
        assert_eq!(mp4_gen2.container, "mp4");
        assert_eq!(mp4_gen2.content_type, "video/mp4");

        let (hls_cand, hls_title) = mgr
            .resolve_single_url_candidate(
                &json!({ "url": format!("/v1/discover/stream/{tok_hls}") }),
                &format!("/v1/discover/stream/{tok_hls}"),
                Some("http://192.168.8.10:8174"),
                &mut fallbacks,
            )
            .await;
        assert_eq!(hls_title.as_deref(), Some("Rumble HLS Title"));
        assert_eq!(hls_cand.url, "https://cdn.example.com/chunklist.m3u8");
        assert!(hls_cand.is_hls);
        let hls_4k =
            resolve_for_profile(std::slice::from_ref(&hls_cand), &DeviceProfile::ultra_4k())
                .expect("HLS token must resolve on 4K without 422");
        assert!(hls_4k.is_hls);
        assert_eq!(hls_4k.content_type, "application/vnd.apple.mpegurl");
        assert!(
            resolve_for_profile(&[hls_cand], &DeviceProfile::legacy_cast()).is_err(),
            "HLS token must still fail closed on gen-2"
        );

        let (webm_cand, webm_title) = mgr
            .resolve_single_url_candidate(
                &json!({ "url": format!("http://127.0.0.1:8174/v1/discover/stream/{tok_webm}") }),
                &format!("http://127.0.0.1:8174/v1/discover/stream/{tok_webm}"),
                None,
                &mut fallbacks,
            )
            .await;
        assert_eq!(webm_title.as_deref(), Some("YouTube WebM Title"));
        assert_eq!(
            webm_cand.url,
            format!("http://127.0.0.1:8174/v1/discover/stream/{tok_webm}")
        );
        assert_eq!(webm_cand.container, "webm");
        assert_eq!(webm_cand.vcodec.as_deref(), Some("vp9"));
        assert_eq!(webm_cand.acodec.as_deref(), Some("opus"));
        assert!(
            resolve_for_profile(
                std::slice::from_ref(&webm_cand),
                &DeviceProfile::legacy_cast()
            )
            .is_err(),
            "VirtualWebm token must not be misclassified as mp4 on gen-2"
        );
        let mut webm_profile = DeviceProfile::ultra_4k();
        webm_profile.containers.push("webm".to_owned());
        let webm_ok = resolve_for_profile(&[webm_cand], &webm_profile)
            .expect("VirtualWebm token must resolve on a WebM-capable profile");
        assert_eq!(webm_ok.container, "webm");
    }
}
