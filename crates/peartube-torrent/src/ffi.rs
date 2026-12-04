use std::ffi::{CStr, CString, c_char, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::io::AsyncReadExt;
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

use crate::config::{ResolveOpts, TorrentEngineConfig};
use crate::engine::TorrentEngine;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        let workers = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(4, 8));
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .enable_all()
            .build()
            .expect("peartube-torrent tokio runtime")
    })
}

pub struct PtBtEngine {
    engine: Arc<TorrentEngine>,
}

pub struct PtBtCancel {
    tripped: AtomicBool,
    token: CancellationToken,
}

pub type PtBtJsonCb =
    extern "C" fn(ctx: *mut c_void, status: i32, err: *const c_char, json: *const c_char);
pub type PtBtBytesCb =
    extern "C" fn(ctx: *mut c_void, status: i32, err: *const c_char, data: *const u8, len: usize);

#[derive(Clone, Copy)]
struct SendCtx(*mut c_void);
impl SendCtx {
    fn ptr(self) -> *mut c_void {
        self.0
    }
}
unsafe impl Send for SendCtx {}
unsafe impl Sync for SendCtx {}

unsafe fn read_c_str(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    Some(
        unsafe { CStr::from_ptr(ptr) }
            .to_string_lossy()
            .into_owned(),
    )
}

fn into_c_string(s: &str) -> *mut c_char {
    let clean: String = s.chars().filter(|&c| c != '\0').collect();
    CString::new(clean).map_or(ptr::null_mut(), CString::into_raw)
}

fn invoke_json_cb(
    cb: Option<PtBtJsonCb>,
    ctx: *mut c_void,
    status: i32,
    err: Option<&str>,
    json: Option<&str>,
) {
    let Some(cb) = cb else {
        return;
    };
    let err_c = err.and_then(|s| CString::new(s.replace('\0', "")).ok());
    let json_c = json.and_then(|s| CString::new(s.replace('\0', "")).ok());
    let err_ptr = err_c.as_ref().map_or(ptr::null(), |c| c.as_ptr());
    let json_ptr = json_c.as_ref().map_or(ptr::null(), |c| c.as_ptr());
    cb(ctx, status, err_ptr, json_ptr);
}

fn invoke_bytes_cb(
    cb: Option<PtBtBytesCb>,
    ctx: *mut c_void,
    status: i32,
    err: Option<&str>,
    data: &[u8],
) {
    let Some(cb) = cb else {
        return;
    };
    let err_c = err.and_then(|s| CString::new(s.replace('\0', "")).ok());
    let err_ptr = err_c.as_ref().map_or(ptr::null(), |c| c.as_ptr());
    let ptr = if data.is_empty() {
        ptr::null()
    } else {
        data.as_ptr()
    };
    cb(ctx, status, err_ptr, ptr, data.len());
}

/// # Safety
/// `config_json` must be null or a valid nul-terminated UTF-8 C string pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_create(config_json: *const c_char) -> *mut PtBtEngine {
    let res = catch_unwind(AssertUnwindSafe(|| {
        let cfg = match unsafe { read_c_str(config_json) } {
            Some(text) if !text.trim().is_empty() => {
                serde_json::from_str::<TorrentEngineConfig>(&text).ok()?
            }
            _ => TorrentEngineConfig::default(),
        };
        let engine = runtime().block_on(TorrentEngine::new(cfg)).ok()?;
        Some(Box::into_raw(Box::new(PtBtEngine { engine })))
    }));
    res.ok().flatten().unwrap_or(ptr::null_mut())
}

/// # Safety
/// `engine` must be a valid pointer returned by `pt_bt_create` (or null), `config_json` must be
/// null or a valid nul-terminated C string, and `out_err` must be null or a valid writable pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_update_config(
    engine: *mut PtBtEngine,
    config_json: *const c_char,
    out_err: *mut *mut c_char,
) -> i32 {
    let res = catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            if !out_err.is_null() {
                unsafe { *out_err = into_c_string("null engine") };
            }
            return 400;
        }
        let Some(text) = (unsafe { read_c_str(config_json) }) else {
            if !out_err.is_null() {
                unsafe { *out_err = into_c_string("null config_json") };
            }
            return 400;
        };
        let cfg = match serde_json::from_str::<TorrentEngineConfig>(&text) {
            Ok(c) => c,
            Err(e) => {
                if !out_err.is_null() {
                    unsafe { *out_err = into_c_string(&e.to_string()) };
                }
                return 400;
            }
        };
        let eng = unsafe { &*engine };
        match runtime().block_on(eng.engine.update_config(cfg)) {
            Ok(()) => 0,
            Err(e) => {
                if !out_err.is_null() {
                    unsafe { *out_err = into_c_string(&e.to_string()) };
                }
                500
            }
        }
    }));
    res.unwrap_or(500)
}

/// # Safety
/// `engine` must be null or a valid pointer returned by `pt_bt_create`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_status(engine: *mut PtBtEngine) -> *mut c_char {
    let res = catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            return ptr::null_mut();
        }
        let eng = unsafe { &*engine };
        let st = eng.engine.status();
        serde_json::to_string(&st)
            .map(|s| into_c_string(&s))
            .unwrap_or(ptr::null_mut())
    }));
    res.unwrap_or(ptr::null_mut())
}

/// # Safety
/// `engine` must be null or a valid pointer returned by `pt_bt_create`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_http_port(engine: *mut PtBtEngine) -> u16 {
    let res = catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            return 0;
        }
        let eng = unsafe { &*engine };
        eng.engine.http_port().unwrap_or(0)
    }));
    res.unwrap_or(0)
}

#[unsafe(no_mangle)]
pub extern "C" fn pt_bt_cancel_new() -> *mut PtBtCancel {
    let res = catch_unwind(|| {
        Box::into_raw(Box::new(PtBtCancel {
            tripped: AtomicBool::new(false),
            token: CancellationToken::new(),
        }))
    });
    res.unwrap_or(ptr::null_mut())
}

/// # Safety
/// `cancel` must be null or a valid pointer returned by `pt_bt_cancel_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_cancel_trip(cancel: *mut PtBtCancel) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !cancel.is_null() {
            let c = unsafe { &*cancel };
            c.tripped.store(true, Ordering::Release);
            c.token.cancel();
        }
    }));
}

/// # Safety
/// `cancel` must be null or a live pointer returned by `pt_bt_cancel_new` not yet freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_cancel_free(cancel: *mut PtBtCancel) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !cancel.is_null() {
            unsafe { drop(Box::from_raw(cancel)) };
        }
    }));
}

/// # Safety
/// `engine` must be null or a valid `PtBtEngine` pointer; `magnet` and `opts_json` must be null
/// or valid nul-terminated C strings; `cancel` must be null or valid; `ctx` must remain valid
/// if dereferenced by `cb`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_resolve_magnet_async(
    engine: *mut PtBtEngine,
    magnet: *const c_char,
    opts_json: *const c_char,
    cancel: *mut PtBtCancel,
    cb: Option<PtBtJsonCb>,
    ctx: *mut c_void,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            invoke_json_cb(cb, ctx, 400, Some("null engine"), None);
            return;
        }
        let Some(magnet_str) = (unsafe { read_c_str(magnet) }) else {
            invoke_json_cb(cb, ctx, 400, Some("null magnet"), None);
            return;
        };
        let opts = match unsafe { read_c_str(opts_json) } {
            Some(text) if !text.trim().is_empty() => {
                match serde_json::from_str::<ResolveOpts>(&text) {
                    Ok(o) => o,
                    Err(e) => {
                        invoke_json_cb(cb, ctx, 400, Some(&e.to_string()), None);
                        return;
                    }
                }
            }
            _ => ResolveOpts::default(),
        };
        let cancel_tok = if cancel.is_null() {
            CancellationToken::new()
        } else {
            let c = unsafe { &*cancel };
            if c.tripped.load(Ordering::Acquire) {
                invoke_json_cb(cb, ctx, 499, Some("cancelled"), None);
                return;
            }
            c.token.clone()
        };

        let eng = Arc::clone(unsafe { &(&*engine).engine });
        let send_ctx = SendCtx(ctx);
        runtime().spawn(async move {
            let send_ctx = send_ctx;
            tokio::select! {
                _ = eng.shutdown_token().cancelled() => {
                    invoke_json_cb(cb, send_ctx.ptr(), 499, Some("BitTorrent engine closed"), None);
                }
                _ = cancel_tok.cancelled() => {
                    invoke_json_cb(cb, send_ctx.ptr(), 499, Some("cancelled"), None);
                }
                res = eng.resolve_magnet(&magnet_str, opts) => {
                    match res {
                        Ok(session) => {
                            let json = serde_json::to_string(&session).unwrap_or_default();
                            invoke_json_cb(cb, send_ctx.ptr(), 0, None, Some(&json));
                        }
                        Err(e) => {
                            invoke_json_cb(cb, send_ctx.ptr(), 502, Some(&e.to_string()), None);
                        }
                    }
                }
            }
        });
    }));
}

/// # Safety
/// `engine` must be null or a valid `PtBtEngine` pointer; `session_id` must be null or a valid
/// nul-terminated C string; `cancel` must be null or valid; `ctx` must remain valid if
/// dereferenced by `cb`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_read_range_async(
    engine: *mut PtBtEngine,
    session_id: *const c_char,
    start: u64,
    end_inclusive: u64,
    cancel: *mut PtBtCancel,
    cb: Option<PtBtBytesCb>,
    ctx: *mut c_void,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            invoke_bytes_cb(cb, ctx, 400, Some("null engine"), &[]);
            return;
        }
        let Some(sid) = (unsafe { read_c_str(session_id) }) else {
            invoke_bytes_cb(cb, ctx, 400, Some("null session_id"), &[]);
            return;
        };
        let cancel_tok = if cancel.is_null() {
            CancellationToken::new()
        } else {
            let c = unsafe { &*cancel };
            if c.tripped.load(Ordering::Acquire) {
                invoke_bytes_cb(cb, ctx, 499, Some("cancelled"), &[]);
                return;
            }
            c.token.clone()
        };

        let eng = Arc::clone(unsafe { &(&*engine).engine });
        let send_ctx = SendCtx(ctx);
        runtime().spawn(async move {
            let send_ctx = send_ctx;
            let fut = async {
                let mut reader = eng.open_range_stream(&sid, start, end_inclusive).await?;
                let mut out = Vec::with_capacity((end_inclusive - start + 1) as usize);
                reader.read_to_end(&mut out).await?;
                anyhow::Ok(out)
            };
            tokio::select! {
                _ = eng.shutdown_token().cancelled() => {
                    invoke_bytes_cb(cb, send_ctx.ptr(), 499, Some("BitTorrent engine closed"), &[]);
                }
                _ = cancel_tok.cancelled() => {
                    invoke_bytes_cb(cb, send_ctx.ptr(), 499, Some("cancelled"), &[]);
                }
                res = fut => match res {
                    Ok(bytes) => invoke_bytes_cb(cb, send_ctx.ptr(), 0, None, &bytes),
                    Err(e) => invoke_bytes_cb(cb, send_ctx.ptr(), 502, Some(&e.to_string()), &[]),
                }
            }
        });
    }));
}

/// # Safety
/// `engine` must be null or a valid `PtBtEngine` pointer; `session_id` must be null or a valid
/// nul-terminated C string; `ctx` must remain valid if dereferenced by `cb`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_release_session_async(
    engine: *mut PtBtEngine,
    session_id: *const c_char,
    cb: Option<PtBtJsonCb>,
    ctx: *mut c_void,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if engine.is_null() {
            invoke_json_cb(cb, ctx, 400, Some("null engine"), None);
            return;
        }
        let Some(sid) = (unsafe { read_c_str(session_id) }) else {
            invoke_json_cb(cb, ctx, 400, Some("null session_id"), None);
            return;
        };
        let eng = Arc::clone(unsafe { &(&*engine).engine });
        let send_ctx = SendCtx(ctx);
        runtime().spawn(async move {
            let send_ctx = send_ctx;
            tokio::select! {
                _ = eng.shutdown_token().cancelled() => {
                    invoke_json_cb(cb, send_ctx.ptr(), 499, Some("BitTorrent engine closed"), None);
                }
                res = eng.release_session(&sid) => match res {
                    Ok(()) => invoke_json_cb(cb, send_ctx.ptr(), 0, None, Some(r#"{"ok":true}"#)),
                    Err(e) => invoke_json_cb(cb, send_ctx.ptr(), 500, Some(&e.to_string()), None),
                }
            }
        });
    }));
}

/// # Safety
/// `s` must be null or a pointer previously returned by `pt_bt_*` via `CString::into_raw`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_string_free(s: *mut c_char) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !s.is_null() {
            unsafe { drop(CString::from_raw(s)) };
        }
    }));
}

/// # Safety
/// `engine` must be null or a live pointer returned by `pt_bt_create` not yet destroyed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pt_bt_destroy(engine: *mut PtBtEngine) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !engine.is_null() {
            let boxed = unsafe { Box::from_raw(engine) };
            runtime().block_on(boxed.engine.shutdown());
        }
    }));
}
