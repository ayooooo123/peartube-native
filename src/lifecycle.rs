//! The line protocol over [`crate::app::App`]: `worklet/worker.js`'s wire format.
//!
//! Mobile and relay hosts hand the backend newline-delimited JSON and read lines back. Everything
//! a line can ask for is a typed [`App`] method (a cast call, a function of [`crate::app`] over
//! the app's cast controller); this module only decodes the params into the method's request,
//! routes the call into the loop or beside it, and serializes its reply.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::app::{self, App, AppEvent};
use crate::diagnostics::{self, Level};
use crate::ipc::{self, Incoming};
use crate::node::Node;
use crate::node::api::{
    ApiServer, Cast, CastFactory, Clock, LanFactory, NodeFactory, PairAcceptOptions, SourceSpec,
};
use crate::protocol;

/// A call that runs beside the app loop and answers when it ends.
pub(crate) type Pending = Pin<Box<dyn Future<Output = Result<Value, String>> + Send>>;

/// A call as the loop runs it: answered there, or started there and answered beside it.
pub(crate) enum Reply {
    Ready(Result<Value, String>),
    /// `worker.js` runs every call but `serial`'s outside it: a write from a device with no grant
    /// waits for one with no limit (app #871) while suspend, resume and every other call go on.
    /// The update a call asks for as it ends reaches the loop on the app's `changes`.
    Pending(Pending),
}

/// Handle one input line; answers with the request's id and reply when the input was a request.
///
/// The host writes the events the app emitted, in order, ahead of a ready reply.
pub(crate) async fn input<N, F, C, L, A, K>(
    app: &mut App<N, F, C, L, A, K>,
    line: &str,
) -> Option<(Option<Value>, Reply)>
where
    N: Node + 'static,
    F: NodeFactory<Node = N> + 'static,
    C: Clock + 'static,
    L: LanFactory<N> + 'static,
    A: ApiServer<N> + 'static,
    K: CastFactory<N> + 'static,
{
    match ipc::decode(line) {
        Incoming::Malformed => {
            app.fatal("Malformed message from app");
            None
        }
        Incoming::Event(event) => {
            app.host_event(event).await;
            None
        }
        Incoming::Request { id, method, params } => {
            Some((id, begin(app, &method_name(&method), params).await))
        }
    }
}

/// One event as the line a JSON host reads.
pub(crate) fn event_line(event: &AppEvent) -> Option<String> {
    serde_json::to_string(event).ok().map(|line| line + "\n")
}

/// A call still running after this long is named in the diagnostics log (`SLOW_CALL_MS`).
const SLOW_CALL: Duration = Duration::from_secs(15);

/// The id of a `diagnostics` request line: hosts answer it beside the app loop, as `worker.js`
/// answers it outside `serial`.
pub(crate) fn diagnostics_request(line: &str) -> Option<Option<Value>> {
    // Every other line is parsed once, by the loop.
    if !line.contains("diagnostics") {
        return None;
    }
    match ipc::decode(line) {
        Incoming::Request { id, method, .. } if method == "diagnostics" => Some(id),
        _ => None,
    }
}

/// One call, to its end: a call beside the loop is awaited here, as a test drives an app.
#[cfg(test)]
pub(crate) async fn call<N, F, C, L, A, K>(
    app: &mut App<N, F, C, L, A, K>,
    method: &str,
    params: Value,
) -> Result<Value, String>
where
    N: Node + 'static,
    F: NodeFactory<Node = N> + 'static,
    C: Clock + 'static,
    L: LanFactory<N> + 'static,
    A: ApiServer<N> + 'static,
    K: CastFactory<N> + 'static,
{
    match begin(app, method, params).await {
        Reply::Ready(reply) => reply,
        Reply::Pending(call) => call.await,
    }
}

/// The calls `worker.js` runs inside `serial`: the loop runs them to their end, and no call
/// after them starts before they ended. Suspend, resume and close are the host's own commands.
pub(crate) const SERIAL: [&str; 3] = ["init", "start", "receiverStart"];

/// The calls that also run to their end in the loop, though `worker.js` runs them outside
/// `serial`: the port locks the vault when the host suspends and then refuses them, so one the
/// host sent before `suspend` must end before the suspend runs (`PARITY.md`, vault keys across
/// suspend).
pub(crate) const VAULT_KEYS: [&str; 2] = ["vaultSetup", "vaultUnlock"];

/// One call as the loop runs it. A method of [`SERIAL`] or [`VAULT_KEYS`] runs there to its end;
/// every other call starts there and ends beside the loop, as `worker.js` runs it outside
/// `serial`, so suspend, resume and every other call go on while it waits: a channel write from a
/// device with no grant waits for one with no limit (app #871), a pairing join looks for its
/// inviter. The backend goes on once the call ran up to its first wait (`answer_or_start`), as
/// `worker.js` runs each call up to its first pending `await` before the next: a `vaultLock`
/// sent before a `start` has locked the vault that start reads.
///
/// A cast call first takes the app's cast controller in the loop ([`App::cast_for`]), as a sender
/// turns LAN discovery on there; the call itself then runs beside the loop.
pub(crate) async fn begin<N, F, C, L, A, K>(
    app: &mut App<N, F, C, L, A, K>,
    method: &str,
    params: Value,
) -> Reply
where
    N: Node + 'static,
    F: NodeFactory<Node = N> + 'static,
    C: Clock + 'static,
    L: LanFactory<N> + 'static,
    A: ApiServer<N> + 'static,
    K: CastFactory<N> + 'static,
{
    if SERIAL.contains(&method) || VAULT_KEYS.contains(&method) {
        return Reply::Ready(traced(method.to_owned(), dispatch(app, method, params)).await);
    }
    if let Some(on_lan) = cast_step(method, &params) {
        return match boxed(&mut *app, |app| app.cast_for(on_lan)).await {
            Ok(cast) => start_cast(method, params, cast),
            Err(error) => failed(method, error),
        };
    }
    start_beside(app, method, params)
}

/// Whether `method` takes the cast controller first, and whether it turns LAN discovery on
/// (`castOnLan`) as it does.
fn cast_step(method: &str, params: &Value) -> Option<bool> {
    match method {
        "castPair" | "castPlay" | "castAttach" => Some(true),
        "castStatus" | "castRemove" | "castControl" | "castStop" | "receiverReportState" => {
            Some(false)
        }
        "openUri" => params
            .get("uri")
            .and_then(Value::as_str)
            .is_some_and(|uri| {
                matches!(
                    protocol::parse_uri(uri),
                    Ok(protocol::ParsedUri::Receiver { .. })
                )
            })
            .then_some(false),
        _ => None,
    }
}

/// A cast call, beside the loop with the controller [`begin`] took for it.
#[inline(never)]
fn start_cast(method: &str, params: Value, cast: Arc<dyn Cast>) -> Reply {
    match method {
        "castStatus" => beside(method, Ok(boxed(cast, app::cast_status))),
        "castPair" => beside(method, Ok(boxed(cast, |cast| app::cast_pair(cast, params)))),
        "castRemove" => beside(
            method,
            decode(params).map(|request| boxed(cast, |cast| app::cast_remove(cast, request))),
        ),
        "castPlay" => beside(method, Ok(boxed(cast, |cast| app::cast_play(cast, params)))),
        "castAttach" => beside(
            method,
            Ok(boxed(cast, |cast| app::cast_attach(cast, params))),
        ),
        "castControl" => beside(
            method,
            Ok(boxed(cast, |cast| app::cast_control(cast, params))),
        ),
        "castStop" => beside(method, Ok(boxed(cast, |cast| app::cast_stop(cast, params)))),
        "receiverReportState" => beside(
            method,
            Ok(boxed(cast, |cast| app::receiver_report_state(cast, params))),
        ),
        "openUri" => beside(
            method,
            decode(params)
                .map(|request| boxed(cast, |cast| app::pair_receiver_link(cast, request))),
        ),
        other => failed(method, format!("Unknown method {other}")),
    }
}

/// A call that runs beside the loop: every method but those of [`SERIAL`] and [`VAULT_KEYS`] and
/// the cast calls.
///
/// Every call polls `begin`, and a debug build gives a frame a slot for each temporary built in
/// it: built in `begin`, these futures overflowed the loop thread's stack. So they are built in
/// this frame, which ends before the call runs, and each is boxed where it is made.
#[inline(never)]
fn start_beside<N, F, C, L, A, K>(
    app: &mut App<N, F, C, L, A, K>,
    method: &str,
    params: Value,
) -> Reply
where
    N: Node + 'static,
    F: NodeFactory<Node = N> + 'static,
    C: Clock + 'static,
    L: LanFactory<N> + 'static,
    A: ApiServer<N> + 'static,
    K: CastFactory<N> + 'static,
{
    if method == "registerExternalLegacyDirs" {
        return beside(
            method,
            request(params, app, |app, request| {
                app.register_external_legacy_dirs(request)
            }),
        );
    }
    let app = &*app;
    match method {
        "normalizeSettings" => beside(
            method,
            request(params, app, |app, request| app.normalize_settings(request)),
        ),
        "status" => beside(method, Ok(boxed(app, |app| app.status()))),
        "diagnostics" => beside(
            method,
            Ok(boxed(app, |app| {
                let report = app.diagnostics();
                async move { Ok::<_, String>(report.await) }
            })),
        ),
        "search" => beside(
            method,
            request(params, app, |app, request| app.search(request)),
        ),
        "searchGlobal" => beside(
            method,
            request(params, app, |app, request| app.search_global(request)),
        ),
        "focusSource" => beside(
            method,
            request(params, app, |app, request| app.focus_source(request)),
        ),
        "setPlayerActive" => beside(
            method,
            request(params, app, |app, request| app.set_player_active(request)),
        ),
        "warm" => beside(
            method,
            request(params, app, |app, request| app.warm(request)),
        ),
        "addSource" => beside(
            method,
            request(params, app, |app, spec: SourceSpec| app.add_source(spec)),
        ),
        "removeSource" => beside(
            method,
            request(params, app, |app, request| app.remove_source(request)),
        ),
        "remove" => beside(
            method,
            request(params, app, |app, request| app.remove_entry(request)),
        ),
        "identity" => beside(
            method,
            request(params, app, |app, request| app.identity(request)),
        ),
        "ensureVault" => beside(method, Ok(boxed(app, |app| app.ensure_vault()))),
        "vaultStatus" => beside(method, Ok(boxed(app, |app| app.vault_status()))),
        "vaultLock" => beside(method, Ok(boxed(app, |app| app.vault_lock()))),
        "vaultAddSlot" => beside(method, Ok(boxed(app, |app| app.vault_add_slot(params)))),
        "vaultRemoveSlot" => beside(
            method,
            request(params, app, |app, request| app.vault_remove_slot(request)),
        ),
        "vaultSealPending" => beside(
            method,
            request(params, app, |app, request| app.vault_seal_pending(request)),
        ),
        "accountSyncStatus" => beside(method, Ok(boxed(app, |app| app.account_sync_status()))),
        "accountState" => beside(method, Ok(boxed(app, |app| app.account_state()))),
        "accountPut" => beside(
            method,
            request(params, app, |app, request| app.account_put(request)),
        ),
        "accountDelete" => beside(
            method,
            request(params, app, |app, request| app.account_delete(request)),
        ),
        "pairStart" => beside(
            method,
            request(params, app, |app, request| app.pair_start(request)),
        ),
        "pairCancel" => beside(
            method,
            request(params, app, |app, request| app.pair_cancel(request)),
        ),
        "pairStatus" => beside(method, Ok(boxed(app, |app| app.pair_status()))),
        "pairApprove" => beside(
            method,
            request(params, app, |app, request| app.pair_approve(request)),
        ),
        "pairDeny" => beside(
            method,
            request(params, app, |app, request| app.pair_deny(request)),
        ),
        "pairJoin" => beside(
            method,
            request(params, app, |app, request| app.pair_join(request)),
        ),
        "pairAccept" => {
            let options = PairAcceptOptions::from_value(&params);
            beside(method, Ok(boxed(app, |app| app.pair_accept(options))))
        }
        "migrateLocalLibrary" => beside(
            method,
            request(params, app, |app, request| {
                app.migrate_local_library(request)
            }),
        ),
        "reclaimLegacyStorage" => beside(
            method,
            request(params, app, |app, request| {
                app.reclaim_legacy_storage(request)
            }),
        ),
        "stagedCopies" => beside(
            method,
            request(params, app, |app, request| app.staged_copies(request)),
        ),
        "generateRecoveryPhrase" => beside(
            method,
            request(params, app, |app, request| {
                std::future::ready(app.generate_recovery_phrase(request))
            }),
        ),
        "claimDevice" => beside(
            method,
            request(params, app, |app, request| app.claim_device(request)),
        ),
        "revokeWriter" => beside(
            method,
            request(params, app, |app, request| app.revoke_writer(request)),
        ),
        "renameWriter" => beside(
            method,
            request(params, app, |app, request| app.rename_writer(request)),
        ),
        "rotateEpoch" => beside(method, Ok(boxed(app, |app| app.rotate_epoch()))),
        "clearCache" => beside(
            method,
            request(params, app, |app, request| app.clear_cache(request)),
        ),
        "removeSavedMedia" => beside(
            method,
            request(params, app, |app, request| app.remove_saved_media(request)),
        ),
        "pin" => beside(
            method,
            request(params, app, |app, request| app.pin(request)),
        ),
        "pins" => beside(method, Ok(boxed(app, |app| app.pins()))),
        "storageBreakdown" => beside(method, Ok(boxed(app, |app| app.storage_breakdown()))),
        "setCacheMax" => beside(
            method,
            request(params, app, |app, request| app.set_cache_max(request)),
        ),
        "openUri" => beside(
            method,
            request(params, app, |app, request| app.open_uri(request)),
        ),
        other => failed(method, format!("Unknown method {other}")),
    }
}

/// A call that runs beside the loop: `call`, or the decode error it failed with.
fn beside<T, W>(method: &str, call: Result<Pin<Box<W>>, String>) -> Reply
where
    T: Serialize,
    W: Future<Output = Result<T, String>> + Send + 'static,
{
    Reply::Pending(Box::pin(traced(method.to_owned(), async move {
        value(call?.await)
    })))
}

/// A call that failed before it started, answered as one that ran beside the loop.
fn failed(method: &str, error: String) -> Reply {
    Reply::Pending(Box::pin(traced(
        method.to_owned(),
        std::future::ready(Err(error)),
    )))
}

/// `traced(method, fn)`: one call, with a log event when it fails or is still running after
/// [`SLOW_CALL`]. Params are never logged: they carry seeds, vault keys and settings.
async fn traced(
    method: String,
    reply: impl Future<Output = Result<Value, String>>,
) -> Result<Value, String> {
    let slow = {
        let method = method.clone();
        tokio::spawn(async move {
            tokio::time::sleep(SLOW_CALL).await;
            diagnostics::event(
                Level::Warn,
                "rpc",
                "call still running",
                Some(json!({ "method": method, "ms": SLOW_CALL.as_millis() as u64 })),
            );
        })
    };
    let reply = reply.await;
    slow.abort();
    if let Err(error) = &reply {
        diagnostics::event(
            Level::Warn,
            "rpc",
            "call failed",
            Some(json!({ "method": method, "error": error })),
        );
    }
    reply
}

/// The methods of [`SERIAL`] and [`VAULT_KEYS`], run to their end in the loop.
async fn dispatch<N, F, C, L, A, K>(
    app: &mut App<N, F, C, L, A, K>,
    method: &str,
    params: Value,
) -> Result<Value, String>
where
    N: Node + 'static,
    F: NodeFactory<Node = N> + 'static,
    C: Clock + 'static,
    L: LanFactory<N> + 'static,
    A: ApiServer<N> + 'static,
    K: CastFactory<N> + 'static,
{
    match method {
        "init" => with(params, app, |app, request| app.init(request)).await,
        "start" => with(params, app, |app, request| app.start(request)).await,
        "receiverStart" => with(params, app, |app, request| app.receiver_start(request)).await,
        "vaultSetup" => value(boxed(&*app, |app| app.vault_setup(params)).await),
        "vaultUnlock" => value(boxed(&*app, |app| app.vault_unlock(params)).await),
        other => Err(format!("Unknown method {other}")),
    }
}

/// `make(subject, request)`'s future for the request decoded from `params`, built and boxed by
/// [`boxed`].
fn request<S, T, W>(
    params: Value,
    subject: S,
    make: impl FnOnce(S, T) -> W,
) -> Result<Pin<Box<W>>, String>
where
    T: DeserializeOwned,
    W: Future,
{
    let request = decode(params)?;
    Ok(boxed(subject, move |subject| make(subject, request)))
}

/// A method that takes `T` decoded from `params`, its future built and boxed by [`boxed`].
async fn with<S, T, R, W>(
    params: Value,
    subject: S,
    make: impl FnOnce(S, T) -> W,
) -> Result<Value, String>
where
    T: DeserializeOwned,
    R: Serialize,
    W: Future<Output = Result<R, String>>,
{
    let request = decode(params)?;
    value(boxed(subject, move |subject| make(subject, request)).await)
}

/// `make(subject)`'s future, built in this frame and boxed. A debug build gives the frame that
/// builds a future a slot of its full size, one for each method in `dispatch`: built there, they
/// gave that frame over 500 KB, and every call holds it under the method on the loop thread's
/// stack.
#[inline(never)]
fn boxed<S, W: Future>(subject: S, make: impl FnOnce(S) -> W) -> Pin<Box<W>> {
    Box::pin(make(subject))
}

/// The params of a call, decoded into the method's request; a missing object is an empty one.
fn decode<T: DeserializeOwned>(params: Value) -> Result<T, String> {
    let params = match params {
        Value::Null => Value::Object(serde_json::Map::new()),
        params => params,
    };
    serde_json::from_value(params).map_err(|error| error.to_string())
}

/// A typed reply as the value the line protocol carries.
fn value<T: Serialize>(reply: Result<T, String>) -> Result<Value, String> {
    reply.and_then(|reply| serde_json::to_value(reply).map_err(|error| error.to_string()))
}

/// The method name as the app sent it, as `String(msg.method)` would print it.
fn method_name(method: &Value) -> String {
    match method {
        Value::String(name) => name.clone(),
        Value::Null => "undefined".to_owned(),
        other => other.to_string(),
    }
}
