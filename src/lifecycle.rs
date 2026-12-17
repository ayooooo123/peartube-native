//! The line protocol over [`crate::app::App`]: `worklet/worker.js`'s wire format.
//!
//! Mobile and relay hosts hand the backend newline-delimited JSON and read lines back. Everything
//! a line can ask for is a typed [`App`] method; this module only decodes the params into the
//! method's request and serializes its reply.

use std::pin::Pin;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::app::{App, AppEvent};
use crate::diagnostics::{self, Level};
use crate::ipc::{self, Incoming};
use crate::node::Node;
use crate::node::api::{
    ApiServer, CastFactory, Clock, LanFactory, NodeFactory, PairAcceptOptions, SourceSpec,
};

/// A write that runs beside the app loop and answers when it ends.
pub(crate) type Pending = Pin<Box<dyn Future<Output = Result<Value, String>> + Send>>;

/// A call as the loop runs it: answered there, or started there and answered beside it.
pub(crate) enum Reply {
    Ready(Result<Value, String>),
    /// `worker.js` runs node writes outside `serial`: a write from a device with no grant waits
    /// for one with no limit (app #871) while suspend, resume and every other call go on. The
    /// loop calls [`App::changed`] once it ends, the update the write's `notify` asks for.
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

/// One call, to its end: a pending write is awaited here, as a test drives an app.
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
        Reply::Pending(write) => {
            let reply = write.await;
            app.changed();
            reply
        }
    }
}

/// One call as the loop runs it. The worker methods whose channel write can wait for a grant with
/// no limit (app #871) run outside `serial` in `worker.js` and `node-methods.js`: they start here
/// and end beside the loop, so suspend, resume and every other call go on meanwhile.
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
    match start_beside(app, method, params) {
        Ok(reply) => reply,
        Err(params) => Reply::Ready(traced(method.to_owned(), dispatch(app, method, params)).await),
    }
}

/// The reply of a call that runs beside the loop, or `params` back for any other method.
///
/// Every call polls `begin`, and a debug build gives its frame a slot for each temporary built
/// in it: built there, these write futures overflowed the loop thread's stack. So they are built
/// in this frame, which ends before `dispatch` runs, and each is boxed where it is made.
#[inline(never)]
fn start_beside<N, F, C, L, A, K>(
    app: &App<N, F, C, L, A, K>,
    method: &str,
    params: Value,
) -> Result<Reply, Value>
where
    N: Node + 'static,
    F: NodeFactory<Node = N> + 'static,
    C: Clock + 'static,
    L: LanFactory<N> + 'static,
    A: ApiServer<N> + 'static,
    K: CastFactory<N> + 'static,
{
    Ok(match method {
        "remove" => beside(
            method,
            decode(params).map(|request| Box::pin(app.remove_entry(request))),
        ),
        "revokeWriter" => beside(
            method,
            decode(params).map(|request| Box::pin(app.revoke_writer(request))),
        ),
        "renameWriter" => beside(
            method,
            decode(params).map(|request| Box::pin(app.rename_writer(request))),
        ),
        "rotateEpoch" => beside(method, Ok(Box::pin(app.rotate_epoch()))),
        "claimDevice" => beside(
            method,
            decode(params).map(|request| Box::pin(app.claim_device(request))),
        ),
        "migrateLocalLibrary" => beside(
            method,
            decode(params).map(|request| Box::pin(app.migrate_local_library(request))),
        ),
        _ => return Err(params),
    })
}

/// A call that runs beside the loop: `write`, or the decode error it failed with.
fn beside<T, W>(method: &str, write: Result<Pin<Box<W>>, String>) -> Reply
where
    T: Serialize,
    W: Future<Output = Result<T, String>> + Send + 'static,
{
    Reply::Pending(Box::pin(traced(method.to_owned(), async move {
        value(write?.await)
    })))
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
        "normalizeSettings" => {
            with(params, app, |app, request| app.normalize_settings(request)).await
        }
        "status" => value(boxed(app, |app| app.status()).await),
        "diagnostics" => Ok(boxed(app, |app| app.diagnostics()).await),
        "search" => with(params, app, |app, request| app.search(request)).await,
        "searchGlobal" => with(params, app, |app, request| app.search_global(request)).await,
        "focusSource" => with(params, app, |app, request| app.focus_source(request)).await,
        "setPlayerActive" => with(params, app, |app, request| app.set_player_active(request)).await,
        "warm" => with(params, app, |app, request| app.warm(request)).await,
        "addSource" => with(params, app, |app, spec: SourceSpec| app.add_source(spec)).await,
        "removeSource" => with(params, app, |app, request| app.remove_source(request)).await,
        "identity" => with(params, app, |app, request| app.identity(request)).await,
        "ensureVault" => value(boxed(app, |app| app.ensure_vault()).await),
        "vaultStatus" => value(boxed(app, |app| app.vault_status()).await),
        "vaultSetup" => value(boxed(app, move |app| app.vault_setup(params)).await),
        "vaultUnlock" => value(boxed(app, move |app| app.vault_unlock(params)).await),
        "vaultLock" => value(boxed(app, |app| app.vault_lock()).await),
        "vaultAddSlot" => value(boxed(app, move |app| app.vault_add_slot(params)).await),
        "vaultRemoveSlot" => with(params, app, |app, request| app.vault_remove_slot(request)).await,
        "vaultSealPending" => {
            with(params, app, |app, request| app.vault_seal_pending(request)).await
        }
        "accountSyncStatus" => value(boxed(app, |app| app.account_sync_status()).await),
        "accountState" => value(boxed(app, |app| app.account_state()).await),
        "accountPut" => with(params, app, |app, request| app.account_put(request)).await,
        "accountDelete" => with(params, app, |app, request| app.account_delete(request)).await,
        "pairStart" => with(params, app, |app, request| app.pair_start(request)).await,
        "pairCancel" => with(params, app, |app, request| app.pair_cancel(request)).await,
        "pairStatus" => value(boxed(app, |app| app.pair_status()).await),
        "pairApprove" => with(params, app, |app, request| app.pair_approve(request)).await,
        "pairDeny" => with(params, app, |app, request| app.pair_deny(request)).await,
        "pairJoin" => with(params, app, |app, request| app.pair_join(request)).await,
        "pairAccept" => {
            let options = PairAcceptOptions::from_value(&params);
            value(boxed(app, move |app| app.pair_accept(options)).await)
        }
        "reclaimLegacyStorage" => {
            with(params, app, |app, request| {
                app.reclaim_legacy_storage(request)
            })
            .await
        }
        "stagedCopies" => with(params, app, |app, request| app.staged_copies(request)).await,
        "generateRecoveryPhrase" => {
            with(params, app, |app, request| {
                app.generate_recovery_phrase(request)
            })
            .await
        }
        "clearCache" => with(params, app, |app, request| app.clear_cache(request)).await,
        "pin" => with(params, app, |app, request| app.pin(request)).await,
        "pins" => value(boxed(app, |app| app.pins()).await),
        "storageBreakdown" => boxed(app, |app| app.storage_breakdown()).await,
        "setCacheMax" => with(params, app, |app, request| app.set_cache_max(request)).await,
        "castStatus" => value(boxed(app, |app| app.cast_status()).await),
        "castPair" => value(boxed(app, move |app| app.cast_pair(params)).await),
        "castRemove" => with(params, app, |app, request| app.cast_remove(request)).await,
        "castPlay" => boxed(app, move |app| app.cast_play(params)).await,
        "castAttach" => boxed(app, move |app| app.cast_attach(params)).await,
        "castControl" => boxed(app, move |app| app.cast_control(params)).await,
        "castStop" => boxed(app, move |app| app.cast_stop(params)).await,
        "receiverStart" => with(params, app, |app, request| app.receiver_start(request)).await,
        "registerExternalLegacyDirs" => {
            with(params, app, |app, request| {
                app.register_external_legacy_dirs(request)
            })
            .await
        }
        "receiverReportState" => boxed(app, move |app| app.receiver_report_state(params)).await,
        "openUri" => with(params, app, |app, request| app.open_uri(request)).await,
        other => Err(format!("Unknown method {other}")),
    }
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
