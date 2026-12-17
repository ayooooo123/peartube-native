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
    match method {
        "remove" => beside(
            method,
            decode(params).map(|request| app.remove_entry(request)),
        ),
        "revokeWriter" => beside(
            method,
            decode(params).map(|request| app.revoke_writer(request)),
        ),
        "renameWriter" => beside(
            method,
            decode(params).map(|request| app.rename_writer(request)),
        ),
        "rotateEpoch" => beside(method, Ok(app.rotate_epoch())),
        "migrateLocalLibrary" => beside(
            method,
            decode(params).map(|request| app.migrate_local_library(request)),
        ),
        _ => Reply::Ready(traced(method.to_owned(), dispatch(app, method, params)).await),
    }
}

/// A call that runs beside the loop: `write`, or the decode error it failed with.
fn beside<T, W>(method: &str, write: Result<W, String>) -> Reply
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
        "init" => value(app.init(decode(params)?).await),
        "start" => value(app.start(decode(params)?).await),
        "normalizeSettings" => value(app.normalize_settings(decode(params)?).await),
        "status" => value(app.status().await),
        "diagnostics" => Ok(app.diagnostics().await),
        "search" => value(app.search(decode(params)?).await),
        "searchGlobal" => value(app.search_global(decode(params)?).await),
        "focusSource" => value(app.focus_source(decode(params)?).await),
        "setPlayerActive" => value(app.set_player_active(decode(params)?).await),
        "warm" => value(app.warm(decode(params)?).await),
        "addSource" => value(app.add_source(decode::<SourceSpec>(params)?).await),
        "removeSource" => value(app.remove_source(decode(params)?).await),
        "identity" => value(app.identity(decode(params)?).await),
        "ensureVault" => value(app.ensure_vault().await),
        "vaultStatus" => value(app.vault_status().await),
        "vaultSetup" => value(app.vault_setup(params).await),
        "vaultUnlock" => value(app.vault_unlock(params).await),
        "vaultLock" => value(app.vault_lock().await),
        "vaultAddSlot" => value(app.vault_add_slot(params).await),
        "vaultRemoveSlot" => value(app.vault_remove_slot(decode(params)?).await),
        "vaultSealPending" => value(app.vault_seal_pending(decode(params)?).await),
        "accountSyncStatus" => value(app.account_sync_status().await),
        "accountState" => value(app.account_state().await),
        "accountPut" => value(app.account_put(decode(params)?).await),
        "accountDelete" => value(app.account_delete(decode(params)?).await),
        "pairStart" => value(app.pair_start(decode(params)?).await),
        "pairCancel" => value(app.pair_cancel(decode(params)?).await),
        "pairStatus" => value(app.pair_status().await),
        "pairApprove" => value(app.pair_approve(decode(params)?).await),
        "pairDeny" => value(app.pair_deny(decode(params)?).await),
        "pairJoin" => value(app.pair_join(decode(params)?).await),
        "pairAccept" => value(
            app.pair_accept(PairAcceptOptions::from_value(&params))
                .await,
        ),
        "reclaimLegacyStorage" => value(app.reclaim_legacy_storage(decode(params)?).await),
        "stagedCopies" => value(app.staged_copies(decode(params)?).await),
        "generateRecoveryPhrase" => value(app.generate_recovery_phrase(decode(params)?).await),
        "claimDevice" => value(app.claim_device(decode(params)?).await),
        "clearCache" => value(app.clear_cache(decode(params)?).await),
        "pin" => value(app.pin(decode(params)?).await),
        "pins" => value(app.pins().await),
        "storageBreakdown" => app.storage_breakdown().await,
        "setCacheMax" => value(app.set_cache_max(decode(params)?).await),
        "castStatus" => value(app.cast_status().await),
        "castPair" => value(app.cast_pair(params).await),
        "castRemove" => value(app.cast_remove(decode(params)?).await),
        "castPlay" => app.cast_play(params).await,
        "castAttach" => app.cast_attach(params).await,
        "castControl" => app.cast_control(params).await,
        "castStop" => app.cast_stop(params).await,
        "receiverStart" => value(app.receiver_start(decode(params)?).await),
        "registerExternalLegacyDirs" => {
            value(app.register_external_legacy_dirs(decode(params)?).await)
        }
        "receiverReportState" => app.receiver_report_state(params).await,
        "openUri" => value(app.open_uri(decode(params)?).await),
        other => Err(format!("Unknown method {other}")),
    }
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
