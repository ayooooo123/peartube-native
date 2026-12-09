//! `peartube-relay`: the headless relay (the JS image's `bin/relay.js`), configured by the
//! `PEARTUBE_*` environment and `<storage>/settings.json`.

use std::collections::HashMap;
use std::io::Write;

use peartube_native::relay::{
    SHUTDOWN_WATCHDOG_TIMEOUT, guard_mode, guard_only, log, run_with_shutdown_watchdog, signals,
};
use serde_json::json;

#[tokio::main]
async fn main() {
    let env: HashMap<String, String> = std::env::vars().collect();
    // `PEARTUBE_PRIVATE_RELAY`: a standalone Corestore-free guard forwarder, never a content relay.
    if guard_mode(&env) {
        if let Err(error) = guard_only(env).await {
            log("private guard failed to start", json!({ "error": error }));
            std::process::exit(1);
        }
        return;
    }
    // `signals()` installs its handlers here, before the relay listens or opens its node.
    // The OS-thread watchdog guarantees process exit before container SIGKILL even if every Tokio
    // worker is wedged in a blocking storage lock during shutdown.
    let code = run_with_shutdown_watchdog(env, signals(), SHUTDOWN_WATCHDOG_TIMEOUT, || {
        let _ =
            std::io::stderr().write_all(b"{\"msg\":\"relay shutdown watchdog forcing exit\"}\n");
        std::process::exit(1);
    })
    .await;
    std::process::exit(code);
}
