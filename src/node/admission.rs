//! `src/node/admission.js`: the bound on a channel write this device cannot get admitted.
//!
//! A write from a device that is not a writer, whose claim apply refuses or that has none, waits in
//! Autobee until a grant arrives, which can be never. A bounded caller (the acquirer) gets
//! [`NotWritable`] after its wait, counted from the call. The write keeps running and may still
//! land: the error carries it as `landing`, so a retry joins it instead of appending the op again.
//! A device that is a writer by then keeps waiting.

use std::time::Duration;

use futures_util::future::{BoxFuture, Shared};

/// The code a bounded write that was not admitted ends with.
pub const CHANNEL_NOT_WRITABLE: &str = "CHANNEL_NOT_WRITABLE";

/// A write that runs on its own: its result once the local core holds it, or why it failed.
pub type Landing = Shared<BoxFuture<'static, Result<(), String>>>;

/// `CHANNEL_NOT_WRITABLE`: the write was not admitted within the caller's wait. It still runs.
#[derive(Clone)]
pub struct NotWritable {
    pub landing: Landing,
}

impl NotWritable {
    pub fn code(&self) -> &'static str {
        CHANNEL_NOT_WRITABLE
    }
}

impl std::fmt::Debug for NotWritable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NotWritable").finish_non_exhaustive()
    }
}

impl std::fmt::Display for NotWritable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "This device cannot add to this channel: it is not a writer, no claim of it was accepted, and no grant has arrived. Link the device to the channel again.",
        )
    }
}

impl std::error::Error for NotWritable {}

/// A bounded write's failure: not admitted in time, or failed outright.
#[derive(Debug, Clone)]
pub enum AppendError {
    NotWritable(NotWritable),
    Failed(String),
}

impl AppendError {
    /// `err.code`: `CHANNEL_NOT_WRITABLE` for a write that was not admitted.
    pub fn code(&self) -> Option<&'static str> {
        match self {
            Self::NotWritable(error) => Some(error.code()),
            Self::Failed(_) => None,
        }
    }
}

impl std::fmt::Display for AppendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotWritable(error) => error.fmt(f),
            Self::Failed(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for AppendError {}

/// `boundAdmission(landing, ms, isWriter)`: `landing`'s result, or [`NotWritable`] when `wait`
/// passes first and `is_writer` still says no. A writer at that moment waits for the landing.
pub async fn bound_admission(
    landing: Landing,
    wait: Duration,
    is_writer: impl Fn() -> bool,
) -> Result<(), AppendError> {
    match tokio::time::timeout(wait, landing.clone()).await {
        Ok(result) => result.map_err(AppendError::Failed),
        Err(_) if is_writer() => landing.await.map_err(AppendError::Failed),
        Err(_) => {
            eprintln!(
                "channel admission timed out code={CHANNEL_NOT_WRITABLE} ms={}",
                wait.as_millis()
            );
            Err(AppendError::NotWritable(NotWritable { landing }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn landing_after(wait: Duration, result: Result<(), String>) -> Landing {
        async move {
            tokio::time::sleep(wait).await;
            result
        }
        .boxed()
        .shared()
    }

    // channel-unclaimable-append.test.js: a write that is not admitted in time ends with
    // CHANNEL_NOT_WRITABLE and carries the write, which still lands.
    #[tokio::test(start_paused = true)]
    async fn an_unadmitted_write_ends_with_its_landing_attached() {
        let landing = landing_after(Duration::from_secs(60), Ok(()));
        let err = bound_admission(landing, Duration::from_secs(20), || false)
            .await
            .expect_err("not admitted in 20 s");
        assert_eq!(err.code(), Some(CHANNEL_NOT_WRITABLE));
        assert!(matches!(err, AppendError::NotWritable(_)), "typed refusal");
        let AppendError::NotWritable(refused) = err else {
            unreachable!("checked above");
        };
        assert!(
            refused
                .to_string()
                .starts_with("This device cannot add to this channel")
        );
        assert_eq!(refused.landing.await, Ok(()), "the write still lands");
    }

    // A device that became a writer by the deadline keeps waiting for its write.
    #[tokio::test(start_paused = true)]
    async fn a_writer_at_the_deadline_keeps_waiting() {
        let writer = Arc::new(AtomicBool::new(false));
        let landing = landing_after(Duration::from_secs(30), Ok(()));
        let flag = writer.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            flag.store(true, Ordering::SeqCst);
        });
        let res = bound_admission(landing, Duration::from_secs(20), || {
            writer.load(Ordering::SeqCst)
        })
        .await;
        assert!(res.is_ok(), "{res:?}");
    }

    // A landing that settles first passes through, failures included.
    #[tokio::test(start_paused = true)]
    async fn a_settled_landing_passes_through() {
        let failed = landing_after(Duration::from_secs(1), Err("Vault is locked".into()));
        let err = bound_admission(failed, Duration::from_secs(20), || false)
            .await
            .expect_err("fails");
        assert_eq!(err.code(), None);
        assert_eq!(err.to_string(), "Vault is locked");
    }
}
