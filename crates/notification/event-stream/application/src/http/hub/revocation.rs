//! The revocation of one connection: a flag every step reads without the registry mutex and a
//! wake-up for the awaits that must not outlive it (D10).

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Notify;

/// The stream was revoked: the await it guarded, or the step that asked, ends the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Revoked;

/// The flag and the wake-up that the hub's entry of a connection and its [`Subscriber`] share.
///
/// The flag is stored with `Release` and loaded with `Acquire`, like `Hub::closed`, so a step
/// reads it without taking the registry mutex.
///
/// [`Subscriber`]: crate::http::hub::Subscriber
#[derive(Debug, Default)]
pub struct RevocationSignal {
    revoked: AtomicBool,
    wake: Notify,
}

impl RevocationSignal {
    /// A signal that has not fired.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A signal that fired already: the connection registered after a closure that reached it.
    #[must_use]
    pub fn fired() -> Self {
        let signal = Self::new();
        signal.revoke();
        signal
    }

    /// Sets the flag, then wakes every await that waits through [`RevocationSignal::race`].
    pub fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
        self.wake.notify_waiters();
    }

    /// True once the connection was revoked.
    #[must_use]
    pub fn is_revoked(&self) -> bool {
        self.revoked.load(Ordering::Acquire)
    }

    /// Runs `await_` unless the connection is revoked before, while or after it.
    ///
    /// The wake-up is enabled before the flag is read, so a revocation between the check and the
    /// await is not lost; the flag is read again after the await, so a value that the await
    /// returned after the revocation is never handed on.
    ///
    /// # Errors
    ///
    /// [`Revoked`] when the flag was set before the call, during the await or by the time it
    /// returned.
    pub async fn race<T, F: Future<Output = T>>(&self, await_: F) -> Result<T, Revoked> {
        let woken = self.wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        if self.is_revoked() {
            return Err(Revoked);
        }
        let value = tokio::select! {
            () = &mut woken => return Err(Revoked),
            value = await_ => value,
        };
        if self.is_revoked() {
            return Err(Revoked);
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests;
