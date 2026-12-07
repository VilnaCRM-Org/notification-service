//! The revocation of one connection: a flag every step reads without the registry mutex and a
//! wake-up for the awaits that must not outlive it (D10).

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use tokio::sync::Notify;
use tokio::sync::futures::Notified;

/// The stream was revoked: the await it guarded, or the step that asked, ends the stream.
#[derive(Debug, PartialEq, Eq)]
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
        self.set();
        self.wake();
    }

    /// Sets the flag only. The hub's global closure sets the flags of every stream it ends under
    /// the registry mutex and wakes them with [`RevocationSignal::wake`] after it released it.
    pub(super) fn set(&self) {
        self.revoked.store(true, Ordering::Release);
    }

    /// Wakes every await that waits through [`RevocationSignal::race`]. It follows [`set`] in the
    /// same call or later; an await that enabled its wake-up before the flag was stored is woken
    /// here, and one that enabled it after reads the flag.
    ///
    /// [`set`]: RevocationSignal::set
    pub(super) fn wake(&self) {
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
    /// returned after the revocation is never handed on. The two futures are polled by [`Raced`],
    /// a hand-written biased select (the wake-up first), which is `tokio::select!` with `biased;`
    /// without the unreachable branches of its expansion. The `enable` call must stay: a
    /// single-threaded test cannot show it, but without it a revocation between the flag check and
    /// the first poll of [`Raced`], which polls the wake-up first, is lost.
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
        let mut await_ = std::pin::pin!(await_);
        let value = Raced {
            woken: woken.as_mut(),
            inner: await_.as_mut(),
        }
        .await;
        match value {
            Some(value) if !self.is_revoked() => Ok(value),
            _ => Err(Revoked),
        }
    }
}

/// The wake-up and the guarded await, polled in that order: `None` when the wake-up came first.
struct Raced<'a, 'b, F> {
    woken: Pin<&'a mut Notified<'b>>,
    inner: Pin<&'a mut F>,
}

impl<F: Future> Future for Raced<'_, '_, F> {
    type Output = Option<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.woken.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        self.inner.as_mut().poll(cx).map(Some)
    }
}

#[cfg(test)]
mod tests;
