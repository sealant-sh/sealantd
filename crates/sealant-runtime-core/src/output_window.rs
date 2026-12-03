//! Credits for one output channel (`channel.output-window.v1`).
//!
//! A client that opens a channel with an output window lets sealantd send it that many bytes
//! before it has read any of them, and grants each byte back, with a window update on the
//! channel, once it has read it. The pump that sends the channel's data frames spends credits
//! before each one ([`OutputWindow::spend`]); the connection's reader grants them
//! ([`OutputWindow::grant`]) and never waits on the pump. A client that stops reading then stops
//! only its own channel's pump, and only once it holds a window's worth unread: the connection,
//! its other channels and its requests go on.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use tokio::sync::Notify;

/// The channel's window was closed: the channel or its connection is gone, and nothing more is
/// sent on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the channel's output window is closed")]
pub struct WindowClosed;

/// The credits a client granted one output channel and sealantd has not spent yet.
///
/// The balance may go below zero: a frame is sent whenever any credit is left, and costs its
/// whole length, so a frame larger than what is left (or than the whole window) never waits for
/// credits the client will never grant. A client therefore holds at most its window plus one
/// frame unread.
#[derive(Debug)]
pub struct OutputWindow {
    credits: AtomicI64,
    granted: Notify,
    closed: AtomicBool,
}

impl OutputWindow {
    /// A window that starts with `bytes` credits.
    #[must_use]
    pub fn new(bytes: u32) -> Self {
        Self {
            credits: AtomicI64::new(i64::from(bytes)),
            granted: Notify::new(),
            closed: AtomicBool::new(false),
        }
    }

    /// The client read `bytes` more: let that many more be sent. Never waits.
    pub fn grant(&self, bytes: u64) {
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        let _ = self
            .credits
            .try_update(Ordering::AcqRel, Ordering::Acquire, |credits| {
                Some(credits.saturating_add(bytes))
            });
        self.granted.notify_waiters();
    }

    /// The channel is gone: a pump waiting for credits gives up at once, and every later spend
    /// fails.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.granted.notify_waiters();
    }

    /// Wait until some credit is left, then spend `len` bytes of it.
    ///
    /// # Errors
    /// [`WindowClosed`] once the window is closed, whether before or while it waits.
    pub async fn spend(&self, len: usize) -> Result<(), WindowClosed> {
        let len = i64::try_from(len).unwrap_or(i64::MAX);
        loop {
            // Registered before the balance is read, so a grant between the two still wakes it.
            let granted = self.granted.notified();
            tokio::pin!(granted);
            granted.as_mut().enable();
            if self.closed.load(Ordering::Acquire) {
                return Err(WindowClosed);
            }
            let spent = self
                .credits
                .try_update(Ordering::AcqRel, Ordering::Acquire, |credits| {
                    (credits > 0).then(|| credits.saturating_sub(len))
                });
            if spent.is_ok() {
                return Ok(());
            }
            granted.await;
        }
    }

    /// The credits left; below zero after a frame larger than what was left.
    #[must_use]
    pub fn credits(&self) -> i64 {
        self.credits.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test]
    async fn a_spend_past_the_credits_waits_for_the_next_grant() {
        let window = Arc::new(OutputWindow::new(10));
        window.spend(10).await.expect("within the window");
        let waiting = tokio::spawn({
            let window = window.clone();
            async move { window.spend(4).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished(), "no credit is left");
        window.grant(4);
        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("the grant wakes it")
            .expect("task")
            .expect("spent");
        assert_eq!(window.credits(), 0);
    }

    #[tokio::test]
    async fn a_frame_larger_than_what_is_left_goes_and_leaves_a_debt() {
        let window = OutputWindow::new(8);
        window
            .spend(100)
            .await
            .expect("any credit lets one frame go");
        assert_eq!(window.credits(), -92);
        window.grant(92);
        assert_eq!(
            window.credits(),
            0,
            "the debt is paid before anything else goes"
        );
    }

    #[tokio::test]
    async fn both_pumps_sharing_a_window_wake_on_one_grant() {
        // An attached exec's stdout and stderr share one channel, and so one window.
        let window = Arc::new(OutputWindow::new(1));
        window.spend(1).await.expect("within the window");
        let first = tokio::spawn({
            let window = window.clone();
            async move { window.spend(1).await }
        });
        let second = tokio::spawn({
            let window = window.clone();
            async move { window.spend(1).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        window.grant(2);
        for pump in [first, second] {
            tokio::time::timeout(Duration::from_secs(1), pump)
                .await
                .expect("each pump sees the grant")
                .expect("task")
                .expect("spent");
        }
    }

    #[tokio::test]
    async fn closing_releases_a_waiting_pump() {
        let window = Arc::new(OutputWindow::new(1));
        window.spend(1).await.expect("within the window");
        let waiting = tokio::spawn({
            let window = window.clone();
            async move { window.spend(1).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        window.close();
        let spent = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("the close wakes it")
            .expect("task");
        assert_eq!(spent, Err(WindowClosed));
        window.grant(100);
        assert_eq!(window.spend(1).await, Err(WindowClosed), "closed for good");
    }
}
