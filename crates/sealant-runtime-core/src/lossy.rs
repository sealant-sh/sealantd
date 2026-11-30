//! A bounded queue from a thread that must never block (a filesystem watcher's backend callback)
//! to the worker that reads it. When the queue is full, an item is dropped rather than waited
//! for, and the reader learns that items were lost once it has read the ones kept
//! ([`Received::Lagged`]), so it can rescan instead of trusting what it saw.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, TryRecvError, TrySendError};
use std::time::Duration;

/// A bounded, lossy queue holding at most `bound` items: the sending half
/// ([`LossySender::offer`]) and the receiving half.
#[must_use]
pub fn lossy_channel<T>(bound: usize, name: &'static str) -> (LossySender<T>, LossyReceiver<T>) {
    let (tx, rx) = mpsc::sync_channel(bound.max(1));
    let dropped = Arc::new(AtomicU64::new(0));
    (
        LossySender {
            tx,
            dropped: dropped.clone(),
            name,
        },
        LossyReceiver { rx, dropped },
    )
}

/// The sending half of [`lossy_channel`].
#[derive(Debug)]
pub struct LossySender<T> {
    tx: mpsc::SyncSender<T>,
    /// Items dropped since the receiver last said so.
    dropped: Arc<AtomicU64>,
    name: &'static str,
}

impl<T> LossySender<T> {
    /// Queue `item`, or drop it when the queue is full. Never blocks. The first drop after the
    /// receiver last reported a lag logs a warning; the rest of that run of drops is counted.
    pub fn offer(&self, item: T) {
        match self.tx.try_send(item) {
            Ok(()) | Err(TrySendError::Disconnected(_)) => {}
            Err(TrySendError::Full(_)) => {
                if self.dropped.fetch_add(1, Ordering::Relaxed) == 0 {
                    tracing::warn!(
                        queue = self.name,
                        "queue full: dropping events until the reader catches up, then rescanning"
                    );
                }
            }
        }
    }
}

/// What [`LossyReceiver`] yields.
#[derive(Debug, PartialEq, Eq)]
pub enum Received<T> {
    /// The next queued item.
    Item(T),
    /// `dropped` items were lost while the queue was full. Every item queued before the loss
    /// has been read.
    Lagged {
        /// How many were dropped.
        dropped: u64,
    },
}

/// The receiving half of [`lossy_channel`].
#[derive(Debug)]
pub struct LossyReceiver<T> {
    rx: mpsc::Receiver<T>,
    dropped: Arc<AtomicU64>,
}

impl<T> LossyReceiver<T> {
    /// The next item, or the lag once the queue has drained, waiting up to `timeout` for either.
    ///
    /// # Errors
    /// [`RecvTimeoutError::Timeout`] when nothing came, [`RecvTimeoutError::Disconnected`] once
    /// the sender is gone and every item is read.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<Received<T>, RecvTimeoutError> {
        let gone = match self.rx.try_recv() {
            Ok(item) => return Ok(Received::Item(item)),
            Err(TryRecvError::Disconnected) => true,
            Err(TryRecvError::Empty) => false,
        };
        if let Some(lagged) = self.take_lag() {
            return Ok(lagged);
        }
        if gone {
            return Err(RecvTimeoutError::Disconnected);
        }
        self.rx.recv_timeout(timeout).map(Received::Item)
    }

    /// The next item, or the lag once the queue has drained.
    ///
    /// # Errors
    /// [`mpsc::RecvError`] once the sender is gone and every item is read.
    pub fn recv(&self) -> Result<Received<T>, mpsc::RecvError> {
        let gone = match self.rx.try_recv() {
            Ok(item) => return Ok(Received::Item(item)),
            Err(TryRecvError::Disconnected) => true,
            Err(TryRecvError::Empty) => false,
        };
        if let Some(lagged) = self.take_lag() {
            return Ok(lagged);
        }
        if gone {
            return Err(mpsc::RecvError);
        }
        self.rx.recv().map(Received::Item)
    }

    fn take_lag(&self) -> Option<Received<T>> {
        match self.dropped.swap(0, Ordering::Relaxed) {
            0 => None,
            dropped => Some(Received::Lagged { dropped }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_queue_drops_without_blocking_and_reports_the_lag_after_what_it_kept() {
        let (tx, rx) = lossy_channel(4, "test");
        // Ten into a queue of four, with no reader: the sender never waits.
        for i in 0..10 {
            tx.offer(i);
        }
        let mut read = Vec::new();
        for _ in 0..4 {
            read.push(rx.recv().expect("an item"));
        }
        assert_eq!(read, (0..4).map(Received::Item).collect::<Vec<_>>());
        assert_eq!(rx.recv(), Ok(Received::Lagged { dropped: 6 }));

        // Reported once; the queue works on after it.
        tx.offer(10);
        assert_eq!(rx.recv(), Ok(Received::Item(10)));
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(1)),
            Err(RecvTimeoutError::Timeout)
        );
        drop(tx);
        assert_eq!(rx.recv(), Err(mpsc::RecvError));
    }

    #[test]
    fn a_lag_is_reported_even_when_nothing_follows_it() {
        let (tx, rx) = lossy_channel(1, "test");
        tx.offer(1);
        tx.offer(2);
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(1)),
            Ok(Received::Item(1))
        );
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(1)),
            Ok(Received::Lagged { dropped: 1 })
        );
        // Nor when the sender is gone.
        tx.offer(3);
        tx.offer(4);
        drop(tx);
        assert_eq!(rx.recv(), Ok(Received::Item(3)));
        assert_eq!(rx.recv(), Ok(Received::Lagged { dropped: 1 }));
        assert_eq!(rx.recv(), Err(mpsc::RecvError));
    }
}
