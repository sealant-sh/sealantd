//! The seam between the transport and the runtime.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use sealant_protocol::{
    ChannelId, ControlRequest, ControlResponse, EventDelivery, EventEnvelope, EventsLagged,
    Sequence, ServerMessage, StreamPayload,
};
use sealant_runtime_core::OutputWindow;
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, broadcast, mpsc, watch};
use tokio_util::sync::CancellationToken;

/// The per-connection registry of open byte conduits.
///
/// Maps each [`ChannelId`] opened on this connection to the sink that pumps inbound
/// [`StreamPayload`] frames (gateway → far end). Owned by `handle_connection` and shared into
/// [`ConnHandle`] so streaming commands can register their inbound sink at open time and so that
/// dropping the connection tears down every channel (connection-scoped lifetime).
pub type ChannelRegistry =
    Arc<Mutex<std::collections::HashMap<ChannelId, mpsc::Sender<StreamPayload>>>>;

/// An eager teardown action for one channel: aborts both pumps AND removes the channel's
/// runtime map entry (e.g. `ForwardRuntime::close` / `SftpRuntime::close` / `SessionRuntime::detach`).
///
/// This is the load-bearing half of connection-scoped teardown. Dropping the [`ChannelRegistry`]
/// closes the inbound (gateway → far end) sink, which only ends the inbound pump. The *outbound*
/// pump (far end → gateway) blocks on `read()` from the upstream and, for an idle/never-writing
/// upstream, never calls `out_tx.send`, so it never observes the closed outbound queue — it would
/// hang forever, leaking the task, the socket FD, and the un-reaped runtime map entry. Invoking the
/// closer at teardown aborts that read pump and reaps the map entry unconditionally.
pub type ChannelCloser = Box<dyn FnOnce() + Send>;

/// The per-connection registry of eager channel closers, keyed by [`ChannelId`]. Owned by
/// `handle_connection` and shared into [`ConnHandle`]. Drained and invoked on connection teardown.
pub type CloserRegistry = Arc<Mutex<std::collections::HashMap<ChannelId, ChannelCloser>>>;

/// The per-connection registry of output windows (`channel.output-window.v1`), keyed by
/// [`ChannelId`]: the credits of each channel opened with one. The reader grants a window update
/// the client sends on such a channel here, without waiting on anything, and every window is
/// closed when its channel is forgotten or the connection ends, which stops a pump waiting on it.
pub type WindowRegistry =
    Arc<std::sync::Mutex<std::collections::HashMap<ChannelId, Arc<OutputWindow>>>>;

/// A per-connection handle the service uses to open and drive reliable byte channels.
///
/// `out_tx` is the *same* backpressured outbound queue used for responses and events
/// (`OUTBOUND_CAPACITY`): awaiting `out_tx.send(...)` is the flow-control mechanism. `channels` is
/// the connection's [`ChannelRegistry`] (inbound sinks); `closers` is the connection's
/// [`CloserRegistry`] (eager teardown actions); `shutdown` lets long-lived pump tasks observe
/// shutdown.
#[derive(Clone)]
pub struct ConnHandle {
    /// The connection's backpressured outbound queue (responses, events, and stream frames).
    pub out_tx: mpsc::Sender<ServerMessage>,
    /// The connection's channel registry (inbound sinks keyed by [`ChannelId`]).
    pub channels: ChannelRegistry,
    /// The connection's closer registry (eager teardown actions keyed by [`ChannelId`]).
    pub closers: CloserRegistry,
    /// Observes daemon shutdown so per-channel pump tasks can exit promptly.
    pub shutdown: watch::Receiver<bool>,
    /// Stops the connection's event subscription; see [`ConnHandle::stop_events`].
    pub stop_events: Arc<Notify>,
    /// Cancelled once the connection's reader stops, so a request still running for it (a
    /// forward's dial) gives up instead of finishing for a peer that is gone.
    pub closed: CancellationToken,
    /// Held by the connection's event forwarder around each event it sends, and by a replay of
    /// spooled events for as long as it runs; see [`ConnHandle::hold_live_events`].
    pub live_events: Arc<Mutex<()>>,
    /// The connection's output windows.
    pub windows: WindowRegistry,
    /// Set once the connection is sent no more events ([`ConnHandle::stop_events`]).
    pub events_stopped: Arc<AtomicBool>,
}

impl std::fmt::Debug for ConnHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnHandle").finish_non_exhaustive()
    }
}

impl ConnHandle {
    /// Send this connection no more events: it carries a dedicated forward, or it muted them,
    /// and nothing on it reads them.
    pub fn stop_events(&self) {
        self.events_stopped.store(true, Ordering::Release);
        self.stop_events.notify_one();
    }

    /// Whether the connection is sent no more events.
    #[must_use]
    pub fn events_stopped(&self) -> bool {
        self.events_stopped.load(Ordering::Acquire)
    }

    /// Give `channel_id` an output window of `bytes` credits, when `bytes` asks for one (absent
    /// or zero asks for none), and return it for the channel's pump.
    #[must_use]
    pub fn open_output_window(
        &self,
        channel_id: &ChannelId,
        bytes: Option<u32>,
    ) -> Option<Arc<OutputWindow>> {
        let bytes = bytes.filter(|bytes| *bytes > 0)?;
        let window = Arc::new(OutputWindow::new(bytes));
        let replaced = lock_windows(&self.windows).insert(channel_id.clone(), window.clone());
        if let Some(replaced) = replaced {
            replaced.close();
        }
        Some(window)
    }

    /// Grant `credits` to `channel_id`'s output window. Returns whether the channel has one.
    pub fn grant_output(&self, channel_id: &ChannelId, credits: u64) -> bool {
        let window = lock_windows(&self.windows).get(channel_id).cloned();
        window.is_some_and(|window| {
            window.grant(credits);
            true
        })
    }

    /// Close and forget `channel_id`'s output window, if it has one.
    pub fn close_output_window(&self, channel_id: &ChannelId) {
        let window = lock_windows(&self.windows).remove(channel_id);
        if let Some(window) = window {
            window.close();
        }
    }

    /// Close and forget every output window: the connection is ending.
    pub fn close_output_windows(&self) {
        let windows: Vec<_> = lock_windows(&self.windows)
            .drain()
            .map(|(_, w)| w)
            .collect();
        for window in windows {
            window.close();
        }
    }

    /// Hold back the live events this connection is sent until the returned guard drops. Taken
    /// once the forwarder has sent the event it holds, so every live event after this goes out
    /// after whatever the holder sends meanwhile: a replay of older, spooled events stays ahead
    /// of the live ones broadcast while it runs, which wait in the connection's subscription.
    pub async fn hold_live_events(&self) -> OwnedMutexGuard<()> {
        self.live_events.clone().lock_owned().await
    }

    /// Register a freshly opened channel's inbound sink so reader-routed `Stream` frames reach it.
    pub async fn register_channel(
        &self,
        channel_id: ChannelId,
        inbound: mpsc::Sender<StreamPayload>,
    ) {
        self.channels.lock().await.insert(channel_id, inbound);
    }

    /// Register a channel's eager teardown action. Invoked on connection drop (and once on explicit
    /// close) to abort both pumps and reap the channel's runtime map entry — closing the idle-pump
    /// leak. Registering a closer for a channel that already has one replaces (and runs) the old one
    /// is *not* done here; the caller is expected to register once at open time.
    pub async fn register_closer(&self, channel_id: ChannelId, closer: ChannelCloser) {
        self.closers.lock().await.insert(channel_id, closer);
    }

    /// Remove a channel's closer without running it (the caller is closing it explicitly and will
    /// invoke the runtime close itself). Returns the closer if one was registered.
    pub async fn take_closer(&self, channel_id: &ChannelId) -> Option<ChannelCloser> {
        self.closers.lock().await.remove(channel_id)
    }

    /// Deregister (and drop the sink for) a channel; its pump task observes the closed sender.
    /// Also drops any registered closer (the caller is performing the runtime close explicitly).
    pub async fn deregister_channel(&self, channel_id: &ChannelId) {
        self.channels.lock().await.remove(channel_id);
        self.closers.lock().await.remove(channel_id);
        self.close_output_window(channel_id);
    }
}

fn lock_windows(
    windows: &WindowRegistry,
) -> std::sync::MutexGuard<'_, std::collections::HashMap<ChannelId, Arc<OutputWindow>>> {
    windows
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// One connection's subscription to the runtime's events: each event in order, and a
/// [`EventDelivery::Lagged`] notice where the connection fell behind and missed some.
pub trait EventSubscription: Send + 'static {
    /// The next delivery, or `None` once the event stream has ended.
    fn recv(&mut self) -> impl Future<Output = Option<EventDelivery>> + Send;
}

/// A plain broadcast receiver as an [`EventSubscription`]: it says where it lagged and by how
/// much, and re-sends nothing.
#[derive(Debug)]
pub struct BroadcastEvents {
    rx: broadcast::Receiver<EventEnvelope>,
    last_sequence: Option<Sequence>,
}

impl From<broadcast::Receiver<EventEnvelope>> for BroadcastEvents {
    fn from(rx: broadcast::Receiver<EventEnvelope>) -> Self {
        Self {
            rx,
            last_sequence: None,
        }
    }
}

impl EventSubscription for BroadcastEvents {
    async fn recv(&mut self) -> Option<EventDelivery> {
        match self.rx.recv().await {
            Ok(env) => {
                self.last_sequence = Some(env.sequence);
                Some(EventDelivery::Event(env))
            }
            Err(broadcast::error::RecvError::Lagged(missed)) => {
                Some(EventDelivery::Lagged(EventsLagged {
                    missed,
                    after_sequence: self.last_sequence,
                    resent: 0,
                    resent_all_critical: false,
                }))
            }
            Err(broadcast::error::RecvError::Closed) => None,
        }
    }
}

/// A handler the control server dispatches to. Implemented by the runtime composition root.
///
/// `handle_on_connection` returns exactly one response per request (the acknowledgement contract,
/// plan §8.6) but additionally receives this connection's [`ConnHandle`] so streaming commands
/// (`attachSession`/`openForward`/`openSftp`) can register a [`ChannelId`] and pump bytes over the
/// backpressured writer. Long-running telemetry still surfaces via [`Self::subscribe_events`].
pub trait ControlService: Send + Sync + 'static {
    /// Handle one control request with access to this connection's backpressured writer and channel
    /// registry, and produce its single response.
    fn handle_on_connection(
        &self,
        request: ControlRequest,
        conn: &ConnHandle,
    ) -> impl Future<Output = ControlResponse> + Send;

    /// What [`Self::subscribe_events`] returns.
    type Events: EventSubscription;

    /// Subscribe to the runtime's telemetry event stream. Each connection gets its own.
    fn subscribe_events(&self) -> Self::Events;

    /// The configured maximum control-frame size.
    fn max_frame_bytes(&self) -> u32;
}
