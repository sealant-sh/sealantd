//! Connection acceptance and per-connection request/event pumping.

use std::collections::HashMap;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sealant_protocol::{
    ChannelId, ClientMessage, Command, ControlError, ControlErrorCode, ControlRequest,
    ControlResponse, ProcessId, RequestId, ResponseOutcome, SCHEMA_VERSION, ServerMessage,
    SessionId, StreamEnd, StreamFrame, StreamPayload, decode_client, encode_server,
    salvage_request_id,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::UnixListener;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use crate::frame::{FrameError, FrameReader, write_frame};
use crate::service::{
    AnswerSlot, Answering, ChannelRegistry, CloserRegistry, ConnHandle, ControlService,
    EventSubscription as _,
};

/// Per-connection outbound queue capacity (responses + forwarded events).
pub const OUTBOUND_CAPACITY: usize = 256;

/// How long the reader waits for room in one channel's inbound queue before it closes that
/// channel. Without credits, a full queue holding the reader is the connection's flow control: a
/// slow far end slows the whole connection, as before. One that takes nothing for this long has
/// stopped reading, and only its channel is closed. A channel whose sink is paced by credits (an
/// attached exec's stdin) holds every frame a client within its credits can send, so it never
/// meets this.
pub const INBOUND_STALL: Duration = Duration::from_secs(10);

/// The most requests one connection runs beside its reader at once. Past it a request is
/// answered `queue-full` at once, rather than the reader waiting for room.
pub const MAX_REQUESTS_BESIDE: usize = 256;

/// How long the event forwarder goes on sending once the connection closes, so what was
/// published just before (a process's last events) still goes out...
const EVENT_DRAIN: Duration = Duration::from_millis(250);

/// ...while events keep coming at least this often.
const EVENT_DRAIN_QUIET: Duration = Duration::from_millis(25);

/// Errors that terminate a connection.
#[derive(Debug, thiserror::Error)]
pub enum ConnError {
    /// A framing/transport error.
    #[error(transparent)]
    Frame(FrameError),
}

async fn write_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    message: &ServerMessage,
    max_frame_bytes: u32,
) -> Result<(), ConnError> {
    let body = encode_server(message);
    write_frame(writer, &body, max_frame_bytes)
        .await
        .map_err(ConnError::Frame)
}

/// A decoded inbound frame: a request to dispatch, an inbound stream frame to route, or an immediate
/// error response (boxed, as it is far larger than the other arms).
///
/// A request whose command or arguments fail to parse is answered with its own request id, so
/// its caller is not left waiting; bytes that are not a request at all get an `unknown` one.
enum Inbound {
    Request(sealant_protocol::ControlRequest),
    Stream(StreamFrame),
    Error(Box<ControlResponse>),
}

fn decode_inbound(body: &[u8]) -> Inbound {
    match decode_client(body) {
        Ok(ClientMessage::Request(request)) => {
            if request.schema_version != SCHEMA_VERSION {
                return Inbound::Error(Box::new(ControlResponse::error(
                    request.request_id,
                    ControlError::new(
                        sealant_protocol::ControlErrorCode::UnsupportedVersion,
                        format!(
                            "schemaVersion {} is not supported (expected {SCHEMA_VERSION})",
                            request.schema_version
                        ),
                    ),
                )));
            }
            Inbound::Request(request)
        }
        Ok(ClientMessage::Stream(frame)) => Inbound::Stream(frame),
        Err(e) => Inbound::Error(Box::new(ControlResponse::error(
            salvage_request_id(body).unwrap_or_else(|| RequestId::new("unknown")),
            ControlError::invalid_json(e.to_string()),
        ))),
    }
}

/// A request id longer than this is not recorded on its span: the client picks it.
const MAX_RECORDED_REQUEST_ID: usize = 64;

/// The span of one request, `sealantd.control.<operation>` (`sealantd.control.write_stdin`), a
/// child of the caller's trace when the request carries one. It names the method and request id
/// only: never an argument. `rpc.method` keeps the wire name (`writeStdin`), and Sentry shows the
/// method's description ("write to stdin").
fn request_span(request: &ControlRequest) -> tracing::Span {
    let method = request.command.name();
    let named = request.command.method();
    let request_id = request.request_id.as_str();
    let span = tracing::info_span!(
        "sealantd.control",
        otel.name = format!("sealantd.control.{}", named.operation),
        otel.kind = "server",
        otel.status_code = tracing::field::Empty,
        sentry.description = named.description,
        rpc.system.name = "sealantd",
        rpc.service = "sealantd.control",
        rpc.method = method,
        rpc.response.status_code = tracing::field::Empty,
        sealantd.method = method,
        sealantd.request_id = (request_id.len() <= MAX_RECORDED_REQUEST_ID).then_some(request_id),
        sealantd.error_code = tracing::field::Empty,
    );
    if let Some(trace) = &request.trace {
        sealant_observability::set_remote_parent(&span, &trace.traceparent, &trace.tracestate);
    }
    span
}

/// Mark `span` with the response's error code. An internal error is the daemon's own fault: the
/// span fails and it is reported (to Sentry, when a DSN is set), once, here. Every other code is
/// the caller's request meeting a rule, and stays on the span. So does an internal error nobody
/// will read (the connection closed under it) and a forward's: a dial refused or timed out is
/// the far end's answer, coded internal for the client.
fn record_outcome(
    span: &tracing::Span,
    method: &'static str,
    forward: bool,
    response: &ControlResponse,
    conn: &ConnHandle,
) {
    let ResponseOutcome::Error { error } = &response.outcome else {
        return;
    };
    let code = error.code.as_wire();
    span.record("sealantd.error_code", code);
    span.record("rpc.response.status_code", code);
    if error.code == ControlErrorCode::InternalError && !forward && !conn.closed.is_cancelled() {
        span.record("otel.status_code", "ERROR");
        span.in_scope(|| {
            // The message can quote the request (a path, a host): stderr only, never Sentry.
            tracing::debug!(method, detail = %error.message, "internal error detail");
            tracing::error!(
                method,
                code = ?error.code,
                "control request {method} failed with an internal error"
            );
        });
    }
}

/// Answer one request inside its span.
async fn handle_traced<S: ControlService>(
    service: &S,
    request: ControlRequest,
    conn: &ConnHandle,
) -> ControlResponse {
    let span = request_span(&request);
    let method = request.command.name();
    let forward = matches!(request.command, Command::OpenForward(_));
    let response = service
        .handle_on_connection(request, conn)
        .instrument(span.clone())
        .await;
    record_outcome(&span, method, forward, &response, conn);
    response
}

/// Queue the answer to the request `answering` belongs to, then let the channels it opened send
/// ([`ConnHandle::after_answer`]): the queue is first in, first out, so none of their frames goes
/// out ahead of the answer that names them. Returns whether the answer was queued; when it was
/// not, the connection is gone and dropping `answering` stops those channels.
async fn send_answer(
    out_tx: &mpsc::Sender<ServerMessage>,
    response: ControlResponse,
    answering: Answering,
) -> bool {
    let queued = out_tx.send(ServerMessage::Response(response)).await.is_ok();
    if queued {
        answering.open();
    }
    queued
}

/// Where the reader runs a request.
#[derive(Debug, PartialEq, Eq)]
enum Route {
    /// In the reader loop: quick, and never waiting on a peer.
    Inline,
    /// Beside the loop, in no particular order: a forward's dial, the spooled backlog, dotfiles.
    Beside,
    /// Beside the loop, in order behind the lane's earlier requests.
    Lane(LaneKey),
}

/// Requests that must keep their order run one after another in a lane of their own.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum LaneKey {
    /// Writes to one process's stdin, and its close.
    Process(ProcessId),
    /// Writes to one session's input.
    Session(SessionId),
    /// Captures, and the graceful shutdown with its final capture.
    Capture,
}

impl LaneKey {
    /// Whether the lane gives up its requests when the connection closes. A write can wait for
    /// as long as its target takes no input, and nobody reads its answer once the peer is gone;
    /// a capture's or a shutdown's is still sent.
    fn ends_with_connection(&self) -> bool {
        !matches!(self, Self::Capture)
    }
}

/// Where `command` runs. Anything that can wait on a process, a far end or the disk runs beside
/// the reader, so the connection's other channels and requests are never held behind it.
fn route(command: &Command) -> Route {
    match command {
        Command::OpenForward(_)
        | Command::EventsReplaySpooled
        | Command::EventsClaimSpooled { .. }
        | Command::DotfilesApply(_) => Route::Beside,
        Command::WriteStdin(args) => match (&args.process_id, &args.session_id) {
            (Some(process_id), None) => Route::Lane(LaneKey::Process(process_id.clone())),
            (None, Some(session_id)) => Route::Lane(LaneKey::Session(session_id.clone())),
            // Refused at once.
            _ => Route::Inline,
        },
        Command::CloseStdin { process_id } => Route::Lane(LaneKey::Process(process_id.clone())),
        Command::CaptureNow { .. }
        | Command::CaptureFlush { .. }
        | Command::CaptureReplan
        | Command::RuntimeGracefulShutdown { .. } => Route::Lane(LaneKey::Capture),
        _ => Route::Inline,
    }
}

/// One request run beside the reader, holding its place among the connection's in-flight ones.
type Job = (ControlRequest, OwnedSemaphorePermit);

struct Lane {
    jobs: mpsc::UnboundedSender<Job>,
    /// Requests sent to the lane and not yet answered. Only the reader adds to it.
    unfinished: Arc<AtomicUsize>,
}

/// The requests one connection runs beside its reader.
struct Beside<S> {
    service: Arc<S>,
    conn: ConnHandle,
    tasks: JoinSet<()>,
    lanes: HashMap<LaneKey, Lane>,
    permits: Arc<Semaphore>,
}

impl<S: ControlService> Beside<S> {
    fn new(service: Arc<S>, conn: ConnHandle) -> Self {
        Self {
            service,
            conn,
            tasks: JoinSet::new(),
            lanes: HashMap::new(),
            permits: Arc::new(Semaphore::new(MAX_REQUESTS_BESIDE)),
        }
    }

    /// Start `request` beside the reader, in its lane when it has one. Hands back its id when
    /// the connection already runs as many as it may.
    fn start(&mut self, request: ControlRequest, lane: Option<LaneKey>) -> Result<(), RequestId> {
        let Ok(permit) = self.permits.clone().try_acquire_owned() else {
            return Err(request.request_id);
        };
        let Some(key) = lane else {
            let (service, (conn, answering)) = (self.service.clone(), self.conn.answering());
            self.tasks.spawn(async move {
                let response = handle_traced(service.as_ref(), request, &conn).await;
                send_answer(&conn.out_tx, response, answering).await;
                drop(permit);
            });
            return Ok(());
        };
        let lane = self.lane(key);
        lane.unfinished.fetch_add(1, Ordering::AcqRel);
        // The lane's task holds the receiver until its sender is dropped.
        let _ = lane.jobs.send((request, permit));
        Ok(())
    }

    fn lane(&mut self, key: LaneKey) -> &Lane {
        if !self.lanes.contains_key(&key) {
            // A lane with nothing left to run ends here, so only busy lanes stay: dropping its
            // sender ends its task, and nothing waits in it to be lost.
            self.lanes
                .retain(|_, lane| lane.unfinished.load(Ordering::Acquire) > 0);
            let (jobs, mut queued) = mpsc::unbounded_channel::<Job>();
            let unfinished = Arc::new(AtomicUsize::new(0));
            let left = unfinished.clone();
            let (service, conn) = (self.service.clone(), self.conn.clone());
            let ends_with_connection = key.ends_with_connection();
            self.tasks.spawn(async move {
                while let Some((request, permit)) = queued.recv().await {
                    let (answer_conn, answering) = conn.answering();
                    let handled = handle_traced(service.as_ref(), request, &answer_conn);
                    let response = if ends_with_connection {
                        tokio::select! {
                            biased;
                            () = conn.closed.cancelled() => break,
                            response = handled => response,
                        }
                    } else {
                        handled.await
                    };
                    send_answer(&conn.out_tx, response, answering).await;
                    left.fetch_sub(1, Ordering::AcqRel);
                    drop(permit);
                }
            });
            self.lanes.insert(key.clone(), Lane { jobs, unfinished });
        }
        &self.lanes[&key]
    }

    /// Wait for every request still running: the reader has stopped, so no lane takes more.
    async fn finish(mut self) {
        self.lanes.clear();
        while self.tasks.join_next().await.is_some() {}
    }
}

/// The answer to a request the connection had no room to run.
fn busy(request_id: RequestId) -> ControlResponse {
    ControlResponse::error(
        request_id,
        ControlError::new(
            ControlErrorCode::QueueFull,
            format!(
                "this connection already runs {MAX_REQUESTS_BESIDE} requests; wait for some of \
                 them to be answered"
            ),
        ),
    )
}

/// Route one inbound stream frame from the gateway to the registered far-end sink. `Data`/
/// `WindowUpdate` are forwarded; an `End` forwards then deregisters (half-close). Unknown channels
/// are dropped silently (the channel may have already torn down). A `WindowUpdate` on a channel
/// with an output window grants its credits instead ([`ConnHandle::grant_output`]).
///
/// A channel whose queue is full holds the reader, which is the connection's flow control, but
/// only while its far end takes something: one that takes nothing for `stall` is closed on its
/// own ([`close_stalled`]), and the reader goes on with the connection's other frames.
async fn route_inbound_stream(conn: &ConnHandle, frame: StreamFrame, stall: Duration) {
    let StreamFrame {
        channel_id,
        payload,
        ..
    } = frame;
    // Credits for a channel's output go to its window, never into its inbound queue: granting
    // them waits on nothing, so a channel whose input is full still gets its output going.
    if let StreamPayload::WindowUpdate { credits } = &payload
        && conn.grant_output(&channel_id, *credits)
    {
        return;
    }
    let is_end = matches!(payload, StreamPayload::End(_));
    let sink = conn.channels.lock().await.get(&channel_id).cloned();
    if let Some(sink) = sink
        && let Err(TrySendError::Full(payload)) = sink.try_send(payload)
    {
        let mut shutdown = conn.shutdown.clone();
        let took = tokio::select! {
            // A far end that is gone (the send fails) takes nothing more anyway.
            sent = tokio::time::timeout(stall, sink.send(payload)) => sent.is_ok(),
            // The connection is ending: nothing is waited for.
            _ = shutdown.wait_for(|stop| *stop) => return,
        };
        if !took {
            close_stalled(conn, &channel_id, stall).await;
            return;
        }
    }
    if is_end {
        conn.channels.lock().await.remove(&channel_id);
    }
}

/// Close one channel whose far end stopped taking its input: run its closer (which ends its
/// pumps and, for an exec, its process), forget its sink, and tell the client why with an `End`.
async fn close_stalled(conn: &ConnHandle, channel_id: &ChannelId, stall: Duration) {
    tracing::warn!(
        channel = %channel_id,
        "closing a channel whose far end took none of its input for {stall:?}"
    );
    conn.channels.lock().await.remove(channel_id);
    let closer = conn.closers.lock().await.remove(channel_id);
    if let Some(closer) = closer {
        closer();
    }
    let end = StreamFrame::end(
        channel_id.clone(),
        u64::MAX,
        StreamEnd {
            error: Some(format!(
                "closed: its far end took none of its input for {} s",
                stall.as_secs()
            )),
            ..StreamEnd::default()
        },
    );
    // Sent beside the reader: a client that is not reading must not hold it a second time.
    let out_tx = conn.out_tx.clone();
    tokio::spawn(async move {
        let _ = out_tx.send(ServerMessage::Stream(end)).await;
    });
}

/// Drive one connection: read requests, dispatch, and pump responses + telemetry events.
///
/// Returns when the peer disconnects, a transport error occurs, or shutdown is signalled.
pub async fn handle_connection<S, R, W>(
    service: Arc<S>,
    reader: R,
    writer: W,
    mut shutdown: watch::Receiver<bool>,
) where
    S: ControlService,
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let max_frame_bytes = service.max_frame_bytes();
    let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(OUTBOUND_CAPACITY);

    // Per-connection channel registry: ChannelId -> inbound sink (gateway → far end). Owned here and
    // shared into the ConnHandle so streaming commands register their sink and so dropping it on
    // teardown closes every inbound pump task. Channels are connection-scoped: when this connection
    // drops, all its PTY attaches / forwards / sftp bridges die.
    let channels: ChannelRegistry = Arc::new(Mutex::new(std::collections::HashMap::new()));
    // Per-connection closer registry: ChannelId -> eager teardown action. Dropping the inbound sink
    // (above) only ends the inbound pump; an idle/never-writing upstream's *outbound* pump blocks on
    // read() and never observes the closed out_tx, so it must be aborted explicitly. Each streaming
    // command registers a closer that aborts both pumps AND reaps the runtime map entry; we drain and
    // invoke all of them on teardown so nothing leaks per disconnect.
    let closers: CloserRegistry = Arc::new(Mutex::new(std::collections::HashMap::new()));
    let conn = ConnHandle {
        out_tx: out_tx.clone(),
        channels: channels.clone(),
        closers: closers.clone(),
        shutdown: shutdown.clone(),
        stop_events: Arc::new(Notify::new()),
        closed: CancellationToken::new(),
        live_events: Arc::new(Mutex::new(())),
        windows: Arc::new(std::sync::Mutex::new(HashMap::new())),
        events_stopped: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        answer: AnswerSlot::default(),
    };

    // Writer task: the single owner of the write half; drains responses and forwarded events.
    let writer_task = tokio::spawn(async move {
        let mut writer = writer;
        while let Some(message) = out_rx.recv().await {
            if let Err(e) = write_message(&mut writer, &message, max_frame_bytes).await {
                tracing::debug!(error = %e, "stopping connection writer");
                break;
            }
        }
    });

    // Forwarder task: fan telemetry events into the outbound queue for this connection. When the
    // connection falls behind the event stream, the subscription says so, and the notice goes to
    // the client in place of the events it missed, so it knows to look again.
    // Each send holds `live_events`, so a replay of spooled events that holds it is never
    // overtaken by a live event: one broadcast while the replay runs waits for it.
    let mut events = service.subscribe_events();
    let event_tx = out_tx.clone();
    let stop_events = conn.stop_events.clone();
    let live_events = conn.live_events.clone();
    let draining = CancellationToken::new();
    let drain = draining.clone();
    let mut forwarder = tokio::spawn(async move {
        loop {
            let received = tokio::select! {
                biased;
                () = stop_events.notified() => return,
                () = drain.cancelled() => break,
                received = events.recv() => received,
            };
            let Some(delivery) = received else { return };
            if let sealant_protocol::EventDelivery::Lagged(lagged) = &delivery {
                tracing::warn!(
                    missed = lagged.missed,
                    resent = lagged.resent,
                    resent_all_critical = lagged.resent_all_critical,
                    "event subscriber lagged"
                );
            }
            let sent = async {
                let _turn = live_events.lock().await;
                event_tx.send(delivery.into()).await
            };
            let sent = tokio::select! {
                biased;
                () = stop_events.notified() => return,
                sent = sent => sent,
            };
            if sent.is_err() {
                return;
            }
        }
        // The connection is closing. What was published just before (a process's last events)
        // still goes out, for as long as events keep coming, up to `EVENT_DRAIN`.
        let deadline = Instant::now() + EVENT_DRAIN;
        loop {
            let quiet = (Instant::now() + EVENT_DRAIN_QUIET).min(deadline);
            let Ok(Some(delivery)) = tokio::time::timeout_at(quiet, events.recv()).await else {
                return;
            };
            let sent = tokio::time::timeout_at(deadline, async {
                let _turn = live_events.lock().await;
                event_tx.send(delivery.into()).await
            })
            .await;
            if !matches!(sent, Ok(Ok(()))) {
                return;
            }
        }
    });

    // Reader loop runs in the current task. Anything that can wait on a process, a far end or the
    // disk runs beside it, so the loop keeps reading the connection's other frames and its close.
    let mut beside = Beside::new(service.clone(), conn.clone());
    let mut frames = FrameReader::new(reader, max_frame_bytes);
    loop {
        tokio::select! {
            Some(_) = beside.tasks.join_next(), if !beside.tasks.is_empty() => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            // Cancel-safe: when another branch wins mid-frame, the bytes read so far stay in
            // `frames` for the next turn.
            frame = frames.read_frame() => {
                match frame {
                    Ok(Some(body)) => {
                        match decode_inbound(&body) {
                            Inbound::Request(request) => {
                                let lane = match route(&request.command) {
                                    Route::Inline => {
                                        let (answer_conn, answering) = conn.answering();
                                        let response =
                                            handle_traced(service.as_ref(), request, &answer_conn)
                                                .await;
                                        if !send_answer(&out_tx, response, answering).await {
                                            break;
                                        }
                                        continue;
                                    }
                                    Route::Beside => None,
                                    Route::Lane(key) => Some(key),
                                };
                                if let Err(request_id) = beside.start(request, lane)
                                    && out_tx
                                        .send(ServerMessage::Response(busy(request_id)))
                                        .await
                                        .is_err()
                                {
                                    break;
                                }
                            }
                            // Inbound bytes/credits/close from the gateway: route to the far end.
                            // This never produces a response frame.
                            Inbound::Stream(frame) => {
                                route_inbound_stream(&conn, frame, INBOUND_STALL).await;
                            }
                            Inbound::Error(error_response) => {
                                if out_tx.send(ServerMessage::Response(*error_response)).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(FrameError::TooLarge { len, max }) => {
                        // Stream is desynced past an oversized frame; report best-effort and close.
                        let response = ControlResponse::error(
                            RequestId::new("unknown"),
                            ControlError::frame_too_large(format!(
                                "frame length {len} exceeds maximum {max}"
                            )),
                        );
                        let _ = out_tx.send(ServerMessage::Response(response)).await;
                        break;
                    }
                    Err(FrameError::Io(e)) => {
                        tracing::debug!(error = %e, "connection read error");
                        break;
                    }
                }
            }
        }
    }

    // Tear down EVERY channel registered on this connection, eagerly. This is the load-bearing
    // half: draining the closer registry aborts both pumps of each forward/sftp/attach AND reaps its
    // runtime map entry — so an idle forward whose outbound pump is blocked on read() (and would
    // otherwise never observe the closed out_tx) is killed and unregistered, not leaked. We run the
    // closers before clearing the inbound-sink registry; clearing the latter then ends any inbound
    // pump that the closer did not already abort. Dropping out_tx and letting the forwarder drain
    // closes the outbound queue so the writer drains and exits.
    // Requests still running give up first (a write to a target that takes no input) or finish (a
    // capture, a shutdown), so one that opened a channel has registered its closer before the
    // closers run.
    conn.closed.cancel();
    // A pump waiting for its client's credits stops now: no more will come.
    conn.close_output_windows();
    beside.finish().await;
    let drained: Vec<_> = closers.lock().await.drain().map(|(_, c)| c).collect();
    for closer in drained {
        closer();
    }
    channels.lock().await.clear();
    drop(conn);
    drop(out_tx);
    draining.cancel();
    // The forwarder stops itself within `EVENT_DRAIN` once past a send; this only bounds a send
    // a peer that reads nothing holds.
    if tokio::time::timeout(EVENT_DRAIN * 2, &mut forwarder)
        .await
        .is_err()
    {
        forwarder.abort();
    }
    let _ = writer_task.await;
}

/// Prepare a Unix socket path: remove a stale socket, but never blindly unlink arbitrary files.
fn prepare_socket_path(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_socket() => {
            // If something is still listening, refuse rather than stomp it.
            match std::os::unix::net::UnixStream::connect(path) {
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AddrInUse,
                        "another process is listening on the control socket",
                    ));
                }
                Err(_) => std::fs::remove_file(path)?,
            }
        }
        Ok(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "control socket path is occupied by a non-socket file",
            ));
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    Ok(())
}

/// How long live connections get to unwind after shutdown before they are aborted.
const CONNECTION_DRAIN: std::time::Duration = std::time::Duration::from_secs(2);

/// Bind the Unix control socket (mode `0600`) and serve connections until shutdown is signalled.
///
/// Returning is what lets the daemon exit, so this does not return while a connection still has
/// a reply queued: every live connection observes the same shutdown signal, flushes its writer
/// and ends, and those tasks are joined here (aborted after a short grace). Without the join, the
/// reply to the very command that asked for the shutdown raced the process exit, and the client
/// saw its connection close with the request still pending.
///
/// # Errors
/// Returns an I/O error if the socket cannot be prepared or bound.
pub async fn serve_unix<S: ControlService>(
    service: Arc<S>,
    path: &Path,
    allowed_peer_uids: Vec<u32>,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    prepare_socket_path(path)?;
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    let self_uid = crate::peer::self_uid();
    tracing::info!(socket = %path.display(), "control socket listening");
    let mut connections = JoinSet::new();

    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            // Reap finished connection tasks so the set does not grow without bound.
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _addr)) => {
                        // Reject unauthorized peers (plan §18). The socket is already 0600; this
                        // adds an SO_PEERCRED uid check (Linux) and fails closed if unknown.
                        if !crate::peer::validate_peer(&stream, self_uid, &allowed_peer_uids) {
                            tracing::warn!("rejected control connection from unauthorized peer");
                            drop(stream);
                            continue;
                        }
                        let service = service.clone();
                        let shutdown = shutdown.clone();
                        let (read_half, write_half) = stream.into_split();
                        connections.spawn(async move {
                            handle_connection(service, read_half, write_half, shutdown).await;
                        });
                    }
                    Err(e) => tracing::warn!(error = %e, "accept failed"),
                }
            }
        }
    }

    // Stop accepting first, then drain: connections unwind on the signal they already hold.
    drop(listener);
    let _ = std::fs::remove_file(path);
    drain_connections(connections).await;
    tracing::info!("control socket closed");
    Ok(())
}

/// Let live connections unwind on the shutdown signal they already hold, then abort whatever
/// is left after [`CONNECTION_DRAIN`] and join it all.
pub(crate) async fn drain_connections(mut connections: JoinSet<()>) {
    let grace = tokio::time::sleep(CONNECTION_DRAIN);
    tokio::pin!(grace);
    loop {
        tokio::select! {
            () = &mut grace => break,
            next = connections.join_next() => {
                if next.is_none() {
                    break;
                }
            }
        }
    }
    connections.abort_all();
    while connections.join_next().await.is_some() {}
}

/// Serve a single connection over stdio (protocol on stdin/stdout; diagnostics stay on stderr).
pub async fn serve_stdio<S: ControlService>(service: Arc<S>, shutdown: watch::Receiver<bool>) {
    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();
    handle_connection(service, stdin, stdout, shutdown).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::read_frame;
    use crate::service::BroadcastEvents;
    use sealant_protocol::{
        CaptureMethod, ChannelId, Command, CommandResult, Confidence, ControlRequest,
        EventEnvelope, EventId, EventPayload, MonotonicNanos, RuntimeHeartbeat, RuntimeId,
        RuntimeState, Sequence, StreamFrame, StreamPayload, WallClockMicros, encode_client,
    };
    use tokio::sync::broadcast;

    struct MockService {
        events: broadcast::Sender<EventEnvelope>,
    }

    impl ControlService for MockService {
        async fn handle_on_connection(
            &self,
            request: ControlRequest,
            _conn: &ConnHandle,
        ) -> ControlResponse {
            match request.command {
                Command::RuntimeHealth => {
                    ControlResponse::ok_with(request.request_id, CommandResult::Accepted)
                }
                _ => ControlResponse::error(
                    request.request_id,
                    ControlError::unknown_command("unsupported in mock"),
                ),
            }
        }
        type Events = BroadcastEvents;
        fn subscribe_events(&self) -> BroadcastEvents {
            self.events.subscribe().into()
        }
        fn max_frame_bytes(&self) -> u32 {
            64 * 1024
        }
    }

    fn heartbeat(seq: u64) -> EventEnvelope {
        EventEnvelope {
            schema_version: SCHEMA_VERSION,
            event_id: EventId::new(format!("evt_{seq}")),
            runtime_id: RuntimeId::new("rt_test"),
            execution_id: None,
            session_id: None,
            process_id: None,
            request_id: None,
            sequence: Sequence(seq),
            observed_at: WallClockMicros(1),
            monotonic_timestamp: MonotonicNanos(seq),
            capture_method: CaptureMethod::Internal,
            confidence: Confidence::Observed,
            payload: EventPayload::RuntimeHeartbeat(RuntimeHeartbeat {
                state: RuntimeState::Healthy,
            }),
        }
    }

    #[tokio::test]
    async fn dispatches_request_and_streams_events() {
        let (events_tx, _) = broadcast::channel(16);
        let service = Arc::new(MockService {
            events: events_tx.clone(),
        });
        let (_sd_tx, sd_rx) = watch::channel(false);

        // Wire a duplex pipe as the "connection".
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(service, server_read, server_write, sd_rx));

        // Send a runtime.health request.
        let request = ControlRequest::new(RequestId::new("req_1"), Command::RuntimeHealth);
        let body = sealant_protocol::encode_client(&ClientMessage::Request(request));
        write_frame(&mut client, &body, 64 * 1024)
            .await
            .expect("write");

        // Read the response.
        let resp_body = read_frame(&mut client, 64 * 1024)
            .await
            .expect("read")
            .expect("some");
        let resp = sealant_protocol::decode_server(&resp_body).expect("de");
        match resp {
            ServerMessage::Response(r) => {
                assert_eq!(r.request_id, RequestId::new("req_1"));
                assert!(r.is_ok());
            }
            other => panic!("expected response first, got {other:?}"),
        }

        // Publish a telemetry event; it should arrive on the connection.
        events_tx.send(heartbeat(7)).expect("broadcast");
        let evt_body = read_frame(&mut client, 64 * 1024)
            .await
            .expect("read")
            .expect("some");
        let evt = sealant_protocol::decode_server(&evt_body).expect("de");
        match evt {
            ServerMessage::Event(e) => assert_eq!(e.sequence, Sequence(7)),
            other => panic!("expected event, got {other:?}"),
        }

        drop(client);
        let _ = conn.await;
    }

    /// A service that asks for shutdown from inside the request it is answering, as
    /// `runtime.gracefulShutdown` does.
    struct ShutdownService {
        events: broadcast::Sender<EventEnvelope>,
        stop: watch::Sender<bool>,
    }

    impl ControlService for ShutdownService {
        async fn handle_on_connection(
            &self,
            request: ControlRequest,
            _conn: &ConnHandle,
        ) -> ControlResponse {
            let _ = self.stop.send(true);
            // The rest of the daemon's shutdown runs on other workers and is quick on an idle
            // runtime. Holding the reply back makes that teardown win every time, not sometimes.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            ControlResponse::ok_with(request.request_id, CommandResult::Accepted)
        }
        type Events = BroadcastEvents;
        fn subscribe_events(&self) -> BroadcastEvents {
            self.events.subscribe().into()
        }
        fn max_frame_bytes(&self) -> u32 {
            64 * 1024
        }
    }

    /// The daemon exits when `serve_unix` returns, which drops every task still running. The
    /// server runs on a runtime of its own here and that runtime is dropped the moment
    /// `serve_unix` returns, as a process exit would: the reply to the request that asked for the
    /// shutdown must already be on the wire.
    #[test]
    fn the_reply_to_a_shutdown_request_is_sent_before_serve_unix_returns() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("control.sock");
        let (stop, stopped) = watch::channel(false);
        let (events, _) = broadcast::channel(16);
        let service = Arc::new(ShutdownService { events, stop });

        let server_path = path.clone();
        let server = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            let uid = crate::peer::self_uid();
            let served = runtime.block_on(serve_unix(service, &server_path, vec![uid], stopped));
            drop(runtime);
            served
        });

        let client = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        client.block_on(async {
            let mut stream = loop {
                match tokio::net::UnixStream::connect(&path).await {
                    Ok(stream) => break stream,
                    Err(_) => tokio::time::sleep(std::time::Duration::from_millis(5)).await,
                }
            };
            let request = ControlRequest::new(
                RequestId::new("req_stop"),
                Command::RuntimeGracefulShutdown { grace_millis: None },
            );
            let body = sealant_protocol::encode_client(&ClientMessage::Request(request));
            write_frame(&mut stream, &body, 64 * 1024)
                .await
                .expect("write");
            let reply = read_frame(&mut stream, 64 * 1024)
                .await
                .expect("read")
                .expect("the reply must arrive before the connection closes");
            match sealant_protocol::decode_server(&reply).expect("decode") {
                ServerMessage::Response(response) => {
                    assert_eq!(response.request_id, RequestId::new("req_stop"));
                    assert!(response.is_ok());
                }
                other => panic!("expected the shutdown reply, got {other:?}"),
            }
        });
        server.join().expect("server thread").expect("serve_unix");
    }

    #[tokio::test]
    async fn malformed_frame_gets_error_response() {
        let (events_tx, _) = broadcast::channel(16);
        let service = Arc::new(MockService { events: events_tx });
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(4096);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(service, server_read, server_write, sd_rx));

        // Not a valid protobuf ClientMessage. Protobuf cannot salvage a requestId, so the daemon
        // answers with an `unknown` request id and a decode error.
        let body = b"this is not a valid protobuf frame \xff\x00\xfe";
        write_frame(&mut client, body, 4096).await.expect("write");

        let resp_body = read_frame(&mut client, 4096)
            .await
            .expect("read")
            .expect("some");
        let resp = sealant_protocol::decode_server(&resp_body).expect("de");
        match resp {
            ServerMessage::Response(r) => {
                assert_eq!(r.request_id, RequestId::new("unknown"));
                assert!(!r.is_ok());
            }
            other => panic!("expected error response, got {other:?}"),
        }
        drop(client);
        let _ = conn.await;
    }

    /// A service whose `RuntimeHealth` opens a channel ("chan_echo") on the connection: it registers
    /// an inbound sink and spawns a pump that echoes every inbound `Data` frame back out as an
    /// outbound `StreamFrame::Data`. Proves the ConnHandle/registry wiring end-to-end.
    struct EchoChannelService {
        events: broadcast::Sender<EventEnvelope>,
    }

    impl ControlService for EchoChannelService {
        async fn handle_on_connection(
            &self,
            request: ControlRequest,
            conn: &ConnHandle,
        ) -> ControlResponse {
            let channel = ChannelId::new("chan_echo");
            let (in_tx, mut in_rx) = mpsc::channel::<StreamPayload>(8);
            conn.register_channel(channel.clone(), in_tx).await;
            let out_tx = conn.out_tx.clone();
            tokio::spawn(async move {
                let mut seq = 0u64;
                while let Some(payload) = in_rx.recv().await {
                    match payload {
                        StreamPayload::Data { data } => {
                            let frame = StreamFrame::data(channel.clone(), seq, data);
                            seq += 1;
                            if out_tx.send(ServerMessage::Stream(frame)).await.is_err() {
                                break;
                            }
                        }
                        StreamPayload::End(_) => break,
                        StreamPayload::WindowUpdate { .. } => {}
                    }
                }
            });
            ControlResponse::ok_with(request.request_id, CommandResult::Accepted)
        }
        type Events = BroadcastEvents;
        fn subscribe_events(&self) -> BroadcastEvents {
            self.events.subscribe().into()
        }
        fn max_frame_bytes(&self) -> u32 {
            64 * 1024
        }
    }

    #[tokio::test]
    async fn inbound_stream_frames_route_to_registered_channel() {
        let (events_tx, _) = broadcast::channel(16);
        let service = Arc::new(EchoChannelService { events: events_tx });
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(service, server_read, server_write, sd_rx));

        // Open the echo channel via a request.
        let req = ControlRequest::new(RequestId::new("req_open"), Command::RuntimeHealth);
        let body = encode_client(&ClientMessage::Request(req));
        write_frame(&mut client, &body, 64 * 1024)
            .await
            .expect("write");
        // Drain the response.
        let resp = read_frame(&mut client, 64 * 1024)
            .await
            .expect("r")
            .expect("s");
        assert!(matches!(
            sealant_protocol::decode_server(&resp).expect("de"),
            ServerMessage::Response(_)
        ));

        // Send three inbound Data frames; they must echo back in order. A window update between
        // them, as an older gateway sends, changes nothing: credits are not used.
        for i in 0..3u8 {
            let frame = StreamFrame::data(ChannelId::new("chan_echo"), u64::from(i), vec![i; 4]);
            let body = encode_client(&ClientMessage::Stream(frame));
            write_frame(&mut client, &body, 64 * 1024).await.expect("w");
            let credit = StreamFrame::window_update(ChannelId::new("chan_echo"), 0, 4096);
            let body = encode_client(&ClientMessage::Stream(credit));
            write_frame(&mut client, &body, 64 * 1024).await.expect("w");
        }
        for i in 0..3u8 {
            let out = read_frame(&mut client, 64 * 1024)
                .await
                .expect("r")
                .expect("s");
            match sealant_protocol::decode_server(&out).expect("de") {
                ServerMessage::Stream(StreamFrame {
                    payload: StreamPayload::Data { data },
                    seq,
                    channel_id,
                }) => {
                    assert_eq!(channel_id, ChannelId::new("chan_echo"));
                    assert_eq!(seq, u64::from(i));
                    assert_eq!(data.as_slice(), &[i; 4]);
                }
                other => panic!("expected echoed data, got {other:?}"),
            }
        }

        drop(client);
        let _ = conn.await;
    }

    async fn read(client: &mut tokio::io::DuplexStream) -> ServerMessage {
        let body = read_frame(client, 64 * 1024).await.expect("r").expect("s");
        sealant_protocol::decode_server(&body).expect("de")
    }

    #[tokio::test]
    async fn a_connection_that_falls_behind_the_events_is_told_how_many_it_missed() {
        let (events_tx, _) = broadcast::channel(4);
        let service = Arc::new(MockService {
            events: events_tx.clone(),
        });
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(service, server_read, server_write, sd_rx));
        // Let the connection subscribe, then deliver one event so it has a place in the stream.
        tokio::task::yield_now().await;
        events_tx.send(heartbeat(0)).expect("broadcast");
        assert!(
            matches!(read(&mut client).await, ServerMessage::Event(e) if e.sequence == Sequence(0))
        );

        // A burst the connection cannot keep up with: the test runtime has one thread, so the
        // forwarder runs only after all ten are sent, and the channel holds four.
        for seq in 1..=10 {
            events_tx.send(heartbeat(seq)).expect("broadcast");
        }
        match read(&mut client).await {
            ServerMessage::EventsLagged(lagged) => {
                assert_eq!(lagged.missed, 6);
                assert_eq!(lagged.after_sequence, Some(Sequence(0)));
            }
            other => panic!("expected the lag notice, got {other:?}"),
        }
        for seq in 7..=10 {
            assert!(
                matches!(read(&mut client).await, ServerMessage::Event(e) if e.sequence == Sequence(seq))
            );
        }
        drop(client);
        let _ = conn.await;
    }

    #[tokio::test]
    async fn dropping_connection_tears_down_channels() {
        // The echo pump holds the inbound receiver; when the connection drops, handle_connection
        // clears the registry, dropping the inbound sender so the pump's recv() returns None and the
        // task exits. We observe this by confirming handle_connection returns (joins) after the
        // client disconnects, which only happens once the writer task drains — i.e. all clones of
        // out_tx (including the pump's) are gone.
        let (events_tx, _) = broadcast::channel(16);
        let service = Arc::new(EchoChannelService { events: events_tx });
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(service, server_read, server_write, sd_rx));

        let req = ControlRequest::new(RequestId::new("req_open"), Command::RuntimeHealth);
        let body = encode_client(&ClientMessage::Request(req));
        write_frame(&mut client, &body, 64 * 1024)
            .await
            .expect("write");
        let _ = read_frame(&mut client, 64 * 1024)
            .await
            .expect("r")
            .expect("s");

        // Disconnect. handle_connection must return promptly (channels torn down, writer drained).
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(5), conn)
            .await
            .expect("handle_connection should return after teardown")
            .expect("join");
    }

    /// Writes to `p_stuck` never finish, as for a process that takes no input. Other writes
    /// record their first byte when they finish, the lower bytes slower, so writes run out of
    /// order would record out of order. `listSessions` opens `chan_stuck`, whose far end takes
    /// one frame and then nothing.
    struct SlowService {
        events: broadcast::Sender<EventEnvelope>,
        written: std::sync::Mutex<Vec<u8>>,
        closed: Arc<std::sync::atomic::AtomicBool>,
        stuck: Mutex<Option<mpsc::Receiver<StreamPayload>>>,
    }

    impl SlowService {
        fn new() -> Arc<Self> {
            let (events, _) = broadcast::channel(16);
            Arc::new(Self {
                events,
                written: std::sync::Mutex::new(Vec::new()),
                closed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                stuck: Mutex::new(None),
            })
        }
    }

    impl ControlService for SlowService {
        async fn handle_on_connection(
            &self,
            request: ControlRequest,
            conn: &ConnHandle,
        ) -> ControlResponse {
            match request.command {
                Command::WriteStdin(args) => {
                    if args.process_id == Some(ProcessId::new("p_stuck")) {
                        std::future::pending::<()>().await;
                    }
                    let first = args.data.as_slice()[0];
                    tokio::time::sleep(Duration::from_millis(100 - u64::from(first) * 10)).await;
                    self.written.lock().expect("written").push(first);
                    ControlResponse::accepted(request.request_id)
                }
                Command::ListSessions => {
                    let (inbound, held) = mpsc::channel(1);
                    *self.stuck.lock().await = Some(held);
                    conn.register_channel(ChannelId::new("chan_stuck"), inbound)
                        .await;
                    let closed = self.closed.clone();
                    conn.register_closer(
                        ChannelId::new("chan_stuck"),
                        Box::new(move || closed.store(true, std::sync::atomic::Ordering::SeqCst)),
                    )
                    .await;
                    ControlResponse::accepted(request.request_id)
                }
                _ => ControlResponse::accepted(request.request_id),
            }
        }
        type Events = BroadcastEvents;
        fn subscribe_events(&self) -> BroadcastEvents {
            self.events.subscribe().into()
        }
        fn max_frame_bytes(&self) -> u32 {
            64 * 1024
        }
    }

    async fn request(client: &mut tokio::io::DuplexStream, id: &str, command: Command) {
        let request = ControlRequest::new(RequestId::new(id), command);
        let body = encode_client(&ClientMessage::Request(request));
        write_frame(client, &body, 64 * 1024).await.expect("write");
    }

    fn write_stdin(process: &str, byte: u8) -> Command {
        Command::WriteStdin(sealant_protocol::WriteStdinArgs {
            process_id: Some(ProcessId::new(process)),
            session_id: None,
            data: vec![byte].into(),
        })
    }

    async fn data(client: &mut tokio::io::DuplexStream, channel: &str) {
        let frame = StreamFrame::data(ChannelId::new(channel), 0, vec![7u8; 16]);
        let body = encode_client(&ClientMessage::Stream(frame));
        write_frame(client, &body, 64 * 1024).await.expect("write");
    }

    /// Read until a response to every id in `ids` has come; returns the ids in arrival order.
    async fn answers(client: &mut tokio::io::DuplexStream, ids: &[&str]) -> Vec<String> {
        let mut seen = Vec::new();
        while seen.len() < ids.len() {
            if let ServerMessage::Response(r) = read(client).await {
                assert!(r.is_ok(), "{r:?}");
                seen.push(r.request_id.as_str().to_owned());
            }
        }
        seen
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_to_a_process_that_takes_no_input_holds_up_nothing_else() {
        let service = SlowService::new();
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(
            service.clone(),
            server_read,
            server_write,
            sd_rx,
        ));

        request(&mut client, "w_stuck", write_stdin("p_stuck", 0)).await;
        for byte in 0..3u8 {
            request(&mut client, &format!("w{byte}"), write_stdin("p_ok", byte)).await;
        }
        request(&mut client, "health", Command::RuntimeHealth).await;
        let seen = tokio::time::timeout(
            Duration::from_secs(60),
            answers(&mut client, &["health", "w0", "w1", "w2"]),
        )
        .await
        .expect("a stuck write must not hold up the connection");
        assert_eq!(
            seen[0], "health",
            "a quick request is not queued behind writes"
        );
        // Writes to one process keep the order they were sent in.
        assert_eq!(*service.written.lock().expect("written"), vec![0, 1, 2]);

        // The stuck write is given up with the connection, which still ends.
        drop(client);
        tokio::time::timeout(Duration::from_secs(5), conn)
            .await
            .expect("handle_connection returns")
            .expect("join");
    }

    #[tokio::test(start_paused = true)]
    async fn a_channel_whose_far_end_stopped_reading_is_closed_alone() {
        let service = SlowService::new();
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(
            service.clone(),
            server_read,
            server_write,
            sd_rx,
        ));
        request(&mut client, "open", Command::ListSessions).await;
        answers(&mut client, &["open"]).await;

        // The far end takes one frame; the rest wait.
        let started = tokio::time::Instant::now();
        for _ in 0..3 {
            data(&mut client, "chan_stuck").await;
        }
        request(&mut client, "health", Command::RuntimeHealth).await;
        let mut end = None;
        let mut health = false;
        tokio::time::timeout(Duration::from_secs(60), async {
            while end.is_none() || !health {
                match read(&mut client).await {
                    ServerMessage::Response(r) if r.request_id == RequestId::new("health") => {
                        health = true;
                    }
                    ServerMessage::Stream(StreamFrame {
                        channel_id,
                        payload: StreamPayload::End(e),
                        ..
                    }) if channel_id == ChannelId::new("chan_stuck") => end = Some(e),
                    other => panic!("unexpected {other:?}"),
                }
            }
        })
        .await
        .expect("a stalled channel must not hold up the connection for good");
        let waited = started.elapsed();
        assert!(
            waited >= INBOUND_STALL && waited < INBOUND_STALL + Duration::from_secs(1),
            "held for {waited:?}"
        );
        let end = end.expect("end");
        assert!(end.error.is_some(), "the End says why: {end:?}");
        assert!(
            service.closed.load(std::sync::atomic::Ordering::SeqCst),
            "the channel's closer ran"
        );

        // Frames still in flight for the closed channel are dropped, and hold nothing up.
        data(&mut client, "chan_stuck").await;
        let again = tokio::time::Instant::now();
        request(&mut client, "health2", Command::RuntimeHealth).await;
        answers(&mut client, &["health2"]).await;
        assert!(again.elapsed() < Duration::from_secs(1));

        drop(client);
        let _ = conn.await;
    }

    #[tokio::test]
    async fn a_request_that_fails_to_parse_is_answered_with_its_own_id() {
        let (events_tx, _) = broadcast::channel(16);
        let service = Arc::new(MockService { events: events_tx });
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(4096);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(service, server_read, server_write, sd_rx));

        // ClientMessage { request: ControlRequest { request_id: "req_bad" } }, with no command.
        let mut body = vec![0x0a, 0x09, 0x12, 0x07];
        body.extend_from_slice(b"req_bad");
        write_frame(&mut client, &body, 4096).await.expect("write");
        match read_small(&mut client).await {
            ServerMessage::Response(r) => {
                assert_eq!(r.request_id, RequestId::new("req_bad"));
                assert!(!r.is_ok());
            }
            other => panic!("expected an error response, got {other:?}"),
        }
        drop(client);
        let _ = conn.await;
    }

    async fn read_small(client: &mut tokio::io::DuplexStream) -> ServerMessage {
        let body = read_frame(client, 4096).await.expect("r").expect("s");
        sealant_protocol::decode_server(&body).expect("de")
    }

    /// Publishes an event, then answers.
    struct PublishingService {
        events: broadcast::Sender<EventEnvelope>,
    }

    impl ControlService for PublishingService {
        async fn handle_on_connection(
            &self,
            request: ControlRequest,
            _conn: &ConnHandle,
        ) -> ControlResponse {
            let _ = self.events.send(heartbeat(9));
            ControlResponse::accepted(request.request_id)
        }
        type Events = BroadcastEvents;
        fn subscribe_events(&self) -> BroadcastEvents {
            self.events.subscribe().into()
        }
        fn max_frame_bytes(&self) -> u32 {
            64 * 1024
        }
    }

    #[tokio::test]
    async fn events_published_just_before_the_connection_closes_still_go_out() {
        use tokio::io::AsyncWriteExt as _;
        let (events, _) = broadcast::channel(16);
        let service = Arc::new(PublishingService { events });
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(service, server_read, server_write, sd_rx));
        tokio::task::yield_now().await;

        // The client asks, then stops writing at once: the connection closes right after the
        // answer, with the event just published.
        request(&mut client, "last", Command::RuntimeHealth).await;
        client.shutdown().await.expect("shutdown");
        let mut event = false;
        while let Ok(Some(body)) = read_frame(&mut client, 64 * 1024).await {
            if let ServerMessage::Event(e) = sealant_protocol::decode_server(&body).expect("de") {
                event |= e.sequence == Sequence(9);
            }
        }
        assert!(event, "the last event was dropped");
        let _ = conn.await;
    }

    #[tokio::test]
    async fn past_its_limit_a_connection_answers_queue_full_at_once() {
        let service = SlowService::new();
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(256 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(service, server_read, server_write, sd_rx));
        for i in 0..MAX_REQUESTS_BESIDE {
            request(&mut client, &format!("w{i}"), write_stdin("p_stuck", 0)).await;
        }
        request(&mut client, "one_more", write_stdin("p_stuck", 0)).await;
        match tokio::time::timeout(Duration::from_secs(5), read(&mut client))
            .await
            .expect("answered at once")
        {
            ServerMessage::Response(r) => {
                assert_eq!(r.request_id, RequestId::new("one_more"));
                let ResponseOutcome::Error { error } = r.outcome else {
                    panic!("expected an error");
                };
                assert_eq!(error.code, ControlErrorCode::QueueFull);
            }
            other => panic!("expected the refusal, got {other:?}"),
        }
        drop(client);
        let _ = conn.await;
    }

    /// Hands the test the gate of each `events.replaySpooled` it answers (a request run beside
    /// the reader, as a forward's open is), and answers only once the connection's writer is gone:
    /// it first queues a frame larger than the client's pipe, which the client never reads.
    struct UnansweredService {
        events: broadcast::Sender<EventEnvelope>,
        gates: mpsc::UnboundedSender<crate::service::AnswerGate>,
    }

    impl ControlService for UnansweredService {
        async fn handle_on_connection(
            &self,
            request: ControlRequest,
            conn: &ConnHandle,
        ) -> ControlResponse {
            let _ = self.gates.send(conn.after_answer());
            let stuck = StreamFrame::data(ChannelId::new("chan_big"), 0, vec![0u8; 32 * 1024]);
            let _ = conn.out_tx.send(ServerMessage::Stream(stuck)).await;
            conn.out_tx.closed().await;
            ControlResponse::accepted(request.request_id)
        }
        type Events = BroadcastEvents;
        fn subscribe_events(&self) -> BroadcastEvents {
            self.events.subscribe().into()
        }
        fn max_frame_bytes(&self) -> u32 {
            64 * 1024
        }
    }

    /// A channel's gate opens only once its request's answer is queued: when the client leaves
    /// before it can be, the gate closes, and the channel is told nobody will read it.
    #[tokio::test]
    async fn a_gate_closes_when_its_answer_can_never_be_queued() {
        let (events, _) = broadcast::channel(16);
        let (gates, mut handed) = mpsc::unbounded_channel();
        let service = Arc::new(UnansweredService { events, gates });
        let (_sd_tx, sd_rx) = watch::channel(false);
        let (mut client, server) = tokio::io::duplex(1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(handle_connection(service, server_read, server_write, sd_rx));

        request(&mut client, "replay", Command::EventsReplaySpooled).await;
        let gate = handed.recv().await.expect("the request takes a gate");
        drop(client);
        let opened = tokio::time::timeout(Duration::from_secs(5), gate.opened())
            .await
            .expect("the gate settles once the request is over");
        assert!(!opened, "no answer was queued, so the gate must not open");
        let _ = conn.await;
    }
}
