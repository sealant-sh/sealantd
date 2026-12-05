//! Direct forwarding: open a TCP connection (or a connected UDP socket) from inside the container
//! to `host:port` and pump both ways over a reliable [`ChannelId`] conduit (gateway §1.B).
//!
//! UDP keeps datagram boundaries by construction: one [`StreamPayload::Data`] frame is EXACTLY one
//! datagram, in both directions. The conduit is already message-framed, so nothing re-chunks it.
//!
//! This is a *raw byte conduit*: payload never touches the telemetry `EventBus`. Outbound (socket →
//! gateway) bytes become [`StreamFrame::Data`] on the connection's backpressured `out_tx`; inbound
//! (gateway → socket) [`StreamPayload`] frames arrive on an mpsc fed by the control reader. The
//! client's `End` half-closes the target's socket; the target's EOF ends the forward: sealantd
//! sends its one `End`, writes what the client had already sent, and closes the socket by itself
//! ([`OpenForward::ended`]). A client takes that `End` as the channel's full close and sends
//! nothing more, so a forward never waits on a client to say it is done.

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use sealant_process::SessionMark;
use sealant_protocol::{
    ChannelId, ControlError, ControlErrorCode, ForwardBindingRefusal, ForwardConnectReason,
    ForwardProtocol, ServerMessage, SessionId, StreamEnd, StreamFrame, StreamPayload,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use sealant_runtime_core::OutputWindow;

use crate::owner::{Connection, LiveProcFs, Owner, refusal_error, verify};

/// Read-buffer size for the socket→gateway pump (raw conduit; not a recorded stream).
pub const READ_BUF: usize = 64 * 1024;

/// One datagram is at most 65_507 payload bytes; a 64 KiB + header buffer never truncates.
const UDP_BUF: usize = 65_536;

/// How long a TCP forward's connect may take, name resolution included. The control server runs
/// a forward's open beside its reader and drops it when the connection closes, so this bounds
/// only how long the open's own response waits.
pub const CONNECT_DEADLINE: Duration = Duration::from_secs(5);

/// How long a forward whose target ended its side goes on writing what the client had already
/// sent, for a target that still reads, before its socket is closed regardless.
pub const FLUSH_AFTER_END: Duration = Duration::from_secs(5);

/// How long one address gets before the next one starts alongside it, so a stalled address
/// cannot use up the deadline its host's other addresses need (RFC 8305's default delay).
const ATTEMPT_DELAY: Duration = Duration::from_millis(250);

/// A failed dial.
#[derive(Debug, PartialEq, Eq)]
pub enum DialError {
    /// The connect failed: the reason a caller branches on, when the failure is one of those
    /// kinds, and what failed, for people.
    Connect {
        reason: Option<ForwardConnectReason>,
        message: String,
    },
    /// The host resolved to an address a bound forward may not reach.
    NotLoopback(String),
}

impl DialError {
    #[must_use]
    pub fn reason(&self) -> Option<ForwardConnectReason> {
        match self {
            Self::Connect { reason, .. } => *reason,
            Self::NotLoopback(_) => None,
        }
    }
}

impl From<DialError> for ControlError {
    fn from(error: DialError) -> Self {
        match error {
            DialError::Connect {
                reason: Some(reason),
                message,
            } => Self::new(ControlErrorCode::InternalError, message).with_detail(reason.detail()),
            DialError::Connect {
                reason: None,
                message,
            } => Self::new(ControlErrorCode::InternalError, message),
            DialError::NotLoopback(message) => Self::invalid_argument(message),
        }
    }
}

/// Which addresses a forward may connect to: a bound forward reaches only this machine, where
/// sealantd can see who holds the far end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Any,
    Loopback,
}

fn connect_reason(kind: io::ErrorKind) -> Option<ForwardConnectReason> {
    match kind {
        io::ErrorKind::ConnectionRefused => Some(ForwardConnectReason::ConnectionRefused),
        io::ErrorKind::NetworkUnreachable | io::ErrorKind::HostUnreachable => {
            Some(ForwardConnectReason::NetworkUnreachable)
        }
        io::ErrorKind::TimedOut => Some(ForwardConnectReason::DialTimeout),
        _ => None,
    }
}

/// How much a connect failure tells a caller, so the dial reports the most telling one across
/// a host's addresses: a refusal names the port, a timeout the host, unreachable the network.
fn telling(reason: Option<ForwardConnectReason>) -> u8 {
    match reason {
        Some(ForwardConnectReason::ConnectionRefused) => 3,
        Some(ForwardConnectReason::DialTimeout) => 2,
        Some(ForwardConnectReason::NetworkUnreachable) => 1,
        Some(ForwardConnectReason::NameUnresolved) | None => 0,
    }
}

/// Resolve `host` inside the container and connect to it by `deadline`.
///
/// # Errors
/// A [`DialError`] naming why, when the failure is one of the [`ForwardConnectReason`] kinds.
pub async fn dial(
    host: &str,
    port: u16,
    reach: Reach,
    deadline: Instant,
) -> Result<TcpStream, DialError> {
    let lookup = async {
        tokio::net::lookup_host((host, port))
            .await
            .map(Iterator::collect)
    };
    dial_resolved(host, port, reach, lookup, deadline).await
}

/// [`dial`] with the lookup supplied, so a test can resolve without the host's resolver.
async fn dial_resolved(
    host: &str,
    port: u16,
    reach: Reach,
    lookup: impl Future<Output = io::Result<Vec<SocketAddr>>>,
    deadline: Instant,
) -> Result<TcpStream, DialError> {
    let failed = |reason, cause: &dyn std::fmt::Display| DialError::Connect {
        reason,
        message: format!("forward connect to {host}:{port} failed: {cause}"),
    };
    let unresolved = Some(ForwardConnectReason::NameUnresolved);
    let addrs = match tokio::time::timeout_at(deadline, lookup).await {
        Ok(Ok(addrs)) => addrs,
        Ok(Err(e)) => return Err(failed(unresolved, &e)),
        Err(_) => return Err(failed(unresolved, &"the name did not resolve in time")),
    };
    if addrs.is_empty() {
        return Err(failed(unresolved, &"the name has no address"));
    }
    if reach == Reach::Loopback && !addrs.iter().all(|addr| addr.ip().is_loopback()) {
        return Err(DialError::NotLoopback(format!(
            "a bound forward reaches loopback only; {host} resolves to {addrs:?}"
        )));
    }

    let mut queue = addrs.into_iter();
    let mut attempts = JoinSet::new();
    let mut best: Option<io::Error> = None;
    let keep = |e: io::Error, best: &mut Option<io::Error>| {
        let better = best
            .as_ref()
            .is_none_or(|b| telling(connect_reason(e.kind())) > telling(connect_reason(b.kind())));
        if better {
            *best = Some(e);
        }
    };
    let mut start_next = true;
    loop {
        if start_next && let Some(addr) = queue.next() {
            attempts.spawn(TcpStream::connect(addr));
        }
        let more = queue.len() > 0;
        start_next = tokio::select! {
            joined = attempts.join_next() => match joined {
                Some(Ok(Ok(stream))) => return Ok(stream),
                Some(Ok(Err(e))) => {
                    keep(e, &mut best);
                    true
                }
                Some(Err(e)) => {
                    keep(io::Error::other(e), &mut best);
                    true
                }
                None if more => true,
                None => break,
            },
            () = tokio::time::sleep(ATTEMPT_DELAY), if more => true,
            () = tokio::time::sleep_until(deadline) => {
                keep(io::Error::from(io::ErrorKind::TimedOut), &mut best);
                break;
            }
        };
    }
    let error = best.unwrap_or_else(|| io::Error::from(io::ErrorKind::TimedOut));
    Err(failed(connect_reason(error.kind()), &error))
}

/// A live forward: the two pump tasks driving one TCP connection.
#[derive(Debug)]
struct ForwardEntry {
    socket_to_gateway: tokio::task::JoinHandle<()>,
    gateway_to_socket: tokio::task::JoinHandle<()>,
}

impl ForwardEntry {
    fn abort(&self) {
        self.socket_to_gateway.abort();
        self.gateway_to_socket.abort();
    }
}

type Forwards = Arc<Mutex<HashMap<ChannelId, ForwardEntry>>>;

fn lock(forwards: &Forwards) -> std::sync::MutexGuard<'_, HashMap<ChannelId, ForwardEntry>> {
    forwards.lock().unwrap_or_else(|e| e.into_inner())
}

/// Registry of live forwards, keyed by channel id. A TCP forward leaves it by itself once its
/// target's side ends; [`ForwardRuntime::close`] aborts a single forward eagerly, and
/// connection-scoped teardown closes every forward the connection opened.
#[derive(Debug, Default)]
pub struct ForwardRuntime {
    inner: Forwards,
}

/// An open forward.
#[derive(Debug)]
pub struct OpenForward {
    /// Where the client's frames go (gateway → target): the channel's inbound sink.
    pub inbound: mpsc::Sender<StreamPayload>,
    /// Resolves once the forward has sent its `End` (the target's side ended, a read failed, the
    /// owner exited) or was closed. Its channel's sink and closer can go then: the forward
    /// finishes writing what is queued, closes its socket and leaves the runtime by itself.
    pub ended: oneshot::Receiver<()>,
}

impl ForwardRuntime {
    /// An empty forward runtime.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Open a forward to `host:port` bound to `channel_id`.
    ///
    /// On success returns the [`OpenForward`]: the inbound sink (gateway → socket) the caller must
    /// register in the connection's channel registry so reader-routed `Stream` frames reach the
    /// socket, and word of the forward's end, when the caller forgets them. On connect failure
    /// returns a [`ControlError`] (the caller may also emit a `StreamFrame::End{error}`).
    ///
    /// With an `owner`, the forward opens only once the session's processes, and no other, hold
    /// the connection's far end ([`crate::owner`]); no byte crosses before. The dial and the check
    /// share one [`CONNECT_DEADLINE`]. The forward ends, with an `End` whose error is
    /// `owner-exited`, when the session's leader exits. With a `window`
    /// (`channel.output-window.v1`), what the target sends waits for the client's credits before
    /// each frame.
    ///
    /// Nothing the target sends is read before `start` resolves: the caller resolves it once the
    /// answer naming the channel is queued on `out_tx`, so no frame of the channel goes ahead of
    /// it, and a target that talks first waits in its own socket meanwhile. Resolving `false`
    /// says no answer will go out: the forward ends without a frame, as for a lost connection.
    ///
    /// # Errors
    /// Returns the [`dial`] error, as a [`ControlError`], when the TCP connect fails, an
    /// invalid-argument error for a bound UDP forward, and the refusal when the binding is
    /// refused ([`crate::owner::refusal_error`]).
    #[expect(
        clippy::too_many_arguments,
        reason = "a forward's target, binding and channel are each its own"
    )]
    pub async fn open(
        &self,
        channel_id: ChannelId,
        host: &str,
        port: u16,
        protocol: ForwardProtocol,
        owner: Option<ForwardOwner>,
        out_tx: mpsc::Sender<ServerMessage>,
        window: Option<Arc<OutputWindow>>,
        start: impl Future<Output = bool> + Send + 'static,
    ) -> Result<OpenForward, ControlError> {
        if protocol == ForwardProtocol::Udp {
            if owner.is_some() {
                return Err(ControlError::invalid_argument(
                    "a bound forward is TCP only".to_owned(),
                ));
            }
            return self
                .open_udp(channel_id, host, port, out_tx, window, start)
                .await;
        }
        let deadline = Instant::now() + CONNECT_DEADLINE;
        let stream = match &owner {
            None => dial(host, port, Reach::Any, deadline).await?,
            Some(owner) => {
                if *owner.exited.borrow() {
                    let refusal = ForwardBindingRefusal::OwnerExited;
                    return Err(refusal_error(refusal, owner.session_id.as_str()));
                }
                let stream = dial(host, port, Reach::Loopback, deadline).await?;
                verify_owner(&stream, owner, deadline).await?;
                stream
            }
        };
        let _ = stream.set_nodelay(true);
        let (read_half, mut write_half) = stream.into_split();

        // Inbound (gateway → socket): bounded so a slow socket backpressures the gateway.
        let (inbound_tx, mut inbound_rx) = mpsc::channel::<StreamPayload>(64);
        let (ended_tx, ended) = oneshot::channel();
        // Dropped once the write side is done: it wrote what was queued, or it stopped.
        let (wrote_tx, wrote) = oneshot::channel::<()>();

        // Held while the pumps start, so a forward that ends at once leaves the map after it
        // went in.
        let mut forwards = lock(&self.inner);

        // gateway → socket: write inbound Data; an inbound End half-closes the write side. It
        // also ends once the sink is dropped: the channel was forgotten after the forward ended.
        let gateway_to_socket = tokio::spawn(async move {
            let _wrote = wrote_tx;
            while let Some(payload) = inbound_rx.recv().await {
                match payload {
                    StreamPayload::Data { data } => {
                        if write_half.write_all(data.as_slice()).await.is_err() {
                            break;
                        }
                    }
                    // Flow-control credits are advisory; the mpsc depth already bounds us.
                    StreamPayload::WindowUpdate { .. } => {}
                    StreamPayload::End(_) => {
                        let _ = write_half.shutdown().await;
                        break;
                    }
                }
            }
            let _ = write_half.shutdown().await;
        });

        // socket → gateway: read raw bytes, push StreamFrame::Data (awaited = backpressure).
        // Once it stops, the forward is over: its End is sent, the caller is told, and what the
        // client already sent is written (a target that ended its side cleanly may still read
        // it) for at most `FLUSH_AFTER_END` before the socket closes.
        let s2g_channel = channel_id.clone();
        let owner_exit = owner.map(|owner| owner.exited);
        let write_pump = gateway_to_socket.abort_handle();
        let registry = self.inner.clone();
        let socket_to_gateway = tokio::spawn(async move {
            let end = if start.await {
                pump_socket_to_gateway(read_half, s2g_channel.clone(), out_tx, owner_exit, window)
                    .await
            } else {
                PumpEnd::Disconnected
            };
            let _ = ended_tx.send(());
            if matches!(end, PumpEnd::Eof) {
                let _ = tokio::time::timeout(FLUSH_AFTER_END, wrote).await;
            }
            write_pump.abort();
            lock(&registry).remove(&s2g_channel);
        });

        forwards.insert(
            channel_id,
            ForwardEntry {
                socket_to_gateway,
                gateway_to_socket,
            },
        );
        Ok(OpenForward {
            inbound: inbound_tx,
            ended,
        })
    }

    /// Open a connected-UDP forward to `host:port` bound to `channel_id`.
    ///
    /// `connect` pins the peer: sends need no address and receives only accept
    /// that peer's datagrams — the conduit stays point-to-point like the TCP
    /// path. UDP has no EOF, so the flow lives until an inbound `End` or an
    /// explicit close; transient ICMP-driven errors (nothing listening yet)
    /// never kill the pumps.
    ///
    /// # Errors
    /// Returns a [`ControlError`] with [`ControlErrorCode::InternalError`] when
    /// binding or resolving/connecting the socket fails.
    async fn open_udp(
        &self,
        channel_id: ChannelId,
        host: &str,
        port: u16,
        out_tx: mpsc::Sender<ServerMessage>,
        window: Option<Arc<OutputWindow>>,
        start: impl Future<Output = bool> + Send + 'static,
    ) -> Result<OpenForward, ControlError> {
        let socket = UdpSocket::bind(("0.0.0.0", 0)).await.map_err(|e| {
            ControlError::new(
                ControlErrorCode::InternalError,
                format!("udp forward bind failed: {e}"),
            )
        })?;
        socket.connect((host, port)).await.map_err(|e| {
            ControlError::new(
                ControlErrorCode::InternalError,
                format!("udp forward connect to {host}:{port} failed: {e}"),
            )
        })?;
        let socket = Arc::new(socket);

        // Inbound (gateway → socket): bounded so a fast gateway backpressures.
        let (inbound_tx, mut inbound_rx) = mpsc::channel::<StreamPayload>(64);
        // UDP has no end of its own: a flow lasts until it is closed, which drops this.
        let (ended_tx, ended) = oneshot::channel::<()>();

        // socket → gateway: every received datagram becomes exactly one Data frame.
        let s2g_channel = channel_id.clone();
        let s2g_out = out_tx.clone();
        let s2g_socket = Arc::clone(&socket);
        let socket_to_gateway = tokio::spawn(async move {
            let _ended = ended_tx;
            if !start.await {
                return;
            }
            let mut buf = vec![0u8; UDP_BUF];
            let mut seq: u64 = 0;
            loop {
                match s2g_socket.recv(&mut buf).await {
                    Ok(n) => {
                        if let Some(window) = &window
                            && window.spend(n).await.is_err()
                        {
                            return;
                        }
                        let frame = StreamFrame::data(s2g_channel.clone(), seq, &buf[..n]);
                        seq = seq.wrapping_add(1);
                        if s2g_out.send(ServerMessage::Stream(frame)).await.is_err() {
                            return; // connection gone
                        }
                    }
                    // ECONNREFUSED after an ICMP just means nothing listens yet;
                    // Linux delivers it once per probe, so this cannot hot-loop.
                    Err(_) => continue,
                }
            }
        });

        // gateway → socket: one Data frame = one send(); End retires the flow.
        let gateway_to_socket = tokio::spawn(async move {
            while let Some(payload) = inbound_rx.recv().await {
                match payload {
                    StreamPayload::Data { data } => {
                        // A datagram is delivered whole or not at all — a send
                        // error (e.g. ICMP-driven refusal) drops that one
                        // datagram, exactly UDP's own contract.
                        let _ = socket.send(data.as_slice()).await;
                    }
                    StreamPayload::WindowUpdate { .. } => {}
                    StreamPayload::End(_) => break,
                }
            }
        });

        lock(&self.inner).insert(
            channel_id,
            ForwardEntry {
                socket_to_gateway,
                gateway_to_socket,
            },
        );
        Ok(OpenForward {
            inbound: inbound_tx,
            ended,
        })
    }

    /// Close a forward eagerly, aborting both pumps. Idempotent.
    pub fn close(&self, channel_id: &ChannelId) {
        let entry = lock(&self.inner).remove(channel_id);
        if let Some(entry) = entry {
            entry.abort();
        }
    }

    /// Number of live forwards.
    #[must_use]
    pub fn len(&self) -> usize {
        lock(&self.inner).len()
    }

    /// Whether there are no live forwards.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The session a bound forward belongs to, as the runtime found it running.
#[derive(Debug)]
pub struct ForwardOwner {
    pub session_id: SessionId,
    /// Its leader's pid, which is also its Linux session id.
    pub leader_pid: i32,
    /// Who the leader runs as, and the marker its processes carry.
    pub mark: SessionMark,
    /// True once the leader has exited.
    pub exited: watch::Receiver<bool>,
}

/// Run the binding check off the async runtime, bounded by the dial's `deadline`.
async fn verify_owner(
    stream: &TcpStream,
    owner: &ForwardOwner,
    deadline: Instant,
) -> Result<(), ControlError> {
    let address = |a: io::Result<SocketAddr>| {
        a.map_err(|e| ControlError::internal(format!("forward address: {e}")))
    };
    let connection = Connection {
        local: address(stream.local_addr())?,
        peer: address(stream.peer_addr())?,
    };
    let (leader_pid, mark) = (owner.leader_pid, owner.mark.clone());
    let check = tokio::task::spawn_blocking(move || {
        let owner = Owner {
            leader_pid,
            uid: mark.uid,
            gid: mark.gid,
            marker: &mark.marker,
        };
        verify(&LiveProcFs, connection, owner, deadline.into_std())
    });
    let verdict = match tokio::time::timeout_at(deadline, check).await {
        Ok(Ok(verdict)) => verdict,
        Ok(Err(_)) | Err(_) => Err(ForwardBindingRefusal::Unverifiable),
    };
    let verdict = if *owner.exited.borrow() {
        Err(ForwardBindingRefusal::OwnerExited)
    } else {
        verdict
    };
    verdict.map_err(|refusal| refusal_error(refusal, owner.session_id.as_str()))
}

/// Resolves once a bound forward's owner has exited; never for a forward bound to nothing.
async fn owner_gone(exited: &mut Option<watch::Receiver<bool>>) {
    match exited {
        Some(exited) => {
            let _ = exited.wait_for(|exited| *exited).await;
        }
        None => std::future::pending().await,
    }
}

/// Why the socket pump stopped.
enum PumpEnd {
    Eof,
    ReadFailed(io::Error),
    OwnerExited,
    /// The connection is gone: no `End` is sent.
    Disconnected,
}

/// Pump the socket read half to the gateway, and send the forward's one final
/// `StreamFrame::End`: clean at EOF, with the error on a read error, and with `owner-exited`
/// when a bound forward's owner exits. Returns why it stopped.
async fn pump_socket_to_gateway(
    mut read_half: OwnedReadHalf,
    channel_id: ChannelId,
    out_tx: mpsc::Sender<ServerMessage>,
    mut owner_exit: Option<watch::Receiver<bool>>,
    window: Option<Arc<OutputWindow>>,
) -> PumpEnd {
    let mut buf = vec![0u8; READ_BUF];
    let mut seq: u64 = 0;
    let end = loop {
        let read = tokio::select! {
            biased;
            () = owner_gone(&mut owner_exit) => break PumpEnd::OwnerExited,
            read = read_half.read(&mut buf) => read,
        };
        let n = match read {
            Ok(0) => break PumpEnd::Eof,
            Ok(n) => n,
            Err(e) => break PumpEnd::ReadFailed(e),
        };
        if let Some(window) = &window {
            let spent = tokio::select! {
                biased;
                () = owner_gone(&mut owner_exit) => break PumpEnd::OwnerExited,
                spent = window.spend(n) => spent,
            };
            if spent.is_err() {
                return PumpEnd::Disconnected;
            }
        }
        let frame = StreamFrame::data(channel_id.clone(), seq, &buf[..n]);
        seq = seq.wrapping_add(1);
        let sent = tokio::select! {
            biased;
            () = owner_gone(&mut owner_exit) => break PumpEnd::OwnerExited,
            sent = out_tx.send(ServerMessage::Stream(frame)) => sent,
        };
        if sent.is_err() {
            return PumpEnd::Disconnected;
        }
    };
    let error = match &end {
        PumpEnd::Eof => None,
        PumpEnd::ReadFailed(e) => Some(e.to_string()),
        PumpEnd::OwnerExited => Some(ForwardBindingRefusal::OwnerExited.reason().to_owned()),
        PumpEnd::Disconnected => return end,
    };
    let frame = StreamFrame::end(
        channel_id,
        u64::MAX,
        StreamEnd {
            exit_code: None,
            signal: None,
            error,
        },
    );
    let _ = out_tx.send(ServerMessage::Stream(frame)).await;
    end
}

#[cfg(test)]
mod tests {
    use super::*;
    use sealant_protocol::{Base64Bytes, ControlResponse, RequestId};
    use tokio::net::TcpListener;

    /// Loopback echo: open a forward to an echo server, send bytes inbound, read them back as
    /// outbound `StreamFrame::Data`, and confirm a clean `End` on far-end close.
    #[tokio::test]
    async fn forward_loopback_echo_round_trips() {
        // Echo server.
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.expect("accept");
            let mut b = [0u8; 1024];
            loop {
                match s.read(&mut b).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if s.write_all(&b[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(256);
        let rt = ForwardRuntime::new();
        let channel = ChannelId::new("chan_fwd");
        let inbound = rt
            .open(
                channel.clone(),
                "127.0.0.1",
                addr.port(),
                ForwardProtocol::Tcp,
                None,
                out_tx,
                None,
                std::future::ready(true),
            )
            .await
            .expect("open forward")
            .inbound;
        assert_eq!(rt.len(), 1);

        // Send bytes inbound (gateway → socket).
        inbound
            .send(StreamPayload::data(Base64Bytes::new(b"hello".to_vec())))
            .await
            .expect("inbound send");

        // Read the echoed bytes back as outbound StreamFrame::Data.
        let mut got = Vec::new();
        while got.len() < 5 {
            match out_rx.recv().await.expect("out frame") {
                ServerMessage::Stream(StreamFrame {
                    payload: StreamPayload::Data { data },
                    channel_id,
                    ..
                }) => {
                    assert_eq!(channel_id, channel);
                    got.extend_from_slice(data.as_slice());
                }
                other => panic!("expected data frame, got {other:?}"),
            }
        }
        assert_eq!(&got, b"hello");

        // Half-close inbound → echo server sees EOF → far end closes → outbound End.
        inbound
            .send(StreamPayload::End(StreamEnd::default()))
            .await
            .expect("inbound end");
        loop {
            match out_rx.recv().await.expect("out frame") {
                ServerMessage::Stream(StreamFrame {
                    payload: StreamPayload::End(end),
                    ..
                }) => {
                    assert!(end.error.is_none(), "clean close, got {:?}", end.error);
                    break;
                }
                ServerMessage::Stream(StreamFrame {
                    payload: StreamPayload::Data { .. },
                    ..
                }) => {}
                other => panic!("expected end/data, got {other:?}"),
            }
        }

        rt.close(&channel);
        assert!(rt.is_empty());
    }

    /// An IDLE upstream (accepts, never writes) leaves the socket→gateway pump blocked on read().
    /// `close` must abort it and remove the map entry regardless — this is the teardown path that
    /// connection drop relies on. We also assert the upstream sees EOF, proving the FD was closed.
    #[tokio::test]
    async fn close_reaps_idle_forward_and_closes_socket() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (eof_tx, eof_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.expect("accept");
            // Never write; just wait for the peer (the daemon) to close, then signal EOF.
            let mut b = [0u8; 16];
            let n = s.read(&mut b).await.unwrap_or(0);
            assert_eq!(n, 0, "idle upstream must only see EOF");
            let _ = eof_tx.send(());
        });

        let (out_tx, _out_rx) = mpsc::channel::<ServerMessage>(8);
        let rt = ForwardRuntime::new();
        let channel = ChannelId::new("chan_idle");
        let _inbound = rt
            .open(
                channel.clone(),
                "127.0.0.1",
                addr.port(),
                ForwardProtocol::Tcp,
                None,
                out_tx,
                None,
                std::future::ready(true),
            )
            .await
            .expect("open forward")
            .inbound;
        assert_eq!(rt.len(), 1);

        // The socket→gateway pump is now blocked on read() (upstream never writes). close() must
        // still abort it and drop the entry — without depending on out_tx ever being observed.
        rt.close(&channel);
        assert!(rt.is_empty(), "close must remove the map entry");

        tokio::time::timeout(std::time::Duration::from_secs(5), eof_rx)
            .await
            .expect("upstream must see EOF once the aborted pump drops the socket")
            .expect("eof signal");
    }

    /// A target that closes first ends the forward on its own: once the channel's sink is
    /// forgotten (as the connection does on `ended`), the socket closes and the entry leaves the
    /// runtime, with no `close` from the client.
    #[tokio::test]
    async fn a_forward_whose_target_closes_first_leaves_by_itself() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.expect("accept");
            s.write_all(b"bye").await.expect("write");
        });

        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(8);
        let rt = ForwardRuntime::new();
        let opened = rt
            .open(
                ChannelId::new("chan_first"),
                "127.0.0.1",
                addr.port(),
                ForwardProtocol::Tcp,
                None,
                out_tx,
                None,
                std::future::ready(true),
            )
            .await
            .expect("open forward");
        loop {
            match out_rx.recv().await.expect("out frame") {
                ServerMessage::Stream(StreamFrame {
                    payload: StreamPayload::End(end),
                    ..
                }) => {
                    assert!(end.error.is_none(), "clean end: {end:?}");
                    break;
                }
                ServerMessage::Stream(_) => {}
                other => panic!("expected data or end, got {other:?}"),
            }
        }
        tokio::time::timeout(Duration::from_secs(5), opened.ended)
            .await
            .expect("the forward says it ended")
            .expect("ended, not dropped");
        drop(opened.inbound);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !rt.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the forward leaves the runtime by itself");
    }

    /// A target that sends more than a client's early-data mark (256 KiB) as soon as it accepts.
    async fn talks_first(bytes: usize) -> u16 {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.expect("accept");
            let _ = s.write_all(&vec![7u8; bytes]).await;
        });
        port
    }

    /// The answer naming the channel goes on the queue before anything the target sent, however
    /// much it sends at once: the start stands for the control server, which queues the answer
    /// and only then lets the forward go.
    #[tokio::test]
    async fn a_target_that_talks_first_is_sent_after_the_answer() {
        const BURST: usize = 1024 * 1024;
        let port = talks_first(BURST).await;
        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(256);
        let answer = out_tx.clone();
        let start = async move {
            let opened = ControlResponse::accepted(RequestId::new("open"));
            answer.send(ServerMessage::Response(opened)).await.is_ok()
        };
        let rt = ForwardRuntime::new();
        let _opened = rt
            .open(
                ChannelId::new("chan_talks"),
                "127.0.0.1",
                port,
                ForwardProtocol::Tcp,
                None,
                out_tx,
                None,
                start,
            )
            .await
            .expect("open forward");

        match out_rx.recv().await.expect("first message") {
            ServerMessage::Response(response) => assert_eq!(response.request_id.as_str(), "open"),
            other => panic!("the answer goes first, got {other:?}"),
        }
        let mut got = 0;
        loop {
            match out_rx.recv().await.expect("out frame") {
                ServerMessage::Stream(StreamFrame {
                    payload: StreamPayload::Data { data },
                    ..
                }) => got += data.as_slice().len(),
                ServerMessage::Stream(StreamFrame {
                    payload: StreamPayload::End(end),
                    ..
                }) => {
                    assert!(end.error.is_none(), "clean end: {end:?}");
                    break;
                }
                other => panic!("expected data or end, got {other:?}"),
            }
        }
        assert_eq!(got, BURST, "every byte follows the answer");
    }

    /// A forward whose answer never goes out (its client left) sends nothing, closes its socket
    /// with what the target sent unread, and leaves the runtime.
    #[tokio::test]
    async fn a_forward_whose_answer_never_goes_out_closes_unread() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (closed_tx, closed) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.expect("accept");
            s.write_all(b"hello").await.expect("write");
            let mut b = [0u8; 16];
            // EOF, or a reset: the daemon closed with the greeting unread.
            while let Ok(n) = s.read(&mut b).await
                && n > 0
            {}
            let _ = closed_tx.send(());
        });

        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(8);
        let rt = ForwardRuntime::new();
        let opened = rt
            .open(
                ChannelId::new("chan_unanswered"),
                "127.0.0.1",
                port,
                ForwardProtocol::Tcp,
                None,
                out_tx,
                None,
                std::future::ready(false),
            )
            .await
            .expect("open forward");

        tokio::time::timeout(Duration::from_secs(5), closed)
            .await
            .expect("the target sees its socket close")
            .expect("closed signal");
        let sent = tokio::time::timeout(Duration::from_secs(5), out_rx.recv())
            .await
            .expect("the forward lets go of the queue");
        assert!(sent.is_none(), "nothing goes out: {sent:?}");
        let _ = opened.ended.await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !rt.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the forward leaves the runtime");
    }

    /// UDP loopback echo: datagram boundaries must survive both directions —
    /// two sends arrive as two frames, never coalesced into one.
    #[tokio::test]
    async fn udp_forward_round_trips_datagrams() {
        let server = tokio::net::UdpSocket::bind(("127.0.0.1", 0))
            .await
            .expect("bind udp echo");
        let addr = server.local_addr().expect("addr");
        tokio::spawn(async move {
            let mut b = [0u8; 2048];
            loop {
                let Ok((n, peer)) = server.recv_from(&mut b).await else {
                    break;
                };
                if server.send_to(&b[..n], peer).await.is_err() {
                    break;
                }
            }
        });

        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(256);
        let rt = ForwardRuntime::new();
        let channel = ChannelId::new("chan_udp");
        let inbound = rt
            .open(
                channel.clone(),
                "127.0.0.1",
                addr.port(),
                ForwardProtocol::Udp,
                None,
                out_tx,
                None,
                std::future::ready(true),
            )
            .await
            .expect("open udp forward")
            .inbound;
        assert_eq!(rt.len(), 1);

        // Two distinct datagrams must come back as two distinct Data frames.
        for payload in [b"ping".as_slice(), b"pong!".as_slice()] {
            inbound
                .send(StreamPayload::data(Base64Bytes::new(payload.to_vec())))
                .await
                .expect("inbound send");
            match out_rx.recv().await.expect("echo frame") {
                ServerMessage::Stream(StreamFrame {
                    payload: StreamPayload::Data { data },
                    channel_id,
                    ..
                }) => {
                    assert_eq!(channel_id, channel);
                    assert_eq!(data.as_slice(), payload, "boundary must hold");
                }
                other => panic!("expected data frame, got {other:?}"),
            }
        }

        rt.close(&channel);
        assert!(rt.is_empty());
    }

    /// A loopback port bound but not listening, held for the test: a connect to it is refused,
    /// and nothing else can take the port meanwhile.
    fn refusing() -> (tokio::net::TcpSocket, SocketAddr) {
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.bind(([127, 0, 0, 1], 0).into()).expect("bind");
        let addr = socket.local_addr().expect("addr");
        (socket, addr)
    }

    /// A loopback listener whose accept queue is full: it drops SYNs, so a connect to it waits
    /// for an answer that does not come.
    async fn stalling() -> (TcpListener, Vec<TcpStream>, SocketAddr) {
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.bind(([127, 0, 0, 1], 0).into()).expect("bind");
        let addr = socket.local_addr().expect("addr");
        let listener = socket.listen(1).expect("listen");
        let mut queued = Vec::new();
        for _ in 0..16 {
            let connect = TcpStream::connect(addr);
            match tokio::time::timeout(Duration::from_millis(300), connect).await {
                Ok(Ok(stream)) => queued.push(stream),
                _ => break,
            }
        }
        (listener, queued, addr)
    }

    fn soon(ms: u64) -> Instant {
        Instant::now() + Duration::from_millis(ms)
    }

    async fn resolved(addrs: Vec<SocketAddr>) -> io::Result<Vec<SocketAddr>> {
        Ok(addrs)
    }

    #[tokio::test]
    async fn a_refused_forward_says_nothing_listens_there() {
        let (out_tx, _out_rx) = mpsc::channel::<ServerMessage>(8);
        let rt = ForwardRuntime::new();
        let (_reserved, addr) = refusing();
        let error = rt
            .open(
                ChannelId::new("chan_x"),
                "127.0.0.1",
                addr.port(),
                ForwardProtocol::Tcp,
                None,
                out_tx,
                None,
                std::future::ready(true),
            )
            .await
            .expect_err("nothing listens on a bound port");
        assert_eq!(error.code, ControlErrorCode::InternalError);
        assert_eq!(
            error.detail,
            Some(ForwardConnectReason::ConnectionRefused.detail())
        );
        assert!(rt.is_empty());
    }

    #[tokio::test]
    async fn a_name_that_does_not_resolve_says_so() {
        let lookup = async { Err(io::Error::other("no such host")) };
        let error = dial_resolved("nowhere", 80, Reach::Any, lookup, soon(1000))
            .await
            .expect_err("no such host");
        assert_eq!(error.reason(), Some(ForwardConnectReason::NameUnresolved));
    }

    #[tokio::test]
    async fn a_lookup_that_runs_out_of_time_is_unresolved_not_a_dial_timeout() {
        let lookup = std::future::pending();
        let error = dial_resolved("slow-dns", 80, Reach::Any, lookup, soon(100))
            .await
            .expect_err("the lookup never answers");
        assert_eq!(error.reason(), Some(ForwardConnectReason::NameUnresolved));
    }

    #[tokio::test]
    async fn a_target_that_never_answers_times_out() {
        let (_listener, _queued, addr) = stalling().await;
        let error = dial_resolved(
            "stalled",
            addr.port(),
            Reach::Any,
            resolved(vec![addr]),
            soon(300),
        )
        .await
        .expect_err("the accept queue is full");
        assert_eq!(error.reason(), Some(ForwardConnectReason::DialTimeout));
    }

    #[tokio::test]
    async fn a_stalled_first_address_does_not_block_a_working_one() {
        let (_listener, _queued, stalled) = stalling().await;
        let working = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let addr = working.local_addr().expect("addr");
        let stream = dial_resolved(
            "two",
            0,
            Reach::Any,
            resolved(vec![stalled, addr]),
            soon(2000),
        )
        .await
        .expect("the second address answers");
        assert_eq!(stream.peer_addr().expect("peer"), addr);
    }

    #[tokio::test]
    async fn a_refusal_outranks_a_timeout_on_another_address() {
        let (_listener, _queued, stalled) = stalling().await;
        let (_reserved, refused) = refusing();
        for addrs in [vec![stalled, refused], vec![refused, stalled]] {
            let error = dial_resolved("both", 0, Reach::Any, resolved(addrs), soon(600))
                .await
                .expect_err("neither address connects");
            assert_eq!(
                error.reason(),
                Some(ForwardConnectReason::ConnectionRefused)
            );
        }
    }

    #[test]
    fn a_refusal_tells_more_than_a_timeout_which_tells_more_than_unreachable() {
        let order = [
            Some(ForwardConnectReason::ConnectionRefused),
            Some(ForwardConnectReason::DialTimeout),
            Some(ForwardConnectReason::NetworkUnreachable),
            None,
        ];
        assert!(order.windows(2).all(|w| telling(w[0]) > telling(w[1])));
    }

    #[test]
    fn a_dial_error_becomes_an_internal_error_with_its_reason() {
        let error = ControlError::from(DialError::Connect {
            reason: Some(ForwardConnectReason::DialTimeout),
            message: "forward connect to x:1 failed".to_owned(),
        });
        assert_eq!(error.code, ControlErrorCode::InternalError);
        assert_eq!(
            error.detail,
            Some(serde_json::json!({ "reason": "dial-timeout" }))
        );
        let bare = ControlError::from(DialError::Connect {
            reason: None,
            message: String::new(),
        });
        assert_eq!(bare.detail, None);
        let elsewhere = ControlError::from(DialError::NotLoopback(String::new()));
        assert_eq!(elsewhere.code, ControlErrorCode::InvalidArgument);
    }
}
