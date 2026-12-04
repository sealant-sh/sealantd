//! SFTP-equivalent light bridge (gateway consolidation §1.C).
//!
//! SFTP is a request/response binary protocol over one bidirectional byte stream — exactly what the
//! reliable [`ChannelId`] conduit provides. Rather than implement file semantics, we spawn the
//! standalone in-container `sftp-server` binary and bridge its stdio to the channel: inbound
//! [`StreamPayload::Data`] → child stdin, child stdout → outbound [`StreamFrame::Data`]. The daemon
//! stays a dumb byte conduit; payload never touches the telemetry bus.
//!
//! Provisioning note (cross-repo): the binary must be the standalone `sftp-server`
//! (`/usr/lib/openssh/sftp-server` on Debian/Ubuntu, `/usr/libexec/openssh/sftp-server` on Fedora),
//! NOT sshd's `internal-sftp`. §4 (sshd removal) must preserve that binary.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};

use sealant_protocol::{
    ChannelId, ControlError, ControlErrorCode, ServerMessage, StreamEnd, StreamFrame, StreamPayload,
};
use sealant_runtime_core::OutputWindow;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot};

use crate::identity::RunAs;
use crate::spawn::spawn_tokio;

/// Read-buffer size for the stdout→gateway pump.
const READ_BUF: usize = 64 * 1024;

/// Standard locations of the standalone `sftp-server` binary across distros.
const SFTP_SERVER_PATHS: &[&str] = &[
    "/usr/lib/openssh/sftp-server",     // Debian / Ubuntu (openssh-client)
    "/usr/libexec/openssh/sftp-server", // Fedora / RHEL
    "/usr/lib/ssh/sftp-server",         // Arch
    "/usr/libexec/sftp-server",         // misc
];

/// Resolve the `sftp-server` binary path, honoring the `SEALANT_SFTP_SERVER_PATH` override.
#[must_use]
pub fn resolve_sftp_server() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("SEALANT_SFTP_SERVER_PATH")
        && !path.is_empty()
        && Path::new(&path).exists()
    {
        return Some(PathBuf::from(path));
    }
    SFTP_SERVER_PATHS
        .iter()
        .map(PathBuf::from)
        .find(|p| p.exists())
}

#[derive(Debug)]
struct SftpEntry {
    /// The waiter joins the pump itself, before it sends the channel's `End`.
    stdout_to_gateway: tokio::task::AbortHandle,
    stdin_from_gateway: tokio::task::JoinHandle<()>,
    /// Holds the child's spawn-gate guard: aborting it drops the guard, handing the pid back to
    /// the orphan reaper (the `kill_on_drop` child is then reaped by Tokio's background queue).
    waiter: tokio::task::JoinHandle<()>,
}

impl SftpEntry {
    fn abort(&self) {
        self.stdout_to_gateway.abort();
        self.stdin_from_gateway.abort();
        self.waiter.abort();
    }
}

/// An open SFTP bridge.
#[derive(Debug)]
pub struct SftpBridge {
    /// The inbound sink (gateway → child stdin) the caller registers in the connection's channel
    /// registry.
    pub inbound: mpsc::Sender<StreamPayload>,
    /// Resolves (closed) once the bridge is over: its `sftp-server` exited and its `End` went
    /// out, or a close ended it. It has left the runtime by then.
    pub ended: oneshot::Receiver<()>,
}

/// Registry of live SFTP bridges, keyed by channel id. A bridge whose `sftp-server` exits leaves
/// it by itself; connection-scoped teardown drops the inbound sinks; [`SftpRuntime::close`] aborts
/// a single bridge (and `kill_on_drop` reaps the child).
#[derive(Debug, Default)]
pub struct SftpRuntime {
    inner: Arc<Mutex<HashMap<ChannelId, SftpEntry>>>,
}

impl SftpRuntime {
    /// An empty SFTP runtime. Its children spawn through the process-wide spawn gate, so the
    /// orphan reaper never steals their exit status from the waiter.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether an `sftp-server` binary is available in this container.
    #[must_use]
    pub fn available() -> bool {
        resolve_sftp_server().is_some()
    }

    /// Open an SFTP bridge bound to `channel_id`, spawning `sftp-server` in `cwd`: as root with
    /// the daemon's environment, or, with `as_user`, as that user with exactly the environment it
    /// names (the caller resolved and admitted the user, and made their private directories).
    ///
    /// Returns the bridge's inbound sink and the signal that it ended ([`SftpBridge`]). With a
    /// `window` (`channel.output-window.v1`), the child's output waits for the client's credits
    /// before each chunk.
    ///
    /// # Errors
    /// Returns [`ControlErrorCode::FeatureUnavailable`] if no `sftp-server` binary exists, or
    /// [`ControlErrorCode::ProcessStartFailed`] if it cannot be spawned.
    pub fn open(
        &self,
        channel_id: ChannelId,
        cwd: &Path,
        as_user: Option<(&RunAs, &[(String, String)])>,
        out_tx: mpsc::Sender<ServerMessage>,
        window: Option<Arc<OutputWindow>>,
    ) -> Result<SftpBridge, ControlError> {
        let binary = resolve_sftp_server().ok_or_else(|| {
            ControlError::new(
                ControlErrorCode::FeatureUnavailable,
                "no sftp-server binary found (expected /usr/lib/openssh/sftp-server or similar)"
                    .to_owned(),
            )
        })?;
        self.open_binary(&binary, channel_id, cwd, as_user, out_tx, window)
    }

    /// [`SftpRuntime::open`] with `binary` as the `sftp-server`.
    fn open_binary(
        &self,
        binary: &Path,
        channel_id: ChannelId,
        cwd: &Path,
        as_user: Option<(&RunAs, &[(String, String)])>,
        out_tx: mpsc::Sender<ServerMessage>,
        window: Option<Arc<OutputWindow>>,
    ) -> Result<SftpBridge, ControlError> {
        let mut command = Command::new(binary);
        command.current_dir(cwd);
        command.stdin(Stdio::piped());
        command.stdout(Stdio::piped());
        command.stderr(Stdio::null());
        command.kill_on_drop(true);
        if let Some((user, env)) = as_user {
            command.env_clear();
            command.envs(env.iter().map(|(key, value)| (key, value)));
            user.apply(command.as_std_mut());
        }
        // Spawn under the reap gate so the orphan reaper can never peek this child before its pid
        // is registered as one we spawned (see `crate::spawn`).
        let (mut child, spawned_pid) = spawn_tokio(&mut command).map_err(|e| {
            ControlError::process_start_failed(format!("{}: {e}", binary.display()))
        })?;

        let (mut stdin, mut stdout) = match (child.stdin.take(), child.stdout.take()) {
            (Some(stdin), Some(stdout)) => (stdin, stdout),
            _ => {
                // The kill_on_drop child never got a waiter; dropping the guard gives its pid
                // back to the reaper.
                drop(spawned_pid);
                return Err(ControlError::process_start_failed(
                    "sftp stdio missing".to_owned(),
                ));
            }
        };

        // gateway → child stdin (bounded so a slow child backpressures the gateway).
        let (inbound_tx, mut inbound_rx) = mpsc::channel::<StreamPayload>(64);
        let stdin_from_gateway = tokio::spawn(async move {
            while let Some(payload) = inbound_rx.recv().await {
                match payload {
                    StreamPayload::Data { data } => {
                        if stdin.write_all(data.as_slice()).await.is_err() {
                            break;
                        }
                    }
                    StreamPayload::WindowUpdate { .. } => {}
                    StreamPayload::End(_) => break,
                }
            }
            let _ = stdin.shutdown().await;
        });

        // child stdout → gateway (credits, when the channel has them, then the awaited send =
        // backpressure).
        let s2g_channel = channel_id.clone();
        let s2g_out = out_tx.clone();
        let stdout_to_gateway = tokio::spawn(async move {
            let mut buf = vec![0u8; READ_BUF];
            let mut seq: u64 = 0;
            loop {
                match stdout.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if let Some(window) = &window
                            && window.spend(n).await.is_err()
                        {
                            break;
                        }
                        let frame = StreamFrame::data(s2g_channel.clone(), seq, &buf[..n]);
                        seq = seq.wrapping_add(1);
                        if s2g_out.send(ServerMessage::Stream(frame)).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
        let stdout_pump = stdout_to_gateway.abort_handle();

        // Reap the child, then, once its last reply is sent, emit a final End{exit_code} on the
        // channel and leave the registry. The registry is held until the bridge is in it, so a
        // child that exits at once cannot leave before it arrives.
        let waiter_channel = channel_id.clone();
        let waiter_out = out_tx;
        let (ended_tx, ended) = oneshot::channel();
        let entries = self.inner.clone();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let waiter = tokio::spawn(async move {
            let status = child.wait().await;
            // Reaped: hand the pid straight back to the orphan reaper.
            drop(spawned_pid);
            // What the child wrote just before it exited is still in its pipe: the pump reads it
            // to the end (the pipe closed with the child) and sends it before the `End`, or the
            // client's last reply would be cut off. A close aborts the pump and this waiter both.
            let _ = stdout_to_gateway.await;
            let exit_code = status.ok().and_then(|s| s.code());
            let end = StreamFrame::end(
                waiter_channel.clone(),
                u64::MAX,
                StreamEnd {
                    exit_code,
                    signal: None,
                    error: None,
                },
            );
            let _ = waiter_out.send(ServerMessage::Stream(end)).await;
            // Nothing more comes on the channel: forget the bridge (its tasks are done or end
            // with the child's pipes).
            let gone = entries
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&waiter_channel);
            drop(gone);
            drop(ended_tx);
        });
        inner.insert(
            channel_id,
            SftpEntry {
                stdout_to_gateway: stdout_pump,
                stdin_from_gateway,
                waiter,
            },
        );
        drop(inner);
        Ok(SftpBridge {
            inbound: inbound_tx,
            ended,
        })
    }

    /// Close an SFTP bridge eagerly. Idempotent.
    pub fn close(&self, channel_id: &ChannelId) {
        if let Some(entry) = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(channel_id)
        {
            // Aborting the waiter drops the spawn-gate guard it holds, so the pid goes back to
            // the orphan reaper; the kill_on_drop child is reaped by Tokio's background queue.
            entry.abort();
        }
    }

    /// Close every bridge (the executor is ending: an `sftp-server` writes files). Returns how
    /// many were open.
    pub fn close_all(&self) -> usize {
        let entries: Vec<SftpEntry> = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, entry)| entry)
            .collect();
        for entry in &entries {
            entry.abort();
        }
        entries.len()
    }

    /// Number of live bridges.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Whether there are no live bridges.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn availability_matches_resolution() {
        assert_eq!(SftpRuntime::available(), resolve_sftp_server().is_some());
    }

    #[tokio::test]
    async fn open_without_binary_reports_unavailable() {
        // When no sftp-server binary is present (typical for macOS dev / minimal CI), open must
        // fail closed with FeatureUnavailable. If a real sftp-server is present, the bridge spawns
        // and the End frame is exercised by integration tests instead.
        if SftpRuntime::available() {
            let (out_tx, mut rx) = mpsc::channel::<ServerMessage>(8);
            let rt = SftpRuntime::new();
            let channel = ChannelId::new("chan_sftp");
            let inbound = rt
                .open(channel.clone(), Path::new("/tmp"), None, out_tx, None)
                .expect("sftp-server present: open should succeed")
                .inbound;
            // Closing inbound (End) makes sftp-server exit; we should observe an End frame.
            inbound
                .send(StreamPayload::End(StreamEnd::default()))
                .await
                .expect("send end");
            // Drain until an End arrives (sftp-server may emit nothing on a bare EOF).
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while let Some(msg) = rx.recv().await {
                    if matches!(
                        msg,
                        ServerMessage::Stream(StreamFrame {
                            payload: StreamPayload::End(_),
                            ..
                        })
                    ) {
                        break;
                    }
                }
            })
            .await;
            rt.close(&channel);
            return;
        }
        let (out_tx, _rx) = mpsc::channel::<ServerMessage>(8);
        let rt = SftpRuntime::new();
        let err = rt
            .open(
                ChannelId::new("chan_sftp"),
                Path::new("/tmp"),
                None,
                out_tx,
                None,
            )
            .expect_err("should be unavailable");
        assert_eq!(err.code, ControlErrorCode::FeatureUnavailable);
    }

    /// Drive a raw SFTP `SSH_FXP_INIT` handshake over the channel and assert the server replies with
    /// a `SSH_FXP_VERSION` packet. Proves the byte conduit faithfully bridges the binary protocol.
    /// Skipped when no `sftp-server` binary is present (e.g. macOS dev host / minimal CI).
    #[tokio::test]
    async fn sftp_init_handshake_returns_version() {
        if !SftpRuntime::available() {
            return;
        }
        let (out_tx, mut rx) = mpsc::channel::<ServerMessage>(64);
        let rt = SftpRuntime::new();
        let channel = ChannelId::new("chan_sftp_init");
        let inbound = rt
            .open(channel.clone(), Path::new("/tmp"), None, out_tx, None)
            .expect("open sftp bridge")
            .inbound;

        // SSH_FXP_INIT: u32 length=5, u8 type=1 (INIT), u32 version=3.
        let mut init = Vec::new();
        init.extend_from_slice(&5u32.to_be_bytes());
        init.push(1); // SSH_FXP_INIT
        init.extend_from_slice(&3u32.to_be_bytes());
        inbound
            .send(StreamPayload::data(sealant_protocol::Base64Bytes::new(
                init,
            )))
            .await
            .expect("send init");

        // Collect outbound bytes until we have a full packet; assert type byte == 2 (FXP_VERSION).
        let mut acc: Vec<u8> = Vec::new();
        let got_version = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                match rx.recv().await {
                    Some(ServerMessage::Stream(StreamFrame {
                        payload: StreamPayload::Data { data },
                        ..
                    })) => {
                        acc.extend_from_slice(data.as_slice());
                        if acc.len() >= 5 {
                            let len = u32::from_be_bytes([acc[0], acc[1], acc[2], acc[3]]) as usize;
                            if acc.len() >= 4 + len {
                                return acc[4] == 2; // SSH_FXP_VERSION
                            }
                        }
                    }
                    Some(_) => {}
                    None => return false,
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(got_version, "expected SSH_FXP_VERSION; got {acc:?}");
        rt.close(&channel);
    }

    /// A child that writes its last reply and exits at once: every byte reaches the channel
    /// before its `End`, even when the client is slow to read and the child has exited, and been
    /// reaped, while most of the reply still waits in its pipe.
    #[tokio::test]
    async fn the_last_reply_written_before_the_exit_arrives_before_the_end() {
        // Under a pipe's buffer, so the child exits without waiting for the reply to be read.
        const TRAILER: usize = 48 * 1024;
        let dir = tempfile::tempdir().expect("tmp");
        let server = dir.path().join("sftp-server");
        std::fs::write(
            &server,
            format!("#!/bin/sh\nhead -c {TRAILER} /dev/zero | tr '\\0' r\nexit 0\n"),
        )
        .expect("write the server");
        std::fs::set_permissions(&server, std::os::unix::fs::PermissionsExt::from_mode(0o755))
            .expect("make it runnable");
        let rt = SftpRuntime::new();
        for round in 0..10 {
            // A client that reads nothing yet: the queue's one slot is taken, so the pump holds
            // the reply's first part and the rest stays in the pipe while the child exits.
            let (out_tx, mut rx) = mpsc::channel::<ServerMessage>(1);
            out_tx
                .try_send(ServerMessage::Stream(StreamFrame::data(
                    ChannelId::new("other"),
                    0,
                    b"unread".as_slice(),
                )))
                .expect("fill the queue");
            let channel = ChannelId::new(format!("chan_sftp_last_{round}"));
            let bridge = rt
                .open_binary(&server, channel.clone(), dir.path(), None, out_tx, None)
                .expect("open the bridge");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let mut received = 0;
            let end = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    match rx.recv().await {
                        Some(ServerMessage::Stream(StreamFrame {
                            channel_id,
                            payload: StreamPayload::Data { data },
                            ..
                        })) if channel_id == channel => {
                            assert!(data.as_slice().iter().all(|b| *b == b'r'));
                            received += data.as_slice().len();
                        }
                        Some(ServerMessage::Stream(StreamFrame {
                            payload: StreamPayload::End(end),
                            ..
                        })) => return end,
                        Some(_) => {}
                        None => panic!("the bridge closed without an End"),
                    }
                }
            })
            .await
            .expect("the bridge ends");
            assert_eq!(end.exit_code, Some(0));
            assert_eq!(
                received, TRAILER,
                "round {round}: the End overtook the reply"
            );
            // Its exit took it out of the runtime, with no close.
            tokio::time::timeout(std::time::Duration::from_secs(5), bridge.ended)
                .await
                .expect("the bridge ends")
                .expect_err("ended drops, never sends");
            assert!(rt.is_empty(), "round {round}: an exited bridge stayed");
            drop(bridge.inbound);
        }
    }
}
