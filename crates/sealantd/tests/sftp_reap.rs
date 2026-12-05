//! An SFTP bridge whose `sftp-server` exits by itself, with no `closeSftp` from the client,
//! leaves nothing behind: not in the runtime, and not on the long-lived control connection (no
//! inbound sink, closer or output window). A test binary of its own, because it points
//! `SEALANT_SFTP_SERVER_PATH` at a stand-in server.

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sealant_control::{ConnHandle, ControlService};
use sealant_protocol::{
    ChannelId, Command, CommandResult, ControlRequest, OpenSftpArgs, RequestId, ResponseOutcome,
    ServerMessage, StreamPayload,
};
use sealant_runtime_core::{RuntimeConfig, new_runtime_id};
use sealantd::Runtime;
use sealantd::shutdown::ShutdownSignal;

const BRIDGES: usize = 20;

#[test]
fn sftp_bridges_that_exit_by_themselves_leave_nothing_behind() {
    let tmp = tempfile::tempdir().expect("tmp");
    // A server that writes a reply and exits at once, as one does when its client is done.
    let server = tmp.path().join("sftp-server");
    std::fs::write(&server, "#!/bin/sh\nprintf reply\nexit 0\n").expect("write the server");
    std::fs::set_permissions(&server, std::os::unix::fs::PermissionsExt::from_mode(0o755))
        .expect("make it runnable");
    // SAFETY: the first thing this binary's only test does, before it starts a thread or runs
    // anything that reads the environment.
    unsafe { std::env::set_var("SEALANT_SFTP_SERVER_PATH", &server) };

    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio")
        .block_on(run(tmp.path()));
}

async fn run(workspace: &std::path::Path) {
    let mut config = RuntimeConfig::new(new_runtime_id());
    config.workspace_root = workspace.to_path_buf();
    let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(2_000)));
    runtime.mark_healthy();

    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<ServerMessage>(256);
    let ended = Arc::new(Mutex::new(Vec::<ChannelId>::new()));
    let seen = ended.clone();
    tokio::spawn(async move {
        while let Some(message) = out_rx.recv().await {
            if let ServerMessage::Stream(frame) = message
                && matches!(frame.payload, StreamPayload::End(_))
            {
                seen.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(frame.channel_id);
            }
        }
    });
    let (_shutdown_tx, shutdown) = tokio::sync::watch::channel(false);
    let conn = ConnHandle {
        out_tx,
        channels: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        closers: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        shutdown,
        stop_events: Arc::new(tokio::sync::Notify::new()),
        closed: tokio_util::sync::CancellationToken::new(),
        live_events: Arc::new(tokio::sync::Mutex::new(())),
        windows: Arc::new(Mutex::new(HashMap::new())),
        events_stopped: Arc::new(AtomicBool::new(false)),
        answer: sealant_control::AnswerSlot::default(),
    };

    for i in 0..BRIDGES {
        let open = Command::OpenSftp(OpenSftpArgs {
            execution_id: None,
            cwd: None,
            user: None,
            output_window_bytes: Some(64 * 1024),
        });
        let request = ControlRequest::new(RequestId::new(format!("sftp-{i}")), open);
        match runtime.handle_on_connection(request, &conn).await.outcome {
            ResponseOutcome::Ok {
                result: Some(CommandResult::SftpOpened(_)),
            } => {}
            other => panic!("open sftp: {other:?}"),
        }
    }

    let settled = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let ends = ended.lock().unwrap_or_else(|e| e.into_inner()).len();
            let left = (
                runtime.sftp_count(),
                conn.channels.lock().await.len(),
                conn.closers.lock().await.len(),
                conn.windows.lock().unwrap_or_else(|e| e.into_inner()).len(),
            );
            if ends == BRIDGES && left == (0, 0, 0, 0) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        settled.is_ok(),
        "left behind: {} ends of {BRIDGES}, {} bridges, {} sinks, {} closers",
        ended.lock().unwrap_or_else(|e| e.into_inner()).len(),
        runtime.sftp_count(),
        conn.channels.try_lock().map_or(usize::MAX, |c| c.len()),
        conn.closers.try_lock().map_or(usize::MAX, |c| c.len()),
    );
    assert!(!conn.closed.is_cancelled(), "the connection is still open");
}
