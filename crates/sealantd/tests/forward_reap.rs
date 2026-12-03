//! A forward ends by itself once its target's side is done, with no `closeForward` from the
//! client: many short forwards over one long-lived control connection leave no socket, task or
//! map entry behind. A test binary of its own, so the descriptor count is this test's alone.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use sealant_control::{handle_connection, read_frame, write_frame};
use sealant_protocol::{
    ChannelId, ClientMessage, Command, CommandResult, ControlRequest, ForwardProtocol,
    OpenForwardArgs, RequestId, ResponseOutcome, ServerMessage, StreamEnd, StreamFrame,
    StreamPayload,
};
use sealant_runtime_core::{RuntimeConfig, new_runtime_id};
use sealantd::Runtime;
use sealantd::shutdown::ShutdownSignal;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::net::TcpListener;
use tokio::sync::watch;

const MAX: u32 = 8 * 1024 * 1024;
const FORWARDS: usize = 200;

fn open_descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .expect("/proc/self/fd")
        .count()
}

/// A target that writes a line and closes, before the client sends anything.
async fn closes_first() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _ = socket.write_all(b"bye\n").await;
            });
        }
    });
    port
}

/// A target that echoes until the client half-closes, then closes.
async fn echoes() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 || socket.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    port
}

async fn send(client: &mut DuplexStream, message: ClientMessage) {
    let body = sealant_protocol::encode_client(&message);
    write_frame(client, &body, MAX).await.expect("write");
}

/// Open `count` forwards to `port` on one connection, all at once, and read each to its `End`.
/// With `half_close`, the client writes a line on each and half-closes it once it opens, and
/// checks the line comes back; it never sends `closeForward`.
async fn run_forwards(client: &mut DuplexStream, port: u16, count: usize, half_close: bool) {
    for i in 0..count {
        let open = Command::OpenForward(OpenForwardArgs {
            host: "127.0.0.1".to_owned(),
            port,
            execution_id: None,
            protocol: ForwardProtocol::Tcp,
            dedicated: false,
            owner_session_id: None,
            output_window_bytes: None,
        });
        let request = ControlRequest::new(RequestId::new(format!("open_{port}_{i}")), open);
        send(client, ClientMessage::Request(request)).await;
    }
    let mut opened = HashSet::new();
    let mut read: HashMap<ChannelId, Vec<u8>> = HashMap::new();
    let mut ended = 0;
    tokio::time::timeout(Duration::from_secs(30), async {
        while ended < count {
            let body = read_frame(client, MAX).await.expect("read").expect("frame");
            match sealant_protocol::decode_server(&body).expect("decode") {
                ServerMessage::Response(response) => {
                    let ResponseOutcome::Ok {
                        result: Some(CommandResult::ForwardOpened(forward)),
                    } = response.outcome
                    else {
                        panic!("the forward opens: {response:?}");
                    };
                    let channel = forward.channel_id;
                    assert!(opened.insert(channel.clone()));
                    if half_close {
                        let data = StreamFrame::data(channel.clone(), 0, b"ping\n".to_vec());
                        send(client, ClientMessage::Stream(data)).await;
                        let end = StreamFrame::end(channel, 1, StreamEnd::default());
                        send(client, ClientMessage::Stream(end)).await;
                    }
                }
                ServerMessage::Stream(frame) => match frame.payload {
                    StreamPayload::Data { data } => {
                        read.entry(frame.channel_id)
                            .or_default()
                            .extend_from_slice(data.as_slice());
                    }
                    StreamPayload::End(end) => {
                        assert!(end.error.is_none(), "a clean end: {end:?}");
                        let want: &[u8] = if half_close { b"ping\n" } else { b"bye\n" };
                        assert_eq!(read.get(&frame.channel_id).map(Vec::as_slice), Some(want));
                        ended += 1;
                    }
                    StreamPayload::WindowUpdate { .. } => {}
                },
                _ => {}
            }
        }
    })
    .await
    .expect("every forward ends");
}

/// Wait until the daemon holds no forward and the process no more descriptors than `baseline`.
async fn back_to(runtime: &Runtime, baseline: usize, case: &str) {
    let settled = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if runtime.forward_count() == 0 && open_descriptors() <= baseline {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        settled.is_ok(),
        "{case}: {} forwards and {} descriptors left, against {baseline} before",
        runtime.forward_count(),
        open_descriptors()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_forwards_over_one_connection_leave_nothing_behind() {
    let first = closes_first().await;
    let echo = echoes().await;
    let mut config = RuntimeConfig::new(new_runtime_id());
    config.workspace_root = std::env::temp_dir();
    let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(1000)));
    runtime.mark_healthy();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (mut client, server) = tokio::io::duplex(1 << 20);
    let (read, write) = tokio::io::split(server);
    let connection = tokio::spawn(handle_connection(runtime.clone(), read, write, shutdown_rx));

    // One of each first, so what the runtime opens once (and keeps) is in the baseline.
    run_forwards(&mut client, first, 1, false).await;
    run_forwards(&mut client, echo, 1, true).await;
    back_to(&runtime, usize::MAX, "warm-up").await;
    let baseline = open_descriptors();

    run_forwards(&mut client, first, FORWARDS, false).await;
    back_to(&runtime, baseline, "the target closed first").await;

    run_forwards(&mut client, echo, FORWARDS, true).await;
    back_to(&runtime, baseline, "the client half-closed").await;

    // The connection itself is still up and answering.
    let health = ControlRequest::new(RequestId::new("health"), Command::RuntimeHealth);
    send(&mut client, ClientMessage::Request(health)).await;
    let body = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut client, MAX))
        .await
        .expect("answered")
        .expect("read")
        .expect("frame");
    assert!(matches!(
        sealant_protocol::decode_server(&body).expect("decode"),
        ServerMessage::Response(r) if r.is_ok()
    ));
    drop(client);
    let _ = tokio::time::timeout(Duration::from_secs(5), connection).await;
}
