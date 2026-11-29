//! Events an earlier run spooled and no client received reach the client that asks for them,
//! once, with `events.replaySpooled`.

use std::sync::Arc;
use std::time::Duration;

use sealant_control::{handle_connection, read_frame, write_frame};
use sealant_eventlog::{FsyncPolicy, Spool, SpoolConfig};
use sealant_protocol::{
    CaptureMethod, ClientMessage, Command, CommandResult, Confidence, ControlRequest,
    EventEnvelope, EventId, EventPayload, ExitReason, MonotonicNanos, ProcessExited, ProcessId,
    RequestId, ResponseOutcome, RuntimeId, SCHEMA_VERSION, Sequence, ServerMessage,
    SpooledEventsReplayed, WallClockMicros,
};
use sealant_runtime_core::{RuntimeConfig, new_runtime_id};
use sealantd::Runtime;
use sealantd::shutdown::ShutdownSignal;
use tokio::io::DuplexStream;
use tokio::sync::watch;

const MAX: u32 = 8 * 1024 * 1024;

/// A `process.exited` as the earlier run spooled it.
fn earlier_exit(seq: u64) -> EventEnvelope {
    EventEnvelope {
        schema_version: SCHEMA_VERSION,
        event_id: EventId::new(format!("evt_earlier_{seq}")),
        runtime_id: RuntimeId::new("rt_earlier"),
        execution_id: None,
        session_id: None,
        process_id: Some(ProcessId::new(format!("proc_{seq}"))),
        request_id: None,
        sequence: Sequence(seq),
        observed_at: WallClockMicros(1),
        monotonic_timestamp: MonotonicNanos(seq),
        capture_method: CaptureMethod::Internal,
        confidence: Confidence::Observed,
        payload: EventPayload::ProcessExited(ProcessExited {
            exit_code: Some(3),
            signal: None,
            reason: ExitReason::Exited,
            duration_micros: 1,
        }),
    }
}

async fn connect(runtime: &Arc<Runtime>) -> DuplexStream {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (client, server) = tokio::io::duplex(1 << 20);
    let (read, write) = tokio::io::split(server);
    let runtime = runtime.clone();
    tokio::spawn(async move {
        let _shutdown_tx = shutdown_tx;
        handle_connection(runtime, read, write, shutdown_rx).await;
    });
    client
}

/// Ask for the backlog; return the earlier run's events that arrived before the answer, and the
/// answer.
async fn replay(client: &mut DuplexStream, id: &str) -> (Vec<EventEnvelope>, u64) {
    let request = ControlRequest::new(RequestId::new(id), Command::EventsReplaySpooled);
    let body = sealant_protocol::encode_client(&ClientMessage::Request(request));
    write_frame(client, &body, MAX).await.expect("write");
    let mut earlier = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let body = read_frame(client, MAX).await.expect("read").expect("frame");
            match sealant_protocol::decode_server(&body).expect("decode") {
                ServerMessage::Event(env) if env.runtime_id == RuntimeId::new("rt_earlier") => {
                    earlier.push(env);
                }
                ServerMessage::Response(response) if response.request_id == RequestId::new(id) => {
                    let ResponseOutcome::Ok {
                        result:
                            Some(CommandResult::SpooledEventsReplayed(SpooledEventsReplayed {
                                events,
                            })),
                    } = response.outcome
                    else {
                        panic!("expected the replay's result, got {response:?}");
                    };
                    return (earlier, events);
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the replay is answered")
}

#[tokio::test]
async fn a_restarted_daemon_sends_its_spooled_events_once_to_the_client_that_asks() {
    let spool_dir = tempfile::tempdir().expect("tmp");
    // A crash left three events spooled that no client received.
    let earlier: Vec<_> = (0..3).map(earlier_exit).collect();
    {
        let mut spool = Spool::open(SpoolConfig {
            dir: spool_dir.path().into(),
            segment_bytes: 1 << 20,
            disk_limit_bytes: 1 << 30,
            max_payload_bytes: MAX,
            fsync: FsyncPolicy::Never,
        })
        .expect("spool");
        for env in &earlier {
            let bytes = sealant_protocol::encode_event(env);
            spool.append(env.sequence.get(), 0, &bytes).expect("append");
        }
        spool.flush().expect("flush");
    }

    let mut config = RuntimeConfig::new(new_runtime_id());
    config.workspace_root = std::env::temp_dir();
    config.spool_dir = Some(spool_dir.path().into());
    let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(1000)));
    runtime.start_telemetry();
    runtime.mark_healthy();

    // The first client to connect only waits for its own process, and never asks: the backlog is
    // not pushed at it.
    let mut bystander = connect(&runtime).await;
    let mut asker = connect(&runtime).await;
    // The backlog is read once the delivery task starts; ask until it has.
    let (sent, events) = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (sent, events) = replay(&mut asker, "r_replay").await;
            if events > 0 {
                return (sent, events);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the backlog is sent");
    assert_eq!(events, 3);
    assert_eq!(
        sent, earlier,
        "every spooled event, in order, before the answer"
    );

    let (again, events) = replay(&mut asker, "r_again").await;
    assert_eq!((again.len(), events), (0, 0), "the backlog is sent once");
    let (other, events) = replay(&mut bystander, "r_other").await;
    assert_eq!((other.len(), events), (0, 0));
}
