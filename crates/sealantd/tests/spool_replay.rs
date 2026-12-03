//! Events spooled that no client received reach the client that asks for them, once, with
//! `events.replaySpooled`; with `events.claimSpooled`, they stay spooled until it acknowledges
//! them (`events.ackSpooled`).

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
    ask(client, id, Command::EventsReplaySpooled).await
}

/// [`replay`] with `command`.
async fn ask(client: &mut DuplexStream, id: &str, command: Command) -> (Vec<EventEnvelope>, u64) {
    let request = ControlRequest::new(RequestId::new(id), command);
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

/// Send `events.ackSpooled` and wait for its answer.
async fn ack(client: &mut DuplexStream, id: &str) {
    let request = ControlRequest::new(RequestId::new(id), Command::EventsAckSpooled);
    let body = sealant_protocol::encode_client(&ClientMessage::Request(request));
    write_frame(client, &body, MAX).await.expect("write");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let body = read_frame(client, MAX).await.expect("read").expect("frame");
            if let ServerMessage::Response(response) =
                sealant_protocol::decode_server(&body).expect("decode")
                && response.request_id == RequestId::new(id)
            {
                assert!(
                    matches!(response.outcome, ResponseOutcome::Ok { .. }),
                    "{response:?}"
                );
                return;
            }
        }
    })
    .await
    .expect("the ack is answered");
}

/// Ask with `command` until the spool has been read and something comes back.
async fn ask_until_sent(client: &mut DuplexStream, command: Command) -> (Vec<EventEnvelope>, u64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let (sent, events) = ask(client, &format!("r_{attempt}"), command.clone()).await;
            if events > 0 {
                return (sent, events);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the backlog is sent")
}

/// A spool directory holding three events an earlier run spooled and no client received.
fn crashed_spool() -> (tempfile::TempDir, Vec<EventEnvelope>) {
    let spool_dir = tempfile::tempdir().expect("tmp");
    let earlier: Vec<_> = (0..3).map(earlier_exit).collect();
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
    (spool_dir, earlier)
}

async fn started(spool_dir: &std::path::Path) -> Arc<Runtime> {
    let mut config = RuntimeConfig::new(new_runtime_id());
    config.workspace_root = std::env::temp_dir();
    config.spool_dir = Some(spool_dir.into());
    let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(1000)));
    runtime.start_telemetry().await;
    runtime.mark_healthy();
    runtime
}

/// The control plane drops the connection after the events were written to it, before it stored
/// them: they go to the next client that claims them, and only its acknowledgement lets them go.
#[tokio::test]
async fn claimed_events_stay_spooled_until_the_client_acknowledges_them() {
    let (spool_dir, earlier) = crashed_spool();
    let runtime = started(spool_dir.path()).await;

    let mut dropped = connect(&runtime).await;
    let (sent, _) = ask_until_sent(
        &mut dropped,
        Command::EventsClaimSpooled { live_ack: false },
    )
    .await;
    assert_eq!(sent, earlier);
    drop(dropped);

    // The dropped connection's closer hands them back as it is torn down.
    let mut next = connect(&runtime).await;
    let (sent, _) =
        ask_until_sent(&mut next, Command::EventsClaimSpooled { live_ack: false }).await;
    assert_eq!(
        sent, earlier,
        "the unacknowledged events are sent again, whole"
    );
    // Held, not sent: another client asking now gets none of them.
    let mut other = connect(&runtime).await;
    let (sent, events) = replay(&mut other, "r_held").await;
    assert_eq!((sent.len(), events), (0, 0));

    ack(&mut next, "r_ack").await;
    drop(next);
    let mut last = connect(&runtime).await;
    let (sent, events) = ask(
        &mut last,
        "r_after",
        Command::EventsClaimSpooled { live_ack: false },
    )
    .await;
    assert_eq!((sent.len(), events), (0, 0), "acknowledged once, sent once");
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
    runtime.start_telemetry().await;
    runtime.mark_healthy();

    // The first client to connect only waits for its own process, and never asks: the backlog is
    // not pushed at it.
    let mut bystander = connect(&runtime).await;
    let mut asker = connect(&runtime).await;
    // The backlog was read before the start returned: the first ask, right after boot, gets it.
    let (sent, events) = replay(&mut asker, "r_replay").await;
    // This run's boot events, spooled before any client connected, come after them.
    assert!(events > 3, "{events}");
    assert_eq!(
        sent, earlier,
        "every spooled event, in order, before the answer"
    );

    let (again, events) = replay(&mut asker, "r_again").await;
    assert_eq!((again.len(), events), (0, 0), "the backlog is sent once");
    let (other, events) = replay(&mut bystander, "r_other").await;
    assert_eq!((other.len(), events), (0, 0));
}

/// Read `client` until this run's next `runtime.stateChanged` event arrives.
async fn next_state_change(client: &mut DuplexStream, runtime_id: &RuntimeId) -> EventEnvelope {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let body = read_frame(client, MAX).await.expect("read").expect("frame");
            if let ServerMessage::Event(env) =
                sealant_protocol::decode_server(&body).expect("decode")
                && &env.runtime_id == runtime_id
                && matches!(env.payload, EventPayload::RuntimeStateChanged(_))
            {
                return env;
            }
        }
    })
    .await
    .expect("the event arrives")
}

/// Send `command` and wait for it to be accepted.
async fn accepted(client: &mut DuplexStream, id: &str, command: Command) {
    let request = ControlRequest::new(RequestId::new(id), command);
    let body = sealant_protocol::encode_client(&ClientMessage::Request(request));
    write_frame(client, &body, MAX).await.expect("write");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let body = read_frame(client, MAX).await.expect("read").expect("frame");
            if let ServerMessage::Response(response) =
                sealant_protocol::decode_server(&body).expect("decode")
                && response.request_id == RequestId::new(id)
            {
                assert!(
                    matches!(response.outcome, ResponseOutcome::Ok { .. }),
                    "{response:?}"
                );
                return;
            }
        }
    })
    .await
    .expect("answered");
}

/// Claim as a live sink, then take what the claim held off the spool.
async fn claim_live(client: &mut DuplexStream, id: &str) {
    ask(client, id, Command::EventsClaimSpooled { live_ack: true }).await;
    ack(client, &format!("{id}_ack")).await;
}

/// Ask with `command` until this run's events come back, and return them.
async fn this_runs(
    client: &mut DuplexStream,
    runtime_id: &RuntimeId,
    command: Command,
) -> Vec<EventEnvelope> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let request =
                ControlRequest::new(RequestId::new(format!("c_{attempt}")), command.clone());
            let body = sealant_protocol::encode_client(&ClientMessage::Request(request));
            write_frame(client, &body, MAX).await.expect("write");
            let mut sent = Vec::new();
            loop {
                let body = read_frame(client, MAX).await.expect("read").expect("frame");
                match sealant_protocol::decode_server(&body).expect("decode") {
                    ServerMessage::Event(env) if &env.runtime_id == runtime_id => sent.push(env),
                    ServerMessage::Response(_) => break,
                    _ => {}
                }
            }
            if !sent.is_empty() {
                return sent;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the events are sent")
}

/// A live sink, sealant's ingester, is sent an event and goes away (a sealant deploy) before it
/// stored it: the event stays spooled and the next claim sends it. Once a live sink acks an
/// event, no claim sends it again.
#[tokio::test]
async fn a_live_event_the_ingester_never_acked_goes_to_the_next_claim() {
    let spool_dir = tempfile::tempdir().expect("tmp");
    let mut config = RuntimeConfig::new(new_runtime_id());
    config.workspace_root = std::env::temp_dir();
    config.spool_dir = Some(spool_dir.path().into());
    // Not marked healthy: no event is published before the ingester connects.
    let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(1000)));
    runtime.start_telemetry().await;
    let runtime_id = runtime.capabilities().runtime_id;
    assert!(
        runtime
            .capabilities()
            .supports
            .iter()
            .any(|name| name == "events.live-ack.v1")
    );

    let mut ingester = connect(&runtime).await;
    claim_live(&mut ingester, "l_claim").await;
    runtime.mark_healthy();
    let unstored = next_state_change(&mut ingester, &runtime_id).await;
    drop(ingester);

    let mut next = connect(&runtime).await;
    let sent = this_runs(
        &mut next,
        &runtime_id,
        Command::EventsClaimSpooled { live_ack: true },
    )
    .await;
    assert_eq!(
        sent.iter().map(|e| &e.event_id).collect::<Vec<_>>(),
        vec![&unstored.event_id],
        "exactly the event it never acked"
    );
    ack(&mut next, "n_ack").await;

    runtime.mark_healthy();
    let stored = next_state_change(&mut next, &runtime_id).await;
    accepted(
        &mut next,
        "n_live",
        Command::EventsAckLive {
            through_sequence: stored.sequence,
            lost: false,
        },
    )
    .await;
    drop(next);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut last = connect(&runtime).await;
    let (_, events) = ask(
        &mut last,
        "z",
        Command::EventsClaimSpooled { live_ack: true },
    )
    .await;
    assert_eq!(events, 0, "an acked event is not sent again");
}

/// A daemon without a spool claims no spool capabilities.
#[tokio::test]
async fn a_daemon_that_spools_nothing_does_not_say_it_can_replay() {
    let mut config = RuntimeConfig::new(new_runtime_id());
    config.workspace_root = std::env::temp_dir();
    let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(1000)));
    runtime.start_telemetry().await;
    let supports = runtime.capabilities().supports;
    for name in sealantd::runtime::SPOOL_SUPPORTS {
        assert!(!supports.iter().any(|s| s == name), "{name} reported");
    }
    assert!(supports.iter().any(|s| s == "events.lagged.v1"));
}

/// Live events broadcast while a claim's replay is still going out to a slow client arrive after
/// it, in sequence order: none overtakes an older, replayed one (which sealant would record as a
/// gap). One broadcast just before the claim took its place may come again, after the replay,
/// and is told apart by its `eventId`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_events_never_overtake_a_claims_replay() {
    let spool_dir = tempfile::tempdir().expect("tmp");
    let runtime = started(spool_dir.path()).await;
    // Broadcast with no client that asks for the spool: they wait for a claim.
    const MISSED: usize = 2000;
    for _ in 0..MISSED {
        runtime.publish_heartbeat();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    // A small pipe and a slow reader keep the replay going out while live events come.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (mut client, server) = tokio::io::duplex(4 * 1024);
    let (read, write) = tokio::io::split(server);
    let connection = runtime.clone();
    tokio::spawn(async move {
        let _shutdown_tx = shutdown_tx;
        handle_connection(connection, read, write, shutdown_rx).await;
    });
    let request = ControlRequest::new(
        RequestId::new("claim"),
        Command::EventsClaimSpooled { live_ack: false },
    );
    let body = sealant_protocol::encode_client(&ClientMessage::Request(request));
    write_frame(&mut client, &body, MAX).await.expect("write");
    // Live events start once the replay has: before the claim is handled, one may go out ahead
    // of it, as it would have without the claim.
    const LIVE: usize = 200;
    let publisher = runtime.clone();
    let mut live = None;

    let mut seen = std::collections::HashSet::new();
    let mut sequences = Vec::new();
    let mut answered = false;
    tokio::time::timeout(Duration::from_secs(30), async {
        // Every missed and live heartbeat, and the claim's answer.
        let mut heartbeats = 0;
        let mut frames = 0u64;
        while !(answered && heartbeats >= MISSED + LIVE) {
            let body = read_frame(&mut client, MAX)
                .await
                .expect("read")
                .expect("frame");
            frames += 1;
            if frames.is_multiple_of(50) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            match sealant_protocol::decode_server(&body).expect("decode") {
                ServerMessage::Event(env) => {
                    if live.is_none() {
                        let publisher = publisher.clone();
                        live = Some(tokio::spawn(async move {
                            for _ in 0..LIVE {
                                publisher.publish_heartbeat();
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                        }));
                    }
                    if !seen.insert(env.event_id.clone()) {
                        continue;
                    }
                    if matches!(env.payload, EventPayload::RuntimeHeartbeat(_)) {
                        heartbeats += 1;
                    }
                    sequences.push(env.sequence.get());
                }
                ServerMessage::Response(response)
                    if response.request_id == RequestId::new("claim") =>
                {
                    assert!(response.is_ok(), "{response:?}");
                    answered = true;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("every event arrives");
    live.expect("the replay began").await.expect("publisher");
    let out_of_order: Vec<_> = sequences.windows(2).filter(|w| w[0] >= w[1]).collect();
    assert!(
        out_of_order.is_empty(),
        "{} events arrived after a later one, first {:?}",
        out_of_order.len(),
        out_of_order.first()
    );
}
