//! The event bus and correlation builder.
//!
//! The bus assigns the final `sequence`, `eventId`, and timestamps at a single deterministic point
//! (plan §15) and fans events out over a bounded broadcast channel.
//!
//! Two delivery modes:
//! - **Direct** (default, used by unit tests): `publish` broadcasts immediately.
//! - **Durable**: `publish` hands the event to a bounded queue; a delivery task spools each event
//!   (write-ahead durability), broadcasts it, and periodically flushes + acks the spool. An event
//!   counts as delivered, and an ack may delete it, only when a sink ([`EventBus::sink`]: a client
//!   that takes the spool's events, not one that only watches) was connected to receive it. One
//!   broadcast while none was stops acks short of it until a claim has sent it
//!   ([`EventBus::claim_backlog`]). While a live sink ([`EventBus::live_sink`]) is connected, a
//!   broadcast counts for nothing until that sink acks storing it ([`LiveSink::ack`]); one that
//!   goes away first leaves what it never acked for the next claim. Before the task starts,
//!   [`EventBus::start_delivery`] reads the events an earlier run spooled and never acked (the
//!   backlog), and holds them the same way: acks wait until a claim has sent them. The spool's
//!   disk limit still evicts the oldest, so a workspace no client ever reads cannot fill its
//!   disk. Under queue pressure, low/normal events
//!   are dropped with explicit `telemetry.dropped` accounting, while critical events are queued
//!   past the bound so they are never lost.
//!
//! Every event takes its sequence and its place in delivery under one lock, so the bus broadcasts
//! in sequence order: a client that stores what it reads in order, and acks the highest sequence
//! it stored, never covers an event it was not sent yet.
//!
//! A subscriber that falls more than the channel's capacity behind misses events. A
//! [`Subscription`] says so ([`EventDelivery::Lagged`]) and re-sends the critical events it missed,
//! from the last [`RETAINED_CRITICAL`] the bus keeps.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use sealant_eventlog::{Spool, SpoolSnapshot};
use sealant_protocol::{
    CaptureMethod, Confidence, Encoding, EventDelivery, EventEnvelope, EventId, EventPayload,
    EventPriority, EventsLagged, ExecutionId, ProcessId, RequestId, RuntimeId, SCHEMA_VERSION,
    Sequence, SessionId, StreamKind, StreamOffset, TelemetryDropped,
};
use sealant_runtime_core::{Clock, IdGenerator};
use tokio::sync::{broadcast, mpsc};

/// The payload to store instead of a spooled event that carries process argument text, or `None`
/// to keep the record as it is (no argument text, or bytes that do not decode as an event).
fn withheld_record(payload: &[u8]) -> Option<Vec<u8>> {
    let mut env = sealant_protocol::decode_event(payload).ok()?;
    env.payload
        .withhold_args()
        .then(|| sealant_protocol::encode_event(&env))
}

/// Correlation ids attached to an event. Cheaply cloned; absent ids are omitted on the wire.
#[derive(Debug, Clone, Default)]
pub struct Correlation {
    /// Execution association.
    pub execution_id: Option<ExecutionId>,
    /// Session association.
    pub session_id: Option<SessionId>,
    /// Process association.
    pub process_id: Option<ProcessId>,
    /// Originating control request.
    pub request_id: Option<RequestId>,
}

impl Correlation {
    /// An empty correlation.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the execution association.
    #[must_use]
    pub fn execution(mut self, id: Option<ExecutionId>) -> Self {
        self.execution_id = id;
        self
    }

    /// Set the session association.
    #[must_use]
    pub fn session(mut self, id: Option<SessionId>) -> Self {
        self.session_id = id;
        self
    }

    /// Set the process association.
    #[must_use]
    pub fn process(mut self, id: ProcessId) -> Self {
        self.process_id = Some(id);
        self
    }

    /// Set the originating request.
    #[must_use]
    pub fn request(mut self, id: Option<RequestId>) -> Self {
        self.request_id = id;
        self
    }
}

#[derive(Debug, Default)]
struct DropCounters {
    low: AtomicU64,
    normal: AtomicU64,
    critical: AtomicU64,
    spilled_critical: AtomicU64,
}

impl DropCounters {
    fn total(&self) -> u64 {
        self.low.load(Ordering::Relaxed)
            + self.normal.load(Ordering::Relaxed)
            + self.critical.load(Ordering::Relaxed)
    }
}

/// How many of the latest critical events the bus keeps, to re-send to a subscriber that fell
/// behind ([`Subscription`]).
pub const RETAINED_CRITICAL: usize = 1024;

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// The latest critical events, by broadcast position. Every broadcast happens under this lock and
/// takes the next position, and a [`Subscription`] notes the position it starts at under it too,
/// so a subscriber knows exactly which positions a lag skipped.
#[derive(Debug, Default)]
struct Retained {
    /// The position the next broadcast takes.
    next: u64,
    /// The latest critical events, oldest first, each with its position.
    critical: VecDeque<(u64, EventEnvelope)>,
    /// The position of the newest critical event no longer kept, if one was dropped.
    dropped_through: Option<u64>,
}

/// The events an earlier run spooled and never acked.
#[derive(Debug)]
enum Backlog {
    /// There are none, or they were sent: acks run.
    Done,
    /// Waiting for a connection to claim them.
    Waiting(SpoolSnapshot),
    /// A claim holds them.
    Claimed,
}

/// The sequences of this run's events that were spooled while no sink was connected to receive
/// them, oldest and newest. Events between them that a sink did receive are sent again by a
/// claim; a client tells them apart by `eventId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Missed {
    first: u64,
    last: u64,
}

/// What a [`BacklogClaim`] sends, whether one is out, and the live sinks connected.
#[derive(Debug)]
struct Replay {
    backlog: Backlog,
    missed: Option<Missed>,
    claimed: bool,
    /// Each connected [`LiveSink`], by id: the first sequence broadcast to it that it has not
    /// acked.
    live: HashMap<u64, u64>,
    /// The id the next [`LiveSink`] takes.
    next_live: u64,
    /// One past the highest sequence the delivery task has broadcast.
    broadcast_end: u64,
}

impl Replay {
    fn miss(&mut self, sequence: u64) {
        self.miss_range(sequence, sequence);
    }

    fn miss_range(&mut self, first: u64, last: u64) {
        self.missed = Some(match self.missed {
            None => Missed { first, last },
            Some(m) => Missed {
                first: m.first.min(first),
                last: m.last.max(last),
            },
        });
    }
}

#[derive(Debug)]
struct Durable {
    /// The delivery queue. Unbounded so a critical event is never dropped or sent ahead of older
    /// ones; [`Durable::depth`] holds the others to [`Durable::queue_capacity`].
    submit_tx: mpsc::UnboundedSender<EventEnvelope>,
    rx_holder: Mutex<Option<mpsc::UnboundedReceiver<EventEnvelope>>>,
    /// Events queued and not yet taken by the delivery task.
    depth: AtomicU64,
    spool: Arc<Mutex<Spool>>,
    /// One past the highest sequence delivered: broadcast to a sink, or sent by a claim. 0 when
    /// none was.
    delivered_end: AtomicU64,
    flush_interval: Duration,
    queue_capacity: u64,
    replay: Mutex<Replay>,
}

impl Durable {
    /// The sequence an ack may delete up to, or `None` while nothing may go: an earlier run's
    /// backlog not yet sent, or nothing delivered below this run's first missed event or below
    /// the first event a live sink was sent and has not acked.
    fn ack_point(&self) -> Option<u64> {
        let replay = lock(&self.replay);
        if !matches!(replay.backlog, Backlog::Done) {
            return None;
        }
        let mut point = self.delivered_end.load(Ordering::Relaxed).checked_sub(1)?;
        if let Some(missed) = replay.missed {
            point = point.min(missed.first.checked_sub(1)?);
        }
        for &from in replay.live.values() {
            if from < replay.broadcast_end {
                point = point.min(from.checked_sub(1)?);
            }
        }
        Some(point)
    }
}

#[derive(Debug)]
enum Delivery {
    Direct,
    Durable(Box<Durable>),
}

/// The runtime-wide event bus.
#[derive(Debug)]
pub struct EventBus {
    runtime_id: RuntimeId,
    clock: Arc<Clock>,
    idgen: Arc<IdGenerator>,
    sequence: AtomicU64,
    emitted: AtomicU64,
    drops: DropCounters,
    delivery: Delivery,
    sender: broadcast::Sender<EventEnvelope>,
    retained: Arc<Mutex<Retained>>,
    /// Sinks connected now ([`EventBus::sink`]).
    sinks: Arc<AtomicUsize>,
    /// Held while an event takes its sequence and its place in delivery
    /// ([`EventBus::submit`]).
    order: Mutex<()>,
}

impl EventBus {
    /// Create a direct-broadcast bus (no durability). `publish` broadcasts immediately.
    #[must_use]
    pub fn new(
        runtime_id: RuntimeId,
        clock: Arc<Clock>,
        idgen: Arc<IdGenerator>,
        capacity: usize,
    ) -> Self {
        let (sender, _initial_rx) = broadcast::channel(capacity.max(1));
        Self {
            runtime_id,
            clock,
            idgen,
            sequence: AtomicU64::new(0),
            emitted: AtomicU64::new(0),
            drops: DropCounters::default(),
            delivery: Delivery::Direct,
            sender,
            retained: Arc::default(),
            sinks: Arc::default(),
            order: Mutex::new(()),
        }
    }

    /// Create a durable, spool-backed bus. Call [`EventBus::start_delivery`] once a Tokio runtime is
    /// available to spawn the delivery task and replay any un-acked spooled events.
    #[must_use]
    pub fn durable(
        runtime_id: RuntimeId,
        clock: Arc<Clock>,
        idgen: Arc<IdGenerator>,
        capacity: usize,
        spool: Spool,
        flush_interval: Duration,
    ) -> Self {
        let capacity = capacity.max(1);
        let (sender, _initial_rx) = broadcast::channel(capacity);
        let (submit_tx, submit_rx) = mpsc::unbounded_channel();
        Self {
            runtime_id,
            clock,
            idgen,
            sequence: AtomicU64::new(0),
            emitted: AtomicU64::new(0),
            drops: DropCounters::default(),
            delivery: Delivery::Durable(Box::new(Durable {
                submit_tx,
                rx_holder: Mutex::new(Some(submit_rx)),
                depth: AtomicU64::new(0),
                spool: Arc::new(Mutex::new(spool)),
                delivered_end: AtomicU64::new(0),
                flush_interval,
                queue_capacity: capacity as u64,
                replay: Mutex::new(Replay {
                    backlog: Backlog::Done,
                    missed: None,
                    claimed: false,
                    live: HashMap::new(),
                    next_live: 0,
                    broadcast_end: 0,
                }),
            })),
            sender,
            retained: Arc::default(),
            sinks: Arc::default(),
            order: Mutex::new(()),
        }
    }

    /// Read the backlog an earlier run left, then spawn the durable delivery task (no-op for a
    /// direct bus or if already started). Once this returns, [`EventBus::claim_backlog`] sees
    /// the backlog: await it before accepting connections. The spool is read on a blocking
    /// thread.
    pub async fn start_delivery(self: &Arc<Self>) {
        let Delivery::Durable(durable) = &self.delivery else {
            return;
        };
        let Some(rx) = durable
            .rx_holder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        else {
            return;
        };
        let bus = self.clone();
        if let Err(error) = tokio::task::spawn_blocking(move || bus.hold_backlog()).await {
            tracing::error!(%error, "reading the spooled backlog failed");
        }
        let bus = self.clone();
        tokio::spawn(async move { bus.run_delivery(rx).await });
    }

    async fn run_delivery(self: Arc<Self>, mut rx: mpsc::UnboundedReceiver<EventEnvelope>) {
        let Delivery::Durable(durable) = &self.delivery else {
            return;
        };
        let mut flush = tokio::time::interval(durable.flush_interval);
        let mut last_drops = 0u64;
        let mut failing = SpoolFailures::default();
        loop {
            tokio::select! {
                maybe = rx.recv() => match maybe {
                    Some(env) => {
                        durable.depth.fetch_sub(1, Ordering::Relaxed);
                        self.deliver_durable(durable, env);
                    }
                    None => break,
                },
                _ = flush.tick() => {
                    // Only what a sink received, or a claim sent, may go.
                    let ack = durable.ack_point();
                    let spool = durable.spool.clone();
                    let flushed = tokio::task::spawn_blocking(move || {
                        let mut spool = lock(&spool);
                        (spool.flush(), ack.map(|up_to| spool.ack(up_to)))
                    })
                    .await;
                    match flushed {
                        Ok((flush, ack)) => failing.note(flush, ack),
                        Err(error) => tracing::error!(%error, "the spool flush did not finish"),
                    }
                    let total = self.drops.total();
                    if total > last_drops {
                        self.emit_drop_report(total - last_drops);
                        last_drops = total;
                    }
                }
            }
        }
    }

    /// Keep the events an earlier run spooled and never acked for [`EventBus::claim_backlog`].
    /// Broadcasting them now would reach no one: no control connection is up this early in boot.
    fn hold_backlog(&self) {
        let Delivery::Durable(durable) = &self.delivery else {
            return;
        };
        let mut guard = lock(&durable.spool);
        let spool = &mut *guard;
        // A spool written by an older daemon can hold `process.started` events with their argument
        // text. Rewrite them on disk before anything is replayed, so the text neither stays in the
        // active segment (which an ack never deletes) nor reaches a subscriber.
        match spool.rewrite(|record| withheld_record(&record.payload)) {
            Ok(0) => {}
            Ok(records) => tracing::info!(
                records,
                "withheld process arguments in spooled events written by an older daemon"
            ),
            Err(error) => tracing::warn!(
                %error,
                "spooled events from an older daemon could not be rewritten; their process \
                 arguments are withheld on replay and stay on disk until their segment is \
                 acknowledged and deleted"
            ),
        }
        let snapshot = spool.snapshot();
        drop(guard);
        match snapshot {
            Ok(snapshot) if snapshot.record_count() > 0 => {
                tracing::info!(
                    records = snapshot.record_count(),
                    "spooled events from an earlier run wait for a client to replay them"
                );
                lock(&durable.replay).backlog = Backlog::Waiting(snapshot);
            }
            Ok(_) => {}
            Err(error) => tracing::warn!(%error, "spooled events could not be read"),
        }
    }

    /// Take the spooled events no client has received, to send them to one client: those an
    /// earlier run spooled and never acked, then those of this run spooled while no sink was
    /// connected. `None` when there are none, another claim is out, or the bus is not
    /// durable. Dropping the claim before [`BacklogClaim::finish`] hands every event back for the
    /// next claim; the spool keeps them (no ack deletes them) until one finishes. A caller that
    /// must know the client stored them first holds the claim until the client says so.
    #[must_use]
    pub fn claim_backlog(self: &Arc<Self>) -> Option<BacklogClaim> {
        let Delivery::Durable(durable) = &self.delivery else {
            return None;
        };
        let (earlier, missed) = {
            let mut replay = lock(&durable.replay);
            if replay.claimed
                || (!matches!(replay.backlog, Backlog::Waiting(_)) && replay.missed.is_none())
            {
                return None;
            }
            replay.claimed = true;
            let earlier = match std::mem::replace(&mut replay.backlog, Backlog::Done) {
                Backlog::Waiting(snapshot) => {
                    replay.backlog = Backlog::Claimed;
                    Some(snapshot)
                }
                other => {
                    replay.backlog = other;
                    None
                }
            };
            (earlier, replay.missed)
        };
        // This run's missed events are read from what the spool holds now.
        let current = missed.and_then(|missed| match lock(&durable.spool).snapshot() {
            Ok(snapshot) => Some((snapshot, missed)),
            Err(error) => {
                tracing::warn!(%error, "this run's spooled events could not be read");
                None
            }
        });
        // Built before the check below, so its drop hands the claim back when there is nothing to
        // send: this run's spool could not be read, and nothing else was held.
        let claim = BacklogClaim {
            bus: self.clone(),
            earlier,
            current,
            finished: false,
        };
        if claim.earlier.is_none() && claim.current.is_none() {
            return None;
        }
        Some(claim)
    }

    /// A claim sent everything it held.
    fn claim_finished(&self, earlier: Option<Option<u64>>, sent: Option<Missed>) {
        let Delivery::Durable(durable) = &self.delivery else {
            return;
        };
        let mut replay = lock(&durable.replay);
        if let Some(max_sequence) = earlier {
            if let Some(sequence) = max_sequence {
                durable
                    .delivered_end
                    .fetch_max(sequence.saturating_add(1), Ordering::Relaxed);
            }
            replay.backlog = Backlog::Done;
        }
        if let Some(sent) = sent {
            replay.missed = match replay.missed {
                // Missed below what was sent since the claim began: keep it all.
                Some(m) if m.first < sent.first => Some(m),
                Some(m) if m.last > sent.last => Some(Missed {
                    first: sent.last + 1,
                    last: m.last,
                }),
                _ => None,
            };
        }
        replay.claimed = false;
    }

    /// A claim was dropped before it finished: what it held waits for the next.
    fn claim_returned(&self, earlier: Option<SpoolSnapshot>) {
        let Delivery::Durable(durable) = &self.delivery else {
            return;
        };
        let mut replay = lock(&durable.replay);
        if let Some(snapshot) = earlier {
            replay.backlog = Backlog::Waiting(snapshot);
        }
        replay.claimed = false;
    }

    fn deliver_durable(&self, durable: &Durable, env: EventEnvelope) {
        let seq = env.sequence.get();
        let ts = env.observed_at.get();
        let bytes = sealant_protocol::encode_event(&env);
        let spooled = {
            let mut spool = durable.spool.lock().unwrap_or_else(|e| e.into_inner());
            match spool.append(seq, ts, &bytes) {
                Ok(_) => true,
                Err(error) => {
                    tracing::warn!(%error, seq, "spool append failed");
                    false
                }
            }
        };
        let to_sink = self.broadcast(env);
        let mut replay = lock(&durable.replay);
        replay.broadcast_end = replay.broadcast_end.max(seq.saturating_add(1));
        if !replay.live.is_empty() {
            // A live sink acks what it stores: until it does, the event stays
            // ([`Durable::ack_point`]).
        } else if to_sink {
            durable
                .delivered_end
                .fetch_max(seq.saturating_add(1), Ordering::Relaxed);
        } else if spooled {
            // No sink got it: no ack may delete it until a claim sends it.
            replay.miss(seq);
        }
    }

    /// A live sink acked storing every event it was sent through `through`, and, with `lost`,
    /// lost some it was sent since its last ack.
    fn live_acked(&self, id: u64, through: u64, lost: bool) {
        let Delivery::Durable(durable) = &self.delivery else {
            return;
        };
        let mut replay = lock(&durable.replay);
        let end = replay.broadcast_end;
        let Some(&from) = replay.live.get(&id) else {
            return;
        };
        if lost && from < end {
            // Which it lost is not known: every event since its last ack waits for a claim.
            replay.miss_range(from, end - 1);
        }
        // Nothing past what was broadcast can be stored.
        let Some(through) = through.min(end.saturating_sub(1)).checked_add(1) else {
            return;
        };
        if end == 0 || through <= from {
            return;
        }
        replay.live.insert(id, through);
        durable.delivered_end.fetch_max(through, Ordering::Relaxed);
    }

    /// A live sink went away: what it was sent and never acked waits for a claim.
    fn live_gone(&self, id: u64) {
        let Delivery::Durable(durable) = &self.delivery else {
            return;
        };
        let mut replay = lock(&durable.replay);
        let end = replay.broadcast_end;
        if let Some(from) = replay.live.remove(&id)
            && from < end
        {
            replay.miss_range(from, end - 1);
        }
    }

    /// Send `env` to every subscriber, keeping it for a lagging [`Subscription`] if it is critical.
    /// Returns whether a sink was connected to receive it.
    fn broadcast(&self, env: EventEnvelope) -> bool {
        let mut retained = lock(&self.retained);
        let position = retained.next;
        retained.next += 1;
        if env.priority() == EventPriority::Critical {
            if retained.critical.len() == RETAINED_CRITICAL
                && let Some((dropped, _)) = retained.critical.pop_front()
            {
                retained.dropped_through = Some(dropped);
            }
            retained.critical.push_back((position, env.clone()));
        }
        let delivered = self.sinks.load(Ordering::SeqCst) > 0;
        let _ = self.sender.send(env);
        delivered
    }

    /// Report events dropped under queue pressure. It goes through the queue, in its sequence's
    /// place, and past the bound: a report dropped for the pressure it reports would say nothing.
    fn emit_drop_report(&self, count: u64) {
        self.submit(
            &Correlation::new(),
            CaptureMethod::Internal,
            Confidence::Observed,
            EventPayload::TelemetryDropped(TelemetryDropped {
                reason: "queue-full".to_owned(),
                count,
                priority: EventPriority::Normal,
            }),
            true,
        );
    }

    fn build_envelope(
        &self,
        correlation: &Correlation,
        capture_method: CaptureMethod,
        confidence: Confidence,
        mut payload: EventPayload,
    ) -> EventEnvelope {
        // Publishers build `process.started` without argument text ([`ProcessStarted::new`]). This
        // is the backstop for one that does not: the text is withheld before any subscriber or
        // the spool sees the event.
        //
        // [`ProcessStarted::new`]: sealant_protocol::ProcessStarted::new
        if payload.withhold_args() {
            tracing::warn!(
                event_type = payload.event_type(),
                "a publisher passed process arguments; withheld"
            );
        }
        let sequence = Sequence(self.sequence.fetch_add(1, Ordering::Relaxed));
        EventEnvelope {
            schema_version: SCHEMA_VERSION,
            event_id: self.idgen.event_id(),
            runtime_id: self.runtime_id.clone(),
            execution_id: correlation.execution_id.clone(),
            session_id: correlation.session_id.clone(),
            process_id: correlation.process_id.clone(),
            request_id: correlation.request_id.clone(),
            sequence,
            observed_at: self.clock.wall_now(),
            monotonic_timestamp: self.clock.mono_now(),
            capture_method,
            confidence,
            payload,
        }
    }

    /// Publish an `io.chunk` that counts `byte_count` raw bytes of `stream` at `offset` and
    /// carries none of them (metadata-only capture).
    pub fn publish_metadata(
        &self,
        correlation: &Correlation,
        capture_method: CaptureMethod,
        stream: StreamKind,
        offset: StreamOffset,
        byte_count: u64,
    ) {
        self.publish(
            correlation,
            capture_method,
            Confidence::Observed,
            EventPayload::IoChunk(sealant_protocol::IoChunk {
                stream,
                encoding: Encoding::Base64,
                byte_count,
                stream_offset: offset,
                content: None,
                artifact: None,
                transform: None,
                journal_sequence: None,
            }),
        );
    }

    /// Publish a payload. This is the single deterministic point where `sequence`, `eventId`, and
    /// timestamps are assigned. Returns the minted event id.
    ///
    /// An `io.chunk` with content is refused here: recorded bytes reach the bus only masked,
    /// through [`crate::StreamRecorder`]. A debug build panics; a release build drops the content
    /// and says so.
    pub fn publish(
        &self,
        correlation: &Correlation,
        capture_method: CaptureMethod,
        confidence: Confidence,
        mut payload: EventPayload,
    ) -> EventId {
        if let EventPayload::IoChunk(chunk) = &mut payload
            && chunk.content.take().is_some()
        {
            debug_assert!(
                false,
                "io.chunk content is published through StreamRecorder"
            );
            tracing::error!("an io.chunk carried content past masking; the content is dropped");
        }
        self.publish_recorded(correlation, capture_method, confidence, payload)
    }

    /// [`EventBus::publish`] without the `io.chunk` check, for [`crate::StreamRecorder`].
    pub(crate) fn publish_recorded(
        &self,
        correlation: &Correlation,
        capture_method: CaptureMethod,
        confidence: Confidence,
        payload: EventPayload,
    ) -> EventId {
        self.emitted.fetch_add(1, Ordering::Relaxed);
        self.submit(correlation, capture_method, confidence, payload, false)
    }

    /// Mint the event and hand it to delivery, both under [`EventBus::order`], so events are
    /// delivered in the order of their sequences. Past the durable queue's bound a low or normal
    /// event is dropped (and counted); a critical one, or one `always` admits, is queued anyway,
    /// behind every older event, never ahead of them.
    fn submit(
        &self,
        correlation: &Correlation,
        capture_method: CaptureMethod,
        confidence: Confidence,
        payload: EventPayload,
        always: bool,
    ) -> EventId {
        let _order = lock(&self.order);
        let envelope = self.build_envelope(correlation, capture_method, confidence, payload);
        let event_id = envelope.event_id.clone();
        match &self.delivery {
            Delivery::Direct => {
                self.broadcast(envelope);
            }
            Delivery::Durable(durable) => {
                let priority = envelope.priority();
                let full = durable.depth.load(Ordering::Relaxed) >= durable.queue_capacity;
                match priority {
                    _ if !full || always => {}
                    EventPriority::Critical => {
                        self.drops.spilled_critical.fetch_add(1, Ordering::Relaxed);
                    }
                    EventPriority::Normal => {
                        self.drops.normal.fetch_add(1, Ordering::Relaxed);
                        return event_id;
                    }
                    EventPriority::Low => {
                        self.drops.low.fetch_add(1, Ordering::Relaxed);
                        return event_id;
                    }
                }
                durable.depth.fetch_add(1, Ordering::Relaxed);
                if durable.submit_tx.send(envelope).is_err() {
                    durable.depth.fetch_sub(1, Ordering::Relaxed);
                }
            }
        }
        event_id
    }

    /// Best-effort flush of the durable pipeline: waits (bounded) for the delivery task to drain
    /// the submit queue, then flushes the spool to disk. No-op for a direct bus. Call before
    /// tearing down connections at shutdown so just-published events (e.g. the final filesystem
    /// diff) reach subscribers and the spool instead of dying in the queue.
    pub async fn flush(&self, max_wait: Duration) {
        let Delivery::Durable(durable) = &self.delivery else {
            return;
        };
        let deadline = tokio::time::Instant::now() + max_wait;
        while self.queue_depth() > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The delivery task may still be mid-broadcast on the last recv'd event; give it a beat.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut spool = durable.spool.lock().unwrap_or_else(|e| e.into_inner());
        let _ = spool.flush();
    }

    /// Subscribe to the event stream. Each subscriber gets an independent receiver. A receiver
    /// that falls behind only learns how many events it missed; [`EventBus::subscription`] also
    /// re-sends the critical ones.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<EventEnvelope> {
        self.sender.subscribe()
    }

    /// Subscribe to the event stream, with word of every gap and the critical events in it.
    #[must_use]
    pub fn subscription(&self) -> Subscription {
        let retained = lock(&self.retained);
        Subscription {
            rx: self.sender.subscribe(),
            retained: self.retained.clone(),
            position: retained.next,
            last_sequence: None,
            resend: VecDeque::new(),
        }
    }

    /// Count a subscriber as a sink while the returned guard is held: a client that takes
    /// responsibility for the spool's events (it asks for them), as opposed to one that only
    /// watches. While one is held, an event the bus broadcasts counts as delivered, and an ack may
    /// delete it; one broadcast while none is stays spooled for [`EventBus::claim_backlog`]. Take
    /// it before the claim, on a connection whose subscription is already open, so nothing
    /// falls between the two.
    #[must_use]
    pub fn sink(&self) -> Sink {
        self.sinks.fetch_add(1, Ordering::SeqCst);
        Sink(self.sinks.clone())
    }

    /// Count a subscriber as a live sink while the returned guard is held: a client that stores
    /// the spool's events and says so ([`LiveSink::ack`]). While one is connected, an event the
    /// bus broadcasts counts as delivered only once a live sink acks it; one a live sink never
    /// acked before it went away stays spooled for [`EventBus::claim_backlog`]. `None` for a
    /// direct bus, which spools nothing. Take it as [`EventBus::sink`] is taken.
    #[must_use]
    pub fn live_sink(self: &Arc<Self>) -> Option<LiveSink> {
        let Delivery::Durable(durable) = &self.delivery else {
            return None;
        };
        let mut replay = lock(&durable.replay);
        let id = replay.next_live;
        replay.next_live += 1;
        let from = replay.broadcast_end;
        replay.live.insert(id, from);
        Some(LiveSink {
            bus: self.clone(),
            id,
        })
    }

    /// Whether the bus spools what it publishes.
    #[must_use]
    pub fn is_durable(&self) -> bool {
        matches!(self.delivery, Delivery::Durable(_))
    }

    /// Total events published since startup.
    #[must_use]
    pub fn emitted(&self) -> u64 {
        self.emitted.load(Ordering::Relaxed)
    }

    /// Total events dropped under backpressure.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.drops.total()
    }

    /// Number of currently-attached subscribers.
    #[must_use]
    pub fn subscriber_count(&self) -> usize {
        self.sender.receiver_count()
    }

    /// Current durable-queue depth (0 for a direct bus).
    #[must_use]
    pub fn queue_depth(&self) -> u64 {
        match &self.delivery {
            Delivery::Direct => 0,
            Delivery::Durable(d) => d.depth.load(Ordering::Relaxed),
        }
    }

    /// Durable-queue capacity (broadcast capacity for a direct bus).
    #[must_use]
    pub fn queue_capacity(&self) -> u64 {
        match &self.delivery {
            Delivery::Direct => 0,
            Delivery::Durable(d) => d.queue_capacity,
        }
    }

    /// Bytes currently held in the durable spool (0 for a direct bus).
    #[must_use]
    pub fn spool_bytes(&self) -> u64 {
        match &self.delivery {
            Delivery::Direct => 0,
            Delivery::Durable(d) => d
                .spool
                .lock()
                .map(|s| s.total_bytes())
                .unwrap_or_else(|e| e.into_inner().total_bytes()),
        }
    }
}

/// One subscriber's view of the event stream ([`EventBus::subscription`]): every event in order,
/// and where it fell behind and missed some, a [`EventDelivery::Lagged`] notice followed by the
/// critical events it missed that the bus still keeps ([`RETAINED_CRITICAL`]).
#[derive(Debug)]
pub struct Subscription {
    rx: broadcast::Receiver<EventEnvelope>,
    retained: Arc<Mutex<Retained>>,
    /// The broadcast position of the next event `rx` yields.
    position: u64,
    /// The sequence of the last event `rx` yielded (a re-sent one does not count).
    last_sequence: Option<Sequence>,
    resend: VecDeque<EventEnvelope>,
}

/// One connected sink ([`EventBus::sink`]): while it is held, what the bus broadcasts counts as
/// delivered.
#[derive(Debug)]
pub struct Sink(Arc<AtomicUsize>);

impl Drop for Sink {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// One connected live sink ([`EventBus::live_sink`]): what the bus broadcasts while it is held
/// counts as delivered once it acks it. Dropping it hands what it never acked to the next claim.
#[derive(Debug)]
pub struct LiveSink {
    bus: Arc<EventBus>,
    id: u64,
}

impl LiveSink {
    /// The client stored every event of this run it was sent with a sequence up to `through`. With
    /// `lost`, it also lost some it was sent since its last ack (it fell behind): every event it
    /// was sent since then stays spooled for the next claim. A `through` past what was broadcast
    /// counts only what was.
    pub fn ack(&self, through: u64, lost: bool) {
        self.bus.live_acked(self.id, through, lost);
    }
}

impl Drop for LiveSink {
    fn drop(&mut self) {
        self.bus.live_gone(self.id);
    }
}

/// Whether the last periodic flush and ack failed, so each failure is logged once, when it
/// starts, and once more when it clears.
#[derive(Debug, Default)]
struct SpoolFailures {
    flush: bool,
    ack: bool,
}

impl SpoolFailures {
    fn note(&mut self, flush: std::io::Result<()>, ack: Option<std::io::Result<u64>>) {
        match flush {
            Err(error) if !self.flush => {
                self.flush = true;
                tracing::warn!(%error, "the spool could not be synced to disk; retrying");
            }
            Err(_) => {}
            Ok(()) if self.flush => {
                self.flush = false;
                tracing::info!("the spool syncs to disk again");
            }
            Ok(()) => {}
        }
        match ack {
            Some(Err(error)) if !self.ack => {
                self.ack = true;
                tracing::warn!(
                    %error,
                    "acknowledged spool segments could not be deleted; they stay counted and \
                     the next flush retries"
                );
            }
            Some(Err(_)) | None => {}
            Some(Ok(_)) if self.ack => {
                self.ack = false;
                tracing::info!("acknowledged spool segments are deleted again");
            }
            Some(Ok(_)) => {}
        }
    }
}

impl Subscription {
    /// The next delivery, or `None` once the bus is gone.
    pub async fn recv(&mut self) -> Option<EventDelivery> {
        // A re-sent event is older than the gap it fills: it moves no cursor.
        if let Some(env) = self.resend.pop_front() {
            return Some(EventDelivery::Event(env));
        }
        match self.rx.recv().await {
            Ok(env) => {
                self.position += 1;
                self.last_sequence = Some(env.sequence);
                Some(EventDelivery::Event(env))
            }
            Err(broadcast::error::RecvError::Lagged(missed)) => {
                // The receiver skipped positions `from..to` and resumes at `to`.
                let from = self.position;
                let to = from + missed;
                self.position = to;
                let retained = lock(&self.retained);
                self.resend = retained
                    .critical
                    .iter()
                    .filter(|(position, _)| (from..to).contains(position))
                    .map(|(_, env)| env.clone())
                    .collect();
                let resent_all_critical = retained
                    .dropped_through
                    .is_none_or(|dropped| dropped < from);
                Some(EventDelivery::Lagged(EventsLagged {
                    missed,
                    after_sequence: self.last_sequence,
                    resent: self.resend.len() as u64,
                    resent_all_critical,
                }))
            }
            Err(broadcast::error::RecvError::Closed) => None,
        }
    }
}

/// The spooled events no client has received, claimed by one client
/// ([`EventBus::claim_backlog`]). Dropped before [`BacklogClaim::finish`], it hands them all back.
#[derive(Debug)]
pub struct BacklogClaim {
    bus: Arc<EventBus>,
    /// An earlier run's backlog.
    earlier: Option<SpoolSnapshot>,
    /// The spool as it was at the claim, and the range of this run's events it sends.
    current: Option<(SpoolSnapshot, Missed)>,
    /// Set by [`BacklogClaim::finish`]. Dropped unset, the claim is handed back, whatever it
    /// still holds, so the next claim is never refused for one that ended.
    finished: bool,
}

impl BacklogClaim {
    /// The next spooled event, oldest first (an earlier run's, then this run's), or `None` once
    /// all are read. A record that does not decode as an event is skipped. Process argument text
    /// is withheld, as on any event.
    ///
    /// # Errors
    /// Returns an I/O error if the spool cannot be read; drop the claim to hand the events back.
    pub fn next_event(&mut self) -> std::io::Result<Option<EventEnvelope>> {
        if let Some(snapshot) = self.earlier.as_mut() {
            while let Some(record) = snapshot.next_record()? {
                if let Ok(mut env) = sealant_protocol::decode_event(&record.payload) {
                    // `hold_backlog` rewrote them on disk already, unless it failed.
                    env.payload.withhold_args();
                    return Ok(Some(env));
                }
            }
        }
        if let Some((snapshot, missed)) = self.current.as_mut() {
            while let Some(record) = snapshot.next_record()? {
                if !(missed.first..=missed.last).contains(&record.sequence) {
                    continue;
                }
                // An earlier run's records share the spool, and its sequences.
                if let Ok(env) = sealant_protocol::decode_event(&record.payload)
                    && env.runtime_id == self.bus.runtime_id
                {
                    return Ok(Some(env));
                }
            }
        }
        Ok(None)
    }

    /// Every event was sent (and, for a caller that waits for it, stored by the client): the
    /// spool may delete them once acks reach them.
    pub fn finish(mut self) {
        self.finished = true;
        let earlier = self.earlier.take().map(|s| s.max_sequence());
        let sent = self.current.take().map(|(_, missed)| missed);
        self.bus.claim_finished(earlier, sent);
    }
}

impl Drop for BacklogClaim {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let earlier = self.earlier.take().map(|mut snapshot| {
            snapshot.rewind();
            snapshot
        });
        self.current = None;
        self.bus.claim_returned(earlier);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sealant_eventlog::{FsyncPolicy, SpoolConfig};
    use sealant_protocol::{ProcessStarted, RuntimeHeartbeat, RuntimeState};
    use sealant_runtime_core::new_runtime_id;
    use std::path::PathBuf;

    fn heartbeat() -> EventPayload {
        EventPayload::RuntimeHeartbeat(RuntimeHeartbeat {
            state: RuntimeState::Healthy,
        })
    }

    fn open_spool(dir: PathBuf) -> Spool {
        Spool::open(SpoolConfig {
            dir,
            segment_bytes: 1 << 20,
            disk_limit_bytes: 1 << 30,
            max_payload_bytes: 1 << 20,
            fsync: FsyncPolicy::Never,
        })
        .expect("spool")
    }

    fn direct_bus() -> EventBus {
        let rt = new_runtime_id();
        let clock = Arc::new(Clock::new());
        let idgen = Arc::new(IdGenerator::new(&rt));
        EventBus::new(rt, clock, idgen, 64)
    }

    #[tokio::test]
    async fn direct_publishes_with_monotonic_sequence() {
        let bus = direct_bus();
        let mut rx = bus.subscribe();
        bus.publish(
            &Correlation::new(),
            CaptureMethod::Internal,
            Confidence::Observed,
            heartbeat(),
        );
        bus.publish(
            &Correlation::new(),
            CaptureMethod::Internal,
            Confidence::Observed,
            heartbeat(),
        );
        let a = rx.recv().await.expect("first");
        let b = rx.recv().await.expect("second");
        assert_eq!(a.sequence, Sequence(0));
        assert_eq!(b.sequence, Sequence(1));
        assert_eq!(bus.emitted(), 2);
    }

    #[tokio::test]
    async fn durable_spools_and_delivers() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        let clock = Arc::new(Clock::new());
        let idgen = Arc::new(IdGenerator::new(&rt));
        let bus = Arc::new(EventBus::durable(
            rt,
            clock,
            idgen,
            64,
            open_spool(dir.path().into()),
            Duration::from_millis(50),
        ));
        let mut rx = bus.subscribe();
        bus.start_delivery().await;

        bus.publish(
            &Correlation::new(),
            CaptureMethod::Internal,
            Confidence::Observed,
            heartbeat(),
        );
        let env = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("no timeout")
            .expect("event");
        assert_eq!(env.sequence, Sequence(0));
        assert_eq!(bus.emitted(), 1);
    }

    /// The backlog, once the delivery task has read it at start.
    async fn claim(bus: &Arc<EventBus>) -> BacklogClaim {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(claim) = bus.claim_backlog() {
                    return claim;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the backlog is held")
    }

    fn drain(claim: &mut BacklogClaim) -> Vec<EventEnvelope> {
        let mut events = Vec::new();
        while let Some(env) = claim.next_event().expect("read") {
            events.push(env);
        }
        events
    }

    fn tiny_spool(dir: PathBuf) -> Spool {
        Spool::open(SpoolConfig {
            dir,
            segment_bytes: 64,
            disk_limit_bytes: 1 << 30,
            max_payload_bytes: 1 << 20,
            fsync: FsyncPolicy::Never,
        })
        .expect("spool")
    }

    #[tokio::test]
    async fn an_earlier_runs_spool_waits_for_a_claim_and_is_kept_until_one_finishes() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        let clock = Arc::new(Clock::new());
        let idgen = Arc::new(IdGenerator::new(&rt));
        // Three un-acked events in three segments, as a crash before delivery left them.
        let seed = EventBus::new(rt.clone(), clock.clone(), idgen.clone(), 8);
        let mut seeded = Vec::new();
        {
            let mut spool = tiny_spool(dir.path().into());
            for _ in 0..3 {
                let envelope = seed.build_envelope(
                    &Correlation::new(),
                    CaptureMethod::Internal,
                    Confidence::Observed,
                    heartbeat(),
                );
                let bytes = sealant_protocol::encode_event(&envelope);
                spool
                    .append(envelope.sequence.get(), 0, &bytes)
                    .expect("append");
                seeded.push(envelope.event_id);
            }
            spool.flush().expect("flush");
            assert_eq!(spool.segment_count(), 3);
        }

        let bus = Arc::new(EventBus::durable(
            rt,
            clock,
            idgen,
            64,
            tiny_spool(dir.path().into()),
            Duration::from_millis(10),
        ));
        // A subscriber up before the start, as nothing is at boot, still gets none of them: they
        // are not broadcast into an empty room.
        let mut early = bus.subscribe();
        bus.start_delivery().await;
        let mut first = claim(&bus).await;
        assert!(early.try_recv().is_err());
        assert!(bus.claim_backlog().is_none(), "one claim at a time");

        // A client that goes away part way hands the whole backlog back.
        assert!(first.next_event().expect("read").is_some());
        drop(first);
        // Flush ticks pass while it waits, and delete nothing.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let segments = std::fs::read_dir(dir.path()).expect("dir").count();
        assert_eq!(segments, 3, "no ack deletes the backlog");

        let mut second = claim(&bus).await;
        let ids: Vec<_> = drain(&mut second).into_iter().map(|e| e.event_id).collect();
        assert_eq!(ids, seeded);
        second.finish();
        assert!(bus.claim_backlog().is_none(), "sent once");

        // Acks run again: the older segments go.
        tokio::time::timeout(Duration::from_secs(2), async {
            while std::fs::read_dir(dir.path()).expect("dir").count() > 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the sent backlog is acked");
    }

    fn segments(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir).expect("dir").count()
    }

    /// Wait until `dir` holds `count` segments.
    async fn segments_become(dir: &std::path::Path, count: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while segments(dir) != count {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected {count} segments, found {}", segments(dir)));
    }

    /// A control plane that is down: events broadcast while no sink is connected stay spooled,
    /// however many flush ticks pass and whatever a later sink receives, until a claim sends them.
    #[tokio::test]
    async fn an_event_no_sink_received_stays_spooled_until_a_claim_sends_it() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        let bus = Arc::new(EventBus::durable(
            rt.clone(),
            Arc::new(Clock::new()),
            Arc::new(IdGenerator::new(&rt)),
            64,
            // One event per segment, so an ack that reached any of them would delete it.
            tiny_spool(dir.path().into()),
            Duration::from_millis(5),
        ));
        // A subscriber that only watches (the boot supervisor, an observer) is no sink.
        let mut internal = bus.subscription();
        bus.start_delivery().await;
        let missed: Vec<_> = (0..3).map(|_| publish(&bus, exited())).collect();
        for id in &missed {
            assert_eq!(&event(next(&mut internal).await).event_id, id);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(segments(dir.path()), 3, "no ack deletes what no sink got");

        // A sink comes back and receives the next event: that acks nothing it did not get.
        let mut client = bus.subscription();
        let _sink = bus.sink();
        let live = publish(&bus, exited());
        assert_eq!(event(next(&mut client).await).event_id, live);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(segments(dir.path()), 4);

        // A claim that is dropped part way hands them back; the next sends exactly those.
        let mut first = claim(&bus).await;
        assert!(first.next_event().expect("read").is_some());
        drop(first);
        let mut second = claim(&bus).await;
        let ids: Vec<_> = drain(&mut second).into_iter().map(|e| e.event_id).collect();
        assert_eq!(ids, missed);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            segments(dir.path()),
            4,
            "a claim not yet finished keeps them"
        );
        second.finish();
        assert!(bus.claim_backlog().is_none(), "sent once");

        // Acks reach them now; the active segment always stays.
        segments_become(dir.path(), 1).await;
    }

    #[tokio::test]
    async fn events_a_sink_received_are_acked() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        let bus = Arc::new(EventBus::durable(
            rt.clone(),
            Arc::new(Clock::new()),
            Arc::new(IdGenerator::new(&rt)),
            64,
            tiny_spool(dir.path().into()),
            Duration::from_millis(5),
        ));
        let mut client = bus.subscription();
        let _sink = bus.sink();
        bus.start_delivery().await;
        for _ in 0..3 {
            let id = publish(&bus, exited());
            assert_eq!(event(next(&mut client).await).event_id, id);
        }
        segments_become(dir.path(), 1).await;
        assert!(bus.claim_backlog().is_none(), "nothing was missed");
    }

    /// This run's spool cannot be read when a client claims what no sink received: the claim
    /// sends nothing, and the next one, once the spool can be read again, sends it all.
    #[tokio::test]
    async fn a_claim_that_finds_the_spool_unreadable_leaves_the_next_one_free() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        let bus = Arc::new(EventBus::durable(
            rt.clone(),
            Arc::new(Clock::new()),
            Arc::new(IdGenerator::new(&rt)),
            64,
            tiny_spool(dir.path().into()),
            Duration::from_millis(5),
        ));
        let mut internal = bus.subscription();
        bus.start_delivery().await;
        // No sink is connected, so these are missed; nothing from an earlier run waits.
        let missed: Vec<_> = (0..3).map(|_| publish(&bus, exited())).collect();
        for id in &missed {
            assert_eq!(&event(next(&mut internal).await).event_id, id);
        }
        // A segment the spool still lists is gone, so its snapshot fails.
        let mut listed: Vec<_> = std::fs::read_dir(dir.path())
            .expect("dir")
            .map(|entry| entry.expect("entry").path())
            .collect();
        listed.sort();
        let oldest = listed.first().expect("a segment").clone();
        let kept = dir.path().join("kept");
        std::fs::rename(&oldest, &kept).expect("move the segment away");
        assert!(bus.claim_backlog().is_none(), "nothing could be read");

        // The disk recovers: the next claim gets the missed events.
        std::fs::rename(&kept, &oldest).expect("put the segment back");
        let mut claim = bus.claim_backlog().expect("the claim was handed back");
        let ids: Vec<_> = drain(&mut claim).into_iter().map(|e| e.event_id).collect();
        assert_eq!(ids, missed);
        claim.finish();
    }

    fn tiny_bus(dir: &std::path::Path) -> Arc<EventBus> {
        let rt = new_runtime_id();
        Arc::new(EventBus::durable(
            rt.clone(),
            Arc::new(Clock::new()),
            Arc::new(IdGenerator::new(&rt)),
            64,
            // One event per segment, so an ack that reached any of them would delete it.
            tiny_spool(dir.into()),
            Duration::from_millis(5),
        ))
    }

    /// A live sink's events are not deleted for being broadcast to it, however many flush ticks
    /// pass, even with an ordinary sink connected too: only its ack lets them go, and only as
    /// far as it acks.
    #[tokio::test]
    async fn a_live_sinks_events_stay_spooled_until_it_acks_storing_them() {
        let dir = tempfile::tempdir().expect("tmp");
        let bus = tiny_bus(dir.path());
        let mut client = bus.subscription();
        let live = bus.live_sink().expect("a durable bus");
        let _watcher_sink = bus.sink();
        bus.start_delivery().await;
        let mut sequences = Vec::new();
        for _ in 0..4 {
            let id = publish(&bus, exited());
            let env = event(next(&mut client).await);
            assert_eq!(env.event_id, id);
            sequences.push(env.sequence.get());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(segments(dir.path()), 4, "broadcast alone deletes nothing");

        // Stored through the second: the first two go, the rest stay.
        live.ack(sequences[1], false);
        segments_become(dir.path(), 2).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(segments(dir.path()), 2);
        assert!(bus.claim_backlog().is_none(), "nothing was lost");

        live.ack(sequences[3], false);
        segments_become(dir.path(), 1).await;
    }

    /// A live sink that goes away before acking, or that says it lost some, leaves what it never
    /// acked for the next claim, which sends exactly those.
    #[tokio::test]
    async fn what_a_live_sink_never_acked_waits_for_the_next_claim() {
        let dir = tempfile::tempdir().expect("tmp");
        let bus = tiny_bus(dir.path());
        let mut client = bus.subscription();
        let live = bus.live_sink().expect("a durable bus");
        bus.start_delivery().await;
        let mut events = Vec::new();
        for _ in 0..3 {
            publish(&bus, exited());
            events.push(event(next(&mut client).await));
        }
        live.ack(events[0].sequence.get(), false);
        segments_become(dir.path(), 2).await;
        // Gone with two unacked: an ordinary sink that comes next acks nothing below them.
        drop(live);
        let _sink = bus.sink();
        publish(&bus, exited());
        next(&mut client).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(segments(dir.path()), 3);
        let mut returned = claim(&bus).await;
        let sent: Vec<_> = drain(&mut returned)
            .into_iter()
            .map(|e| e.event_id)
            .collect();
        assert_eq!(
            sent,
            vec![events[1].event_id.clone(), events[2].event_id.clone()]
        );
        returned.finish();
        segments_become(dir.path(), 1).await;

        // An ack that says it lost some keeps every event since the last ack, even the ones it
        // acks, until a claim sends them again.
        let live = bus.live_sink().expect("a durable bus");
        let mut events = Vec::new();
        for _ in 0..3 {
            publish(&bus, exited());
            events.push(event(next(&mut client).await));
        }
        live.ack(events[2].sequence.get(), true);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(segments(dir.path()), 3);
        let mut lost = claim(&bus).await;
        let sent: Vec<_> = drain(&mut lost).into_iter().map(|e| e.event_id).collect();
        assert_eq!(
            sent,
            events
                .iter()
                .map(|e| e.event_id.clone())
                .collect::<Vec<_>>()
        );
        lost.finish();
        segments_become(dir.path(), 1).await;
    }

    /// An earlier run's sequences overlap this run's: a claim that sends a backlog whose highest
    /// sequence is above what a live sink was sent deletes none of the live sink's unacked events.
    #[tokio::test]
    async fn an_earlier_runs_backlog_does_not_ack_a_live_sinks_events() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        {
            let mut spool = tiny_spool(dir.path().into());
            let seed = EventBus::new(
                rt.clone(),
                Arc::new(Clock::new()),
                Arc::new(IdGenerator::new(&rt)),
                8,
            );
            for _ in 0..10 {
                let envelope = seed.build_envelope(
                    &Correlation::new(),
                    CaptureMethod::Internal,
                    Confidence::Observed,
                    exited(),
                );
                let bytes = sealant_protocol::encode_event(&envelope);
                spool
                    .append(envelope.sequence.get(), 0, &bytes)
                    .expect("append");
            }
            spool.flush().expect("flush");
        }
        let bus = tiny_bus(dir.path());
        let mut client = bus.subscription();
        let live = bus.live_sink().expect("a durable bus");
        bus.start_delivery().await;
        // Claimable the moment the start returns: no wait for a background read.
        let mut backlog = bus.claim_backlog().expect("the earlier run's backlog");
        assert_eq!(drain(&mut backlog).len(), 10);
        let mut last = None;
        for _ in 0..2 {
            publish(&bus, exited());
            last = Some(event(next(&mut client).await).sequence.get());
        }
        backlog.finish();
        // Segments go oldest first, and this run's unacked event 0 is behind the backlog's
        // sequences: nothing may go yet.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(segments(dir.path()), 12);
        live.ack(last.expect("two events"), false);
        segments_become(dir.path(), 1).await;
    }

    #[test]
    fn a_bus_with_nothing_spooled_has_no_backlog() {
        let bus = Arc::new(direct_bus());
        assert!(bus.claim_backlog().is_none());
    }

    const MARKER: &[u8] = b"withheld-marker-7f3a";

    fn marker_args() -> Vec<String> {
        vec![
            "withheld-marker-7f3a".to_owned(),
            String::new(),
            "  whitespace-led".to_owned(),
            "multi\nline".to_owned(),
        ]
    }

    /// A `process.started` as a daemon before argument withholding published it.
    fn old_style_started() -> EventPayload {
        EventPayload::ProcessStarted(ProcessStarted {
            pid: 7,
            pgid: 7,
            pidfd: false,
            executable: "/bin/sh".to_owned(),
            args: marker_args(),
            cwd: "/workspace".to_owned(),
            started_at: sealant_protocol::WallClockMicros(1),
            arg_count: 0,
            arg_lengths: vec![],
        })
    }

    fn contains_marker(bytes: &[u8]) -> bool {
        bytes.windows(MARKER.len()).any(|w| w == MARKER)
    }

    fn dir_bytes(dir: &std::path::Path) -> Vec<u8> {
        let mut all = Vec::new();
        for entry in std::fs::read_dir(dir).expect("dir") {
            all.extend(std::fs::read(entry.expect("entry").path()).expect("read"));
        }
        all
    }

    fn assert_withheld(env: &EventEnvelope) {
        let EventPayload::ProcessStarted(started) = &env.payload else {
            panic!("expected process.started, got {:?}", env.payload);
        };
        assert!(started.args.is_empty());
        assert_eq!(started.arg_count, 4);
        assert_eq!(started.arg_lengths, vec![20, 0, 16, 10]);
        assert!(!contains_marker(&sealant_protocol::encode_event(env)));
    }

    #[tokio::test]
    async fn a_publisher_passing_arguments_is_withheld_before_subscribers_and_the_spool() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        let clock = Arc::new(Clock::new());
        let idgen = Arc::new(IdGenerator::new(&rt));
        let bus = Arc::new(EventBus::durable(
            rt,
            clock,
            idgen,
            64,
            open_spool(dir.path().into()),
            Duration::from_millis(50),
        ));
        let mut rx = bus.subscribe();
        bus.start_delivery().await;
        bus.publish(
            &Correlation::new(),
            CaptureMethod::Internal,
            Confidence::Observed,
            old_style_started(),
        );
        let env = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("no timeout")
            .expect("event");
        assert_withheld(&env);
        // Spooled before it was broadcast: the bytes on disk are final.
        let on_disk = dir_bytes(dir.path());
        assert!(!on_disk.is_empty(), "the event was spooled");
        assert!(!contains_marker(&on_disk));
    }

    #[tokio::test]
    async fn an_older_daemons_spooled_arguments_are_rewritten_and_never_replayed() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        let clock = Arc::new(Clock::new());
        let idgen = Arc::new(IdGenerator::new(&rt));
        let seed = EventBus::new(rt.clone(), clock.clone(), idgen.clone(), 8);
        // Two segments, as an older daemon left them: the argument text in the older one (which an
        // ack deletes) and in the active one (which an ack never deletes).
        let tiny = |dir: PathBuf| {
            Spool::open(SpoolConfig {
                dir,
                segment_bytes: 64,
                disk_limit_bytes: 1 << 30,
                max_payload_bytes: 1 << 20,
                fsync: FsyncPolicy::Never,
            })
            .expect("spool")
        };
        let mut seeded = Vec::new();
        {
            let mut spool = tiny(dir.path().into());
            for _ in 0..2 {
                let mut envelope = seed.build_envelope(
                    &Correlation::new(),
                    CaptureMethod::Internal,
                    Confidence::Observed,
                    heartbeat(),
                );
                // Past `build_envelope`, as an older daemon wrote it.
                envelope.payload = old_style_started();
                let bytes = sealant_protocol::encode_event(&envelope);
                assert!(contains_marker(&bytes));
                spool
                    .append(envelope.sequence.get(), 0, &bytes)
                    .expect("append");
                seeded.push(envelope);
            }
            spool.flush().expect("flush");
            assert_eq!(spool.segment_count(), 2);
        }
        assert!(contains_marker(&dir_bytes(dir.path())));

        let bus = Arc::new(EventBus::durable(
            rt,
            clock,
            idgen,
            64,
            tiny(dir.path().into()),
            Duration::from_millis(50),
        ));
        bus.start_delivery().await;
        let replayed = drain(&mut claim(&bus).await);
        assert_eq!(replayed.len(), seeded.len());
        for (replayed, envelope) in replayed.iter().zip(&seeded) {
            assert_eq!(replayed.sequence, envelope.sequence);
            assert_eq!(replayed.event_id, envelope.event_id);
            assert_withheld(replayed);
        }
        // The rewrite precedes the claim, so it is done once the backlog can be claimed.
        let on_disk = dir_bytes(dir.path());
        assert!(!on_disk.is_empty(), "the active segment stays");
        assert!(!contains_marker(&on_disk));
    }

    fn exited() -> EventPayload {
        EventPayload::ProcessExited(sealant_protocol::ProcessExited {
            exit_code: Some(0),
            signal: None,
            reason: sealant_protocol::ExitReason::Exited,
            duration_micros: 1,
        })
    }

    fn publish(bus: &EventBus, payload: EventPayload) -> EventId {
        bus.publish(
            &Correlation::new(),
            CaptureMethod::Internal,
            Confidence::Observed,
            payload,
        )
    }

    async fn next(subscription: &mut Subscription) -> EventDelivery {
        tokio::time::timeout(Duration::from_secs(2), subscription.recv())
            .await
            .expect("no timeout")
            .expect("the bus is up")
    }

    fn event(delivery: EventDelivery) -> EventEnvelope {
        match delivery {
            EventDelivery::Event(env) => env,
            EventDelivery::Lagged(lagged) => panic!("expected an event, got {lagged:?}"),
        }
    }

    #[tokio::test]
    async fn a_lapped_subscriber_is_told_and_gets_the_critical_events_it_missed() {
        let rt = new_runtime_id();
        let bus = EventBus::new(
            rt.clone(),
            Arc::new(Clock::new()),
            Arc::new(IdGenerator::new(&rt)),
            4,
        );
        let mut subscription = bus.subscription();
        let first = publish(&bus, heartbeat());
        assert_eq!(event(next(&mut subscription).await).event_id, first);

        // Ten events into a channel of four while the subscriber reads none: the six oldest are
        // lapped, and two process exits are among them.
        let mut published = Vec::new();
        for i in 0..10 {
            let payload = if i == 1 || i == 4 {
                exited()
            } else {
                heartbeat()
            };
            published.push(publish(&bus, payload));
        }
        match next(&mut subscription).await {
            EventDelivery::Lagged(lagged) => assert_eq!(
                lagged,
                EventsLagged {
                    missed: 6,
                    after_sequence: Some(Sequence(0)),
                    resent: 2,
                    resent_all_critical: true,
                }
            ),
            other => panic!("expected the lag notice, got {other:?}"),
        }
        // The missed exits, in order, then the four the channel kept: none twice.
        let mut rest = Vec::new();
        for _ in 0..6 {
            rest.push(event(next(&mut subscription).await).event_id);
        }
        let mut expected = vec![published[1].clone(), published[4].clone()];
        expected.extend(published[6..].iter().cloned());
        assert_eq!(rest, expected);

        // Caught up: the next event arrives as it is.
        let after = publish(&bus, exited());
        assert_eq!(event(next(&mut subscription).await).event_id, after);
    }

    #[tokio::test]
    async fn a_lag_past_the_kept_critical_events_says_some_were_not_resent() {
        let rt = new_runtime_id();
        let bus = EventBus::new(
            rt.clone(),
            Arc::new(Clock::new()),
            Arc::new(IdGenerator::new(&rt)),
            4,
        );
        let mut subscription = bus.subscription();
        let published: Vec<_> = (0..RETAINED_CRITICAL + 8)
            .map(|_| publish(&bus, exited()))
            .collect();
        let EventDelivery::Lagged(lagged) = next(&mut subscription).await else {
            panic!("expected the lag notice");
        };
        assert!(!lagged.resent_all_critical);
        assert_eq!(lagged.after_sequence, None);
        assert_eq!(lagged.missed, (published.len() - 4) as u64);
        // Only the newest are kept: what is re-sent is the tail of what was missed.
        assert_eq!(lagged.resent, (RETAINED_CRITICAL - 4) as u64);
        let first = event(next(&mut subscription).await).event_id;
        assert_eq!(first, published[published.len() - RETAINED_CRITICAL]);
    }

    #[tokio::test]
    async fn durable_drops_low_priority_under_pressure_without_panicking() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        let clock = Arc::new(Clock::new());
        let idgen = Arc::new(IdGenerator::new(&rt));
        // Capacity 1 and no delivery task started -> the queue fills immediately.
        let bus = EventBus::durable(
            rt,
            clock,
            idgen,
            1,
            open_spool(dir.path().into()),
            Duration::from_millis(50),
        );
        // Heartbeats are Low priority; flooding without a consumer must drop, not block or panic.
        for _ in 0..50 {
            bus.publish(
                &Correlation::new(),
                CaptureMethod::Internal,
                Confidence::Observed,
                heartbeat(),
            );
        }
        assert!(
            bus.dropped() > 0,
            "low-priority events should be dropped under pressure"
        );
    }

    /// A critical event published while the queue is full waits behind the events queued before
    /// it. Sent ahead of them, a live sink that stored and acked it would have let the spool
    /// delete the older ones before they were ever sent.
    #[tokio::test]
    async fn a_critical_event_past_a_full_queue_goes_out_behind_the_older_ones() {
        let dir = tempfile::tempdir().expect("tmp");
        let rt = new_runtime_id();
        let bus = Arc::new(EventBus::durable(
            rt.clone(),
            Arc::new(Clock::new()),
            Arc::new(IdGenerator::new(&rt)),
            2,
            tiny_spool(dir.path().into()),
            Duration::from_millis(5),
        ));
        let mut client = bus.subscription();
        let live = bus.live_sink().expect("a durable bus");
        // No delivery task yet: two output chunks fill the queue.
        for _ in 0..2 {
            bus.publish_metadata(
                &Correlation::new(),
                CaptureMethod::Pipe,
                StreamKind::Stdout,
                StreamOffset::ZERO,
                1,
            );
        }
        let exit = publish(&bus, exited());
        assert!(
            tokio::time::timeout(Duration::from_millis(50), next(&mut client))
                .await
                .is_err(),
            "nothing goes out ahead of the queue"
        );
        // A client acks the highest sequence it stored: the exit's, had it been sent first.
        live.ack(2, false);

        bus.start_delivery().await;
        // The broadcast ring holds two, so the oldest may lap: what arrives is still in order.
        let mut sequences = Vec::new();
        while sequences.last() != Some(&2) {
            if let EventDelivery::Event(env) = next(&mut client).await {
                sequences.push(env.sequence.get());
                if env.sequence.get() == 2 {
                    assert_eq!(env.event_id, exit);
                }
            }
        }
        assert!(
            sequences.windows(2).all(|w| w[0] < w[1]),
            "delivered in sequence order: {sequences:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            segments(dir.path()),
            3,
            "an ack before the send covers nothing"
        );
        assert_eq!(bus.dropped(), 0, "a critical event is never dropped");
    }
}
