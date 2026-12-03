//! Top-level wire messages: framed requests, responses, and the server message multiplexer.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::command::{Command, CommandResult};
use crate::error::ControlError;
use crate::event::EventEnvelope;
use crate::ids::RequestId;
use crate::ids::Sequence;
use crate::stream::StreamFrame;

/// A request from a control client to the daemon.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ControlRequest {
    /// Wire schema version.
    pub schema_version: u32,
    /// Correlation / duplicate-detection key.
    pub request_id: RequestId,
    /// The command to execute.
    pub command: Command,
    /// The caller's trace context, when the caller is in a trace. Boxed: most requests have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<Box<TraceContext>>,
}

impl ControlRequest {
    /// Build a request at the current [`crate::SCHEMA_VERSION`], outside any trace.
    pub fn new(request_id: RequestId, command: Command) -> Self {
        Self {
            schema_version: crate::SCHEMA_VERSION,
            request_id,
            command,
            trace: None,
        }
    }

    /// The same request, carrying `trace`.
    #[must_use]
    pub fn with_trace(mut self, trace: TraceContext) -> Self {
        self.trace = Some(Box::new(trace));
        self
    }
}

/// A W3C trace context as the caller sent it (<https://www.w3.org/TR/trace-context/>).
///
/// Carried as given: the daemon parses and bounds it where it starts its span, and a malformed one
/// only means the request's span starts a trace of its own.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TraceContext {
    /// `00-<trace id>-<parent span id>-<flags>`.
    pub traceparent: String,
    /// Vendor entries; empty when the caller has none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tracestate: String,
}

/// Outcome of a control request: exactly one ack or one typed error (plan §8.6).
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum ResponseOutcome {
    /// The request succeeded, optionally carrying a typed result.
    Ok {
        /// Result payload, when the command returns data.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<CommandResult>,
    },
    /// The request failed with a deterministic error.
    Error {
        /// The error.
        error: ControlError,
    },
}

/// A response to exactly one [`ControlRequest`].
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ControlResponse {
    /// Wire schema version.
    pub schema_version: u32,
    /// The request this answers.
    pub request_id: RequestId,
    /// The outcome.
    pub outcome: ResponseOutcome,
}

impl ControlResponse {
    /// A success response with an optional result.
    pub fn ok(request_id: RequestId, result: Option<CommandResult>) -> Self {
        Self {
            schema_version: crate::SCHEMA_VERSION,
            request_id,
            outcome: ResponseOutcome::Ok { result },
        }
    }

    /// A success response carrying a typed result.
    pub fn ok_with(request_id: RequestId, result: CommandResult) -> Self {
        Self::ok(request_id, Some(result))
    }

    /// A generic success acknowledgement with no data.
    pub fn accepted(request_id: RequestId) -> Self {
        Self::ok(request_id, Some(CommandResult::Accepted))
    }

    /// An error response.
    pub fn error(request_id: RequestId, error: ControlError) -> Self {
        Self {
            schema_version: crate::SCHEMA_VERSION,
            request_id,
            outcome: ResponseOutcome::Error { error },
        }
    }

    /// Whether this response is a success.
    #[must_use]
    pub fn is_ok(&self) -> bool {
        matches!(self.outcome, ResponseOutcome::Ok { .. })
    }
}

/// A message sent by a control client. Tagged by `kind` for forward compatibility.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ClientMessage {
    /// A control request.
    Request(ControlRequest),
    /// Inbound bytes/credits/close on a byte conduit (gateway → far end). Reuses [`StreamFrame`].
    Stream(StreamFrame),
}

impl From<ControlRequest> for ClientMessage {
    fn from(request: ControlRequest) -> Self {
        Self::Request(request)
    }
}

/// A message sent by the daemon: either a response or an asynchronous telemetry event.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ServerMessage {
    /// A response to a request.
    Response(ControlResponse),
    /// An asynchronous telemetry event.
    Event(EventEnvelope),
    /// Outbound bytes/credits/close on a byte conduit (far end → gateway). Reuses [`StreamFrame`].
    Stream(StreamFrame),
    /// This connection fell behind the event stream; see [`EventsLagged`].
    EventsLagged(EventsLagged),
}

/// A connection fell behind the event stream and `missed` events were never sent on it. Not an
/// event: it belongs to one connection and takes no sequence. The critical events among the
/// missed ones that the daemon still held follow it, `resent` of them, in their order.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EventsLagged {
    /// Events never sent on this connection.
    pub missed: u64,
    /// The sequence of the last event sent in order on the connection before the gap, if any
    /// was. Critical events re-sent after an earlier notice do not count: they are older.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_sequence: Option<Sequence>,
    /// Critical events among the missed ones that follow this notice.
    pub resent: u64,
    /// Whether those are every missed critical event. When false, a client waiting on one (a
    /// `process.exited`) asks for the state instead.
    pub resent_all_critical: bool,
}

/// What an event subscription yields: an event, or word that the subscriber missed some.
// Nearly every delivery is an event: boxing it would allocate per event to shrink the rare notice.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, PartialEq, Debug)]
pub enum EventDelivery {
    /// The next event.
    Event(EventEnvelope),
    /// Events were missed here.
    Lagged(EventsLagged),
}

impl From<EventDelivery> for ServerMessage {
    fn from(delivery: EventDelivery) -> Self {
        match delivery {
            EventDelivery::Event(event) => Self::Event(event),
            EventDelivery::Lagged(lagged) => Self::EventsLagged(lagged),
        }
    }
}

impl From<ControlResponse> for ServerMessage {
    fn from(response: ControlResponse) -> Self {
        Self::Response(response)
    }
}

impl From<EventEnvelope> for ServerMessage {
    fn from(event: EventEnvelope) -> Self {
        Self::Event(event)
    }
}

impl From<StreamFrame> for ServerMessage {
    fn from(frame: StreamFrame) -> Self {
        Self::Stream(frame)
    }
}

impl From<StreamFrame> for ClientMessage {
    fn from(frame: StreamFrame) -> Self {
        Self::Stream(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::ExecArgs;
    use crate::event::{CaptureMethod, Confidence, EventPayload, RuntimeHeartbeat, RuntimeState};
    use crate::ids::{EventId, MonotonicNanos, RuntimeId, Sequence, WallClockMicros};

    #[test]
    fn client_request_is_kind_tagged() {
        let msg = ClientMessage::Request(ControlRequest::new(
            RequestId::new("req_1"),
            Command::Exec(ExecArgs {
                user: None,
                execution_id: None,
                session_id: None,
                executable: "/bin/true".to_owned(),
                args: vec![],
                cwd: None,
                env: vec![],
                secret_env: vec![],
                stdin: false,
                attach: false,
                separate_stderr: false,
                timeout_millis: None,
                background: false,
                capture: None,
                graceful_signal: None,
                output_window_bytes: None,
            }),
        ));
        let value = serde_json::to_value(&msg).expect("ser");
        assert_eq!(value["kind"], "request");
        assert_eq!(value["requestId"], "req_1");
        assert_eq!(value["command"]["cmd"], "exec");
        let back: ClientMessage = serde_json::from_value(value).expect("de");
        assert_eq!(back, msg);
    }

    #[test]
    fn server_response_round_trips() {
        let msg = ServerMessage::Response(ControlResponse::accepted(RequestId::new("req_2")));
        let json = serde_json::to_string(&msg).expect("ser");
        let back: ServerMessage = serde_json::from_str(&json).expect("de");
        assert_eq!(back, msg);
    }

    #[test]
    fn server_event_round_trips_with_flattened_payload() {
        let env = EventEnvelope {
            schema_version: crate::SCHEMA_VERSION,
            event_id: EventId::new("evt_9"),
            runtime_id: RuntimeId::new("rt_1"),
            execution_id: None,
            session_id: None,
            process_id: None,
            request_id: None,
            sequence: Sequence(1),
            observed_at: WallClockMicros(1),
            monotonic_timestamp: MonotonicNanos(1),
            capture_method: CaptureMethod::Internal,
            confidence: Confidence::Observed,
            payload: EventPayload::RuntimeHeartbeat(RuntimeHeartbeat {
                state: RuntimeState::Healthy,
            }),
        };
        let msg = ServerMessage::Event(env);
        let value = serde_json::to_value(&msg).expect("ser");
        assert_eq!(value["kind"], "event");
        assert_eq!(value["eventType"], "runtime.heartbeat");
        assert_eq!(value["state"], "healthy");
        let back: ServerMessage = serde_json::from_value(value).expect("de");
        assert_eq!(back, msg);
    }
}
