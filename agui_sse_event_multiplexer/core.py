"""Core AG-UI SSE event multiplexer, RFC 6902 JSON Patch engine, and backpressure queues."""
import copy
import json
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Deque, Dict, List, Optional, Sequence


class AgUiEventType(str, Enum):
    """Standard AG-UI protocol event types."""

    RUN_STARTED = "RUN_STARTED"
    RUN_FINISHED = "RUN_FINISHED"
    RUN_ERROR = "RUN_ERROR"
    TEXT_MESSAGE_START = "TEXT_MESSAGE_START"
    TEXT_MESSAGE_CONTENT = "TEXT_MESSAGE_CONTENT"
    TEXT_MESSAGE_END = "TEXT_MESSAGE_END"
    TOOL_CALL_START = "TOOL_CALL_START"
    TOOL_CALL_ARGS = "TOOL_CALL_ARGS"
    TOOL_CALL_END = "TOOL_CALL_END"
    STATE_SNAPSHOT = "STATE_SNAPSHOT"
    STATE_DELTA = "STATE_DELTA"
    CUSTOM = "CUSTOM"


class BackpressurePolicy(str, Enum):
    """Behavior when a subscriber buffer reaches max_buffer."""

    DROP_OLDEST = "drop_oldest"
    REJECT_NEW = "reject_new"
    COALESCE_TEXT = "coalesce_text"


class AgUiProtocolError(ValueError):
    """Raised on malformed AG-UI event payloads or subscriber errors."""


class JsonPatchError(AgUiProtocolError):
    """Raised when an RFC 6902 STATE_DELTA operation fails."""


class CursorExpiredError(AgUiProtocolError):
    """Raised when Last-Event-ID is older than the retained replay window."""


@dataclass(frozen=True)
class AgUiEvent:
    """Monotonically sequenced AG-UI event envelope."""

    seq: int
    event_type: AgUiEventType
    run_id: str
    thread_id: str
    payload: Dict[str, Any]
    timestamp_ms: int = 0


def _decode_pointer(pointer: str) -> List[str]:
    if pointer == "":
        return []
    if not pointer.startswith("/"):
        raise JsonPatchError(f"Invalid JSON Pointer '{pointer}': must start with '/'.")
    parts = pointer[1:].split("/")
    return [part.replace("~1", "/").replace("~0", "~") for part in parts]


def _resolve_parent(doc: Any, tokens: List[str]) -> Tuple[Any, str]:
    curr = doc
    for token in tokens[:-1]:
        if isinstance(curr, dict):
            if token not in curr:
                raise JsonPatchError(f"Missing object key '{token}' in JSON Pointer.")
            curr = curr[token]
        elif isinstance(curr, list):
            try:
                idx = int(token)
                curr = curr[idx]
            except (ValueError, IndexError) as exc:
                raise JsonPatchError(f"Invalid array index '{token}' in JSON Pointer.") from exc
        else:
            raise JsonPatchError(f"Cannot traverse non-container at '{token}'.")
    return curr, tokens[-1]


def _get_at(doc: Any, pointer: str) -> Any:
    tokens = _decode_pointer(pointer)
    curr = doc
    for token in tokens:
        if isinstance(curr, dict):
            if token not in curr:
                raise JsonPatchError(f"Missing path segment '{token}'.")
            curr = curr[token]
        elif isinstance(curr, list):
            try:
                curr = curr[int(token)]
            except (ValueError, IndexError) as exc:
                raise JsonPatchError(f"Invalid index '{token}'.") from exc
        else:
            raise JsonPatchError(f"Cannot traverse into scalar at '{token}'.")
    return curr


def _add_at(doc: Any, pointer: str, value: Any) -> Any:
    tokens = _decode_pointer(pointer)
    if not tokens:
        return copy.deepcopy(value)
    parent, key = _resolve_parent(doc, tokens)
    if isinstance(parent, dict):
        parent[key] = copy.deepcopy(value)
    elif isinstance(parent, list):
        if key == "-":
            parent.append(copy.deepcopy(value))
        else:
            try:
                idx = int(key)
            except ValueError as exc:
                raise JsonPatchError(f"Invalid array index '{key}'.") from exc
            if idx < 0 or idx > len(parent):
                raise JsonPatchError(f"Array index {idx} out of bounds for add.")
            parent.insert(idx, copy.deepcopy(value))
    else:
        raise JsonPatchError("Target parent for 'add' is not a dict or list.")
    return doc


def _remove_at(doc: Any, pointer: str) -> Any:
    tokens = _decode_pointer(pointer)
    if not tokens:
        raise JsonPatchError("Cannot remove root document.")
    parent, key = _resolve_parent(doc, tokens)
    if isinstance(parent, dict):
        if key not in parent:
            raise JsonPatchError(f"Cannot remove missing key '{key}'.")
        del parent[key]
    elif isinstance(parent, list):
        try:
            idx = int(key)
            del parent[idx]
        except (ValueError, IndexError) as exc:
            raise JsonPatchError(f"Cannot remove index '{key}'.") from exc
    else:
        raise JsonPatchError("Target parent for 'remove' is not a dict or list.")
    return doc


def apply_json_patch(state: Any, operations: Sequence[Dict[str, Any]]) -> Any:
    """Apply an RFC 6902 JSON Patch operation list atomically to a state copy."""
    if not isinstance(operations, Sequence):
        raise JsonPatchError("Patch operations must be a sequence.")
    working = copy.deepcopy(state)
    for op_obj in operations:
        if not isinstance(op_obj, dict) or "op" not in op_obj or "path" not in op_obj:
            raise JsonPatchError("Each RFC 6902 op requires 'op' and 'path'.")
        op = op_obj["op"]
        path = op_obj["path"]
        if op == "add":
            if "value" not in op_obj:
                raise JsonPatchError("'add' op requires 'value'.")
            working = _add_at(working, path, op_obj["value"])
        elif op == "remove":
            working = _remove_at(working, path)
        elif op == "replace":
            if "value" not in op_obj:
                raise JsonPatchError("'replace' op requires 'value'.")
            _get_at(working, path)
            working = _add_at(working, path, op_obj["value"])
        elif op == "move":
            if "from" not in op_obj:
                raise JsonPatchError("'move' op requires 'from'.")
            val = _get_at(working, op_obj["from"])
            working = _remove_at(working, op_obj["from"])
            working = _add_at(working, path, val)
        elif op == "copy":
            if "from" not in op_obj:
                raise JsonPatchError("'copy' op requires 'from'.")
            val = _get_at(working, op_obj["from"])
            working = _add_at(working, path, val)
        elif op == "test":
            if "value" not in op_obj:
                raise JsonPatchError("'test' op requires 'value'.")
            actual = _get_at(working, path)
            if actual != op_obj["value"]:
                raise JsonPatchError(f"JSON Patch test failed at '{path}': {actual!r} != {op_obj['value']!r}.")
        else:
            raise JsonPatchError(f"Unsupported RFC 6902 op '{op}'.")
    return working


def format_sse_frame(event: AgUiEvent) -> str:
    """Serialize an AgUiEvent into an SSE wire frame."""
    body = {
        "seq": event.seq,
        "type": event.event_type.value,
        "runId": event.run_id,
        "threadId": event.thread_id,
        "timestamp": event.timestamp_ms,
        **event.payload,
    }
    encoded = json.dumps(body, separators=(",", ":"), sort_keys=True)
    return f"id: {event.seq}\nevent: {event.event_type.value}\ndata: {encoded}\n\n"


@dataclass
class SubscriberQueue:
    """Bounded per-subscriber queue enforcing backpressure policy."""

    subscriber_id: str
    max_buffer: int
    policy: BackpressurePolicy
    queue: Deque[AgUiEvent] = field(default_factory=deque)
    dropped_count: int = 0
    coalesced_count: int = 0

    def push(self, event: AgUiEvent) -> None:
        if (
            self.policy == BackpressurePolicy.COALESCE_TEXT
            and event.event_type == AgUiEventType.TEXT_MESSAGE_CONTENT
            and self.queue
            and self.queue[-1].event_type == AgUiEventType.TEXT_MESSAGE_CONTENT
            and self.queue[-1].run_id == event.run_id
            and self.queue[-1].payload.get("messageId") == event.payload.get("messageId")
        ):
            prev = self.queue.pop()
            merged_payload = dict(prev.payload)
            merged_payload["delta"] = str(prev.payload.get("delta", "")) + str(event.payload.get("delta", ""))
            self.queue.append(
                AgUiEvent(
                    seq=event.seq,
                    event_type=event.event_type,
                    run_id=event.run_id,
                    thread_id=event.thread_id,
                    payload=merged_payload,
                    timestamp_ms=event.timestamp_ms,
                )
            )
            self.coalesced_count += 1
            return

        if len(self.queue) >= self.max_buffer:
            if self.policy == BackpressurePolicy.REJECT_NEW:
                self.dropped_count += 1
                return
            self.queue.popleft()
            self.dropped_count += 1

        self.queue.append(event)


class AgUiSseMultiplexer:
    """Bi-directional AG-UI SSE multiplexer with state delta tracking and cursor replay."""

    def __init__(self, history_limit: int = 512) -> None:
        if history_limit < 1:
            raise ValueError("history_limit must be >= 1.")
        self.history_limit = history_limit
        self._seq = 0
        self._history: Deque[AgUiEvent] = deque(maxlen=history_limit)
        self._subscribers: Dict[str, SubscriberQueue] = {}
        self._run_states: Dict[str, Any] = {}

    def _validate_payload(self, event_type: AgUiEventType, payload: Dict[str, Any]) -> None:
        if not isinstance(payload, dict):
            raise AgUiProtocolError("Event payload must be a dict.")
        if event_type == AgUiEventType.TEXT_MESSAGE_CONTENT:
            if "messageId" not in payload or "delta" not in payload:
                raise AgUiProtocolError("TEXT_MESSAGE_CONTENT requires 'messageId' and 'delta'.")
        elif event_type == AgUiEventType.TOOL_CALL_ARGS:
            if "toolCallId" not in payload or "delta" not in payload:
                raise AgUiProtocolError("TOOL_CALL_ARGS requires 'toolCallId' and 'delta'.")
        elif event_type == AgUiEventType.STATE_SNAPSHOT:
            if "snapshot" not in payload:
                raise AgUiProtocolError("STATE_SNAPSHOT requires 'snapshot'.")
        elif event_type == AgUiEventType.STATE_DELTA:
            if not isinstance(payload.get("delta"), list):
                raise AgUiProtocolError("STATE_DELTA requires 'delta' list of RFC 6902 ops.")

    def publish(
        self,
        event_type: AgUiEventType,
        run_id: str,
        thread_id: str,
        payload: Dict[str, Any],
        timestamp_ms: int = 0,
    ) -> AgUiEvent:
        """Validate, sequence, apply state updates, archive, and fan out an AG-UI event."""
        if not run_id or not thread_id:
            raise AgUiProtocolError("run_id and thread_id must be non-empty.")
        self._validate_payload(event_type, payload)

        if event_type == AgUiEventType.STATE_SNAPSHOT:
            self._run_states[run_id] = copy.deepcopy(payload["snapshot"])
        elif event_type == AgUiEventType.STATE_DELTA:
            base = self._run_states.get(run_id, {})
            self._run_states[run_id] = apply_json_patch(base, payload["delta"])

        self._seq += 1
        event = AgUiEvent(
            seq=self._seq,
            event_type=event_type,
            run_id=run_id,
            thread_id=thread_id,
            payload=copy.deepcopy(payload),
            timestamp_ms=timestamp_ms,
        )
        self._history.append(event)
        for sub in self._subscribers.values():
            sub.push(event)
        return event

    def subscribe(
        self,
        subscriber_id: str,
        last_event_id: Optional[int] = None,
        max_buffer: int = 64,
        policy: BackpressurePolicy = BackpressurePolicy.DROP_OLDEST,
    ) -> SubscriberQueue:
        """Register or reconnect a subscriber, optionally replaying events after last_event_id."""
        if max_buffer < 1:
            raise ValueError("max_buffer must be >= 1.")
        sub = SubscriberQueue(subscriber_id=subscriber_id, max_buffer=max_buffer, policy=policy)
        if last_event_id is not None:
            if self._history:
                oldest_seq = self._history[0].seq
                if last_event_id < oldest_seq - 1:
                    raise CursorExpiredError(
                        f"Cursor {last_event_id} expired; oldest retained seq is {oldest_seq}."
                    )
            elif last_event_id > 0:
                raise CursorExpiredError(f"Cursor {last_event_id} is ahead of empty stream.")
            for event in self._history:
                if event.seq > last_event_id:
                    sub.push(event)
        self._subscribers[subscriber_id] = sub
        return sub

    def drain_events(self, subscriber_id: str, limit: Optional[int] = None) -> List[AgUiEvent]:
        """Drain queued AgUiEvent items for a subscriber."""
        sub = self._subscribers.get(subscriber_id)
        if sub is None:
            raise AgUiProtocolError(f"Unknown subscriber '{subscriber_id}'.")
        out: List[AgUiEvent] = []
        while sub.queue and (limit is None or len(out) < limit):
            out.append(sub.queue.popleft())
        return out

    def drain_sse(self, subscriber_id: str, limit: Optional[int] = None) -> List[str]:
        """Drain queued events formatted as SSE wire strings."""
        return [format_sse_frame(ev) for ev in self.drain_events(subscriber_id, limit=limit)]

    def get_state(self, run_id: str) -> Any:
        """Return a deep copy of the current materialized state for run_id."""
        return copy.deepcopy(self._run_states.get(run_id, {}))

    def subscriber_stats(self, subscriber_id: str) -> Dict[str, int]:
        """Return buffered, dropped, and coalesced counts for a subscriber."""
        sub = self._subscribers[subscriber_id]
        return {
            "buffered": len(sub.queue),
            "dropped": sub.dropped_count,
            "coalesced": sub.coalesced_count,
        }
