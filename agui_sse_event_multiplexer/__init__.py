"""AG-UI SSE Event Multiplexer: streaming AG-UI events, RFC 6902 patches, replay, and backpressure."""
from .core import (
    AgUiEvent,
    AgUiEventType,
    AgUiProtocolError,
    AgUiSseMultiplexer,
    BackpressurePolicy,
    CursorExpiredError,
    JsonPatchError,
    apply_json_patch,
    format_sse_frame,
)

__version__ = "0.1.0"
__all__ = [
    "AgUiEvent",
    "AgUiEventType",
    "AgUiProtocolError",
    "AgUiSseMultiplexer",
    "BackpressurePolicy",
    "CursorExpiredError",
    "JsonPatchError",
    "apply_json_patch",
    "format_sse_frame",
]
