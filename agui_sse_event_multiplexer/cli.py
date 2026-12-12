"""CLI entrypoint for agui-sse-event-multiplexer."""
import argparse
import json
import sys
from typing import List, Optional

from .core import (
    AgUiEventType,
    AgUiProtocolError,
    AgUiSseMultiplexer,
    BackpressurePolicy,
)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="agui-sse-event-multiplexer",
        description="Multiplex AG-UI SSE events with RFC 6902 state patching and backpressure.",
    )
    parser.add_argument("--max-buffer", type=int, default=8, help="Subscriber queue capacity")
    parser.add_argument(
        "--policy",
        choices=[p.value for p in BackpressurePolicy],
        default=BackpressurePolicy.COALESCE_TEXT.value,
        help="Backpressure policy",
    )
    parser.add_argument("--last-event-id", type=int, default=None, help="Replay cursor for reconnect test")
    parser.add_argument("--demo", action="store_true", help="Run AG-UI multiplexing demo")
    args = parser.parse_args(argv)

    try:
        mux = AgUiSseMultiplexer(history_limit=64)
        mux.subscribe("ui-main", max_buffer=args.max_buffer, policy=BackpressurePolicy(args.policy))
        mux.publish(AgUiEventType.RUN_STARTED, "run_1", "thr_1", {})
        mux.publish(AgUiEventType.STATE_SNAPSHOT, "run_1", "thr_1", {"snapshot": {"status": "init", "tokens": 0}})
        mux.publish(
            AgUiEventType.STATE_DELTA,
            "run_1",
            "thr_1",
            {"delta": [{"op": "replace", "path": "/status", "value": "streaming"}]},
        )
        mux.publish(AgUiEventType.TEXT_MESSAGE_CONTENT, "run_1", "thr_1", {"messageId": "m1", "delta": "Hello "})
        mux.publish(AgUiEventType.TEXT_MESSAGE_CONTENT, "run_1", "thr_1", {"messageId": "m1", "delta": "AG-UI!"})
        mux.publish(AgUiEventType.TOOL_CALL_ARGS, "run_1", "thr_1", {"toolCallId": "tc1", "delta": '{"q":"test"}'})
        stats = mux.subscriber_stats("ui-main")
        frames = mux.drain_sse("ui-main")
        replayed = []
        if args.last_event_id is not None:
            mux.subscribe("ui-reconnect", last_event_id=args.last_event_id, max_buffer=args.max_buffer)
            replayed = mux.drain_sse("ui-reconnect")
        print(
            json.dumps(
                {
                    "status": "ok",
                    "frame_count": len(frames),
                    "replayed_count": len(replayed),
                    "stats": stats,
                    "state": mux.get_state("run_1"),
                },
                indent=2,
            )
        )
        return 0
    except (AgUiProtocolError, ValueError) as exc:
        print(json.dumps({"status": "error", "detail": str(exc)}, indent=2), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
