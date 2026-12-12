"""Unit tests for agui_sse_event_multiplexer."""
import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout

from agui_sse_event_multiplexer import (
    AgUiEventType,
    AgUiProtocolError,
    AgUiSseMultiplexer,
    BackpressurePolicy,
    CursorExpiredError,
    JsonPatchError,
    apply_json_patch,
)
from agui_sse_event_multiplexer.cli import main


class TestAgUiSseEventMultiplexer(unittest.TestCase):
    def test_rfc6902_patch_operations_and_escaping(self) -> None:
        doc = {"a/b": {"c~d": 1}, "items": ["x"]}
        patched = apply_json_patch(
            doc,
            [
                {"op": "test", "path": "/a~1b/c~0d", "value": 1},
                {"op": "replace", "path": "/a~1b/c~0d", "value": 2},
                {"op": "add", "path": "/items/-", "value": "y"},
                {"op": "copy", "from": "/items/1", "path": "/copied"},
                {"op": "move", "from": "/items/0", "path": "/moved"},
            ],
        )
        self.assertEqual(patched["a/b"]["c~d"], 2)
        self.assertEqual(patched["items"], ["y"])
        self.assertEqual(patched["copied"], "y")
        self.assertEqual(patched["moved"], "x")
        self.assertEqual(doc["items"], ["x"])

    def test_rfc6902_test_failure_rolls_back(self) -> None:
        with self.assertRaises(JsonPatchError):
            apply_json_patch({"count": 5}, [{"op": "test", "path": "/count", "value": 99}])

    def test_state_delta_stream_materialization(self) -> None:
        mux = AgUiSseMultiplexer()
        mux.publish(AgUiEventType.STATE_SNAPSHOT, "r1", "t1", {"snapshot": {"count": 0}})
        mux.publish(
            AgUiEventType.STATE_DELTA,
            "r1",
            "t1",
            {"delta": [{"op": "replace", "path": "/count", "value": 3}]},
        )
        self.assertEqual(mux.get_state("r1"), {"count": 3})

    def test_cursor_replay_and_expired_cursor(self) -> None:
        mux = AgUiSseMultiplexer(history_limit=3)
        for i in range(5):
            mux.publish(AgUiEventType.CUSTOM, "r1", "t1", {"i": i})
        mux.subscribe("sub_ok", last_event_id=3)
        events = mux.drain_events("sub_ok")
        self.assertEqual([e.seq for e in events], [4, 5])

        with self.assertRaises(CursorExpiredError):
            mux.subscribe("sub_old", last_event_id=1)

    def test_backpressure_drop_oldest_and_reject_new(self) -> None:
        mux = AgUiSseMultiplexer()
        mux.subscribe("drop", max_buffer=2, policy=BackpressurePolicy.DROP_OLDEST)
        mux.subscribe("reject", max_buffer=2, policy=BackpressurePolicy.REJECT_NEW)
        for i in range(4):
            mux.publish(AgUiEventType.CUSTOM, "r1", "t1", {"i": i})

        self.assertEqual([e.payload["i"] for e in mux.drain_events("drop")], [2, 3])
        self.assertEqual([e.payload["i"] for e in mux.drain_events("reject")], [0, 1])
        self.assertEqual(mux.subscriber_stats("drop")["dropped"], 2)
        self.assertEqual(mux.subscriber_stats("reject")["dropped"], 2)

    def test_coalesce_text_policy(self) -> None:
        mux = AgUiSseMultiplexer()
        mux.subscribe("sub", max_buffer=4, policy=BackpressurePolicy.COALESCE_TEXT)
        for chunk in ("Hi ", "there", "!"):
            mux.publish(
                AgUiEventType.TEXT_MESSAGE_CONTENT,
                "r1",
                "t1",
                {"messageId": "m1", "delta": chunk},
            )
        events = mux.drain_events("sub")
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].payload["delta"], "Hi there!")

    def test_malformed_event_validation_and_sse_format(self) -> None:
        mux = AgUiSseMultiplexer()
        with self.assertRaises(AgUiProtocolError):
            mux.publish(AgUiEventType.TOOL_CALL_ARGS, "r1", "t1", {"delta": "{}"})
        mux.subscribe("s1")
        mux.publish(AgUiEventType.TOOL_CALL_ARGS, "r1", "t1", {"toolCallId": "tc1", "delta": "{}"})
        frames = mux.drain_sse("s1")
        self.assertTrue(frames[0].startswith("id: 1\nevent: TOOL_CALL_ARGS\ndata: "))

    def test_cli_demo_and_expired_cursor_exit(self) -> None:
        out = io.StringIO()
        with redirect_stdout(out):
            rc = main(["--demo", "--last-event-id", "2"])
        self.assertEqual(rc, 0)
        data = json.loads(out.getvalue())
        self.assertEqual(data["state"]["status"], "streaming")
        self.assertGreater(data["replayed_count"], 0)

        err = io.StringIO()
        with redirect_stderr(err):
            rc_err = main(["--max-buffer", "0"])
        self.assertEqual(rc_err, 1)
