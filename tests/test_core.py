"""Stdlib-only tests for parsing, filtering, SSE streaming and storage.

Run from the project folder:  python -m unittest discover -s tests -v
"""
import asyncio
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import db
import mbta


def item(id_, effect="DELAY", severity=5, routes=("Red",), updated="2026-12-17T20:10:00-05:00", periods=None):
    attrs = {
        "effect": effect,
        "severity": severity,
        "lifecycle": "NEW",
        "header": f"Alert {id_}",
        "updated_at": updated,
        "informed_entity": [{"route": r, "route_type": 1} for r in routes] + [{"stop": "place-pktrm"}],
    }
    if periods is not None:
        attrs["active_period"] = periods
    return {"id": id_, "type": "alert", "attributes": attrs}


class ParseTests(unittest.TestCase):
    def test_green_branches_group_into_green(self):
        a = mbta.parse_alert(item("1", routes=("Green-B", "Green-C", "Red")))
        self.assertEqual(a.lines, ("Red", "Green"))
        self.assertEqual(a.routes, ("Green-B", "Green-C", "Red"))

    def test_non_subway_routes_ignored(self):
        a = mbta.parse_alert(item("2", routes=("CR-Providence", "57")))
        self.assertEqual(a.lines, ())
        self.assertFalse(mbta.should_post(a, mbta.DEFAULT_EFFECTS, 0))

    def test_should_post_filters(self):
        eff = mbta.DEFAULT_EFFECTS
        self.assertTrue(mbta.should_post(mbta.parse_alert(item("3")), eff, 3))
        self.assertFalse(mbta.should_post(mbta.parse_alert(item("4", severity=1)), eff, 3))
        self.assertFalse(mbta.should_post(mbta.parse_alert(item("5", effect="ELEVATOR_CLOSURE")), eff, 3))

    def test_missing_fields_do_not_crash(self):
        a = mbta.parse_alert({"id": 9, "attributes": {}})
        self.assertEqual((a.id, a.effect, a.severity, a.lines), ("9", "UNKNOWN", 0, ()))

    def test_description_and_timeframe(self):
        raw = item("8")
        raw["attributes"].update(description="  Details here  ", timeframe="this weekend")
        a = mbta.parse_alert(raw)
        self.assertEqual((a.description, a.timeframe), ("Details here", "this weekend"))
        b = mbta.parse_alert(item("9"))
        self.assertEqual((b.description, b.timeframe), ("", ""))

    def test_updated_epoch(self):
        a = mbta.parse_alert(item("6"))
        self.assertEqual(mbta.updated_epoch(a), 1797556200)  # 2026-12-18 01:10 UTC
        self.assertIsNone(mbta.updated_epoch(mbta.parse_alert(item("7", updated="garbage"))))


class ActivePeriodTests(unittest.TestCase):
    NOW = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)

    def alert(self, start, end):
        return mbta.parse_alert(item("p", periods=[{"start": start, "end": end}]))

    def test_open_ended_and_current(self):
        self.assertTrue(mbta.is_active(self.alert("2026-12-17T06:00:00-05:00", None), self.NOW))
        self.assertTrue(mbta.is_active(self.alert("2026-12-17T06:00:00-05:00", "2026-12-17T23:00:00-05:00"), self.NOW))

    def test_expired_and_future(self):
        self.assertFalse(mbta.is_active(self.alert("2026-12-16T06:00:00-05:00", "2026-12-16T23:00:00-05:00"), self.NOW))
        self.assertFalse(mbta.is_active(self.alert("2026-12-20T06:00:00-05:00", None), self.NOW))

    def test_any_of_several_periods(self):
        a = mbta.parse_alert(item("m", periods=[
            {"start": "2026-12-10T00:00:00-05:00", "end": "2026-12-11T00:00:00-05:00"},
            {"start": "2026-12-17T00:00:00-05:00", "end": "2026-12-18T00:00:00-05:00"},
        ]))
        self.assertTrue(mbta.is_active(a, self.NOW))

    def test_no_period_info_counts_as_active(self):
        self.assertTrue(mbta.is_active(mbta.parse_alert(item("n")), self.NOW))


async def _lines(*raw):
    for r in raw:
        yield r


class SSETests(unittest.IsolatedAsyncioTestCase):
    async def test_parses_events_comments_and_crlf(self):
        lines = _lines(
            b": keep-alive\n",
            b"event: reset\r\n", b'data: [{"a":1}]\r\n', b"\r\n",
            b"event: remove\n", b'data: {"id":"5","type":"alert"}\n', b"\n",
            "event: add\n", 'data: {"x":\n', 'data: 2}\n', "\n",  # multi-line data, str lines
        )
        out = [e async for e in mbta.iter_sse(lines)]
        self.assertEqual(out, [
            ("reset", '[{"a":1}]'),
            ("remove", '{"id":"5","type":"alert"}'),
            ("add", '{"x":\n2}'),
        ])

    async def test_trailing_partial_event_is_dropped(self):
        out = [e async for e in mbta.iter_sse(_lines(b"event: add\n", b"data: {}\n"))]
        self.assertEqual(out, [])


class StreamTests(unittest.IsolatedAsyncioTestCase):
    def make_session(self, raw_lines, seen):
        class Resp:
            def __init__(self): self.content = _lines(*raw_lines)
            def raise_for_status(self): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *a): pass

        class Session:
            def get(self, url, params=None, headers=None, timeout=None):
                seen.update(url=url, params=params, headers=headers, timeout=timeout)
                return Resp()

        return Session()

    async def test_stream_decodes_all_event_types(self):
        seen = {}
        reset = json.dumps([item("10"), item("11", routes=("Blue",))]).encode()
        raw = [
            b"event: reset\n", b"data: " + reset + b"\n", b"\n",
            b"event: add\n", b"data: " + json.dumps(item("12")).encode() + b"\n", b"\n",
            b"event: update\n", b"data: " + json.dumps(item("12", severity=7)).encode() + b"\n", b"\n",
            b"event: remove\n", b'data: {"id":"11","type":"alert"}\n', b"\n",
            b"event: mystery\n", b"data: {}\n", b"\n",          # unknown events ignored
            b"event: add\n", b"data: not json\n", b"\n",        # malformed events skipped
        ]
        out = [e async for e in mbta.stream_alerts(self.make_session(raw, seen), "KEY", timeout="T")]
        self.assertEqual([k for k, _ in out], ["reset", "add", "update", "remove"])
        self.assertEqual([a.id for a in out[0][1]], ["10", "11"])
        self.assertEqual(out[2][1].severity, 7)
        self.assertEqual(out[3][1], "11")

    async def test_request_shape(self):
        seen = {}
        _ = [e async for e in mbta.stream_alerts(self.make_session([], seen), "KEY", timeout="T")]
        self.assertEqual(seen["url"], "https://api-v3.mbta.com/alerts")
        self.assertEqual(seen["headers"]["Accept"], "text/event-stream")
        self.assertEqual(seen["headers"]["x-api-key"], "KEY")
        self.assertIn("Green-E", seen["params"]["filter[route]"])
        self.assertNotIn("filter[datetime]", seen["params"])
        self.assertEqual(seen["timeout"], "T")


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.s = db.Store(":memory:")

    def test_channels(self):
        self.s.set_channel(1, 100)
        self.s.set_channel(1, 101)
        self.assertEqual(self.s.channels(), {1: 101})
        self.assertEqual(self.s.get_channel(1), 101)
        self.assertIsNone(self.s.get_channel(2))

    def test_posted_lifecycle_and_channel_change_resets(self):
        self.s.set_channel(1, 100)
        self.s.mark_posted(1, "a", "t1", 555)
        self.s.mark_posted(1, "a", "t2", 555)
        self.assertEqual(self.s.posted(1)["a"], db.Posted("t2", 555))
        self.s.forget(1, "a")
        self.assertEqual(self.s.posted(1), {})
        self.s.mark_posted(1, "b", "t", 1)
        self.s.set_channel(1, 200)
        self.assertEqual(self.s.posted(1), {})

    def test_remove_guild(self):
        self.s.set_channel(1, 100)
        self.s.mark_posted(1, "a", "t", 1)
        self.s.remove_guild(1)
        self.assertEqual((self.s.channels(), self.s.posted(1)), ({}, {}))

    def test_pinged_flag_roundtrip(self):
        self.s.mark_posted(1, "a", "t1", 5)
        self.assertFalse(self.s.posted(1)["a"].pinged)
        self.s.mark_posted(1, "a", "t2", 5, pinged=True)
        self.assertEqual(self.s.posted(1)["a"], db.Posted("t2", 5, True))

    def test_resolved_queue(self):
        self.s.mark_resolved(1, 100, 11, 1000.0)
        self.s.mark_resolved(1, 100, 12, 2000.0)
        self.assertEqual(self.s.due_resolved(999.0), [])
        self.assertEqual(self.s.due_resolved(1500.0), [(1, 100, 11)])
        self.assertEqual(self.s.due_resolved(5000.0), [(1, 100, 11), (1, 100, 12)])
        self.s.delete_resolved(1, 11)
        self.assertEqual(self.s.due_resolved(5000.0), [(1, 100, 12)])
        self.s.remove_guild(1)  # leaves resolved rows so cleanup can still run
        self.assertEqual(self.s.due_resolved(5000.0), [(1, 100, 12)])

    def test_migrates_database_from_earlier_version(self):
        import sqlite3
        import tempfile
        path = os.path.join(tempfile.mkdtemp(), "old.db")
        old = sqlite3.connect(path)
        old.executescript(
            "CREATE TABLE guild_config (guild_id INTEGER PRIMARY KEY, channel_id INTEGER NOT NULL);"
            "CREATE TABLE posted (guild_id INTEGER NOT NULL, alert_id TEXT NOT NULL,"
            " updated_at TEXT NOT NULL, message_id INTEGER NOT NULL, PRIMARY KEY (guild_id, alert_id));"
            "CREATE TABLE subscriptions (guild_id INTEGER, user_id INTEGER, line TEXT);"
            "INSERT INTO guild_config VALUES (1, 100);"
            "INSERT INTO posted VALUES (1, 'old', 'u', 42);"
        )
        old.commit()
        old.close()
        s = db.Store(path)
        self.assertEqual(s.channels(), {1: 100})
        self.assertEqual(s.posted(1)["old"], db.Posted("u", 42, False))
        s.mark_posted(1, "new", "u", 43, True)
        self.assertTrue(s.posted(1)["new"].pinged)
        db.Store(path)  # opening again must not fail (column already exists)


if __name__ == "__main__":
    unittest.main()