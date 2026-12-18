"""Tests for the posting/editing/resolving logic in bot.py.

`discord` and `aiohttp` are replaced with tiny stubs below, so these run
anywhere (no network, no Discord, nothing to install). They check *our* logic;
they can't catch mistakes in how the real discord.py is called, so the first
live run is still the real test of that part.
"""
import asyncio
import os
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
os.environ["DB_PATH"] = ":memory:"
os.environ.pop("ALERT_EFFECTS", None)
os.environ["RESOLVE_GRACE_SECONDS"] = "0"  # these tests expect removals to resolve at once


# ---------------------------------------------------------------- stubs
class NotFound(Exception): pass
class Forbidden(Exception): pass


class Embed:
    def __init__(self, title=None, description=None, color=None, url=None):
        self.title, self.description, self.colour, self.url = title, description, color, url
        self.fields = []
    def add_field(self, name, value, inline=True): self.fields.append((name, value))
    def set_footer(self, text): self.footer = text


class Client:
    def __init__(self, intents=None): pass
    async def wait_until_ready(self): pass
    def get_channel(self, _): return None


class _Tree:
    def __init__(self, client): pass
    def command(self, **kw): return lambda fn: fn
    async def sync(self): pass


class _Loop:
    def __init__(self, fn): self.fn = fn
    def start(self, *a, **k): pass
    def cancel(self): pass
    def before_loop(self, fn): return fn


def _identity_decorator(*a, **k): return lambda fn: fn


discord = types.ModuleType("discord")
discord.Client, discord.Embed, discord.NotFound, discord.Forbidden = Client, Embed, NotFound, Forbidden
discord.Colour = lambda v: v
class AllowedMentions(dict):
    def __init__(self, **kw): super().__init__(kw)
    @classmethod
    def none(cls): return cls(users=False, roles=False, everyone=False)


discord.AllowedMentions = AllowedMentions
discord.Object = lambda id: id
discord.HTTPException = type("HTTPException", (Exception,), {})
discord.Intents = types.SimpleNamespace(default=lambda: None)
app_commands = types.ModuleType("discord.app_commands")
app_commands.CommandTree = _Tree
app_commands.Choice = lambda name, value: (name, value)
app_commands.default_permissions = app_commands.guild_only = app_commands.choices = _identity_decorator
app_commands.describe = _identity_decorator
ext = types.ModuleType("discord.ext")
tasks = types.ModuleType("discord.ext.tasks")
tasks.loop = lambda **kw: (lambda fn: _Loop(fn))
discord.app_commands, discord.ext, ext.tasks = app_commands, ext, tasks

aiohttp = types.ModuleType("aiohttp")
aiohttp.ClientSession = lambda **kw: None
aiohttp.ClientTimeout = lambda **kw: kw

sys.modules.update({
    "discord": discord, "discord.app_commands": app_commands,
    "discord.ext": ext, "discord.ext.tasks": tasks, "aiohttp": aiohttp,
})

import bot as B  # noqa: E402
import mbta  # noqa: E402


class FakeMessage:
    def __init__(self, id_, embed, content=None, silent=False, allowed_mentions=None):
        self.id, self.embeds, self.content, self.silent = id_, [embed], content, silent
        self.allowed_mentions, self.replies = allowed_mentions, []
    async def edit(self, embed=None): self.embeds = [embed]
    async def reply(self, content=None, **kw): self.replies.append(content)


class FakeChannel:
    id = 99
    def __init__(self): self.messages, self._next = {}, 1
    async def send(self, content=None, embed=None, allowed_mentions=None, silent=False):
        m = FakeMessage(self._next, embed, content, silent, allowed_mentions)
        self.messages[m.id] = m
        self._next += 1
        return m
    async def fetch_message(self, id_):
        if id_ not in self.messages: raise NotFound()
        return self.messages[id_]


def mk(id_, updated="u1", header=None, effect="DELAY", severity=5, routes=("Red",), start=None, end=None):
    now = datetime.now(timezone.utc)
    period = {"start": (start or now - timedelta(hours=1)).isoformat(), "end": end.isoformat() if end else None}
    return mbta.parse_alert({"id": id_, "attributes": {
        "effect": effect, "severity": severity, "header": header or f"Header {id_}",
        "updated_at": updated, "active_period": [period],
        "informed_entity": [{"route": r} for r in routes],
    }})


class SyncTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.bot = B.MBTABot()
        self.ch = FakeChannel()
        self.bot.get_channel = lambda cid: self.ch
        self.bot.store.set_channel(1, 99)

    async def feed(self, event, payload):
        self.bot.apply(event, payload)
        await self.bot.sync_all()

    def titles(self):
        return [m.embeds[0].title for m in self.ch.messages.values()]

    async def test_nothing_happens_before_first_reset(self):
        await self.bot.sync_all()
        self.assertEqual(self.ch.messages, {})

    async def test_new_alert_posts_once(self):
        await self.feed("reset", [mk("a")])
        await self.bot.sync_all()
        await self.bot.sync_all()
        self.assertEqual(self.titles(), ["Red Line: Delay"])
        self.assertEqual(self.ch.messages[1].embeds[0].colour, mbta.LINE_COLORS["Red"])

    async def test_add_event_posts_new_alert(self):
        await self.feed("reset", [])
        await self.feed("add", mk("b", routes=("Green-B", "Blue")))
        self.assertEqual(self.titles(), ["Blue Line, Green Line: Delay"])

    async def test_update_edits_in_place(self):
        await self.feed("reset", [mk("a", updated="2026-12-17T20:10:00-05:00", header="old")])
        await self.feed("update", mk("a", updated="2026-12-17T20:20:00-05:00", header="new"))
        self.assertEqual(len(self.ch.messages), 1)
        emb = self.ch.messages[1].embeds[0]
        self.assertEqual(emb.description, "new")
        self.assertIn("Updated", [n for n, _ in emb.fields])

    async def test_same_updated_at_does_not_edit(self):
        await self.feed("reset", [mk("a", updated="u1")])
        before = self.ch.messages[1].embeds[0]
        await self.feed("update", mk("a", updated="u1", header="ignored"))
        self.assertIs(self.ch.messages[1].embeds[0], before)

    async def test_remove_marks_resolved_and_forgets(self):
        await self.feed("reset", [mk("a")])
        await self.feed("remove", "a")
        emb = self.ch.messages[1].embeds[0]
        self.assertTrue(emb.title.startswith("✅ Resolved: "))
        self.assertEqual(emb.colour, B.RESOLVED_COLOR)
        self.assertEqual(self.bot.store.posted(1), {})
        await self.bot.sync_all()  # stays resolved, nothing new posted
        self.assertEqual(len(self.ch.messages), 1)

    async def test_alert_that_expires_resolves(self):
        await self.feed("reset", [mk("a")])
        past = datetime.now(timezone.utc) - timedelta(minutes=5)
        await self.feed("update", mk("a", updated="u2", end=past))
        self.assertTrue(self.titles()[0].startswith("✅ Resolved"))

    async def test_future_alert_waits_then_posts(self):
        soon = datetime.now(timezone.utc) + timedelta(hours=2)
        await self.feed("reset", [mk("f", start=soon)])
        self.assertEqual(self.ch.messages, {})
        with mock.patch.object(B, "datetime", wraps=datetime) as dt:
            dt.now.return_value = soon + timedelta(minutes=1)
            await self.bot.sync_all()  # what the 60s sweep does
        self.assertEqual(len(self.ch.messages), 1)

    async def test_filtered_alerts_not_posted(self):
        await self.feed("reset", [mk("lo", severity=1), mk("el", effect="ELEVATOR_CLOSURE"),
                                  mk("bus", routes=("57",))])
        self.assertEqual(self.ch.messages, {})

    async def test_deleted_message_is_reposted_on_update(self):
        await self.feed("reset", [mk("a", updated="u1")])
        del self.ch.messages[1]
        await self.feed("update", mk("a", updated="u2"))
        self.assertEqual(len(self.ch.messages), 1)  # fresh message
        self.assertEqual(self.bot.store.posted(1)["a"].message_id, 2)

    async def test_reset_drops_alerts_missing_from_new_state(self):
        await self.feed("reset", [mk("a"), mk("b")])
        await self.feed("reset", [mk("b")])  # e.g. after a reconnect
        titles = {m.id: m.embeds[0].title for m in self.ch.messages.values()}
        self.assertTrue(titles[1].startswith("✅ Resolved"))
        self.assertFalse(titles[2].startswith("✅"))

    async def test_concurrent_syncs_do_not_double_post(self):
        self.bot.apply("reset", [mk("a")])
        await asyncio.gather(*(self.bot.sync_all() for _ in range(5)))
        self.assertEqual(len(self.ch.messages), 1)

    async def test_channel_missing_is_skipped(self):
        async def gone(_): raise NotFound()
        self.bot.get_channel = lambda cid: None
        self.bot.fetch_channel = gone
        await self.feed("reset", [mk("a")])  # must not raise
        self.assertEqual(self.bot.store.posted(1), {})


class PingTests(unittest.IsolatedAsyncioTestCase):
    # 2026-12-17 23:30 in Boston (EST, UTC-5)
    NIGHT = datetime(2026, 12, 18, 4, 30, tzinfo=timezone.utc).timestamp()
    MORNING = datetime(2026, 12, 18, 13, 0, tzinfo=timezone.utc).timestamp()  # 08:00 EST

    async def asyncSetUp(self):
        self.bot = B.MBTABot()
        self.bot.owner_uid = 42
        self.now = self.MORNING
        self.bot.clock = lambda: self.now
        self.ch = FakeChannel()
        self.bot.get_channel = lambda cid: self.ch
        self.bot.store.set_channel(1, 99)

    async def feed(self, event, payload):
        self.bot.apply(event, payload)
        await self.bot.sync_all()

    async def test_line_role_pinged_only_for_its_line(self):
        self.bot.store.set_line_role(1, "Red", 500)
        self.bot.store.set_line_role(1, "Blue", 600)
        await self.feed("reset", [mk("r", routes=("Red",)), mk("o", routes=("Orange",))])
        red, orange = self.ch.messages[1], self.ch.messages[2]
        self.assertEqual(red.content, "<@&500>")
        self.assertEqual(red.allowed_mentions["roles"], [500])
        self.assertIsNone(orange.content)
        self.assertEqual(orange.allowed_mentions["roles"], [])

    async def test_severe_alert_pings_owner_and_roles(self):
        self.bot.store.set_line_role(1, "Red", 500)
        await self.feed("reset", [mk("s", effect="SUSPENSION")])
        self.assertEqual(self.ch.messages[1].content, "<@42> <@&500>")
        self.assertTrue(self.bot.store.posted(1)["s"].pinged)

    async def test_updates_do_not_ping_roles_again(self):
        self.bot.store.set_line_role(1, "Red", 500)
        await self.feed("reset", [mk("a", updated="u1")])
        await self.feed("update", mk("a", updated="u2"))
        self.assertEqual(len(self.ch.messages), 1)
        self.assertEqual(self.ch.messages[1].replies, [])

    async def test_quiet_hours_post_silently_without_pings(self):
        self.bot.store.set_quiet(1, B.parse_hhmm("22:00"), B.parse_hhmm("07:00"))
        self.bot.store.set_line_role(1, "Red", 500)
        self.now = self.NIGHT
        await self.feed("reset", [mk("a"), mk("s", effect="SUSPENSION")])
        for m in self.ch.messages.values():
            self.assertTrue(m.silent)
            self.assertIsNone(m.content)
        self.assertFalse(self.bot.store.posted(1)["s"].pinged)

    async def test_severe_alert_from_quiet_hours_pings_owner_when_they_end(self):
        self.bot.store.set_quiet(1, B.parse_hhmm("22:00"), B.parse_hhmm("07:00"))
        self.now = self.NIGHT
        await self.feed("reset", [mk("a"), mk("s", effect="SUSPENSION")])
        await self.bot.sync_all()  # still quiet: nothing more
        self.assertEqual([m.replies for m in self.ch.messages.values()], [[], []])
        self.now = self.MORNING
        await self.bot.sync_all()  # what the 60s sweep does
        self.assertEqual(self.ch.messages[1].replies, [])  # not severe
        self.assertEqual(self.ch.messages[2].replies, ["<@42> ⚠️ This alert is severe."])
        await self.bot.sync_all()  # only once
        self.assertEqual(len(self.ch.messages[2].replies), 1)

    async def test_quiet_hours_are_per_server(self):
        ch2 = FakeChannel()
        self.bot.get_channel = lambda cid: ch2 if cid == 98 else self.ch
        self.bot.store.set_channel(2, 98)
        self.bot.store.set_quiet(1, B.parse_hhmm("22:00"), B.parse_hhmm("07:00"))
        self.now = self.NIGHT
        await self.feed("reset", [mk("s", effect="SUSPENSION")])
        self.assertTrue(self.ch.messages[1].silent)
        self.assertEqual(ch2.messages[1].content, "<@42>")


class FailureTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.bot = B.MBTABot()
        self.now = 1797556200
        self.bot.clock = lambda: self.now
        self.ch = FakeChannel()
        self.bot.get_channel = lambda cid: self.ch
        self.bot.store.set_channel(1, 99)
        self.perms = types.SimpleNamespace(
            view_channel=True, send_messages=True, embed_links=True, read_message_history=True)
        channel = types.SimpleNamespace(mention="<#99>", permissions_for=lambda m: self.perms)
        self.guild = types.SimpleNamespace(
            id=1, name="Home", me=None, unavailable=False, get_channel=lambda cid: channel)
        self.bot.get_guild = lambda gid: self.guild
        self.dms = []

        async def dm(text): self.dms.append(text)
        self.bot.dm_owner = dm

    async def check_after(self, minutes):
        self.now += minutes * 60
        await self.bot.check_guilds()

    async def test_one_bad_alert_does_not_block_others_and_is_retried(self):
        real_send, broken = self.ch.send, True

        async def send(content=None, embed=None, **kw):
            if broken and embed.description == "Header bad":
                raise Forbidden()
            return await real_send(content=content, embed=embed, **kw)
        self.ch.send = send
        self.bot.apply("reset", [mk("bad"), mk("good")])
        await self.bot.sync_all()
        self.assertEqual(set(self.bot.store.posted(1)), {"good"})
        self.assertEqual(self.bot.guild_errors[1][0], "Forbidden (1 alert(s) affected)")
        broken = False
        await self.bot.sync_all()
        self.assertEqual(set(self.bot.store.posted(1)), {"good", "bad"})
        self.assertEqual(len(self.ch.messages), 2)
        self.assertEqual(self.bot.guild_errors, {})

    async def test_failed_update_does_not_block_resolving(self):
        self.bot.apply("reset", [mk("a"), mk("b")])
        await self.bot.sync_all()

        async def edit(embed=None): raise RuntimeError("boom")
        self.ch.messages[1].edit = edit
        self.bot.apply("reset", [mk("a", updated="u2")])
        await self.bot.sync_all()
        self.assertEqual(set(self.bot.store.posted(1)), {"a"})
        self.assertTrue(self.ch.messages[2].embeds[0].title.startswith("✅ Resolved"))

    async def test_lost_permission_dms_once_then_once_when_fixed(self):
        self.perms.send_messages = False
        await self.check_after(0)
        self.assertEqual(self.dms, [])  # might be a blip
        await self.check_after(3)
        await self.check_after(60)
        self.assertEqual(len(self.dms), 1)
        self.assertIn("**Home**", self.dms[0])
        self.assertIn("Missing in <#99>: Send Messages.", self.dms[0])
        self.perms.send_messages = True
        await self.check_after(1)
        await self.check_after(1)
        self.assertEqual(len(self.dms), 2)
        self.assertIn("working again", self.dms[1])

    async def test_brief_problem_is_not_reported(self):
        self.bot.guild_errors[1] = ("HTTPException 503", self.now)
        await self.check_after(1)
        self.bot.guild_errors.clear()
        await self.check_after(1)
        self.bot.guild_errors[1] = ("HTTPException 503", self.now)
        await self.check_after(2)
        self.assertEqual(self.dms, [])

    async def test_discord_outage_and_stopped_servers_are_ignored(self):
        self.perms.view_channel = False
        self.guild.unavailable = True
        await self.check_after(0)
        await self.check_after(10)
        self.guild.unavailable = False
        await self.check_after(0)
        self.bot.guild_errors[1] = ("Forbidden", self.now)
        self.bot.store.remove_guild(1)
        await self.check_after(10)
        self.assertEqual(self.dms, [])
        self.assertEqual((self.bot.broken_since, self.bot.guild_errors), ({}, {}))


class QuietHelperTests(unittest.TestCase):
    def test_parse_hhmm(self):
        self.assertEqual(B.parse_hhmm("22:00"), 1320)
        self.assertEqual(B.parse_hhmm("7:30"), 450)
        self.assertEqual(B.parse_hhmm("7"), 420)
        for bad in ("24:00", "7:60", "noon", "", None, "7pm"):
            self.assertIsNone(B.parse_hhmm(bad), bad)

    def test_in_quiet(self):
        self.assertTrue(B.in_quiet(1320, 420, 1400))   # 23:20 in 22:00-07:00
        self.assertTrue(B.in_quiet(1320, 420, 60))     # 01:00
        self.assertFalse(B.in_quiet(1320, 420, 420))   # 07:00: just ended
        self.assertFalse(B.in_quiet(1320, 420, 720))   # noon
        self.assertTrue(B.in_quiet(780, 840, 800))     # 13:00-14:00, same day
        self.assertFalse(B.in_quiet(780, 840, 900))


class StoreTests(unittest.TestCase):
    def test_stopalerts_keeps_settings_but_leaving_drops_them(self):
        store = B.db.Store(":memory:")
        store.set_channel(1, 99)
        store.set_line_role(1, "Red", 500)
        store.set_quiet(1, 1320, 420)
        store.remove_guild(1)
        self.assertIsNone(store.get_channel(1))
        self.assertEqual(store.line_roles(1), {"Red": 500})
        self.assertEqual(store.get_quiet(1), (1320, 420))
        store.forget_guild(1)
        self.assertEqual(store.line_roles(1), {})
        self.assertIsNone(store.get_quiet(1))


class StreamLoopTests(unittest.IsolatedAsyncioTestCase):
    async def test_reconnects_with_backoff_and_applies_events(self):
        bot = B.MBTABot()
        ch = FakeChannel()
        bot.get_channel = lambda cid: ch
        bot.store.set_channel(1, 99)
        calls = []

        def fake_stream(session, key, timeout=None):
            calls.append(1)
            n = len(calls)

            async def gen():
                if n == 2:
                    yield "reset", [mk("a")]
                else:
                    raise ConnectionError("boom")
            return gen()

        class Stop(Exception): pass
        sleeps = []

        async def fake_sleep(d):
            sleeps.append(d)
            if len(sleeps) == 3:
                raise Stop

        with mock.patch.object(B.mbta, "stream_alerts", fake_stream), \
             mock.patch.object(B.asyncio, "sleep", fake_sleep):
            with self.assertRaises(Stop):
                await bot.stream_loop()

        self.assertEqual(sleeps, [1, 1, 2])  # backoff resets after a good connection
        self.assertEqual(len(ch.messages), 1)  # event from connection #2 was posted
        self.assertEqual(bot.connect_attempts, 3)
        self.assertFalse(bot.connected)
        self.assertEqual(bot.last_error, "ConnectionError")
        self.assertIsNotNone(bot.last_event_at)


class StatusTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.bot = B.MBTABot()

    def test_before_any_data(self):
        text = self.bot.status_text()
        self.assertIn("not connected", text)
        self.assertIn("nothing received yet", text)
        self.assertIn("waiting for the first data", text)
        self.assertIn("Reconnects since start:** 0", text)
        self.assertNotIn("This server", text)  # no guild given (e.g. DMs)

    def test_connected_with_alerts_and_channel(self):
        self.bot.connected, self.bot.connected_at, self.bot.last_event_at = True, 1797556200, 1797556260
        self.bot.connect_attempts = 3
        self.bot.apply("reset", [mk("a"), mk("b", severity=1)])  # b is filtered out
        self.bot.store.set_channel(7, 4242)
        text = self.bot.status_text(7)
        self.assertIn("✅ connected since <t:1797556200:R>", text)
        self.assertIn("<t:1797556260:R>", text)
        self.assertIn("2 on the subway, 1 matching the filters", text)
        self.assertIn("Reconnects since start:** 2", text)
        self.assertIn("severity 3+", text)
        self.assertIn("DELAY", text)
        self.assertIn("posting to <#4242>", text)

    def test_disconnected_shows_error_and_unset_channel(self):
        self.bot.last_error = "ClientResponseError 403"
        text = self.bot.status_text(8)
        self.assertIn("not connected, retrying (last error: ClientResponseError 403)", text)
        self.assertIn("no alert channel set", text)

    def test_server_section_shows_roles_and_quiet_hours(self):
        self.bot.store.set_channel(7, 4242)
        self.bot.store.set_line_role(7, "Red", 500)
        self.bot.store.set_quiet(7, 1320, 420)
        text = self.bot.status_text(7)
        self.assertIn("Red → <@&500>", text)
        self.assertIn("22:00–07:00 America/New_York", text)

    def test_owner_view_flags_problems(self):
        P = types.SimpleNamespace
        perms_ok = P(view_channel=True, send_messages=True, embed_links=True, read_message_history=True,
                     manage_roles=True, mention_everyone=False)
        no_embeds = P(**{**vars(perms_ok), "embed_links": False})

        class Role(P):
            def __ge__(self, other): return self.position >= other.position

        top = Role(id=1, position=10)
        me = P(guild_permissions=perms_ok, top_role=top)
        ok_role = Role(id=500, position=2, mentionable=True, mention="<@&500>")
        quiet_role = Role(id=600, position=3, mentionable=False, mention="<@&600>")
        ch = P(mention="<#4242>", permissions_for=lambda m: no_embeds)
        roles = {500: ok_role, 600: quiet_role}
        good = P(id=7, name="Good", me=me, get_channel=lambda cid: None, get_role=roles.get)
        busy = P(id=8, name="busy", me=me, get_channel=lambda cid: ch, get_role=roles.get)
        self.bot.guilds = [good, busy]
        self.bot.store.set_channel(8, 4242)
        self.bot.store.set_line_role(8, "Red", 500)
        self.bot.store.set_line_role(8, "Blue", 600)
        self.bot.store.set_line_role(8, "Orange", 999)  # deleted role
        self.bot.store.set_channel(9, 1)                # server the bot has left
        self.bot.guild_errors[8] = ("Forbidden", 1797556200)
        text = self.bot.owner_status_text()
        self.assertLess(text.index("**busy**"), text.index("**Good**"))  # sorted by name
        self.assertIn("✅ No problems found", text)                     # Good
        self.assertIn("Missing in <#4242>: Embed Links.", text)
        self.assertIn("Last update failed <t:1797556200:R>: Forbidden.", text)
        self.assertIn("<@&600> isn't mentionable", text)
        self.assertNotIn("<@&500> isn't", text)
        self.assertIn("Orange Line role was deleted", text)
        self.assertIn("Server 9 is still set up", text)

    async def test_http_error_status_recorded_without_details(self):
        class HttpError(Exception):
            status = 403
        bot = B.MBTABot()

        def fake_stream(session, key, timeout=None):
            async def gen():
                raise HttpError("403, message='Forbidden', url='https://api-v3.mbta.com/alerts?api_key=SECRET'")
                yield
            return gen()

        class Stop(Exception): pass

        async def fake_sleep(d): raise Stop

        with mock.patch.object(B.mbta, "stream_alerts", fake_stream), \
             mock.patch.object(B.asyncio, "sleep", fake_sleep):
            with self.assertRaises(Stop):
                await bot.stream_loop()
        self.assertEqual(bot.last_error, "HttpError 403")
        self.assertNotIn("SECRET", bot.status_text())


if __name__ == "__main__":
    unittest.main()