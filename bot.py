"""Discord bot that streams MBTA subway alerts and posts them to a channel."""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import aiohttp
import discord
from discord import app_commands
from discord.ext import tasks

import db
import mbta

try:  # optional: load .env when running by hand (systemd uses EnvironmentFile)
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

log = logging.getLogger("mbta-bot")


def _env_set(name: str, default: frozenset) -> frozenset:
    raw = os.getenv(name)
    return frozenset(e.strip().upper() for e in raw.split(",") if e.strip()) if raw else default


def _env_owner() -> int | None:
    raw = (os.getenv("OWNER_ID") or "").strip()
    if not raw:
        return None
    if not raw.isdigit():
        raise SystemExit("OWNER_ID must be your numeric Discord user ID (see .env.example).")
    return int(raw)


API_KEY = os.getenv("MBTA_API_KEY") or None
MIN_SEVERITY = int(os.getenv("MIN_SEVERITY", str(mbta.DEFAULT_MIN_SEVERITY)))
EFFECTS = _env_set("ALERT_EFFECTS", mbta.DEFAULT_EFFECTS)
DB_PATH = os.getenv("DB_PATH", "mbta_bot.db")
# If the stream is silent this long we assume the connection died and reconnect.
STREAM_STALL_SECONDS = int(os.getenv("STREAM_STALL_SECONDS", "300"))

# Who gets pinged in the channel for severe alerts and DMed about bot problems. If unset, the bot falls back to the owner of the Discord application.
OWNER_ID = _env_owner()
# "Serious" alerts: these effects, or severity at or above this number.
SEVERE_SEVERITY = int(os.getenv("SEVERE_SEVERITY", "8"))
SEVERE_EFFECTS = _env_set("SEVERE_EFFECTS", frozenset({"SUSPENSION", "NO_SERVICE"}))
# Wait this long after an alert disappears before marking it resolved (absorbs flapping).
RESOLVE_GRACE_SECONDS = int(os.getenv("RESOLVE_GRACE_SECONDS", "180"))
# Delete "Resolved" messages after this many hours (0 = keep them forever).
RESOLVED_DELETE_HOURS = float(os.getenv("RESOLVED_DELETE_HOURS", "6"))
# DM the owner if the MBTA stream has been down this long (0 = off).
STREAM_DOWN_ALERT_MINUTES = float(os.getenv("STREAM_DOWN_ALERT_MINUTES", "10"))
# DM the owner if a server's alert channel has been broken this long (0 = off).
CHANNEL_PROBLEM_MINUTES = float(os.getenv("CHANNEL_PROBLEM_MINUTES", "3"))
# Quiet hours set with /quiethours are read in this time zone.
TIMEZONE = os.getenv("TIMEZONE", "America/New_York")
TZ = ZoneInfo(TIMEZONE)

RESOLVED_COLOR = 0x6B7280
MENTIONS = discord.AllowedMentions(users=True, roles=False, everyone=False)
NO_MENTIONS = discord.AllowedMentions.none()


def is_severe(a: mbta.Alert) -> bool:
    return a.effect in SEVERE_EFFECTS or a.severity >= SEVERE_SEVERITY


def parse_hhmm(text: str) -> int | None:
    """'22:00', '7:30' or '7' -> minutes after midnight; None if it isn't a valid time."""
    m = re.fullmatch(r"\s*(\d{1,2})(?::(\d{2}))?\s*", text or "")
    if not m:
        return None
    hour, minute = int(m.group(1)), int(m.group(2) or 0)
    return hour * 60 + minute if hour < 24 and minute < 60 else None


def fmt_hhmm(minutes: int) -> str:
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def in_quiet(start: int, end: int, minute: int) -> bool:
    if start < end:
        return start <= minute < end
    return minute >= start or minute < end  # spans midnight, e.g. 22:00-07:00


class ChannelMissing(Exception):
    """The configured alert channel was deleted or the bot can't see it."""


class SyncFailed(Exception):
    """Some alerts couldn't be posted or updated; the message says why, without details."""


def error_label(exc: Exception) -> str:
    """Error type and HTTP status only: this text is shown in Discord."""
    status = getattr(exc, "status", None)
    return type(exc).__name__ + (f" {status}" if status else "")


def role_problems(guild, role) -> list[str]:
    """Reasons a line role won't work: /subscribe can't hand it out, or pings won't notify."""
    me, problems = guild.me, []
    perms = me.guild_permissions
    if not perms.manage_roles:
        problems.append("I need the **Manage Roles** permission so `/subscribe` can hand out roles.")
    elif role >= me.top_role:
        problems.append(f"My role must be above {role.mention} in Server Settings > Roles so I can hand it out.")
    if not role.mentionable and not perms.mention_everyone:
        problems.append(
            f"{role.mention} isn't mentionable, so pings won't notify anyone: turn on "
            "\"Allow anyone to @mention this role\", or give me **Mention All Roles**."
        )
    return problems


def alert_title(a: mbta.Alert) -> str:
    lines = ", ".join(f"{l} Line" for l in a.lines)
    return f"{lines}: {a.effect.replace('_', ' ').title()}"


def _truncate(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def build_embed(a: mbta.Alert, *, updated: bool = False) -> discord.Embed:
    embed = discord.Embed(
        title=alert_title(a),
        description=_truncate(a.header, 1500) or "No details provided.",
        color=mbta.LINE_COLORS.get(a.lines[0], RESOLVED_COLOR),
        url=a.url or None,
    )
    embed.add_field(name="Severity", value=f"{a.severity}/10", inline=True)
    if a.timeframe:
        embed.add_field(name="When", value=_truncate(a.timeframe, 200), inline=True)
    ts = mbta.updated_epoch(a)
    if ts:
        label = "Updated" if updated else "Last updated"
        embed.add_field(name=label, value=f"<t:{ts}:R>", inline=True)
    if a.description and a.description != a.header:
        embed.add_field(name="Details", value=_truncate(a.description, 900), inline=False)
    embed.set_footer(text="Source: MBTA V3 API")
    return embed


class MBTABot(discord.Client):
    def __init__(self) -> None:
        super().__init__(intents=discord.Intents.default())
        self.tree = app_commands.CommandTree(self)
        self.store = db.Store(DB_PATH)
        self.session: aiohttp.ClientSession | None = None
        self.clock = time.time                   # wall clock; tests replace it
        self.alerts: dict[str, mbta.Alert] = {}  # latest state from the stream
        self.loaded = False                      # True after the first "reset" event
        self.sync_lock = asyncio.Lock()
        self.stream_task: asyncio.Task | None = None
        self.owner_uid: int | None = OWNER_ID
        self.gone_since: dict[str, float] = {}   # posted alerts that left the feed -> when
        # Health info shown by /status and used for outage DMs
        self.connected = False                   # True once the current connection has delivered data
        self.connected_at: float | None = None
        self.last_event_at: float | None = None
        self.connect_attempts = 0
        self.last_error: str | None = None
        self.down_since: float | None = self.clock()
        self.outage_notified = False
        self.started_at = self.clock()
        self.guild_errors: dict[int, tuple[str, float]] = {}  # guild -> (last sync problem, when)
        self.broken_since: dict[int, float] = {}  # guild -> when its alert channel broke
        self.broken_notified: set[int] = set()    # guilds the owner was DMed about
        self.last_sweep_error: tuple[str, float] | None = None

    async def setup_hook(self) -> None:
        # The first stream event carries every current alert on one line, so
        # allow a large read buffer.
        self.session = aiohttp.ClientSession(read_bufsize=2**22)
        await self.tree.sync()
        self.stream_task = asyncio.create_task(self.stream_loop())
        self.sweep.start()

    async def close(self) -> None:
        self.sweep.cancel()
        if self.stream_task:
            self.stream_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.stream_task
        if self.session:
            await self.session.close()
        await super().close()

    async def on_ready(self) -> None:
        log.info("Logged in as %s", self.user)
        await self.resolve_owner()

    async def on_guild_remove(self, guild: discord.Guild) -> None:
        self.store.forget_guild(guild.id)
        self.guild_errors.pop(guild.id, None)

    async def resolve_owner(self) -> None:
        if self.owner_uid is None:
            try:
                info = await self.application_info()
                self.owner_uid = info.owner.id
            except Exception as exc:
                log.warning("Couldn't determine the application owner: %r", exc)
        if self.owner_uid:
            log.info("Severe-alert pings and health DMs go to user ID %s", self.owner_uid)
        else:
            log.warning("No owner known: set OWNER_ID in .env to enable severe-alert pings and health DMs")

    # --- MBTA stream ---------------------------------------------------
    def _mark_down(self) -> None:
        self.connected = False
        if self.down_since is None:
            self.down_since = self.clock()

    async def stream_loop(self) -> None:
        """Hold a connection to the MBTA alert stream, reconnecting with backoff."""
        await self.wait_until_ready()
        timeout = aiohttp.ClientTimeout(total=None, connect=15, sock_read=STREAM_STALL_SECONDS)
        backoff = 1
        while True:
            try:
                log.info("Connecting to MBTA alert stream")
                self.connect_attempts += 1
                async for event, payload in mbta.stream_alerts(self.session, API_KEY, timeout):
                    backoff = 1
                    now = self.clock()
                    if not self.connected:
                        self.connected, self.connected_at, self.last_error = True, now, None
                        self.down_since = None
                    self.last_event_at = now
                    self.apply(event, payload)
                    await self.sync_all()
                self._mark_down()
                log.warning("MBTA stream closed by server; reconnecting")
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # network error, 403 bad key, stall timeout...
                self._mark_down()
                self.last_error = error_label(exc)
                log.warning("MBTA stream error: %r; retrying in %ss", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    def apply(self, event: str, payload) -> None:
        if event == "reset":
            self.alerts = {a.id: a for a in payload}
            self.loaded = True
            log.info("Received full alert state: %d alerts", len(self.alerts))
        elif event in ("add", "update"):
            self.alerts[payload.id] = payload
        elif event == "remove":
            self.alerts.pop(payload, None)

    def active_alerts(self) -> dict[str, mbta.Alert]:
        now = datetime.now(timezone.utc)
        return {
            a.id: a
            for a in self.alerts.values()
            if mbta.should_post(a, EFFECTS, MIN_SEVERITY) and mbta.is_active(a, now)
        }

    def status_text(self, guild_id: int | None = None) -> str:
        if self.connected:
            stream = f"✅ connected since <t:{int(self.connected_at)}:R>"
        else:
            stream = "❌ not connected, retrying"
            if self.last_error:
                stream += f" (last error: {self.last_error})"
        if self.last_event_at:
            last = f"<t:{int(self.last_event_at)}:R>"
        else:
            last = "nothing received yet"
        if self.loaded:
            alerts = f"{len(self.alerts)} on the subway, {len(self.active_alerts())} matching the filters"
        else:
            alerts = "waiting for the first data"
        lines = [
            f"**MBTA stream:** {stream}",
            f"**Last update from the MBTA:** {last}",
            f"**Alerts:** {alerts}",
            f"**Reconnects since start:** {max(self.connect_attempts - 1, 0)}",
            f"**Filters:** severity {MIN_SEVERITY}+, effects: {', '.join(sorted(EFFECTS))}",
        ]
        if guild_id is not None:
            channel_id = self.store.get_channel(guild_id)
            where = f"posting to <#{channel_id}>" if channel_id else "no alert channel set (an admin can run /setchannel)"
            lines.append(f"**This server:** {where}")
            lines.append(f"**Line roles:** {self.line_roles_text(guild_id)}")
            lines.append(f"**Quiet hours:** {self.quiet_text(guild_id)}")
        lines.append("-# The MBTA only sends data when something changes, so a quiet stretch is normal.")
        return "\n".join(lines)

    def line_roles_text(self, guild_id: int) -> str:
        roles = self.store.line_roles(guild_id)
        if not roles:
            return "none (an admin can set them with /linerole)"
        return ", ".join(f"{l} → <@&{roles[l]}>" for l in mbta.LINES if l in roles)

    def quiet_text(self, guild_id: int) -> str:
        quiet = self.store.get_quiet(guild_id)
        if not quiet:
            return "off"
        now = " (in effect now)" if self.is_quiet(guild_id) else ""
        return f"{fmt_hhmm(quiet[0])}–{fmt_hhmm(quiet[1])} {TIMEZONE}{now}"

    def is_quiet(self, guild_id: int) -> bool:
        quiet = self.store.get_quiet(guild_id)
        if not quiet:
            return False
        local = datetime.fromtimestamp(self.clock(), TZ)
        return in_quiet(quiet[0], quiet[1], local.hour * 60 + local.minute)

    def channel_problems(self, guild, channel_id: int | None) -> list[str]:
        """Anything stopping alerts from being posted in this server."""
        problems = []
        if channel_id:
            channel = guild.get_channel(channel_id)
            if channel is None:
                problems.append(f"The alert channel ({channel_id}) is gone or I can't see it.")
            else:
                perms = channel.permissions_for(guild.me)
                needed = [("view_channel", "View Channel"), ("send_messages", "Send Messages"),
                          ("embed_links", "Embed Links"), ("read_message_history", "Read Message History")]
                missing = [name for attr, name in needed if not getattr(perms, attr)]
                if missing:
                    problems.append(f"Missing in {channel.mention}: {', '.join(missing)}.")
        error = self.guild_errors.get(guild.id)
        if error:
            problems.append(f"Last update failed <t:{int(error[1])}:R>: {error[0]}.")
        return problems

    def guild_problems(self, guild, channel_id: int | None) -> list[str]:
        problems = self.channel_problems(guild, channel_id)
        for line, role_id in sorted(self.store.line_roles(guild.id).items()):
            role = guild.get_role(role_id)
            if role is None:
                problems.append(f"The {line} Line role was deleted; set a new one with /linerole.")
            else:
                problems += role_problems(guild, role)
        return problems

    def owner_status_text(self) -> str:
        """Extra detail only the owner sees in /status: every server and anything broken."""
        lines = [f"**Running since:** <t:{int(self.started_at)}:R>"]
        if self.last_sweep_error:
            step, when = self.last_sweep_error
            lines.append(f"**Last background error:** {step} <t:{int(when)}:R> (see the log)")
        pending = len(self.store.due_resolved(float("inf")))
        lines.append(f"**Resolved messages waiting to be deleted:** {pending}")
        configured = self.store.channels()
        guilds = sorted(self.guilds, key=lambda g: g.name.lower())
        lines.append(f"**Servers:** {len(guilds)}")
        for guild in guilds:
            channel_id = configured.get(guild.id)
            where = f"<#{channel_id}>" if channel_id else "no alert channel"
            lines.append(f"\n**{guild.name}** · {where} · quiet hours {self.quiet_text(guild.id)}")
            lines.append(f"Line roles: {self.line_roles_text(guild.id)}")
            problems = self.guild_problems(guild, channel_id)
            lines += [f"⚠️ {p}" for p in problems] or ["✅ No problems found"]
        present = {g.id for g in guilds}
        for guild_id in configured:
            if guild_id not in present:
                lines.append(f"\n⚠️ Server {guild_id} is still set up, but I'm not in it any more.")
        return "\n".join(lines)

    # --- DMs to the owner ----------------------------------------------
    async def dm_owner(self, text: str) -> None:
        if not self.owner_uid:
            return
        try:
            user = await self.fetch_user(self.owner_uid)
            await user.send(text)
        except discord.HTTPException as exc:  # DMs closed, rate limited, ...
            log.warning("Couldn't DM the owner: %r", exc)

    async def check_health(self) -> None:
        if STREAM_DOWN_ALERT_MINUTES <= 0:
            return
        if self.connected:
            if self.outage_notified:
                self.outage_notified = False
                await self.dm_owner("✅ The MBTA alert stream is back.")
        elif self.down_since is not None and not self.outage_notified:
            down_minutes = (self.clock() - self.down_since) / 60
            if down_minutes >= STREAM_DOWN_ALERT_MINUTES:
                self.outage_notified = True
                err = f" Last error: {self.last_error}." if self.last_error else ""
                await self.dm_owner(
                    f"⚠️ The MBTA alert stream has been down for {int(down_minutes)} minutes.{err} "
                    "Alerts may be missing until it reconnects. Check the bot's log."
                )

    async def check_guilds(self) -> None:
        """DM the owner once when a server's alert channel stays broken, and once when it's fixed."""
        channels = self.store.channels()
        # Servers that stopped alerts or removed the bot have nothing left to report.
        for guild_id in (set(self.broken_since) | set(self.guild_errors)) - set(channels):
            self.broken_since.pop(guild_id, None)
            self.broken_notified.discard(guild_id)
            self.guild_errors.pop(guild_id, None)
        if CHANNEL_PROBLEM_MINUTES <= 0:
            return
        now = self.clock()
        for guild_id, channel_id in channels.items():
            guild = self.get_guild(guild_id)
            if guild is None or guild.unavailable:  # e.g. a Discord outage: can't tell
                continue
            problems = self.channel_problems(guild, channel_id)
            if not problems:
                self.broken_since.pop(guild_id, None)
                if guild_id in self.broken_notified:
                    self.broken_notified.discard(guild_id)
                    await self.dm_owner(f"✅ Alerts are working again in **{guild.name}**.")
                continue
            since = self.broken_since.setdefault(guild_id, now)
            if guild_id not in self.broken_notified and now - since >= CHANNEL_PROBLEM_MINUTES * 60:
                self.broken_notified.add(guild_id)
                await self.dm_owner(
                    f"⚠️ Alerts aren't working properly in **{guild.name}**:\n"
                    + "\n".join(f"- {p}" for p in problems)
                )

    # --- Discord side --------------------------------------------------
    @tasks.loop(seconds=60)
    async def sweep(self) -> None:
        """Once a minute: re-check held alerts (the stream only pushes changes, so alerts
        that expire or start later, or finish their grace period, need a nudge), delete
        old resolved messages, and check the health of the stream and the alert channels."""
        for step in (self.sync_all, self.cleanup_resolved, self.check_health, self.check_guilds):
            try:
                await step()
            except Exception:
                log.exception("sweep step %s failed", step.__name__)
                self.last_sweep_error = (step.__name__, self.clock())

    @sweep.before_loop
    async def _before_sweep(self) -> None:
        await self.wait_until_ready()

    async def _channel(self, channel_id: int):
        channel = self.get_channel(channel_id)
        if channel is None:
            try:
                channel = await self.fetch_channel(channel_id)
            except (discord.NotFound, discord.Forbidden):
                return None
        return channel

    async def sync_all(self) -> None:
        if not self.loaded:  # don't treat "not loaded yet" as "everything resolved"
            return
        async with self.sync_lock:  # stream and sweep must not post the same alert twice
            active = self.active_alerts()
            now = self.clock()
            channels = self.store.channels()

            # Alerts that were posted but have left the feed get a grace period first.
            posted_anywhere: set[str] = set()
            for guild_id in channels:
                posted_anywhere |= set(self.store.posted(guild_id))
            gone = posted_anywhere - set(active)
            for alert_id in gone:
                self.gone_since.setdefault(alert_id, now)
            for alert_id in [k for k in self.gone_since if k not in gone]:
                del self.gone_since[alert_id]
            resolvable = {a for a in gone if now - self.gone_since[a] >= RESOLVE_GRACE_SECONDS}

            for guild_id, channel_id in channels.items():
                try:
                    await self.sync_guild(guild_id, channel_id, active, resolvable)
                except ChannelMissing:
                    log.warning("Can't see alert channel %s in guild %s", channel_id, guild_id)
                    self.guild_errors[guild_id] = ("I can't see the alert channel", now)
                except SyncFailed as exc:  # each failure was already logged
                    self.guild_errors[guild_id] = (str(exc), now)
                except Exception as exc:
                    log.exception("sync failed for guild %s", guild_id)
                    self.guild_errors[guild_id] = (error_label(exc), now)
                else:
                    self.guild_errors.pop(guild_id, None)

            # Stop tracking alerts that no server has a message for any more.
            still_posted: set[str] = set()
            for guild_id in channels:
                still_posted |= set(self.store.posted(guild_id))
            for alert_id in [k for k in self.gone_since if k not in still_posted]:
                del self.gone_since[alert_id]

    async def sync_guild(
        self, guild_id: int, channel_id: int, active: dict[str, mbta.Alert], resolvable: set[str]
    ) -> None:
        channel = await self._channel(channel_id)
        if channel is None:
            raise ChannelMissing
        posted = self.store.posted(guild_id)
        quiet = self.is_quiet(guild_id)

        # One failing message must not hold up the server's other alerts. Anything that
        # fails isn't recorded as done, so it's retried on the next sync.
        steps = [
            (alert_id, self._sync_alert, (guild_id, channel, alert, posted.get(alert_id), quiet))
            for alert_id, alert in active.items()
        ] + [
            (alert_id, self._resolve, (guild_id, channel, alert_id, prev.message_id))
            for alert_id, prev in posted.items()
            if alert_id not in active and alert_id in resolvable
        ]
        failures: list[str] = []
        for alert_id, step, args in steps:
            try:
                await step(*args)
            except Exception as exc:
                log.exception("alert %s failed in guild %s", alert_id, guild_id)
                failures.append(error_label(exc))
        if failures:
            raise SyncFailed(f"{', '.join(sorted(set(failures)))} ({len(failures)} alert(s) affected)")

    async def _sync_alert(
        self, guild_id: int, channel, alert: mbta.Alert, prev: db.Posted | None, quiet: bool
    ) -> None:
        """Post an active alert, or bring its existing message up to date."""
        if prev is None:
            await self._post_new(guild_id, channel, alert, quiet)
            return
        changed = prev.updated_at != alert.updated_at
        # Also catches severe alerts posted silently during quiet hours, once they end.
        escalate = bool(self.owner_uid) and is_severe(alert) and not prev.pinged and not quiet
        if not (changed or escalate):
            return
        try:
            msg = await channel.fetch_message(prev.message_id)
            if changed:
                await msg.edit(embed=build_embed(alert, updated=True))
        except discord.NotFound:  # someone deleted it; post it again
            await self._post_new(guild_id, channel, alert, quiet)
            return
        pinged = prev.pinged
        if escalate:
            # Editing doesn't notify anyone, so send a short reply that does.
            await msg.reply(
                content=f"<@{self.owner_uid}> ⚠️ This alert is severe.",
                mention_author=False,
                allowed_mentions=MENTIONS,
            )
            pinged = True
        self.store.mark_posted(guild_id, alert.id, alert.updated_at, msg.id, pinged)

    async def _resolve(self, guild_id: int, channel, alert_id: str, message_id: int) -> None:
        """Mark a cleared alert's message as resolved and stop tracking it."""
        edited = False
        try:
            msg = await channel.fetch_message(message_id)
            if msg.embeds:
                embed = msg.embeds[0]
                embed.title = f"✅ Resolved: {embed.title}"
                embed.colour = discord.Colour(RESOLVED_COLOR)
                await msg.edit(embed=embed)
            edited = True
        except (discord.NotFound, discord.Forbidden):
            pass
        self.store.forget(guild_id, alert_id)
        if edited and RESOLVED_DELETE_HOURS > 0:
            self.store.mark_resolved(guild_id, channel.id, message_id, self.clock())

    async def _post_new(self, guild_id: int, channel, alert: mbta.Alert, quiet: bool = False) -> None:
        """Post an alert, pinging the owner if it's severe and anyone subscribed to its lines.
        During quiet hours it's posted silently with no pings; a severe alert then gets its
        owner ping from sync_guild once quiet hours end, if it's still active."""
        ping_owner = bool(self.owner_uid) and is_severe(alert) and not quiet
        role_ids = []
        if not quiet:
            roles = self.store.line_roles(guild_id)
            role_ids = [roles[l] for l in alert.lines if l in roles]
        mentions = ([f"<@{self.owner_uid}>"] if ping_owner else []) + [f"<@&{r}>" for r in role_ids]
        msg = await channel.send(
            content=" ".join(mentions) or None,
            embed=build_embed(alert),
            allowed_mentions=discord.AllowedMentions(
                users=True, roles=[discord.Object(id=r) for r in role_ids], everyone=False
            ),
            silent=quiet,
        )
        self.store.mark_posted(guild_id, alert.id, alert.updated_at, msg.id, ping_owner)

    async def cleanup_resolved(self) -> None:
        """Delete "Resolved" messages once they are RESOLVED_DELETE_HOURS old."""
        if RESOLVED_DELETE_HOURS <= 0:
            return
        cutoff = self.clock() - RESOLVED_DELETE_HOURS * 3600
        for guild_id, channel_id, message_id in self.store.due_resolved(cutoff):
            try:
                channel = await self._channel(channel_id)
                if channel is not None:
                    msg = await channel.fetch_message(message_id)
                    await msg.delete()
            except (discord.NotFound, discord.Forbidden):
                pass  # already gone, or we can't touch it: nothing more to do
            except discord.HTTPException as exc:
                log.warning("Couldn't delete resolved message %s, will retry: %r", message_id, exc)
                continue
            self.store.delete_resolved(guild_id, message_id)


bot = MBTABot()
LINE_CHOICES = [app_commands.Choice(name=f"{l} Line", value=l) for l in mbta.LINES]


@bot.tree.command(name="setchannel", description="Post MBTA alerts in a channel (admins only)")
@app_commands.default_permissions(manage_guild=True)
@app_commands.guild_only()
async def setchannel(interaction: discord.Interaction, channel: discord.TextChannel | None = None):
    channel = channel or interaction.channel
    perms = channel.permissions_for(interaction.guild.me)
    if not (perms.send_messages and perms.embed_links):
        await interaction.response.send_message(
            f"I need Send Messages and Embed Links in {channel.mention}.", ephemeral=True
        )
        return
    bot.store.set_channel(interaction.guild_id, channel.id)
    await interaction.response.send_message(f"MBTA alerts will be posted in {channel.mention}.")
    await bot.sync_all()  # post anything currently active right away


@bot.tree.command(name="stopalerts", description="Stop posting MBTA alerts in this server (admins only)")
@app_commands.default_permissions(manage_guild=True)
@app_commands.guild_only()
async def stopalerts(interaction: discord.Interaction):
    bot.store.remove_guild(interaction.guild_id)
    await interaction.response.send_message("Alerts stopped for this server.")


@bot.tree.command(name="status", description="Check whether the bot is connected to the MBTA feed")
async def status(interaction: discord.Interaction):
    embeds = []
    if bot.owner_uid and interaction.user.id == bot.owner_uid:
        embeds.append(discord.Embed(
            title="Owner view", description=_truncate(bot.owner_status_text(), 4000), color=RESOLVED_COLOR
        ))
    await interaction.response.send_message(
        bot.status_text(interaction.guild_id), embeds=embeds, ephemeral=True,
        allowed_mentions=NO_MENTIONS,
    )


@bot.tree.command(name="linerole", description="Choose a role to ping for new alerts on a line (admins only)")
@app_commands.describe(line="Subway line", role="Role to ping. Leave empty to stop pinging for this line.")
@app_commands.choices(line=LINE_CHOICES)
@app_commands.default_permissions(manage_guild=True)
@app_commands.guild_only()
async def linerole(
    interaction: discord.Interaction, line: app_commands.Choice[str], role: discord.Role | None = None
):
    if role is None:
        bot.store.clear_line_role(interaction.guild_id, line.value)
        await interaction.response.send_message(f"New {line.name} alerts won't ping a role any more.")
        return
    if role.is_default() or role.managed:
        await interaction.response.send_message(
            "Pick a regular role, not @everyone or a role that belongs to a bot or integration.", ephemeral=True
        )
        return
    bot.store.set_line_role(interaction.guild_id, line.value, role.id)
    text = f"New {line.name} alerts will ping {role.mention}. Members can opt in with `/subscribe`."
    problems = role_problems(interaction.guild, role)
    if problems:
        text += "\n" + "\n".join(f"⚠️ {p}" for p in problems)
    await interaction.response.send_message(text, allowed_mentions=NO_MENTIONS)


async def _set_subscription(interaction: discord.Interaction, line: app_commands.Choice[str], join: bool):
    role_id = bot.store.line_roles(interaction.guild_id).get(line.value)
    role = interaction.guild.get_role(role_id) if role_id else None
    if role is None:
        await interaction.response.send_message(
            f"This server has no role for the {line.name} yet. An admin can add one with `/linerole`.",
            ephemeral=True,
        )
        return
    has_role = any(r.id == role.id for r in interaction.user.roles)
    if has_role == join:
        state = "already" if join else "not"
        await interaction.response.send_message(
            f"You're {state} subscribed to {line.name} alerts.", ephemeral=True
        )
        return
    try:
        if join:
            await interaction.user.add_roles(role, reason="MBTA alerts: /subscribe")
        else:
            await interaction.user.remove_roles(role, reason="MBTA alerts: /unsubscribe")
    except discord.Forbidden:
        await interaction.response.send_message(
            f"I'm not allowed to change {role.mention}. An admin can check my permissions with `/status`.",
            ephemeral=True, allowed_mentions=NO_MENTIONS,
        )
        return
    text = (f"You'll be pinged for new {line.name} alerts." if join
            else f"You won't be pinged for {line.name} alerts any more.")
    await interaction.response.send_message(text, ephemeral=True)


@bot.tree.command(name="subscribe", description="Get pinged when there's a new alert on a line")
@app_commands.choices(line=LINE_CHOICES)
@app_commands.guild_only()
async def subscribe(interaction: discord.Interaction, line: app_commands.Choice[str]):
    await _set_subscription(interaction, line, join=True)


@bot.tree.command(name="unsubscribe", description="Stop getting pinged for alerts on a line")
@app_commands.choices(line=LINE_CHOICES)
@app_commands.guild_only()
async def unsubscribe(interaction: discord.Interaction, line: app_commands.Choice[str]):
    await _set_subscription(interaction, line, join=False)


@bot.tree.command(name="quiethours", description="Post alerts without pings during set hours (admins only)")
@app_commands.describe(
    start="When quiet hours begin, in 24-hour time, like 22:00. Leave both empty to turn them off.",
    end="When quiet hours end, like 07:00.",
)
@app_commands.default_permissions(manage_guild=True)
@app_commands.guild_only()
async def quiethours(interaction: discord.Interaction, start: str | None = None, end: str | None = None):
    if start is None and end is None:
        bot.store.clear_quiet(interaction.guild_id)
        await interaction.response.send_message("Quiet hours are off.")
        return
    s, e = parse_hhmm(start), parse_hhmm(end)
    if s is None or e is None or s == e:
        await interaction.response.send_message(
            "Give both a start and an end in 24-hour time, like `start: 22:00 end: 07:00`.", ephemeral=True
        )
        return
    bot.store.set_quiet(interaction.guild_id, s, e)
    await interaction.response.send_message(
        f"Quiet hours: {fmt_hhmm(s)} to {fmt_hhmm(e)} ({TIMEZONE}). Alerts still get posted then, "
        "but silently, with no pings. Severe alerts still active when quiet hours end get pinged then."
    )


@bot.tree.command(name="alerts", description="Show current subway alerts")
@app_commands.choices(line=LINE_CHOICES)
async def alerts(interaction: discord.Interaction, line: app_commands.Choice[str] | None = None):
    if not bot.loaded:
        await interaction.response.send_message(
            "Still connecting to the MBTA feed, try again in a moment.", ephemeral=True
        )
        return
    matches = [a for a in bot.active_alerts().values() if line is None or line.value in a.lines]
    if not matches:
        where = f"the {line.name}" if line else "the subway"
        await interaction.response.send_message(
            f"No active delays or suspensions on {where}. 🎉", ephemeral=True
        )
        return
    await interaction.response.send_message(
        embeds=[build_embed(a) for a in matches[:10]], ephemeral=True
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    token = os.getenv("DISCORD_TOKEN")
    if not token:
        raise SystemExit("Set DISCORD_TOKEN (see .env.example).")
    if not API_KEY:
        raise SystemExit("Set MBTA_API_KEY: the MBTA only allows streaming with a key (see .env.example).")
    bot.run(token, log_handler=None)


if __name__ == "__main__":
    main()
