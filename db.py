"""Tiny SQLite store: per-server settings (alert channel, line roles, quiet hours),
posted alerts, and resolved messages awaiting cleanup."""
from __future__ import annotations

import sqlite3
from typing import NamedTuple


class Posted(NamedTuple):
    updated_at: str
    message_id: int
    pinged: bool = False  # the owner was already pinged about this alert in this server


class Store:
    def __init__(self, path: str = "mbta_bot.db"):
        # Only ever touched from the bot's event-loop thread; queries are tiny.
        self.conn = sqlite3.connect(path)
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS guild_config (
                guild_id   INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS posted (
                guild_id   INTEGER NOT NULL,
                alert_id   TEXT    NOT NULL,
                updated_at TEXT    NOT NULL,
                message_id INTEGER NOT NULL,
                pinged     INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, alert_id)
            );
            CREATE TABLE IF NOT EXISTS resolved (
                guild_id    INTEGER NOT NULL,
                message_id  INTEGER NOT NULL,
                channel_id  INTEGER NOT NULL,
                resolved_at REAL    NOT NULL,
                PRIMARY KEY (guild_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS line_roles (
                guild_id INTEGER NOT NULL,
                line     TEXT    NOT NULL,
                role_id  INTEGER NOT NULL,
                PRIMARY KEY (guild_id, line)
            );
            CREATE TABLE IF NOT EXISTS quiet_hours (
                guild_id  INTEGER PRIMARY KEY,
                start_min INTEGER NOT NULL,  -- minutes after local midnight
                end_min   INTEGER NOT NULL
            );
            """
        )
        # Databases created by earlier versions lack the `pinged` column.
        cols = {row[1] for row in self.conn.execute("PRAGMA table_info(posted)")}
        if "pinged" not in cols:
            self.conn.execute("ALTER TABLE posted ADD COLUMN pinged INTEGER NOT NULL DEFAULT 0")
        self.conn.commit()

    # --- alert channel -------------------------------------------------
    def set_channel(self, guild_id: int, channel_id: int) -> None:
        self.conn.execute(
            "INSERT INTO guild_config (guild_id, channel_id) VALUES (?, ?) "
            "ON CONFLICT(guild_id) DO UPDATE SET channel_id = excluded.channel_id",
            (guild_id, channel_id),
        )
        # Old messages live in the old channel; start fresh in the new one.
        self.conn.execute("DELETE FROM posted WHERE guild_id = ?", (guild_id,))
        self.conn.commit()

    def get_channel(self, guild_id: int) -> int | None:
        row = self.conn.execute(
            "SELECT channel_id FROM guild_config WHERE guild_id = ?", (guild_id,)
        ).fetchone()
        return row[0] if row else None

    def channels(self) -> dict[int, int]:
        rows = self.conn.execute("SELECT guild_id, channel_id FROM guild_config")
        return {g: c for g, c in rows}

    def remove_guild(self, guild_id: int) -> None:
        """Stop posting in a server (/stopalerts). Line roles and quiet hours are kept."""
        # Resolved messages are left in place so their cleanup can still run.
        for table in ("guild_config", "posted"):
            self.conn.execute(f"DELETE FROM {table} WHERE guild_id = ?", (guild_id,))
        self.conn.commit()

    def forget_guild(self, guild_id: int) -> None:
        """The bot left the server: drop all of its settings."""
        for table in ("guild_config", "posted", "line_roles", "quiet_hours"):
            self.conn.execute(f"DELETE FROM {table} WHERE guild_id = ?", (guild_id,))
        self.conn.commit()

    # --- line roles ----------------------------------------------------
    def set_line_role(self, guild_id: int, line: str, role_id: int) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO line_roles (guild_id, line, role_id) VALUES (?, ?, ?)",
            (guild_id, line, role_id),
        )
        self.conn.commit()

    def clear_line_role(self, guild_id: int, line: str) -> None:
        self.conn.execute("DELETE FROM line_roles WHERE guild_id = ? AND line = ?", (guild_id, line))
        self.conn.commit()

    def line_roles(self, guild_id: int) -> dict[str, int]:
        rows = self.conn.execute("SELECT line, role_id FROM line_roles WHERE guild_id = ?", (guild_id,))
        return {line: role_id for line, role_id in rows}

    # --- quiet hours ---------------------------------------------------
    def set_quiet(self, guild_id: int, start_min: int, end_min: int) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO quiet_hours (guild_id, start_min, end_min) VALUES (?, ?, ?)",
            (guild_id, start_min, end_min),
        )
        self.conn.commit()

    def clear_quiet(self, guild_id: int) -> None:
        self.conn.execute("DELETE FROM quiet_hours WHERE guild_id = ?", (guild_id,))
        self.conn.commit()

    def get_quiet(self, guild_id: int) -> tuple[int, int] | None:
        row = self.conn.execute(
            "SELECT start_min, end_min FROM quiet_hours WHERE guild_id = ?", (guild_id,)
        ).fetchone()
        return (row[0], row[1]) if row else None

    # --- posted alerts -------------------------------------------------
    def posted(self, guild_id: int) -> dict[str, Posted]:
        rows = self.conn.execute(
            "SELECT alert_id, updated_at, message_id, pinged FROM posted WHERE guild_id = ?",
            (guild_id,),
        )
        return {a: Posted(u, m, bool(p)) for a, u, m, p in rows}

    def mark_posted(
        self, guild_id: int, alert_id: str, updated_at: str, message_id: int, pinged: bool = False
    ) -> None:
        self.conn.execute(
            "INSERT INTO posted (guild_id, alert_id, updated_at, message_id, pinged) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(guild_id, alert_id) DO UPDATE SET "
            "updated_at = excluded.updated_at, message_id = excluded.message_id, "
            "pinged = excluded.pinged",
            (guild_id, alert_id, updated_at, message_id, int(pinged)),
        )
        self.conn.commit()

    def forget(self, guild_id: int, alert_id: str) -> None:
        self.conn.execute(
            "DELETE FROM posted WHERE guild_id = ? AND alert_id = ?", (guild_id, alert_id)
        )
        self.conn.commit()

    # --- resolved messages (deleted after a while) -----------------------
    def mark_resolved(self, guild_id: int, channel_id: int, message_id: int, resolved_at: float) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO resolved (guild_id, message_id, channel_id, resolved_at) "
            "VALUES (?, ?, ?, ?)",
            (guild_id, message_id, channel_id, resolved_at),
        )
        self.conn.commit()

    def due_resolved(self, cutoff: float) -> list[tuple[int, int, int]]:
        """(guild_id, channel_id, message_id) for messages resolved at or before `cutoff`."""
        rows = self.conn.execute(
            "SELECT guild_id, channel_id, message_id FROM resolved WHERE resolved_at <= ? "
            "ORDER BY resolved_at",
            (cutoff,),
        )
        return list(rows)

    def delete_resolved(self, guild_id: int, message_id: int) -> None:
        self.conn.execute(
            "DELETE FROM resolved WHERE guild_id = ? AND message_id = ?", (guild_id, message_id)
        )
        self.conn.commit()
