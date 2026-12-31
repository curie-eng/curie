"""Crash-safe local state for the single-writer mail adapter.

The chart deliberately runs one adapter replica on one RWO volume.  This module
keeps that ownership boundary explicit: one SQLite connection, one re-entrant
lock, and short transactions around every state transition.  Provider and
platform network calls never run while the lock is held.

``exclusive_wal`` (``CURIE_MAIL_EXCLUSIVE_WAL``) is the opt-in for one process
whose file is on a network filesystem. It sets ``locking_mode=EXCLUSIVE`` before
the first WAL access, so SQLite does not create a shared-memory wal index
(https://www.sqlite.org/wal.html#use_of_wal_without_shared_memory). Default off.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal

SCHEMA_VERSION = 4
# The provider every state file written before schema 4 came from: AgentMail was
# the only mail service the adapter could talk to (ADR 0228, sketch step 4).
LEGACY_PROVIDER = "agentmail"
LEASE_SECONDS = 300.0
BODY_FAILURE_BACKOFF_SECONDS = 60.0
TERMINAL_RECEIPT_MAX = 4096
TERMINAL_COMPLETION_MAX = 4096
_TERMINAL_COMPLETION_SQL = "delivered=1 OR deleted=1"

_TERMINAL_STATES = ("accepted", "oversize", "primed", "rejected", "answered")
# ``answered``: a reply in a thread with an approval pending, handled as an
# answer or an instruction and never admitted as a turn (ADR-0177).
_COMPACTABLE_TERMINAL_STATES = ("oversize", "rejected", "answered")
_COMPACTABLE_PLACEHOLDERS = ", ".join("?" for _ in _COMPACTABLE_TERMINAL_STATES)
# Approval references past this many settled (answered or spent) rows are
# compacted oldest first; a live reference is never evicted to make room.
SETTLED_APPROVAL_REF_MAX = 4096
_ADMISSION_BACKPRESSURE_CODES = frozenset(
    {
        sqlite3.SQLITE_BUSY,
        sqlite3.SQLITE_LOCKED,
        sqlite3.SQLITE_READONLY,
        sqlite3.SQLITE_IOERR,
        sqlite3.SQLITE_FULL,
        sqlite3.SQLITE_CANTOPEN,
    }
)

DeliveryAdmission = Literal["admitted", "known", "full"]
EventClaim = Literal["claimed", "busy", "done", "deleted"]
ApprovalRefState = Literal["live", "answered", "settling", "spent"]


def _refuse_if_held(error: sqlite3.OperationalError, path: Path) -> None:
    """Turn a lock conflict into a boot refusal. Any other SQLite error stays as it is."""
    if error.sqlite_errorcode not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
        return
    raise RuntimeError(
        f"mail state {path} is already held by another process; "
        "CURIE_MAIL_EXCLUSIVE_WAL allows one owner and refuses to start"
    ) from error


class MailState:
    """The adapter's serialized SQLite owner."""

    def __init__(
        self,
        path: str,
        *,
        max_pending: int,
        max_bytes: int,
        terminal_completion_max: int | None = None,
        enforce_size: bool = True,
        exclusive_wal: bool = False,
    ) -> None:
        self.path = Path(path)
        self.max_pending = max_pending
        self.max_bytes = max_bytes
        self.exclusive_wal = exclusive_wal
        self.lock = threading.RLock()
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if enforce_size and self.path.exists() and self.path.stat().st_size > max_bytes:
            raise RuntimeError(
                f"mail state {self.path} is larger than CURIE_MAIL_MAX_STATE_BYTES; "
                "recover an offline copy with python -m curie_mail_adapter recover "
                "--state <copy>"
            )
        self.connection = sqlite3.connect(
            self.path,
            timeout=0.0 if exclusive_wal else 30.0,
            isolation_level=None,
            check_same_thread=False,
        )
        try:
            os.chmod(self.path, 0o600)
            with self.lock:
                if exclusive_wal:
                    self.connection.execute("PRAGMA busy_timeout=0")
                    self.connection.execute("PRAGMA locking_mode=EXCLUSIVE")
                else:
                    self.connection.execute("PRAGMA busy_timeout=30000")
                try:
                    journal = self.connection.execute("PRAGMA journal_mode=WAL").fetchone()
                except sqlite3.OperationalError as error:
                    if exclusive_wal:
                        _refuse_if_held(error, self.path)
                    raise
                self.connection.execute("PRAGMA synchronous=FULL")
                self.connection.execute("PRAGMA foreign_keys=ON")
                if exclusive_wal:
                    self._require_exclusive_wal(journal)
                    self.connection.execute("PRAGMA busy_timeout=30000")
                for suffix in ("-wal", "-shm"):
                    companion = Path(f"{self.path}{suffix}")
                    if companion.exists():
                        os.chmod(companion, 0o600)
                version = int(self.connection.execute("PRAGMA user_version").fetchone()[0])
                if version > SCHEMA_VERSION:
                    raise RuntimeError(
                        f"mail state schema {version} is newer than supported {SCHEMA_VERSION}; "
                        "refusing to start"
                    )
                self._migrate(version)
                page_size = int(self.connection.execute("PRAGMA page_size").fetchone()[0])
                page_count = int(self.connection.execute("PRAGMA page_count").fetchone()[0])
                # A terminal receipt is deliberately tiny, but it still consumes a
                # b-tree slot. Bound those receipts by both a fixed ceiling and a
                # fraction of the configured page budget so rejected public-mailbox
                # traffic cannot claim the journal needed by live deliveries.
                self.terminal_receipt_max = max(
                    8,
                    min(TERMINAL_RECEIPT_MAX, max(1, max_bytes // page_size) // 4),
                )
                derived_completion_max = max(
                    8,
                    min(TERMINAL_COMPLETION_MAX, max(1, max_bytes // page_size) // 4),
                )
                self.terminal_completion_max = (
                    derived_completion_max
                    if terminal_completion_max is None
                    else max(0, int(terminal_completion_max))
                )
                page_limit = max(page_count, max_bytes // page_size)
                self.connection.execute(f"PRAGMA max_page_count={page_limit}")
                # A replacement is the sole writer. A lease left behind by SIGKILL
                # cannot still have an owner, so reclaim it immediately on open.
                self.connection.execute(
                    "UPDATE completion_events SET lease_owner=NULL, lease_until=NULL "
                    "WHERE delivered=0"
                )
                self.connection.execute("BEGIN IMMEDIATE")
                try:
                    self._compact_terminal_completions(self.connection)
                    self.connection.commit()
                except BaseException:
                    if self.connection.in_transaction:
                        self.connection.rollback()
                    raise
        except BaseException:
            self.connection.close()
            raise

    def _require_exclusive_wal(self, journal: tuple[Any, ...] | None) -> None:
        """Force the exclusive lock, then refuse unless WAL and that lock stuck."""
        try:
            self.connection.execute("BEGIN IMMEDIATE")
            self.connection.commit()
        except sqlite3.OperationalError as error:
            _refuse_if_held(error, self.path)
            raise
        locking = self.connection.execute("PRAGMA locking_mode").fetchone()
        seen = self.connection.execute("PRAGMA journal_mode").fetchone()
        if journal == ("wal",) and seen == ("wal",) and locking == ("exclusive",):
            return
        raise RuntimeError(
            f"mail state {self.path} did not hold exclusive WAL "
            f"(journal_mode={None if seen is None else seen[0]}, "
            f"locking_mode={None if locking is None else locking[0]}); refusing to start"
        )

    def _migrate(self, version: int) -> None:
        if version == 0:
            self.connection.executescript(
                """
                BEGIN IMMEDIATE;
                CREATE TABLE metadata (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE deliveries (
                    message_id TEXT PRIMARY KEY,
                    conversation_id TEXT NOT NULL,
                    reply_ref TEXT NOT NULL,
                    summary_json TEXT NOT NULL,
                    turn_json TEXT,
                    state TEXT NOT NULL,
                    body_attempts INTEGER NOT NULL DEFAULT 0,
                    retry_at REAL NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE INDEX deliveries_pending
                    ON deliveries(state, retry_at, created_at);
                CREATE TABLE reply_state (
                    conversation_id TEXT NOT NULL,
                    reply_ref TEXT NOT NULL,
                    text TEXT,
                    active INTEGER NOT NULL DEFAULT 1,
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (conversation_id, reply_ref)
                );
                CREATE INDEX reply_state_live
                    ON reply_state(conversation_id, active);
                CREATE TABLE completion_events (
                    event_id TEXT PRIMARY KEY,
                    conversation_id TEXT NOT NULL,
                    reply_ref TEXT,
                    delivered INTEGER NOT NULL DEFAULT 0,
                    lease_owner TEXT,
                    lease_until REAL,
                    updated_at REAL NOT NULL
                );
                PRAGMA user_version=1;
                COMMIT;
                """
            )

        if version < 2:
            self.connection.executescript(
                """
                BEGIN IMMEDIATE;
                ALTER TABLE completion_events ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0;
                PRAGMA user_version=2;
                COMMIT;
                """
            )

        if version < 3:
            # ADR-0177: one random single-use reference per approval card this
            # adapter rendered. It links a reply to its approval; it proves
            # nothing about who sent the reply, which the platform decides from
            # the verified sender (ADR-0177 amendment). ``requester`` and ``approvers``
            # (a JSON list) word the emails; ``answer_message_id`` and
            # ``answer_participants`` (a JSON list) say where the outcome goes;
            # ``follow_ups_sent`` counts the follow-up sends already made, so a
            # retried settlement never sends one twice (ADR-0177 amendment A5).
            self.connection.executescript(
                """
                BEGIN IMMEDIATE;
                CREATE TABLE approval_refs (
                    reference TEXT PRIMARY KEY,
                    approval_id TEXT NOT NULL UNIQUE,
                    conversation_id TEXT NOT NULL,
                    reply_ref TEXT NOT NULL,
                    state TEXT NOT NULL,
                    requester TEXT NOT NULL DEFAULT '',
                    approvers TEXT NOT NULL DEFAULT '[]',
                    answer_message_id TEXT,
                    answer_participants TEXT,
                    follow_ups_sent INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE INDEX approval_refs_conversation
                    ON approval_refs(conversation_id, state);
                PRAGMA user_version=3;
                COMMIT;
                """
            )

        if version < 4:
            self._migrate_to_provider_interface(version)

    def _migrate_to_provider_interface(self, version: int) -> None:
        """Schema 4: the mail provider interface (ADR 0228, sketch step 4).

        A file written before this schema came from AgentMail, so it records
        ``agentmail`` as its provider; a new file records its provider on first
        boot instead. Every row still ``body_pending`` or ``ingress_pending`` is
        settled ``rejected`` and the reply slot a stored turn opened is closed,
        which is what the first retry pass already did to those rows. Every
        ``summary_json`` becomes the id-only receipt, so no row keeps AgentMail's
        raw listing and no provider ever reads another service's shape.
        Completion events gain the time a send was last attempted, which a
        provider with a visibility bound needs on a retry.
        """
        now = time.time()
        connection = self.connection
        connection.execute("BEGIN IMMEDIATE")
        try:
            connection.execute(
                "ALTER TABLE completion_events ADD COLUMN send_attempted_at REAL"
            )
            if version > 0:
                connection.execute(
                    "INSERT INTO metadata(key, value) VALUES('provider', ?) "
                    "ON CONFLICT(key) DO NOTHING",
                    (LEGACY_PROVIDER,),
                )
            for conversation_id, reply_ref in connection.execute(
                "SELECT conversation_id, reply_ref FROM deliveries "
                "WHERE state='ingress_pending' AND turn_json IS NOT NULL"
            ).fetchall():
                connection.execute(
                    "UPDATE reply_state SET text=NULL, active=0, updated_at=? "
                    "WHERE conversation_id=? AND reply_ref=?",
                    (now, conversation_id, reply_ref),
                )
            connection.execute(
                "UPDATE deliveries SET state='rejected', turn_json=NULL, updated_at=? "
                "WHERE state IN ('body_pending', 'ingress_pending')",
                (now,),
            )
            for (message_id,) in connection.execute(
                "SELECT message_id FROM deliveries"
            ).fetchall():
                connection.execute(
                    "UPDATE deliveries SET summary_json=? WHERE message_id=?",
                    (_receipt_json(message_id), message_id),
                )
            connection.execute("PRAGMA user_version=4")
            connection.commit()
        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise

    def bind_provider(self, name: str) -> None:
        """Record this file's provider on first boot; refuse a different one later.

        Ids from two mail services must never mix in one state file. A new
        volume is a first boot.

        Raises:
            RuntimeError: the file belongs to another provider.
        """
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT value FROM metadata WHERE key='provider'"
            ).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO metadata(key, value) VALUES('provider', ?)", (name,)
                )
                return
        if row[0] != name:
            raise RuntimeError(
                f"mail state {self.path} belongs to mail provider {row[0]!r}, and "
                f"CURIE_MAIL_PROVIDER is {name!r}; ids from two mail services must not "
                "share one state file, so start this provider on a new volume"
            )

    def provider(self) -> str | None:
        """The provider this file is bound to, or None before first boot."""
        with self.lock:
            row = self.connection.execute(
                "SELECT value FROM metadata WHERE key='provider'"
            ).fetchone()
        return None if row is None else str(row[0])

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Begin one serialized write and roll it back on every failure."""
        with self.lock:
            self.connection.execute("BEGIN IMMEDIATE")
            try:
                yield self.connection
                self.connection.commit()
            except BaseException:
                if self.connection.in_transaction:
                    self.connection.rollback()
                raise

    def close(self) -> None:
        with self.lock:
            self.connection.close()

    def healthy(self) -> bool:
        with self.lock:
            try:
                return bool(self.connection.execute("SELECT 1").fetchone() == (1,))
            except sqlite3.Error:
                return False

    def is_primed(self) -> bool:
        with self.lock:
            row = self.connection.execute(
                "SELECT value FROM metadata WHERE key='initial_prime_complete'"
            ).fetchone()
            return bool(row == ("1",))

    def finish_prime(self) -> None:
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO metadata(key, value) VALUES('initial_prime_complete', '1') "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
            )

    def admit(self, message: Mapping[str, Any]) -> DeliveryAdmission:
        """Persist a listing claim, refusing before eviction when at capacity.

        Only the ids are kept: the stored summary is the id-only receipt, so a
        pending row never holds a provider's listing (ADR 0228). ``message``
        carries ``message_id`` and, optionally, ``thread_id``.
        """
        message_id = str(message["message_id"])
        conversation_id = str(message.get("thread_id") or message_id)
        now = time.time()
        try:
            with self.transaction() as connection:
                if connection.execute(
                    "SELECT 1 FROM deliveries WHERE message_id=?", (message_id,)
                ).fetchone():
                    return "known"
                self._compact_terminal_receipts(connection)
                self._compact_terminal_completions(connection)
                pending = int(
                    connection.execute(
                        "SELECT count(*) FROM deliveries "
                        "WHERE state IN ('body_pending', 'ingress_pending')"
                    ).fetchone()[0]
                )
                if pending >= self.max_pending or self._at_size_limit(connection):
                    return "full"
                connection.execute(
                    "INSERT INTO deliveries("
                    "message_id, conversation_id, reply_ref, summary_json, state, "
                    "created_at, updated_at"
                    ") VALUES(?, ?, ?, ?, 'body_pending', ?, ?)",
                    (
                        message_id,
                        conversation_id,
                        message_id,
                        _receipt_json(message_id),
                        now,
                        now,
                    ),
                )
                return "admitted"
        except sqlite3.Error as error:
            if _is_admission_backpressure(error):
                return "full"
            raise

    def record_terminal(self, message_id: str, state: str) -> DeliveryAdmission:
        """Record an id-only terminal receipt without retaining listing PII."""
        if state not in _TERMINAL_STATES:
            raise ValueError(f"{state!r} is not a terminal delivery state")
        now = time.time()
        try:
            with self.transaction() as connection:
                if connection.execute(
                    "SELECT 1 FROM deliveries WHERE message_id=?", (message_id,)
                ).fetchone():
                    return "known"
                self._compact_terminal_receipts(
                    connection,
                    incoming=1 if state in _COMPACTABLE_TERMINAL_STATES else 0,
                )
                connection.execute(
                    "INSERT INTO deliveries("
                    "message_id, conversation_id, reply_ref, summary_json, state, "
                    "created_at, updated_at"
                    ") VALUES(?, ?, ?, ?, ?, ?, ?)",
                    (
                        message_id,
                        message_id,
                        message_id,
                        _receipt_json(message_id),
                        state,
                        now,
                        now,
                    ),
                )
                return "admitted"
        except sqlite3.Error as error:
            if _is_admission_backpressure(error):
                return "full"
            raise

    def _compact_terminal_receipts(
        self, connection: sqlite3.Connection, *, incoming: int = 0
    ) -> None:
        count = int(
            connection.execute(
                f"SELECT count(*) FROM deliveries WHERE state IN ({_COMPACTABLE_PLACEHOLDERS})",
                _COMPACTABLE_TERMINAL_STATES,
            ).fetchone()[0]
        )
        excess = count + incoming - self.terminal_receipt_max
        if excess <= 0:
            return
        connection.execute(
            "DELETE FROM deliveries WHERE message_id IN ("
            f"SELECT message_id FROM deliveries WHERE state IN ({_COMPACTABLE_PLACEHOLDERS}) "
            "ORDER BY updated_at, message_id LIMIT ?)",
            (*_COMPACTABLE_TERMINAL_STATES, excess),
        )

    def _compact_terminal_completions(
        self, connection: sqlite3.Connection, *, incoming: int = 0
    ) -> int:
        """Evict oldest delivered or deleted completion rows; never unresolved or leased."""
        count = int(
            connection.execute(
                f"SELECT count(*) FROM completion_events WHERE {_TERMINAL_COMPLETION_SQL}"
            ).fetchone()[0]
        )
        excess = count + incoming - self.terminal_completion_max
        if excess <= 0:
            return 0
        cursor = connection.execute(
            "DELETE FROM completion_events WHERE event_id IN ("
            f"SELECT event_id FROM completion_events WHERE {_TERMINAL_COMPLETION_SQL} "
            "ORDER BY updated_at, event_id LIMIT ?)",
            (excess,),
        )
        return max(0, int(cursor.rowcount))

    def _at_size_limit(self, connection: sqlite3.Connection) -> bool:
        page_size = int(connection.execute("PRAGMA page_size").fetchone()[0])
        page_count = int(connection.execute("PRAGMA page_count").fetchone()[0])
        free_pages = int(connection.execute("PRAGMA freelist_count").fetchone()[0])
        return page_size * (page_count - free_pages) >= self.max_bytes

    def settle_without_turn(self, message_id: str, state: str) -> None:
        with self.transaction() as connection:
            connection.execute(
                "DELETE FROM metadata WHERE key IN ("
                "SELECT 'attachment:' || json_extract(file.value, '$.id') "
                "FROM deliveries, json_each(deliveries.turn_json, '$.attachments') AS file "
                "WHERE deliveries.message_id=?)",
                (message_id,),
            )
            connection.execute(
                "UPDATE deliveries SET state=?, summary_json=?, turn_json=NULL, updated_at=? "
                "WHERE message_id=?",
                (state, _receipt_json(message_id), time.time(), message_id),
            )
            self._compact_terminal_receipts(connection)

    def body_failed(self, message_id: str, *, abandon_after: int) -> bool:
        """Spend one attempt, then park persistent failures without burning them."""
        with self.transaction() as connection:
            connection.execute(
                "UPDATE deliveries SET body_attempts=body_attempts+1, updated_at=? "
                "WHERE message_id=?",
                (time.time(), message_id),
            )
            attempts = int(
                connection.execute(
                    "SELECT body_attempts FROM deliveries WHERE message_id=?", (message_id,)
                ).fetchone()[0]
            )
            if attempts >= abandon_after:
                connection.execute(
                    "UPDATE deliveries SET retry_at=?, updated_at=? WHERE message_id=?",
                    (
                        time.time() + BODY_FAILURE_BACKOFF_SECONDS,
                        time.time(),
                        message_id,
                    ),
                )
                return True
            return False

    def attachment_source(
        self, handle: str, inbox: str, binding: str,
    ) -> tuple[str, str] | None:
        with self.lock:
            row = self.connection.execute(
                "SELECT d.message_id, json_extract(m.value, '$.file_id') "
                "FROM metadata m JOIN deliveries d "
                "ON d.message_id=json_extract(m.value, '$.message_id') "
                "WHERE m.key=? AND json_extract(m.value, '$.inbox')=? "
                "AND json_extract(m.value, '$.binding')=? "
                "AND d.state IN ('ingress_pending', 'accepted')",
                (f"attachment:{handle}", inbox, binding),
            ).fetchone()
        return (row[0], row[1]) if row else None

    def store_turn(
        self, message_id: str, turn: dict[str, Any], *,
        attachment_ids: Mapping[str, str] | None = None, binding: str = "",
    ) -> None:
        now = time.time()
        conversation_id = str(turn["conversation_id"])
        reply_ref = str(turn["reply_ref"])
        with self.transaction() as connection:
            if attachment_ids:
                connection.executemany(
                    "INSERT INTO metadata(key, value) VALUES(?, ?)",
                    [
                        (
                            f"attachment:{handle}",
                            json.dumps({
                                "message_id": message_id, "file_id": file_id,
                                "inbox": turn["address"], "binding": binding,
                            }),
                        )
                        for handle, file_id in attachment_ids.items()
                    ],
                )
            connection.execute(
                "UPDATE deliveries SET turn_json=?, state='ingress_pending', updated_at=? "
                "WHERE message_id=?",
                (json.dumps(turn, separators=(",", ":"), sort_keys=True), now, message_id),
            )
            connection.execute(
                "INSERT INTO reply_state(conversation_id, reply_ref, text, active, updated_at) "
                "VALUES(?, ?, NULL, 1, ?) "
                "ON CONFLICT(conversation_id, reply_ref) DO UPDATE SET "
                "active=1, updated_at=excluded.updated_at",
                (conversation_id, reply_ref, now),
            )

    def pending(self) -> list[dict[str, Any]]:
        with self.lock:
            rows = self.connection.execute(
                "SELECT message_id, summary_json, turn_json, state, conversation_id "
                "FROM deliveries "
                "WHERE state IN ('body_pending', 'ingress_pending') AND retry_at<=? "
                "ORDER BY created_at",
                (time.time(),),
            ).fetchall()
        return [
            {
                "message_id": row[0],
                "summary": json.loads(row[1]),
                "turn": json.loads(row[2]) if row[2] else None,
                "state": row[3],
                "conversation_id": row[4],
            }
            for row in rows
        ]

    def defer_ingress(self, message_id: str, delay: float) -> None:
        with self.transaction() as connection:
            connection.execute(
                "UPDATE deliveries SET retry_at=?, updated_at=? WHERE message_id=?",
                (time.time() + max(0.0, delay), time.time(), message_id),
            )

    def accept_ingress(self, message_id: str) -> None:
        with self.transaction() as connection:
            connection.execute(
                "UPDATE deliveries SET state='accepted', retry_at=0, updated_at=? "
                "WHERE message_id=?",
                (time.time(), message_id),
            )
            self._compact_terminal_receipts(connection)

    def known_message_ids(self) -> list[str]:
        with self.lock:
            return [row[0] for row in self.connection.execute("SELECT message_id FROM deliveries")]

    def delivery(self, message_id: str) -> dict[str, Any] | None:
        with self.lock:
            row = self.connection.execute(
                "SELECT state, turn_json FROM deliveries WHERE message_id=?", (message_id,)
            ).fetchone()
        if row is None:
            return None
        return {"state": row[0], "turn": json.loads(row[1]) if row[1] else None}

    def record_text(
        self,
        conversation_id: str,
        reply_ref: str,
        text: str,
        *,
        append: bool,
        max_bytes: int,
    ) -> Literal["ok", "missing", "too_large"]:
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT text FROM reply_state WHERE conversation_id=? AND reply_ref=? AND active=1",
                (conversation_id, reply_ref),
            ).fetchone()
            if row is None:
                return "missing"
            existing = row[0]
            combined = f"{existing}\n\n{text}" if append and existing else text
            if len(combined.encode("utf-8")) > max_bytes:
                return "too_large"
            connection.execute(
                "UPDATE reply_state SET text=?, updated_at=? "
                "WHERE conversation_id=? AND reply_ref=?",
                (combined, time.time(), conversation_id, reply_ref),
            )
            return "ok"

    def live_reply_refs(self, conversation_id: str) -> list[str]:
        with self.lock:
            return [
                row[0]
                for row in self.connection.execute(
                    "SELECT reply_ref FROM reply_state "
                    "WHERE conversation_id=? AND active=1 ORDER BY updated_at",
                    (conversation_id,),
                )
            ]

    def reply_text(self, conversation_id: str, reply_ref: str) -> tuple[bool, str | None]:
        with self.lock:
            row = self.connection.execute(
                "SELECT text FROM reply_state WHERE conversation_id=? AND reply_ref=?",
                (conversation_id, reply_ref),
            ).fetchone()
            return (False, None) if row is None else (True, row[0])

    def finish_reply(self, conversation_id: str, reply_ref: str) -> None:
        with self.transaction() as connection:
            connection.execute(
                "UPDATE reply_state SET text=NULL, active=0, updated_at=? "
                "WHERE conversation_id=? AND reply_ref=?",
                (time.time(), conversation_id, reply_ref),
            )

    def claim_event(
        self, event_id: str, conversation_id: str, reply_ref: str | None, owner: str
    ) -> EventClaim:
        now = time.time()
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT delivered, lease_owner, lease_until, deleted FROM completion_events "
                "WHERE event_id=?",
                (event_id,),
            ).fetchone()
            if row and int(row[3]) == 1:
                return "deleted"
            if row and int(row[0]) == 1:
                return "done"
            if row and row[1] and float(row[2] or 0) > now:
                return "busy"
            connection.execute(
                "INSERT INTO completion_events("
                "event_id, conversation_id, reply_ref, delivered, lease_owner, "
                "lease_until, updated_at"
                ") VALUES(?, ?, ?, 0, ?, ?, ?) "
                "ON CONFLICT(event_id) DO UPDATE SET "
                "conversation_id=excluded.conversation_id, reply_ref=excluded.reply_ref, "
                "lease_owner=excluded.lease_owner, lease_until=excluded.lease_until, "
                "updated_at=excluded.updated_at",
                (event_id, conversation_id, reply_ref, owner, now + LEASE_SECONDS, now),
            )
            return "claimed"

    def release_event(self, event_id: str, owner: str) -> None:
        with self.transaction() as connection:
            connection.execute(
                "UPDATE completion_events SET lease_owner=NULL, lease_until=NULL, updated_at=? "
                "WHERE event_id=? AND lease_owner=? AND delivered=0",
                (time.time(), event_id, owner),
            )

    def delete_event(self, event_id: str, conversation_id: str, reply_ref: str) -> None:
        """Keep a durable refusal without claiming the provider accepted a send."""
        with self.transaction() as connection:
            connection.execute(
                "UPDATE completion_events SET deleted=1, lease_owner=NULL, lease_until=NULL, "
                "updated_at=? WHERE event_id=?",
                (time.time(), event_id),
            )
            connection.execute(
                "UPDATE reply_state SET text=NULL, active=0, updated_at=? "
                "WHERE conversation_id=? AND reply_ref=?",
                (time.time(), conversation_id, reply_ref),
            )
            self._compact_terminal_completions(connection)

    def record_send_attempt(self, event_id: str) -> None:
        """Durably note that a send for this event is about to be attempted.

        Written before ``send_reply`` for a provider whose sent copy becomes
        visible only within a bound, so a retry can tell "not visible yet" from
        "never landed" (ADR 0228 decision 2).
        """
        with self.transaction() as connection:
            connection.execute(
                "UPDATE completion_events SET send_attempted_at=?, updated_at=? "
                "WHERE event_id=?",
                (time.time(), time.time(), event_id),
            )

    def send_attempted_at(self, event_id: str) -> float | None:
        """When a send for this event was last attempted, or None."""
        with self.lock:
            row = self.connection.execute(
                "SELECT send_attempted_at FROM completion_events WHERE event_id=?",
                (event_id,),
            ).fetchone()
        return None if row is None or row[0] is None else float(row[0])

    def finish_event(self, event_id: str) -> None:
        with self.transaction() as connection:
            connection.execute(
                "UPDATE completion_events SET delivered=1, lease_owner=NULL, lease_until=NULL, "
                "updated_at=? WHERE event_id=?",
                (time.time(), event_id),
            )
            self._compact_terminal_completions(connection)


    # -- approval references (ADR-0177) --------------------------------------

    def issue_approval_ref(
        self,
        approval_id: str,
        conversation_id: str,
        reply_ref: str,
        reference: str,
        *,
        requester: str = "",
        approvers: Sequence[str] = (),
    ) -> str:
        """Keep ``reference`` for this approval, or return the one already kept.

        Idempotent on the approval id, so a redelivered card post renders the
        same reference rather than minting a second one for one approval.

        Args:
            approval_id: the platform's approval id.
            conversation_id: the thread the card was rendered in.
            reply_ref: the asking message, whose reply carries the card.
            reference: the fresh reference to keep if none is kept yet.
            requester: the bare address of the person who asked.
            approvers: the route's listed approver addresses, for wording only.

        Returns:
            The reference kept for this approval.
        """
        now = time.time()
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT reference FROM approval_refs WHERE approval_id=?", (approval_id,)
            ).fetchone()
            if row is not None:
                return str(row[0])
            connection.execute(
                "INSERT INTO approval_refs(reference, approval_id, conversation_id, "
                "reply_ref, state, requester, approvers, created_at, updated_at) "
                "VALUES(?, ?, ?, ?, 'live', ?, ?, ?, ?)",
                (
                    reference,
                    approval_id,
                    conversation_id,
                    reply_ref,
                    requester,
                    json.dumps(list(approvers)),
                    now,
                    now,
                ),
            )
            return reference

    _REF_COLUMNS = (
        "reference, approval_id, conversation_id, reply_ref, state, requester, approvers, "
        "answer_message_id, answer_participants, follow_ups_sent"
    )

    @staticmethod
    def _ref_row(row: Sequence[Any]) -> dict[str, Any]:
        """One ``approval_refs`` row, in ``_REF_COLUMNS`` order, as a dict."""
        return {
            "reference": row[0],
            "approval_id": row[1],
            "conversation_id": row[2],
            "reply_ref": row[3],
            "state": row[4],
            "requester": row[5],
            "approvers": list(json.loads(row[6] or "[]")),
            "answer_message_id": row[7],
            "answer_participants": list(json.loads(row[8] or "[]")),
            "follow_ups_sent": int(row[9]),
        }

    def approval_refs_in(self, conversation_id: str) -> list[dict[str, Any]]:
        """Every reference this adapter issued in one conversation, any state."""
        with self.lock:
            rows = self.connection.execute(
                f"SELECT {self._REF_COLUMNS} "
                "FROM approval_refs WHERE conversation_id=? ORDER BY created_at",
                (conversation_id,),
            ).fetchall()
        return [self._ref_row(row) for row in rows]

    def approval_ref_for(self, approval_id: str) -> dict[str, Any] | None:
        with self.lock:
            row = self.connection.execute(
                f"SELECT {self._REF_COLUMNS} FROM approval_refs WHERE approval_id=?",
                (approval_id,),
            ).fetchone()
        return None if row is None else self._ref_row(row)

    def live_approval_on(self, conversation_id: str, reply_ref: str) -> bool:
        """Whether this reply carries a card whose approval is still open.

        That reply is the request email, which goes to everyone on the asking
        message so listed approvers copied there see it (ADR-0177 amendment A5).
        """
        with self.lock:
            row = self.connection.execute(
                "SELECT 1 FROM approval_refs "
                "WHERE conversation_id=? AND reply_ref=? AND state='live' LIMIT 1",
                (conversation_id, reply_ref),
            ).fetchone()
        return row is not None

    def record_approval_answer(
        self, reference: str, message_id: str, participants: Sequence[str]
    ) -> None:
        """Remember the message that carried the winning answer, once.

        The outcome is sent to everyone on that message. The first one recorded
        stands: resolve is resolve-once, so a later message cannot have won.
        """
        with self.transaction() as connection:
            connection.execute(
                "UPDATE approval_refs SET answer_message_id=?, answer_participants=?, "
                "updated_at=? WHERE reference=? AND answer_message_id IS NULL",
                (message_id, json.dumps(list(participants)), time.time(), reference),
            )

    def record_follow_ups_sent(self, reference: str, count: int) -> None:
        """Count the follow-up sends made so far for a settlement in progress."""
        with self.transaction() as connection:
            connection.execute(
                "UPDATE approval_refs SET follow_ups_sent=?, updated_at=? WHERE reference=?",
                (count, time.time(), reference),
            )

    def set_approval_ref_state(self, reference: str, state: ApprovalRefState) -> None:
        """Move a reference forward; a spent reference never comes back."""
        with self.transaction() as connection:
            connection.execute(
                "UPDATE approval_refs SET state=?, updated_at=? "
                "WHERE reference=? AND state!='spent'",
                (state, time.time(), reference),
            )
            count = int(
                connection.execute(
                    "SELECT count(*) FROM approval_refs WHERE state!='live'"
                ).fetchone()[0]
            )
            excess = count - SETTLED_APPROVAL_REF_MAX
            if excess > 0:
                connection.execute(
                    "DELETE FROM approval_refs WHERE reference IN ("
                    "SELECT reference FROM approval_refs WHERE state!='live' "
                    "ORDER BY updated_at, reference LIMIT ?)",
                    (excess,),
                )

    def claim_approval_settlement(self, reference: str) -> bool:
        """Take the one right to send a card's follow-up, or report it is taken.

        A timed lease, like a completion claim: a delivery that died holding it
        is reclaimable after ``LEASE_SECONDS``, and a spent reference is never
        claimed again. Concurrent settle deliveries therefore send once.
        """
        now = time.time()
        with self.transaction() as connection:
            cursor = connection.execute(
                "UPDATE approval_refs SET state='settling', updated_at=? "
                "WHERE reference=? AND (state IN ('live', 'answered') "
                "OR (state='settling' AND updated_at<?))",
                (now, reference, now - LEASE_SECONDS),
            )
            return int(cursor.rowcount) == 1

    def release_approval_settlement(self, reference: str) -> None:
        """Give the claim back after a failed send, so a retry can take it."""
        with self.transaction() as connection:
            connection.execute(
                "UPDATE approval_refs SET state='answered', updated_at=? "
                "WHERE reference=? AND state='settling'",
                (time.time(), reference),
            )

    def reopen_reply(self, conversation_id: str, reply_ref: str) -> None:
        """Make the asking message's reply owner live again for the resumed turn.

        The paused turn's completion finished that owner when it sent the
        request email; the resume streams its answer onto the same ref, so the
        owner must accept text again, empty, before the resume arrives.
        """
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO reply_state(conversation_id, reply_ref, text, active, updated_at) "
                "VALUES(?, ?, NULL, 1, ?) "
                "ON CONFLICT(conversation_id, reply_ref) DO UPDATE SET "
                "text=CASE WHEN reply_state.active=1 THEN reply_state.text ELSE NULL END, "
                "active=1, updated_at=excluded.updated_at",
                (conversation_id, reply_ref, time.time()),
            )


def _receipt_json(message_id: str) -> str:
    return json.dumps({"message_id": message_id}, separators=(",", ":"), sort_keys=True)


def _is_admission_backpressure(error: sqlite3.Error) -> bool:
    code = getattr(error, "sqlite_errorcode", None)
    return code is not None and code & 0xFF in _ADMISSION_BACKPRESSURE_CODES
