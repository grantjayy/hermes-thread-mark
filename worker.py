"""Keeps each chat's title, pin and Discord thread name equal to the chat's real state.

One daemon thread per profile, only in the gateway process that serves the profile. Each pass reads the
state Hermes already holds (turns, open prompts, replies, watches, read marks) and corrects what differs,
so a restart, a rename or a missed change heals on the next pass.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from contextlib import closing
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, NamedTuple

from .judge import ask_jev, marked_status, needs_jev, verdict
from .records import Record, Records, Written
from .titles import NEEDS_YOU, STOPPED, TO_READ, WAITING, compose_title

logger = logging.getLogger(__name__)

TICK_SECONDS = 2.0
# Time alone changes some states (a pin that expires), so an unchanged store is still read this often.
IDLE_PASS_SECONDS = 30.0
READ_PIN_SECONDS = 86400
# A question nobody answered for this long is history, not something that needs the person now.
OLD_SECONDS = 90 * 86400
RETRY_SECONDS = 60.0
RETRY_MAX_SECONDS = 3600.0
# Discord allows about two name changes per thread every ten minutes.
THREAD_RETRY_SECONDS = 600.0
TITLE_LIMIT = 100
THREAD_NAME_LIMIT = 100
_CHATS = ("local", "gui", "cli", "tui", "discord", "telegram")
_NOT_A_PERSONS = ("cron", "kanban", "subagent", "oneshot", "tool", "webhook", "bot_room", "a2a")
_OUTSIDE_WATCHES = frozenset({"slack", "gmail_thread", "gmail_query", "sms"})
_ELIGIBLE = (
    f"archived = 0 AND hidden = 0 AND source IN ({','.join(repr(s) for s in _CHATS)})"
    f" AND COALESCE(created_source, '') NOT IN ({','.join(repr(s) for s in _NOT_A_PERSONS)})"
    " AND COALESCE(end_reason, '') != 'compression' AND COALESCE(title, '') != 'Bot Chat'")


class Served(NamedTuple):
    """The running gateway, this profile's session authority and its store."""

    runner: Any
    authority: Any
    store: Any


class Reply(NamedTuple):
    text: str
    at: float


@dataclass(frozen=True)
class Chat:
    id: str
    source: str
    title: str
    pinned: bool
    read_at: float
    parent: str
    session_key: str


class Worker:
    def __init__(self, *, home: Path, root: Path, records: Records, enabled: Callable[[], bool],
                 jev_key: Callable[[], str], redact: Callable[[str], str],
                 telegram_groups: Callable[[], frozenset[str]],
                 ask: Callable[[str, str], dict[str, float]] = ask_jev, clock: Callable[[], float] = time.time) -> None:
        self.home, self.root, self.records = home, root, records
        self.enabled, self.jev_key, self.redact, self.telegram_groups = enabled, jev_key, redact, telegram_groups
        self.ask, self.clock = ask, clock
        self.stop = threading.Event()
        self._renames: dict[str, tuple[str, Future[bool]]] = {}
        # chat id -> (title Discord refused, failures in a row, when to try again)
        self._refused: dict[str, tuple[str, int, float]] = {}

    # Loop

    def run(self) -> None:
        from hermes_constants import set_hermes_home_override

        set_hermes_home_override(self.home)  # this thread belongs to one profile
        db, seen, passed_at = None, None, 0.0
        while not self.stop.wait(TICK_SECONDS):
            try:
                served = self._served()
                if served is None:
                    continue
                db = db or self._read_only(self.home / "state.db")
                if not self.enabled():
                    self.restore(db, served)
                    seen = None
                    continue
                asked = self._asked(served.authority)
                now, current = self.clock(), (db.execute("PRAGMA data_version").fetchone()[0], asked)
                if current == seen and now - passed_at < IDLE_PASS_SECONDS and not self._renames:
                    continue
                seen, passed_at = current, now
                self.sweep(db, served, asked)
            except Exception:
                if not self.stop.is_set():
                    logger.exception("session status: pass failed")
        if db is not None:
            db.close()

    @staticmethod
    def _read_only(path: Path) -> sqlite3.Connection:
        db = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, check_same_thread=False)
        db.row_factory = sqlite3.Row
        return db

    def _served(self) -> Served | None:
        """Set while this process is the gateway that serves the profile."""
        run = sys.modules.get("gateway.run")
        runner = run._gateway_runner_ref() if run is not None else None
        if runner is None:
            return None
        from gateway.session_authorities import authority_for_home, serving_authorities
        from gateway.session_persistence import authority_persistence

        authority = authority_for_home(runner, self.home)
        if authority is None or not any(a is authority for a in serving_authorities(runner)):
            return None
        return Served(runner, authority, authority_persistence(authority))

    def _active(self) -> bool:
        return not self.stop.is_set() and self.enabled()

    def sweep(self, db: sqlite3.Connection, served: Served, asked: frozenset[str] | None = None) -> None:
        asked = self._asked(served.authority) if asked is None else asked
        outside = self._outside_watches()
        titled = [r["id"] for r in db.execute(f"SELECT id FROM sessions WHERE {_ELIGIBLE} AND title IS NOT NULL")]
        # An untitled chat has nothing to show a status on; it matters while it asks, or while our pin is on it.
        untitled = {served.store.lineage.tip(owner) for owner in asked} | {
            sid for sid, record in self.records.all().items() if record.pinned}
        for chat_id in dict.fromkeys([*titled, *sorted(untitled)]):
            if not self._active():
                return
            try:
                self._update(db, served, chat_id, asked, outside)
            except Exception:
                if self.stop.is_set():
                    return
                logger.exception("session status: chat %s failed", chat_id)

    # Reading

    @staticmethod
    def _asked(authority: Any) -> frozenset[str]:
        """The conversations whose turn is held by an open approval, question or other prompt."""
        from gateway.session_server_requests import open_requests

        return frozenset(
            owner for owner, live in list(authority.sessions.items())
            if live.controls.waiting_kinds() or open_requests(live.event_stream, owner))

    def _chat(self, db: sqlite3.Connection, chat_id: str) -> Chat | None:
        """The chat as it is now, or ``None`` once it is archived, hidden or not the person's own."""
        row = db.execute("SELECT id, source, title, pinned, last_read_at, parent_session_id, session_key, chat_id,"
                         f" chat_type FROM sessions WHERE id = ? AND {_ELIGIBLE}", (chat_id,)).fetchone()
        if row is None:
            return None
        # A Telegram group with other members is not the owner's chat.
        if row["source"] == "telegram" and row["chat_type"] != "dm" and row["chat_id"] not in self.telegram_groups():
            return None
        return Chat(id=row["id"], source=row["source"], title=row["title"] or "", pinned=bool(row["pinned"]),
                    read_at=row["last_read_at"] or 0.0, parent=row["parent_session_id"] or "",
                    session_key=row["session_key"] or "")

    def _outside_watches(self) -> set[str]:
        """Session ids and keys with a live hermes-watchers wait on a person outside."""
        found: set[str] = set()
        for path in (self.home / "plugin-data").glob("*hermes-watchers*/watches.sqlite3"):
            with closing(self._read_only(path)) as db:
                for row in db.execute("SELECT session_key, session_id, owner_session, condition FROM watches"
                                      " WHERE state = 'watching'"):
                    if json.loads(row["condition"]).get("kind") in _OUTSIDE_WATCHES:
                        found.update((row["session_key"], row["session_id"], row["owner_session"]))
        return found - {"", None}

    def _record(self, chat: Chat, lineage: tuple[str, ...]) -> Record:
        record = self.records.get(chat.id)
        if record is not None:
            return record
        parent = self.records.get(chat.parent) if chat.parent else None
        if parent is None:
            return Record(found_wait="wait" in Record().parts(chat.title)[0])
        if chat.parent in lineage:
            return parent  # the same chat under a new id after compression
        return Record(written=parent.written)  # a branch copied the title only

    @staticmethod
    def _last_reply(db: sqlite3.Connection, lineage: tuple[str, ...]) -> Reply | None:
        """The newest reply the person can see: not a hidden draft, an undone turn, a silent wake or the
        partial text of a stopped turn."""
        from gateway.response_filters import is_intentional_silence_response

        for session_id in reversed(lineage):
            before = sys.maxsize
            while (row := db.execute(
                    "SELECT id, content, timestamp FROM messages WHERE session_id = ? AND id < ? AND role = 'assistant'"
                    " AND (active = 1 OR compacted = 1) AND tool_calls IS NULL"
                    " AND COALESCE(display_kind, '') IN ('', 'failed_turn')"
                    " AND COALESCE(finish_reason, '') != 'interrupted' AND COALESCE(_compressed_summary, 0) = 0"
                    " AND TRIM(COALESCE(content, '')) != '' ORDER BY id DESC LIMIT 1",
                    (session_id, before)).fetchone()) is not None:
                if not is_intentional_silence_response(row["content"]):
                    return Reply(row["content"], row["timestamp"])
                before = row["id"]
        return None

    @staticmethod
    def _turn(db: sqlite3.Connection, store: Any, lineage: tuple[str, ...], reply: Reply | None) -> tuple[bool, bool]:
        """``(working on the person's message, their last turn stopped and nothing was said since)``."""
        owner = lineage[0]  # compression moves the transcript, never the queue
        # Only ``seq`` here: ``outcome`` is stored behind the message payload, which can be megabytes per row.
        theirs = db.execute(
            "SELECT seq FROM session_admissions WHERE target_session_id = ? AND principal_id NOT LIKE 'automation:%'"
            " AND principal_id != 'cron-owner' ORDER BY seq DESC", (owner,)).fetchall()
        for (seq,) in theirs:
            row = db.execute("SELECT request_id, status, outcome, transcript_mark FROM session_admissions"
                             " WHERE seq = ?", (seq,)).fetchone()
            if row is None or row["outcome"] == "cancelled":
                continue
            if row["status"] == "queued" and row["request_id"] in store.admissions.queue_hold(session_id=owner):
                continue  # Stop holds it: nothing runs until the person resumes
            if row["status"] in ("queued", "started"):
                return True, False
            if row["outcome"] in ("steered", "steering"):  # it joined a turn that was already running
                return db.execute("SELECT 1 FROM session_admissions WHERE target_session_id = ? AND status = 'started'"
                                  " AND seq < ?", (owner, seq)).fetchone() is not None, False
            if row["status"] != "unknown" and row["outcome"] not in ("interrupted", "failed"):
                return False, False
            said = [at[0] for sid in lineage if (at := db.execute(
                "SELECT timestamp FROM messages WHERE session_id = ? AND id <= ? ORDER BY id DESC LIMIT 1",
                (sid, row["transcript_mark"] or 0)).fetchone())]
            return False, reply is None or reply.at <= max(said, default=0.0)
        return False, False

    def _judge(self, chat: Chat, record: Record, reply: Reply) -> Record:
        """*record* with what the reply says. The database is not read while Jev is asked."""
        if reply.at != record.reply_at:
            record = replace(record, reply_at=reply.at, marked=marked_status(reply.text), answers=None, ask_after=0.0,
                             ask_failures=0, pin_refused=False)
            if not needs_jev(record.marked, reply.text):
                return record
        elif not record.ask_after or self.clock() < record.ask_after:
            return record
        try:
            answers = self.ask(self.redact(reply.text), self.jev_key())
        except Exception as exc:
            failures = record.ask_failures + 1
            delay = min(RETRY_SECONDS * 2 ** (failures - 1), RETRY_MAX_SECONDS)
            logger.warning("session status: Jev failed for %s (%s), again in %.0fs", chat.id, type(exc).__name__, delay)
            return replace(record, ask_after=self.clock() + delay, ask_failures=failures)
        return replace(record, answers=answers, ask_after=0.0, ask_failures=0)

    # Deciding

    def _update(self, db: sqlite3.Connection, served: Served, chat_id: str, asked: frozenset[str],
                outside: set[str]) -> None:
        chat = self._chat(db, chat_id)
        if chat is None:
            return
        lineage = tuple(served.store.lineage.lineage(chat_id)) or (chat_id,)
        before = self._record(chat, lineage)
        reply = self._last_reply(db, lineage) if chat.title else None
        record = self._judge(chat, before, reply) if reply else replace(before, reply_at=0.0, marked="", answers=None)
        # Asking Jev takes time: the chat can be archived, renamed or pinned meanwhile, and we can be switched off.
        chat = self._chat(db, chat_id)
        if chat is None or not self._active():
            return
        waits = lineage[0] in asked
        working, stopped = self._turn(db, served.store, lineage, reply)
        judged = verdict(record.marked, record.answers)
        status = (NEEDS_YOU if waits else WAITING if working else STOPPED if stopped else judged.status if reply else "")
        auto_wait = judged.outside or not outside.isdisjoint((*lineage, chat.session_key))
        # Only what this pass judged is saved; /mark and the writes below own the other fields.
        known = self.records.get(chat_id)
        if known is None:
            record = self.records.put(chat_id, replace(record, auto_wait=auto_wait))
        else:
            record = self.records.change(
                chat_id, auto_wait=auto_wait, pin_refused=record.pin_refused, reply_at=record.reply_at,
                marked=record.marked, answers=record.answers, ask_after=record.ask_after,
                ask_failures=record.ask_failures)
        # Telegram posts a line in the topic for each rename, so a topic keeps its last status during a turn.
        busy = working and not waits
        shown = record.written.status if busy and chat.source == "telegram" else status
        if chat.title:
            chat = self._title(served.store, chat, record, shown)
        age = self.clock() - record.reply_at
        self._pin(served.store, chat, record, waits or bool(chat.title) and (
            status == NEEDS_YOU and age < OLD_SECONDS
            or status == TO_READ and age < READ_PIN_SECONDS and chat.read_at <= record.reply_at))
        if chat.source == "discord" and chat.title and not busy:
            self._sync_thread(served.runner, chat.id, chat.session_key, chat.title)

    # Writing

    def _title(self, store: Any, chat: Chat, record: Record, status: str) -> Chat:
        marks, _, base = record.parts(chat.title)
        own = {m for m in marks if m != "wait"} | ({"wait"} if record.manual_wait else set())
        status = status if base else ""  # a title that is only marks belongs to an untitled chat
        wanted = compose_title(own | ({"wait"} if record.auto_wait else set()), status, base)
        if len(wanted) > TITLE_LIMIT:
            status, wanted = "", compose_title(own, "", base)
        if not wanted or wanted == chat.title or record.written[:2] == (chat.title, wanted):
            return chat
        title = self._write_title(store, chat, Written(wanted, wanted, status, base))
        if title:
            logger.info("session status: %s now %s", chat.id, status or "without a status")
        return replace(chat, title=title or chat.title)

    def _write_title(self, store: Any, chat: Chat, new: Written, *, closed_too: bool = False) -> str:
        """Replace exactly the title that was read and keep its provenance, in one transaction: a rename or an
        archive that lands in between wins, and an automatic title can still improve itself. Returns the title
        now on the chat, or ``""`` when nothing was written."""
        if len(new.title) > TITLE_LIMIT:
            return ""
        self.records.change(chat.id, trying=new)
        try:
            done = store.sessions._store.holder()._execute_write(lambda conn: conn.execute(
                "UPDATE sessions SET title = ? WHERE id = ? AND title = ? AND (? OR archived = 0 AND hidden = 0)",
                (new.title, chat.id, chat.title, closed_too)).rowcount)
        except sqlite3.IntegrityError:  # another chat has this exact title
            numbered = store.sessions.next_title_in_lineage(new.title)
            return "" if numbered == new.title else self._write_title(
                store, chat, new._replace(title=numbered), closed_too=closed_too)
        self.records.change(chat.id, trying=Written(), **({"written": new} if done else {}))
        return new.title if done else ""

    def _pin(self, store: Any, chat: Chat, record: Record, pin: bool) -> None:
        if record.pinned and not chat.pinned:  # the person unpinned it
            self.records.change(chat.id, pinned=False, pin_refused=True)
        elif pin and not chat.pinned and not record.pin_refused:
            if _flip_pin(store, chat.id, True):
                self.records.change(chat.id, pinned=True)
        elif not pin and record.pinned:
            _flip_pin(store, chat.id, False)
            self.records.change(chat.id, pinned=False)

    def _sync_thread(self, runner: Any, chat_id: str, session_key: str, title: str, *, leaving: str = "") -> None:
        """Give the Discord thread the chat's title. One rename per thread is in flight, the newest title next.
        With *leaving*, the thread is renamed only while it still has that name of ours."""
        flying = self._renames.get(chat_id)
        if flying is not None:
            name, future = flying
            if not future.done():
                return
            del self._renames[chat_id]
            if not future.cancelled() and future.exception() is None and future.result():
                self.records.change(chat_id, thread_name=name)
                self._refused.pop(chat_id, None)
            else:
                failures = self._refused.get(chat_id, ("", 0, 0.0))[1] + 1
                delay = min(THREAD_RETRY_SECONDS * 2 ** (failures - 1), RETRY_MAX_SECONDS)
                self._refused[chat_id] = (name, failures, self.clock() + delay)
        record = self.records.get(chat_id)
        if record is None or record.thread_name == title:
            return
        refused, _, after = self._refused.get(chat_id, ("", 0, 0.0))
        if refused == title and self.clock() < after:
            return
        entry_json = self._route(chat_id, session_key)
        loop = getattr(runner, "_gateway_loop", None)
        if entry_json is None or loop is None:
            return
        future = asyncio.run_coroutine_threadsafe(_rename_thread(runner, entry_json, title, leaving), loop)
        self._renames[chat_id] = (title, future)

    def _route(self, chat_id: str, session_key: str) -> dict[str, Any] | None:
        """The gateway's routing entry when it still sends that thread to this chat."""
        with closing(self._read_only(self.root / "state.db")) as db:
            row = db.execute("SELECT entry_json FROM gateway_routing WHERE session_key = ? ORDER BY updated_at DESC",
                             (session_key,)).fetchone()
        entry = json.loads(row["entry_json"]) if row else None
        return entry if entry and entry.get("session_id") == chat_id else None

    def restore(self, db: sqlite3.Connection, served: Served) -> None:
        """Switched off: take back exactly the emoji, pins and thread names this plugin added. A ⏱️ the person
        set with /mark stays known, so switching on again does not take it over."""
        for chat_id, record in self.records.all().items():
            if record == Record(manual_wait=True):
                continue
            row = db.execute("SELECT source, title, pinned, session_key FROM sessions WHERE id = ?",
                             (chat_id,)).fetchone()
            if row is None:
                self.records.drop(chat_id)
                continue
            title = row["title"] or ""
            if title and (record.written.title or record.trying.title):
                chat = Chat(chat_id, row["source"], title, bool(row["pinned"]), 0.0, "", "")
                marks, _, base = record.parts(title)
                keep = [m for m in marks if m != "wait" or record.manual_wait or record.found_wait]
                plain = compose_title(keep, "", base)
                if plain and plain != title:
                    title = self._write_title(served.store, chat, Written(plain, plain, "", base), closed_too=True)
                    if not title:
                        continue
                record = self.records.change(chat_id, written=Written(), trying=Written())
            if record.pinned:
                _flip_pin(served.store, chat_id, False)
                record = self.records.change(chat_id, pinned=False)
            if record.thread_name and title and record.thread_name != title:
                self._sync_thread(served.runner, chat_id, row["session_key"] or "", title, leaving=record.thread_name)
                if chat_id in self._renames or chat_id in self._refused:
                    continue  # forgotten once Discord has the plain name
            self._forget(chat_id, record)

    def _forget(self, chat_id: str, record: Record) -> None:
        if record.manual_wait:
            self.records.put(chat_id, Record(manual_wait=True))
        else:
            self.records.drop(chat_id)


def _flip_pin(store: Any, chat_id: str, pinned: bool) -> bool:
    """Change the pin of the whole compression lineage, only if it is not already so. A closed chat is never pinned."""
    from persistence.sqlite.conversation._store.sessions import _set_lineage_column_in_transaction

    holder = store.sessions._store.holder()

    def write(conn: sqlite3.Connection) -> bool:
        ready = conn.execute("SELECT 1 FROM sessions WHERE id = ? AND pinned = ? AND (pinned OR archived = 0 AND"
                             " hidden = 0)", (chat_id, int(not pinned))).fetchone()
        return ready is not None and bool(
            _set_lineage_column_in_transaction(holder, conn, "pinned", chat_id, int(pinned)))

    return holder._execute_write(write)


def _thread_name(title: str) -> str:
    from gateway.platforms.base import _prefix_within_utf16_limit, utf16_len

    if utf16_len(title) <= THREAD_NAME_LIMIT:
        return title
    return _prefix_within_utf16_limit(title, THREAD_NAME_LIMIT - 3).rstrip() + "..."


async def _rename_thread(runner: Any, entry_json: dict[str, Any], title: str, leaving: str) -> bool:
    """Rename through the bot that serves the thread. Not through ``adapter.rename_thread``, which cuts a name
    at 80 characters where Discord takes 100. The thread's name is part of the agent's cached prompt, so the
    adapter is told to keep showing the agent the name it already knows."""
    from gateway.session import SessionEntry

    source = runner._restored_source(SessionEntry.from_dict(entry_json))
    adapter = runner._delivery_adapter_for(source)
    client = getattr(adapter, "_client", None)
    if client is None:
        return False
    thread_id = str(source.thread_id)
    thread = client.get_channel(int(thread_id)) or await client.fetch_channel(int(thread_id))
    name = _thread_name(title)
    if leaving and (thread.archived or thread.name != _thread_name(leaving)):
        return True  # closed, or a person renamed it: leave it
    if thread.archived:  # renaming would bring a closed thread back
        return False
    if thread.name == name:
        return True
    renames = adapter._semantic_thread_renames
    with renames.attempt(thread_id, renames.display_name(thread_id, thread.name), name):
        await thread.edit(name=name, reason="Hermes chat title")
    return True
