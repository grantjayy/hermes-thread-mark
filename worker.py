"""Keeps each chat's title, pin and Discord thread name equal to the chat's real state.

One daemon thread per profile, only in the gateway process that serves the profile. Each pass reads the
state Hermes already stores (admissions, replies, watches, read marks) and corrects what differs, so a
restart, a rename or a missed event heals on the next pass.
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
from typing import Any

from .judge import ask_jev, marked_status, may_wait_outside, verdict
from .records import Record, Records
from .titles import NEEDS_YOU, STOPPED, TO_READ, WAITING, compose_title, split_title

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
_CHATS = ("local", "gui", "cli", "tui", "discord", "telegram")
_NOT_A_PERSONS = ("cron", "kanban", "subagent", "oneshot", "tool", "webhook", "bot_room", "a2a")
_OUTSIDE_WATCHES = frozenset({"slack", "gmail_thread", "gmail_query", "sms"})
_SILENT = frozenset({"[SILENT]", "SILENT", "NO_REPLY", "NO REPLY"})
_AUTOMATION = ("automation:", "cron-owner")


@dataclass(frozen=True)
class Chat:
    id: str
    source: str
    title: str
    pinned: bool
    read_at: float
    parent: str
    session_key: str
    chat_id: str
    chat_type: str


class Worker:
    def __init__(self, *, home: Path, root: Path, records: Records, enabled: Callable[[], bool],
                 jev_key: Callable[[], str], redact: Callable[[str], str],
                 telegram_groups: Callable[[], frozenset[str]],
                 ask: Callable[[str, str], dict[str, float]] = ask_jev, clock: Callable[[], float] = time.time) -> None:
        self.home, self.root, self.records = home, root, records
        self.enabled, self.jev_key, self.redact, self.telegram_groups = enabled, jev_key, redact, telegram_groups
        self.ask, self.clock = ask, clock
        self.prompts: dict[str, set[str]] = {}
        self._prompt_lock = threading.Lock()
        self._renames: dict[str, tuple[str, Future[bool]]] = {}
        # chat id -> (title Discord refused, failures in a row, when to try again)
        self._refused: dict[str, tuple[str, int, float]] = {}

    # Prompts (an approval or a question that blocks a running turn) exist only as events.

    def prompt_opened(self, session_id: str = "", prompt_id: str = "", **_: Any) -> None:
        with self._prompt_lock:
            self.prompts.setdefault(session_id, set()).add(prompt_id)

    def prompt_settled(self, session_id: str = "", prompt_id: str = "", **_: Any) -> None:
        with self._prompt_lock:
            open_prompts = self.prompts.get(session_id, set())
            open_prompts.discard(prompt_id)
            if not open_prompts:
                self.prompts.pop(session_id, None)

    # Loop

    def run(self, stop: threading.Event) -> None:
        from hermes_constants import set_hermes_home_override

        set_hermes_home_override(self.home)  # this thread belongs to one profile
        version, passed_at = None, 0.0
        with closing(self._read_only(self.home / "state.db")) as db:
            while not stop.wait(TICK_SECONDS):
                try:
                    served = self._served()
                    if served is None:
                        continue
                    if not self.enabled():
                        self.restore(db, served[1])
                        continue
                    now, current = self.clock(), db.execute("PRAGMA data_version").fetchone()[0]
                    if current == version and now - passed_at < IDLE_PASS_SECONDS and not self._renames:
                        continue
                    version, passed_at = current, now
                    self.sweep(db, *served)
                except Exception:
                    logger.exception("session status: pass failed")

    @staticmethod
    def _read_only(path: Path) -> sqlite3.Connection:
        db = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, check_same_thread=False)
        db.row_factory = sqlite3.Row
        return db

    def _served(self) -> tuple[Any, Any] | None:
        """``(runner, this profile's store)`` while this process is the gateway that serves the profile."""
        run = sys.modules.get("gateway.run")
        runner = run._gateway_runner_ref() if run is not None else None
        if runner is None:
            return None
        from gateway.session_authorities import authority_for_home, serving_authorities
        from gateway.session_persistence import authority_persistence

        authority = authority_for_home(runner, self.home)
        if authority is None or not any(a is authority for a in serving_authorities(runner)):
            return None
        return runner, authority_persistence(authority)

    def sweep(self, db: sqlite3.Connection, runner: Any, store: Any) -> None:
        outside = self._outside_watches()
        for chat in self._chats(db):
            try:
                self._update(db, runner, store, chat, chat.id in outside or chat.session_key in outside)
            except Exception:
                logger.exception("session status: chat %s failed", chat.id)

    # Reading

    def _chats(self, db: sqlite3.Connection) -> list[Chat]:
        marks = ",".join("?" * len(_CHATS)), ",".join("?" * len(_NOT_A_PERSONS))
        rows = db.execute(
            "SELECT id, source, title, pinned, last_read_at, parent_session_id, session_key, chat_id, chat_type"
            f" FROM sessions WHERE archived = 0 AND hidden = 0 AND title IS NOT NULL AND source IN ({marks[0]})"
            f" AND COALESCE(created_source, '') NOT IN ({marks[1]}) AND COALESCE(end_reason, '') != 'compression'"
            " AND title != 'Bot Chat'", (*_CHATS, *_NOT_A_PERSONS)).fetchall()
        groups = self.telegram_groups() if any(r["source"] == "telegram" for r in rows) else frozenset()
        return [
            Chat(id=r["id"], source=r["source"], title=r["title"], pinned=bool(r["pinned"]),
                 read_at=r["last_read_at"] or 0.0, parent=r["parent_session_id"] or "",
                 session_key=r["session_key"] or "", chat_id=r["chat_id"] or "", chat_type=r["chat_type"] or "")
            for r in rows
            # A Telegram group with other members is not the owner's chat.
            if r["source"] != "telegram" or r["chat_type"] == "dm" or r["chat_id"] in groups]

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

    def _record(self, db: sqlite3.Connection, chat: Chat) -> Record:
        record = self.records.get(chat.id)
        if record is not None:
            return record
        parent = self.records.get(chat.parent) if chat.parent else None
        if parent is None:
            return Record()
        ended = db.execute("SELECT end_reason FROM sessions WHERE id = ?", (chat.parent,)).fetchone()
        if ended and ended["end_reason"] == "compression":
            return replace(parent, reply_id=0)  # the same chat under a new id
        return Record(status=parent.status, previous=parent.previous)  # a branch copied the title only

    def _turn(self, db: sqlite3.Connection, chat_id: str) -> tuple[bool, int | None]:
        """``(working on the person's message, transcript mark of their stopped turn or None)``."""
        # Two steps: ``outcome`` is stored behind the message payload, which can be megabytes per row.
        theirs = db.execute(
            "SELECT seq FROM session_admissions WHERE target_session_id = ? AND principal_id NOT LIKE ?"
            " AND principal_id != ? ORDER BY seq DESC", (chat_id, _AUTOMATION[0] + "%", _AUTOMATION[1]))
        human = next((row for (seq,) in theirs if (row := db.execute(
            "SELECT seq, status, outcome, transcript_mark FROM session_admissions WHERE seq = ?",
            (seq,)).fetchone())["outcome"] != "cancelled"), None)
        if human is None:
            return False, None
        if human["status"] in ("queued", "started"):
            return True, None
        if human["outcome"] == "steered":  # it joined a turn that was already running
            running = db.execute("SELECT 1 FROM session_admissions WHERE target_session_id = ? AND status = 'started'"
                                 " AND seq < ?", (chat_id, human["seq"])).fetchone()
            return running is not None, None
        return False, (human["transcript_mark"] or 0) if human["outcome"] in ("interrupted", "failed") else None

    def _read_reply(self, db: sqlite3.Connection, chat: Chat, record: Record) -> Record:
        """*record* with the chat's last visible reply, when there is a newer one."""
        rows = db.execute(
            "SELECT id, content, timestamp FROM messages WHERE session_id = ? AND id > ? AND role = 'assistant'"
            " AND tool_calls IS NULL AND TRIM(COALESCE(content, '')) != '' ORDER BY id DESC",
            (chat.id, record.reply_id))
        newest = 0
        for row in rows:
            newest = newest or row["id"]
            text = row["content"].strip()
            if text in _SILENT:
                continue
            if row["timestamp"] <= record.reply_at:  # a copy that compaction wrote again
                break
            marked = marked_status(text)
            fresh = replace(record, reply_id=newest, reply_at=row["timestamp"], marked=marked, answers=None,
                            ask_after=0.0, ask_failures=0, pin_refused=False)
            return self._judge(chat, fresh, text)
        record = replace(record, reply_id=newest or record.reply_id)
        if record.ask_after and self.clock() >= record.ask_after:
            row = db.execute("SELECT content FROM messages WHERE session_id = ? AND timestamp = ? AND"
                             " role = 'assistant' AND tool_calls IS NULL ORDER BY id DESC",
                             (chat.id, record.reply_at)).fetchone()
            if row is not None:
                return self._judge(chat, record, row["content"])
        return record

    def _judge(self, chat: Chat, record: Record, text: str) -> Record:
        if record.marked == STOPPED or (record.marked and not may_wait_outside(text)):
            return record
        try:
            answers = self.ask(self.redact(text), self.jev_key())
        except Exception as exc:
            failures = record.ask_failures + 1
            delay = min(RETRY_SECONDS * 2 ** (failures - 1), RETRY_MAX_SECONDS)
            logger.warning("session status: Jev failed for %s (%s), again in %.0fs", chat.id, type(exc).__name__, delay)
            return replace(record, ask_after=self.clock() + delay, ask_failures=failures)
        return replace(record, answers=answers, ask_after=0.0, ask_failures=0)

    # Writing

    def _update(self, db: sqlite3.Connection, runner: Any, store: Any, chat: Chat, watched: bool) -> None:
        before = self._record(db, chat)
        working, stopped_at = self._turn(db, chat.id)
        record = self._read_reply(db, chat, before)
        with self._prompt_lock:
            asked = bool(self.prompts.get(chat.id))
        judged = verdict(record.marked, record.answers)
        if asked:
            status = NEEDS_YOU
        elif working:
            status = WAITING
        elif stopped_at is not None and record.reply_id <= stopped_at:
            status = STOPPED
        elif not record.reply_at:
            return
        else:
            status = judged.status
        busy = working and not asked
        auto_wait = watched or judged.outside
        age = self.clock() - record.reply_at
        pin = asked or (status == NEEDS_YOU and age < OLD_SECONDS) or (
            status == TO_READ and age < READ_PIN_SECONDS and chat.read_at <= record.reply_at)
        # Telegram posts a line in the topic for each rename, so a topic keeps its last status during a turn.
        if busy and chat.source == "telegram" and before.status:
            status = before.status
        marks, _, base = split_title(chat.title, record.ours)
        shown = {m for m in marks if m != "wait"}
        # The worker owns every ⏱️ that /mark did not set.
        record = self.records.change(
            chat.id, status=status, previous=before.status if before.status != status else before.previous,
            auto_wait=auto_wait, pinned=record.pinned, pin_refused=record.pin_refused, reply_id=record.reply_id,
            reply_at=record.reply_at, marked=record.marked, answers=record.answers, ask_after=record.ask_after,
            ask_failures=record.ask_failures, thread_name=before.thread_name,
            **({} if self.records.get(chat.id) else {
                "manual_wait": before.manual_wait, "found_wait": before.found_wait or "wait" in marks}))
        if auto_wait or record.manual_wait:
            shown.add("wait")
        title = compose_title(shown, status, base) if base or shown else chat.title
        if title != chat.title and self._write_title(store, chat, title):
            logger.info("session status: %s %s%s", chat.id, "⏱️" if "wait" in shown else "", status)
            chat = replace(chat, title=title)
        self._pin(store, chat, record, pin)
        if chat.source == "discord" and not busy:
            self._sync_thread(runner, chat, record)

    def _write_title(self, store: Any, chat: Chat, title: str) -> bool:
        """Replace exactly the title that was read and keep its provenance, in one transaction: a rename that
        lands in between wins, and an automatic title can still improve itself."""
        if len(title) > TITLE_LIMIT:
            return False

        def write(conn: sqlite3.Connection, new: str = title) -> int:
            return conn.execute("UPDATE sessions SET title = ? WHERE id = ? AND title = ?",
                                (new, chat.id, chat.title)).rowcount

        holder = store.sessions._store.holder()
        try:
            return bool(holder._execute_write(write))
        except sqlite3.IntegrityError:  # another chat has this exact title
            numbered = store.sessions.next_title_in_lineage(title)
            return len(numbered) <= TITLE_LIMIT and bool(holder._execute_write(lambda conn: write(conn, numbered)))

    def _pin(self, store: Any, chat: Chat, record: Record, pin: bool) -> None:
        if record.pinned and not chat.pinned:  # the person unpinned it
            self.records.change(chat.id, pinned=False, pin_refused=pin)
        elif pin and not chat.pinned and not record.pin_refused:
            self.records.change(chat.id, pinned=True)
            store.sessions.set_pinned(chat.id, True)
        elif not pin and record.pinned:
            store.sessions.set_pinned(chat.id, False)
            self.records.change(chat.id, pinned=False)

    def _sync_thread(self, runner: Any, chat: Chat, record: Record) -> None:
        """Give the Discord thread the chat's title. One rename per thread is in flight, the newest title next."""
        flying = self._renames.get(chat.id)
        if flying is not None:
            name, future = flying
            if not future.done():
                return
            del self._renames[chat.id]
            if not future.cancelled() and future.exception() is None and future.result():
                record = self.records.change(chat.id, thread_name=name)
                self._refused.pop(chat.id, None)
            else:
                failures = self._refused.get(chat.id, ("", 0, 0.0))[1] + 1
                delay = min(THREAD_RETRY_SECONDS * 2 ** (failures - 1), RETRY_MAX_SECONDS)
                self._refused[chat.id] = (name, failures, self.clock() + delay)
        if record.thread_name == chat.title:
            return
        refused, _, after = self._refused.get(chat.id, ("", 0, 0.0))
        if refused == chat.title and self.clock() < after:
            return
        entry_json = self._route(chat)
        loop = getattr(runner, "_gateway_loop", None)
        if entry_json is None or loop is None:
            return
        future = asyncio.run_coroutine_threadsafe(_rename_thread(runner, entry_json, chat.title), loop)
        self._renames[chat.id] = (chat.title, future)

    def _route(self, chat: Chat) -> dict[str, Any] | None:
        """The gateway's routing entry when it still sends that thread to this chat."""
        with closing(self._read_only(self.root / "state.db")) as db:
            row = db.execute("SELECT entry_json FROM gateway_routing WHERE session_key = ? ORDER BY updated_at DESC",
                             (chat.session_key,)).fetchone()
        entry = json.loads(row["entry_json"]) if row else None
        return entry if entry and entry.get("session_id") == chat.id else None

    def restore(self, db: sqlite3.Connection, store: Any) -> None:
        """Switched off: take back exactly the emoji and pins this plugin added."""
        for session_id, record in self.records.all().items():
            row = db.execute("SELECT id, source, title, pinned FROM sessions WHERE id = ?", (session_id,)).fetchone()
            if row is not None and row["title"]:
                marks, _, base = split_title(row["title"], record.ours)
                keep = [m for m in marks if m != "wait" or record.manual_wait or record.found_wait]
                chat = Chat(row["id"], row["source"], row["title"], bool(row["pinned"]), 0.0, "", "", "", "")
                title = compose_title(keep, "", base)
                if title and title != chat.title and not self._write_title(store, chat, title):
                    continue
                if record.pinned and chat.pinned:
                    store.sessions.set_pinned(session_id, False)
            self.records.drop(session_id)


async def _rename_thread(runner: Any, entry_json: dict[str, Any], title: str) -> bool:
    """Rename through the bot that serves the thread. The thread's name is part of the agent's cached prompt,
    so the adapter is told to keep showing the agent the name it already knows."""
    from gateway.platforms.base import _prefix_within_utf16_limit, utf16_len
    from gateway.session import SessionEntry

    source = runner._restored_source(SessionEntry.from_dict(entry_json))
    adapter = runner._delivery_adapter_for(source)
    client = getattr(adapter, "_client", None)
    if client is None:
        return False
    thread_id = str(source.thread_id)
    thread = client.get_channel(int(thread_id)) or await client.fetch_channel(int(thread_id))
    if getattr(thread, "archived", False):  # renaming would bring a closed thread back
        return False
    name = title if utf16_len(title) <= 80 else _prefix_within_utf16_limit(title, 77).rstrip() + "..."
    if thread.name == name:
        return True
    renames = adapter._semantic_thread_renames
    with renames.attempt(thread_id, renames.display_name(thread_id, thread.name), name):
        if not await adapter.rename_thread(thread_id, name):
            raise RuntimeError(f"Discord refused the new name of thread {thread_id}")
    return True
