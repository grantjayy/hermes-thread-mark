"""Keeps each chat's title, pin and Discord thread name equal to the chat's real state.

One daemon thread per profile, only in the gateway process that serves the profile. Each pass reads the
state Hermes already holds (turns, open prompts, replies, watches, read marks) and corrects what differs,
so a restart, a rename or a missed change heals on the next pass.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import sqlite3
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from contextlib import closing, suppress
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, NamedTuple

from .judge import ANSWERS_MIN, LATER, ask_jev, marked_status, needs_jev, nothing_new, verdict
from .notify import AUTOMATIONS, PinnedOnly, Sender
from .records import Record, Records, Written
from .titles import DONE, MARKS, NEEDS_YOU, STATUSES, STOPPED, WAITING, compose_title, split_title

logger = logging.getLogger(__name__)

TICK_SECONDS = 2.0
# Time alone changes some states (a pin that expires), so an unchanged store is still read this often.
IDLE_PASS_SECONDS = 30.0
# A question or a result left this long is history, not something for the top of the list.
OLD_SECONDS = 90 * 86400
RETRY_SECONDS = 60.0
RETRY_MAX_SECONDS = 3600.0
THREAD_RETRY_SECONDS = 600.0
# Discord allows two name changes per thread in ten minutes. discord.py would hold a third one and send it minutes
# later, over whatever a person named the thread meanwhile, so the worker waits itself and then looks again.
THREAD_RENAMES = 2
THREAD_WINDOW_SECONDS = 660.0
TITLE_LIMIT = 100
THREAD_NAME_LIMIT = 100
_CHATS = ("local", "gui", "cli", "tui", "discord", "telegram")
_NOT_A_PERSONS = ("cron", "kanban", "subagent", "oneshot", "tool", "webhook", "bot_room", "a2a")
_OUTSIDE_WATCHES = frozenset({"slack", "gmail_thread", "gmail_query", "sms"})
_ELIGIBLE = (
    f"archived = 0 AND hidden = 0 AND source IN ({','.join(repr(s) for s in _CHATS)})"
    f" AND COALESCE(created_source, '') NOT IN ({','.join(repr(s) for s in _NOT_A_PERSONS)})"
    " AND COALESCE(end_reason, '') != 'compression' AND COALESCE(title, '') != 'Bot Chat'")

# The messages of a person to a conversation. Behind ``payload_json`` a row can be megabytes long, so find rows by this
# and then read what else is needed.
_THEIRS = "target_session_id = ? AND principal_id NOT LIKE 'automation:%' AND principal_id != 'cron-owner'"
# An agent that writes to the chat through the command line runs one turn and leaves; a person's client stays.
_TYPED = "json_extract(payload_json, '$.finite') IS NOT 1"


class Served(NamedTuple):
    """The running gateway, this profile's session authority and its store."""

    runner: Any
    authority: Any
    store: Any


class Reply(NamedTuple):
    text: str
    at: float  # also the reply's identity: compression copies a row with its time


class Message(NamedTuple):
    """What the person last asked or said."""

    number: int  # in the queue
    text: str


@dataclass(frozen=True)
class Chat:
    id: str
    root: str
    source: str
    title: str
    pinned: bool
    parent: str
    session_key: str
    group: str = ""  # the Telegram group it is in, for the settings to allow
    theirs: bool = False  # a person gave the title, not Hermes
    reset_at: float = 0.0  # when /new ended it and took its running work along


class Worker:
    def __init__(self, *, home: Path, root: Path, records: Records, enabled: Callable[[str], bool],
                 jev_key: Callable[[], str], redact: Callable[[str], str],
                 discord_names: Callable[[], bool] = lambda: True,
                 ask: Callable[..., dict[str, float]] = ask_jev, clock: Callable[[], float] = time.time,
                 pinned_push: Callable[[], bool] = lambda: False) -> None:
        self.home, self.root, self.records = home, root, records
        self.enabled, self.jev_key, self.redact = enabled, jev_key, redact
        self.discord_names, self.ask, self.clock = discord_names, ask, clock
        self.stop = threading.Event()
        profile = home.name if home.parent.name == "profiles" else "default"
        self.push = PinnedOnly(profile, lambda: self._active() and pinned_push(), self._sender)
        self._store: Any = None  # as of the last pass
        # By conversation: the rename under way, the one that needs nothing more, and the one to try again later
        # with its failures in a row. A target is (title, switched off).
        self._renames: dict[str, tuple[tuple[str, bool], Future[float]]] = {}
        self._named: dict[str, tuple[str, bool]] = {}
        self._later: dict[str, tuple[tuple[str, bool], int, float]] = {}

    # Loop

    def run(self) -> None:
        from hermes_constants import set_hermes_home_override

        set_hermes_home_override(self.home)  # this thread belongs to one profile
        db, seen, passed_at = None, None, 0.0
        while not self.stop.wait(TICK_SECONDS):
            try:
                self.push.attach()
                served = self._served()
                if served is None:
                    continue
                db = db or self._read_only(self.home / "state.db")
                if not self.enabled(""):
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
        # The worker can start while another thread still imports this module, and the reference is defined late in it.
        runner_ref = getattr(sys.modules.get("gateway.run"), "_gateway_runner_ref", None)
        runner = runner_ref() if runner_ref is not None else None
        if runner is None:
            return None
        from gateway.session_authorities import authority_for_home, serving_authorities
        from gateway.session_persistence import authority_persistence

        authority = authority_for_home(runner, self.home)
        if authority is None or not any(a is authority for a in serving_authorities(runner)):
            return None
        return Served(runner, authority, authority_persistence(authority))

    def _active(self, group: str = "") -> bool:
        """Switched on, also for the Telegram *group*, and still so after the time that the settings took."""
        return self.enabled(group) and not self.stop.is_set()

    def sweep(self, db: sqlite3.Connection, served: Served, asked: frozenset[str] | None = None) -> None:
        self._store = served.store
        asked = self._asked(served.authority) if asked is None else asked
        self._notice_all(db, served.store)
        self._unpin_archived(db, served.store)
        outside = self._outside_watches()
        titled = [r["id"] for r in db.execute(f"SELECT id FROM sessions WHERE {_ELIGIBLE} AND (title IS NOT NULL OR pinned = 1)")]
        # An untitled chat has nothing to show a status on; it matters while it asks, while our pin is on it, or while
        # an unpin holds.
        untitled = {served.store.lineage.tip(owner) for owner in asked} | {
            served.store.lineage.tip(root) for root, record in self.records.all().items()
            if record.pinned or record.pin_refused or record.pin_seen}
        for chat_id in dict.fromkeys([*titled, *sorted(untitled)]):
            if not self._active():
                return
            try:
                self._update(db, served, chat_id, asked, outside)
            except Exception:
                if self.stop.is_set():
                    return
                logger.exception("session status: chat %s failed", chat_id)

    def _notice_all(self, db: sqlite3.Connection, store: Any) -> None:
        """Note hand edits in every chat known here, also one that shows no status because it is hidden or untitled."""
        for root in self.records.all():
            with self.records.writing:
                chain = store.lineage.chain(root)
                rows = [db.execute("SELECT title, title_source, pinned FROM sessions WHERE id = ?", (i,)).fetchone()
                        for i in chain]
                if not rows or rows[-1] is None or not self._active():
                    continue
                # Compression moves the title to the new session a moment after it made that session.
                if rows[-1]["title"] or not any(row and row["title"] for row in rows):
                    self.records.notice(root, rows[-1]["title"] or "", bool(rows[-1]["pinned"]),
                                        theirs=rows[-1]["title_source"] == "user")

    # Reading

    def _sender(self, session_id: str, kind: str) -> Sender | None:
        """The chat behind a phone notification, by any of its sessions; ``None`` while nobody can tell."""
        from gateway.session_local_migration import canonical_bot_chat
        from persistence.core.errors import AuthorityRefusal

        served = None if self._store else self._served()
        store = self._store or served and served.store
        if store is None:
            return None
        if kind != "reply":  # a prompt can name the chat that a reset moved on from
            with suppress(AuthorityRefusal):  # not a chat of the apps, so nothing is bound to it
                session_id = store.bindings.receipt(session_id).current_target
        lineage = conversation(store, session_id)
        with closing(self._read_only(self.home / "state.db")) as db:
            row = db.execute("SELECT title, source, COALESCE(created_source, '') AS made_by, hidden FROM sessions"
                             " WHERE id = ?", (lineage[-1],)).fetchone()
            if row is None:
                return None
            # A reply names the platform of its turn, so here a person goes on in the chat of an automation.
            if canonical_bot_chat(store, lineage[-1]) or kind != "reply" and row["source"] in AUTOMATIONS:
                return Sender(lineage[0], None)
            helpers = set(_NOT_A_PERSONS) - AUTOMATIONS
            if row["hidden"] or row["source"] in helpers or row["made_by"] in helpers:
                return Sender(lineage[0], False)
        return Sender(lineage[0], "low" not in split_title(row["title"] or "", STATUSES)[0])

    @staticmethod
    def _asked(authority: Any) -> frozenset[str]:
        """The conversations whose turn is held by an open approval, question or other prompt."""
        from gateway.session_server_requests import open_requests

        return frozenset(
            owner for owner, live in list(authority.sessions.items())
            if live.controls.waiting_kinds() or open_requests(live.event_stream, owner))

    def _chat(self, db: sqlite3.Connection, chat_id: str, root: str) -> Chat | None:
        """The chat as it is now, or ``None`` once it is archived, hidden or not a person's. Reads only the database."""
        row = db.execute("SELECT id, source, title, title_source, pinned, parent_session_id, session_key, chat_id,"
                         " chat_type, CASE WHEN end_reason = 'session_reset' THEN ended_at END AS reset_at"
                         f" FROM sessions WHERE id = ? AND {_ELIGIBLE}", (chat_id,)).fetchone()
        if row is None:
            return None
        return Chat(id=row["id"], root=root, source=row["source"], title=row["title"] or "", pinned=bool(row["pinned"]),
                    parent=row["parent_session_id"] or "",
                    session_key=row["session_key"] or "",
                    group=row["chat_id"] or "?" if row["source"] == "telegram" and row["chat_type"] != "dm" else "",
                    theirs=row["title_source"] == "user", reset_at=row["reset_at"] or 0.0)

    def _allowed(self, db: sqlite3.Connection, chat_id: str, root: str) -> Chat | None:
        """The chat as it is now, when the settings allow it: a Telegram group with other members is not the owner's
        chat. The settings can take time, so the chat is read again after them."""
        chat = self._chat(db, chat_id, root)
        if chat is None or not self._active(chat.group):
            return None
        now = self._chat(db, chat_id, root)
        return now if now and now.group == chat.group else None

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

    def _record(self, store: Any, chat: Chat) -> Record:
        record = self.records.get(chat.root)
        if record is not None and not record.idle:
            return record
        parent = self.records.get(conversation(store, chat.parent)[0]) if chat.parent and record is None else None
        # A branch without a name of its own gets its parent's title with a number, perhaps before the parent's status
        # changed. Any other title is the person's.
        if parent is not None and _unnumbered(chat.title) != chat.title:
            for status in ("", *STATUSES):
                _, found, base = split_title(chat.title, (status,))
                if found == status and _unnumbered(base) == _unnumbered(parent.written.base):
                    return Record(written=Written(chat.title, chat.title, status, base))
        record = record or Record()
        marks, _, base = record.parts(chat.title)
        return replace(record, written=Written(chat.title, chat.title, "", base),
                       found_wait="wait" in marks and not record.manual_wait)

    @staticmethod
    def _last_reply(db: sqlite3.Connection, store: Any, lineage: tuple[str, ...]) -> Reply | None:
        """The newest reply as the person sees it. Hermes's own display rules decide what is shown: not a hidden
        draft, an undone turn or a compaction summary. A silent wake, a note that nothing is new and the partial
        text of a stopped turn are no replies either."""
        try:
            from agent.compaction.ui.display import project_compaction_message_for_display
        except ModuleNotFoundError as error:
            if error.name not in {"agent.compaction", "agent.compaction.ui", "agent.compaction.ui.display"}:
                raise
            try:
                from agent.compaction.compaction_display import project_compaction_message_for_display
            except ModuleNotFoundError as error:
                if error.name not in {"agent.compaction", "agent.compaction.compaction_display"}:
                    raise
                from agent.compaction_display import project_compaction_message_for_display
        from gateway.response_filters import is_intentional_silence_response, strip_trailing_silence_marker
        from gateway.session_controls import model_only
        from session_rules.turns import flatten_message_text

        for session_id in reversed(lineage):
            before = sys.maxsize
            while (row := db.execute(
                    "SELECT id FROM messages WHERE session_id = ? AND id < ? AND role = 'assistant'"
                    " AND (active = 1 OR compacted = 1) AND tool_calls IS NULL"
                    " AND COALESCE(display_kind, '') IN ('', 'failed_turn')"
                    " AND COALESCE(finish_reason, '') != 'interrupted' ORDER BY id DESC LIMIT 1",
                    (session_id, before)).fetchone()) is not None:
                before = row["id"]
                stored = store.messages.read_display_message(session_id, before, include_lineage=False)
                shown = None if stored is None else project_compaction_message_for_display(stored.as_wire_row())
                if shown is None or shown.get("display_kind") == "hidden" or model_only(shown):
                    continue
                text = flatten_message_text(shown.get("content")).strip()
                if text and not is_intentional_silence_response(text) and not nothing_new(text, stored.timestamp):
                    return Reply(strip_trailing_silence_marker(text), stored.timestamp)
        return None

    @staticmethod
    def _turn(db: sqlite3.Connection, store: Any, lineage: tuple[str, ...], reply: Reply | None) -> tuple[bool, bool]:
        """``(working on the person's message, their last turn stopped and nothing was said since)``."""
        owner = lineage[0]  # compression moves the transcript, never the queue
        # Only ``seq`` here: ``outcome`` is stored behind the message payload, which can be megabytes per row.
        theirs = db.execute(f"SELECT seq FROM session_admissions WHERE {_THEIRS} ORDER BY seq DESC", (owner,)).fetchall()
        for (seq,) in theirs:
            row = db.execute("SELECT request_id, status, outcome, owner_epoch, generation FROM session_admissions"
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
            # A message that joined a running turn ends with it; only the turn's own row has the mark.
            mark = db.execute("SELECT MAX(transcript_mark) FROM session_admissions WHERE target_session_id = ?"
                              " AND owner_epoch = ? AND generation = ?",
                              (owner, row["owner_epoch"], row["generation"])).fetchone()[0]
            if reply is None or mark is None:
                return False, reply is None
            return False, db.execute(
                f"SELECT 1 FROM messages WHERE session_id IN ({','.join('?' * len(lineage))}) AND timestamp = ?"
                " AND role = 'assistant' AND id <= ?", (*lineage, reply.at, mark)).fetchone() is not None
        return False, False

    @staticmethod
    def _joined(db: sqlite3.Connection, owner: str) -> float:
        """When the person added to the running turn, 0.0 if they did not. Text that goes straight into a turn that a
        background result started gets no row in the queue; Hermes notes only the time."""
        own = db.execute("SELECT value FROM state_meta WHERE key = ?", (f"last-own-message:{owner}",)).fetchone()
        if own is None:  # also a Hermes that notes neither this time nor when a turn started
            return 0.0
        at = int(own["value"]) / 1e9
        return at if db.execute(
            "SELECT 1 FROM session_admissions turn WHERE target_session_id = ? AND status = 'started'"
            " AND principal_id LIKE 'automation:%' AND started_at < ? AND NOT EXISTS (SELECT 1 FROM"
            f" session_admissions WHERE {_THEIRS} AND seq > turn.seq)", (owner, at, owner)).fetchone() else 0.0

    @staticmethod
    def _message_before(db: sqlite3.Connection, lineage: tuple[str, ...], reply: Reply) -> Message | None:
        """The last message that the person typed before *reply*, as the chat shows it. The queue also keeps messages that
        they undid and hidden ones that an app wrote, so a text counts only when its own row is shown: the row has the
        id of the request, or of the message on its platform. What is added to a running turn has no such row. A prompt
        that a policy hook withheld from the model is shown to the person only."""
        owner, chain = lineage[0], f"session_id IN ({','.join('?' * len(lineage))})"
        shown = db.execute(f"SELECT MIN(id) FROM messages WHERE {chain}"
                           " AND timestamp = ? AND role = 'assistant'", (*lineage, reply.at)).fetchone()[0]
        for (seq,) in db.execute(f"SELECT seq FROM session_admissions WHERE {_THEIRS} ORDER BY seq DESC",
                                 (owner,)).fetchall():
            turn = db.execute("SELECT owner_epoch, generation FROM session_admissions WHERE seq = ?", (seq,)).fetchone()
            begun = db.execute("SELECT MAX(transcript_mark) FROM session_admissions WHERE target_session_id = ?"
                               " AND owner_epoch = ? AND generation = ?", (owner, *turn)).fetchone()[0]
            if begun is None or begun >= shown:
                continue
            typed = db.execute("SELECT seq, request_id, json_extract(payload_json, '$.text') FROM session_admissions"
                               f" WHERE {_THEIRS} AND owner_epoch = ? AND generation = ? AND {_TYPED} ORDER BY seq",
                               (owner, *turn)).fetchall()
            said = [text.strip() for _, request, text in typed if text and text.strip() and db.execute(
                f"SELECT 1 FROM messages WHERE {chain} AND id > ? AND role = 'user'"
                " AND (active = 1 OR compacted = 1)"
                " AND _compressed_summary = 0 AND COALESCE(display_kind, '') = ''"
                " AND json_extract(display_metadata, '$.withheld_prompt') IS NULL AND (platform_message_id = ?"
                " OR json_extract(display_metadata, '$.submission_id') = ? OR EXISTS (SELECT 1 FROM"
                " json_each(display_metadata, '$.submission_ids') WHERE value = ?))",
                (*lineage, begun, request, request, request)).fetchone()]
            if said:
                return Message(typed[-1][0], "\n\n".join(said))
        return None

    @staticmethod
    def _wrote_since(db: sqlite3.Connection, owner: str, number: int) -> bool:
        """Whether the person typed something after their message *number*."""
        return db.execute(f"SELECT 1 FROM session_admissions WHERE {_THEIRS} AND seq > ? AND {_TYPED}",
                          (owner, number)).fetchone() is not None

    def _may_send(self, db: sqlite3.Connection, store: Any, chat: Chat, lineage: tuple[str, ...], record: Record,
                  reply: Reply) -> bool:
        """Nothing leaves for a chat archived, untitled, moved, undone or switched off meanwhile. The settings can take
        time to read, so the last two checks look only at the database."""
        allowed = self._allowed(db, chat.id, chat.root)
        if allowed is None or self._last_reply(db, store, lineage) != reply:
            return False
        now = self._chat(db, chat.id, chat.root)
        return now is not None and now.group == allowed.group and bool(record.parts(now.title)[2])

    def _judge(self, db: sqlite3.Connection, store: Any, chat: Chat, lineage: tuple[str, ...], record: Record,
               reply: Reply, waits: bool) -> Record | None:
        """*record* with what the reply says; ``None`` when the chat changed before Jev could be asked. *waits*: the
        chat has a ⏱️ whatever the reply says. No database read stays open while Jev is asked."""
        if reply.at != record.reply_at:
            record = replace(record, reply_at=reply.at, marked=marked_status(reply.text, reply.at), answers=None, ask_after=0.0,
                             ask_failures=0)
            if not needs_jev(record.marked, reply.text) and not (waits and record.marked == DONE):
                return record
        elif not record.ask_after or self.clock() < record.ask_after:
            return record
        message, answers, answers_them = None, None, False
        try:
            key, text = self.jev_key(), self.redact(reply.text)
            if needs_jev(record.marked, reply.text):
                if not self._may_send(db, store, chat, lineage, record, reply):
                    return None
                answers = self.ask(text, key)
            judged = verdict(record.marked, answers, reply.text)
            # A chat with a ⏳ or a ⏱️ gets no pin by its status, so an answer in it would stay unseen.
            if judged.status != NEEDS_YOU and (waits or record.marked in (WAITING, LATER) or judged.outside):
                message = self._message_before(db, lineage, reply)
            if message and message.number != record.answered:
                asked = self.redact(message.text)
                # Again, because Jev took time, and last. Undoing the message undoes the reply too, so this sees both.
                if not self._may_send(db, store, chat, lineage, record, reply):
                    return None
                answers_them = min(self.ask(text, key, asked).values()) >= ANSWERS_MIN
        except Exception as exc:
            failures = record.ask_failures + 1
            delay = min(RETRY_SECONDS * 2 ** (failures - 1), RETRY_MAX_SECONDS)
            logger.warning("session status: Jev failed for %s (%s), again in %.0fs", chat.id, type(exc).__name__, delay)
            return replace(record, ask_after=self.clock() + delay, ask_failures=failures)
        if message and answers_them:
            logger.info("session status: %s answers the person in a chat that waits", chat.id)
            record = replace(record, answered=message.number, answer_at=reply.at)
        return replace(record, answers=answers, ask_after=0.0, ask_failures=0)

    # Deciding

    def _update(self, db: sqlite3.Connection, served: Served, chat_id: str, asked: frozenset[str],
                outside: set[str]) -> None:
        lineage = conversation(served.store, chat_id)
        if lineage[-1] != chat_id:
            return  # a middle piece of a conversation that goes on under another id
        root = lineage[0]
        chat = self._allowed(db, chat_id, root)
        if chat is None:
            return
        with self.records.writing:  # first of all, because this pass can stop early or fail
            chat = self._chat(db, chat_id, root) or chat
            if chat.title:
                self.records.notice(root, chat.title, chat.pinned, theirs=chat.theirs)
            before = self._record(served.store, chat)
        reply = self._last_reply(db, served.store, lineage)
        if reply and reply.at == before.reply_at:  # an earlier version can have read the same reply by other rules
            before = replace(before, marked=marked_status(reply.text, reply.at))
        if reply and before.parts(chat.title)[2]:
            waits = "⏱" in chat.title or not outside.isdisjoint((*lineage, chat.session_key))
            record = self._judge(db, served.store, chat, lineage, before, reply, waits)
        elif reply and reply.at != before.reply_at:  # nothing of an untitled chat is sent; Jev is due once it has a title
            marked = marked_status(reply.text, reply.at)
            due = self.clock() if needs_jev(marked, reply.text) else 0.0
            record = replace(before, reply_at=reply.at, marked=marked, answers=None, ask_after=due, ask_failures=0)
        else:
            record = before if reply else replace(before, reply_at=0.0, marked="", answers=None)
        if record is None:
            return
        with self.records.writing:
            self._apply(db, served, chat_id, lineage, before, record, reply, asked, outside)

    def _apply(self, db: sqlite3.Connection, served: Served, chat_id: str, lineage: tuple[str, ...], before: Record,
               record: Record, reply: Reply | None, asked: frozenset[str], outside: set[str]) -> None:
        root = lineage[0]
        # Asking Jev takes time: the chat can be archived, renamed or pinned meanwhile, and we can be switched off.
        chat = self._allowed(db, chat_id, root)
        if chat is None:
            return
        noticed = (self.records.notice(root, chat.title, chat.pinned, theirs=chat.theirs) if chat.title
                   else self.records.get(root)) or before
        if reply and record != before and self._last_reply(db, served.store, lineage) != reply:
            return  # a newer reply came meanwhile
        waits = root in asked
        working, stopped = self._turn(db, served.store, lineage, reply)
        joined = self._joined(db, root)
        if joined:
            working, stopped = True, False
        judged = verdict(record.marked, record.answers, reply.text if reply else "")
        if reply and judged.status == WAITING and chat.reset_at > reply.at:
            stopped = True  # what the reply waits for reports to the chat that /new opened
        status = (NEEDS_YOU if waits else WAITING if working else STOPPED if stopped else judged.status if reply else "")
        waiting = (judged.outside or record.marked == LATER
                   or not outside.isdisjoint((*lineage, chat.session_key)))
        auto_wait = waiting and status == DONE  # beside ✋ it would say that nothing is to be done
        about = f"{status} {waits} {record.reply_at}"
        shown = status
        chosen = noticed.chosen if noticed.chosen_about == about else None
        if chosen is not None:
            auto_wait = chosen.startswith(MARKS["wait"])
            shown = chosen.removeprefix(MARKS["wait"])
        # Only what this pass judged is saved; /mark and the writes below own the other fields.
        stored = self.records.get(root)
        first = {} if stored and not stored.idle else {"written": before.written, "found_wait": before.found_wait}
        if (record.answered, record.answer_at) != (before.answered, before.answer_at):  # else an unpin may have ended it
            first |= {"answered": record.answered, "answer_at": record.answer_at}
        record = self.records.change(
            root, known=True, auto_wait=auto_wait, reply_at=record.reply_at, marked=record.marked, answers=record.answers,
            ask_after=record.ask_after, ask_failures=record.ask_failures, chosen=chosen,
            chosen_about=about if chosen is not None else "", **first)
        # Telegram posts a line in the topic for each rename, so a topic keeps its last status during a turn.
        busy = working and not waits
        shown = record.written.status if busy and chat.source == "telegram" else shown
        if chat.title:
            chat = self._title(served.store, chat, record, shown)
        marks, _, base = self.records.get(root).parts(chat.title)
        # An old result gets no new pin, but time alone never takes one away.
        recent = self.clock() - record.reply_at < OLD_SECONDS or record.pinned and chat.pinned
        waiting = waiting or "⏱" in chat.title
        # An answer to the person keeps its pin whatever the chat does next, until they unpin it or write again.
        # They undid it, or added to the turn that runs since.
        if record.answer_at and (reply is None or reply.at < record.answer_at or joined > record.answer_at):
            record = self.records.change(root, answer_at=0.0)
        unread = bool(record.answer_at) and not self._wrote_since(db, root, record.answered)
        wants_pin = bool(base) and recent and (status == NEEDS_YOU or status == DONE and not waiting or unread)
        if chosen and shown != status:  # they gave it another status, so they have seen what the pin was for
            wants_pin = shown == NEEDS_YOU
            self.records.change(root, answer_at=0.0)
        wants_pin = "low" not in marks and (waits or wants_pin)
        self._pin(served.store, chat, record, wants_pin, about, noticed.about())
        if reply and (judged.status or record.ask_failures or "low" in marks):
            # What the reply earns by itself: an open prompt or the next turn does not change that.
            earns = "low" not in marks and (judged.status == NEEDS_YOU or judged.status == DONE and not waiting
                                            or record.answer_at == reply.at)
            self.push.report(root, reply.at, earns if judged.status or "low" in marks else None)
        if chat.source == "discord" and chat.title and not busy:
            on = self.discord_names()
            self._sync_thread(served, chat, chat.title if on else _plain(self.records.get(root), chat.title),
                              leave=not on)

    # Writing

    def _title(self, store: Any, chat: Chat, record: Record, status: str) -> Chat:
        marks, _, base = record.parts(chat.title)
        own = {m for m in marks if m != "wait"} | ({"wait"} if record.manual_wait else set())
        status = status if base else ""  # a title that is only marks belongs to an untitled chat
        wanted = compose_title(own | ({"wait"} if record.auto_wait else set()), status, base)
        if len(wanted) > TITLE_LIMIT:
            status, wanted = "", compose_title(own, "", base)
        if wanted == chat.title or record.written[:2] == (chat.title, wanted):
            return chat
        if not wanted and record.found_wait:
            return chat  # a title of only a ⏱️ that we never touched
        title = self._write_title(store, chat, Written(wanted, wanted, status, base))
        if title is None:
            return chat
        logger.info("session status: %s now %s", chat.id, status or "without a status")
        return replace(chat, title=title)

    def _write_title(self, store: Any, chat: Chat, new: Written, *, closed_too: bool = False) -> str | None:
        """Replace exactly the title that was read and keep its provenance, in one transaction: a rename or an
        archive that lands in between wins, and an automatic title can still improve itself. An empty title leaves
        the chat untitled again. Returns the title now on the chat, or ``None`` when nothing was written."""
        if len(new.title) > TITLE_LIMIT:
            return None
        self.records.change(chat.root, trying=new)
        try:
            done = store.sessions._store.holder()._execute_write(lambda conn: conn.execute(
                "UPDATE sessions SET title = ?, title_source = CASE WHEN ? THEN title_source END"
                " WHERE id = ? AND title = ? AND (? OR archived = 0 AND hidden = 0)",
                (new.title or None, bool(new.title), chat.id, chat.title, closed_too)).rowcount)
        except sqlite3.IntegrityError:  # another chat has this exact title; below
            pass
        except Exception:  # Hermes rolled it back, so a person can give the chat this title later
            self.records.change(chat.root, trying=Written())
            raise
        else:
            self.records.change(chat.root, trying=Written(), **({"written": new} if done else {}))
            return new.title if done else None
        numbered = store.sessions.next_title_in_lineage(new.title)
        title = None if numbered == new.title else self._write_title(
            store, chat, new._replace(title=numbered), closed_too=closed_too)
        if title is None:
            self.records.change(chat.root, trying=Written())
        return title

    def _unpin_archived(self, db: sqlite3.Connection, store: Any) -> None:
        """Hermes keeps a pinned chat in the list after it is archived. Archiving is to take it out, also when the
        person had pinned it, and says that they have seen it."""
        for row in db.execute("SELECT id FROM sessions WHERE archived = 1 AND pinned = 1").fetchall():
            if self._active():  # the last session of a conversation is the chat; an earlier one can be archived alone
                _flip_pin(store, conversation(store, row["id"])[-1], False, archived=True)
        for root, record in self.records.all().items():
            if not (record.idle or record.pin_refused) and self._active() and db.execute(
                    "SELECT 1 FROM sessions WHERE id = ? AND archived = 1", (store.lineage.tip(root),)).fetchone():
                self.records.change(root, pinned=False, pin_seen=False, pin_refused=True, pin_about=record.about(),
                                    answer_at=0.0)

    def _pin(self, store: Any, chat: Chat, record: Record, pin: bool, about: str, was_about: str) -> None:
        """Pin the chat or take our pin off. A person who unpins it, whoever had pinned it, has seen what it was
        about, so it stays unpinned until that changes."""
        refused = about == was_about and record.pin_refused
        ours, pinned = record.pinned and chat.pinned, chat.pinned
        if pin and not pinned and not refused:
            ours = pinned = _flip_pin(store, chat.id, True, chat.title)
        elif not pin and ours:
            _flip_pin(store, chat.id, False)
            ours = pinned = False
        seen = {"answer_at": 0.0} if refused else {}  # else the next reply would pin the chat for an answer in this one
        self.records.change(chat.root, pinned=ours, pin_refused=refused, pin_seen=pinned, pin_about=about, **seen)

    def _sync_thread(self, served: Served, chat: Chat, title: str, *, leave: bool = False) -> bool:
        """Give the Discord thread this title, one rename at a time, the newest title next. With *leave* (switched
        off) only our status is taken off its name. True when nothing is left to do; what cannot be done or checked
        now stays open and is tried again."""
        root, target = chat.root, (title, leave)
        if (flying := self._renames.get(root)) is not None:
            tried, future = flying
            if not future.done():
                return False
            del self._renames[root]
            failures = self._later.pop(root, (None, 0, 0.0))[1]
            error = future.exception()
            if error is None and not (wait := future.result()) or getattr(error, "status", None) == 404:
                self._named[root] = tried  # also a thread that is gone
            else:
                if error is not None:
                    wait = min(THREAD_RETRY_SECONDS * 2 ** failures, RETRY_MAX_SECONDS)
                    failures += 1
                self._later[root] = (tried, failures, self.clock() + wait)
        record = self.records.get(root)
        if record is None or leave and not record.thread:
            return True
        if self._named.get(root) == target and record.thread:
            return True
        tried, _, after = self._later.get(root, (None, 0, 0.0))
        if tried == target and self.clock() < after:
            return False
        if not leave and not title:
            return True
        entry = self._route(chat.session_key)
        if entry and not leave and conversation(served.store, entry["session_id"])[0] != root:
            return True  # /new gave the thread to another chat
        loop = getattr(served.runner, "_gateway_loop", None)
        if entry is None or loop is None:
            self._later[root] = (target, 0, self.clock() + THREAD_RETRY_SECONDS)
            return False
        self._named.pop(root, None)
        self._renames[root] = (target, asyncio.run_coroutine_threadsafe(
            self._rename_thread(served.runner, entry, chat, title, leave), loop))
        return False

    async def _rename_thread(self, runner: Any, entry: dict[str, Any], chat: Chat, title: str, leave: bool) -> float:
        """Rename through the bot that serves the thread. Returns the seconds until another try, 0 when done.

        Everything about the thread's name is read from Discord each time, because a request that failed can have
        renamed it, and a person can rename it at any moment. Never cancel this: discord.py keeps every other
        request of the bot waiting when a request is cancelled during a global rate limit."""
        from gateway.session import SessionEntry

        source = runner._restored_source(SessionEntry.from_dict(entry))
        adapter, thread_id = runner._delivery_adapter_for(source), str(source.thread_id)
        # One task per thread, also with the worker that a plugin reload replaced: tasks outlive their worker.
        label = f"session-status-thread-{thread_id}"
        if any(task.get_name() == label for task in asyncio.all_tasks()):
            return 5.0
        asyncio.current_task().set_name(label)
        client, root = getattr(adapter, "_client", None), chat.root
        if client is None:
            return 60.0

        async def done() -> float:
            if self.stop.is_set():
                return 5.0
            if leave:
                await asyncio.to_thread(self.records.change, root, thread="")
            return 0.0

        async def edit(name: str) -> None:
            # The thread's name is part of the agent's cached prompt: the agent keeps seeing the one it knows.
            renames = adapter._semantic_thread_renames
            with renames.attempt(thread_id, renames.display_name(thread_id, thread.name), name):
                await thread.edit(name=name, reason="Hermes chat title")

        if not leave:
            await asyncio.to_thread(self.records.take_thread, root, chat.session_key)
        elif not (await asyncio.to_thread(self.records.get, root) or Record()).thread:
            return 0.0  # another chat has taken the thread over
        # Asked from Discord: the client's own copy lags behind an edit.
        thread = await client.fetch_channel(int(thread_id))
        if thread.archived:  # renaming would bring a closed thread back
            return RETRY_MAX_SECONDS
        if leave:
            title = _without_status(thread.name, title)
        if thread.name == title:
            return await done()
        now = self.clock()
        found = await _rename_lines(client, thread, now - THREAD_WINDOW_SECONDS)
        if found is None:
            return RETRY_MAX_SECONDS
        line, ours, last = found
        if line is None:  # never renamed: the name it was made with, which the title replaces
            if leave:
                return await done()
        elif line.content != thread.name:  # renamed while we looked
            return THREAD_RETRY_SECONDS
        elif line.author.id != client.user.id:
            return await done()  # a person named it, and it stays that way
        if len(ours) >= THREAD_RENAMES:
            return ours[THREAD_RENAMES - 1] + THREAD_WINDOW_SECONDS - now
        # Reading back can take seconds in a long thread, and a person can even give it the same name meanwhile.
        if (await client.fetch_channel(int(thread_id))).name != thread.name or await _renamed_after(thread, last):
            return THREAD_RETRY_SECONDS
        if self.stop.is_set():
            return 5.0
        try:
            await edit(title)
        except Exception as exc:
            # Discord does not say how it counts emoji towards 100, so the short form waits for a refusal.
            short = _shortened(title)
            if getattr(exc, "status", None) != 400 or short == title:
                raise
            if thread.name != short:
                await edit(short)
        return await done()

    def _route(self, session_key: str) -> dict[str, Any] | None:
        """The gateway's routing entry for that thread, with the chat it now belongs to."""
        with closing(self._read_only(self.root / "state.db")) as db:
            row = db.execute("SELECT entry_json FROM gateway_routing WHERE session_key = ? ORDER BY updated_at DESC",
                             (session_key,)).fetchone()
        entry = json.loads(row["entry_json"]) if row else None
        return entry if entry and entry.get("session_id") else None

    def restore(self, db: sqlite3.Connection, served: Served) -> None:
        """Switched off: take back exactly the emoji, pins and thread names this plugin added. A ⏱️ the person
        set with /mark stays known, so switching on again does not take it over."""
        for root in self.records.all():
            with self.records.writing:
                self._restore_chat(db, served, root)

    def _restore_chat(self, db: sqlite3.Connection, served: Served, root: str) -> None:
        record = self.records.get(root)
        if record is None:
            return
        if record == Record(manual_wait=True):
            return
        chat_id = served.store.lineage.tip(root)
        row = db.execute("SELECT source, title, title_source, pinned, session_key FROM sessions WHERE id = ?",
                         (chat_id,)).fetchone()
        if row is None:
            self.records.drop(root)
            return
        chat = Chat(chat_id, root, row["source"], row["title"] or "", bool(row["pinned"]), "",
                    row["session_key"] or "", theirs=row["title_source"] == "user")
        title, record = chat.title, self.records.notice(root, chat.title, chat.pinned, theirs=chat.theirs)
        if title and (record.written.title or record.trying.title):
            plain, base = _plain(record, title), record.parts(title)[2]
            if plain != title:
                title = self._write_title(served.store, chat, Written(plain, plain, "", base), closed_too=True)
                if title is None:
                    return
        if record.pinned:
            _flip_pin(served.store, chat_id, False)
        self.records.forget_chat(root)  # Discord can take long, and /mark must not see the old state meanwhile
        if not self._sync_thread(served, chat, title, leave=True):
            return
        if self.records.change(root, thread="") == Record():
            self.records.drop(root)


def _without_status(name: str, title: str) -> str:
    """The thread's name without what this plugin added. It keeps its own words, whichever chat they came from: after
    /new or a rename the *title* of the chat at hand can be another one. With the same words the title is the name."""
    marks, status, words = split_title(name, (NEEDS_YOU, WAITING, DONE, STOPPED))
    if not status and "wait" not in marks:
        return name
    titled = split_title(title)[2]
    if words and (words == titled or words.endswith("...") and titled.startswith(words[:-3])):
        return title
    return compose_title([m for m in marks if m != "wait"], "", words) or name


def _plain(record: Record, title: str) -> str:
    """The title without what this plugin added, and without a status that the person put in its place: switched on
    again, that would count as part of the name."""
    if record.chosen is not None:
        return compose_title(record.parts(title)[0], "", record.parts(title)[2])
    marks, _, base = record.parts(title)
    return compose_title([m for m in marks if m != "wait" or record.manual_wait or record.found_wait], "", base)


async def _rename_lines(client: Any, thread: Any, since: float) -> tuple[Any, list[float], Any] | None:
    """Discord writes a line in the thread for each rename, with who did it and the new name. Returns the newest
    line, however old it is, the times of our bot's lines after *since*, newest first, and the thread's last message.
    ``None`` when not everything needed for that could be read."""
    from discord import MessageType

    newest, ours, last, oldest = None, [], None, None
    async for oldest in thread.history(limit=None):
        last = last or oldest
        at = oldest.created_at.timestamp()
        if oldest.type is MessageType.channel_name_change:
            newest = newest or oldest
            if at > since and oldest.author.id == client.user.id:
                ours.append(at)
        if newest is not None and at <= since:
            return newest, ours, last
    # A bot that loses the right to read the history gets an empty page, exactly as at the beginning of the thread.
    # Only the thread's first message proves that this was the beginning.
    if oldest is not None:
        async for first in thread.history(limit=1, oldest_first=True):
            if first.id == oldest.id:
                return newest, ours, last
    return None


async def _renamed_after(thread: Any, last: Any) -> bool:
    """Whether the thread was renamed after its message *last*. Also true when that cannot be read."""
    from discord import MessageType

    async for message in thread.history(limit=None):
        if message.id <= last.id:
            return False
        if message.type is MessageType.channel_name_change:
            return True
    return True


def conversation(store: Any, chat_id: str) -> tuple[str, ...]:
    """The sessions compression made of one conversation, first to current. ``lineage.lineage`` walks down by age
    and can miss the current one when two sessions continue the same parent, so this walks up and takes the chain
    Hermes itself resumes. *chat_id* is not in it when the conversation goes on elsewhere."""
    from persistence.sqlite.conversation._store.compression import _is_compression_child_row
    from persistence.sqlite.conversation._store.sessions import get_session

    holder = store.sessions._store.holder()
    row, seen = get_session(holder, chat_id), {chat_id}
    while row and _is_compression_child_row(holder, row) and row["parent_session_id"] not in seen:
        row = get_session(holder, row["parent_session_id"])
        seen.add(row["id"])
    return tuple(store.lineage.chain(row["id"])) if row else (chat_id,)


def _unnumbered(title: str) -> str:
    return re.sub(r" #\d+$", "", title)


def _flip_pin(store: Any, chat_id: str, pinned: bool, title: str | None = None, *, archived: bool = False) -> bool:
    """Change the pin of the whole compression lineage, only if it is not already so. A closed chat is never pinned,
    and neither is one that no longer has the *title* it was judged by. *archived*: only while it is archived."""
    from persistence.sqlite.conversation._store.sessions import _set_lineage_column_in_transaction

    holder = store.sessions._store.holder()

    def write(conn: sqlite3.Connection) -> bool:
        ready = conn.execute("SELECT 1 FROM sessions WHERE id = ? AND pinned = ? AND (pinned OR archived = 0 AND"
                             " hidden = 0) AND (? IS NULL OR coalesce(title, '') = ?) AND archived >= ?",
                             (chat_id, int(not pinned), title, title, int(archived))).fetchone()
        return ready is not None and bool(
            _set_lineage_column_in_transaction(holder, conn, "pinned", chat_id, int(pinned)))

    return holder._execute_write(write)


def _shortened(title: str) -> str:
    from gateway.platforms.base import _prefix_within_utf16_limit, utf16_len

    if utf16_len(title) <= THREAD_NAME_LIMIT:
        return title
    return _prefix_within_utf16_limit(title, THREAD_NAME_LIMIT - 3).rstrip() + "..."
