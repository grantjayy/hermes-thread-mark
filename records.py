"""What this plugin put on each chat, so it can change or remove exactly that and nothing a person added."""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import asdict, dataclass, fields, replace
from pathlib import Path
from typing import NamedTuple

from .judge import verdict
from .titles import DONE, MARKS, NEEDS_YOU, STATUSES, split_title


class Written(NamedTuple):
    """A title this plugin wrote. ``title`` can carry a number that ``wanted`` does not, when another chat
    already had that name; ``base`` is the person's own title."""

    title: str = ""
    wanted: str = ""
    status: str = ""
    base: str = ""


@dataclass(frozen=True)
class Record:
    written: Written = Written()
    # The write in progress: if the process dies right after it, the title is still known as ours.
    trying: Written = Written()
    auto_wait: bool = False
    # ⏱️ the person set with /mark, and ⏱️ that was there before session status first saw the chat.
    manual_wait: bool = False
    found_wait: bool = False
    # This plugin pinned the chat; ``pin_refused``: the person then unpinned it.
    pinned: bool = False
    pin_refused: bool = False
    # What the last pass saw: whether the chat had a pin, anybody's, and the status and reply it was about.
    pin_seen: bool = False
    known: bool = False  # looked at before, which nothing else tells once the title and the pin are gone
    pin_about: str = ""
    # The last visible reply and what Jev said about it.
    reply_at: float = 0.0
    marked: str = ""
    answers: dict[str, float] | None = None
    ask_after: float = 0.0
    ask_failures: int = 0
    # The person's last message that has its answer, by its number in the queue, and the reply that answered it in a chat
    # that waits (⏳ or ⏱️), by its time. 0: the answer needs no pin of its own, or the person has seen it.
    answered: int = 0
    answer_at: float = 0.0
    # The session key of the Discord thread that this chat renamed: one chat at a time answers for a thread. What the
    # thread is called, and by whom, only Discord knows.
    thread: str = ""
    # The ⏱️ and status that the person left in the title when they changed ours by hand, "" for none, and what the
    # chat was about then, as in ``pin_about``. ``None``: they changed nothing, or something new has come since.
    chosen: str | None = None
    chosen_about: str = ""

    @property
    def idle(self) -> bool:
        """Nothing is known here about the title or the pin: switched off, or not looked at yet."""
        return replace(self, manual_wait=False, thread="") == Record()

    def parts(self, title: str) -> tuple[list[str], str, str]:
        """``(marks, status, base)`` of the chat's current title. A status counts as ours only if this plugin
        wrote it. The apps open a rename with the whole current title, so a new title that still starts with the
        status we wrote is an edit of the words behind it."""
        for ours in (self.trying, self.written):
            if ours.title and ours.title == title:
                return split_title(title, (ours.status,))[0], ours.status, ours.base
        return split_title(title, (self.written.status,))

    def about(self) -> str:
        """What the pin is about. Records of an earlier version do not say, so it follows from their reply: a title
        can be too long to show a status. A ✋ that the reply does not explain was a prompt."""
        if self.pin_about:
            return self.pin_about
        shown = DONE if self.written.status == "👀" else self.written.status
        judged = verdict(self.marked, self.answers, "").status  # by the rules of then, so without the reply's own word
        prompt = shown == NEEDS_YOU != judged
        return f"{NEEDS_YOU if prompt else judged or shown} {prompt} {self.reply_at}"

    def choice(self, title: str) -> tuple[bool, str, str] | None:
        """``(with ⏱️, status, base)`` when *title* is the person's edit of the emoji that this plugin showed: they
        took one off or put a status there. ``None`` when the emoji are as they were."""
        ours, had = self.written, "wait" in split_title(self.written.title, STATUSES)[0]
        if not title:
            return None
        if not ours.status and self.chosen is None and split_title(title)[2] == ours.base:
            return None  # only a mark was changed, and the name can start with an emoji of its own
        marks, status, base = split_title(title, STATUSES)
        wait = "wait" in marks
        if status == ours.status and self.chosen is None and not (had and not wait and self.auto_wait):
            return None
        return wait, status, base

    def typed_wait(self, title: str) -> bool | None:
        """Whether the person typed a ⏱️ in front of the title or took it out there, instead of with /mark. ``None``
        when they did neither. New words without our status are another title, not an edit of this one."""
        ours = self.written
        if title == ours.title or title and title == self.trying.title:
            return None
        (marks, status, base), had = self.parts(title), "wait" in split_title(ours.title, (ours.status,))[0]
        edited = bool(status) or base == ours.base or not ours.status
        if "wait" in marks:
            return None if had and edited or self.found_wait and not ours.title else True
        if not title:
            return False
        return False if had and edited else None


def _load(data: str) -> Record:
    """A stored record. Fields that another version of the plugin wrote are left out, missing ones get their default."""
    known = {field.name for field in fields(Record)}
    values = {"written": (), "trying": (), **{k: v for k, v in json.loads(data).items() if k in known}}
    return Record(**{**values, "written": Written(*values["written"]), "trying": Written(*values["trying"])})


class Records:
    """One record per conversation, by the id of its first session: compression gives a chat new ids, never a new
    root. The file is the only copy, because a plugin reload overlaps the old worker with the new one."""

    def __init__(self, folder: Path) -> None:
        folder.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        # Held while a title and its record are read and written as one pair, by the worker or by /mark.
        self.writing = threading.RLock()
        self._db = sqlite3.connect(folder / "status.sqlite3", check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA busy_timeout = 5000")
        self._db.execute("CREATE TABLE IF NOT EXISTS records (root TEXT PRIMARY KEY, data TEXT NOT NULL)")

    def get(self, root: str) -> Record | None:
        with self._lock:
            row = self._db.execute("SELECT data FROM records WHERE root = ?", (root,)).fetchone()
        return _load(row[0]) if row else None

    def all(self) -> dict[str, Record]:
        with self._lock:
            return {root: _load(data) for root, data in self._db.execute("SELECT root, data FROM records").fetchall()}

    def change(self, root: str, **values: object) -> Record:
        """Change only the named fields, so /mark, the worker and a Discord rename never undo each other's."""
        # Leaving the connection's block commits. It rolls back when that fails too, as it does while another program
        # reads the file: a transaction left open would fail every later write and lock out every other process.
        with self._lock, self._db:
            self._db.execute("BEGIN IMMEDIATE")
            before = self.get(root)
            record = replace(before or Record(), **values)
            if record != before:
                self._db.execute("INSERT OR REPLACE INTO records VALUES (?, ?)",
                                 (root, json.dumps(asdict(record), ensure_ascii=False)))
        return record

    def take_thread(self, root: str, key: str) -> None:
        """From now on this chat answers for the thread's name, not the one that had the thread before /new."""
        with self._lock:
            for other, record in self.all().items():
                if record.thread == key and other != root:
                    self.change(other, thread="")
            self.change(root, thread=key)

    def notice(self, root: str, title: str, pinned: bool | None = None, *, theirs: bool) -> Record | None:
        """Note what the person changed by hand since the last write, before anything of ours is written over it.
        *theirs*: a person gave the title, not Hermes."""
        record = self.get(root)
        if record is None or record.idle:
            return record
        changed: dict[str, object] = {} if record.known else {"known": True}
        renamed = title != record.written.title and not (title and title == record.trying.title)
        choice = record.choice(title) if renamed and theirs else None
        typed = record.typed_wait(title)
        if choice:
            wait, status, base = choice
            changed |= {"chosen": (MARKS["wait"] if wait else "") + status, "chosen_about": record.about(),
                        # A ⏱️ typed beside an untouched status is a mark of theirs; with another status it is part of it.
                        "manual_wait": wait and (record.manual_wait or typed is True and status == record.written.status),
                        "found_wait": record.found_wait and wait,
                        "written": Written(title, title, status, base)}
        elif typed is not None:
            changed["manual_wait"] = typed
        if renamed and not choice:
            _, status, base = record.parts(title)  # a status that is gone from the title is no longer ours
            changed["written"] = Written(title, title, status, base)
        if not title:
            changed["found_wait"] = False  # it went with the title; one in the next title is new
        if pinned:
            changed["pin_seen"] = True
        if pinned is False and (record.pinned or record.pin_seen):
            changed |= {"pinned": False, "pin_seen": False, "pin_refused": True, "pin_about": record.about(),
                        "answer_at": 0.0}
        return self.change(root, **changed) if changed else record

    def forget_chat(self, root: str) -> None:
        """The title and the pin are the person's again. Kept: their own ⏱️, and that the Discord thread still has
        a name of ours."""
        kept = {field.name: field.default for field in fields(Record) if field.name not in ("manual_wait", "thread")}
        self.change(root, **kept)

    def drop(self, root: str) -> None:
        with self._lock:
            self._db.execute("DELETE FROM records WHERE root = ?", (root,))

    def close(self) -> None:
        with self._lock:
            self._db.close()
