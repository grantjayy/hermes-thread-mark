"""What this plugin put on each chat, so it can change or remove exactly that and nothing a person added."""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import asdict, dataclass, fields, replace
from pathlib import Path
from typing import NamedTuple

from .titles import split_title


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
    pin_about: str = ""
    # The last visible reply and what Jev said about it.
    reply_at: float = 0.0
    marked: str = ""
    answers: dict[str, float] | None = None
    ask_after: float = 0.0
    ask_failures: int = 0
    # The session key of the Discord thread that this chat renamed: one chat at a time answers for a thread. What the
    # thread is called, and by whom, only Discord knows.
    thread: str = ""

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
                return split_title(title)[0], ours.status, ours.base
        return split_title(title, (self.written.status,))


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
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                before = self.get(root)
                record = replace(before or Record(), **values)
                if record != before:
                    self._db.execute("INSERT OR REPLACE INTO records VALUES (?, ?)",
                                     (root, json.dumps(asdict(record), ensure_ascii=False)))
            finally:
                self._db.execute("COMMIT")
        return record

    def take_thread(self, root: str, key: str) -> None:
        """From now on this chat answers for the thread's name, not the one that had the thread before /new."""
        with self._lock:
            for other, record in self.all().items():
                if record.thread == key and other != root:
                    self.change(other, thread="")
            self.change(root, thread=key)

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
