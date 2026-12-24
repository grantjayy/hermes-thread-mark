"""What this plugin put on each chat, so it can change or remove exactly that and nothing a person added."""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import asdict, dataclass, replace
from pathlib import Path


@dataclass(frozen=True)
class Record:
    status: str = ""
    # The status before this one: the title still shows it if the title write lost a race.
    previous: str = ""
    auto_wait: bool = False
    manual_wait: bool = False
    # The title already had a ⏱️ when session status first saw it.
    found_wait: bool = False
    # This plugin pinned the chat; ``pin_refused``: the person then unpinned it.
    pinned: bool = False
    pin_refused: bool = False
    # The last visible reply and what Jev said about it.
    reply_id: int = 0
    reply_at: float = 0.0
    marked: str = ""
    answers: dict[str, float] | None = None
    ask_after: float = 0.0
    ask_failures: int = 0
    # The thread name last set on Discord.
    thread_name: str = ""

    @property
    def ours(self) -> tuple[str, ...]:
        return tuple(s for s in (self.status, self.previous) if s)


class Records:
    def __init__(self, folder: Path) -> None:
        folder.mkdir(parents=True, exist_ok=True)
        self.path = folder / "status.sqlite3"
        self._lock = threading.RLock()
        self._db = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA busy_timeout = 5000")
        self._db.execute("CREATE TABLE IF NOT EXISTS records (session_id TEXT PRIMARY KEY, data TEXT NOT NULL)")
        # This process is the file's only writer, so reads never touch the disk.
        self._known = {sid: Record(**json.loads(data)) for sid, data in self._db.execute("SELECT * FROM records")}

    def get(self, session_id: str) -> Record | None:
        with self._lock:
            return self._known.get(session_id)

    def put(self, session_id: str, record: Record) -> None:
        with self._lock:
            if self._known.get(session_id) != record:
                self._db.execute("INSERT OR REPLACE INTO records VALUES (?, ?)",
                                 (session_id, json.dumps(asdict(record), ensure_ascii=False)))
                self._known[session_id] = record

    def change(self, session_id: str, **values: object) -> Record:
        """Change only the named fields, so /mark and the worker never undo each other's."""
        with self._lock:
            record = replace(self.get(session_id) or Record(), **values)
            self.put(session_id, record)
        return record

    def all(self) -> dict[str, Record]:
        with self._lock:
            return dict(self._known)

    def drop(self, session_id: str) -> None:
        with self._lock:
            self._db.execute("DELETE FROM records WHERE session_id = ?", (session_id,))
            self._known.pop(session_id, None)

    def close(self) -> None:
        with self._lock:
            self._db.close()
