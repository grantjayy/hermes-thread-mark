"""The title format: ``<marks><status> <title>``, for example ``⏱️✋ Contract review``."""

from __future__ import annotations

import unicodedata
from collections.abc import Collection, Iterable

# Order here is the order the marks appear in the title.
MARKS: dict[str, str] = {"top": "🔺", "low": "🐌", "wait": "⏱️", "repeat": "🔁", "computer": "💻"}
# A bare "⏱" (no variation selector) is accepted when reading an existing title.
_VARIANTS: dict[str, str] = {**{emoji: key for key, emoji in MARKS.items()}, "⏱": "wait"}

NEEDS_YOU, WAITING, DONE, STOPPED = "✋", "⏳", "✅", "⚠️"
# Every status a title can carry; an earlier version also wrote 👀.
STATUSES = (NEEDS_YOU, WAITING, DONE, STOPPED, "👀")


def split_title(title: str, ours: Collection[str] = ()) -> tuple[list[str], str, str]:
    """``(active mark keys, status, base title)``.

    A status emoji is taken off only when it is in *ours*, the statuses this plugin wrote on that chat:
    a title a person starts with ⚠️ keeps it.
    """
    marks, rest = _split_marks(title)
    status = next((s for s in ours if s and rest.startswith(s)), "")
    if status:  # a person can type a mark behind it
        behind, rest = _split_marks(rest[len(status):])
        marks += [key for key in behind if key not in marks]
    return marks, status, rest.strip()


def _split_marks(title: str) -> tuple[list[str], str]:
    marks: list[str] = []
    rest = title.lstrip()
    while (match := next((e for e in sorted(_VARIANTS, key=len, reverse=True) if rest.startswith(e)), None)):
        key = _VARIANTS[match]
        if key not in marks:
            marks.append(key)
        rest = rest[len(match):].lstrip()
    return marks, rest


def compose_title(marks: Iterable[str], status: str, base: str) -> str:
    keys = set(marks)
    prefix = "".join(emoji for key, emoji in MARKS.items() if key in keys) + status
    base = base.strip()
    # Emoji always touch: a title that starts with its own emoji joins the prefix directly.
    gap = "" if base and unicodedata.category(base[0]) == "So" else " "
    return f"{prefix}{gap}{base}".strip()
