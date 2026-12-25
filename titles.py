"""The title format: ``<marks><status> <title>``, for example ``⏱️✋ Contract review``."""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Collection, Iterable

# Order here is the order the marks appear in the title.
MARKS: dict[str, str] = {"top": "🔺", "low": "🐌", "wait": "⏱️", "repeat": "🔁", "computer": "💻"}
# A bare "⏱" (no variation selector) is accepted when reading an existing title.
_VARIANTS: dict[str, str] = {**{emoji: key for key, emoji in MARKS.items()}, "⏱": "wait"}

NEEDS_YOU, WAITING, TO_READ, DONE, STOPPED = "✋", "⏳", "👀", "✅", "⚠️"


def split_title(title: str, ours: Collection[str] = ()) -> tuple[list[str], str, str]:
    """``(active mark keys, status, base title)``.

    A status emoji is taken off only when it is in *ours*, the statuses this plugin wrote on that chat:
    a title a person starts with ⚠️ keeps it.
    """
    marks: list[str] = []
    rest = title.lstrip()
    while (match := next((e for e in sorted(_VARIANTS, key=len, reverse=True) if rest.startswith(e)), None)):
        key = _VARIANTS[match]
        if key not in marks:
            marks.append(key)
        rest = rest[len(match):].lstrip()
    status = next((s for s in ours if s and rest.startswith(s)), "")
    return marks, status, rest[len(status):].strip()


def compose_title(marks: Iterable[str], status: str, base: str) -> str:
    keys = set(marks)
    prefix = "".join(emoji for key, emoji in MARKS.items() if key in keys) + status
    base = base.strip()
    # Emoji always touch: a title that starts with its own emoji joins the prefix directly.
    gap = "" if base and unicodedata.category(base[0]) == "So" else " "
    return f"{prefix}{gap}{base}".strip()


def has_words(text: str) -> bool:
    """Whether *text* is more than emoji and signs. Some emoji are built from a digit or a letter, such as 1️⃣ and ℹ️."""
    return any(c.isalnum() for c in re.sub("(?s:.)(?:\ufe0f\u20e3?|\u20e3)", "", text))
