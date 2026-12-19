"""/mark: toggle priority emoji at the front of the current Hermes chat title.

The command works the same in every client: the Hermes desktop and mobile apps, the CLI and TUI,
Discord, Slack and the other messaging platforms. It changes only the Hermes session title. It
never renames a Discord thread or any other platform's conversation.

The command is registered with ``busy_policy="dispatch"``, so it runs at once while an agent turn
is running in the chat instead of being queued behind the turn or read as an interrupt.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Iterable, Optional

logger = logging.getLogger(__name__)

# Order here is the order the marks appear in the title.
MARKS: dict[str, str] = {"top": "🔺", "low": "🐌", "wait": "⏱️", "repeat": "🔁", "computer": "💻"}
ARGS_HINT = "top|low|wait|repeat|computer|clear"
DESCRIPTION = "Toggle chat priority marks: top, low, wait, repeat, computer, clear"
USAGE = (
    "Usage: /mark top|low|wait|repeat|computer (toggle, several allowed) or /mark clear.\n"
    "🔺 top · 🐌 low · ⏱️ wait · 🔁 repeat · 💻 computer"
)
# A bare "⏱" (no variation selector) is accepted when reading an existing title.
_VARIANTS: dict[str, str] = {**{emoji: key for key, emoji in MARKS.items()}, "⏱": "wait"}
_locks: dict[str, asyncio.Lock] = {}


def split_name(name: str) -> tuple[list[str], str]:
    """``(active mark keys, base title)`` for a title."""
    active: list[str] = []
    rest = name
    while True:
        stripped = rest.lstrip()
        match = next((e for e in sorted(_VARIANTS, key=len, reverse=True) if stripped.startswith(e)), None)
        if match is None:
            return active, stripped
        key = _VARIANTS[match]
        if key not in active:
            active.append(key)
        rest = stripped[len(match):]


def compose_name(active: Iterable[str], base: str) -> str:
    keys = set(active)
    prefix = "".join(MARKS[key] + " " for key in MARKS if key in keys)
    return (prefix + base.strip()).rstrip()


def parse_args(raw: str) -> Optional[list[str]]:
    """Lower-cased requested keys; ``None`` when any word is not a mark or ``clear``."""
    words = [word for word in (raw or "").replace(",", " ").lower().split() if word]
    if any(word not in MARKS and word != "clear" for word in words):
        return None
    return words


def apply_args(name: str, words: list[str]) -> str:
    active, base = split_name(name)
    current = set(active)
    for word in words:
        if word == "clear":
            current.clear()
        else:
            current ^= {word}
    return compose_name(current, base)


def describe(name: str) -> str:
    active, _base = split_name(name)
    if not active:
        return "No marks on this chat."
    return "Marks: " + ", ".join(f"{MARKS[key]} {key}" for key in MARKS if key in active)


async def mark_session_title(raw_args: str, session_id: str) -> str:
    """Toggle marks on the Hermes title of *session_id*, through the store ``/title`` writes."""
    from gateway.run import _gateway_runner_ref
    from persistence.conversation.sessions import sanitize_title

    words = parse_args(raw_args)
    if words is None:
        return USAGE
    if not session_id:
        return "Could not find this chat's session."
    runner = _gateway_runner_ref()
    store = getattr(runner, "persistence", None) if runner is not None else None
    if store is None:
        return "Chat titles are unavailable right now."
    lock = _locks.setdefault(f"session:{session_id}", asyncio.Lock())
    async with lock:
        current = await store.aio.sessions.get_title(session_id) or ""
        if not words:
            return describe(current) + "\n" + USAGE
        try:
            new_title = sanitize_title(apply_args(current, words)) or ""
        except ValueError as exc:
            return f"Could not change the chat title: {exc}"
        if new_title == current:
            return describe(current)
        try:
            # Clearing every mark from a title that held only marks leaves the chat untitled.
            if not await store.aio.sessions.set_title(session_id, new_title or None):
                return "Could not find this chat's session."
        except ValueError as exc:  # another chat holds the title, or the title is locked
            return f"Could not change the chat title: {exc}"
        logger.info("hermes-thread-mark: session %s retitled %r -> %r", session_id, current, new_title)
        return describe(new_title)


async def handle_text_command(raw_args: str, session_id: str = "") -> Optional[str]:
    """``/mark ...`` from any client, through the host's plugin command dispatch."""
    from gateway.session_context import get_session_env

    return await mark_session_title(raw_args, session_id or get_session_env("HERMES_SESSION_ID", ""))


def register(ctx) -> None:
    ctx.register_command("mark", handle_text_command, DESCRIPTION, args_hint=ARGS_HINT, busy_policy="dispatch")
