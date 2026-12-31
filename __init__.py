"""/mark toggles priority emoji on a chat's title, and session status keeps the title showing who acts next.

``/mark`` works the same in every client and is registered with ``busy_policy="dispatch"``, so it runs at
once while an agent turn is running instead of being queued behind the turn or read as an interrupt.
Session status is off until ``settings.session_status`` is true (``worker.py``).
"""

from __future__ import annotations

import asyncio
import logging
import threading
from contextlib import nullcontext
from pathlib import Path
from typing import Any, Optional

from .records import Record, Records, Written
from .titles import DONE, MARKS, compose_title
from .worker import Worker, conversation

logger = logging.getLogger(__name__)

ARGS_HINT = "top|low|wait|repeat|computer|done|clear"
DESCRIPTION = "Toggle chat priority marks: top, low, wait, repeat, computer, clear. done shows ✅"
USAGE = (
    "Usage: /mark top|low|wait|repeat|computer (toggle, several allowed) or /mark clear.\n"
    "🔺 top · 🐌 low · ⏱️ wait · 🔁 repeat · 💻 computer\n"
    "/mark done shows ✅ until the chat has something new. It combines with the others: /mark wait done"
)
_locks: dict[str, asyncio.Lock] = {}


def parse_args(raw: str) -> Optional[list[str]]:
    """Lower-cased requested keys; ``None`` when any word is not a mark, ``done`` or ``clear``."""
    words = [word for word in (raw or "").replace(",", " ").lower().split() if word]
    if any(word not in MARKS and word not in ("done", "clear") for word in words):
        return None
    return words


def toggle(active: set[str], words: list[str]) -> set[str]:
    current = set(active)
    for word in words:
        if word != "done":  # a status, not a mark
            current = set() if word == "clear" else current ^ {word}
    return current


def describe(active: set[str], done: bool = False) -> str:
    shown = [f"{MARKS[key]} {key}" for key in MARKS if key in active] + [f"{DONE} done"] * done
    return "Marks: " + ", ".join(shown) if shown else "No marks on this chat."


async def mark_session_title(raw_args: str, session_id: str, records: Optional[Records] = None) -> str:
    """Toggle marks on the Hermes title of *session_id*, through the store ``/title`` writes.

    With *records* (session status was used here), taking off a ⏱️ that status set counts as an edit of the emoji by
    hand: it stays off until the chat has something new. ``done`` is such an edit too, so without session status, which
    takes the ✅ off again, it is refused.
    """
    from gateway.run import _gateway_runner_ref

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
        return await asyncio.to_thread(_mark, store, session_id, words, records)


def _replace_title(store: Any, session_id: str, current: str, title: str) -> bool:
    """Write the title as ``/title`` does, but only over the one that was read: a rename in between wins."""
    from persistence.sqlite.conversation._store.titles import TITLE_SOURCE_USER, _set_session_title_in_transaction

    holder = store.sessions._store.holder()

    def write(conn: Any) -> bool:
        row = conn.execute("SELECT title FROM sessions WHERE id = ?", (session_id,)).fetchone()
        return row is not None and (row["title"] or "") == current and bool(_set_session_title_in_transaction(
            holder, conn, session_id, title or None, source=TITLE_SOURCE_USER))

    return holder._execute_write(write)


def _mark(store: Any, session_id: str, words: list[str], records: Optional[Records]) -> str:
    from persistence.conversation.sessions import sanitize_title

    lineage = conversation(store, session_id)
    root = lineage[0]
    if lineage[-1] != session_id:
        records = None  # a middle piece of a conversation that goes on under another id
    # Session status changes the same title and record, so it waits until both are written.
    with records.writing if records is not None else nullcontext():
        current = store.sessions.get_title(session_id) or ""
        source = store.sessions.get_title_source(session_id) if records is not None else None
        theirs = source is not None and source.value == "user"
        record = records.notice(root, current, theirs=theirs) if records is not None else None
        if record and record.idle and not record.manual_wait:
            record = None  # switched off: what the title shows is the person's
        marks, status, base = (record or Record()).parts(current)
        active = set(marks)
        if not words:
            return describe(active) + "\n" + USAGE
        if "done" in words and (record is None or record.idle or not base):
            return f"Could not set {DONE}: this chat has no title yet, or session status does not follow it."
        wanted = toggle(active, words)
        # Where ✅ already shows there is nothing to choose, and a choice would keep a later automatic ⏱️ away.
        finish = "done" in words and status != DONE
        status = DONE if finish else status
        try:
            new_title = sanitize_title(compose_title(wanted, status, base)) or ""
        except ValueError as exc:
            return f"Could not change the chat title: {exc}"
        if new_title != current:
            try:
                # Clearing every mark from a title that held only marks leaves the chat untitled.
                if not _replace_title(store, session_id, current, new_title):
                    if store.sessions.get(session_id) is None:
                        return "Could not find this chat's session."
                    return "The chat was renamed at the same moment. Try again."
            except ValueError as exc:  # another chat holds the title, or the title is locked
                return f"Could not change the chat title: {exc}"
            logger.info("hermes-thread-mark: session %s retitled %r -> %r", session_id, current, new_title)
        if records is not None:
            changed: dict = {"manual_wait": "wait" in wanted} if {"wait", "clear"} & set(words) else {}
            if record and not record.idle:
                changed["written"] = Written(new_title, new_title, status, base)
                if finish or (record.auto_wait or record.chosen is not None) and "wait" in active - wanted:
                    changed |= {"auto_wait": False, "chosen": (MARKS["wait"] if "wait" in wanted else "") + status,
                                "chosen_about": record.about()}
            if changed:
                records.change(root, **changed)
        return describe(wanted, "done" in words)


def register(ctx) -> None:
    from hermes_constants import get_default_hermes_root, get_hermes_home, set_hermes_home_override
    from hermes_constants import reset_hermes_home_override

    # Registration runs in the plugin's own profile; later calls can come from any thread.
    home = Path(get_hermes_home()).resolve()
    root = Path(get_default_hermes_root(home=home)).resolve()

    def in_home(read, where: Path = home):
        token = set_hermes_home_override(where)
        try:
            return read()
        finally:
            reset_hermes_home_override(token)

    def configs() -> tuple[dict, dict]:
        from hermes_cli.config import load_config_readonly

        return in_home(load_config_readonly, root), in_home(load_config_readonly)

    def switched_on() -> bool:
        return in_home(lambda: ctx.get_config("session_status", False)) is True

    def enabled(group: str = "") -> bool:
        """Switched on, which only this profile's settings decide, and *group*, a Telegram group, is one of the
        person's own. For a group both answers are of one moment: when the settings changed meanwhile, this asks
        again."""
        if not group:
            return switched_on()
        for _ in range(5):
            before = configs()
            listed = (before[0].get("telegram") or {}).get("free_response_chats") or ()
            on = switched_on()
            if configs() == before:
                return on and group in {str(chat) for chat in listed}
        return False  # they keep changing, so this group waits for the next pass

    def redact(text: str) -> str:
        """*text* as it may leave the machine. ``ctx.redact_text`` leaves a bare ``Bearer <token>`` readable, and the
        egress scrub alone would show the ends of a key that ``ctx.redact_text`` replaces whole."""
        from agent.redact import redact_for_egress

        return redact_for_egress(ctx.redact_text(text, force=True), urls=True)

    data = Path(ctx.state.data_dir)
    # Off and never on: no file, no thread.
    records = Records(data) if enabled() or (data / "status.sqlite3").exists() else None

    async def handle_text_command(raw_args: str, session_id: str = "") -> Optional[str]:
        """``/mark ...`` from any client, through the host's plugin command dispatch."""
        from gateway.session_context import get_session_env

        return await mark_session_title(raw_args, session_id or get_session_env("HERMES_SESSION_ID", ""),
                                        records)

    ctx.register_command("mark", handle_text_command, DESCRIPTION, args_hint=ARGS_HINT, busy_policy="dispatch")
    if records is None:
        return

    worker = Worker(home=home, root=root, records=records, enabled=enabled, jev_key=lambda: _jev_key(home),
                    redact=redact,
                    discord_names=lambda: in_home(lambda: ctx.get_config("session_status_discord", True)) is True,
                    pinned_push=lambda: in_home(lambda: ctx.get_config("push_pinned_only", False)) is True)
    ctx.on_unload(worker.stop.set)
    ctx.on_unload(worker.push.close)
    # The connector can load or reload at any time; both hooks come before its next notification.
    worker.push.attach()

    def turn_replied(turn_id: str = "", assistant_response: object = "", conversation_history: object = (),
                     **_: object) -> None:
        worker.push.attach()
        worker.push.turn_replied(turn_id, str(assistant_response or ""), list(conversation_history or ()))

    ctx.register_hook("pre_api_request", lambda **_: worker.push.attach())
    ctx.register_hook("post_llm_call", turn_replied)
    threading.Thread(target=worker.run, name="session-status", daemon=True).start()


def _jev_key(home: Path) -> str:
    from agent.secret_scope import build_profile_secret_scope, get_secret_str, reset_secret_scope, set_secret_scope

    token = set_secret_scope(build_profile_secret_scope(home), profile_home=str(home))
    try:
        key = get_secret_str("TYPESAFE_AI_JEV_KEY")
    finally:
        reset_secret_scope(token)
    if not key:
        raise RuntimeError("TYPESAFE_AI_JEV_KEY is not set for this profile")
    return key
