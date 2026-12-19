"""/mark: toggle priority emoji at the front of the current Discord thread name or Hermes chat title.

In a Discord thread, /mark renames the thread. Anywhere else (the Hermes desktop and mobile apps,
the CLI, other messaging platforms), it toggles the same marks on the Hermes session title.

Two Discord entry points share one rename routine:

- The native Discord slash command. A Discord handler factory replaces the callback of the
  auto-registered ``/mark`` command, so the interaction renames the thread directly and answers
  ephemerally. It never enters gateway message dispatch, so it also works while an agent turn is
  running in the thread (a busy session would otherwise steer ``/mark top`` into the agent).
- Typed ``/mark top`` text, through the native plugin command dispatch (idle sessions only).
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Iterable, Optional

logger = logging.getLogger(__name__)

# Order here is the order the marks appear in the thread name.
MARKS: dict[str, str] = {"top": "🔺", "low": "🐌", "wait": "⏱️", "repeat": "🔁", "computer": "💻"}
ARGS_HINT = "top|low|wait|repeat|computer|clear"
DESCRIPTION = "Toggle thread priority marks: top, low, wait, repeat, computer, clear"
USAGE = (
    "Usage: /mark top|low|wait|repeat|computer (toggle, several allowed) or /mark clear.\n"
    "🔺 top · 🐌 low · ⏱️ wait · 🔁 repeat · 💻 computer"
)
RATE_LIMITED = (
    "Discord allows only 2 renames per thread every 10 minutes, and that limit is used up. "
    "Try again in a few minutes."
)
# Discord thread names hold at most 100 characters; budget in UTF-16 units like the adapter.
_NAME_LIMIT = 100
_EDIT_TIMEOUT_SECONDS = 8.0
# A bare "⏱" (no variation selector) is accepted when reading an existing name.
_VARIANTS: dict[str, str] = {**{emoji: key for key, emoji in MARKS.items()}, "⏱": "wait"}
_locks: dict[str, asyncio.Lock] = {}


def _utf16_len(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def split_name(name: str) -> tuple[list[str], str]:
    """``(active mark keys, base name)`` for a thread name."""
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


def compose_name(active: Iterable[str], base: str, fallback: str = "thread") -> str:
    keys = set(active)
    prefix = "".join(MARKS[key] + " " for key in MARKS if key in keys)
    base = base.strip() or fallback
    while base and _utf16_len(prefix + base) > _NAME_LIMIT:
        base = base[:-1]
    return (prefix + base).rstrip()


def parse_args(raw: str) -> Optional[list[str]]:
    """Lower-cased requested keys; ``None`` when any word is not a mark or ``clear``."""
    words = [word for word in (raw or "").replace(",", " ").lower().split() if word]
    if any(word not in MARKS and word != "clear" for word in words):
        return None
    return words


def apply_args(name: str, words: list[str], fallback: str = "thread") -> str:
    active, base = split_name(name)
    current = set(active)
    for word in words:
        if word == "clear":
            current.clear()
        else:
            current ^= {word}
    return compose_name(current, base, fallback)


def describe(name: str, noun: str = "thread") -> str:
    active, _base = split_name(name)
    if not active:
        return f"No marks on this {noun}."
    return "Marks: " + ", ".join(f"{MARKS[key]} {key}" for key in MARKS if key in active)


async def mark_thread(thread: Any, raw_args: str) -> tuple[bool, str]:
    """Toggle marks on *thread*; ``(renamed, message for the user)``. Never raises."""
    words = parse_args(raw_args)
    if words is None:
        return False, USAGE
    thread_id = str(getattr(thread, "id", ""))
    lock = _locks.setdefault(thread_id, asyncio.Lock())
    async with lock:
        current = str(getattr(thread, "name", "") or "")
        if not words:
            return False, describe(current) + "\n" + USAGE
        new_name = apply_args(current, words)
        if new_name == current:
            return False, describe(current)
        try:
            edited = await asyncio.wait_for(
                thread.edit(name=new_name, reason="Hermes /mark priority"), _EDIT_TIMEOUT_SECONDS
            )
        except asyncio.TimeoutError:
            return False, RATE_LIMITED
        except Exception as exc:  # discord.RateLimited, Forbidden, HTTPException
            if type(exc).__name__ == "RateLimited":
                return False, RATE_LIMITED
            logger.warning("hermes-thread-mark: rename of thread %s failed: %s", thread_id, exc)
            return False, f"Could not rename this thread: {type(exc).__name__}."
        final = str(getattr(edited, "name", None) or new_name)
        logger.info("hermes-thread-mark: thread %s renamed %r -> %r", thread_id, current, final)
        return True, describe(final)


def _discord_adapters() -> list[Any]:
    """Live Discord adapters of the running gateway (primary first, then served profiles)."""
    from gateway.config import Platform
    from gateway.run import _gateway_runner_ref

    runner = _gateway_runner_ref()
    if runner is None:
        return []
    maps = [getattr(runner, "adapters", None) or {}]
    maps += list((getattr(runner, "_profile_adapters", None) or {}).values())
    found: list[Any] = []
    for mapping in maps:
        adapter = (mapping or {}).get(Platform.DISCORD)
        if adapter is not None and adapter not in found:
            found.append(adapter)
    return found


async def _resolve_thread(thread_id: str) -> Any:
    for adapter in _discord_adapters():
        client = getattr(adapter, "_client", None)
        if client is None:
            continue
        channel = client.get_channel(int(thread_id))
        if channel is None:
            try:
                channel = await client.fetch_channel(int(thread_id))
            except Exception:
                continue
        if channel is not None:
            return channel
    return None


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
            return describe(current, "chat") + "\n" + USAGE
        try:
            new_title = sanitize_title(apply_args(current, words, fallback="")) or ""
        except ValueError as exc:
            return f"Could not change the chat title: {exc}"
        if new_title == current:
            return describe(current, "chat")
        try:
            # Clearing every mark from a title that held only marks leaves the chat untitled.
            if not await store.aio.sessions.set_title(session_id, new_title or None):
                return "Could not find this chat's session."
        except ValueError as exc:  # another chat holds the title, or the title is locked
            return f"Could not change the chat title: {exc}"
        logger.info("hermes-thread-mark: session %s retitled %r -> %r", session_id, current, new_title)
        return describe(new_title, "chat")


async def handle_text_command(raw_args: str, session_id: str = "") -> Optional[str]:
    """Typed ``/mark ...`` through gateway plugin command dispatch."""
    from gateway.session_context import get_session_env

    if get_session_env("HERMES_SESSION_PLATFORM", "") != "discord":
        return await mark_session_title(raw_args, session_id or get_session_env("HERMES_SESSION_ID", ""))
    thread_id = get_session_env("HERMES_SESSION_THREAD_ID", "")
    if not thread_id:
        return "Use /mark inside a thread."
    thread = await _resolve_thread(thread_id)
    if thread is None:
        return "Could not find this thread on Discord."
    renamed, message = await mark_thread(thread, raw_args)
    # Discord already posts a visible "changed the thread name" notice on success.
    return None if renamed else message


def install_native_command(native: Any, adapter: Any) -> None:
    """Discord handler factory: answer the ``/mark`` interaction here, not through dispatch.

    The replacement copies the name, description and option text of the command the adapter
    auto-registered from ``register_command``, so the synced command payload does not change.
    """
    import discord

    tree = getattr(native, "tree", None)
    if tree is None:
        return
    existing = tree.get_command("mark")
    description = getattr(existing, "description", None) or DESCRIPTION
    option_text = f"Arguments: {ARGS_HINT}"
    for parameter in getattr(existing, "parameters", None) or []:
        if parameter.name == "args":
            option_text = parameter.description

    async def slash_mark(interaction: discord.Interaction, args: str = "") -> None:
        if not await adapter._check_slash_authorization(interaction, f"/mark {args}".strip()):
            return
        await interaction.response.defer(ephemeral=True)
        channel = interaction.channel
        if not isinstance(channel, discord.Thread):
            message = "Use /mark inside a thread."
        else:
            _renamed, message = await mark_thread(channel, args)
        try:
            await interaction.followup.send(message, ephemeral=True)
        except Exception as exc:
            logger.debug("hermes-thread-mark: followup failed: %s", exc)

    slash_mark = discord.app_commands.describe(args=option_text)(slash_mark)
    command = discord.app_commands.Command(name="mark", description=description, callback=slash_mark)
    tree.add_command(command, override=True)
    if existing is None:
        # Loaded after connect (``plugins enable`` hot reload): the startup sync never saw /mark.
        _schedule_upsert(native, command)


def _schedule_upsert(native: Any, command: Any) -> None:
    """Create the one global ``/mark`` command on Discord without a full tree sync."""
    app_id = getattr(native, "application_id", None)
    http = getattr(native, "http", None)
    if not app_id or http is None:
        return

    async def _upsert() -> None:
        try:
            await http.upsert_global_command(app_id, command.to_dict(native.tree))
            logger.info("hermes-thread-mark: registered /mark with Discord")
        except Exception as exc:
            logger.warning("hermes-thread-mark: /mark registration with Discord failed: %s", exc)

    try:
        asyncio.get_running_loop().create_task(_upsert())
    except RuntimeError:
        logger.debug("hermes-thread-mark: no running loop for /mark registration")


def register(ctx: Any) -> None:
    ctx.register_command("mark", handle_text_command, DESCRIPTION, args_hint=ARGS_HINT)
    ctx.register_platform_handler("discord", install_native_command)