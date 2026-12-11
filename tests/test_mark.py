"""hermes-thread-mark through native discovery, the real Discord adapter tree and gateway dispatch.

Only Discord's network side is faked: thread objects, the interaction and the REST client.
"""

from __future__ import annotations

import asyncio
import importlib
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

os.environ.setdefault("HERMES_DISABLE_LAZY_INSTALLS", "1")

import discord  # noqa: E402
from discord.ext import commands  # noqa: E402

PACKAGE = Path(__file__).resolve().parents[1]
FILES = ("__init__.py", "plugin.yaml", "requirements.txt", "README.md")


class FakeThread(discord.Thread):
    """A discord.Thread whose edit records the rename instead of calling Discord."""

    __slots__ = ("edits", "fail")

    def __init__(self, thread_id: int, name: str, fail: BaseException | None = None):
        self.id = thread_id
        self.name = name
        self.edits = []
        self.fail = fail

    async def edit(self, *, name=None, reason=None, **_kwargs):
        if self.fail is not None:
            raise self.fail
        self.edits.append(name)
        self.name = name
        return self


@pytest.fixture
def plugin(tmp_path, monkeypatch):
    """Stage the package into a profile home and load it through native discovery."""
    home = tmp_path / "home"
    target = home / "plugins" / "hermes-thread-mark"
    target.mkdir(parents=True)
    for name in FILES:
        (target / name).write_bytes((PACKAGE / name).read_bytes())
    (home / "config.yaml").write_text(yaml.safe_dump({"plugins": {"enabled": ["hermes-thread-mark"]}}))
    monkeypatch.setenv("HERMES_HOME", str(home))
    from hermes_cli.plugins import discover_plugins, get_plugin_commands, get_plugin_manager

    discover_plugins(force=True)
    entry = get_plugin_commands()["mark"]
    module = importlib.import_module(entry["handler"].__module__)
    module._locks.clear()
    return SimpleNamespace(module=module, entry=entry, manager=get_plugin_manager())


def test_toggle_rules(plugin):
    m = plugin.module
    assert m.apply_args("Fix the build", ["top"]) == "🔺 Fix the build"
    assert m.apply_args("🔺 Fix the build", ["top"]) == "Fix the build"
    # Agglutinative, fixed order regardless of command order.
    assert m.apply_args("🔺 Fix", ["repeat", "low"]) == "🔺 🐌 🔁 Fix"
    assert m.apply_args("🔁 Fix", ["wait"]) == "⏱️ 🔁 Fix"
    assert m.apply_args("🔺 🐌 ⏱️ 🔁 Fix", ["clear"]) == "Fix"
    assert m.apply_args("🔁 Fix", ["computer", "top"]) == "🔺 🔁 💻 Fix"
    assert m.apply_args("💻 Fix", ["computer"]) == "Fix"
    assert m.apply_args("Fix", ["clear", "low"]) == "🐌 Fix"
    # Bare stopwatch without the variation selector, and missing spaces, still parse.
    assert m.split_name("⏱🔺Fix") == (["wait", "top"], "Fix")
    assert m.parse_args("TOP, wait") == ["top", "wait"]
    assert m.parse_args("urgent") is None
    long = m.apply_args("x" * 100, ["top", "repeat"])
    assert len(long.encode("utf-16-le")) // 2 <= 100 and long.startswith("🔺 🔁 x")


def test_native_slash_answers_without_dispatch(plugin, monkeypatch):
    from gateway.config import PlatformConfig
    from plugins.platforms.discord.adapter import DiscordAdapter

    adapter = DiscordAdapter(PlatformConfig(enabled=True, token="synthetic-discord"))
    client = commands.Bot(command_prefix="!", intents=discord.Intents.none())
    adapter._client = client
    adapter._register_slash_commands()
    before = client.tree.get_command("mark")
    assert before is not None, "register_command must put /mark in the picker"
    payload = before.to_dict(client.tree)
    adapter._wire_plugin_handlers(client)
    command = client.tree.get_command("mark")
    assert command.callback.__module__ == plugin.module.__name__
    assert command.to_dict(client.tree) == payload, "the swap must not change the synced payload"

    authorized = []

    async def allow(interaction, text):
        authorized.append(text)
        return True

    monkeypatch.setattr(adapter, "_check_slash_authorization", allow)
    dispatched = []
    monkeypatch.setattr(adapter, "handle_message", lambda event: dispatched.append(event))
    sent = []
    thread = FakeThread(1, "Deploy the fix")
    interaction = SimpleNamespace(
        channel=thread,
        response=SimpleNamespace(defer=lambda **kw: asyncio.sleep(0)),
        followup=SimpleNamespace(send=lambda text, **kw: asyncio.sleep(0, sent.append((text, kw)))),
    )
    asyncio.run(command.callback(interaction, args="top wait"))
    assert thread.name == "🔺 ⏱️ Deploy the fix"
    assert authorized == ["/mark top wait"]
    assert dispatched == [], "the interaction must not enter gateway message dispatch"
    assert sent and sent[-1][1] == {"ephemeral": True}

    # Rate limit answers at once instead of waiting ten minutes.
    limited = FakeThread(2, "Other", fail=discord.RateLimited(500.0))
    interaction.channel = limited
    asyncio.run(command.callback(interaction, args="low"))
    assert limited.name == "Other" and "2 renames" in sent[-1][0]

    async def deny(interaction, text):
        return False

    monkeypatch.setattr(adapter, "_check_slash_authorization", deny)
    denied = FakeThread(3, "Private")
    interaction.channel = denied
    asyncio.run(command.callback(interaction, args="top"))
    assert denied.edits == []


def test_late_load_creates_the_command(plugin):
    calls = []

    async def upsert(app_id, payload):
        calls.append((app_id, payload["name"]))

    tree = commands.Bot(command_prefix="!", intents=discord.Intents.none()).tree
    native = SimpleNamespace(tree=tree, application_id=99, http=SimpleNamespace(upsert_global_command=upsert))

    async def run():
        plugin.module.install_native_command(native, SimpleNamespace())
        await asyncio.sleep(0)
        await asyncio.sleep(0)

    asyncio.run(run())
    assert calls == [(99, "mark")]


def test_typed_text_renames_through_gateway_dispatch(plugin, monkeypatch):
    import gateway.run as gateway_run
    from gateway.config import Platform
    from gateway.platforms.base import MessageEvent
    from gateway.run import GatewayRunner
    from gateway.session import SessionSource

    thread = FakeThread(777, "🔁 Weekly report")
    adapter = SimpleNamespace(_client=SimpleNamespace(get_channel=lambda cid: thread if cid == 777 else None))
    runner = object.__new__(GatewayRunner)
    runner._draining = False
    runner.adapters = {Platform.DISCORD: adapter}
    runner.config = type("Config", (), {"quick_commands": {}, "get_connected_platforms": lambda self: []})()
    runner.session_store = None
    monkeypatch.setattr(runner, "_check_slash_access", lambda *args: None)
    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: runner)
    source = SessionSource(platform=Platform.DISCORD, chat_id="777", chat_type="thread", thread_id="777", user_id="42")
    event = MessageEvent(text="/mark repeat top", source=source)
    result = asyncio.run(runner._hm_dispatch_quick_and_plugin_commands(event, source, "mark"))
    assert result == (True, None, "mark")
    assert thread.name == "🔺 Weekly report"

    bad = MessageEvent(text="/mark urgent", source=source)
    handled, reply, _ = asyncio.run(runner._hm_dispatch_quick_and_plugin_commands(bad, source, "mark"))
    assert handled and reply.startswith("Usage:")
    assert thread.name == "🔺 Weekly report"


def test_gateway_coupling_names_exist():
    """The plugin reads these internals; a rename upstream must fail here, not in Discord."""
    import gateway.run as gateway_run
    from plugins.platforms.discord.adapter import DiscordAdapter

    assert callable(gateway_run._gateway_runner_ref)
    assert hasattr(DiscordAdapter, "_check_slash_authorization")
    assert hasattr(DiscordAdapter, "_wire_plugin_handlers")
    assert "_profile_adapters" in Path(gateway_run.__file__).read_text()
