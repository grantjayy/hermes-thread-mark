"""hermes-thread-mark through native discovery and the host's real plugin command dispatch.

Only the session store's location and the gateway runner around the dispatch are set up here.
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

PACKAGE = Path(__file__).resolve().parents[1]
FILES = ("__init__.py", "judge.py", "notify.py", "records.py", "titles.py", "worker.py", "plugin.yaml", "requirements.txt", "README.md")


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


def _session_store(tmp_path, session_id, title=None, source="local"):
    from persistence.conversation.sessions import NewSession
    from persistence_assembly import open_persistence, profile_scope

    store = open_persistence(profile_scope(home=tmp_path / "home"))
    store.sessions.create(NewSession(session_id=session_id, source=source, user_id="owner",
                                     chat_id=f"chat-{session_id}", chat_type="dm"))
    if title:
        store.sessions.set_title(session_id, title)
    return store


def test_title_format():
    from importlib.util import module_from_spec, spec_from_file_location

    spec = spec_from_file_location("titles", PACKAGE / "titles.py")
    t = module_from_spec(spec)
    spec.loader.exec_module(t)
    # Marks keep a fixed order, touch each other and come before the status.
    assert t.compose_title({"repeat", "top"}, "✋", "Fix the build") == "🔺🔁✋ Fix the build"
    assert t.compose_title((), "", "Fix the build") == "Fix the build"
    assert t.compose_title((), "✅", "⚠️ Alerts") == "✅⚠️ Alerts"
    # Titles written with a space after each mark, and a bare stopwatch, still read the same.
    assert t.split_title("⏱ 🔺 Fix") == (["wait", "top"], "", "Fix")
    assert t.split_title("⏱️✋ Fix", ours=("✋",)) == (["wait"], "✋", "Fix")
    # An emoji the person typed is part of their title.
    assert t.split_title("⚠️ Alerts", ours=("✅",)) == ([], "", "⚠️ Alerts")


def test_registers_one_mid_turn_command_and_no_platform_handler(plugin):
    assert plugin.entry["busy_policy"] == "dispatch"
    assert plugin.entry["args_hint"] == plugin.module.ARGS_HINT
    assert not hasattr(plugin.module, "install_native_command")


def test_app_chat_marks_the_hermes_title(plugin, tmp_path, monkeypatch):
    import gateway.run as gateway_run
    from hermes_cli.plugin_command_dispatch import invoke_plugin_command

    store = _session_store(tmp_path, "app-chat", "Fix the build")
    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=store))
    handler = plugin.entry["handler"]

    def mark(args, session_id="app-chat"):
        return asyncio.run(invoke_plugin_command(handler, args, source=None, session_id=session_id,
                                                 session_key="key", platform="local"))

    assert mark("top wait") == "Marks: 🔺 top, ⏱️ wait"
    assert store.sessions.get_title("app-chat") == "🔺⏱️ Fix the build"
    assert mark("wait") == "Marks: 🔺 top"
    assert mark("").startswith("Marks: 🔺 top\nUsage:")
    assert mark("urgent").startswith("Usage:")
    # Without session status nothing would ever take the ✅ off again.
    assert mark("low done").startswith("Could not set ✅")
    assert store.sessions.get_title("app-chat") == "🔺 Fix the build"
    assert mark("clear") == "No marks on this chat."
    assert store.sessions.get_title("app-chat") == "Fix the build"
    # The mark is a user rename: an automatic title never replaces it afterwards.
    assert str(getattr(store.sessions.get_title_source("app-chat"), "value", "")) == "user"

    # An untitled chat takes the marks alone, and clearing them leaves it untitled again.
    _session_store(tmp_path, "untitled").close()
    assert mark("wait", "untitled") == "Marks: ⏱️ wait"
    assert store.sessions.get_title("untitled") == "⏱️"
    assert mark("wait", "untitled") == "No marks on this chat."
    assert store.sessions.get_title("untitled") is None

    # A title another chat holds is refused without a change.
    _session_store(tmp_path, "other", "🔺 Fix the build").close()
    assert mark("top").startswith("Could not change the chat title")
    assert store.sessions.get_title("app-chat") == "Fix the build"
    # A title past the store's length limit is refused without a change.
    _session_store(tmp_path, "long", "x" * 99).close()
    assert mark("top", "long").startswith("Could not change the chat title")

    assert mark("top", "") == "Could not find this chat's session."
    store.close()


def test_discord_mark_changes_only_the_hermes_title(plugin, tmp_path, monkeypatch):
    """Typed or picked in a Discord thread, /mark goes through gateway plugin dispatch and never
    renames the thread."""
    import gateway.run as gateway_run
    from gateway.config import Platform
    from gateway.platforms.base import MessageEvent
    from gateway.run import GatewayRunner
    from gateway.session import SessionSource

    store = _session_store(tmp_path, "discord-chat", "Weekly report", source="discord")
    source = SessionSource(platform=Platform.DISCORD, chat_id="777", chat_type="thread", thread_id="777", user_id="42")
    runner = object.__new__(GatewayRunner)
    runner._draining = False
    runner.adapters = {}
    runner.config = type("Config", (), {"quick_commands": {}, "get_connected_platforms": lambda self: []})()
    runner.session_store = None
    monkeypatch.setattr(runner, "_check_slash_access", lambda *args: None)
    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=store))
    entry = SimpleNamespace(session_id="discord-chat", session_key="agent:main:discord:thread:777",
                            created_at=None, updated_at=None)
    event = MessageEvent(text="/mark repeat top", source=source)
    reply = asyncio.run(runner._hm_run_plugin_handler(plugin.entry["handler"], event, source, entry))
    assert reply == "Marks: 🔺 top, 🔁 repeat"
    assert store.sessions.get_title("discord-chat") == "🔺🔁 Weekly report"
    store.close()


def test_gateway_coupling_names_exist():
    """The plugin reads these internals; a rename upstream must fail here, not in a chat."""
    import inspect

    import gateway.run as gateway_run
    from hermes_cli.plugins_context import PluginContext

    assert callable(gateway_run._gateway_runner_ref)
    assert "busy_policy" in inspect.signature(PluginContext.register_command).parameters
