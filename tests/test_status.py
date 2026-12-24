"""Session status against a real session store. Only Jev, the Discord client and the clock are stand-ins."""

from __future__ import annotations

import asyncio
import importlib
import sqlite3
import threading
from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from test_mark import _session_store, plugin  # noqa: F401 -- fixture

NOW = 1_800_000_000.0
CALM = {"asks": 0.0, "waiting": 0.0, "outside": 0.0}


class Chats:
    """One profile's store, a worker on it, and the rows the gateway would write."""

    def __init__(self, module, tmp_path):
        package = module.__name__
        self.worker_module = importlib.import_module(f"{package}.worker")
        self.records = importlib.import_module(f"{package}.records").Records(tmp_path / "data")
        self.home, self.tmp_path = tmp_path / "home", tmp_path
        self.now, self.answers, self.asked, self.sent = NOW, dict(CALM), [], []
        self.store = _session_store(tmp_path, "chat", "Contract review")
        self.worker = self.worker_module.Worker(
            home=self.home, root=self.home, records=self.records, enabled=lambda: True, jev_key=lambda: "key",
            redact=lambda text: text, telegram_groups=lambda: frozenset({"-100"}), ask=self._ask,
            clock=lambda: self.now)
        self.reader = self.worker._read_only(self.home / "state.db")

    def _ask(self, text, key):
        self.asked.append(text)
        if isinstance(self.answers, Exception):
            raise self.answers
        return self.answers

    def sql(self, query, *values):
        with sqlite3.connect(self.home / "state.db") as db:
            return db.execute(query, values).lastrowid

    def add(self, session_id, title, source="local"):
        _session_store(self.tmp_path, session_id, title, source=source).close()

    def reply(self, text, session_id="chat"):
        self.now += 1
        return self.sql("INSERT INTO messages (session_id, role, content, timestamp) VALUES (?, 'assistant', ?, ?)",
                        session_id, text, self.now)

    def turn(self, status, outcome=None, principal="uid:1000", mark=0, session_id="chat"):
        self.sql("UPDATE session_admissions SET status = 'terminal', outcome = 'completed'"
                 " WHERE status != 'terminal' AND target_session_id = ?", session_id)
        self.now += 1
        name = f"a{self.now}"
        self.sql("INSERT INTO session_admissions (admission_id, request_id, principal_id, target_session_id,"
                 " lineage_json, payload_json, payload_digest, intent, status, outcome, owner_epoch, generation,"
                 " transcript_mark) VALUES (?, ?, ?, ?, '[]', '{}', '', 'queue', ?, ?, 1, 1, ?)",
                 name, name, principal, session_id, status, outcome, mark)

    def pass_(self, runner=None):
        self.worker.sweep(self.reader, runner, self.store)

    def title(self, session_id="chat"):
        self.pass_()
        return self.store.sessions.get_title(session_id)

    def pinned(self, session_id="chat"):
        return bool(self.reader.execute("SELECT pinned FROM sessions WHERE id = ?", (session_id,)).fetchone()[0])


@pytest.fixture
def chats(plugin, tmp_path):  # noqa: F811
    made = Chats(plugin.module, tmp_path)
    yield made
    made.reader.close()
    made.records.close()
    made.store.close()


def test_a_chat_moves_through_its_states(chats):
    chats.turn("started")
    assert chats.title() == "⏳ Contract review"
    chats.reply("## Decisions\n\nApproved?")
    chats.turn("terminal", "completed")
    assert chats.title() == "✋ Contract review"
    assert chats.pinned()
    chats.turn("started")  # the person answered
    assert chats.title() == "⏳ Contract review"
    assert not chats.pinned()
    chats.reply("✅ Sent and verified.")
    chats.turn("terminal", "completed")
    assert chats.title() == "✅ Contract review"
    assert not chats.pinned()


@pytest.mark.parametrize("reply, answers, status", [
    ("⏳ Nothing needs you.\n\n✋ is only mentioned here.", CALM, "⏳"),
    ("Merged.\n\n**Waiting on**: the build. Expected: minutes.", CALM, "⏳"),
    ("**✋ Call the insurer** before 10 PM.", CALM, "✋"),
    ("Operation interrupted: waiting for model response (4.2s elapsed).", CALM, "⚠️"),
    ("Which one do you want?", {**CALM, "asks": 0.8}, "✋"),
    ("I would pick the first.", {**CALM, "asks": 0.79}, "👀"),
    ("The build runs now.", {**CALM, "waiting": 0.5}, "⏳"),
])
def test_status_of_a_reply(chats, reply, answers, status):
    chats.answers = answers
    chats.reply(reply)
    assert chats.title() == f"{status} Contract review"


def test_an_answer_stays_pinned_until_opened_or_a_day_old(chats):
    chats.reply("The show rate is 41%.")
    assert chats.title() == "👀 Contract review"
    assert chats.pinned()
    chats.sql("UPDATE sessions SET last_read_at = ? WHERE id = 'chat'", chats.now + 1)
    assert chats.title() == "👀 Contract review"
    assert not chats.pinned()
    chats.reply("And 43% last week.")
    chats.pass_()
    assert chats.pinned()
    chats.now += 86400
    chats.pass_()
    assert not chats.pinned()


def test_the_persons_own_pins_are_theirs(chats):
    chats.store.sessions.set_pinned("chat", True)
    chats.reply("✅ Done.")
    chats.pass_()
    assert chats.pinned()
    chats.add("other", "Lease")
    chats.reply("Approved?", "other")
    chats.pass_()
    assert chats.pinned("other")
    chats.store.sessions.set_pinned("other", False)  # they unpin a chat that still needs them
    chats.pass_()
    chats.pass_()
    assert not chats.pinned("other")


def test_background_wakes_change_nothing_until_they_say_something(chats):
    chats.reply("✅ Done.")
    chats.pass_()
    chats.turn("started", principal="automation:agent:main:local")
    assert chats.title() == "✅ Contract review"
    chats.reply("[SILENT]")
    assert chats.title() == "✅ Contract review"
    chats.reply("Approved?")
    assert chats.title() == "✋ Contract review"


def test_a_stopped_turn_shows_until_the_next_reply(chats):
    last = chats.reply("✅ Done.")
    chats.turn("terminal", "interrupted", mark=last)
    assert chats.title() == "⚠️ Contract review"
    chats.reply("✅ Done again.")
    assert chats.title() == "✅ Contract review"


def test_an_open_approval_needs_the_person(chats):
    chats.turn("started")
    chats.worker.prompt_opened(session_id="chat", prompt_id="p1", kind="approval")
    assert chats.title() == "✋ Contract review"
    chats.worker.prompt_settled(session_id="chat", prompt_id="p1", reason="settled")
    assert chats.title() == "⏳ Contract review"


def _watch(chats, kind, state="watching"):
    folder = chats.home / "plugin-data" / "agent-plugin-hermes-watchers-1"
    folder.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(folder / "watches.sqlite3") as db:
        db.execute("CREATE TABLE IF NOT EXISTS watches (session_key, session_id, owner_session, condition, state)")
        db.execute("DELETE FROM watches")
        db.execute("INSERT INTO watches VALUES ('', 'chat', 'chat', ?, ?)", (f'{{"kind": "{kind}"}}', state))


def test_outside_waits_set_and_clear_themselves(chats):
    chats.store.sessions.set_title("chat", "⏱️ Contract review")  # set by hand before session status existed
    chats.reply("✅ Sent.")
    _watch(chats, "gmail_query")
    assert chats.title() == "⏱️✅ Contract review"
    _watch(chats, "gmail_query", "finished")
    assert chats.title() == "✅ Contract review"
    _watch(chats, "clock")
    assert chats.title() == "✅ Contract review"
    chats.answers = {**CALM, "outside": 0.95}
    chats.reply("⏳ Nothing needs you.\n\n**Waiting on**: the vendor's reply.")
    assert chats.title() == "⏱️⏳ Contract review"
    chats.answers = {**CALM, "outside": 0.94}
    chats.reply("⏳ Nothing needs you.\n\n**Waiting on**: the review.")
    assert chats.title() == "⏳ Contract review"


def test_a_reply_with_a_clear_status_and_no_wait_is_not_sent_to_jev(chats):
    chats.reply("✅ Your poster is printed.")
    chats.pass_()
    assert chats.asked == []


def test_jev_down_shows_an_answer_to_read_and_asks_again_later(chats):
    chats.answers = RuntimeError("down")
    chats.reply("Which one do you want?")
    assert chats.title() == "👀 Contract review"
    chats.pass_()
    assert len(chats.asked) == 1
    chats.now += 60
    chats.answers = {**CALM, "asks": 0.9}
    assert chats.title() == "✋ Contract review"


def test_mark_and_status_share_a_title(chats, plugin, monkeypatch):  # noqa: F811
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))

    def mark(args):
        return asyncio.run(plugin.module.mark_session_title(args, "chat", chats.records))

    _watch(chats, "sms")
    chats.reply("Approved?")
    assert chats.title() == "⏱️✋ Contract review"
    assert mark("").startswith("No marks on this chat.")
    assert mark("top wait") == "Marks: 🔺 top, ⏱️ wait"
    assert chats.title() == "🔺⏱️✋ Contract review"
    _watch(chats, "sms", "finished")
    assert chats.title() == "🔺⏱️✋ Contract review"  # their own mark outlives the watch
    assert mark("clear") == "No marks on this chat."
    assert chats.title() == "✋ Contract review"


def test_a_rename_keeps_its_words_and_its_provenance(chats):
    from persistence.conversation.sessions import TitleSource

    chats.add("auto", None)
    chats.store.sessions.set_auto_title("auto", "Lease question", source=TitleSource.DERIVED)
    chats.reply("✅ Done.", "auto")
    assert chats.title("auto") == "✅ Lease question"
    # An automatic title can still replace the derived one, and gets the status again.
    assert chats.store.sessions.set_auto_title("auto", "Lease renewal terms", source=TitleSource.LLM)
    assert chats.title("auto") == "✅ Lease renewal terms"
    chats.store.sessions.set_title("auto", "⚠️ My lease")
    assert chats.title("auto") == "✅⚠️ My lease"


def test_a_name_another_chat_holds_and_a_name_at_the_limit(chats):
    chats.add("holder", "✅ Contract review")
    chats.add("long", "x" * 100)
    chats.reply("✅ Done.")
    chats.reply("✅ Done.", "long")
    title = chats.title()
    assert title.startswith("✅ Contract review") and title != "✅ Contract review"
    assert chats.title("long") == "x" * 100


def test_only_the_persons_open_chats(chats):
    for session_id, source in (("job", "cron"), ("child", "subagent"), ("slack", "slack")):
        chats.add(session_id, session_id, source=source)
        chats.reply("Approved?", session_id)
    chats.add("group", "Family", source="telegram")
    chats.sql("UPDATE sessions SET chat_type = 'group', chat_id = '-200' WHERE id = 'group'")
    chats.reply("Approved?", "group")
    chats.store.sessions.set_archived("chat", True)
    chats.reply("Approved?")
    chats.pass_()
    assert {i: chats.store.sessions.get_title(i) for i in ("job", "child", "slack", "group", "chat")} == {
        "job": "job", "child": "child", "slack": "slack", "group": "Family", "chat": "Contract review"}


def test_a_question_older_than_90_days_is_not_pinned(chats):
    chats.reply("Approved?")
    chats.now += 90 * 86400
    assert chats.title() == "✋ Contract review"
    assert not chats.pinned()


def test_switching_off_takes_back_only_what_it_added(chats):
    chats.store.sessions.set_title("chat", "🔺 Contract review")
    chats.add("mine", "⏱️ Lease")
    chats.records.change("mine", manual_wait=True)
    _watch(chats, "sms")
    chats.reply("Approved?")
    chats.reply("✅ Done.", "mine")
    chats.add("found", "⏱️ Prenup")
    chats.answers = {**CALM, "outside": 0.99}
    chats.reply("✅ Sent, waiting for the lawyer.", "found")
    assert chats.title() == "🔺⏱️✋ Contract review"
    assert chats.store.sessions.get_title("found") == "⏱️✅ Prenup"
    chats.worker.restore(chats.reader, chats.store)
    assert chats.store.sessions.get_title("chat") == "🔺 Contract review"
    assert not chats.pinned()
    assert chats.store.sessions.get_title("mine") == "⏱️ Lease"
    assert chats.store.sessions.get_title("found") == "⏱️ Prenup"
    assert chats.records.all() == {}


class Thread:
    archived = False

    def __init__(self, name):
        self.id, self.name = 777, name


@pytest.fixture
def discord_chat(chats, monkeypatch):
    """A Discord thread's chat, the real rename bookkeeping of the adapter, and a loop that runs the renames."""
    from gateway.platforms.base import utf16_len
    from plugins.platforms.discord.adapter_thread_titles import SemanticThreadRenames

    chats.add("thread", "Weekly report", source="discord")
    key = "agent:main:discord:thread:777:777"
    chats.sql("UPDATE sessions SET session_key = ?, chat_id = '777' WHERE id = 'thread'", key)
    chats.sql("INSERT INTO gateway_routing (scope, session_key, entry_json, updated_at) VALUES ('', ?, ?, 1)", key,
              '{"session_id": "thread", "session_key": "%s", "created_at": "2026-12-24T00:00:00",'
              ' "updated_at": "2026-12-24T00:00:00", "platform": "discord", "origin": {"platform": "discord",'
              ' "chat_id": "777", "chat_type": "thread", "thread_id": "777"}}' % key)
    thread = Thread("Please write the weekly report for")
    names, accept = [], SimpleNamespace(value=True)

    async def rename_thread(thread_id, name):
        assert (thread_id, utf16_len(name) <= 80) == ("777", True)
        if accept.value:
            thread.name = name
            names.append(name)
        return accept.value

    adapter = SimpleNamespace(_client=SimpleNamespace(get_channel=lambda _id: thread), rename_thread=rename_thread,
                              _semantic_thread_renames=SemanticThreadRenames())
    loop = asyncio.new_event_loop()
    runner_thread = threading.Thread(target=loop.run_forever)
    runner_thread.start()
    runner = SimpleNamespace(_gateway_loop=loop, _restored_source=lambda entry: entry.origin,
                             _delivery_adapter_for=lambda source: adapter)

    def settle():
        chats.pass_(runner)
        for _, future in list(chats.worker._renames.values()):
            assert isinstance(future, Future)
            future.exception(timeout=5)
        chats.pass_(runner)

    yield SimpleNamespace(settle=settle, names=names, accept=accept, thread=thread, adapter=adapter)
    loop.call_soon_threadsafe(loop.stop)
    runner_thread.join()
    loop.close()


def test_a_discord_thread_follows_the_title_but_not_each_working_turn(chats, discord_chat):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    assert discord_chat.names == ["✋ Weekly report"]
    chats.turn("started", session_id="thread")
    discord_chat.settle()
    assert chats.store.sessions.get_title("thread") == "⏳ Weekly report"
    chats.reply("✅ Posted.", "thread")
    chats.turn("terminal", "completed", session_id="thread")
    discord_chat.settle()
    assert discord_chat.names == ["✋ Weekly report", "✅ Weekly report"]
    # The agent's cached prompt keeps the name it started with.
    assert discord_chat.adapter._semantic_thread_renames.display_name("777", discord_chat.thread.name) == (
        "Please write the weekly report for")


def test_a_refused_discord_rename_is_tried_again_later(chats, discord_chat):
    discord_chat.accept.value = False
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.accept.value = True
    discord_chat.settle()
    assert discord_chat.names == []
    chats.now += 600
    discord_chat.settle()
    assert discord_chat.names == ["✋ Weekly report"]


def test_an_archived_discord_thread_stays_closed(chats, discord_chat):
    discord_chat.thread.archived = True
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    assert discord_chat.names == []
    assert chats.store.sessions.get_title("thread") == "✋ Weekly report"


def test_off_by_default(plugin):  # noqa: F811
    assert not any(t.name == "session-status" for t in threading.enumerate())
    assert not list((plugin.manager.owner_home / "plugin-data").glob("*mark*/status.sqlite3"))
