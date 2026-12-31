"""Session status against a real session store. Only Jev, the Discord client and the clock are stand-ins."""

from __future__ import annotations

import asyncio
import importlib
import json
import sqlite3
import threading
import time
from concurrent.futures import Future
from datetime import UTC, datetime
from itertools import count
from types import SimpleNamespace

import pytest
from aiohttp import ClientConnectorError, ConnectionTimeoutError
from discord import MessageType

from test_mark import _session_store, plugin  # noqa: F401 -- fixture

NOW = 1_800_000_000.0
CALM = {"asks": 0.0, "outside": 0.0}
ANSWER = "⏳ Nothing needs you.\n\nYes, it also fits large audits.\n\n**Waiting on**: the replay. Expected: an hour."

LATER_ANSWERS = ("✅ Yes, it is on.\n\n**Waiting on**: the check. Expected: Monday in 3 days.",
                 "No, Sam has not replied.", "✅ On since noon.")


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
            home=self.home, root=self.home, records=self.records, enabled=self._enabled, jev_key=lambda: "key",
            redact=lambda text: text, ask=self._ask,
            clock=lambda: self.now)
        self.reader = self.worker._read_only(self.home / "state.db")
        self.on, self.open, self.during_jev = True, {}, None
        self.messages = []  # what was sent together with a reply, to find out whether that reply answers it
        self.groups = {"-100"}

    def _ask(self, text, key, message=""):
        if message:
            self.messages.append(message)
            return {"wants_answer": float("?" in message), "answers": float(text in (ANSWER, *LATER_ANSWERS))}
        self.asked.append(text)
        if self.during_jev:
            self.during_jev()
        if isinstance(self.answers, Exception):
            raise self.answers
        return self.answers

    def sql(self, query, *values):
        with sqlite3.connect(self.home / "state.db") as db:
            return db.execute(query, values).lastrowid

    def sql_one(self, query):
        with sqlite3.connect(self.home / "state.db") as db:
            return db.execute(query).fetchone()[0]

    def add(self, session_id, title, source="local"):
        _session_store(self.tmp_path, session_id, title, source=source).close()

    def reply(self, text, session_id="chat", **columns):
        self.now += 1
        columns = {"session_id": session_id, "role": "assistant", "content": text, "timestamp": self.now, **columns}
        return self.sql(f"INSERT INTO messages ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})",
                        *columns.values())

    def turn(self, status, outcome=None, principal="uid:1000", mark=0, session_id="chat"):
        self.sql("UPDATE session_admissions SET status = 'terminal', outcome = 'completed'"
                 " WHERE status != 'terminal' AND target_session_id = ?", session_id)
        self.now += 1
        name = f"a{self.now}"
        self.sql("INSERT INTO session_admissions (admission_id, request_id, principal_id, target_session_id,"
                 " lineage_json, payload_json, payload_digest, intent, status, outcome, owner_epoch, generation,"
                 " transcript_mark) VALUES (?, ?, ?, ?, '[]', '{}', '', 'queue', ?, ?, 1, 1, ?)",
                 name, name, principal, session_id, status, outcome, mark)

    def says(self, text, *replies, session_id="chat", root="chat", **payload):
        """A whole turn: a message to the chat, from the person unless the *payload* says otherwise, and the replies."""
        mark = self.reader.execute("SELECT COALESCE(MAX(id), 0) FROM messages").fetchone()[0]
        self.turn("started", mark=mark, session_id=root)
        self.sql("UPDATE session_admissions SET payload_json = ?, generation = 1 + (SELECT MAX(generation) FROM"
                 " session_admissions) WHERE status = 'started' AND target_session_id = ?",
                 json.dumps({"text": text, **payload}), root)
        self.now += 1
        request = self.sql_one("SELECT request_id FROM session_admissions ORDER BY seq DESC LIMIT 1")
        self.sql("INSERT INTO messages (session_id, role, content, timestamp, display_metadata) VALUES"
                 " (?, 'user', ?, ?, ?)", session_id, text, self.now, json.dumps({"submission_id": request}))
        for reply in replies:
            self.reply(reply, session_id)
        self.turn_ends(root)

    def turn_ends(self, root="chat"):
        self.sql("UPDATE session_admissions SET status = 'terminal', outcome = 'completed'"
                 " WHERE status != 'terminal' AND target_session_id = ?", root)

    def served(self, runner=None):
        live = {owner: SimpleNamespace(controls=SimpleNamespace(waiting_kinds=lambda kinds=kinds: kinds),
                                       event_stream=None) for owner, kinds in self.open.items()}
        return self.worker_module.Served(runner, SimpleNamespace(sessions=live), self.store)

    def pass_(self, runner=None):
        self.worker.sweep(self.reader, self.served(runner))

    def off(self, runner=None):
        self.on = False
        self.worker.restore(self.reader, self.served(runner))

    def title(self, session_id="chat"):
        self.pass_()
        return self.store.sessions.get_title(session_id)

    def _enabled(self, group):
        return self.on and (not group or group in self.groups)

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
    assert chats.pinned()


@pytest.mark.parametrize("reply, answers, status", [
    ("⏳ Nothing needs you.\n\n✋ is only mentioned here.", CALM, "⏳"),
    ("Merged.\n\n**Waiting on**: the build. Expected: minutes.", CALM, "⏳"),
    ("**✋ Call the insurer** before 10 PM.", CALM, "✋"),
    ("Operation interrupted: waiting for model response (4.2s elapsed).", CALM, "⚠️"),
    ("Which one do you want?", {**CALM, "asks": 0.8}, "✋"),
    ("I would pick the first.", {**CALM, "asks": 0.79}, "✅"),
    ("The kit costs $11,000. I scheduled a price check for the 5th of each month.", CALM, "✅"),
    ("⚠️ No reply: session storage was busy. Some tools may have run.", {**CALM, "asks": 0.9}, "⚠️"),
    ("⏳ Nothing needs you.\n\n**Waiting on**: the trial. Expected: 3 days.", CALM, "⏱️✅"),
    ("Merged.\n\n**Waiting on**: Monday's comparison. Expected: days.", CALM, "⏱️✅"),
    # A question counts also when the reply ends in a waiting line, or says first that it needs nothing.
    ("I still need your yes or no.\n\n**Waiting on**: the test. Expected: 2 hours.", {**CALM, "asks": 0.9}, "✋"),
    ("I still need your yes or no.\n\n**Waiting on**: the builds. Expected: days.", {**CALM, "asks": 0.9}, "✋"),
    ("⏳ Nothing needs you.\n\n## Decisions\n\nApproved?", CALM, "✋"),
    # Only that opening line overrules Jev: the agent said that nothing is asked, whatever the notes below sound like.
    ("⏳ Nothing needs you.\n\nThe call to the plumber is yours. Tell me once it is done.\n\n**Waiting on**: the build. Expected: hours.",
     {**CALM, "asks": 0.9}, "⏳"),
    ("⏳ Nothing needs you.\n\nThe call to the plumber is yours.\n\n**Waiting on**: the trial. Expected: 3 days.",
     {**CALM, "asks": 0.9}, "⏱️✅"),
    ("⏳ Nothing needs you, except your yes or no on the index.", {**CALM, "asks": 0.9}, "✋"),
    ("⏳ Build in progress.\n✋ Can I release it?\n\n**Waiting on**: the check. Expected: 20 minutes.", CALM, "✋"),
    ("⏳ Running.\n\n**Waiting on**: the build. Expected: 20 minutes.\n**Waiting on**: the vendor. Expected: 3 days.",
     CALM, "⏳"),
    ("⏳ Running.\n\n**Waiting on**: the vendor. Expected: 3 days.\n**Waiting on**: the build.", CALM, "⏳"),
    ("⏳ Sent.\n\n**Waiting on**: the bank. Expected: 3 days.\n**Waiting on**: the vendor. Expected: days.", CALM, "⏱️✅"),
    ("⏳ Nothing needs you.\n\n## Decisions\n\nNone open for you.", CALM, "⏳"),
    ("⏳ Sent.\n\n**Waiting on** the check. Expected: 3 days.", CALM, "⏱️✅"),
    ("⏳ Sent.\n\n- **Waiting on external work:** keep it open.\n\n**Waiting on**: the check. Expected: 3 days.", CALM, "⏱️✅"),
    # An emoji key is no request. Behind an opening ✅ Jev says whether a line with ✋ is one.
    ("✅ Fixed.\n\n- **⏳:** it works.\n- **✋:** it needs you.", CALM, "✅"),
    ("✅ Sent.\n\n✋ Call the insurer before 10 PM.", {**CALM, "asks": 0.9}, "✋"),
    ("✅ Sent.\n\n✋ Shall I call the insurer?", CALM, "✋"),
])
def test_status_of_a_reply(chats, reply, answers, status):
    chats.answers = answers
    chats.reply(reply)
    assert chats.title() == f"{status} Contract review"


@pytest.mark.parametrize("expected, status", [
    # Phrased like real replies.
    ("20 minutes.", "⏳"), ("an hour or two.", "⏳"), ("1–2 hours.", "⏳"), ("10–12 hours.", "⏳"), ("hours", "⏳"),
    ("overnight.", "⏳"), ("9:05 AM Central today.", "⏳"), ("by 8 PM Central. I'll test it then.", "⏳"),
    ("hours, possibly tomorrow.", "⏳"), ("about an hour, and days for the vendor.", "⏳"),
    ("hours. Watch `w_1a2b` wakes me Tuesday at 9 AM Central if they do not answer.", "⏳"),
    ("January 15 at 6 PM.", "⏳"), ("Friday at 6 PM.", "⏳"), ("Fri at 6 PM.", "⏳"), ("2027-01-15, 18:00.", "⏳"), ("Jan. 15, late.", "⏳"),
    ("3 days for the vendor; 20 minutes for CI.", "⏳"), ("9 a.m. today.", "⏳"), ("unclear. Next check in 10 minutes.", "⏳"),
    ("unknown, as nobody has given a time.", "⏳"),
    ("days.", "✅"), ("3 days.", "✅"), ("1–2 business days.", "✅"), ("within a day.", "✅"), ("about 16 hours.", "✅"),
    ("up to 36 hours for the worker turns; the rest has no date yet.", "✅"), ("a 36-hour window.", "✅"),
    ("about 10:15 AM tomorrow.", "✅"), ("Tuesday morning.", "✅"), ("next check by December 23.", "✅"),
    ("3 days from today.", "✅"), ("24 hours and 15 minutes.", "✅"), ("2 days, 3 hours.", "✅"),
    ("3 days. I started it today.", "✅"), ("2027-02-18 at 9 AM Central.", "✅"), ("Feb 18 at noon.", "✅"),
    ("Feb. 18.", "✅"), ("Feb. 18 at noon. Scheduled today.", "✅"), ("next month.", "✅"), ("18 February.", "✅"), ("Friday, January 22.", "✅"), ("next Friday.", "✅"), ("Tue.", "✅"),
    ("Monday, during business hours.", "✅"), ("Sunday evening, about 2 days.", "✅"),
    ("days. Watch `w_1a2b` runs until January 4 at 9 AM Central.", "✅"),
])
@pytest.mark.parametrize("opening", ["⏳ Nothing needs you.\n\n", ""])
def test_only_a_wait_that_ends_today_shows_the_hourglass(chats, opening, expected, status):
    chats.now = datetime(2027, 1, 15, 12).timestamp()  # a Friday
    chats.reply(f"{opening}Done for now.\n\n**Waiting on**: the results. Expected: {expected}")
    assert chats.title() == f"{'⏱️' if status == '✅' else ''}{status} Contract review"
    assert not chats.pinned()


def test_a_reply_that_an_earlier_version_read_by_other_rules_is_read_again(chats):
    chats.reply("⏳ Nothing needs you.\n\n**Waiting on**: the trial. Expected: 3 days.")
    chats.pass_()
    chats.store.sessions.set_title("chat", "⏳ Contract review")
    shown = chats.records.get("chat").written._replace(title="⏳ Contract review", wanted="⏳ Contract review", status="⏳")
    chats.records.change("chat", marked="⏳", written=shown, pinned=False, pin_seen=False, pin_refused=False,
                         pin_about=f"⏳ False {chats.now}", answers={**CALM, "waiting": 1.0})
    chats.store.sessions.set_pinned("chat", False)
    asked = len(chats.asked)
    assert chats.title() == "⏱️✅ Contract review"
    assert not chats.pinned()
    assert len(chats.asked) == asked


@pytest.mark.parametrize("reply, status", [
    ("⏳ Nothing needs you.\n\n**Waiting on**: the review. Expected: hours.", "⚠️"),
    ("⏳ Nothing needs you.\n\n**Waiting on**: the trial. Expected: 3 days.", "⏱️✅"),
    ("Approved?", "✋"),
])
def test_a_reset_ends_the_work_that_a_chat_waited_for(chats, reply, status):
    chats.reply(reply)
    before = chats.title()
    chats.now += 5
    chats.sql("UPDATE sessions SET ended_at = ?, end_reason = 'ws_orphan_reap' WHERE id = 'chat'", chats.now)
    assert chats.title() == before
    chats.sql("UPDATE sessions SET end_reason = 'session_reset' WHERE id = 'chat'")
    assert chats.title() == f"{status} Contract review"
    chats.turn("started")  # the person goes on in the old chat
    assert chats.title() == "⏳ Contract review"
    chats.reply("⏳ Running.")
    chats.turn("terminal", "completed")
    assert chats.title() == "⏳ Contract review"


DAYS = "⏳ Nothing needs you.\n\n**Waiting on**: Monday's comparison. Expected: days."


def test_a_wait_for_another_day_shows_until_the_chat_goes_on(chats, mark):
    chats.reply(DAYS)
    assert chats.title() == "⏱️✅ Contract review"
    assert not chats.pinned()
    chats.now += 5 * 86400
    assert chats.title() == "⏱️✅ Contract review"
    assert not chats.pinned()
    chats.turn("started")
    assert chats.title() == "⏳ Contract review"
    chats.reply("✅ Compared.")
    chats.turn("terminal", "completed")
    assert chats.title() == "✅ Contract review"
    assert chats.pinned()
    mark("wait")
    chats.reply(DAYS)
    assert chats.title() == "⏱️✅ Contract review"
    chats.off()
    assert chats.store.sessions.get_title("chat") == "⏱️ Contract review"  # the person's own


def test_a_chat_that_the_earlier_version_showed_without_its_wait_gets_it(chats):
    chats.reply(DAYS)
    chats.pass_()
    title = "✅ Contract review"
    chats.store.sessions.set_title("chat", title)
    shown = chats.records.get("chat").written._replace(title=title, wanted=title)
    chats.records.change("chat", auto_wait=False, written=shown, pinned=True, pin_seen=True)
    chats.store.sessions.set_pinned("chat", True)
    asked = len(chats.asked)
    assert chats.title() == "⏱️✅ Contract review"
    assert not chats.pinned()
    assert len(chats.asked) == asked
    chats.off()
    assert chats.store.sessions.get_title("chat") == "Contract review"



@pytest.mark.parametrize("reply, shown, edit, pinned", [
    ("Approved?", "✋ Contract review", "Contract review", True),
    ("Approved?", "✋ Contract review", "⏱️✅ Contract review", False),
    ("Approved?", "✋ Contract review", "✅ Contract review", False),
    ("✅ Sent.", "✅ Contract review", "Bid", True),
    ("✅ Sent.", "✅ Contract review", "✋ Contract review", True),
    ("⏳ Running.", "⏳ Contract review", "Contract review", False),
    (DAYS, "⏱️✅ Contract review", "✅ Contract review", False),
    (DAYS, "⏱️✅ Contract review", "Contract review", False),
    (DAYS, "⏱️✅ Contract review", "✋ Contract review", True),
])
def test_an_emoji_the_person_takes_off_or_replaces_stays_so_until_something_new_comes(chats, reply, shown, edit, pinned):
    words = "Bid" if "Bid" in edit else "Contract review"
    chats.reply(reply)
    assert chats.title() == shown
    chats.store.sessions.set_title("chat", edit)
    for _ in range(3):
        chats.now += 86400
        assert (chats.title(), chats.pinned()) == (edit, pinned)
    chats.open = {"chat": ["approval"]}
    assert (chats.title(), chats.pinned()) == (f"✋ {words}", True)
    chats.open = {}
    chats.turn("started")
    assert chats.title() == f"⏳ {words}"
    chats.reply(DAYS)
    chats.turn("terminal", "completed")
    assert chats.title() == f"⏱️✅ {words}"
    chats.off()
    assert chats.store.sessions.get_title("chat") == words


@pytest.mark.parametrize("sweep", [True, False])
@pytest.mark.parametrize("word", ["wait", "clear"])
@pytest.mark.parametrize("reply, edit, shown", [
    (DAYS, "✅⏱️ Bid", "⏱️✅ Bid"), ("✅ Sent.", "✅⏱️ Bid", "⏱️✅ Bid"), ("Approved?", "✅⏱️ Bid", "⏱️✅ Bid"),
    ("Approved?", "⏱️⚠️ Bid", "⏱️⚠️ Bid")])
def test_a_wait_typed_before_or_behind_the_status_can_be_taken_off(chats, mark, reply, edit, shown, word, sweep):
    chats.reply(reply)
    chats.pass_()
    chats.store.sessions.set_title("chat", edit)
    if sweep:
        assert chats.title() == shown
    assert mark(word) == "No marks on this chat."
    assert chats.title() == shown.removeprefix("⏱️")
    chats.reply("Approved?")
    assert chats.title() == "✋ Bid"


@pytest.mark.parametrize("edit", ["✋🐌 Bid", "🐌✋ Bid"])
def test_a_low_mark_typed_behind_the_status_stays(chats, phone, mark, edit):
    mark("low")
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_title("chat", edit)
    assert (chats.title(), chats.pinned()) == ("🐌✋ Bid", False)
    phone.reply("Approved?")
    assert (chats.title(), chats.pinned(), len(phone.wait())) == ("🐌✋ Bid", False, 0)


def test_new_words_behind_a_changed_emoji_keep_it(chats):
    chats.reply("Approved?")
    chats.pass_()
    for title in ("⏱️✅ Contract review", "⏱️✅ Bid", "Bid", "Lease"):
        chats.store.sessions.set_title("chat", title)
        chats.pass_()
        assert chats.title() == title
    chats.reply("Which one?\n\nApproved?")
    assert chats.title() == "✋ Lease"


def test_emoji_that_the_earlier_version_stacked_go_with_one_edit(chats):
    chats.reply("Approved?")
    chats.pass_()
    title = "⏱️✋✅ Contract review"
    chats.store.sessions.set_title("chat", title)
    written = chats.records.get("chat").written._replace(title=title, wanted=title, base="✅ Contract review")
    chats.records.change("chat", written=written, manual_wait=True)
    chats.store.sessions.set_title("chat", "⏱️✅ Contract review")
    assert chats.title() == "⏱️✅ Contract review"
    chats.reply("Approved?")
    assert chats.title() == "⏱️✋ Contract review"


@pytest.mark.parametrize("wait", ["watch", "reply"])
def test_only_a_finished_chat_shows_that_it_waits(chats, wait):
    chats.answers = {**CALM, "outside": 0.99}
    if wait == "watch":
        _watch(chats, "sms")
    chats.reply("✅ Sent. Sam must still sign.")
    assert chats.title() == "⏱️✅ Contract review"
    chats.turn("started")
    assert chats.title() == "⏳ Contract review"
    chats.reply("Sam has not signed. Approved?")
    chats.turn("terminal", "completed")
    assert chats.title() == "✋ Contract review"



def test_a_finished_chat_is_pinned_until_the_person_unpins_it_or_goes_on(chats):
    chats.reply("The show rate is 41%.")
    assert chats.title() == "✅ Contract review"
    assert chats.pinned()
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()
    chats.reply("And 43% last week.")
    chats.pass_()
    assert chats.pinned()
    chats.turn("started")
    chats.pass_()
    assert not chats.pinned()


def test_an_answer_behind_an_hourglass_is_pinned_while_the_work_goes_on(chats):
    chats.says("Can it do more?", ANSWER)
    assert (chats.title(), chats.pinned()) == ("⏳ Contract review", True)
    chats.says("The server is back after the restart.", "⏳ Nothing needs you.\n\nThe replay runs again.", finite=True)
    assert (chats.title(), chats.pinned()) == ("⏳ Contract review", True)
    chats.reply("⏳ Nothing needs you.\n\nThe second half runs.")  # a background result
    assert (chats.title(), chats.pinned()) == ("⏳ Contract review", True)
    chats.reply("✅ Finished.\n\n**Waiting on**: the check. Expected: Monday in 3 days.")
    assert (chats.title(), chats.pinned()) == ("⏱️✅ Contract review", True)
    assert chats.messages == ["Can it do more?"]  # once answered it is not looked at again
    chats.off()
    assert not chats.pinned()


@pytest.mark.parametrize("message, pinned", [("Is it on?", True), ("Y", False)])
@pytest.mark.parametrize("wait, reply", [("reply", LATER_ANSWERS[0]), ("jev", LATER_ANSWERS[1]),
                                         ("watch", LATER_ANSWERS[2]), ("mark", LATER_ANSWERS[2])])
def test_a_finished_chat_that_waits_is_pinned_only_for_an_answer(chats, phone, mark, wait, reply, message, pinned):
    chats.pass_()
    if wait == "jev":
        chats.answers = {**CALM, "outside": 0.99}
    elif wait == "watch":
        _watch(chats, "sms")
    elif wait == "mark":
        mark("wait")
    chats.says(message)
    phone.reply(reply)
    assert (chats.title(), chats.pinned()) == ("⏱️✅ Contract review", pinned)
    assert phone.wait() == ([reply] if pinned else [])
    phone.reply("✅ Still the same.\n\n**Waiting on**: the check. Expected: Monday in 3 days.")
    assert (chats.title(), chats.pinned()) == ("⏱️✅ Contract review", pinned)
    assert phone.wait() == ([reply] if pinned else [])
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()


@pytest.mark.parametrize("seen", ["unpin", "unpin during jev", "write", "archive", "another emoji", "undo"])
def test_a_seen_answer_is_not_pinned_again(chats, seen):
    chats.says("Can it do more?", ANSWER)
    chats.pass_()
    assert chats.pinned()
    if seen == "unpin":
        chats.store.sessions.set_pinned("chat", False)
        chats.pass_()
    elif seen == "unpin during jev":
        chats.during_jev = lambda: chats.store.sessions.set_pinned("chat", False)
    elif seen == "write":
        chats.says("Thanks, go on.", "⏳ Nothing needs you.\n\nGoing on.")
    elif seen == "archive":
        chats.store.sessions.set_archived("chat", True)
        chats.pass_()
        chats.store.sessions.set_archived("chat", False)
    elif seen == "another emoji":
        chats.store.sessions.set_title("chat", "✅ Contract review")
        chats.pass_()
    else:
        chats.sql("UPDATE messages SET active = 0 WHERE content = ?", ANSWER)
    chats.pass_()
    if seen != "unpin during jev":
        assert not chats.pinned()
    chats.reply("⏳ Nothing needs you.\n\nThe second half runs.")
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()
    chats.says("And how long?", ANSWER)
    chats.during_jev = None
    chats.pass_()
    assert chats.pinned()


@pytest.mark.parametrize("message, reply", [
    ("Y", ANSWER),
    ("Can it do more?", "⏳ Nothing needs you.\n\nI am looking into it."),
])
def test_a_waiting_reply_that_answers_nothing_is_not_pinned(chats, message, reply):
    chats.says(message, reply)
    chats.pass_()
    assert not chats.pinned()


def test_an_answer_that_comes_with_a_background_result_is_pinned(chats):
    chats.says("Can it do more?", "⏳ Nothing needs you.\n\nI am looking into it.")
    chats.pass_()
    assert not chats.pinned()
    chats.reply(ANSWER)
    chats.pass_()
    assert chats.pinned()


@pytest.mark.parametrize("first", ["⏳ Nothing needs you.\n\nI am looking into it.", "I started both. No results yet."])
def test_other_work_that_finishes_first_does_not_use_up_the_question(chats, phone, first):
    chats.says("Can it do more?", first)
    chats.pass_()
    chats.reply("✅ That build passed.")
    chats.pass_()
    phone.reply(ANSWER)
    chats.pass_()
    assert (chats.pinned(), phone.wait()) == (True, [ANSWER])


@pytest.mark.parametrize("gone", [
    "active = 0", "display_kind = 'hidden'", "display_kind = 'hidden', compacted = 1",
    "content = '[Message withheld]', display_metadata = json_set(display_metadata, '$.withheld_prompt', content)"])
def test_a_message_that_the_chat_does_not_show_or_a_policy_withheld_is_not_sent(chats, gone):
    chats.says("Can it do more?")
    chats.sql(f"UPDATE messages SET {gone} WHERE role = 'user'")
    for summary in (0, 1):  # others can quote it, as the summary of a compaction does
        chats.sql("INSERT INTO messages (session_id, role, content, timestamp, _compressed_summary) VALUES"
                  " ('chat', 'user', 'They asked: Can it do more?', ?, ?)", chats.now, summary)
    chats.reply(ANSWER)
    chats.pass_()
    assert (chats.pinned(), chats.asked, chats.messages) == (False, [ANSWER], [])


@pytest.mark.parametrize("change", ["off", "archive", "clear", "undo", "undo the question"])
def test_the_message_is_not_sent_when_the_chat_changed_during_the_first_request(chats, change):
    chats.says("Can it do more?", ANSWER)

    def during():
        if change == "off":
            chats.on = False
        elif change == "archive":
            chats.store.sessions.set_archived("chat", True)
        elif change == "clear":
            chats.store.sessions.set_title("chat", None)
        else:
            chats.sql("UPDATE messages SET active = 0 WHERE role = ?", "assistant" if change == "undo" else "user")

    chats.during_jev = during
    chats.pass_()
    assert (len(chats.asked), chats.messages) == (1, [])


@pytest.mark.parametrize("change", ["off", "archive"])
@pytest.mark.parametrize("look", [1, 2])
def test_nothing_is_sent_when_the_chat_changes_while_the_message_is_looked_up(chats, monkeypatch, change, look):
    chats.says("Can it do more?", ANSWER)
    find, looks = chats.worker._message_before, []

    def slow(*args):
        found = find(*args)
        looks.append(found)
        if len(looks) == look:
            if change == "off":
                chats.on = False
            else:
                chats.store.sessions.set_archived("chat", True)
        return found

    monkeypatch.setattr(chats.worker, "_message_before", slow)
    chats.pass_()
    assert bool(chats.messages) == (len(looks) < look)  # sent only when nothing changed before


def test_a_question_behind_an_hourglass_needs_no_second_request(chats):
    chats.answers = {**CALM, "asks": 1.0}
    chats.says("Can it do more?", ANSWER.replace("Nothing needs you.", "The replay runs."))
    assert (chats.title(), chats.pinned(), chats.messages) == ("✋ Contract review", True, [])


def test_messages_that_were_sent_together_are_one_question(chats):
    chats.says("Go on.")
    chats.sql("INSERT INTO session_admissions (admission_id, request_id, principal_id, target_session_id, lineage_json,"
              " payload_json, payload_digest, intent, status, outcome, owner_epoch, generation) SELECT 'b', 'b',"
              " principal_id, target_session_id, '[]', ?, '', 'queue', 'terminal', 'completed', owner_epoch, generation"
              " FROM session_admissions ORDER BY seq DESC LIMIT 1", json.dumps({"text": "Can it do more?"}))
    chats.sql("UPDATE messages SET content = 'Go on. Can it do more?', display_metadata = json_object('submission_id',"
              " display_metadata ->> 'submission_id', 'submission_ids', json_array(display_metadata ->> 'submission_id',"
              " 'b')) WHERE role = 'user'")
    chats.reply(ANSWER)
    chats.pass_()
    assert chats.pinned()
    assert chats.messages == ["Go on.\n\nCan it do more?"]


def test_a_message_from_a_platform_is_found_by_its_id_there(chats):
    chats.says("Can it do more?")
    chats.sql("UPDATE messages SET platform_message_id = display_metadata ->> 'submission_id', display_metadata = NULL"
              " WHERE role = 'user'")
    chats.reply(ANSWER)
    chats.pass_()
    assert chats.pinned()


def test_an_agents_message_is_not_the_persons_question(chats):
    chats.says("Go on.", "⏳ Nothing needs you.\n\nGoing on.")
    chats.says("Are you at a safe point?", ANSWER, finite=True)
    chats.pass_()
    assert not chats.pinned()
    assert chats.messages == ["Go on."]


def test_an_answer_in_a_low_chat_is_not_pinned(chats, phone, mark):
    chats.pass_()
    mark("low")
    chats.says("Can it do more?")
    phone.reply(ANSWER)
    chats.pass_()
    assert (chats.pinned(), phone.wait()) == (False, [])


def test_an_answer_behind_an_hourglass_notifies_once(chats, phone):
    chats.says("Can it do more?")
    phone.reply(ANSWER)
    chats.pass_()
    phone.reply("⏳ Nothing needs you.\n\nThe second half runs.")
    chats.pass_()
    assert (chats.pinned(), phone.wait()) == (True, [ANSWER])


def test_an_answer_is_found_when_jev_is_back(chats):
    chats.answers = RuntimeError("down")
    chats.says("Can it do more?", ANSWER)
    chats.pass_()
    assert not chats.pinned()
    chats.answers, chats.now = CALM, chats.now + 61
    chats.pass_()
    assert chats.pinned()


def test_an_unpin_before_the_answer_is_judged_holds(chats):
    chats.store.sessions.set_pinned("chat", True)
    chats.answers = RuntimeError("down")
    chats.says("Can it do more?", ANSWER)
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    chats.answers, chats.now = CALM, chats.now + 61
    chats.pass_()
    assert not chats.pinned()
    chats.reply("⏳ Nothing needs you.\n\nThe second half runs.")
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()


def test_an_answer_keeps_its_pin_through_compression(chats):
    chats.says("Can it do more?", ANSWER)
    chats.pass_()
    _compress(chats)
    chats.sql("INSERT INTO messages (session_id, role, content, timestamp) SELECT 'tip', role, content, timestamp"
              " FROM messages WHERE content = ?", ANSWER)
    chats.pass_()
    assert chats.pinned("tip")
    chats.reply("⏳ Nothing needs you.\n\nThe second half runs.", "tip")
    chats.pass_()
    assert chats.pinned("tip")
    chats.says("Go on.", session_id="tip")
    chats.pass_()
    assert not chats.pinned("tip")


@pytest.mark.parametrize("reply, status", [("✅ Sent.", "✅"), ("Approved?", "✋")])
def test_reading_a_chat_or_time_passing_changes_nothing(chats, reply, status):
    chats.reply(reply)
    chats.pass_()
    for days in (0, 1, 90, 400):
        chats.now += days * 86400
        chats.sql("UPDATE sessions SET last_read_at = ? WHERE id = 'chat'", chats.now + 1)
        chats.pass_()
        assert (chats.title(), chats.pinned()) == (f"{status} Contract review", True)
    chats.off()
    assert not chats.pinned()


@pytest.mark.parametrize("wait", ["mark", "watch", "reply"])
def test_a_finished_chat_that_waits_on_someone_is_not_pinned(chats, plugin, monkeypatch, wait):  # noqa: F811
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    chats.reply("✅ Sent.")
    chats.pass_()
    assert chats.pinned()
    if wait == "mark":
        asyncio.run(plugin.module.mark_session_title("wait", "chat", chats.records))
    elif wait == "watch":
        _watch(chats, "sms")
    else:
        chats.answers = {**CALM, "outside": 0.99}
        chats.reply("✅ Sent. Sam must still sign.")
    assert chats.title() == "⏱️✅ Contract review"
    assert not chats.pinned()
    chats.answers = CALM
    chats.reply("Approved?")
    chats.pass_()
    assert chats.pinned()  # a question is pinned also while the chat waits


@pytest.mark.parametrize("reply, status", [("✅ Sent.", "✅"), ("Approved?", "✋")])
@pytest.mark.parametrize("theirs", [True, False])
def test_a_low_chat_is_only_pinned_by_the_person(chats, plugin, monkeypatch, reply, status, theirs):  # noqa: F811
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    if theirs:
        chats.store.sessions.set_pinned("chat", True)
    chats.reply(reply)
    chats.pass_()
    assert chats.pinned()
    asyncio.run(plugin.module.mark_session_title("low", "chat", chats.records))
    assert chats.title() == f"🐌{status} Contract review"
    assert chats.pinned() is theirs
    asyncio.run(plugin.module.mark_session_title("low", "chat", chats.records))
    chats.pass_()
    assert chats.pinned()


@pytest.fixture
def mark(chats, plugin, monkeypatch):  # noqa: F811
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    return lambda words, session_id="chat": asyncio.run(
        plugin.module.mark_session_title(words, session_id, chats.records))


@pytest.mark.parametrize("theirs", [True, False])
@pytest.mark.parametrize("compressed", [True, False])
def test_an_archived_chat_is_unpinned_whoever_pinned_it(chats, theirs, compressed):
    tip = "chat"
    if theirs:
        chats.store.sessions.set_pinned("chat", True)
    chats.reply("✅ Sent.")
    chats.pass_()
    if compressed:
        _compress(chats)
        tip = "tip"
    assert chats.pinned(tip)
    chats.store.sessions.set_archived(tip, True)
    chats.pass_()
    assert not chats.pinned(tip) and not chats.pinned("chat")
    chats.store.sessions.set_archived(tip, False)
    chats.off()
    assert not chats.pinned(tip)


def test_an_archived_earlier_piece_does_not_unpin_the_chat(chats):
    chats.store.sessions.set_pinned("chat", True)
    _compress(chats)
    chats.sql("UPDATE sessions SET archived = 1 WHERE id = 'chat'")
    chats.pass_()
    assert chats.pinned("tip")


def test_a_personal_pin_the_person_takes_off_stays_off(chats):
    chats.store.sessions.set_pinned("chat", True)
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()
    chats.reply("✅ Sent again.")
    chats.pass_()
    assert chats.pinned()


@pytest.mark.parametrize("seen", [True, False])
@pytest.mark.parametrize("next_", ["prompt", "question"])
def test_unpinning_a_finished_chat_does_not_hide_the_next_question(chats, seen, next_):
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    if seen:
        chats.pass_()
        assert not chats.pinned()
    if next_ == "prompt":
        chats.open = {"chat": ["approval"]}
    else:
        chats.reply("Approved?")
    assert chats.title() == "✋ Contract review"
    assert chats.pinned()


def test_a_wait_typed_into_the_title_is_the_persons(chats):
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_title("chat", "⏱️✅ Bid")
    assert chats.title() == "⏱️✅ Bid"
    chats.store.sessions.set_title("chat", "✅ Review ⏱️")
    chats.pass_()
    chats.off()
    assert chats.store.sessions.get_title("chat").endswith("Review ⏱️")


@pytest.mark.parametrize("title, after, off", [
    ("✋ Contract review #2", "⏳ Contract review #2", "Contract review #2"),
    ("👀 Contract review #2", "⏳ Contract review #2", "Contract review #2"),
    ("✅ Walkthrough", "⏳ ✅ Walkthrough", "✅ Walkthrough"),
])
def test_a_branch_made_before_its_parent_changed(chats, title, after, off):
    chats.reply("Approved?")
    chats.pass_()
    chats.add("branch", title)
    chats.sql("UPDATE sessions SET parent_session_id = 'chat' WHERE id = 'branch'")
    chats.reply("✅ Sent.")
    chats.reply("⏳ Running.", "branch")
    chats.pass_()
    assert chats.store.sessions.get_title("chat") == "✅ Contract review"
    assert chats.store.sessions.get_title("branch").replace(" ", "") == after.replace(" ", "")
    chats.off()
    assert chats.store.sessions.get_title("branch") == off


def test_a_status_typed_where_ours_could_not_be_written_is_the_status(chats):
    words = "X" * 98
    chats.store.sessions.set_title("chat", words)
    chats.add("other", f"✅ {words}")
    chats.reply("✅ Sent.")
    chats.pass_()
    assert chats.store.sessions.get_title("chat") == words
    chats.store.sessions.set_title("other", "Other")
    chats.store.sessions.set_title("chat", f"✅ {words}")
    chats.off()
    assert chats.store.sessions.get_title("chat") == words


def test_a_title_of_only_marks_is_not_pinned_when_done(chats, mark):
    chats.store.sessions.set_title("chat", None)
    chats.reply("✅ Sent.")
    mark("top")
    chats.pass_()
    assert chats.store.sessions.get_title("chat") == "🔺"
    assert not chats.pinned()


@pytest.mark.parametrize("before", ["", "⏳ "])
def test_a_reply_that_comes_while_jev_answers_is_judged_first(chats, before):
    if before:
        chats.reply("⏳ Running.")
        chats.pass_()
    chats.reply("The show rate is 41%.")
    chats.during_jev = lambda: chats.reply("Approved?")
    chats.pass_()
    assert chats.store.sessions.get_title("chat") == before + "Contract review"
    chats.during_jev = lambda: None
    assert chats.title() == "✋ Contract review"


def test_mark_while_the_status_changes(chats, plugin, mark, monkeypatch):  # noqa: F811
    chats.reply("Approved?")
    chats.pass_()
    chats.reply("✅ Sent.")
    find, passes = plugin.module.conversation, iter([chats.pass_])

    def meanwhile(*args):
        for once in passes:
            once()
        return find(*args)

    monkeypatch.setattr(plugin.module, "conversation", meanwhile)
    mark("low")
    assert chats.title() == "🐌✅ Contract review"
    assert not chats.pinned()
    chats.off()
    assert chats.store.sessions.get_title("chat") == "🐌 Contract review"


@pytest.mark.parametrize("theirs", [True, False])
def test_unarchiving_does_not_bring_the_pin_back_for_the_same_result(chats, theirs):
    if theirs:
        chats.store.sessions.set_pinned("chat", True)
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_archived("chat", True)
    chats.pass_()
    chats.store.sessions.set_archived("chat", False)
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()
    chats.reply("Approved?")
    chats.pass_()
    assert chats.pinned()


def test_a_pin_after_an_unpin_and_an_archive_is_the_persons(chats, mark):
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.store.sessions.set_archived("chat", True)
    chats.pass_()
    chats.store.sessions.set_archived("chat", False)
    chats.store.sessions.set_pinned("chat", True)
    chats.pass_()
    mark("low")
    chats.pass_()
    assert chats.pinned()
    chats.off()
    assert chats.pinned()


@pytest.mark.parametrize("words", ["Contract review", "X" * 100])
@pytest.mark.parametrize("prompt", [True, False])
def test_an_unpin_from_before_the_upgrade_holds_while_nothing_changed(chats, words, prompt):
    chats.store.sessions.set_title("chat", words)
    chats.reply("✅ Sent.")
    chats.pass_()
    if prompt and len(words) < 99:  # the earlier record of a longer title does not tell that it was a prompt
        chats.open = {"chat": ["approval"]}
        chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    chats.records.change("chat", pin_about="", pin_seen=False)  # as the earlier version left it
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()


@pytest.mark.parametrize("pinned", [True, False])
def test_archiving_before_a_pass_dismisses_the_result(chats, pinned):
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.records.change("chat", pinned=False, pin_seen=False, pin_about="")  # as the earlier version left it
    chats.store.sessions.set_pinned("chat", pinned)
    chats.store.sessions.set_archived("chat", True)
    chats.pass_()
    chats.store.sessions.set_archived("chat", False)
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()


def test_an_unpin_is_noted_also_when_the_title_cannot_be_written(chats, mark, monkeypatch):
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.reply("Approved?")
    holder = chats.store.sessions._store.holder()
    write = type(holder)._execute_write

    def refuse(self, *args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(type(holder), "_execute_write", refuse)
    chats.pass_()
    monkeypatch.setattr(type(holder), "_execute_write", write)
    chats.store.sessions.set_pinned("chat", True)
    chats.pass_()
    mark("low")
    chats.pass_()
    assert chats.pinned()
    chats.off()
    assert chats.pinned()


@pytest.mark.parametrize("then", ["pass", "mark", "off"])
@pytest.mark.parametrize("seen", ["no reply", "answer", "wait that ended"])
def test_a_typed_wait_is_noted_before_anything_is_written(chats, mark, seen, then):
    if seen == "wait that ended":
        chats.store.sessions.set_title("chat", "⏱️ Contract review")
    if seen != "no reply":
        chats.reply("✅ Sent.")
    chats.pass_()
    chats.pass_()
    status = "" if seen == "no reply" else "✅"
    chats.store.sessions.set_title("chat", f"⏱️{status} Contract review")
    if then == "mark":
        mark("top")
    if then != "off":
        chats.reply("✅ Sent again.")
        top = "🔺" if then == "mark" else ""
        assert chats.title() == f"{top}⏱️✅ Contract review"
        assert not chats.pinned()
        chats.store.sessions.set_title("chat", f"{top}✅ Contract review")
        mark("repeat")
        assert chats.title() == f"{top}✅ Contract review".replace("✅", "🔁✅")
        assert chats.pinned()
        chats.off()
        assert chats.store.sessions.get_title("chat") == f"{top}🔁 Contract review"
    else:
        chats.off()
        assert chats.store.sessions.get_title("chat") == "⏱️ Contract review"


def test_a_rename_during_mark_wins(chats, plugin, mark, monkeypatch):  # noqa: F811
    write = plugin.module._replace_title

    def late(*args):
        chats.store.sessions.set_title("chat", "New words")
        return write(*args)

    monkeypatch.setattr(plugin.module, "_replace_title", late)
    assert "Try again" in mark("low")
    assert chats.store.sessions.get_title("chat") == "New words"


def test_an_unpinned_prompt_from_before_the_upgrade_holds_without_a_reply(chats):
    chats.open = {"chat": ["approval"]}
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.records.change("chat", pin_about="", pin_seen=False)  # as the earlier version left it
    chats.pass_()
    chats.pass_()
    assert chats.store.sessions.get_title("chat") == "✋ Contract review"
    assert not chats.pinned()


@pytest.mark.parametrize("marked", [True, False])
def test_a_status_typed_after_the_title_was_cleared_is_the_status(chats, mark, marked):
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_title("chat", None)
    chats.pass_()
    chats.pass_()
    chats.store.sessions.set_title("chat", "✅ My list")
    if marked:
        mark("top")
    chats.reply("Approved?")
    chats.pass_()
    chats.off()
    assert chats.store.sessions.get_title("chat").replace(" ", "") == ("🔺" if marked else "") + "Mylist"


def test_a_title_that_compression_has_not_moved_yet_is_not_cleared(chats):
    chats.reply("✅ Sent.")
    chats.pass_()
    _compress(chats)
    chats.sql("UPDATE sessions SET title = NULL WHERE id = 'tip'")
    chats.sql("UPDATE sessions SET title = '✅ Contract review' WHERE id = 'chat'")
    chats.pass_()
    chats.sql("UPDATE sessions SET title = NULL WHERE id = 'chat'")
    chats.sql("UPDATE sessions SET title = '✅ Contract review' WHERE id = 'tip'")
    chats.reply("Approved?", "tip")
    assert chats.title("tip") == "✋ Contract review"
    chats.off()
    assert chats.store.sessions.get_title("tip") == "Contract review"


def test_an_unpin_of_a_hidden_chat_is_noted(chats):
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.sql("UPDATE sessions SET hidden = 1, pinned = 0 WHERE id = 'chat'")
    chats.pass_()
    chats.sql("UPDATE sessions SET hidden = 0, pinned = 1 WHERE id = 'chat'")
    chats.reply("⏳ Running.")
    chats.pass_()
    assert chats.pinned()
    chats.off()
    assert chats.pinned()


def test_a_wait_typed_before_the_first_reply_can_be_taken_out(chats):
    chats.pass_()
    chats.store.sessions.set_title("chat", "⏱️ Contract review")
    chats.pass_()
    chats.pass_()
    assert chats.store.sessions.get_title("chat") == "⏱️ Contract review"
    chats.store.sessions.set_title("chat", "Contract review")
    chats.pass_()
    assert chats.store.sessions.get_title("chat") == "Contract review"
    chats.reply("✅ Sent.")
    assert chats.title() == "✅ Contract review"
    assert chats.pinned()


def test_unpinning_a_prompt_of_an_untitled_chat_does_not_hide_the_next_one(chats):
    chats.store.sessions.set_title("chat", None)
    chats.open = {"chat": ["approval"]}
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()
    chats.open = {}
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.open = {"chat": ["approval"]}
    chats.pass_()
    assert chats.pinned()
    assert chats.asked == []


@pytest.mark.parametrize("first, then", [("Contract review", None), (None, "Contract review")])
def test_an_unpinned_prompt_holds_when_only_the_title_changes(chats, first, then):
    chats.store.sessions.set_title("chat", first)
    chats.reply("✅ Sent.")
    chats.open = {"chat": ["approval"]}
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    chats.store.sessions.set_title("chat", then)
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()


@pytest.mark.parametrize("marked", [True, False])
def test_a_wait_in_a_new_title_is_theirs_after_an_old_one_was_cleared(chats, mark, marked):
    chats.store.sessions.set_title("chat", "⏱️ Contract review")
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_title("chat", None)
    chats.pass_()
    chats.pass_()
    chats.store.sessions.set_title("chat", "⏱️ Mine")
    if marked:
        mark("top")
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()
    chats.off()
    assert chats.store.sessions.get_title("chat") == ("🔺" if marked else "") + "⏱️ Mine"


@pytest.mark.parametrize("moment", ["key", "redact"])
def test_nothing_is_sent_once_the_title_is_cleared(chats, moment):
    def clear(value):
        chats.store.sessions.set_title("chat", None)
        return value

    chats.reply("The show rate is 41%.")
    if moment == "key":
        chats.worker.jev_key = lambda: clear("key")
    else:
        chats.worker.redact = clear
    chats.pass_()
    assert chats.asked == []


def test_nothing_is_sent_for_a_title_of_only_marks(chats, mark):
    chats.store.sessions.set_title("chat", None)
    chats.reply("The show rate is 41%.")
    chats.open = {"chat": ["approval"]}
    chats.pass_()
    mark("top")
    chats.pass_()
    assert chats.asked == []
    chats.store.sessions.set_title("chat", "🔺 Contract review")
    chats.pass_()
    assert len(chats.asked) == 1


def test_an_unpin_of_a_personal_pin_on_an_untitled_chat_holds_when_a_title_comes(chats):
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_title("chat", None)
    chats.pass_()
    chats.store.sessions.set_pinned("chat", True)
    chats.pass_()
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    chats.store.sessions.set_title("chat", "Files")
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()
    chats.reply("Approved?")
    chats.pass_()
    assert chats.pinned()


def test_a_wait_in_a_new_title_is_theirs_also_when_nothing_else_is_known(chats):
    chats.turn("terminal", "interrupted")
    chats.pass_()
    chats.records.change("chat", pin_about="", known=False)  # as the earlier version left it
    assert chats.store.sessions.get_title("chat") == "⚠️ Contract review"
    chats.store.sessions.set_title("chat", None)
    chats.pass_()
    chats.pass_()
    chats.store.sessions.set_title("chat", "⏱️ Mine")
    chats.reply("✅ Sent.")
    chats.turn("terminal", "completed")
    chats.pass_()
    assert not chats.pinned()
    chats.off()
    assert chats.store.sessions.get_title("chat") == "⏱️ Mine"


@pytest.mark.parametrize("never", [True, False])
def test_an_unpin_on_an_untitled_chat_is_about_its_newest_reply(chats, never):
    if never:
        chats.store.sessions.set_title("chat", None)
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_title("chat", None)
    chats.pass_()
    chats.store.sessions.set_pinned("chat", True)
    chats.pass_()
    chats.reply("✅ Filed.")
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    chats.store.sessions.set_title("chat", "Files")
    chats.pass_()
    chats.pass_()
    assert not chats.pinned()
    chats.reply("✅ Filed again.")
    chats.pass_()
    assert chats.pinned()
    assert chats.asked == []


@pytest.mark.parametrize("group", [False, True])
@pytest.mark.parametrize("moment", ["settings", "reply"])
@pytest.mark.parametrize("change", ["archived = 1", "hidden = 1", "title = NULL", "chat_id = '-200'", "undo", "stop"])
def test_nothing_is_sent_for_a_chat_that_changes_during_the_last_checks(chats, monkeypatch, group, moment, change):
    if group:
        chats.sql("UPDATE sessions SET source = 'telegram', chat_type = 'group', chat_id = '-100' WHERE id = 'chat'")
    elif change == "chat_id = '-200'":
        change = "source = 'telegram', chat_type = 'group', chat_id = '-200'"
    chats.reply("The show rate is 41%.")
    armed, enabled, last_reply = [], chats.worker.enabled, chats.worker._last_reply

    def happens(at):
        if armed and at == moment:
            if change == "stop":
                chats.worker.stop.set()
            else:
                chats.sql("UPDATE messages SET active = 0" if change == "undo" else
                          f"UPDATE sessions SET {change} WHERE id = 'chat'")

    monkeypatch.setattr(chats.worker, "enabled", lambda *args: (enabled(*args), happens("settings"))[0])
    monkeypatch.setattr(chats.worker, "_last_reply", lambda *args: happens("reply") or last_reply(*args))
    chats.worker.redact = lambda text: armed.append(1) or text
    chats.pass_()
    assert armed
    assert chats.asked == [] or (moment, change) == ("reply", "stop")  # the request is already on its way


@pytest.mark.parametrize("moment", ["last checks", "own request", "other request"])
def test_a_group_taken_off_the_list_is_left_alone_at_once(chats, moment):
    chats.add("group", "Family", source="telegram")
    chats.sql("UPDATE sessions SET chat_type = 'group', chat_id = '-100' WHERE id = 'group'")
    if moment == "other request":
        chats.reply("The show rate is 41%.")
        chats.reply("✅ Sent.", "group")
    else:
        chats.reply("The show rate is 41%.", "group")
    if moment == "last checks":
        chats.worker.redact = lambda text: chats.groups.clear() or text
    else:
        chats.during_jev = chats.groups.clear
    chats.pass_()
    chats.pass_()
    assert not chats.groups
    assert len(chats.asked) == (moment != "last checks")
    assert (chats.store.sessions.get_title("group"), chats.pinned("group")) == ("Family", False)


@pytest.mark.parametrize("moment", ["own request", "settings after it"])
def test_a_group_that_moves_after_its_request_is_left_alone(chats, moment):
    chats.sql("UPDATE sessions SET source = 'telegram', chat_type = 'group', chat_id = '-100' WHERE id = 'chat'")
    chats.reply("The show rate is 41%.")
    enabled = chats.worker.enabled

    def move():
        chats.sql("UPDATE sessions SET chat_id = '-200' WHERE id = 'chat'")

    if moment == "own request":
        chats.during_jev = move
    else:
        chats.worker.enabled = lambda *args: (enabled(*args), chats.asked and move())[0]
    chats.pass_()
    chats.pass_()
    assert len(chats.asked) == 1
    assert (chats.store.sessions.get_title("chat"), chats.pinned()) == ("Contract review", False)


def test_an_unpin_is_noted_also_when_the_pass_stops_for_a_newer_reply(chats, mark):
    chats.reply("The show rate is 41%.")
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.reply("Progress report.")
    late = iter(["⏳ Running."])
    chats.during_jev = lambda: [chats.reply(text) for text in late]
    chats.pass_()
    chats.store.sessions.set_pinned("chat", True)
    chats.pass_()
    mark("low")
    chats.pass_()
    assert chats.pinned()
    chats.off()
    assert chats.pinned()


@pytest.mark.parametrize("between", ["Quarterly review", "X" * 100])
def test_a_status_the_person_types_after_ours_is_gone_stands_until_something_new_comes(chats, between):
    chats.reply("✅ Sent.")
    chats.pass_()
    if len(between) < 100:
        chats.turn("started")
        chats.pass_()
        chats.answers = RuntimeError("down")
        chats.turn("terminal", "completed")
        chats.reply("The show rate is 41%.")
    chats.store.sessions.set_title("chat", between)
    chats.pass_()
    chats.pass_()
    chats.answers = CALM
    chats.store.sessions.set_title("chat", "✅ My list")
    assert chats.title() == "✅ My list"
    chats.reply("Approved?")
    assert chats.title() == "✋ My list"
    chats.off()
    assert chats.store.sessions.get_title("chat") == "My list"


def test_a_typed_wait_can_be_taken_out_after_the_words_changed(chats):
    chats.reply("✅ Sent.")
    chats.pass_()
    for title in ("⏱️✅ Contract review", "⏱️✅ Bid"):
        chats.store.sessions.set_title("chat", title)
        chats.pass_()
        assert chats.title() == title
    chats.store.sessions.set_title("chat", "Bid")
    assert chats.title() == "Bid"
    chats.pass_()
    assert chats.pinned()
    chats.reply("✅ Sent again.")
    assert chats.title() == "✅ Bid"
    chats.off()
    assert chats.store.sessions.get_title("chat") == "Bid"


def _earlier_version(chats, **values):
    """The record and title that the version with 👀 left behind."""
    old = chats.worker_module.Written("👀 Contract review", "👀 Contract review", "👀", "Contract review")
    chats.records.change("chat", written=old, pin_seen=False, pin_about="", **values)
    chats.sql("UPDATE sessions SET title = '👀 Contract review', pinned = ? WHERE id = 'chat'",
              int(values.get("pinned", False)))


@pytest.mark.parametrize("next_", ["nothing", "prompt", "question"])
def test_an_unpin_from_before_the_upgrade_only_counts_for_that_answer(chats, next_):
    chats.reply("The show rate is 41%.")
    chats.pass_()
    _earlier_version(chats, pinned=False, pin_refused=True)
    if next_ == "prompt":
        chats.open = {"chat": ["approval"]}
    elif next_ == "question":
        chats.reply("Approved?")
    chats.pass_()
    assert chats.pinned() is (next_ != "nothing")


@pytest.mark.parametrize("name", ["⚠️ Contract review", "✅ Contract review", "Contract review notes"])
def test_a_name_given_to_a_branch_stays(chats, name):
    chats.reply("Approved?")
    chats.pass_()
    chats.add("branch", name)
    chats.sql("UPDATE sessions SET parent_session_id = 'chat' WHERE id = 'branch'")
    chats.reply("⏳ Running.", "branch")
    chats.pass_()
    chats.reply("Approved?", "branch")
    chats.pass_()
    chats.off()
    assert chats.store.sessions.get_title("branch") == name


def test_a_write_that_hermes_refused_leaves_a_title_that_the_person_can_edit(chats, monkeypatch):
    chats.reply("✅ Sent.")
    holder = chats.store.sessions._store.holder()
    write = type(holder)._execute_write

    def refuse(self, *args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(type(holder), "_execute_write", refuse)
    chats.pass_()
    monkeypatch.setattr(type(holder), "_execute_write", write)
    chats.store.sessions.set_title("chat", "✅ Contract review")
    assert chats.title() == "✅ Contract review"
    chats.reply("Approved?")
    assert chats.title() == "✋ Contract review"
    chats.off()
    assert chats.store.sessions.get_title("chat") == "Contract review"


@pytest.mark.parametrize("between", [True, False])
def test_a_wait_typed_in_and_taken_out_again(chats, between):
    chats.reply("✅ Sent.")
    chats.pass_()
    chats.store.sessions.set_title("chat", "⏱️✅ Contract review")
    chats.pass_()
    if between:
        chats.reply("Approved?")
        assert chats.title() == "⏱️✋ Contract review"
        chats.reply("✅ Sent again.")
        assert chats.title() == "⏱️✅ Contract review"
    assert not chats.pinned()
    chats.store.sessions.set_title("chat", "✅ Contract review")
    chats.pass_()
    assert chats.title() == "✅ Contract review"
    assert chats.pinned()
    chats.off()
    assert chats.store.sessions.get_title("chat") == "Contract review"


def test_the_worker_waits_until_mark_has_written_the_title_and_the_record(chats, plugin, mark,  # noqa: F811
                                                                          monkeypatch):
    chats.reply("Approved?")
    chats.pass_()
    chats.reply("✅ Sent.")
    write, started = plugin.module._replace_title, []

    def paused(*args):
        done = write(*args)
        if not started:  # the worker comes between the title and the record
            started.append(threading.Thread(target=chats.pass_))
            started[0].start()
            started[0].join(0.5)
        return done

    monkeypatch.setattr(plugin.module, "_replace_title", paused)
    mark("low")
    started[0].join(10)
    chats.pass_()
    assert chats.title() == "🐌✅ Contract review"
    chats.off()
    assert chats.store.sessions.get_title("chat") == "🐌 Contract review"


@pytest.mark.parametrize("theirs", [True, False])
@pytest.mark.parametrize("end", ["on", "off"])
def test_an_eyes_status_of_an_earlier_version_becomes_done(chats, theirs, end):
    chats.reply("The show rate is 41%.")
    chats.pass_()
    old = chats.worker_module.Written("👀 Contract review", "👀 Contract review", "👀", "Contract review")
    chats.records.change("chat", written=old, pinned=not theirs)
    chats.sql("UPDATE sessions SET title = '👀 Contract review', pinned = 1 WHERE id = 'chat'")
    if end == "on":
        assert chats.title() == "✅ Contract review"
        assert chats.pinned()
    chats.off()
    assert chats.store.sessions.get_title("chat") == "Contract review"
    assert chats.pinned() is theirs
    assert len(chats.asked) == 1  # Jev is not asked again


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


def _joins(chats, earlier=0.0):
    """The person adds to the running turn: Hermes notes the time and makes no row in the queue."""
    chats.now += 1
    chats.sql("INSERT OR REPLACE INTO state_meta (key, value) VALUES ('last-own-message:chat', ?)",
              str(int((chats.now - earlier) * 1e9)))


def _background_turn(chats):
    chats.turn("started", principal="automation:agent:main:local")
    chats.sql("UPDATE session_admissions SET started_at = ? WHERE status = 'started'", chats.now)


def test_a_message_added_to_a_background_turn_is_being_worked_on(chats):
    chats.reply("Approved?")
    assert (chats.title(), chats.pinned()) == ("✋ Contract review", True)
    _joins(chats)  # before the background result came, so it is about something earlier
    _background_turn(chats)
    assert (chats.title(), chats.pinned()) == ("✋ Contract review", True)
    _joins(chats)
    assert (chats.title(), chats.pinned()) == ("⏳ Contract review", False)
    chats.reply("✅ Sent.")
    chats.turn_ends()
    assert (chats.title(), chats.pinned()) == ("✅ Contract review", True)
    _background_turn(chats)
    assert (chats.title(), chats.pinned()) == ("✅ Contract review", True)


def test_a_message_added_to_a_background_turn_ends_the_pin_of_the_answer_before_it(chats):
    chats.says("Can it do more?", ANSWER)
    _background_turn(chats)
    assert (chats.title(), chats.pinned()) == ("⏳ Contract review", True)
    _joins(chats)
    assert (chats.title(), chats.pinned()) == ("⏳ Contract review", False)
    chats.turn_ends()
    assert (chats.title(), chats.pinned()) == ("⏳ Contract review", False)


def test_a_stopped_turn_shows_until_the_next_reply(chats):
    last = chats.reply("✅ Done.")
    chats.turn("terminal", "interrupted", mark=last)
    assert chats.title() == "⚠️ Contract review"
    chats.reply("✅ Done again.")
    assert chats.title() == "✅ Contract review"


def test_an_open_approval_needs_the_person(chats):
    chats.turn("started")
    chats.open = {"chat": ["approval"]}
    assert chats.title() == "✋ Contract review"
    assert chats.pinned()
    chats.open = {"chat": []}
    assert chats.title() == "⏳ Contract review"
    assert not chats.pinned()


def test_an_untitled_chat_is_pinned_only_while_it_asks(chats):
    chats.add("new", None)
    chats.reply("Approved?", "new")
    chats.pass_()
    assert not chats.pinned("new")
    chats.open = {"new": ["approval"]}
    chats.pass_()
    assert chats.pinned("new")
    chats.open = {}
    chats.pass_()
    assert not chats.pinned("new")
    assert chats.store.sessions.get_title("new") is None


@pytest.mark.parametrize("columns", [
    {"display_kind": "hidden"}, {"active": 0, "compacted": 0}, {"finish_reason": "interrupted"}])
def test_text_the_person_cannot_see_is_never_read(chats, columns):
    chats.reply("✅ Done.")
    chats.reply("Which vendor do you want?", **columns)
    assert chats.title() == "✅ Contract review"
    assert chats.asked == []


def test_undoing_the_last_exchange_brings_back_the_status_before_it(chats):
    chats.reply("⏳ Running.")
    question = chats.reply("Approved?")
    assert chats.title() == "✋ Contract review"
    assert chats.pinned()
    chats.sql("UPDATE messages SET active = 0 WHERE id = ?", question)
    assert chats.title() == "⏳ Contract review"
    assert not chats.pinned()


def test_a_silent_wake_does_not_hide_a_stopped_turn(chats):
    last = chats.reply("✅ Done.")
    chats.turn("terminal", "interrupted", mark=last)
    chats.reply("[silent].")
    assert chats.title() == "⚠️ Contract review"
    assert chats.asked == []


def test_a_message_held_by_stop_is_not_work(chats):
    from unittest.mock import patch

    last = chats.reply("✅ Done.")
    chats.turn("terminal", "interrupted", mark=last)
    chats.turn("queued")
    held = chats.reader.execute("SELECT request_id FROM session_admissions WHERE status = 'queued'").fetchone()[0]
    with patch.object(type(chats.store.admissions), "queue_hold", lambda self, *, session_id: frozenset({held})):
        assert chats.title() == "⚠️ Contract review"
    assert chats.title() == "⏳ Contract review"


@pytest.mark.parametrize("text, display", [
    ("[CONTEXT SUMMARY]: Internal notes only", None), ("Internal notes only", '{"model_only": true}')])
def test_a_row_written_for_the_model_is_never_read(chats, text, display):
    chats.reply("✅ Your poster is printed.")
    chats.reply(text, display_metadata=display)
    assert chats.title() == "✅ Contract review"
    assert chats.asked == []


@pytest.mark.parametrize("change", ["archive", "undo", "off"])
def test_nothing_is_sent_for_a_chat_that_changed_while_the_key_was_read(chats, change):
    question = chats.reply("Which one do you want?")

    def key():
        if change == "archive":
            chats.store.sessions.set_archived("chat", True)
        elif change == "undo":
            chats.sql("UPDATE messages SET active = 0 WHERE id = ?", question)
        else:
            chats.on = False
        return "key"

    chats.worker.jev_key = key
    chats.pass_()
    assert chats.asked == []
    assert chats.store.sessions.get_title("chat") == "Contract review"


def test_stopping_a_turn_that_took_in_a_second_message(chats):
    last = chats.reply("✅ Done.")
    chats.turn("terminal", "interrupted", mark=last)
    chats.turn("terminal", "interrupted", mark=None)  # the message that joined it carries no mark of its own
    assert chats.title() == "⚠️ Contract review"
    chats.reply("✅ Done again.")
    assert chats.title() == "✅ Contract review"


@pytest.mark.parametrize("change", ["archive", "off"])
def test_nothing_is_written_once_the_chat_is_archived_or_status_is_off(chats, change):
    chats.add("later", "Lease")
    chats.reply("Which one do you want?")
    chats.reply("Which one do you want?", "later")

    def meanwhile():
        if change == "off":
            chats.on = False
        for session_id in ("chat", "later") if change == "archive" else ():
            chats.store.sessions.set_archived(session_id, True)

    chats.during_jev = meanwhile
    chats.pass_()
    assert len(chats.asked) == 1
    assert {chats.store.sessions.get_title(i) for i in ("chat", "later")} == {"Contract review", "Lease"}
    assert not chats.pinned() and not chats.pinned("later")


def test_a_pin_the_person_sets_meanwhile_is_theirs(chats):
    chats.answers = {**CALM, "asks": 0.9}
    chats.during_jev = lambda: chats.store.sessions.set_pinned("chat", True)
    chats.reply("Which one do you want?")
    chats.pass_()
    chats.during_jev = None
    chats.reply("✅ Done.")
    chats.pass_()
    assert chats.pinned()


def _sibling(chats, name, started_at):
    """A second session that continues the same parent and was never used again."""
    chats.sql("INSERT INTO sessions (id, source, parent_session_id, started_at, last_activity_at) VALUES"
              " (?, 'local', 'chat', ?, 1)", name, started_at)


def _compress(chats, old="chat", new="tip"):
    title, pinned = chats.store.sessions.get_title(old), chats.pinned(old)
    source = chats.store.sessions.get_title_source(old)  # Hermes keeps who gave the title
    chats.now += 1
    chats.sql("UPDATE sessions SET end_reason = 'compression', ended_at = ?, title = NULL WHERE id = ?", chats.now, old)
    chats.add(new, None)
    chats.sql("UPDATE sessions SET parent_session_id = ?, started_at = ?, title = ?, title_source = ?, pinned = ?"
              " WHERE id = ?", old, chats.now, title, source and source.value, pinned, new)
    chats.sql("UPDATE sessions SET (source, session_key, chat_id) = (SELECT source, session_key, chat_id FROM sessions"
              " WHERE id = ?) WHERE id = ?", old, new)
    assert chats.store.lineage.chain(old) == (old, new)


def test_a_stopped_turn_stays_stopped_when_compression_copies_the_answer_before_it(chats):
    last = chats.reply("✅ Done.")
    chats.turn("terminal", "interrupted", mark=last)
    chats.sql("INSERT INTO messages (session_id, role, content, timestamp) SELECT session_id, role, content, timestamp"
              " FROM messages WHERE id = ?", last)
    assert chats.title() == "⚠️ Contract review"
    chats.reply("✅ Done.")
    assert chats.title() == "✅ Contract review"


def test_a_middle_piece_of_a_conversation_that_went_on_elsewhere_is_left_alone(chats):
    _compress(chats)
    chats.sql("INSERT INTO sessions (id, source, title, parent_session_id, started_at, last_activity_at)"
              " VALUES ('piece', 'discord', 'Contract review #2', 'chat', ?, ?)", chats.now - 1, chats.now - 1)
    chats.reply("Approved?", "piece")
    chats.reply("Approved?", "tip")
    chats.sql("UPDATE sessions SET last_activity_at = ? WHERE id = 'tip'", chats.now + 1)
    assert chats.store.lineage.tip("chat") == "tip"
    assert chats.title("tip") == "✋ Contract review"
    assert chats.store.sessions.get_title("piece") == "Contract review #2"
    assert not chats.pinned("piece")


@pytest.mark.parametrize("sibling_first", [True, False])
def test_two_sessions_that_continue_the_same_parent_are_one_conversation(chats, sibling_first):
    chats.reply("Approved?")
    chats.pass_()
    _compress(chats)
    _sibling(chats, "piece", chats.now - 1 if sibling_first else chats.now + 1)
    chats.sql("UPDATE sessions SET last_activity_at = ? WHERE id = 'tip'", chats.now + 2)
    assert chats.store.lineage.chain("chat") == ("chat", "tip")
    chats.open = {"chat": ["approval"]}
    assert chats.title("tip") == "✋ Contract review"
    assert chats.store.sessions.get_title("piece") is None
    chats.open = {}
    chats.reply("⏳ Running.", "tip")
    assert chats.title("tip") == "⏳ Contract review"
    assert not chats.pinned("tip")
    chats.store.sessions.set_pinned("tip", True)
    chats.pass_()
    chats.off()
    assert chats.pinned("tip")
    assert chats.records.all() == {}


def test_a_mark_right_after_compression_keeps_one_status_and_our_pin(chats, plugin, monkeypatch):  # noqa: F811
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    chats.reply("Approved?")
    chats.pass_()
    _compress(chats)
    asyncio.run(plugin.module.mark_session_title("wait", "tip", chats.records))
    assert chats.title("tip") == "⏱️✋ Contract review"
    chats.reply("✅ Done.", "tip")
    assert chats.title("tip") == "⏱️✅ Contract review"
    assert not chats.pinned("tip")


def test_after_compression_the_new_transcript_follows_the_same_queue(chats):
    chats.reply("✅ Done.")
    chats.pass_()
    _compress(chats)
    assert chats.title("tip") == "✅ Contract review"
    chats.turn("started")
    assert chats.title("tip") == "⏳ Contract review"
    chats.open = {"chat": ["approval"]}
    assert chats.title("tip") == "✋ Contract review"
    assert chats.pinned("tip")


def test_after_compression_a_new_pin_of_the_person_is_theirs(chats):
    chats.reply("Approved?")
    chats.pass_()
    _compress(chats)
    chats.reply("⏳ Running.", "tip")
    chats.pass_()
    assert not chats.pinned("tip")
    chats.store.sessions.set_pinned("tip", True)
    chats.pass_()
    chats.off()
    assert chats.pinned("tip")
    assert chats.store.sessions.get_title("tip") == "Contract review"


def _watch(chats, kind, state="watching", session_id="chat"):
    folder = chats.home / "plugin-data" / "agent-plugin-hermes-watchers-1"
    folder.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(folder / "watches.sqlite3") as db:
        db.execute("CREATE TABLE IF NOT EXISTS watches (session_key, session_id, owner_session, condition, state)")
        db.execute("DELETE FROM watches")
        db.execute("INSERT INTO watches VALUES ('', ?, ?, ?, ?)",
                   (session_id, session_id, f'{{"kind": "{kind}"}}', state))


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
    chats.reply("✅ Sent. The vendor has not answered.")
    assert chats.title() == "⏱️✅ Contract review"
    chats.reply("⏳ Nothing needs you.\n\n**Waiting on**: the vendor's reply.")
    assert chats.title() == "⏳ Contract review"
    chats.answers = {**CALM, "outside": 0.94}
    chats.reply("✅ Sent. The vendor has answered.")
    assert chats.title() == "✅ Contract review"


def test_a_reply_with_a_clear_status_and_no_wait_is_not_sent_to_jev(chats):
    chats.reply("✅ Your poster is printed.")
    chats.pass_()
    assert chats.asked == []


def test_jev_down_shows_no_status_and_asks_again_later(chats):
    chats.answers = RuntimeError("down")
    chats.reply("Which one do you want?")
    assert chats.title() == "Contract review"
    chats.pass_()
    assert len(chats.asked) == 1
    chats.now += 60
    chats.answers = {**CALM, "asks": 0.9}
    assert chats.title() == "✋ Contract review"


@pytest.mark.parametrize("reply", [
    "✅ Sent. They have not answered yet.", "✅ Sent. The customer must approve the quote before we can proceed."])
def test_a_marked_reply_that_may_wait_outside_is_asked_about(chats, reply):
    chats.answers = {**CALM, "outside": 0.99}
    chats.reply(reply)
    assert chats.title().startswith("⏱️")


def test_mark_and_status_share_a_title(chats, plugin, monkeypatch):  # noqa: F811
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))

    def mark(args):
        return asyncio.run(plugin.module.mark_session_title(args, "chat", chats.records))

    _watch(chats, "sms")
    chats.reply("✅ Sent.")
    assert chats.title() == "⏱️✅ Contract review"
    assert mark("").startswith("Marks: ⏱️ wait")
    assert mark("wait") == "No marks on this chat."
    chats.pass_()
    assert chats.title() == "✅ Contract review"
    assert mark("top wait") == "Marks: 🔺 top, ⏱️ wait"
    assert chats.title() == "🔺⏱️✅ Contract review"
    _watch(chats, "sms", "finished")
    assert chats.title() == "🔺⏱️✅ Contract review"  # their own mark outlives the watch
    assert mark("clear") == "No marks on this chat."
    assert chats.title() == "✅ Contract review"


@pytest.mark.parametrize("reply, shown", [("⏳ Running.", "⏳"), ("Approved?", "✋"), (None, "⚠️")])
@pytest.mark.parametrize("words, front, answer", [
    ("done", "✅", "Marks: ✅ done"), ("wait done", "⏱️✅", "Marks: ⏱️ wait, ✅ done"),
    ("done, wait", "⏱️✅", "Marks: ⏱️ wait, ✅ done")])
def test_mark_done_holds_until_something_new_comes(chats, mark, reply, shown, words, front, answer):
    if reply:
        chats.reply(reply)
    else:
        chats.turn("terminal", "interrupted", mark=10**9)
    assert chats.title() == f"{shown} Contract review"
    assert mark(words) == answer
    assert chats.store.sessions.get_title("chat") == f"{front} Contract review"
    for _ in range(3):
        chats.now += 86400
        assert (chats.title(), chats.pinned()) == (f"{front} Contract review", False)
    theirs = front.removesuffix("✅")
    chats.reply("Which one?\n\nApproved?")
    if not reply:
        chats.turn("terminal", "completed")
    assert (chats.title(), chats.pinned()) == (f"{theirs}✋ Contract review", True)
    chats.off()
    assert chats.store.sessions.get_title("chat") == f"{theirs} Contract review".strip()


def test_mark_done_during_a_turn_gives_way_to_its_reply(chats, mark):
    chats.turn("started")
    assert chats.title() == "⏳ Contract review"
    mark("done")
    assert chats.title() == "✅ Contract review"
    chats.reply("Approved?")
    chats.turn("terminal", "completed")
    assert chats.title() == "✋ Contract review"


def test_mark_done_does_not_hide_an_approval_that_opens_later(chats, mark):
    chats.reply("⏳ Running.")
    chats.pass_()
    mark("done")
    chats.open = {"chat": ["approval"]}
    assert (chats.title(), chats.pinned()) == ("✋ Contract review", True)


def test_marks_beside_a_chosen_done(chats, mark):
    chats.reply("⏳ Running.")
    chats.pass_()
    mark("wait done")
    assert mark("wait") == "No marks on this chat."
    assert chats.title() == "✅ Contract review"
    assert mark("top wait") == "Marks: 🔺 top, ⏱️ wait"
    assert chats.title() == "🔺⏱️✅ Contract review"
    assert mark("clear done") == "Marks: ✅ done"
    assert chats.title() == "✅ Contract review"


def test_mark_done_on_a_finished_chat_leaves_its_waits_automatic(chats, mark):
    chats.reply("✅ Sent.")
    assert chats.title() == "✅ Contract review"
    assert mark("done") == "Marks: ✅ done"
    assert (chats.title(), chats.pinned()) == ("✅ Contract review", True)
    _watch(chats, "sms")
    assert chats.title() == "⏱️✅ Contract review"
    _watch(chats, "sms", "finished")
    assert chats.title() == "✅ Contract review"


@pytest.mark.parametrize("why", ["off", "untitled", "not looked at yet"])
def test_mark_done_changes_nothing_where_no_status_shows(chats, mark, why):
    chats.reply("⏳ Running.")
    if why == "untitled":
        chats.store.sessions.set_title("chat", None)
    if why != "not looked at yet":
        chats.pass_()
    if why == "off":
        chats.off()
    before = chats.store.sessions.get_title("chat"), chats.records.all()
    assert mark("wait done").startswith("Could not set ✅")
    assert (chats.store.sessions.get_title("chat"), chats.records.all()) == before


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
    assert chats.title("auto") == "⚠️ My lease"
    chats.reply("✅ Done again.", "auto")
    assert chats.title("auto") == "✅ My lease"


def test_a_name_another_chat_holds_and_a_name_at_the_limit(chats):
    chats.add("holder", "✅ Contract review")
    chats.add("long", "x" * 100)
    chats.reply("✅ Done.")
    chats.reply("✅ Done.", "long")
    title = chats.title()
    assert title == "✅ Contract review #2"
    assert chats.title() == title
    assert chats.title("long") == "x" * 100
    chats.off()
    assert chats.store.sessions.get_title("chat") == "Contract review"


def test_an_emoji_of_the_person_survives_when_there_was_no_room_for_a_status(chats):
    mine = "⚠️ " + "x" * 97
    chats.add("long", mine)
    chats.turn("terminal", "interrupted", session_id="long")
    assert chats.title("long") == mine
    chats.reply("✅ Done.", "long")
    assert chats.title("long") == mine
    chats.off()
    assert chats.store.sessions.get_title("long") == mine


@pytest.mark.parametrize("finish", ["watch ends", "switched off"])
def test_an_untitled_chat_with_only_our_stopwatch_becomes_untitled_again(chats, plugin, monkeypatch, finish):  # noqa: F811
    import gateway.run as gateway_run
    from persistence.conversation.sessions import TitleSource

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    chats.add("new", None)
    chats.reply("✅ Sent.", "new")
    _watch(chats, "sms", session_id="new")
    asyncio.run(plugin.module.mark_session_title("top", "new", chats.records))
    assert chats.title("new") == "🔺⏱️"
    asyncio.run(plugin.module.mark_session_title("clear", "new", chats.records))
    if finish == "switched off":
        chats.off()
    else:
        _watch(chats, "sms", "finished", session_id="new")
        chats.pass_()
    assert chats.store.sessions.get_title("new") is None
    assert chats.store.sessions.set_auto_title("new", "Lease question", source=TitleSource.LLM)


def test_editing_the_words_keeps_one_status(chats):
    chats.reply("Approved?")
    assert chats.title() == "✋ Contract review"
    chats.store.sessions.set_title("chat", "✋ Contract review with Sam")
    chats.reply("✅ Done.")
    assert chats.title() == "✅ Contract review with Sam"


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
    chats.reply("✅ Sent.")
    chats.reply("✅ Done.", "mine")
    chats.add("found", "⏱️ Prenup")
    chats.answers = {**CALM, "outside": 0.99}
    chats.reply("✅ Sent, waiting for the lawyer.", "found")
    assert chats.title() == "🔺⏱️✅ Contract review"
    assert chats.store.sessions.get_title("found") == "⏱️✅ Prenup"
    chats.off()
    assert chats.store.sessions.get_title("chat") == "🔺 Contract review"
    assert not chats.pinned()
    assert chats.store.sessions.get_title("mine") == "⏱️ Lease"
    assert chats.store.sessions.get_title("found") == "⏱️ Prenup"
    # Switched on again, the ⏱️ they set themselves is still theirs.
    chats.on = True
    assert chats.title("mine") == "⏱️✅ Lease"


class Thread:
    """A Discord thread: Discord writes a line for each rename, with who did it. Setting ``name`` is a person.
    ``wrong`` collects what must never happen, at the moment it happens."""

    archived = False

    def __init__(self, name, clock):
        self.id, self._name, self.names, self.limit = 777, name, [], 100
        self.trouble, self.gate, self.clock, self.wrong, self.seen = None, None, clock, [], None
        self.messages, self.lines, self.ids = [], [], count(1)  # all of them, and the renames among them
        self.readable = True  # the right to read them
        self.cut, self.comes_back = None, False  # that right goes after so many messages, and may be back at once
        self.reading = lambda: None  # what happens while the worker reads
        self.waiting = False  # a rename has arrived and waits for the gate
        self.line(MessageType.thread_starter_message, "", 42)
        self.talk(1)

    def line(self, type_, content, by):
        message = SimpleNamespace(type=type_, content=content, author=SimpleNamespace(id=by), id=next(self.ids),
                                  created_at=datetime.fromtimestamp(self.clock(), UTC))
        self.messages.append(message)
        return message

    def talk(self, messages):
        for _ in range(messages):
            self.line(MessageType.default, "hello", 42)

    def look(self):
        """What Discord shows from now on includes every rename until now."""
        self.seen = self.lines[-1] if self.lines else None

    @property
    def name(self):
        return self._name

    @name.setter
    def name(self, name):
        self.rename(name, by=42)

    @property
    def ours(self):
        return bool(self.lines) and self.lines[-1].author.id == 1

    def rename(self, name, by=1):
        if name != self._name:
            self._name = name
            self.lines.append(self.line(MessageType.channel_name_change, name, by))

    async def edit(self, *, name, reason):
        if self.lines and not self.ours and self.seen is self.lines[-1]:  # not one given since the last look
            self.wrong.append(f"{name} over {self.name}")
        if sum(m.author.id == 1 and m.created_at.timestamp() > self.clock() - 600 for m in self.lines) >= 2:
            self.wrong.append(f"{name} is the third in ten minutes")
        if self.gate is not None:
            self.waiting = True
            await self.gate.wait()
        if self.trouble == "timeout":
            raise ConnectionTimeoutError("never sent")
        if self.trouble == "offline":
            raise _no_connection()
        if self.trouble == "refuse" or len(name) > self.limit:
            error = RuntimeError("refused")
            error.status = 429 if self.trouble == "refuse" else 400
            raise error
        self.rename(name)
        self.names.append(name)
        if self.trouble == "lose":
            raise ConnectionError("the answer got lost")
        if self.trouble == "lose, then offline":  # discord.py sends again by itself after a 504
            raise _no_connection()

    async def history(self, limit, oldest_first=False):
        self.look()
        for at, message in enumerate(self.messages[:] if oldest_first else self.messages[::-1]):
            if at == self.cut and not oldest_first:
                self.cut, self.readable = None, self.comes_back
                return
            if not self.readable or at == limit:
                return
            yield message
            self.reading()


def _no_connection():
    return ClientConnectorError(SimpleNamespace(host="discord", port=443, ssl=True), OSError("offline"))


@pytest.fixture
def discord_chat(chats, monkeypatch):
    """A Discord thread's chat, the real rename bookkeeping of the adapter, and a loop that runs the renames."""
    from plugins.platforms.discord.adapter_thread_titles import SemanticThreadRenames

    chats.add("thread", "Weekly report", source="discord")
    key = "agent:main:discord:thread:777:777"
    chats.sql("UPDATE sessions SET session_key = ?, chat_id = '777' WHERE id = 'thread'", key)
    chats.sql("INSERT INTO gateway_routing (scope, session_key, entry_json, updated_at) VALUES ('', ?, ?, 1)", key,
              '{"session_id": "thread", "session_key": "%s", "created_at": "2026-12-24T00:00:00",'
              ' "updated_at": "2026-12-24T00:00:00", "platform": "discord", "origin": {"platform": "discord",'
              ' "chat_id": "777", "chat_type": "thread", "thread_id": "777"}}' % key)
    thread = Thread("Please write the weekly report for", lambda: chats.now)

    async def fetch(_id):
        if thread.trouble == "forbidden":
            error = RuntimeError("Missing Access")
            error.status = 403
            raise error
        thread.look()
        return SimpleNamespace(name=thread.name, archived=thread.archived, edit=thread.edit, history=thread.history)

    client = SimpleNamespace(fetch_channel=fetch, get_channel=lambda _id: thread, user=SimpleNamespace(id=1))
    adapter = SimpleNamespace(_client=client,
                              _semantic_thread_renames=SemanticThreadRenames())
    loop = asyncio.new_event_loop()
    runner_thread = threading.Thread(target=loop.run_forever)
    runner_thread.start()
    runner = SimpleNamespace(_gateway_loop=loop, _restored_source=lambda entry: entry.origin,
                             _delivery_adapter_for=lambda source: adapter)

    def settle(step=chats.pass_, later=331):  # two renames in a row never reach Discord's limit
        chats.now += later
        for _ in range(3):
            step(runner)
            for _, future in list(chats.worker._renames.values()):
                assert isinstance(future, Future)
                future.exception(timeout=5)

    def replace_worker():
        """What a plugin reload does: a new worker on the same file, while the old one's rename may still land."""
        old = chats.worker
        old.stop.set()
        chats.records = type(chats.records)(chats.tmp_path / "data")
        chats.worker = chats.worker_module.Worker(
            home=chats.home, root=chats.home, records=chats.records, enabled=chats._enabled, jev_key=lambda: "key",
            redact=lambda text: text, ask=chats._ask, clock=lambda: chats.now,
            discord_names=old.discord_names)
        return old

    yield SimpleNamespace(runner=runner, replace_worker=replace_worker, settle=settle, names=thread.names,
                          thread=thread, adapter=adapter, loop=loop)
    loop.call_soon_threadsafe(loop.stop)
    runner_thread.join()
    loop.close()
    assert thread.wrong == []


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
    discord_chat.thread.trouble = "refuse"
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.trouble = None
    discord_chat.settle()
    assert discord_chat.names == []
    chats.now += 600
    discord_chat.settle()
    assert discord_chat.names == ["✋ Weekly report"]


def test_a_long_title_reaches_discord_whole(chats, discord_chat):
    title = "Review the quarterly marketing report and the budget for the new landing page experiments in 2026"
    chats.store.sessions.set_title("thread", title)
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    assert discord_chat.names == [f"✋ {title}"]


def test_the_longest_title_is_only_cut_when_discord_refuses_it(chats, discord_chat):
    title = "✅ x🍕" + "x" * 91 + " 2026"  # 100 characters, and one more as Discord may count them
    chats.store.sessions.set_title("thread", title[2:])
    chats.reply("The show rate is 41%.", "thread")
    discord_chat.settle()
    assert discord_chat.names == [title]
    chats.store.sessions.set_title("thread", title.replace("2026", "2027"))
    discord_chat.thread.limit = 99
    discord_chat.settle()
    assert discord_chat.names[1].endswith("x...")
    discord_chat.thread.limit = 100
    chats.store.sessions.set_title("thread", title.replace("2026", "2028"))
    discord_chat.settle()
    assert discord_chat.names[2].endswith("2028")


def test_switching_off_right_after_a_rename_still_cleans_the_thread(chats, discord_chat):
    chats.reply("Approved?", "thread")
    chats.pass_(discord_chat.runner)
    discord_chat.settle(chats.off)
    assert discord_chat.names == ["✋ Weekly report", "Weekly report"]
    assert chats.records.all() == {}


def test_a_rename_that_lands_before_a_reload_is_still_cleaned(chats, discord_chat):
    chats.reply("Approved?", "thread")
    chats.pass_(discord_chat.runner)
    (flying,) = chats.worker._renames.values()
    assert flying[1].result(timeout=5) == 0
    discord_chat.replace_worker()
    discord_chat.settle(chats.off)
    assert discord_chat.names == ["✋ Weekly report", "Weekly report"]


def test_a_name_the_person_gives_the_thread_after_our_rename_is_theirs(chats, discord_chat):
    chats.store.sessions.set_title("thread", "Weekly report")
    chats.turn("terminal", "completed", session_id="thread")
    discord_chat.settle()
    assert discord_chat.names == ["Weekly report"]
    discord_chat.thread.name = "✋ Weekly report"
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == "✋ Weekly report"


def test_a_name_of_ours_that_was_replaced_is_not_ours_when_it_comes_back(chats, discord_chat):
    chats.reply("✅ Done.", "thread")
    discord_chat.settle()
    assert discord_chat.names == ["✅ Weekly report"]
    chats.store.sessions.set_title("thread", "✅ Quarterly report")
    discord_chat.thread.name = "✅ Quarterly report"
    discord_chat.settle()
    discord_chat.thread.name = "✅ Weekly report"
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == "✅ Weekly report"


@pytest.mark.parametrize("trouble", ["offline", "timeout"])
def test_a_name_we_never_managed_to_send_is_the_persons(chats, discord_chat, trouble):
    chats.reply("✅ Done.", "thread")
    discord_chat.settle()
    discord_chat.thread.trouble = trouble
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.trouble = None
    discord_chat.thread.name = "✋ Weekly report"
    chats.now += 601
    discord_chat.settle()
    discord_chat.replace_worker()
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == "✋ Weekly report"
    assert chats.records.all() == {}


def test_a_name_replaced_while_the_thread_was_archived_is_not_ours_when_it_comes_back(chats, discord_chat):
    chats.reply("✅ Done.", "thread")
    discord_chat.settle()
    discord_chat.thread.name, discord_chat.thread.archived = "Quarterly report", True
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.name, discord_chat.thread.archived = "✅ Weekly report", False
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == "✅ Weekly report"


@pytest.mark.parametrize("trouble", ["lose", "lose, then offline"])
@pytest.mark.parametrize("off", [True, False])
def test_a_lost_answer_does_not_leave_an_old_status_on_the_thread(chats, discord_chat, trouble, off):
    chats.reply("✅ Done.", "thread")
    discord_chat.settle()
    discord_chat.thread.trouble = trouble
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    assert discord_chat.thread.name == "✋ Weekly report"
    discord_chat.thread.trouble = None
    chats.reply("✅ Done.", "thread")
    discord_chat.replace_worker()
    chats.now += 91
    discord_chat.settle(chats.off if off else chats.pass_)
    assert discord_chat.thread.name == ("Weekly report" if off else "✅ Weekly report")


@pytest.mark.parametrize("off", [True, False])
def test_a_reload_waits_for_the_rename_that_is_still_under_way(chats, discord_chat, off):
    chats.reply("✅ Done.", "thread")
    discord_chat.settle()
    thread = discord_chat.thread
    thread.gate = asyncio.Event()
    chats.reply("Approved?", "thread")
    chats.pass_(discord_chat.runner)
    (_, flying), = chats.worker._renames.values()
    # The first rename must have reached Discord: a stopped worker does not start one any more.
    deadline = time.monotonic() + 30
    while not thread.waiting:
        assert time.monotonic() < deadline and not flying.done()
        time.sleep(0.01)
    chats.reply("✅ Done.", "thread")
    discord_chat.replace_worker()
    step = chats.off if off else chats.pass_
    step(discord_chat.runner)
    ((_, waiting),) = chats.worker._renames.values()
    assert waiting.result(timeout=5) == 5 and chats.records.get("thread").thread
    thread.trouble = "lose"
    discord_chat.loop.call_soon_threadsafe(thread.gate.set)
    flying.exception(timeout=5)
    assert thread.name == "✋ Weekly report"
    thread.trouble = None
    discord_chat.settle(step, later=670)
    discord_chat.settle(step, later=6)  # the new worker's own wait starts when it reads the answer
    assert thread.name == ("Weekly report" if off else "✅ Weekly report")


@pytest.mark.parametrize("trouble", ["lose", "refuse", "offline", "timeout", "lose, then offline", None])
def test_a_name_the_person_gives_after_a_failed_rename_stays(chats, discord_chat, trouble):
    chats.reply("✅ Done.", "thread")
    discord_chat.settle()
    discord_chat.thread.trouble = trouble
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.trouble = None
    discord_chat.thread.name = "Contract deadline Friday"
    chats.now += 601
    discord_chat.settle()
    chats.reply("✅ Done.", "thread")  # a new status does not take it back either
    discord_chat.settle()
    assert discord_chat.thread.name == "Contract deadline Friday"
    discord_chat.replace_worker()
    discord_chat.settle()
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == "Contract deadline Friday"
    assert chats.records.all() == {}


def test_a_replaced_worker_that_cleans_up_late_does_not_undo_the_new_one(chats, discord_chat):
    chats.reply("✅ Done.", "thread")
    discord_chat.settle()
    client, entered, resume = discord_chat.adapter._client, threading.Event(), threading.Event()
    fetch = client.fetch_channel

    async def slow(channel_id):
        found = await fetch(channel_id)
        entered.set()
        await asyncio.to_thread(resume.wait, 8)
        return found

    client.fetch_channel = slow
    chats.off(discord_chat.runner)
    ((_, late),) = chats.worker._renames.values()
    assert entered.wait(4)
    client.fetch_channel = fetch
    discord_chat.replace_worker()
    chats.on = True
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    resume.set()
    assert late.result(timeout=5) == 5
    discord_chat.settle()
    assert discord_chat.thread.name == "✋ Weekly report"
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == "Weekly report"
    assert chats.records.all() == {}


@pytest.mark.parametrize("person", [True, False])
def test_a_thread_whose_history_we_cannot_read_is_left_until_we_can(chats, discord_chat, person):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    name = "Contract deadline Friday" if person else "✋ Weekly report"
    discord_chat.thread.name, discord_chat.thread.readable = name, False
    discord_chat.replace_worker()
    discord_chat.settle()
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == name
    assert bool(chats.records.all()) != person  # a name without a status needs no cleaning, ours is not forgotten
    discord_chat.thread.readable = True
    discord_chat.settle(chats.off, later=3601)
    assert discord_chat.thread.name == ("Contract deadline Friday" if person else "Weekly report")
    assert chats.records.all() == {}


@pytest.mark.parametrize("off", [True, False])
def test_access_that_comes_back_finishes_the_rename(chats, discord_chat, off):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.trouble = "forbidden"
    step = chats.off if off else chats.pass_
    chats.reply("✅ Done.", "thread")
    discord_chat.settle(step)
    discord_chat.thread.trouble = None
    discord_chat.settle(step, later=601)
    assert discord_chat.thread.name == ("Weekly report" if off else "✅ Weekly report")


@pytest.mark.parametrize("off", [True, False])
def test_our_rename_is_found_behind_thousands_of_messages(chats, discord_chat, off):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.talk(2500)
    chats.reply("✅ Done.", "thread")
    discord_chat.settle(chats.off if off else chats.pass_)
    assert discord_chat.thread.name == ("Weekly report" if off else "✅ Weekly report")


@pytest.mark.parametrize("comes_back", [True, False])
@pytest.mark.parametrize("person", [True, False])
def test_a_history_that_breaks_off_halfway_decides_nothing(chats, discord_chat, person, comes_back):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    thread, name = discord_chat.thread, "Contract deadline Friday" if person else "✋ Weekly report"
    thread.name = name
    thread.talk(1000)
    thread.cut, thread.comes_back = 1000, comes_back
    discord_chat.replace_worker()
    step = chats.pass_ if person else chats.off
    discord_chat.settle(step)
    assert thread.cut is None  # it did break off
    assert thread.name == name
    thread.readable = True
    discord_chat.settle(step, later=3601)
    assert thread.name == ("Contract deadline Friday" if person else "Weekly report")


@pytest.mark.parametrize("off", [True, False])
@pytest.mark.parametrize("names", [["Contract deadline Friday"], ["Budget review", "✋ Weekly report"]])
def test_a_name_given_while_the_history_is_read_stays(chats, discord_chat, names, off):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    thread, given = discord_chat.thread, iter(names)
    thread.talk(1500)

    def reading():
        thread.name = next(given, thread.name)

    thread.reading = reading
    chats.reply("✅ Done.", "thread")
    step = chats.off if off else chats.pass_
    discord_chat.settle(step)
    discord_chat.settle(step, later=601)
    discord_chat.settle(chats.off, later=601)
    assert thread.name == names[-1]
    assert chats.records.all() == {}


def test_a_thread_nobody_renamed_takes_the_title(chats, discord_chat):
    discord_chat.thread.talk(198)  # with its first message exactly two pages
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    assert discord_chat.thread.name == "✋ Weekly report"


def test_a_wait_that_only_the_watch_still_holds_can_be_taken_off(chats, plugin, monkeypatch):  # noqa: F811
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    chats.reply("✅ Sent.")
    chats.pass_()
    asyncio.run(plugin.module.mark_session_title("wait", "chat", chats.records))
    _watch(chats, "sms")
    assert chats.title() == "⏱️✅ Contract review"
    asyncio.run(plugin.module.mark_session_title("wait", "chat", chats.records))  # the watch goes on
    assert chats.title() == "✅ Contract review"
    chats.reply("✅ Sent again.")
    assert chats.title() == "⏱️✅ Contract review"
    chats.off()
    assert chats.store.sessions.get_title("chat") == "Contract review"


@pytest.mark.parametrize("trouble", ["forbidden", "unreadable"])
@pytest.mark.parametrize("mark, left", [("top", "🔺 Weekly report"), ("wait", "⏱️ Weekly report"),
                                        ("clear", "Weekly report")])
def test_marks_while_discord_still_has_to_be_cleaned(chats, plugin, discord_chat, monkeypatch, trouble,  # noqa: F811
                                                     mark, left):
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    _watch(chats, "sms", session_id="thread")
    chats.reply("✅ Sent.", "thread")
    discord_chat.settle()
    assert discord_chat.thread.name == "⏱️✅ Weekly report"
    discord_chat.thread.trouble, discord_chat.thread.readable = trouble, trouble != "unreadable"
    discord_chat.settle(chats.off)
    _watch(chats, "sms", "finished", session_id="thread")
    asyncio.run(plugin.module.mark_session_title(mark, "thread", chats.records))
    assert chats.store.sessions.get_title("thread") == left
    discord_chat.thread.trouble, discord_chat.thread.readable = None, True
    discord_chat.settle(chats.off, later=3601)
    assert chats.store.sessions.get_title("thread") == left == discord_chat.thread.name
    assert set(chats.records.all()) == ({"thread"} if mark == "wait" else set())


def test_a_chat_without_a_title_still_gets_its_thread_cleaned_later(chats, discord_chat):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.readable = False
    discord_chat.settle(chats.off)
    chats.store.sessions.set_title("thread", None)
    discord_chat.settle(chats.off, later=3601)
    discord_chat.thread.readable = True
    discord_chat.replace_worker()
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == "Weekly report"
    assert chats.records.all() == {}


@pytest.mark.parametrize("titled", [True, False])
def test_a_thread_that_new_gave_to_another_chat_is_cleaned(chats, discord_chat, titled):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    _next_chat(chats, "Budget" if titled else None)
    if titled:
        chats.reply("✅ Done.", "next")
    discord_chat.settle()
    assert discord_chat.thread.name == ("✅ Budget" if titled else "✋ Weekly report")
    discord_chat.settle(chats.off, later=670)
    assert discord_chat.thread.name == ("Budget" if titled else "Weekly report")
    assert chats.records.all() == {}


def _next_chat(chats, title):
    """/new in the thread: Hermes ends the chat and sends the thread to a fresh one."""
    chats.add("next", title, source="discord")
    chats.sql("UPDATE sessions SET session_key = ?, chat_id = '777', parent_session_id = 'thread' WHERE id = 'next'",
              "agent:main:discord:thread:777:777")
    chats.sql("UPDATE sessions SET end_reason = 'session_reset', ended_at = 1 WHERE id = 'thread'")
    _route_to(chats, "next")


def _route_to(chats, session_id):
    chats.sql("UPDATE gateway_routing SET entry_json = json_set(entry_json, '$.session_id', ?)", session_id)


@pytest.mark.parametrize("reload", [True, False])
@pytest.mark.parametrize("held", ["archived", "unreadable"])
def test_the_earlier_chat_leaves_the_thread_to_the_next_one(chats, discord_chat, held, reload):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    thread = discord_chat.thread
    thread.archived, thread.readable = held == "archived", held != "unreadable"
    discord_chat.settle(chats.off)
    thread.archived, thread.readable = False, True
    _next_chat(chats, "Budget")
    chats.on = True
    chats.reply("✅ Done.", "next")
    discord_chat.settle()
    assert thread.name == "✅ Budget"
    discord_chat.settle(chats.off, later=670)
    if reload:
        discord_chat.replace_worker()
    discord_chat.settle(chats.off, later=3601)
    assert thread.name == "Budget"
    assert chats.records.all() == {}


def test_the_earlier_chat_leaves_a_name_that_hermes_gave_the_thread(chats, discord_chat):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.archived = True
    discord_chat.settle(chats.off)
    discord_chat.thread.archived = False
    _next_chat(chats, "Budget")
    discord_chat.thread.rename("Budget")  # Hermes titles a new thread itself, through the same bot
    discord_chat.settle(chats.off, later=3601)
    assert discord_chat.thread.name == "Budget"
    assert chats.records.all() == {}


def test_a_thread_follows_the_chat_that_comes_back(chats, discord_chat):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    _next_chat(chats, "Budget")
    chats.reply("✅ Done.", "next")
    discord_chat.settle(later=670)
    assert discord_chat.thread.name == "✅ Budget"
    _route_to(chats, "thread")  # /resume
    discord_chat.settle(later=670)
    assert discord_chat.thread.name == "✋ Weekly report"


@pytest.mark.parametrize("archived", [True, False])
def test_a_thread_is_cleaned_while_hermes_still_routes_it_to_the_compressed_session(chats, discord_chat, archived):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.archived = archived
    _compress(chats, "thread", "tip")
    discord_chat.settle(chats.off)
    _route_to(chats, "tip")
    discord_chat.thread.archived = False
    discord_chat.replace_worker()
    discord_chat.settle(chats.off, later=3601)
    assert chats.store.sessions.get_title("tip") == "Weekly report" == discord_chat.thread.name
    assert chats.records.all() == {}


def test_an_archived_thread_is_cleaned_when_it_is_opened_again(chats, discord_chat):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.archived = True
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == "✋ Weekly report"
    discord_chat.thread.archived = False
    discord_chat.settle(chats.off, later=3601)
    assert discord_chat.thread.name == "Weekly report"
    assert chats.records.all() == {}


def test_records_of_another_version_still_load(chats, plugin, monkeypatch):  # noqa: F811
    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    chats.add("mine", "Lease")
    asyncio.run(plugin.module.mark_session_title("wait", "mine", chats.records))
    chats.records._db.execute("UPDATE records SET data = json_remove(json_set(data, '$.thread_title', '',"
                              " '$.thread_names', json('[]')), '$.thread', '$.trying')")
    chats.reply("Approved?")
    assert chats.title() == "✋ Contract review"
    assert chats.pinned()
    asyncio.run(plugin.module.mark_session_title("top", "mine", chats.records))
    chats.off()
    assert chats.store.sessions.get_title("chat") == "Contract review"
    assert chats.store.sessions.get_title("mine") == "🔺⏱️ Lease"
    assert chats.records.get("mine").manual_wait


def test_a_program_that_reads_the_records_blocks_only_the_writes_meanwhile(chats):
    chats.records._db.execute("PRAGMA busy_timeout = 0")
    other = sqlite3.connect(chats.tmp_path / "data" / "status.sqlite3", timeout=0, isolation_level=None)
    other.execute("BEGIN")
    other.execute("SELECT * FROM records").fetchall()
    chats.reply("Approved?")
    chats.pass_()
    other.execute("COMMIT")
    other.execute("BEGIN IMMEDIATE")  # any other process can write again
    other.execute("ROLLBACK")
    assert chats.title() == "✋ Contract review"
    assert chats.pinned()
    other.close()


def test_a_third_rename_in_ten_minutes_waits_and_sends_the_newest_title(chats, discord_chat):
    for reply in ("Approved?", "✅ Done.", "Approved?", "⏳ Running."):
        chats.reply(reply, "thread")
        discord_chat.settle(later=1)
    assert discord_chat.names == ["✋ Weekly report", "✅ Weekly report"]
    discord_chat.settle(later=670)
    assert discord_chat.names == ["✋ Weekly report", "✅ Weekly report", "⏳ Weekly report"]


def test_discord_names_can_be_switched_off_alone(chats, discord_chat):
    asked, client = [], discord_chat.adapter._client
    fetch = client.fetch_channel
    client.fetch_channel = lambda channel_id: asked.append(channel_id) or fetch(channel_id)
    chats.worker.discord_names = lambda: False
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    assert chats.store.sessions.get_title("thread") == "✋ Weekly report"
    assert chats.pinned("thread")
    assert asked == []  # never on: Discord is not even read
    chats.worker.discord_names = lambda: True
    discord_chat.settle()
    assert discord_chat.thread.name == "✋ Weekly report"
    chats.worker.discord_names = lambda: False
    discord_chat.settle()
    assert discord_chat.thread.name == "Weekly report"
    assert chats.store.sessions.get_title("thread") == "✋ Weekly report"


@pytest.mark.parametrize("retried", [True, False])
def test_a_rename_whose_answer_got_lost_is_still_cleaned(chats, discord_chat, retried):
    discord_chat.thread.trouble = "lose"
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.trouble = None
    chats.now += 601
    if retried:
        discord_chat.settle()
    discord_chat.replace_worker()
    discord_chat.settle(chats.off)
    assert discord_chat.names == ["✋ Weekly report", "Weekly report"]
    assert chats.records.all() == {}


@pytest.mark.parametrize("seed", range(12))
def test_any_order_of_discord_events_leaves_the_name_a_person_gave(chats, plugin, discord_chat, monkeypatch,  # noqa: F811
                                                                   seed):
    """Refusals, lost answers, half-read histories, reloads, /new, /resume, compression, marks and renames by a
    person in any order: switching off leaves a name of the person alone, takes our status off the thread without
    bringing back the name of an earlier chat, and gives the Hermes titles back at once."""
    import random

    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    pick, thread, number, used, send = random.Random(seed), discord_chat.thread, 0, set(), discord_chat.thread.edit
    # The conversations that had the thread, the one that has it, and which conversation used which words.
    talks, now = [SimpleNamespace(tip="thread", words="Weekly report", marks=set())], 0
    whose = {"Weekly report": 0}

    def title(talk):
        emoji = {"top": "🔺", "low": "🐌", "wait": "⏱️"}
        return f"{''.join(e for m, e in emoji.items() if m in talk.marks)} {talk.words}".strip()

    def owner(name):
        return next((talk for words, talk in whose.items() if name.endswith(words)), None)

    async def edit(*, name, reason):
        if not chats.on and owner(name) != owner(thread.name):
            thread.wrong.append(f"{name} of another chat over {thread.name}")
        await send(name=name, reason=reason)

    thread.edit = edit
    # Each run uses a few kinds of events, so that these meet each other often enough to matter.
    kinds = pick.sample([("title",), ("name",), ("old name",), ("refuse", "fine"), ("lose", "fine"),
                         ("offline", "fine"), ("timeout", "fine"), ("lose, then offline", "fine"),
                         ("forbidden", "fine"), ("unreadable", "readable"), ("cut", "readable"), ("chatter",),
                         ("during",), ("mark",), ("mark", "watch"), ("reload",), ("new",), ("new", "resume"),
                         ("compress", "adopt"), ("archive", "open")], 4)
    events = ["reply", "reply", "later", "later", "off", "on", "pass", "pass", "pass", *(e for k in kinds for e in k)]
    for _ in range(60):
        event = pick.choice(events)
        used.add(thread.name)
        talk = talks[now]
        if event == "reply":
            chats.reply(pick.choice(["✅ Done.", "Approved?", "⏳ Running."]), talk.tip)
        elif event == "title":
            number += 1
            talk.words, talk.marks = f"Report {number}.", set()
            whose[talk.words] = now
            chats.store.sessions.set_title(talk.tip, talk.words)
            chats.records.change(chats.worker_module.conversation(chats.store, talk.tip)[0],
                                 manual_wait=False, found_wait=False)
        elif event == "new":
            number += 1
            talks.append(SimpleNamespace(tip=f"new{number}", words=f"Talk {number}.", marks=set()))
            now = len(talks) - 1
            whose[talks[now].words] = now
            chats.add(talks[now].tip, talks[now].words, source="discord")
            chats.sql("UPDATE sessions SET (session_key, chat_id) = (SELECT session_key, chat_id FROM sessions"
                      " WHERE id = 'thread') WHERE id = ?", talks[now].tip)
            _route_to(chats, talks[now].tip)
        elif event == "resume":
            now = pick.randrange(len(talks))
            _route_to(chats, talks[now].tip)
        elif event == "compress":  # Hermes moves the route to the new session a moment later
            number += 1
            _compress(chats, talk.tip, f"tip{number}")
            talk.tip = f"tip{number}"
        elif event == "adopt":
            _route_to(chats, talk.tip)
        elif event in ("archive", "open"):
            thread.archived = event == "archive"
        elif event == "mark":
            mark = pick.choice(["top", "low", "wait", "clear"])
            asyncio.run(plugin.module.mark_session_title(mark, talk.tip, chats.records))
            talk.marks = set() if mark == "clear" else talk.marks ^ {mark}
        elif event == "watch":
            _watch(chats, "sms", pick.choice(["watching", "finished"]), session_id=talk.tip)
        elif event == "name":
            number += 1
            thread.name = f"Mine {number}"
        elif event == "old name":
            thread.name = pick.choice(sorted(used - {thread.name}) or ["Mine"])
        elif event in ("refuse", "lose", "offline", "timeout", "lose, then offline", "forbidden", "fine"):
            thread.trouble = event
        elif event in ("unreadable", "readable"):
            thread.readable = event == "readable"
        elif event == "cut":
            thread.cut, thread.comes_back = pick.randrange(len(thread.messages) + 1), pick.random() < 0.5
        elif event == "during":  # renamed while the worker reads, perhaps to the very same words
            given = iter([f"Aside {number}", thread.name] if pick.random() < 0.5 else [f"Aside {number}"])

            def reading(given=given):
                thread.name = next(given, thread.name)

            thread.reading = reading
        elif event == "chatter":
            thread.talk(pick.choice([1, 150, 1500]))
        elif event == "reload":
            if chats.on:
                chats.pass_(discord_chat.runner)
            discord_chat.replace_worker()
        elif event == "later":
            chats.now += 3601
        elif event == "off":
            chats.on = False
            chats.off(discord_chat.runner)
            assert [chats.store.sessions.get_title(t.tip) for t in talks] == [title(t) for t in talks]
        elif event == "on":
            chats.on = True
        else:
            (chats.pass_ if chats.on else chats.off)(discord_chat.runner)
            if pick.random() < 0.7:  # Discord answers before the next event
                for _, future in list(chats.worker._renames.values()):
                    future.exception(timeout=5)
        if not chats.on:
            assert [chats.store.sessions.get_title(t.tip) for t in talks] == [title(t) for t in talks], event
    thread.trouble, thread.readable, thread.cut, thread.reading = None, True, None, lambda: None
    thread.archived, chats.on = False, False
    _route_to(chats, talks[now].tip)
    for _, future in list(chats.worker._renames.values()):
        future.exception(timeout=5)
    theirs = None if thread.ours else thread.name
    for _ in range(4):
        chats.now += 3601
        discord_chat.settle(chats.off)
    assert [chats.store.sessions.get_title(t.tip) for t in talks] == [title(t) for t in talks]
    if thread.ours:
        assert not any(status in thread.name for status in ("✋", "⏳", "✅"))
        assert owner(thread.name) is not None
    else:
        assert thread.name == theirs
    assert all(record.idle and not record.thread for record in chats.records.all().values())
    assert len(chats.records.all()) == sum("wait" in t.marks for t in talks)


def test_a_thread_name_that_already_matched_is_the_persons(chats, discord_chat):
    discord_chat.thread.name = "✋ Weekly report"
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.settle(chats.off)
    assert discord_chat.names == []


@pytest.mark.parametrize("renamed, left", [(None, "Weekly report"), ("My own name", "My own name")])
def test_switching_off_cleans_the_discord_thread_unless_a_person_renamed_it(chats, discord_chat, renamed, left):
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    discord_chat.thread.name = renamed or discord_chat.thread.name
    discord_chat.settle(chats.off)
    assert discord_chat.thread.name == left
    assert chats.records.all() == {}


def test_a_telegram_topic_is_not_renamed_while_the_agent_works(chats):
    chats.add("topic", "Budget", source="telegram")
    chats.turn("started", session_id="topic")
    assert chats.title("topic") == "Budget"
    chats.reply("Approved?", "topic")
    chats.turn("terminal", "completed", session_id="topic")
    assert chats.title("topic") == "✋ Budget"
    chats.turn("started", session_id="topic")
    assert chats.title("topic") == "✋ Budget"


def test_an_archived_discord_thread_stays_closed(chats, discord_chat):
    discord_chat.thread.archived = True
    chats.reply("Approved?", "thread")
    discord_chat.settle()
    assert discord_chat.names == []
    assert chats.store.sessions.get_title("thread") == "✋ Weekly report"


def test_off_by_default(plugin):  # noqa: F811
    assert not any(t.name == "session-status" for t in threading.enumerate())
    assert not list((plugin.manager.owner_home / "plugin-data").glob("*mark*/status.sqlite3"))


def test_switched_on_it_runs_until_the_plugin_is_unloaded(plugin):  # noqa: F811
    import yaml
    from hermes_cli.plugins import discover_plugins

    def workers():
        return [t for t in threading.enumerate() if t.name == "session-status"]

    config = plugin.manager.owner_home / "config.yaml"
    entry = {"hermes-thread-mark": {"settings": {"session_status": True}}}
    config.write_text(yaml.safe_dump({"plugins": {"enabled": ["hermes-thread-mark"], "entries": entry}}))
    discover_plugins(force=True)
    (first,) = workers()
    discover_plugins(force=True)  # a reload replaces it
    first.join(timeout=10)
    (second,) = workers()
    assert second is not first
    config.write_text(yaml.safe_dump({"plugins": {"enabled": []}}))
    discover_plugins(force=True)
    second.join(timeout=10)
    assert workers() == []


@pytest.mark.parametrize("secret", ["Bearer {}", "sk-proj-{}"], ids=["bare-bearer", "provider-key"])
def test_credentials_do_not_reach_jev(chats, plugin, monkeypatch, secret):  # noqa: F811
    """With the scrub that the plugin registers, in the real request: the reply, and the message sent along with it."""
    import httpx
    import yaml
    from hermes_cli.plugins import discover_plugins

    entry = {"hermes-thread-mark": {"settings": {"session_status": True}}}
    (plugin.manager.owner_home / "config.yaml").write_text(
        yaml.safe_dump({"plugins": {"enabled": ["hermes-thread-mark"], "entries": entry}}))
    discover_plugins(force=True)
    (thread,) = [t for t in threading.enumerate() if t.name == "session-status"]
    registered = thread._target.__self__
    registered.stop.set()
    thread.join(timeout=10)

    sent = []

    def answer(request):
        sent.append(json.loads(request.content)["state"])
        return httpx.Response(200, json={"answers": {name: {"noul": 0.0} for name in (
            "asks", "outside", "wants_answer", "answers")}})

    client = httpx.Client(transport=httpx.MockTransport(answer))
    monkeypatch.setattr(httpx, "post", client.post)
    chats.worker.redact = registered.redact
    chats.worker.ask = importlib.import_module(f"{chats.worker_module.__package__}.judge").ask_jev
    secret = secret.format("NotARealKey1" * 3)
    chats.says(f"Does {secret} still work?", ANSWER.replace("Yes,", f"Yes, {secret} works,"))
    chats.pass_()

    assert [sorted(state) for state in sent] == [["reply"], ["message", "reply"]]
    assert sent[1]["message"].startswith("Does ") and sent[1]["message"].endswith(" still work?")
    assert all(state["reply"].endswith("**Waiting on**: the replay. Expected: an hour.") for state in sent)
    assert not [text for state in sent for text in state.values() if "Key1" in text]  # not even the end of it


@pytest.mark.parametrize("change", ["off", "unlisted"])
def test_the_settings_are_read_as_they_are_at_one_moment(plugin, monkeypatch, change):  # noqa: F811
    """They change right before each of the reads that one answer takes, through the settings file itself."""
    import hermes_cli.config
    import hermes_cli.plugins
    import yaml

    def write(on=True, groups=("-100",)):
        entry = {"hermes-thread-mark": {"settings": {"session_status": on}}}
        plugins = {"enabled": ["hermes-thread-mark"], "entries": entry}
        (plugin.manager.owner_home / "config.yaml").write_text(
            yaml.safe_dump({"plugins": plugins, "telegram": {"free_response_chats": list(groups)}}))

    write()
    hermes_cli.plugins.discover_plugins(force=True)
    (thread,) = [t for t in threading.enumerate() if t.name == "session-status"]
    worker, load, reads, change_at = thread._target.__self__, hermes_cli.config.load_config_readonly, count(1), None

    def load_and_change():
        if threading.current_thread() is not thread and next(reads) == change_at:
            write(on=change != "off", groups=() if change == "unlisted" else ("-100",))
        return load()

    monkeypatch.setattr(hermes_cli.config, "load_config_readonly", load_and_change)
    monkeypatch.setattr(hermes_cli.plugins, "load_config_readonly", load_and_change)
    assert (worker.enabled(""), worker.enabled("-100"), worker.enabled("-200")) == (True, True, False)
    reads = count(1)
    worker.enabled("-100")
    total = next(reads) - 1
    assert total > 2
    for change_at in range(1, total + 1):
        write()
        assert load()["telegram"]["free_response_chats"] == ["-100"]
        reads = count(1)
        assert not worker.enabled("-100"), change_at
    worker.stop.set()
    thread.join(timeout=10)


def test_only_the_profiles_own_settings_switch_it_off(tmp_path, monkeypatch):
    """The default profile's file can be missing, also for a moment. Off would forget what the person unpinned."""
    import hermes_cli.config
    import yaml
    from hermes_cli.plugins import discover_plugins
    from test_mark import FILES, PACKAGE

    root = tmp_path / ".hermes"
    home = root / "profiles" / "case"
    target = home / "plugins" / "hermes-thread-mark"
    target.mkdir(parents=True)
    for name in FILES:
        (target / name).write_bytes((PACKAGE / name).read_bytes())
    entry = {"hermes-thread-mark": {"settings": {"session_status": True}}}
    (home / "config.yaml").write_text(yaml.safe_dump({"plugins": {"enabled": ["hermes-thread-mark"], "entries": entry}}))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("HERMES_HOME", str(home))
    discover_plugins(force=True)
    (thread,) = [t for t in threading.enumerate() if t.name == "session-status"]
    worker, load = thread._target.__self__, hermes_cli.config.load_config_readonly
    assert worker.root == root.resolve()
    assert (worker.enabled(""), worker.enabled("-100")) == (True, False)

    (root / "config.yaml").write_text(yaml.safe_dump({"telegram": {"free_response_chats": ["-100"]}}))
    assert (worker.enabled(""), worker.enabled("-100")) == (True, True)
    changes = count(1)

    def load_and_change():
        (root / "config.yaml").write_text(yaml.safe_dump({"telegram": {"free_response_chats": ["-100"]}, "n": next(changes)}))
        return load()

    monkeypatch.setattr(hermes_cli.config, "load_config_readonly", load_and_change)
    assert (worker.enabled(""), worker.enabled("-100")) == (True, False)  # a group waits while they keep changing
    worker.stop.set()
    thread.join(timeout=10)


def test_the_gateway_still_has_what_the_worker_reads():
    import inspect

    from gateway.session_authority import LiveSession, SessionAuthority
    from gateway.session_pending_controls import PendingControls
    from plugins.platforms.discord.adapter import DiscordAdapter

    assert callable(PendingControls.waiting_kinds)
    assert all(name in inspect.getsource(LiveSession) for name in ("self.controls", "event_stream"))
    assert "self.sessions" in inspect.getsource(SessionAuthority)
    assert "_semantic_thread_renames" in inspect.getsource(DiscordAdapter)


@pytest.mark.parametrize("seed", range(12))
def test_any_order_of_events_leaves_the_persons_title_pin_and_marks(chats, plugin, monkeypatch, seed):  # noqa: F811
    """Whatever happens in whatever order, switching off gives back what the person set themselves."""
    import random

    import gateway.run as gateway_run

    monkeypatch.setattr(gateway_run, "_gateway_runner_ref", lambda: SimpleNamespace(persistence=chats.store))
    pick = random.Random(seed)
    # Each run uses a few kinds of events, so that these meet each other often enough to matter.
    kinds = pick.sample([("turn", "stop"), ("ask",), ("rename",), ("rename", "edit"), ("mark",), ("pin", "pin"),
                         ("pin", "late"), ("compress",), ("watch",), ("off", "on"), ("reload",), ("day",),
                         ("archive",), ("type wait", "edit"), ("late",), ("clear", "rename"), ("hide", "pin"),
                         ("question",)], 4)
    # What the person set: the words, their marks, and whether they pinned it.
    words, marks, theirs, tip, count = "Contract review", set(), False, "chat", 0

    def split():
        return (chats.records.get("chat") or chats.worker_module.Record()).parts((chats.store.sessions.get_title(tip) or ""))

    def split_front(tip):
        title = chats.store.sessions.get_title(tip) or ""
        return title.removesuffix(words) if words else title

    for _ in range(60):
        event = pick.choice(["reply", "pass", "pass", *(e for kind in kinds for e in kind)])
        if event == "reply":
            chats.answers = {name: pick.random() for name in CALM}
            chats.reply(pick.choice(["✅ Done.", "Approved?", "Which one?", "⏳ Running.", "[SILENT]"]), tip)
        elif event == "turn":
            chats.turn("started")
        elif event == "stop":
            chats.turn("terminal", "interrupted", mark=10**9)
        elif event == "question":
            chats.says("Can it do more?", ANSWER, session_id=tip)
        elif event == "ask":
            chats.open = {} if chats.open else {"chat": ["approval"]}
        elif event == "rename":
            count += 1
            # A ✅ in front is a status and not part of the name, except in a title from before the first pass.
            seen = not (chats.records.get("chat") or chats.worker_module.Record()).idle
            words, marks = pick.choice([f"Lease {count}", f"✅ Lease {count}", f"Lease {count} ".ljust(100, "x")]), set()
            chats.store.sessions.set_title(tip, words)
            words = words.removeprefix("✅ ") if seen else words
            chats.records.change("chat", manual_wait=False, found_wait=False)
        elif event == "edit":  # the words behind the emoji, as the apps' rename box offers them
            title = (chats.store.sessions.get_title(tip) or "")
            if words and title.endswith(words):
                count += 1
                chats.store.sessions.set_title(tip, title.removesuffix(words) + f"Edited {count}")
                words = f"Edited {count}"
        elif event == "mark":
            mark = pick.choice(["top", "low", "wait", "done", "clear"])
            shown = "⏱" in split_front(tip)
            answer = asyncio.run(plugin.module.mark_session_title(mark, tip, chats.records))
            if not answer.startswith("Could not") and mark != "done":  # no room for it in the title; done is no mark
                if mark == "wait":  # also takes off one that is not theirs
                    marks = marks - {mark} if shown else marks | {mark}
                else:
                    marks = set() if mark == "clear" else marks ^ {mark}
        elif event == "pin":
            now = chats.pinned(tip)
            chats.store.sessions.set_pinned(tip, not now)
            theirs = not now
            chats.pass_() if chats.on else None  # an unpin and pin between two passes cannot be told apart
        elif event == "compress":
            count += 1
            _compress(chats, tip, f"tip{count}")
            tip = f"tip{count}"
        elif event == "watch":
            _watch(chats, "sms", pick.choice(["watching", "finished"]), session_id=tip)
        elif event in ("off", "on"):
            chats.on = event == "on"
            if not chats.on:
                chats.off()
        elif event == "reload":
            chats.records.close()
            chats.records = type(chats.records)(chats.tmp_path / "data")
            chats.worker.records = chats.records
        elif event == "day":  # and they read the chat
            chats.now += 90_000
            chats.sql("UPDATE sessions SET last_read_at = ? WHERE id = ?", chats.now, tip)
        elif event == "clear":  # the title, until the next one
            words, marks = "", set()
            chats.store.sessions.set_title(tip, None)
            chats.pass_() if chats.on else None  # a new name within one pass looks like an edit of the old one
        elif event == "hide":  # and unpin; a pin shows the chat again
            chats.sql("UPDATE sessions SET hidden = 1, pinned = 0 WHERE id = ?", tip)
            theirs = False
            chats.pass_() if chats.on else None
            chats.sql("UPDATE sessions SET hidden = 0 WHERE id = ?", tip)
        elif event == "late":  # the pass stops, because a newer reply comes while Jev answers
            chats.reply("Progress report.", tip)
            late = iter(["⏳ Running."])
            chats.during_jev = lambda late=late, tip=tip: [chats.reply(text, tip) for text in late]
        elif event == "type wait" and not (chats.records.get("chat") or chats.worker_module.Record()).idle:
            chats.pass_() if chats.on else None  # new words and a ⏱️ between two passes look like an edit of the words
            title = (chats.store.sessions.get_title(tip) or "")
            if chats.on and words and "⏱️" not in title and len(title) < 97:  # one that is there before the first pass counts as automatic
                front = next((i for i, c in enumerate(title) if c not in "🔺🐌"), len(title))
                gap = " " if title[front:front + 1].isalpha() else ""
                chats.store.sessions.set_title(tip, f"{title[:front]}⏱️{gap}{title[front:]}")
                marks = marks | {"wait"}
        elif event == "archive" and chats.on:
            chats.store.sessions.set_archived(tip, True)
            chats.pass_()
            assert not chats.pinned(tip)
            chats.store.sessions.set_archived(tip, False)
            theirs = False
        if event == "pass" and chats.on:
            chats.pass_()
            chats.pass_()  # the first one stops when a newer reply comes meanwhile
            title, (_, _, base) = (chats.store.sessions.get_title(tip) or ""), split()
            assert base == words, (event, title)
            front = title.removesuffix(words)
            assert sum(front.count(s) for s in ("✋", "⏳", "✅", "⚠️")) <= 1, title
            if len(words) in (0, 100):
                pass  # no room to show what the pin is for
            elif chats.records.get("chat").chosen is not None:
                pass  # the title shows what the person left there
            elif "🐌" not in front and chats.records.get("chat").answer_at and not chats.worker._wrote_since(
                    chats.reader, "chat", chats.records.get("chat").answered):
                assert chats.pinned(tip), title  # an answer that they have not seen
            elif "🐌" in front or not ("✋" in front or "✅" in front and "⏱️" not in front):
                assert chats.pinned(tip) == theirs, title
            else:
                assert chats.pinned(tip) or chats.records.get("chat").pin_refused, title
            before = chats.records.all()
            chats.pass_()
            assert ((chats.store.sessions.get_title(tip) or ""), chats.records.all()) == (title, before)
        if theirs:
            assert chats.pinned(tip), event
    chats.off()
    emoji = {"top": "🔺", "low": "🐌", "wait": "⏱️"}
    prefix = "".join(emoji[m] for m in ("top", "low", "wait") if m in marks)
    assert (chats.store.sessions.get_title(tip) or "").replace(" ", "") == f"{prefix}{words}".replace(" ", "")
    assert chats.pinned(tip) == theirs


def test_a_pass_during_the_import_of_the_gateway_is_skipped_quietly(chats, monkeypatch, caplog):
    import sys
    import types

    monkeypatch.setitem(sys.modules, "gateway.run", types.ModuleType("gateway.run"))  # nothing in it is defined yet
    ticks = iter([False, True])
    monkeypatch.setattr(chats.worker.stop, "wait", lambda seconds: next(ticks))
    loop = threading.Thread(target=chats.worker.run)
    loop.start()
    loop.join(30)
    assert not loop.is_alive()
    assert next(ticks, None) is None  # the pass ran
    assert [record.getMessage() for record in caplog.records if record.name == chats.worker_module.__name__] == []


@pytest.fixture
def phone(chats, monkeypatch):
    """The connector's module as Hermes loads it, and a send through it as at the end of a turn."""
    import sys
    import types

    notify = importlib.import_module(chats.worker_module.__name__.replace(".worker", ".notify"))
    module = types.ModuleType("hermes_plugins.hermes_mobile_app_connector__home_1.push.adapter")
    sent = []
    module._deliver_in_background = lambda payload, relay=None: sent.append(payload["body"])
    monkeypatch.setitem(sys.modules, module.__name__, module)
    monkeypatch.setattr(notify, "FIND_SECONDS", 0.5)
    monkeypatch.setattr(notify, "LOOK_SECONDS", 0.05)
    gate = chats.worker.push = notify.PinnedOnly("default", lambda: True, chats.worker._sender, wait=20)
    chats.worker._store = chats.store
    gate.attach()
    gate.attach()

    def push(body, kind="reply", session_id="chat", profile="default", **origin):
        module._deliver_in_background(
            {"kind": kind, "body": body[:1500], "hermes": {"session_id": session_id, "profile": profile, **origin}})

    def reply(text, session_id="chat", held=False, stored=None, **origin):
        """A whole turn. A *held* reply is hidden until the turn is over, like each answer to a background result. What
        is *stored* can differ."""
        turn = f"turn-{chats.now}"
        row = chats.reply(stored or text, session_id, **({"display_kind": "hidden"} if held else {}))
        gate.turn_replied(turn, text, [{"role": "user", "content": "Go on.", "timestamp": chats.now - 0.5},
                                       {"role": "assistant", "content": stored or text, "timestamp": chats.now}])
        push(text, session_id=session_id, turn_id=turn, **origin)
        return row

    def wait():
        for thread in threading.enumerate():
            if thread.name == "pinned-push":
                thread.join(30)
                assert not thread.is_alive()  # quiet, and not just still waiting
        return sent

    return SimpleNamespace(push=push, reply=reply, wait=wait, sent=sent, gate=gate)


def test_every_loaded_copy_of_the_connector_gets_the_gate(phone, monkeypatch):
    import sys
    import types

    def load(name):
        module = types.ModuleType(name)
        module._deliver_in_background = lambda payload, relay=None: None
        monkeypatch.setitem(sys.modules, name, module)
        return module

    def gated(module):
        return getattr(module, "_pinned_only_gates", {}).get("default") is phone.gate

    prefix = "hermes_plugins.hermes_mobile_app_connector"
    first = next(name for name in sys.modules if name.startswith(prefix) and name.endswith(".push.adapter"))
    monkeypatch.setitem(sys.modules, "hermes_plugins.other", types.ModuleType("other"))
    last = types.ModuleType("last")
    monkeypatch.setitem(sys.modules, "hermes_plugins.last", last)
    phone.gate.attach()
    before = len(sys.modules), next(reversed(sys.modules))

    # A copy takes the place of another plugin: as many modules as before, and the same one is the newest.
    monkeypatch.delitem(sys.modules, "hermes_plugins.other")
    second = load(f"{prefix}__home_2.push.adapter")
    monkeypatch.delitem(sys.modules, "hermes_plugins.last")
    monkeypatch.setitem(sys.modules, "hermes_plugins.last", last)
    assert (len(sys.modules), next(reversed(sys.modules))) == before
    phone.gate.attach()
    assert gated(second)

    same = load(first)  # a reload under the same name
    late = load(f"{prefix}__home_3.push.adapter")
    del late._deliver_in_background  # still loading at the first look
    phone.gate.attach()
    late._deliver_in_background = lambda payload, relay=None: None
    phone.gate.attach()
    assert gated(same) and gated(late)


@pytest.mark.parametrize("title, text, notifies", [
    ("Contract review", "Approved?", True),
    ("Contract review", "✅ Sent.", True),
    ("Contract review", "⏳ Nothing needs you.", False),
    ("🐌 Contract review", "Approved?", False),
    ("Contract review", "⏳ Nothing needs you.\n\n**Waiting on**: the trial. Expected: 3 days.", False),
    ("Contract review", "Merged.\n\n**Waiting on**: the trial. Expected: 3 days.", False),
    ("Contract review", "✅ Fixed.\n\n- **✋:** it needs you.", True),
    ("Contract review", "Merged.\n\n**Waiting on**: the build. Expected: minutes.", False),
    ("Contract review", "⚠️ No reply: session storage was busy.", False),
    ("Contract review", "⏳ Build in progress.\n✋ Can I release it?\n\n**Waiting on**: the check. Expected: 20 minutes.",
     True),
    ("⏱️ Contract review", "✅ Sent.", False),
    ("⏱️ Contract review", "Approved?", True),
])
@pytest.mark.parametrize("own_pin", [True, False])
def test_only_a_reply_that_earns_a_pin_notifies(chats, phone, mark, title, text, notifies, own_pin):
    chats.pass_()
    if title.startswith("⏱️"):
        mark("wait")
    else:
        chats.store.sessions.set_title("chat", title)
    chats.store.sessions.set_pinned("chat", own_pin)
    phone.reply(text)
    chats.pass_()
    assert phone.wait() == ([text] if notifies else [])


@pytest.mark.parametrize("held", [True, False])
@pytest.mark.parametrize("before, text", [
    ("Approved? Not yet.\n**Waiting on**: the build.", "Approved?"),
    ("Still yes or no?\n**Waiting on**: the build.", "Still yes or no?\n**Waiting on**: the build."),
    ("Built. " * 300 + "\n**Waiting on**: the release.", "Built. " * 300 + "\n✋ Approve the release?"),
])
def test_a_reply_is_not_judged_by_an_earlier_one(chats, phone, before, text, held):
    chats.reply(before)
    chats.pass_()
    chats.answers = {**CALM, "asks": 0.9}
    row = phone.reply(text, held=held)
    if held:
        chats.pass_()
        time.sleep(0.3)
        assert phone.sent == ([] if before == text else [text[:1500]])  # only behind a waiting line can a question hide
        chats.sql("UPDATE messages SET display_kind = NULL WHERE id = ?", row)
    chats.pass_()
    assert phone.wait() == [text[:1500]]


@pytest.mark.parametrize("answers, notifies", [(CALM, False), ({**CALM, "asks": 1.0}, True)])
@pytest.mark.parametrize("text, stored", [
    ("I texted +1 512 555 0100 about it.\n**Waiting on**: the build.",
     "I texted [PHONE] about it.\n**Waiting on**: the build."),
    ("The first part, which was cut off. And the rest.\n**Waiting on**: the build.",
     "And the rest.\n**Waiting on**: the build."),
])
def test_a_reply_that_is_stored_differently_has_the_same_verdict(chats, phone, answers, notifies, text, stored):
    chats.answers = answers
    phone.reply(text, stored=stored)
    chats.pass_()
    assert phone.wait() == ([text] if notifies else [])


@pytest.mark.parametrize("asks", [0.0, 1.0])
@pytest.mark.parametrize("wait", ["", "\n\n**Waiting on**: the trial. Expected: 3 days."])
def test_a_question_that_only_jev_finds_behind_an_hourglass_notifies(chats, phone, asks, wait):
    chats.answers = {**CALM, "asks": asks}
    phone.reply("⏳ Still building. I need your yes or no on the index first." + wait)
    chats.pass_()
    assert (chats.pinned(), len(phone.wait())) == (bool(asks), int(asks))


def test_a_reply_that_says_it_needs_nothing_stays_quiet_whatever_jev_finds(chats, phone):
    chats.answers = {**CALM, "asks": 1.0}
    phone.reply("⏳ Nothing needs you.\n\nThe call to the plumber is yours. Tell me once it is done.")
    chats.pass_()
    assert (chats.title(), chats.pinned(), phone.wait()) == ("⏳ Contract review", False, [])


def test_a_chat_that_an_earlier_version_took_for_a_question_is_corrected(chats):
    chats.reply("⏳ Nothing needs you.\n\nThe call to the plumber is yours.")
    chats.pass_()
    chats.store.sessions.set_title("chat", "✋ Contract review")
    chats.store.sessions.set_pinned("chat", True)
    record = chats.records.get("chat")
    chats.records.change("chat", written=record.written._replace(title="✋ Contract review", wanted="✋ Contract review", status="✋"),
                         answers={**CALM, "asks": 0.88}, pinned=True, pin_seen=True,
                         pin_about=f"✋ False {record.reply_at}")
    chats.pass_()
    assert (chats.title(), chats.pinned()) == ("⏳ Contract review", False)


def test_a_question_in_the_first_part_of_a_reply_notifies(chats, phone):
    text = "**✋ Call the insurer** before 10 PM.\n\nThe build runs."
    phone.reply(text, stored="The build runs.")
    chats.pass_()
    assert phone.wait() == [text]


def test_a_turn_without_a_reply_of_its_own_is_not_judged_by_an_earlier_one(chats, phone):
    chats.worker._outside_watches = lambda: {"chat"}
    chats.reply("✅ Sent.")
    chats.pass_()
    phone.gate.turn_replied("turn", "It stopped.", [{"role": "assistant", "content": "✅ Sent.", "timestamp": chats.now},
                                                    {"role": "user", "content": "Go on.", "timestamp": chats.now + 1}])
    phone.push("It stopped.", turn_id="turn")
    assert phone.wait() == ["It stopped."]


@pytest.mark.parametrize("text, notifies", [
    ("Built. " * 211 + "\n**Waiting on**: CI to finish.\n\n✋ Approve the rollback?", True),
    ("⏳ " + "Built. " * 300, False),
    ("⚠️ No reply: session storage was busy.", False),
    ("Built.\n**Waiting on**: CI to finish.", False),
])
def test_a_turn_that_ended_during_a_reload_is_judged_by_what_is_certain(chats, phone, text, notifies):
    phone.push(text, turn_id="unseen")
    assert phone.wait() == ([text[:1500]] if notifies else [])


def test_a_closing_silence_marker_does_not_hide_that_a_reply_waits(chats, phone):
    phone.gate.wait = 1.5
    phone.reply("The first round passed.\n**Waiting on**: the build.\n\nNO_REPLY")
    chats.pass_()
    assert phone.wait() == []


@pytest.mark.parametrize("before, status", [("⏳ Running.", "⏳"), ("Approved?", "✋"), ("✅ Sent.", "✅")])
def test_a_note_that_nothing_is_new_changes_nothing(chats, phone, before, status):
    phone.reply(before)
    chats.pass_()
    chats.store.sessions.set_pinned("chat", False)
    chats.pass_()
    sent, asked = len(phone.wait()), len(chats.asked)
    phone.reply("That was the first run. The rerun still goes on.\n\n[SILENT]")
    assert chats.title() == f"{status} Contract review"
    assert (chats.pinned(), len(phone.wait()), len(chats.asked)) == (False, sent, asked)
    phone.reply("The rerun failed.\n\n✋ Shall I repair it?\n\n[SILENT]")
    assert chats.title() == "✋ Contract review"
    assert (chats.pinned(), len(phone.wait())) == (True, sent + 1)


def test_a_held_reply_that_waits_stays_quiet(chats, phone):
    row = phone.reply("The first round passed.\n**Waiting on**: the build.", held=True)
    chats.pass_()
    time.sleep(0.7)
    assert phone.sent == []
    chats.sql("UPDATE messages SET display_kind = NULL WHERE id = ?", row)
    chats.pass_()
    assert phone.wait() == []


def test_a_question_behind_the_end_of_the_preview_notifies(chats, phone):
    text = "x" * 1470 + "\n**Waiting on**: the vendor's price.\n\n✋ Should we proceed?"
    phone.reply(text)
    chats.pass_()
    assert phone.wait() == [text[:1500]]


@pytest.mark.parametrize("text, notifies", [("✋ Pick a time.", True), ("Merged.\n**Waiting on**: the build.", False)])
def test_a_reply_is_judged_by_itself(chats, phone, text, notifies):
    """Neither its own turn that still closes, nor the next turn or an open prompt, changes what it earns."""
    chats.turn("started")
    chats.open = {"chat": ["approval"]}
    phone.reply(text)
    chats.pass_()
    assert phone.wait() == ([text] if notifies else [])


def test_a_reply_without_a_verdict_notifies_unless_it_waits(chats, phone):
    phone.gate.wait = 1.5
    chats.answers = RuntimeError("down")
    phone.reply("The show rate is 41%.")
    chats.pass_()
    phone.wait()
    phone.reply("No pass sees this one.")
    phone.wait()
    phone.reply("⏳ Nor this one.")
    phone.push("This one is not stored.", turn_id="other")
    phone.push("⏳ Nor is this one.", turn_id="other")
    phone.push("⏳ A reply of another profile.", profile="odeon")
    assert sorted(phone.wait()) == ["No pass sees this one.", "The show rate is 41%.", "This one is not stored.",
                                    "⏳ A reply of another profile."]


def test_a_reply_that_ends_in_a_wait_stays_quiet_when_jev_is_down(chats, phone):
    chats.answers = RuntimeError("down")
    phone.reply("Merged.\n**Waiting on**: the build.")
    chats.pass_()
    assert phone.wait() == []


def test_a_failed_lookup_keeps_a_waiting_reply_quiet(chats, phone, monkeypatch):
    def fail(session_id, kind):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(phone.gate, "look", fail)
    phone.reply("⏳ Doing it.")
    phone.reply("Approved?")
    assert phone.wait() == ["Approved?"]


@pytest.mark.parametrize("title, notifies", [("Contract review", True), ("🐌 Contract review", False)])
@pytest.mark.parametrize("compressed", [True, False])
def test_a_prompt_notifies_unless_the_chat_is_low(chats, phone, title, notifies, compressed):
    chats.store.sessions.set_title("chat", title)
    if compressed:
        _compress(chats)
        chats.sql("UPDATE sessions SET title = NULL WHERE id = 'chat'")
        chats.sql("UPDATE sessions SET title = ? WHERE id = 'tip'", title)
    phone.push("Run it?", kind="approval")
    assert phone.wait() == (["Run it?"] if notifies else [])


def test_an_indented_waiting_reply_stays_quiet(chats, phone):
    phone.reply("{\n" + "        \"a\": 1,\n" * 200 + "}\n**Waiting on**: the build.")
    chats.pass_()
    assert phone.wait() == []


@pytest.mark.parametrize("old_low", [True, False])
def test_a_prompt_that_names_the_chat_before_a_reset_follows_the_new_one(chats, phone, monkeypatch, old_low):
    chats.store.sessions.set_title("chat", "🐌 Before" if old_low else "Before")
    chats.add("new", "Contract review" if old_low else "🐌 Contract review")
    monkeypatch.setattr(type(chats.store.bindings), "receipt", lambda self, session_id: SimpleNamespace(
        current_target="new"))
    phone.push("Run it?", kind="approval")
    assert phone.wait() == (["Run it?"] if old_low else [])


@pytest.mark.parametrize("platform", ["cron", "webhook", "msgraph_webhook"])
def test_automations_notify(chats, phone, platform):
    chats.sql("UPDATE sessions SET source = ?, created_source = ? WHERE id = 'chat'", platform, platform)
    phone.reply("⏳ Report.", platform=platform)
    phone.push("Run it?", kind="approval")
    phone.push("Daily report", kind="delivery")
    assert sorted(phone.wait()) == ["Daily report", "Run it?", "⏳ Report."]


@pytest.mark.parametrize("columns", ["source = 'desktop'", "source = 'local', created_source = 'cron'"])
def test_a_chat_that_a_person_goes_on_with_is_no_automation(chats, phone, columns):
    chats.sql(f"UPDATE sessions SET {columns} WHERE id = 'chat'")
    phone.reply("⏳ Working on your follow-up.", platform="desktop")
    phone.reply("Approved?", platform="desktop")
    assert phone.wait() == ["Approved?"]


@pytest.mark.parametrize("made_by", ["subagent", "kanban"])
def test_helper_agents_do_not_notify(chats, phone, made_by):
    chats.sql("UPDATE sessions SET created_source = ? WHERE id = 'chat'", made_by)
    phone.reply("Approved?")
    assert phone.wait() == []


@pytest.mark.parametrize("compressed", [True, False])
def test_a_scheduled_report_in_the_bot_chat_notifies(chats, phone, compressed):
    chats.sql("UPDATE sessions SET title = 'Bot Chat', hidden = 1 WHERE id = 'chat'")
    if compressed:
        _compress(chats)
        chats.sql("UPDATE sessions SET title = NULL WHERE id = 'tip'")
        chats.sql("UPDATE sessions SET title = 'Bot Chat' WHERE id = 'chat'")
    phone.reply("⏳ Build running.", "tip" if compressed else "chat")
    assert phone.wait() == ["⏳ Build running."]


def test_an_unloaded_gate_lets_everything_through(chats, phone):
    phone.reply("This waits while the plugin unloads.")
    phone.gate.close()
    phone.push("⏳ After.")
    assert sorted(phone.wait()) == ["This waits while the plugin unloads.", "⏳ After."]
