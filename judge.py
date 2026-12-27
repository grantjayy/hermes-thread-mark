"""What a chat's last reply says about its state: fixed markers first, TypeSafe Jev for the rest."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime

import httpx

from .titles import DONE, NEEDS_YOU, STOPPED, WAITING

URL = "https://api.typesafe.ai/v1/systemone"
# A pinned version: the thresholds below were checked on it with 1,900 real replies.
MODEL = "jev-1.16.0"
TIMEOUT_SECONDS = 5.0
ASKS_MIN, OUTSIDE_MIN = 0.8, 0.95
# Checked on 390 real replies that wait: 23 of them answered the person.
ANSWERS_MIN = 0.8
# What a reply says when it only waits for another day. That chat is finished for now, so it shows ⏱️✅.
LATER = "later"
# A longer wait does not end today.
_SAME_DAY_HOURS = 12
# A longer reply is sent as its opening and its end, where the state is stated.
_HEAD_CHARS, _TAIL_CHARS = 2000, 3000

_STOPPED = re.compile(
    r"(⚠️ No reply\b|This turn did not complete|Your request was not processed|Operation interrupted"
    r"|Gateway shutting down|An automated delivery was interrupted)")
_DECISIONS = re.compile(r"^#+\s*\**(Your )?Decisions?( needed)?\b", re.M | re.I)
_APPROVED = re.compile(r"Approved\?\W*$")
_HAND_LINE = re.compile(r"^\W*✋", re.M)
_WAITING_LINE = re.compile(r"\*\*Waiting on")
_ASKED = re.compile(r"^\W*✋.*\?\W*$|^\W*Approved\?\W*$", re.M)
# The agent's own word, alone on the first line. On 1,257 real replies that open so, Jev overruled it once, wrongly: the
# reply gave notes on a step that the person had just said they would do themselves.
_ASKS_NOTHING = re.compile(r"⏳ Nothing needs you\.?[ \t]*(?:\n|$)")
# The line that agents end a reply with while something runs: "**Waiting on**: the build. Expected: 20 minutes." The
# time is prose, so these rules read how the agents write it, checked on 1,200 real replies. Not every wording is read.
_WAIT = re.compile(r"^\W*Waiting on(?:\W*:|\*\*)(?:.*?\bExpected\b\W*(.+))?", re.M)
_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z])")
_FROM_NOW = re.compile(r"\b(from|after) (now|today|tonight)\b", re.I)
# "2 days and 3 hours", "24 hours, 15 minutes": the larger unit tells enough.
_REMAINDER = re.compile(r"(\d[\s-]*(?:days?|hours?|hrs?|h)\b)(?:\s*,)?(?:\s+and)?\s+\d+\s*(?:hours?|hrs?|h|minutes?|mins?|m)\b", re.I)
_HOURS = re.compile(r"(\d+(?:\.\d+)?)(?:\s*(?:–|-|to|or)\s*\d+(?:\.\d+)?)?[\s-]*(?:hours?|hrs?|h)\b", re.I)
_SOON = re.compile(
    r"\b(seconds|minutes?|mins?|moments?|soon|today|tonight|overnight|this (morning|afternoon|evening)"
    r"|(by|before|until|in the) morning|(?<!business )(?<!office )hours?)\b", re.I)
_WEEKDAY = r"(?:mon|tue(?:s)?|wed(?:nes)?|thu(?:rs?)?|fri|sat(?:ur)?|sun)(?:day)?"
_MONTH = (r"(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?|sept?(?:ember)?|oct(?:ober)?"
          r"|nov(?:ember)?|dec(?:ember)?)\b\.?")
_DATE = rf"(?:\d{{4}}-\d\d-\d\d|{_MONTH} \d{{1,2}}|\d{{1,2}} {_MONTH})"
_ANOTHER_DAY = re.compile(
    rf"\b(?:days?|weeks?|weekend|months?|years?|tomorrow|holidays|christmas|{_WEEKDAY}|{_DATE})(?!\w)", re.I)
_MAY_WAIT_OUTSIDE = re.compile(
    r"\b(wait|await|repl(y|ies|ied)|respon[ds]|hear|get back|confirm|sign|review|look(s|ing)? into|ow(e|es|ed)\b|delay"
    r"|pending|until|once|still|not yet|hasn['’]t|haven['’]t|expect|approv|must|ha(s|ve) to|needs? to|before"
    r"|vendor|support|lawyer|attorney|carrier|customer|client|landlord|tenant|team|agent|seller|buyer|insur"
    r"|they|their|he|she|him|her)", re.I)

QUESTIONS = {
    "asks": {
        "type": "noul",
        "instructions": "Does the assistant's `reply` leave something for the user to do now: answer a question, "
                        "make a decision, approve something, or carry out a step themselves?",
        "criteria": {
            "true": {"what": "The reply asks the user for an answer, choice, approval or action, and work depends on it",
                     "examples": ["Approved?", "Which one do you want, A or B?",
                                  "Restart the gateway when you are ready"]},
            "false": {"what": "The reply only informs, or offers optional further help, or waits on something that is "
                              "not the user",
                      "examples": ["Nothing needs you.", "Tell me if you ever want this changed",
                                   "Waiting on the review worker"]},
        },
    },
    "outside": {
        "type": "noul",
        "instructions": "Is the matter in the assistant's `reply` currently waiting for a reply or action from an "
                        "outside person or company, such as a lawyer, vendor, customer, landlord or teammate?",
        "criteria": {
            "true": {"what": "A named person or company outside the assistant must respond or act before the matter moves",
                     "examples": ["Sam is reviewing the contract and has not answered",
                                  "Their support team is looking into the delay"]},
            "false": {"what": "Only the user, the assistant's own workers, software jobs, reviews by AI workers, or a "
                              "scheduled time is pending, or nothing is pending",
                      "examples": ["Waiting on the review worker", "Approved?", "The check runs at 6 PM"]},
        },
    },
}

# About a reply that waits: whether the person can already read in it what they asked for. Two questions, because an
# order gets a full report too, and a question can get a mere "I am looking into it".
ANSWER_QUESTIONS = {
    "wants_answer": {
        "type": "noul",
        "instructions": "Does the user's `message` ask to know or to be shown something: a question, a request for a "
                        "status, an explanation, an opinion, a finding, or a link or file to look at?",
        "criteria": {
            "true": {"what": "The user wants to read an answer, also when the message orders something else besides",
                     "examples": ["How far along is it?", "Status", "Show me the report",
                                  "Yes. And why did the import fail", "I don't get what that means"]},
            "false": {"what": "The user only approves, orders work, corrects, chooses or reports something",
                      "examples": ["Y", "Approved", "Continue", "Add a search box to the page", "I restarted it"]},
        },
    },
    "answers": {
        "type": "noul",
        "instructions": "Does the assistant's `reply` give the user the answer or information that their `message` "
                        "asks for?",
        "criteria": {
            "true": {"what": "The message asks to know or see something, and the reply tells or shows it, at least "
                             "in part",
                     "examples": ["message: Is the server back? reply: Yes, it answers again since noon"]},
            "false": {"what": "The message asks for nothing to read, or the reply only reports that work was "
                              "approved, started or is still running, so the answer is still to come",
                      "examples": ["message: Y reply: The fix is built and in review",
                                   "message: Review the lease reply: The review is running, there is no result yet"]},
        },
    },
}


@dataclass(frozen=True)
class Verdict:
    status: str
    outside: bool


def _ends_today(expected: str, at: float) -> bool | None:
    """Whether a wait for *expected*, written at *at*, ends today. With several times the first one to end decides.
    ``None`` when no time can be read."""
    day = datetime.fromtimestamp(at)
    text = _REMAINDER.sub(r"\1", _FROM_NOW.sub("", expected))
    dates = rf"{day:%Y-%m-%d}|{day:%b}[a-z]*\.? {day.day}(?!\d)|\b{day.day} {day:%b}[a-z]*"
    if not re.search(_DATE, re.sub(dates, "", text, flags=re.I), re.I):
        dates += rf"|(?<!next )\b{day:%a}(?:s|nes|rs?|ur)?(?:day)?\b"  # today's weekday, unless another date says which one is meant
    text = re.sub(dates, "today", text, flags=re.I)
    hours = [float(number) for number in _HOURS.findall(text)]
    words = _HOURS.sub(" ", text)
    if min(hours, default=_SAME_DAY_HOURS + 1) <= _SAME_DAY_HOURS or _SOON.search(words):
        return True
    return False if hours or _ANOTHER_DAY.search(words) else None


def _waits_for_another_day(text: str, at: float) -> bool:
    """Whether the reply waits and nothing that it waits for ends today. What follows the first sentence of a time
    explains it, as in "3 days. I started it today.", and counts only when that sentence has no time."""
    waits = _WAIT.findall(text)
    for expected in waits:
        first = _ends_today(_SENTENCE_END.split(expected)[0], at)
        if (_ends_today(expected, at) if first is None else first) is not False:
            return False
    return bool(waits)


def marked_status(reply: str, at: float) -> str:
    """The status that the reply, written at *at*, states itself, :data:`LATER`, or ``""``."""
    text = reply.strip()
    if _STOPPED.match(text):
        return STOPPED
    waiting = LATER if _waits_for_another_day(text, at) else WAITING
    if text.startswith(WAITING):  # it wins over a ✋ that the reply only talks about, but not over a question
        return NEEDS_YOU if _ASKED.search(text) else waiting
    if _DECISIONS.search(text) or _APPROVED.search(text) or _ASKED.search(text):
        return NEEDS_YOU
    if _HAND_LINE.search(text):  # behind an opening ✅ it is often only mentioned, as in a list of what each emoji means
        return "" if text.startswith(DONE) else NEEDS_YOU
    if _WAITING_LINE.match(text.splitlines()[-1]):
        return waiting
    return DONE if text.startswith(DONE) else ""


def nothing_new(reply: str, at: float) -> bool:
    """Whether the agent closed the reply with a silence marker on a line of its own and states no status in it, as in
    "The rerun still goes on." with "[SILENT]" below. Such a note on a background result changes nothing for the
    person. A marker inside a line is prose, as everywhere in Hermes."""
    from gateway.response_filters import strip_trailing_silence_marker

    said = strip_trailing_silence_marker(reply)
    return said != reply and not marked_status(said, at)


def needs_jev(marked: str, reply: str) -> bool:
    """A reply that states its own status is only asked about when it may describe an outside wait."""
    if marked in (STOPPED, NEEDS_YOU):
        return False
    return marked in ("", WAITING, LATER) or _MAY_WAIT_OUTSIDE.search(reply) is not None


def _shortened(text: str) -> str:
    text = text.strip()
    if len(text) <= _HEAD_CHARS + _TAIL_CHARS:
        return text
    return f"{text[:_HEAD_CHARS]}\n...\n{text[-_TAIL_CHARS:]}"


def ask_jev(reply: str, key: str, message: str = "") -> dict[str, float]:
    """The probability of each question in :data:`QUESTIONS`, or with the person's *message* in
    :data:`ANSWER_QUESTIONS`. Raises on any HTTP or shape failure."""
    questions, state = (ANSWER_QUESTIONS, {"message": message, "reply": reply}) if message else (
        QUESTIONS, {"reply": reply})
    response = httpx.post(URL, json={"model": MODEL, "state": {name: _shortened(text) for name, text in state.items()},
                                     "questions": questions},
                          headers={"Authorization": f"Bearer {key}"}, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    answers = response.json()["answers"]
    values = {name: answers[name]["noul"] for name in questions}
    if not all(isinstance(v, (int, float)) and not isinstance(v, bool) and 0 <= v <= 1 for v in values.values()):
        raise ValueError(f"malformed Jev answer: {values!r}")
    return values


def verdict(marked: str, answers: dict[str, float] | None, reply: str) -> Verdict:
    """*answers* is ``None`` when Jev could not be asked: an unmarked reply then has no status,
    because ✅ could hide a question. Only the reply itself says that work goes on: a finished answer that mentions
    a scheduled check looks like a wait to Jev."""
    status = DONE if marked == LATER else marked
    if answers is None:
        return Verdict(status, False)
    if marked in ("", WAITING, LATER):
        asks = answers["asks"] >= ASKS_MIN and not _ASKS_NOTHING.match(reply.strip())
        status = NEEDS_YOU if asks else status or DONE
    return Verdict(status, answers["outside"] >= OUTSIDE_MIN)
