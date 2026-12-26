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


def ask_jev(reply: str, key: str) -> dict[str, float]:
    """The probability of each question in :data:`QUESTIONS`. Raises on any HTTP or shape failure."""
    text = reply.strip()
    if len(text) > _HEAD_CHARS + _TAIL_CHARS:
        text = f"{text[:_HEAD_CHARS]}\n...\n{text[-_TAIL_CHARS:]}"
    response = httpx.post(URL, json={"model": MODEL, "state": {"reply": text}, "questions": QUESTIONS},
                          headers={"Authorization": f"Bearer {key}"}, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    answers = response.json()["answers"]
    values = {name: answers[name]["noul"] for name in QUESTIONS}
    if not all(isinstance(v, (int, float)) and not isinstance(v, bool) and 0 <= v <= 1 for v in values.values()):
        raise ValueError(f"malformed Jev answer: {values!r}")
    return values


def verdict(marked: str, answers: dict[str, float] | None) -> Verdict:
    """*answers* is ``None`` when Jev could not be asked: an unmarked reply then has no status,
    because ✅ could hide a question. Only the reply itself says that work goes on: a finished answer that mentions
    a scheduled check looks like a wait to Jev."""
    status = DONE if marked == LATER else marked
    if answers is None:
        return Verdict(status, False)
    if marked in ("", WAITING, LATER):
        status = NEEDS_YOU if answers["asks"] >= ASKS_MIN else status or DONE
    return Verdict(status, answers["outside"] >= OUTSIDE_MIN)
