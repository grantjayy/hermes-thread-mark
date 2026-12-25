"""What a chat's last reply says about its state: fixed markers first, TypeSafe Jev for the rest."""

from __future__ import annotations

import re
from dataclasses import dataclass

import httpx

from .titles import DONE, NEEDS_YOU, STOPPED, WAITING

URL = "https://api.typesafe.ai/v1/systemone"
# A pinned version: the thresholds below were checked on it with 300 real replies.
MODEL = "jev-1.16.0"
TIMEOUT_SECONDS = 5.0
ASKS_MIN, WAITING_MIN, OUTSIDE_MIN = 0.8, 0.5, 0.95
# A longer reply is sent as its opening and its end, where the state is stated.
_HEAD_CHARS, _TAIL_CHARS = 2000, 3000

_STOPPED = re.compile(
    r"(This turn did not complete|Your request was not processed|Operation interrupted|Gateway shutting down"
    r"|An automated delivery was interrupted)")
_DECISIONS = re.compile(r"^#+\s*\**(Your )?Decisions?( needed)?\b", re.M | re.I)
_APPROVED = re.compile(r"Approved\?\W*$")
_HAND_LINE = re.compile(r"^\W*✋", re.M)
_WAITING_LINE = re.compile(r"\*\*Waiting on")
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
    "waiting": {
        "type": "noul",
        "instructions": "Does the assistant's `reply` say that work it started is still going, or that it is waiting "
                        "for a worker, process, review, date or another person, not the user?",
        "criteria": {
            "true": {"what": "Something other than the user must still finish and the assistant will continue afterwards",
                     "examples": ["Waiting on: the build. Expected: 20 minutes",
                                  "I started a watcher and will report when he replies"]},
            "false": {"what": "No work is pending, or only the user's answer is pending",
                      "examples": ["It is merged and live", "Approved?"]},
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


def marked_status(reply: str) -> str:
    """The status the reply states itself, or ``""``."""
    text = reply.strip()
    if _STOPPED.match(text):
        return STOPPED
    # "⏳ Nothing needs you" wins over a ✋ that the reply only talks about.
    if text.startswith(WAITING):
        return WAITING
    if _DECISIONS.search(text) or _APPROVED.search(text) or _HAND_LINE.search(text):
        return NEEDS_YOU
    if _WAITING_LINE.match(text.splitlines()[-1]):
        return WAITING
    return DONE if text.startswith(DONE) else ""


def needs_jev(marked: str, reply: str) -> bool:
    """A reply that states its own status is only asked about when it may describe an outside wait."""
    if marked == STOPPED:
        return False
    return marked in ("", WAITING) or _MAY_WAIT_OUTSIDE.search(reply) is not None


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
    because ✅ could hide a question."""
    if answers is None:
        return Verdict(marked, False)
    judged = (NEEDS_YOU if answers["asks"] >= ASKS_MIN else WAITING if answers["waiting"] >= WAITING_MIN else DONE)
    return Verdict(marked or judged, answers["outside"] >= OUTSIDE_MIN)
