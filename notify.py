"""Phone notifications only for what gets pinned.

The Hermes Mobile connector sends a notification the moment a reply ends, before session status has judged that reply.
This holds the notification until the worker has. When there is no verdict it is sent: a question must not get lost.
"""

from __future__ import annotations

import contextvars
import logging
import sys
import threading
import time
from collections.abc import Callable
from typing import Any, NamedTuple

from .judge import marked_status
from .titles import NEEDS_YOU, WAITING

logger = logging.getLogger(__name__)

WAIT_SECONDS = 30.0
FIND_SECONDS = 5.0  # for a chat that cannot be looked up, most likely in a busy database
LOOK_SECONDS = 0.5
PREVIEW = 1500  # the connector cuts a longer reply
KEPT = 500  # turns and verdicts
AUTOMATIONS = {"cron", "webhook", "msgraph_webhook"}  # they report on their own, and nobody pins them
_CONNECTOR = "hermes_plugins.hermes_mobile_app_connector"
_PROMPTS = {"approval", "clarify", "sudo", "secret", "input"}


class Sender(NamedTuple):
    """The chat that a notification is about."""

    root: str
    pinnable: bool | None  # ``None``: nobody expects a pin here, like for a scheduled job


class Answer(NamedTuple):
    """What a turn ended with."""

    text: str  # all of it; the notification has only its beginning
    at: float  # when its last part was stored, which is how the worker knows a reply; 0 when nobody could tell


class PinnedOnly:
    """The gate of one profile. The worker reports what each reply earns; the connector's sends wait here for it."""

    def __init__(self, profile: str, enabled: Callable[[], bool], look: Callable[[str, str], Sender | None],
                 wait: float = WAIT_SECONDS) -> None:
        self.profile, self.enabled, self.look, self.wait = profile, enabled, look, wait
        self.closed = False
        self._answers: dict[str, Answer] = {}  # by turn
        self._verdicts: dict[tuple[str, float], bool | None] = {}
        self._changed = threading.Condition()
        self._looked: tuple[int, str] | None = None  # the loaded modules when every connector had this gate
        self._connectors: dict[str, Any] = {}

    # What Hermes and the worker tell

    def turn_replied(self, turn_id: str, text: str, messages: list[Any]) -> None:
        """*messages* is the chat as stored. The text can differ from it: Hermes masks numbers and joins the parts of a
        reply that was cut off."""
        last = next((m for m in reversed(messages) if m.get("role") in ("assistant", "user")), {})
        at = last.get("timestamp") if last.get("role") == "assistant" else None
        from gateway.response_filters import strip_trailing_silence_marker

        with self._changed:
            _keep(self._answers, turn_id, Answer(strip_trailing_silence_marker(text).strip(), float(at or 0)))

    def report(self, root: str, at: float, pin: bool | None) -> None:
        """Whether the reply *at* earns *root* a pin; ``None`` when nobody could tell."""
        with self._changed:
            _keep(self._verdicts, (root, at), pin)
            self._changed.notify_all()

    def close(self) -> None:
        with self._changed:
            self.closed = True
            self._changed.notify_all()

    # The connector's side

    def attach(self) -> None:
        """Put the gate in front of every loaded copy of the connector. A reload of it loads a new copy."""
        # This runs every two seconds in each profile, and a gateway holds thousands of modules. A new one is always
        # the last, so while count and last are the same, only the known copies can have changed.
        try:
            loaded = len(sys.modules), next(reversed(sys.modules), "")
        except RuntimeError:  # another thread imports right now
            loaded = None
        if loaded is not None and loaded == self._looked and all(
                sys.modules.get(name) is module and module._pinned_only_gates.get(self.profile) is self
                for name, module in list(self._connectors.items())):
            return
        connectors: dict[str, Any] = {}
        for name, module in list(sys.modules.items()):
            if name.startswith(_CONNECTOR) and name.endswith(".push.adapter"):
                gates = getattr(module, "_pinned_only_gates", None)
                if gates is None:
                    send = getattr(module, "_deliver_in_background", None)
                    if not callable(send):
                        loaded = None  # still loading: look again next time
                        continue
                    gates = module._pinned_only_gates = {}
                    module._deliver_in_background = _gated(send, gates)
                    logger.info("session status: phone notifications wait for the pin")
                gates[self.profile] = self
                connectors[name] = module
        self._looked, self._connectors = None, connectors
        self._looked = loaded

    def holds(self, payload: dict[str, Any]) -> bool:
        return (not self.closed and payload.get("kind") in {"reply", *_PROMPTS}
                and (payload.get("hermes") or {}).get("platform") not in AUTOMATIONS and self.enabled())

    def allows(self, payload: dict[str, Any]) -> bool:
        origin, prompt = payload["hermes"], payload["kind"] in _PROMPTS
        answer, preview = self._answers.get(str(origin.get("turn_id") or "")), str(payload.get("body") or "")
        if answer is None:  # it ended while this plugin was reloading. A cut preview tells only how it begins.
            answer = Answer((preview if len(preview) < PREVIEW else preview[:1]).strip(), 0)
        begun = time.monotonic()
        while (sender := self._sender(str(origin.get("session_id") or ""), payload["kind"])) is None:
            if self.closed or time.monotonic() - begun >= FIND_SECONDS:
                break
            time.sleep(LOOK_SECONDS)
        if sender and sender.pinnable is not True:
            return sender.pinnable is None
        if prompt:  # an open prompt pins every chat that can have a pin
            return True
        marked = marked_status(answer.text)
        if marked in (WAITING, NEEDS_YOU):  # the reply says it itself, ✋ also in a part that is stored apart
            return marked == NEEDS_YOU
        if sender is None or not answer.at:
            return True
        # Hermes shows the answer to a background result only after the turn, so the worker can see it a moment later.
        key = sender.root, answer.at
        with self._changed:
            self._changed.wait_for(lambda: self.closed or key in self._verdicts, self.wait)
            return self._verdicts.get(key) is not False

    def _sender(self, session_id: str, kind: str) -> Sender | None:
        try:
            return self.look(session_id, kind)
        except Exception as exc:
            logger.warning("session status: no look at the chat of a phone notification (%s)", type(exc).__name__)
            return None


def _keep(kept: dict[Any, Any], key: Any, value: Any) -> None:
    kept.pop(key, None)
    kept[key] = value
    while len(kept) > KEPT:
        kept.pop(next(iter(kept)))


def _gated(send: Callable[..., None], gates: dict[str, PinnedOnly]) -> Callable[..., None]:
    def deliver(payload: dict[str, Any], *args: Any, **kwargs: Any) -> None:
        def held() -> None:
            try:
                allowed = gate.allows(payload)
            except Exception:
                logger.exception("session status: could not judge a phone notification, so it is sent")
                allowed = True
            if allowed:
                send(payload, *args, **kwargs)
            else:
                logger.info("session status: no phone notification for a %s in a chat that is not pinned", payload["kind"])

        try:
            gate = gates.get((payload.get("hermes") or {}).get("profile"))
            hold = gate is not None and gate.holds(payload)
        except Exception:
            logger.exception("session status: could not judge a phone notification, so it is sent")
            hold = False
        if not hold:
            send(payload, *args, **kwargs)
            return
        # The connector reads its relay from the caller's profile, so the thread keeps the caller's context.
        threading.Thread(target=contextvars.copy_context().run, args=(held,), name="pinned-push", daemon=True).start()

    return deliver
