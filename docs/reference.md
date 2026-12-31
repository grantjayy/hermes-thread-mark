# Hermes Thread Mark reference

## Title rules

- Marks appear in this order: 🔺 🐌 ⏱️ 🔁 💻. The marks and the status touch each other. One space separates them from the title, unless the title starts with its own emoji.
- The parser accepts an existing ⏱ without its emoji presentation suffix. It deduplicates marks and accepts marks with no spaces between them.
- The plugin applies words left to right. `clear low` removes all active marks, then adds 🐌. Invalid words leave the title unchanged.
- `done` is a status and not a mark: it is stored like a ✅ the person types into the title, `clear` does not remove it, and where ✅ already shows it changes nothing. A command with `done` is refused whole when session status does not follow the chat.
- A title longer than the store's limit is refused, with no change. Clearing every mark from a title that held only marks leaves the chat untitled.

## Gateway integration

`register_command` adds `/mark` with `busy_policy="dispatch"`, so the host runs it at once while a turn runs. The Discord adapter mirrors it into the slash picker and sends a picked command through the same plugin dispatch as typed text.

The handler receives `session_id` from the host's plugin command dispatch. It reads and writes the title through `gateway.run._gateway_runner_ref().persistence` (`sessions.get_title` and `sessions.set_title`, the store calls behind `/title`). The title write is one compare-and-swap transaction, so a competing rename loses instead of being overwritten. The tests check these integration points against the real gateway.

## Session status

One daemon thread per profile (`worker.py`) runs only in the gateway process that serves the profile. Every two seconds it checks whether `state.db` changed, reads each open titled chat and corrects what differs. A restart or a missed event heals on the next pass. Scheduled jobs, subagents, archived and hidden chats, other platforms and Telegram groups outside `telegram.free_response_chats` are never touched.

- **Working and stopped** come from `session_admissions` of the conversation's first session, because compression moves the transcript and not the queue. Only messages from a person count. Text that a person adds to a turn that a background result started gets no row there. Hermes notes only its time (`last-own-message:` in `state_meta`), and a time after the start of the running turn counts as work on their message. A message that Stop holds is not work.
- **Open prompts** are read from the running gateway on every pass, so a reload keeps them.
- **The reply** is the newest one the person can see: hidden drafts, undone turns, silent wakes and the partial text of a stopped turn are never read. A note that closes with a silence marker on its own line and states no status says that nothing is new, so the chat keeps its status and no notification goes out. Fixed rules (`judge.marked_status`) decide first, then TypeSafe Jev. They run again on every pass, so a new version of the rules also corrects chats that were judged before.
- **⏳ comes only from the reply itself**: it starts with ⏳ or its last line starts with `**Waiting on**`. The time after `Expected:` in that line must end within 12 hours, today or overnight. With several times or several waiting lines the first one to end decides. Dates and weekdays are read relative to the day the reply was written, and the first sentence after `Expected:` wins over what explains it. A wait for another day (`3 days`, `tomorrow`, `Monday`) shows ⏱️✅, and a wait without a time that can be read stays ⏳. The time is prose: the rules cover how agents write it, checked on 1,200 real replies, and not every wording. Jev is not asked whether work goes on, because it takes a finished answer that mentions a scheduled check for a wait. A line that starts with ✋ and ends in a question mark, a line `Approved?`, or a clear question that Jev finds shows ✋ also in a reply that waits. Behind the opening line `⏳ Nothing needs you.` what Jev finds does not count: on 1,257 real replies that open so it found one question, and that was wrong. Any other line that starts with ✋ shows ✋ too, except behind an opening ✅: there it is often only mentioned, as in a list of what each emoji means, so Jev decides.
- **An answer in a chat that waits** (⏳ or ⏱️✅, whatever put the ⏱️ there) gets a pin and a notification. Jev reads the reply together with the last message the person typed before it, and answers two questions: does the message ask to know or see something, and does the reply tell it (`ANSWER_QUESTIONS`, both at least 0.8). On 390 real ⏳ replies that chose 23, while approvals and orders with a progress report stayed quiet. Replies to background results count too, until one of them in a waiting chat answers the question. A reply in a chat that does not wait never closes the question, because it can be about other work. Only a message whose own row the chat shows is sent, found by its request id or platform id and never by its text: so none that was undone, that an app wrote hidden, that a policy hook withheld from the model, or that was added to a running turn. The record keeps the number of the answered message and the time of the answer. The pin ends when the person unpins or archives the chat, puts another status there, undoes the answer or types again. A message that an agent sends through the command line (`finite` in the queue) is neither a question nor a sign that the person was there.
- **`/new` ends the wait** of the chat it leaves: background results go to the new chat, so the old one shows ⚠️ instead of ⏳.
- **The Jev model version and the thresholds** are pinned together in `judge.py`; check them against real replies before you change either.
- **Jev failures** show no status for an unmarked reply and retry with growing delays. After each answer the worker reads the chat again, so an archive, a rename, a pin or a switch-off in between wins.
- **Outside waits** are a live `hermes-watchers` watch on Slack, Gmail or SMS, or Jev's answer about the last reply. The chat's own wait for another day shows the same ⏱️, and either shows only beside ✅: a question shows ✋ and new work ⏳ without it.
- **What is a reply** follows Hermes's own display rules (`read_display_message` and the compaction projection).
- **Titles** are written with one compare-and-swap on the exact title that was read. Provenance is kept, so an automatic title can still improve. A title without room for the status stays as the person wrote it. A renamed title that still starts with the status the plugin wrote counts as an edit of the words behind it, because the apps open a rename with the whole title. When a person's title lacks that status or the automatic ⏱️, or has another status in its place, that is their choice (`chosen` in the record): it is shown as they left it until the status or the last reply changes. A title that Hermes gives (`title_source` is not `user`) is never a choice. A status emoji in front of such a title is always the status and never part of the name, except in a title from before session status first saw the chat. Switching off takes off a typed status too.
- **Pins** come off when the work goes on, or by what the person does (archive, unpin, 🐌, a ⏱️ on a finished chat), never by opening the chat or by time. A question or a result older than 90 days gets no new pin. An untitled chat is pinned only while a prompt is open. When a person unpins a chat, it stays unpinned until its status or its last reply changes. A person who pins a chat that session status already pinned, or unpins and pins it within one pass (two seconds), cannot be told apart from session status.
- **One record per conversation**, by the id of its first session, because compression gives a chat new ids. Only the current end of a conversation gets a status.
- **Records** in `status.sqlite3` in the plugin's data directory hold the titles and pins the plugin set, and whether it renamed the Discord thread. Switching off uses them.
- **Discord** renames go through the serving bot's client. The adapter keeps showing the agent the thread name it already knows, so its cached prompt survives. Archived threads are not renamed. Switching off takes the status off the name the thread shows and never sends another chat's title. A thread that cannot be cleaned yet (archived or unreadable) stays noted and is tried again. One chat at a time answers for a thread: the one that Hermes routes it to when it is renamed. The full title is tried first and shortened only when Discord refuses it.
- **Whose Discord name** is asked of Discord before every rename and never stored. Discord writes a line in the thread for each rename, with its author and the new name. When the newest line is not our bot's, the thread is left alone. So is a thread whose history could not be read back far enough: without the right to read it Discord answers with an empty page, exactly as at the beginning of a thread, so only the thread's first message proves the beginning. The worker looks again an hour later. Right before the rename it checks that no newer rename line has come, because a person can also give the same name again. A thread that was never renamed takes the title, and switching off leaves it.
- **One task per thread**, found by its name on the gateway's loop, so a reload cannot overlap an old rename with a new one. A rename is never cancelled: discord.py 2.7.1 blocks all later requests of the bot when one is cancelled during a global rate limit.
- **Two renames per thread in eleven minutes**, counted from Discord's lines. discord.py would hold a third one and send it later without looking at the name again.

A Telegram topic keeps its last status while the agent works, because a tool that copies titles to topics would post a line for each rename.

The worker reads these internals, covered by `tests/test_status.py`: the `sessions`, `messages`, `session_admissions` and `gateway_routing` tables, the session store's holder and lineage pin write, the gateway's session authorities with their live prompts, and the Discord adapter's client and `_semantic_thread_renames`. With `push_pinned_only`, `notify.py` also wraps `_deliver_in_background` in `push/adapter.py` of `hermes-mobile-app-connector` (checked with 2.0.4) and reads the payload's `kind`, `body` and, under `hermes`, `session_id`, `turn_id`, `platform` and `profile`. The hook `post_llm_call` tells the turn's whole reply and, in `conversation_history`, when its last part was stored. The worker knows a reply by that time too, so a notification gets the verdict on its own reply, also when Hermes masks numbers in the stored text. If that function is gone, every notification is sent as before. The same holds in the moment of a plugin reload when the connector is loaded again and this plugin is not yet.

## Run the tests

Use a [Hermes Agent Oren](https://github.com/grantjayy/hermes-agent-oren) checkout at `2f4b211a8d8865353bce4f5e3d60f965a0e3fc69` to match the test-only pins. Use an installed Hermes tool store that contains Python and uv.

Set `HOST`, `PLUGIN`, and `WORK` to absolute paths. `HOST` holds the host checkout and `PLUGIN` holds this repository. Choose a new `WORK` outside live Hermes storage. Set `TOOLS` to the Hermes tool store, such as `$HOME/.hermes/tools`. The recipe only reads that store.

Copy the Python and uv entries into the isolated test directory. Read their entry names from `facts.json` instead of typing them by hand.

```bash
mkdir -p "$WORK/home/tools" "$WORK/userhome" "$WORK/tmp/test_mark" "$WORK/cache"
PM_PY=$(python3 - "$TOOLS" "$WORK/home/tools" <<'PY'
import json
from pathlib import Path
import shutil
import sys

source, target = map(Path, sys.argv[1:])
facts = json.loads((source / "facts.json").read_text())
picked = {name: facts["packages"][name] for name in ("python", "uv")}
for record in picked.values():
    shutil.copytree(source / record["entry"], target / record["entry"], symlinks=True)
(target / "facts.json").write_text(json.dumps({"schema": facts["schema"], "packages": picked}))
print(target / picked["python"]["entry"] / "bin" / "python3")
PY
)
env -i HOME="$WORK/userhome" PATH=/usr/bin:/bin "$PM_PY" -c 'import encodings, sys; print(sys.version)'
```

Build with the host package manager. The host export holds locked runtime requirements but omits its `dev` and `test` groups. The test-only pins supply those groups and PyYAML. None of them adds a plugin runtime dependency.

```bash
cd "$HOST"
pm_build() {
  env -i HOME="$WORK/userhome" PATH=/usr/bin:/bin HERMES_HOME="$WORK/home" \
    HERMES_RUNTIME_DIR="$WORK/home/tools" TMPDIR="$WORK/tmp" PYTHONDONTWRITEBYTECODE=1 \
    "$PM_PY" -B -m pm.build_env "$@"
}
pm_build --source "$HOST" --export-requirements "$WORK/host-export.txt" --extra all --extra discord \
  --cache "$WORK/cache"
cat "$WORK/host-export.txt" "$PLUGIN/requirements.txt" "$PLUGIN/tests/requirements-test.txt" \
  > "$WORK/requirements.txt"
pm_build --requirements "$WORK/requirements.txt" --out "$WORK/test-venv" --python "$PM_PY" \
  --lock "$HOST/uv.lock" --cache "$WORK/cache"
```

Pass the host lock so the package manager applies the dependency overrides used to produce the export.

Define the runner from the host checkout, then run the exact [test command](../README.md#tests). The runner starts each test file in a clean environment.

```bash
gate() {
  env -i HOME="$WORK/userhome" PATH=/usr/bin:/bin:/usr/sbin:/sbin HERMES_HOME="$WORK/home" \
    HERMES_RUNTIME_DIR="$WORK/home/tools" TMPDIR="$WORK/tmp" \
    HERMES_PYTHON="$WORK/test-venv/bin/python" PYTHONDONTWRITEBYTECODE=1 \
    /bin/bash scripts/run_tests.sh "$@"
}
```

Confirm the runner reports `$WORK/test-venv/bin/python`. Check the exit status and the counts in `$WORK/test_mark.xml`. The gate runs one file at a time without retries. It requires zero failures, errors, and skips.
