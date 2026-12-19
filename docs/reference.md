# Hermes Thread Mark reference

## Rename rules

- Marks appear in this order: 🔺 🐌 ⏱️ 🔁 💻. A space separates each mark from the next part of the name.
- The parser accepts an existing ⏱ without its emoji presentation suffix. It deduplicates marks and accepts marks with no spaces between them.
- The plugin trims the end of long names so that they fit in 100 UTF-16 units. It uses `thread` when no base name remains.
- The plugin applies words left to right. `clear low` removes all active marks, then adds 🐌. Invalid words leave the thread unchanged.
- Discord permits two renames per thread in ten minutes. A Discord rate limit or an edit timeout returns a rate-limit message instead of waiting longer.

## Gateway integration

Outside Discord, the typed command reads and writes the session title through `runner.persistence` (`sessions.get_title` and `sessions.set_title`, the store calls behind `/title`). The handler receives `session_id` from the host's plugin command dispatch. The title write is one compare-and-swap transaction, so a competing rename loses instead of being overwritten. Clearing every mark from a title that held only marks leaves the chat untitled.

`register_command` adds `/mark` to the Discord picker and handles typed commands in idle sessions. The Discord handler factory replaces the picker callback. It checks authorization, then responds directly without entering gateway message dispatch. This lets the picker work during an agent turn.

The replacement preserves the command payload so it does not trigger another command sync. If the plugin loads after the bot connects and the command is absent, it registers just `/mark` with Discord.

The typed command uses `gateway.run._gateway_runner_ref`, `runner.adapters`, `runner._profile_adapters`, and `adapter._client` to find the thread. The picker uses `adapter._check_slash_authorization`. The tests check these integration points against the real gateway and adapter, without connecting to Discord.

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