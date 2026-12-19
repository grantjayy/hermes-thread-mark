# Hermes Thread Mark

`/mark` adds or removes priority emoji at the front of a Discord thread name, or of the chat title in the Hermes apps and CLI. You can see which conversations need attention without opening them.

## Why

- Stock Hermes does not mark Discord thread names by priority.
- Priority emoji help you sort many parallel agent threads by eye.
- The Discord slash command answers while an agent turn runs.

## Requirements

- Use [Hermes Agent Oren](https://github.com/grantjayy/hermes-agent-oren). The plugin uses its Discord command hook and gateway internals. See the [reference](docs/reference.md) for the test host revision.
- Connect the Hermes gateway to Discord with the host's `discord` extra and a Discord bot token. The bot needs permission to rename threads.

## Install

1. Run `hermes plugins install grantjayy/hermes-thread-mark` in the Hermes profile that serves your Discord bot.
2. Run `hermes plugins enable hermes-thread-mark` in the same profile. If Hermes asks you to restart the gateway, follow its prompt.
3. In a Discord thread, pick `/mark` from the slash command menu and enter `top` in the `args` field.

## Configuration

The plugin has no settings. The empty map shows its full default configuration. Do not paste it into your Hermes config.

```yaml
{}
```

## How it works

Pick `/mark` in a Discord thread and use any of these words in `args`:

- `top`: 🔺
- `low`: 🐌
- `wait`: ⏱️
- `repeat`: 🔁
- `computer`: 💻
- `clear`: remove all marks, with no emoji of its own

Each mark word adds its emoji if absent and removes it if present. Separate words with spaces or commas. Letter case does not matter. With no words, `/mark` shows the current marks.

The slash command renames the thread directly and sends a private reply. You can also type `/mark top` as text when Hermes is idle.

Outside a Discord thread (the Hermes desktop and mobile apps, the CLI, other messaging platforms), `/mark` toggles the same marks on the Hermes chat title instead. It writes the title the way `/title` does, so an automatic title never replaces it, and it refuses a title that another chat already holds. A Discord thread keeps its own name: `/mark` there does not change the Hermes title.

## Tests

Set up the test environment and `gate` function in the [reference](docs/reference.md#run-the-tests). Then run:

```bash
gate "$PLUGIN/tests/test_mark.py" -j 1 --file-retries 0 --file-timeout 900 --scratch-directory "$WORK/tmp/test_mark" -- -p no:cacheprovider --junitxml="$WORK/test_mark.xml"
```

## License

[MIT](LICENSE).