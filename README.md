# Hermes Thread Mark

`/mark` adds or removes priority emoji at the front of the Hermes chat title. It works the same in every client: the Hermes desktop and mobile apps, the CLI, Discord, Slack and other messaging platforms. You can see which conversations need attention without opening them.

## Why

- Stock Hermes does not mark chats by priority.
- Priority emoji help you sort many parallel agent chats by eye.
- The command answers at once, also while an agent turn runs.

## Requirements

- Use [Hermes Agent Oren](https://github.com/grantjayy/hermes-agent-oren). The plugin uses its plugin command dispatch and session store. See the [reference](docs/reference.md) for the test host revision.

## Install

1. Run `hermes plugins install grantjayy/hermes-thread-mark` in the Hermes profile.
2. Run `hermes plugins enable hermes-thread-mark` in the same profile. If Hermes asks you to restart the gateway, follow its prompt.
3. In any chat, send `/mark top`. In Discord, you can also pick `/mark` from the slash command menu and enter `top` in the `args` field.

## Configuration

The plugin has no settings. The empty map shows its full default configuration. Do not paste it into your Hermes config.

```yaml
{}
```

## How it works

Use any of these words after `/mark`:

- `top`: 🔺
- `low`: 🐌
- `wait`: ⏱️
- `repeat`: 🔁
- `computer`: 💻
- `clear`: remove all marks, with no emoji of its own

Each mark word adds its emoji if absent and removes it if present. Separate words with spaces or commas. Letter case does not matter. With no words, `/mark` shows the current marks.

`/mark` changes only the Hermes chat title. It never renames a Discord thread or another platform's conversation. It writes the title the way `/title` does, so an automatic title never replaces it, and it refuses a title that another chat already holds.

## Tests

Set up the test environment and `gate` function in the [reference](docs/reference.md#run-the-tests). Then run:

```bash
gate "$PLUGIN/tests/test_mark.py" -j 1 --file-retries 0 --file-timeout 900 --scratch-directory "$WORK/tmp/test_mark" -- -p no:cacheprovider --junitxml="$WORK/test_mark.xml"
```

## License

[MIT](LICENSE).