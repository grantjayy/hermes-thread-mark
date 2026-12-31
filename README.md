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

Session status is off by default. To turn it on, set `session_status` in the profile that owns the chats and give that profile a `TYPESAFE_AI_JEV_KEY`:

```yaml
plugins:
  entries:
    hermes-thread-mark:
      settings:
        session_status: true
```

Reload the plugin or restart the gateway after you turn it on for the first time. Turning it off takes effect at once: the plugin removes the emoji, pins and thread names it added and nothing else.

## How it works

Use any of these words after `/mark`:

- `top`: 🔺
- `low`: 🐌
- `wait`: ⏱️
- `repeat`: 🔁
- `computer`: 💻
- `done`: ✅, only with [session status](#session-status)
- `clear`: remove all marks, with no emoji of its own

Each mark word adds its emoji if absent and removes it if present. `done` and `clear` do not toggle. Separate words with spaces or commas. Letter case does not matter. With no words, `/mark` shows the current marks.

With `session_status` off, `/mark` changes only the Hermes chat title and never renames another platform's conversation. It writes the title the way `/title` does, so an automatic title never replaces it, and it refuses a title that another chat already holds.

## Session status

Session status puts one emoji behind your marks, for example `⏱️✋ Contract review`:

- ✋ needs you: a question, a decision, a step for you or an open approval prompt
- ⏳ the agent works on your message, or its own work still runs and ends today
- ✅ finished: an answer or a result, with nothing left for you to do. A wait for another day counts as finished and shows ⏱️✅, for example a check next Monday or a reply that can take days
- ⚠️ the turn stopped or failed

⏱️ also appears by itself while the chat waits on a person or company outside, or when a finished chat waits for another day. It shows only beside ✅ and leaves when that ends. A ⏱️ you set with `/mark wait` stays until you remove it.

Your own edits win. When you rename a chat and take the emoji off or put another one in its place, the title stays as you left it until the chat has something new: a new reply, a question or new work. `/mark wait` also takes off a ⏱️ that appeared by itself.

`/mark done` shows ✅ in place of the current status, without a rename, and follows the same rule: it stays until the chat has something new. `/mark wait done` turns `⏳ Contract review` into `⏱️✅ Contract review`, and the ⏱️ stays until you remove it. `/mark done` changes nothing in a chat without a title or without session status.

✋ chats are pinned until they stop needing you, and ✅ chats until you archive or unpin them or the work goes on, but not while they have a ⏱️. A chat with a ⏳ or a ⏱️✅ is pinned only when a reply in it answers what you asked. That pin stays, whatever the chat does next, until you unpin or archive the chat or write in it. Reading a chat changes neither its emoji nor its pin. A 🐌 chat is never pinned. A pin you set, and a chat you unpin, stay as you left them. Archiving a chat unpins it, also when you pinned it yourself, because Hermes keeps a pinned chat in the list. Discord threads get the same name as the chat, except while the agent works on your message, because every rename leaves a line in the thread. A thread that a person named keeps that name, and so do archived threads. A thread is renamed at most twice in ten minutes, which is Discord's limit, so its name can lag behind the chat. Set `session_status_discord: false` to leave Discord names out.

Set `push_pinned_only: true` to get phone notifications from the Hermes Mobile connector only for replies that get a chat pinned, so not for ⚠️, for ⏳ or ⏱️✅ without an answer to you, or in a 🐌 chat. A reply waits up to 30 seconds for its status and is sent when there is none, unless it says itself that it waits. Scheduled jobs, webhooks and system notices still notify.

**Privacy:** most states come from the reply's own markers. Replies without one, and replies that may describe a wait, are sent to [TypeSafe](https://typesafe.ai) after Hermes redacts the credentials it recognizes: provider keys, bearer tokens, `NAME=value` secrets, private keys and logins in URLs. It goes by their shape, so a password in a plain sentence (`my password is ...`) is still sent. With a reply in a chat that waits (⏳ or ⏱️) goes the last message you wrote before it, to find out whether the reply answers it. See the [reference](docs/reference.md#session-status).

## Tests

Set up the test environment and `gate` function in the [reference](docs/reference.md#run-the-tests). Then run:

```bash
gate "$PLUGIN/tests/test_mark.py" -j 1 --file-retries 0 --file-timeout 900 --scratch-directory "$WORK/tmp/test_mark" -- -p no:cacheprovider --junitxml="$WORK/test_mark.xml"
gate "$PLUGIN/tests/test_status.py" -j 1 --file-retries 0 --file-timeout 900 --scratch-directory "$WORK/tmp/test_status" -- -p no:cacheprovider --junitxml="$WORK/test_status.xml"
```

## License

[MIT](LICENSE).
