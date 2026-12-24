# A chat that moves between runners (v1.1)

What an app is asked and answered when it opens one chat after every step of its life. The chat
comes from another runner, moves from one session of Model Runner to another, goes to another
runner and comes back, with a turn everywhere. The replies are those of the real `ck-broca` under a
real `ck-subc` daemon. The other runner is a stand-in, the first messages are a recorded sample
chat of the kind `claude-code`, and the models are scripted. All names, texts and files are
synthetic.

**What changed since v1.** A message that Model Runner wrote keeps everything that stands beside it
when its chat moves. In v1, messages 24 and 25 lost `run`, `part_orders` and `completed_at` between
the steps 02 and 03, and messages 26 and 27 between 05 and 07. Without them an app couldn't tell
which messages belong to one turn, and the parts of a reply got other names. Now a message is the
same on every page and display row that has it, except for two things:

- A reply that came along has no `output_refs` on its display row. What it refers to is known only in
  the session that ran it, and absent means that nobody can tell now.
- A reply that came along has no `model` on its display row and no `origin` in its message. A move
  carries the model only once reads say it (`reply_model`), which this build doesn't do yet.

The chat, its steps and the requests are those of v1. The ids differ, as in every new recording.

The folders are the steps, in order. A reader can play them one after the other as one chat, whose
session has another name after every move.

| Folder | The session asked | What happened just before |
| --- | --- | --- |
| `01-taken-in-from-another-runner` | `chat-1` | The chat was taken in from the other runner and got its first view, which cuts through one of the messages that came along. Nothing has run here yet. The older messages stay in the other runner's files. |
| `02-after-its-first-turn` | `chat-1` | The chat had one turn here. |
| `03-moved-to-another-session` | `chat-2` | The chat moved to a new session of Model Runner, got a first view there, and the old session was left. The view cuts through the last closed message, which the old session holds. Nothing has run in the new one yet. |
| `04-the-session-it-left` | `chat-1` | Nothing more; the same requests are asked of the session that the chat left. All three are refused `session_left`. |
| `05-after-a-turn-there` | `chat-2` | The chat had a turn in its new session. |
| `06-the-session-left-for-another-runner` | `chat-2` | The chat was exported to the other runner, and its session was left. All three requests are refused `session_left`. |
| `07-back-from-the-other-runner` | `chat-3` | The chat had a turn at the other runner and came back into a new session, with a view that cuts through the last closed message. Nothing has run in it yet. |
| `08-after-a-turn-back-here` | `chat-3` | The chat had a turn in that session. |

Every folder has the same six files:

| Files | Meaning |
| --- | --- |
| `session.head.request.json`, `session.head.reply.json` | The chat's head. It passes `HeadMeta::snapshot_consistent`, and `last_ordinal` is the chat's newest message. |
| `session.read.request.json`, `session.read.reply.json` | The newest page of at most 60 messages, with display facts and closed rows allowed. It starts with the first message that came along into this session or was written here; older ones, which stayed where they were closed, are on further pages. |
| `session.history.request.json`, `session.history.reply.json` | The newest page of display rows, with closed rows allowed. |

`README.md` is this description. `SHA256SUMS` has the SHA-256 of every file except itself.

The bodies are the exact bytes that went over the route. The recorder runs the module with a clock
that stands still and with ids that are the same in every run (`broca_records::repeatable`, in test
builds only), records the chat's life twice, and writes it only if both gave the same bytes. The
ids change when the code that asks for them moves, so a recording made from other code has other
ids.

To record it again, from the repository root, with an absolute path of a new folder:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 \
  BROCA_RECORD_MOVED_CHAT=/absolute/path/of/a/new/folder BROCA_REQUIRE_SUBC=1 \
  SUBC_CORE_BIN="$PWD/.test-rigs/ck-subc" \
  FAKE_AFT_STUB_BIN="$PWD/.test-rigs/fake-aft-stub" \
  cargo nextest run --locked -p broca-module-serve --features test-clock --test it \
  -E 'test(an_app_opens_the_chat_after_every_step)'
```

Copy the folders here and make `SHA256SUMS` anew:

```sh
find . -type f ! -name SHA256SUMS | sed 's|^\./||' | LC_ALL=C sort | xargs shasum -a 256 > SHA256SUMS
```

Check the recording without a daemon:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 \
  cargo nextest run --locked -p broca-module-serve --features test-clock --test it \
  -E 'test(the_recorded_chat_opens_after_every_step)'
```
