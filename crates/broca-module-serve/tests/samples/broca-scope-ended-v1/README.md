# A run that ended because its chat was closed

A service can manage a chat, and what the chat's tools may do comes from it. Model Runner calls
that the chat's scope. When the scope ends while a run still needs a tool, the run waits a minute
for it to come back. When it doesn't, the call is stored as never run and the run ends.

Both sets show the same chat: one question, one tool call, no answer. `now.*` is how such a run
ends from release 0.4.287 on, `before.*` how it ended until then. Stored chats still hold the
older end, so a reader needs both.

| File | Meaning |
| --- | --- |
| `now.run.status.reply.json`, `before.run.status.reply.json` | The reply to `run.status` for the run. |
| `now.run.result.reply.json`, `before.run.result.reply.json` | The reply to `run.result` for the run. |
| `now.session.head.reply.json`, `before.session.head.reply.json` | The reply to `session.head` afterwards. |
| `now.session.subscribe.frames.jsonl` | Every frame of a `session.subscribe` with `from: "live"`, opened before the question was sent, one frame a line. |
| `before.session.subscribe.frames.jsonl` | Every frame of a `session.subscribe` with `from: "start"`, opened on the stored chat. |
| `SHA256SUMS` | SHA-256 of every other file here. |

What tells the two apart:

- **Now** the run's state is `error`. `error` has `class: "permanent"` and
  `provider_code: "scope_ended"`, and its message is for the person. In the frames, a unit of
  type `error` with the same members stands before `run_finished`.
- **Before** the run's state was `interrupted` with the `reason` `scope_ended`, and there was no
  `error`. For a scope that the daemon no longer knew, or whose parent had ended, the older end
  names `scope_not_live` or `scope_parent_ended` there. The newer one always says `scope_ended`.

Either way the call's result says `route_drained`, which means that it never ran, and nothing
runs again by itself: the next message starts a new run once the chat's scope is live again.

The replies and frames come from Model Runner's real serve connection, in one process. The test
answers for the model and says that the scope is gone, without the minute's wait. For `before.*`
it takes the chat as it was before the end and stores the older end after it. That takes one more
record than the older release wrote, so each cursor's `wal_seq`, the number of a record in the
chat's log, is one higher there from the tool's result on.
The chat, its text and the ids are synthetic. The recorder keeps the bytes as they were sent,
except that it fixes the ids, the cursors' digests, the history version and every time: each
time reads 1800000000000.

To record the set again on Linux, run this from the repository root:

```sh
BROCA_UPDATE_GOLDEN=1 cargo nextest run --locked -p broca-module-serve \
  --features test-clock -E 'binary(=scope_ended_samples) & test(=scope_ended_reader_samples)'
```

Without `BROCA_UPDATE_GOLDEN` the same test fails when Model Runner writes anything else than
these files.
