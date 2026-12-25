# The receipt of a message that joined a running turn, naming the stored message

When a message joins a running turn, `session.send` and `session.send_status` answer with
`delivered: {as: "step", ref}`. By the runner contract `ref` names the stored message. These are
Model Runner's answers when the delivery recorded the message it became.

What to know when reading them:

- `ref` is the `mid` that `session.read` serves for the message. The run is in the `run_id` of
  `session.send` and `session.send_status`. The answer to `run.status` for the run id that a queued
  message was given has no `run_id`, so it doesn't say which run the message joined.
- A message that rode on a tool result has no row of its own. `ref` is the `mid` of the row that
  holds the result, and `call_key` names the call. If that row isn't stored yet, only `call_key` is
  there, and `ref` is added once it is.
- With `as: "turn"`, `ref` is still the id of the run that the message started.
- A receipt that was given once never changes. A message that was delivered without its message
  being recorded keeps answering with the run's id, so both forms exist. Take the run from
  `run_id`, never from the `ref` of a step.

Three files (`next-step`, `repeat` and `refused`) hold the answers after a queued message was moved
into the running turn with `session.promote`. The other files are one chat for each way a message
can be sent into a running turn, named `<way>.<step>.<operation>.<request|reply>.json`.

| Way | `delivery` of the message |
| --- | --- |
| `steer` | `"steer"` |
| `ordered-steer` | `["steer"]` |
| `tool-result` | `["tool_result"]` |
| `turn-system` | `["turn_system"]`, sent by another module as a template of the chat's plan |

| Step | What happens |
| --- | --- |
| `1-sent` | The message is sent while a tool runs. It isn't delivered yet, so there is no receipt. |
| `2-delivered` | The turn's next step has it, and the turn still runs. The same send again, and `session.send_status`. |
| `3-finished` | Both again after the turn, and `run.status` for the run id that a queued message was given (the `submission_id` without `sub-`). |
| `end` | `session.read` with `{"include_display_facts": true}`, to find each `ref` in. |

`session.send_status` is asked with `{"send_id": "waits"}` in the first three files and with
`{"send_id": "joins"}` in the others.

The replies come from Model Runner's real serve connection, in one process with a scripted model and
tool. The chats, their text and the names are synthetic. The recorder keeps the bytes as they were
sent, except that it fixes the ids, cursor digests, history versions and every time (each reads
1800000000000). A run is named after the message that starts it or would start it.

To record the set again on Linux, run this from the repository root:

```sh
BROCA_UPDATE_GOLDEN=1 cargo nextest run --locked -p broca-module-serve \
  --features test-clock -E 'binary(=send_promote_samples) & test(=delivered_message::delivered_message_samples)'
```

Without `BROCA_UPDATE_GOLDEN` the same test fails when Model Runner answers anything else.
