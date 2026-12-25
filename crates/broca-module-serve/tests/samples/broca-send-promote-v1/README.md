# A waiting message moved into the running turn

`session.promote` moves a message that waits for the end of the running turn
(`delivery: "queue"`) into that turn (llm-runner `send_promote`). Each scenario is one
chat. A file is named `<scenario>.<step>.<operation>.<request|reply>.json`, and the
steps are numbered in the order they happened.

| Scenario | What happens |
| --- | --- |
| `next-step` | The message waits, is promoted, and is there at the running turn's next step: `delivered.as` is `step`. |
| `next-turn` | It is promoted, but the turn is stopped before another step. It starts the next turn: `delivered.as` is `turn`. |
| `repeat` | The same request again gets the first answer: at once, after a restart in the middle of the turn, and after the message was delivered. A new `request_id` is decided anew and answers `delivered`. |
| `not-moved` | The answers that move nothing. No turn is active: `not_promoted`, and the message keeps waiting. A message that was never sent, or was withdrawn: `not_queued`. One that started its own turn: `delivered`. |
| `refused` | The operation's own refusals: `invalid_params` for a missing, a malformed and an unknown member, `scope_owner_mismatch` for another module, `request_id_reuse`, and `session_moving` for a chat that is moving to another harness. None of them changes the message. |

Beside the promote request and its answer there are the replies to:

- `session.send_status` with `{"send_id": "waits"}`: the message's own status. A promotion
  adds no state. The message reads `pending` until a step or a turn has it. Once delivered, its
  `delivered` receipt has `as: "step"` with `ref` naming the stored message (the `mid` of its row
  in `session.read`, or of the row holding its tool result) when it joined the turn, and
  `as: "turn"` with `ref` naming the run it started when it started one. Take the run from `run_id`,
  never from a step's `ref`: deliveries recorded without their message keep answering with the
  run's id in `ref`.
- `session.head` with `{}`. It doesn't show a promotion either.
- `session.read` with `{"include_display_facts": true}`, as the last step (`end`).

`*.session.subscribe.frames.jsonl` holds what a subscriber that asked for
`{"from": "live"}` got, one frame a line. A promotion has no event of its own: a reader sees
the message when a step or a turn has it. `repeat` has one such file before and one after the
restart.

The replies and frames come from Model Runner's real serve connection, in one process with
a scripted model and tool. The chat, its text and the names are synthetic. The recorder keeps
the bytes as they were sent, except that it fixes the ids, cursor digests, history versions
and every time (each reads 1800000000000). A run is named after the message that starts it or
would start it.

To record the set again on Linux, run this from the repository root:

```sh
BROCA_UPDATE_GOLDEN=1 cargo nextest run --locked -p broca-module-serve \
  --features test-clock -E 'binary(=send_promote_samples) & test(=send_promote_samples)'
```

Without `BROCA_UPDATE_GOLDEN` the same test fails when Model Runner answers anything else.
