# Per-call outcomes

These are raw request and reply bodies from the in-process Broca serve loop on Linux, for a
runner that declares `call_outcomes` (runner contract section 4.7.2). A scripted model makes three
tool calls in one step: `example-tests` (slow), `example-read` (quick) and `example-say` (fails).
A stand-in provider answers each when the test lets it. The session, the calls and the digest of the
rich UI catalog are synthetic. The serve loop generates ids, cursors and times, so recording again
changes them and the checksums.

In each folder, `session.read.<moment>`, `session.history.<moment>` (display form) and
`session.head.<moment>` are asked at the same moment, and `session.subscribe.frames.jsonl` holds
every frame of a subscriber that attached live before the turn, with `block_order: true`.

What changed since `call-outcomes-v1`: a call that a stopped turn left without an answer ends with
`outcome: "cancelled"` instead of `interrupted`, and the subscriber asks for `block_order`.

`finished/`: the turn ends normally.

| Moment | What happened just before |
| --- | --- |
| `1-all-running` | All three calls started. None has `finished_at`, `outcome` or `output_bytes`. |
| `2-read-finished` | `example-read` ended with `ok`. It has all three facts; no row with results exists yet. |
| `3-say-failed` | `example-say` ended with `error`. |
| `4-bash-finished` | `example-tests` ended. The row with all three results exists now. |
| `5-turn-ended` | The model wrote its last answer. |
| `after_restart` | The runner restarted and read its store again. |

`stopped/`: the person stops the turn after `example-read` ended.

| Moment | What happened just before |
| --- | --- |
| `1-read-finished` | `example-read` ended with `ok`; the other two still run. |
| `2-turn-stopped` | The two running calls were ended without an answer: `outcome` and `unanswered` are `cancelled`, and `output_bytes` counts the text stored for the model. |
| `after_restart` | The runner restarted and read its store again. |

A call's three facts never change after they first appear, and they equal the call's
`tool_finished` event in the frames.

Record again on Linux from the repository root:

```sh
env CARGO_INCREMENTAL=0 BROCA_RECORD_CALL_OUTCOMES=1 \
  cargo nextest run --locked -p broca-module-serve --features test-clock \
  --test session_change -E 'test(/call_outcomes_samples/)'
```
