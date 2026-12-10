# Running pinned call

These are raw request and reply bodies from the in-process Broca serve loop on
Linux. A scripted model runs one turn in a head session with a plan that names a
stand-in for AFT, the shell tool provider. Its catalog advertises a versioned
`bash` tool. The stand-in waits before returning a canned result; it never
executes the command. The session, inputs, and digest identifying the rich UI
catalog are all synthetic.
The serve loop generates the session IDs, message IDs, cursors, and timestamps,
so re-recording can change these values and the checksums.

| File | Moment |
| --- | --- |
| `session.subscribe.request.json` | Opened live before the turn. |
| `session.subscribe.frames.jsonl` | One unmodified frame body per line, from the initial display reset through `run_finished`, including the first step's text and message boundary, `tool_started`, `tool_finished`, and the final reply. |
| `session.read.running.request.json` | Sent after `tool_started` while the provider holds the call, with display facts and rich UI enabled. |
| `session.read.running.reply.json` | Shows the stored assistant step with the call and its start time, but no tool result. |
| `session.head.running.request.json` | Sent while the provider still holds the call. |
| `session.head.running.reply.json` | Reports the run as active. |
| `session.read.completed.request.json` | Sent after `run_finished`, with the same options as the earlier read. |
| `session.read.completed.reply.json` | Shows the same call, now with its finish time, the result, and the final assistant reply. |
| `session.head.completed.request.json` | Sent after the run ends. |
| `session.head.completed.reply.json` | Reports the run as completed. |
| `README.md` | Describes the capture and re-record command. |
| `SHA256SUMS` | Written after capture. Covers every file in this set except itself. |

Re-record on Linux from the repository root:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 BROCA_RECORD_RUNNING_PINNED_CALL=1 \
  cargo nextest run --locked -p broca-module-serve --features test-clock \
  --test session_change -E 'test(=running_pinned_call::running_pinned_call_samples)'
```
