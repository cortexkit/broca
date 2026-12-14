# Around message, v1

These are raw request and terminal reply bodies from the real `ck-broca`, supervised by a
private real `ck-subc` daemon. An in-process loopback model and tool provider supply scripted
content; they never contact a model service or execute a real tool. The project root, session
name, prompts, replies, tool arguments, and tool result are synthetic.

The chat has two turns. Turn one stores a person message, an assistant message containing text
and one tool call, the tool result, and the assistant's final text. Turn two stores another
person message and a text-only assistant reply. Model Runner assigns all session IDs, message
IDs, cursors, and timestamps, so re-recording changes those values and the checksums.

| File | Meaning |
| --- | --- |
| `role.describe.request.json` / `.reply.json` | Model Runner's declared role, operations, and capabilities. The capture disables the conformance-only tool-routes declaration. |
| `session.head.request.json` / `.reply.json` | The completed chat's head after both turns. |
| `session.read.request.json` / `.reply.json` | The whole chat from ordinal 1, with display facts and rich UI enabled. |
| `session.history.turn-1.request.json` / `.reply.json` | `from_mid` names turn one's first assistant entry (the entry carrying the tool call), with `limit: 1`. The reply starts at that entry. |
| `session.history.turn-2.request.json` / `.reply.json` | The same seek for turn two's assistant entry. |
| `session.history.unknown-mid.request.json` / `.reply.json` | A seek to a well-formed mid the chat never contained, and Model Runner's `unknown_mid` refusal. The mid uses the recorded mid vocabulary with the largest `u64` position. |
| `README.md` | This description and the regeneration commands. |
| `SHA256SUMS` | SHA-256 for every file in this set except `SHA256SUMS` itself. |

Requests and replies are the exact compact bytes returned by the routes; they are deliberately
not reformatted. The recorder keeps all replies in memory until both seeks and the unknown-mid
refusal have been validated, so a failed seek does not replace a valid capture.

Re-record from the repository root with the staged caller stand-in and the separately built
daemon. The paths below match the local recorder setup:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 \
  BROCA_RECORD_AROUND_MESSAGE=1 BROCA_REQUIRE_SUBC=1 \
  SUBC_CORE_BIN="$HOME/.cache/broca-subc-target/debug/ck-subc" \
  FAKE_AFT_STUB_BIN="$PWD/.test-rigs/fake-aft-stub" \
  cargo nextest run --locked -p broca-module-serve \
  --test llm_runner_conformance \
  -E 'test(=around_message::record_around_message_samples)'
```

Check the committed capture without starting the daemon:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 \
  cargo nextest run --locked -p broca-module-serve \
  --test llm_runner_conformance \
  -E 'test(=around_message::around_message_samples_decode_and_seek_to_the_requested_mids)'
```
