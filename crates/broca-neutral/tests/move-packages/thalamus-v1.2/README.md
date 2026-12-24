# thalamus-move-package-v1.2

One move package per harness, in the contract's `harness-move/v1` form (`cortexkit-role-llm-runner` §9.29.6), written from one synthetic chat each by the runner's `every_harness_writes_what_its_messages_hold_with_and_without_a_border` test. No live installation, login or personal data was used.

A package is JSON lines: a header object first (`format`, the source, the newest message, the totals), then one object per message, oldest first, each line ending in a newline. A tool result stands at its call. When the harness stores it in a later message, `result_entry` names that message and `result_index` the result's place in it. Photos and files are named by `media_ref`, never inline.

| File | What it holds |
|---|---|
| `native.jsonl` | The chat as the harness stores it, one message per line. |
| `package.jsonl` | The package of the whole chat, without a border. |
| `media.jsonl` | One line per media reference the package uses. `sha256` names the file in `media/`. |
| `media/` | The bytes, each content once. |

The package's id and the session's name are different at each run, so `pkg_sample` and `sample-chat` stand in their place.

Each entry has `facts` since version 1.1: what `session.read` serves beside the message (`harness_move.entry_facts`), so that an app shows a moved message as before. A word in them is a part id of the entry, a number a position in the message that the result slots rebuild. Everything else is as in version 1.

Since version 1.2 the facts of a reply also have `reply_model`: the provider and model that wrote it, as its harness recorded them. A reply whose harness names no model has none; `antigravity`'s chat is such a case, because its steps don't name a model and the chat has no run that would. Nothing else changed.

## Cases

Every chat has a photo, plain text, a call id that a later message uses again, a failed call and a call without a result.

| Harness | Results | Reasoning and signatures |
|---|---|---|
| `opencode2` | Inside the call's own message, one with a photo. | Signed, redacted, a made-up `cortexkit-` signature that doesn't travel, a Gemini signature on a call, and one OpenAI item stored as three parts. |
| `pi` | One message per result, in another order than the calls, one with a photo. | The same, with the OpenAI item stored whole. |
| `claude-code` | Both results in the next message, in another order, with a text beside them and an empty text that takes no place. | Signed, redacted and a made-up signature. |
| `antigravity` | One step per result, in another order than the calls. | A signed thought and signed calls. No signature travels, because the steps don't name the model that made it. |

`opencode2` and `claude-code` each have a text the host wrote (`host_written`). The other two harnesses mark none. Each chat has a message without parts, and Antigravity's has no stored time, so its entry has no `at_ms`. A message that only stores results keeps its role and has no parts.

`signature.data` is the standard base64 of the exact UTF-8 bytes of a text that is never decoded first: Anthropic's `signature` or redacted `data`, Gemini's `thoughtSignature`, or the OpenAI reasoning item as one JSON object. The sample payloads are made up.

## Record again on Linux

```sh
THALAMUS_MOVE_PACKAGE_SAMPLE_DIR="$PWD/target/move-samples" \
  cargo test --locked -p thalamus-harness-runner --lib \
  harness_move::package::tests::every_harness_writes_what_its_messages_hold_with_and_without_a_border
```

Without the variable the test compares its packages with these files. Check the files with `sha256sum -c SHA256SUMS`.
