# Messages that a module changed

A person can allow a module to change their messages before they are stored. These are raw request
and reply bodies from the in-process Broca serve loop on Linux, for a chat with two such modules.
`hide-phones` takes phone numbers out, and `translate` puts one language in place of another. The
modules, the numbers and the texts are invented. The model is scripted.

The chat has three messages of the person, each with its own `client_message_id`:

| `client_message_id` | Stored text | `changed_by` |
| --- | --- | --- |
| `app-one` | `Please call [phone].` | `["hide-phones"]` |
| `app-two` | `Say guten Morgen to [phone].` | `["hide-phones", "translate"]` |
| `app-none` | `Thank you.` | absent: nobody changed it |

| File | What it is |
| --- | --- |
| `session.send.*.request.json` | What the app sent. The first one carries the plan with the person's grants (`user_grants`). |
| `session.read.*` | Every message, with display facts. `changed_by` needs no request flag; `client_message_id` needs `include_display_facts`. |
| `session.history.raw.*`, `session.history.display.*` | The same messages in both forms. The raw form has no `client_message_id`. |
| `session.head.*` | The chat's head after the last reply. |
| `session.subscribe.request.json`, `session.subscribe.frames.jsonl` | One frame body per line, opened live before the first message. `message_started` and `message_finished` of a changed message have `changed_by`. |
| `SHA256SUMS` | Covers every file in this set except itself. |

The text from before a change is only in the requests. No reply, event or file of Broca has it.

Session ids, message ids, cursors and times change with each recording. Re-record on Linux from the
repository root:

```sh
CARGO_INCREMENTAL=0 BROCA_RECORD_CHANGED_BY=1 cargo nextest run --locked \
  -p broca-module-serve --test session_change -E 'test(=changed_by_samples::changed_by_samples)'
```
