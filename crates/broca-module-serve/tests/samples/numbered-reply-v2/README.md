# A reply that copies message numbers

This is one invented chat recorded from the Broca module's request and subscription connection.
The model copies two message numbers into its first reply and writes a section reference. A fake
tool receives the name of the entry, Moonberry. The next reply consists of just a message number.
While that reply is still arriving, the person asks for a short confirmation, so the turn takes
one more step and the model writes `Done.`

The live display removes the copied numbers, each with the space before it. The section reference
stays as the model wrote it, sign included: that is what chats by reply-cleaning rule 6 show, and it
is the difference from `numbered-reply-v1`, where every `§` was taken away. The reply that contained only a number still has a text block, but no text to
show. The original model output is still in the subscription's `assistant_message` control units.
The content is invented, and generated IDs and clock readings are fixed for repeatable examples.
Each cursor marks a position in the chat's stream. Its `digest` normally lets Broca verify that
position when a listener reconnects; the example digests are placeholders, not resume tokens.

| Files | What they contain |
| --- | --- |
| `session.send.open.request.json`, `session.send.open.reply.json` | The request to look up Moonberry and the acknowledgement that starts the turn. |
| `session.send.steer.request.json`, `session.send.steer.reply.json` | The request for a confirmation and its acknowledgement in the same turn. |
| `ordered.session.subscribe.request.json`, `ordered.session.subscribe.frames.jsonl` | A listener that joins before the turn and asks for block announcements. The number-only block has a `block_started` frame but no `text_delta`. |
| `plain.session.subscribe.request.json`, `plain.session.subscribe.frames.jsonl` | A listener that joins before the turn without asking for block announcements. It gets the same visible reply text without the announcements. |
| `late.session.subscribe.request.json`, `late.session.subscribe.frames.jsonl` | A listener that joins partway through the first reply and asks for block announcements. After its initial `display_reset`, the already visible words are sent as a snapshot; the remaining words arrive live. |
| `session.read.{turn-ended,after-restart}.{request,reply}.json` | The messages and extra display information, first after the turn and then after the module reopens the same saved chat. |
| `session.history.{turn-ended,after-restart}.{request,reply}.json` | The same two reads in the history format used to display a chat. |
| `session.head.{turn-ended,after-restart}.{request,reply}.json` | Where the chat ends and the last turn's status, at the same two points, without message bodies. |
| `SHA256SUMS` | Checksums for the captured JSON and JSON Lines files. |

In each `.frames.jsonl` file, one line is one frame body, in the order that listener received it.
How the words are cut into pieces and where display frames stand between the control frames can vary from run to run.
The recordings end at the turn's `run_finished` event, not at a subscription disconnect.

To record again from the repository root on Linux:

```sh
CARGO_INCREMENTAL=0 BROCA_RECORD_NUMBERED_REPLY=1 \
  cargo nextest run --locked -p broca-module-serve --features test-clock \
  --test stopped_reply -E 'test(=numbered_reply_samples::numbered_reply_samples)'
```

Without `BROCA_RECORD_NUMBERED_REPLY`, the test compares requests and replies byte for byte. It
compares the control frames in order without their stream sequence numbers, and each display
part's announcement and joined text in the order the parts first appeared.
