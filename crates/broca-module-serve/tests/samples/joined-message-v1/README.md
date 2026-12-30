# A message that joins a running turn

In this invented chat, a person asks the assistant to run a command to count some boxes.
While the fake command is running, the person adds, “Just give me the count, please.” The
second send uses `delivery: "steer"`, which lets it join the current turn instead of starting
another. The command returns `12`. The assistant starts its reply, “The count is 12.”

The listeners that were already connected hear the command finish, then see the second
message start and finish, then get the first display frame of the reply to it. While the reply
is still arriving, a read already returns the second message at the same place in the chat it
will occupy after the turn ends.

`session.send_status` looks up the second send by `send_id`; `client_message_id` is the chat
client's identifier on the send itself. The status is `active` for the same turn both times.
While the message is waiting, there is no `delivered` field. Once the next model step has
started, `delivered.as` is `step` and `delivered.ref` names the second message in the read page.

A listener joining during the reply receives the boundary frames for the messages that joined
the running step. The read page may already contain the second message, so the listener can
recognize it by its `mid` (message ID). The subscription sends that boundary pair once, before
the snapshot of the reply's words, without adding another message to the saved chat.

| Files | What they contain |
| --- | --- |
| `session.send.{open,steer}.{request,reply}.json` | The two messages and their acknowledgements. |
| `session.send_status.{waiting,step-started}.{request,reply}.json` | The second send's status while the command is held and while the next reply is held. |
| `ordered.session.subscribe.{request.json,frames.jsonl}` | A listener that joins before the turn and asks for block announcements (`block_order`). |
| `plain.session.subscribe.{request.json,frames.jsonl}` | A listener that joins before the turn without asking for block announcements. |
| `late.session.subscribe.{request.json,frames.jsonl}` | A listener that joins after “The count” has appeared. It receives the open step's control frames, the visible reply so far as a snapshot, and then the rest live. |
| `session.read.{reply-held,turn-ended,after-restart}.{request,reply}.json` | The saved messages with display information while the reply is held, after the turn ends, and after reopening the saved chat. |
| `session.history.{turn-ended,after-restart}.{request,reply}.json` | The chat in the display history format at the last two points. |
| `session.head.{turn-ended,after-restart}.{request,reply}.json` | Where the chat ends and the last turn's status at the same two points, without message bodies. |
| `SHA256SUMS` | Checksums for the captured JSON and JSON Lines files. |

Each line of `.frames.jsonl` is one frame body in the order that listener got it. Recordings
stop at `run_finished`, not at a disconnect. The exact cuts between pieces of text can vary.
Generated IDs and clock readings are fixed for the examples. Cursor digests are placeholders,
not tokens that a listener can use to resume a subscription.

To record again from the repository root on Linux:

```sh
CARGO_INCREMENTAL=0 BROCA_RECORD_JOINED_MESSAGE=1 \
  cargo nextest run --locked -p broca-module-serve --features test-clock \
  --test stopped_reply -E 'test(=joined_message_samples::joined_message_samples)'
```

Without `BROCA_RECORD_JOINED_MESSAGE`, the test compares requests and replies byte for byte.
For subscriptions it compares the control frames in order without envelope sequence numbers,
and the display parts in order with each part's text joined together. It also checks the
order between the joined message's control frames and the reply's display frames directly.
