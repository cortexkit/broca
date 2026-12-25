# A chat moves to another computer with its older messages

A chat that has changed its harness has its older messages in parts: sessions that it left, in the
store of the module that wrote them. These are raw request and reply bodies of the `agent-data`
service, from the in-process Broca serve loop on Linux, for one whole move of such a chat. The
project registry is the caller. The chat, its messages and the session door are invented.

The chat needs three parts. Two are Model Runner's (`broca-sealed-part`), and one is another
module's (`thalamus-sealed-part`), whose locator here is only a stand-in. The mover asks this module
for the session and its two parts in one request.

| File | Asked | What it shows |
| --- | --- | --- |
| `01-describe` | either computer | The kinds, `formats.writes` for both of them, and the feature `prepare_others`. |
| `02-prepare-refused-without-others` | source | A mover that doesn't send `others` is refused, though the two parts are in `refs`. |
| `03-prepare-refused-a-part-missing` | source | `others` is there and doesn't name the third part. The same refusal. |
| `04-prepare` | source | `others` names it. The items come in the order of `refs`. A part's `sessionRef` is that of its own stream, not of the session it was. |
| `05-export` | source | |
| `06-import`, `07-activate` | receiver | After the registry sealed the cut. |
| `08-release` | source | It hides the session there. Of the two parts it only ends the hold. |

Each has a `.request.json` and a `.reply.json`. A refusal changes nothing and binds nothing: the next
`prepare` has the same `cutId`. `SHA256SUMS` covers every file but itself and this one.

Digests and ends change with each recording. Re-record on Linux from the repository root:

```sh
CARGO_INCREMENTAL=0 BROCA_RECORD_MOVE_WITH_PARTS=1 cargo nextest run --locked \
  -p broca-module-serve --test agent_data -E 'test(a_move_with_parts_is_recorded_for_the_movers_author)'
```
