# A chat moves to another computer, and into an archive, with its older messages

A chat that has changed its harness has its older messages in parts: sessions that it left, in the
store of the module that wrote them. These are raw request and reply bodies of the `agent-data`
service, from the in-process Broca serve loop on Linux: one whole move of such a chat, and then its
archive on the computer it moved to. The project registry is the caller. The chat, its messages and
the session door are invented.

The chat needs three parts. Two are Model Runner's (`broca-sealed-part`), and one is another
module's (`thalamus-sealed-part`), whose locator here is only a stand-in. The mover asks this module
for the session and its two parts in one request, with `refs` sorted by `ref_kind` and `ref`, as
Entorhinal sends them. The order means nothing to this module, and replies follow it.

| File | Asked | What it shows |
| --- | --- | --- |
| `01-describe` | either computer | The kinds, `formats.writes` for both of them, and the feature `prepare_others`. |
| `02-prepare-refused-without-others` | source | A mover that doesn't send `others` is refused, though the two parts are in `refs`. |
| `03-prepare-refused-a-part-missing` | source | `others` is there and doesn't name the third part. The same refusal. |
| `04-prepare` | source | `others` names it. Each item's `format` is the text that `describe` gives in `formats.writes` for its kind. A part's `sessionRef` names a stream of its own, not the one of the session that holds it. |
| `05-export` | source | |
| `06-import`, `07-activate` | receiver | After the registry sealed the cut. |
| `08-release` | source | It hides the session there. Of the two parts it only ends the hold. `holder` is the receiver's author, `holderBox` its computer. |
| `09-archive-prepare`, `10-archive-export` | receiver | The same chat, archived there in a cut of its own. Asked and answered as for a move. |
| `11-archive-release` | receiver | `archive` in place of `holder` and `holderBox`. |

Each has a `.request.json` and a `.reply.json`. A refusal changes nothing and binds nothing: the next
`prepare` has the same `cutId`. `SHA256SUMS` covers every file but itself and this one.

Digests and ends change with each recording. Re-record on Linux from the repository root:

```sh
CARGO_INCREMENTAL=0 BROCA_RECORD_MOVE_WITH_PARTS=1 cargo nextest run --locked \
  -p broca-module-serve --test agent_data -E 'test(a_move_with_parts_is_recorded_for_the_movers_author)'
```

## Changes

Recorded anew, still as v1. What differs from the recording without an archive:

- An item's `format` was `broca-store-export/1;features=...`, which isn't what `describe` declares.
  The registry compares the two as text and refused to archive any chat. It is now the same text.
- `refs` are in the registry's order; the session came first before.
- `08-release` names the receiver's computer in `holderBox`.
- The archive, `09` to `11`, is new.
