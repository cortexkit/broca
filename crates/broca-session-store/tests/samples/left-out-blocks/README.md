# A sealed archive whose replies show thinking that was never part of them

Written by `cargo run -p broca-session-store --example sealed-archive -- write <folder> left-out`,
and never written again: a later build has to read what this one wrote. `manifest.json` says what a
reader must find (its form is in `examples/sealed-archive/sample/manifest.rs`). Everything in it is
made up.

The rows' `imported_display.left_out` names the blocks that `session.entries` must not serve, while
`session.read` and `session.history` show them as reasoning:

| Message | Blocks | Left out | Parts of its entry |
|---|---|---|---|
| 901 | text | none | `0` |
| 902 | thinking, text, call, its result, thinking, text | 0 and 4 | `1`, `2`, `5` |
| 903 | thinking, text, thinking | 2 | `0` (`omitted`), `1` |

The archive names `sealed-import/v2`, so a build that knows only `sealed-import/v1` refuses it.
