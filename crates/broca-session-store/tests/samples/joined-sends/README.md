# A sealed archive whose messages hold several sends each

Written by `cargo run -p broca-session-store --example sealed-archive -- write <folder> joined-sends`,
and never written again: a later build has to read what this one wrote. `manifest.json` says what a
reader must find (its form is in `examples/sealed-archive/sample/manifest.rs`). Everything in it is
made up.

The rows' `imported_display.joined_sends` says which bytes of the messages' texts are whose words:

| Message | Block | Bytes | Words | Sender |
|---|---|---|---|---|
| 901 | 0 | 0 to 16 | `Größer, bitte.` | `sample-sender` |
| 901 | 0 | 18 to 31 | `And the lamp?` | `sample-sender` |
| 901 | 0 | 33 to 43 | `It's late.` | `another-sender`, a notice in an agent's name |
| 903 | 1, inside a host's frame | 3 to 12 | `Is it on?` | `sample-sender` |
| 903 | 2 | 0 to 11 | `Never mind.` | `sample-sender` |

The reply 902 also has `live_id`, the id under which it was streamed before it was stored.

The archive names `sealed-import/v2`, so a build that knows only `sealed-import/v1` refuses it.
