# Moved OpenCode 2 chat: head and read samples

These are exact frame bodies from the serve path, without transport headers, for two
recordings of the same synthetic chat. The fixture imports the OpenCode 2 export with a map
from exported messages to their original IDs and ordinals, producing a sealed move list.
It installs a view, then sends two turns on a compaction-managed head plan with no explicit
`render_tags`. Both recordings were taken after the second turn applied view 2. Run IDs and
incarnations are local to each recording.

- `before/` (0.4.238 display rule): head and read serve `history_version: 1` and the imported
  assistant text is `§44§ Done.`.
- `after/`: head and read serve `history_version: 4503599627370497` (`1 + 2^52`) and the same
  imported message and part key carry `Done.`. The stored history did not change.

Re-record `after/` by setting `BROCA_MOVED_DISPLAY_SAMPLES_DIR` to the desired output directory:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 cargo nextest run --locked -p broca-module-serve --test it -E 'test(=head_import_serve::sealed_move::imported_display::moved_import_display_survives_managed_head_runs)'
```

The recorder writes the samples before asserting the expected display. With the old display
rule the test fails after writing `before/`.
