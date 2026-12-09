# Mid-run rich UI stamps: durable control event

These are raw `session.subscribe`, `session.read`, `session.history`, and `session.head`
frames from the in-process Broca serve loop on Linux. The first step displays under the
original plan's stamp. The second uses the applied plan's stamp; each stored assistant
message keeps the stamp of the step that wrote it.

Unlike v1, `rich_ui_changed` is an event-only **control** frame: it has the
mid-run `RefreshApplied` record's cursor and no `unit`. The durable `step_started`
control comes first in cursor order. The apply control comes before the second
step's display frames and is served again when resuming from the earlier cursor.

Re-record on Linux from the repository root:

```sh
cargo nextest run --locked -p broca-module-serve --features test-clock \
  --test session_change --run-ignored only -E 'test(=mid_run_samples::record_mid_run_rich_ui)'
```

`SHA256SUMS` covers every file in this set except itself. The v1 samples are kept unchanged.
