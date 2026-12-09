# Mid-run Rich UI wire samples

These are raw JSON frame bodies from the runner's in-process serve loop, using a
declared test session and a scripted model. The first assistant step uses the
original stamp (`aaaa…`), then a pending plan refresh applies before step two
and changes it to `bbbb…`. The capability remains off in shipping builds.

- `session.subscribe.frames.jsonl` contains the live frame bodies in arrival
  order, one unchanged body per line. `run_started` retains the original stamp.
  The cursorless `rich_ui_changed` comes before step two's live frames.
- `session.read` opts into Rich UI stamps, and `session.history` uses display
  form. Both preserve the stamp in force when each assistant row was written.
- `session.head` reports the latest step's stamp, not the run-start stamp.

The paired request/reply files store exact body bytes. IDs and timestamps are
observations of this synthetic session, not reusable addresses or golden IDs.
To record a new set on Linux and verify its relationships and checksums:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 cargo nextest run --locked -p broca-module-serve --features test-clock --test session_change --run-ignored only -E 'test(=mid_run_samples::record_mid_run_rich_ui)'
nice -n 10 env CARGO_INCREMENTAL=0 cargo nextest run --locked -p broca-module-serve --features test-clock --test session_change -E 'test(=mid_run_samples::mid_run_rich_ui_samples_pin_raw_frames_and_per_step_stamps)'
```
