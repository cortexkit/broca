# Usage-limit replies for readers

Each pair is a `run.status` and `session.head` reply for the same terminal run.
The provider error classifier reads synthetic HTTP refusals in recorded provider
shapes. The in-process runner records each classified error, closes the session
actor, and captures both replies from the real module serve connection.

- `claude-five-hour`: Anthropic's representative claim names `five_hour`.
- `chatgpt-seven-day`: the spent Codex window is 10,080 minutes (`seven_day`).
- `unknown-window`: the Codex body names a reset but no headers identify the
  spent window. Both replies omit `limit_window`; readers can still show the
  time left from `resets_at_ms`.

The runner uses a fixed test clock. The capture preserves wire order and fixes
generated run and log identities, the cursor digest, and head metadata that
uses the wall clock so the samples are repeatable. It leaves the provider's
stated reset time unchanged. All identities are synthetic; the cursor is for
display testing, not replay.

To regenerate on Linux, run from the repository root:

```bash
BROCA_UPDATE_GOLDEN=1 nice -n 10 env CARGO_INCREMENTAL=0 \
  cargo nextest run --locked -p broca-module-serve --features test-clock \
  -E 'binary(=limit_window_samples) & test(/^limit_window_/)'
cd crates/broca-module-serve/tests/samples/limit-window-v1
sha256sum *.json > SHA256SUMS
sha256sum -c SHA256SUMS
```
