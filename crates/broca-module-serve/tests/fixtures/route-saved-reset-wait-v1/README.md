# Waiting for a saved reset, version 1

Raw request and reply bodies from the real routing/v1 frame handler, recorded
with a synthetic catalog, account and reading, a fixed clock and deterministic
decision ids. No live credentials are used.

Every account that the request may use is at a limit which its provider
confirmed, the provider's saved resets are used when work would stop, and
routing has just asked Usage Limits for one. The caller is told to come back in
five seconds.

| Pair | Result |
| --- | --- |
| `select` | A selection (`route.select`) found no model, and only confirmed limits stand in the way. The refusal has the form of a full place, like `account-for`. The caller selects again at `reset_at_ms`. |
| `account-for` | A turn or a run starts. The refusal has the form of a full place, `no_route` with `concurrency_full`, and `waiting_for: "saved_reset"`. The same question may be repeated with the same `admission_id`. |
| `account-continue` | A run's own account has just reported its limit (`route.account_for` with `mode: "continue"`). The answer is a `hold` with `detail.waiting_for`. The runner asks again at `until_ms` with a new `selection_id`. |

`waiting_for` only informs. A reader that doesn't know it waits all the same.
The wait ends 60 seconds after routing asked: then the caller gets an account,
or the ordinary refusal with its long time.

From the worktree root, verify the recordings against a fresh handler capture:

```sh
cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(/saved_reset_tests::samples_tests::/)'
```

Set `UPDATE_SAVED_RESET_WAIT_V1_SAMPLES=1` on that command to write the raw
bodies and `SHA256SUMS`. Verify the manifest independently with:

```sh
(cd test-vectors/route-saved-reset-wait-v1 && shasum -a 256 -c SHA256SUMS)
```
