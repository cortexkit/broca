# Mid-run plan apply declaration

These are raw `session.baseline` reply bodies from the in-process Broca serve loop
on Linux. Both replies answer `session.baseline.request.json` on the same session:

- `session.baseline.before.reply.json`: the session was admitted without
  `mid_run_apply` and reopened by a runner that can declare it. It has not
  started another run, so `session_capabilities.mid_run_apply` is absent.
- `session.baseline.after.reply.json`: the session's next run has reached its
  first model request. The baseline now declares `session_capabilities.mid_run_apply: true`.
  The plan and its generation have not changed.

Re-record on Linux from the repository root:

```sh
BROCA_RECORD_MID_RUN_DECLARATION=1 cargo nextest run --locked -p broca-module-serve \
  --features test-clock --test session_change \
  -E 'test(=mid_run_declaration::existing_session_gains_mid_run_apply_at_its_next_request)'
```

`SHA256SUMS` covers every file in this set except itself.
