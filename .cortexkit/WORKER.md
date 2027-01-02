# Working in broca

Standing rules for every worker in this repository. A brief can tighten them but never loosen
them. Start with `CONTRIBUTING.md` and the public contracts under `docs/`.

## Build and test on the build servers

- Run every build, test and lint on the Linux build server with `CARGO_PROFILE_TEST_DEBUG=0` and
  `CARGO_PROFILE_DEV_DEBUG=0`. Set `CARGO_INCREMENTAL=1` when one job builds more than once (a
  change and its contrast, several features): after one changed line in `broca-module` the tests
  rebuild in 41 seconds with it and in 13 minutes without. So put such builds into one job. Never run cargo on this machine:
  one worker's local build takes about 30 GB of its disk. Format only the files you changed, with
  `rustfmt --edition 2021 <files>`.
- Size by what is built, not by how few tests run. `broca-module` and `broca-module-serve` take
  `runon: "linux,8c,16gb"` and up to two hours; on 4 vCPUs their test build alone reaches the hour.
  With 12 GB, which also fits the overflow machines, set `CARGO_BUILD_JOBS=4`: more compilers at once
  wait for memory most of the time. The other crates take
  `"linux,4c,12gb"`. A size that your brief names counts over this. Always state the memory: a job
  that names none gets 2 GiB per vCPU. Put the lint and the tests of one crate into one job.
- `scripts/doctor-manifest.py` looks like a text check, but it builds the workspace with cargo, also
  with `--check`. Don't run it: the head makes that file anew once the work is joined.
- Build time is scarce, and everybody shares it. Start with `cargo check --tests -p <crate>` in the
  same job, so that a compile error ends it in minutes. Don't send a red run again without a change,
  and end a job whose result you no longer need (`ck motor cancel <job> --any`).
- A small request starts sooner: at most 8 vCPUs, 12 GB, a timeout of one hour and no `net` also fit
  the overflow machines. The crates in `Cargo.lock` are there without `net`. Don't cancel a
  waiting job to send it again: it loses its place in the line. In busy hours a job
  waits for an hour or more; keep it in line, work on what doesn't need it, and don't ask about it.
- Windows-only behaviour runs on `runon: "windows"`. `cfg(windows)` code is checked on Linux with
  clippy and `--target x86_64-pc-windows-gnu`.
- Windows deletes, renames and replaces no file that is still open, and copies none that is
  locked. A test that does this with a rig's folder first drops everything that holds the store
  (the rig, `failure_diagnostics`), clears with `broca_test_support::remove_rig_dir`, and leaves
  out locked files when it copies (error 33). Then run it once with `runon: "windows,12gb"`.
- A remote job sees your checkout as it is, but no ignored file and nothing under `.cortexkit/`. It
  can't change files git tracks, so edit those here, and name any file a job regenerates in
  `return_paths`. A returned file overwrites what you changed here meanwhile.
- The tests that need the real daemon run on Linux too: see Integration prerequisites. Never run
  the native release suites (`.cortexkit/scripts/native-release-suites.sh`) yourself. The head that
  merges your work runs them once per merged batch. List the native tests your change needs.

## Test only what you changed

The integrating agent runs every full suite once over each batch of merged deliveries. Your
testing proves your change, in minutes, not hours:

- Run only the tests for the code and behaviour you changed, with
  `cargo nextest run --locked --no-tests=fail -p <crate> -E '<filterset>'` plus the features and
  `BROCA_REQUIRE_*` variables the test needs. A bug fix adds a test and shows it failing once
  without the fix.
- Never run a whole crate's tests, an integration suite, `scripts/gate.sh`,
  `scripts/linux-preflight.sh` or `scripts/prepush.sh`.
- A failure that looks unrelated: rerun that one test by name on your base commit, never a suite.
- A filtered run longer than about 15 minutes means the filter is too broad. Narrow it.
- Run Clippy twice before your last commit. First run
  `cargo clippy --locked --all-targets -p <crate> -- -D warnings` without test features.
  This catches helpers that need the same feature guard as their tests. Then run it with
  your tests’ features before `--`. Use the selected package’s `Cargo.toml`: for example,
  `-p broca-module --features test-clock` or `-p broca-session-store --features fs-override`.
  Only name both `broca-module/test-clock` and `broca-module-serve/test-clock` when both
  packages are selected. Do not add a package just to make a feature flag work.
- Put a limit on every run whose code you broke on purpose (`timeout 300`): a break can make a
  request try again for ever.
- Keep the normal build directory. Never set a separate `CARGO_TARGET_DIR` for a run.
- Update any pin, golden, manifest count or lockfile check your change covers.
- A log line's message is one fixed sentence, written as a literal in the `tracing` macro: no
  `{…}` in it and no variable for it. What changes goes into fields. GitHub refuses anything else.

Commit with a plain `git commit` on your own branch, after formatting the files you changed,
`bash scripts/check-file-sizes.sh` and the filtered tests above. Don't run
`scripts/linux-quickcheck-attest.sh` or `scripts/gated-commit.sh`: the head runs the complete check
once, on the tree your work is merged into, and nothing reaches master without it.

A brief or a slice's acceptance text may still name one of these gates, `cargo fmt --all`, a planted
break, or an older version of a contract crate than your base has. Leave them out without asking:
this guide and your base win.

Report each command, its pass and fail counts, and every failing test name.

## Pre-approved, so don't ask

- Updating a test your intended change breaks, keeping what the test checks.
- Regenerating a golden or fixture when the new output differs only by the cause you state.
- Mechanical compile fixes outside your fence: a new field initialised to `None` in another
  test's literal, a new trait method forwarded through every wrapper, or a match arm for a new
  record type handled explicitly and covered by a test.
- Adding a new log feature name to every pinned feature list, kept sorted.
- Test-only seams behind the existing features (`test-clock`, `test-attachments`,
  `fs-override`, `writer-id-faults`), never reachable from a shipping build.
- Replacing a sleep or a private deadline with `broca_test_support::wait_until` or
  `wait_until_sync` under the shared hang guard.

## Never

- Change behaviour or bytes on today's (legacy) state roots unless the brief says so.
- Add a WAL record, a record field or a must-understand log feature without asking. New
  features ship reader first, one release ahead of any writer.
- Loosen an assertion, raise a timeout or add a retry to get green. Find the cause.
- Add mutation work: no `mutations.toml` rows, no planted-break proofs.
- Open, copy or write the live stores under `~/.local/share/cortexkit/`. Work on copies you were
  given.
- Force-add ignored `.cortexkit/` files, or put task or slice labels in code comments.

## Ask when

A decision changes behaviour, a wire or log contract, what the model sees, prompt-cache bytes,
or what an older broca can roll back to. Otherwise decide, and record the decision in your
report.

## Integration prerequisites

Some integration tests need built external binaries or a mock provider server. The programs for
Linux come from this repository's own CI (artifact `fixtures-Linux` of a CI run); ask the head to
put them into your checkout, and never commit them. If the checkout has a `.test-rigs/` folder,
these are staged there (`ck-subc`, `fake-aft-stub`, `fake-surface`,
`ck-claustrum`, `ck-auth`, `claustrum-checkout`); point `SUBC_CORE_BIN`, `FAKE_AFT_STUB_BIN`,
`FAKE_SURFACE_BIN`, `CK_CLAUSTRUM_BIN`, `CK_AUTH_BIN` and `CK_CLAUSTRUM_CHECKOUT` at them. Install
the mock provider with `npm ci` when running aimock tests.

Use `BROCA_REQUIRE_SUBC=1`, `BROCA_REQUIRE_VAULT=1` and `BROCA_REQUIRE_AIMOCK=1` in the
corresponding lanes, so a missing prerequisite fails instead of passing as a skip. A test that
skips a required dependency is not evidence for that integration.
