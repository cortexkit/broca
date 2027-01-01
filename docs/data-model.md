# broca's on-disk data model

This page describes what broca writes to disk, for modules that read broca's state directly
rather than through its RPC surface. Everything here was read from source. Where this page and
the code disagree, the code is right, and this page is the bug.

Section 6 says which items are stable contracts and which are internal. Section 7 lists the
rules every external reader must follow. Read both before building on anything else here.

---

## 1. The state root

All state lives under one directory, the **state root**:

- `$BROCA_STATE_ROOT` when that variable is set and non-empty, used exactly as given;
- otherwise `<data home>/cortexkit/broca`, where the data home is the first non-empty value:
  `XDG_DATA_HOME`, then (on Windows) `LOCALAPPDATA` or `USERPROFILE\AppData\Local`, then
  `HOME/.local/share`;
- if no data home is set or the selected data home is relative, broca refuses to start.

Older builds defaulted to `broca-state` beside the subc connection file. When only that
directory holds state and `BROCA_STATE_ROOT` is unset, broca refuses to start and names both
paths rather than begin an empty history (`crates/broca-module-serve/src/state_root.rs`).

```text
<state root>/
  session-store/            sessions, one folder set per storage class      (section 2)
  session-store-durable/    sessions selected for backup at creation
  session-store-ephemeral/  sessions with a retention policy, never backed up
  session-store-moves/      sessions part-way through a move: journals, staged copies, fences,
                            holds on parts of chats, and the marks of sessions whose chat went on
                            in another one
  part-names/               which sessions need another session's messages; rebuilt from their heads
  run-index.db              SQLite: session-ref index, scope reservations,   (section 3)
                            bus outboxes, usage export facts
  system-one.db             SQLite: System One decision batches and their facts
  grants.db                 SQLite: consent grants and held tool calls
  late-results.db           SQLite: late-result intake registrations
  *.copy-number             the newest number of run-index.db or late-results.db, which tells an
                            older copy that was put back; never copied or put back with it
  *.db.damaged-<time>       a kept run-index.db, grants.db or late-results.db (below)
  check-databases           asks the next start to check for damage after a failed start
  media-uploads/            uploads, kept for an hour; `sent/` names those an accepted send took
  agent-data/               state of Fonso moves to other computers (cuts and their fences)
    cuts/                   finished move records stay at least 30 days after their last write, and while related data or fences remain
  leases/                   per-session writer leases
  catalog/fusiform-lkg.json last-known-good model catalog
  import-sources/           where session.import reads other harnesses' logs by default
  request-dumps/            request bodies written by the operator's request dump
  logs/                     daily log files
  state-format              format marker, when present; naming the removed broca-state/2 refuses startup
  feature-floor             storage features this root needs; placement checks it
  format-floor.json         the same as one number, for `ck upgrade --undo`       (below)
  restore-sends.json        the newest store exchange's time, ID and send checkpoint, when present
  restore-sends/            lists of send fingerprints from displaced stores
  restore-kept/<exchange>/  chats kept after an Undo: original/, displaced/ and record.json
  broca.lock                held by the one ck-broca serving this root   (below)
```

A root that served a build before 0.4.112 may still hold folders named `wal*`, `media`,
`media-durable`, `media-ephemeral` or `conversion-*`, a `conversion-ledger.db`, a `caps.db` and a
`wal-feature-floor`. Current broca does not support roots from those releases and does not read
those files. For an old root, use a release that still shipped the migration tool before starting
current broca.

`format-floor.json` holds `{"floors":{"sessions":N}}`. N is the lowest session format number a
program must read to use this root safely. `ck upgrade --undo` reads it and refuses to put back a
release whose `release-manifest.json` declares a lower `sessions` number. Each name in
`feature-floor` has a number, its place in `FORMAT_FEATURES` in
`crates/broca-records/src/floor.rs`, and N is the highest of them. Broca raises both files
together, before the first write that needs a new name, and never lowers N. A root that has only
`feature-floor` gets the file when Broca starts. A state root in which a queued send first waited
for a restarting credential vault gets `record-fields/v21` in `feature-floor` and its `sessions`
number (26) in `format-floor.json` before the first `SendWaiting` record is written, and before a
checkpoint keeps the wait's start time even if an older head didn't name it. Placement then refuses
builds that don't know `record-fields/v21`, and `ck upgrade --undo` refuses releases whose
`release-manifest.json` declares a `sessions` format below 26. Release 0.4.285 already declares 26
and reads the format, so rollback to it stays allowed. The SQLite databases have no floor here, because
`ck` copies them before an upgrade that changes their schema number.

If Undo would replace the active chats, the stopped command stages the return and answers
`undone` with `pending_start: true`. The active chats remain in place until the next registered
start saves their accepted sends and finishes the exchange. If no active chats have to leave,
Undo can finish while stopped and omits `pending_start`.

A store replacement (Place or Undo) raises `restore-sends/v1` before committing the exchange.
It is a root-wide requirement, even if the installed store is empty. The pointer in
`restore-sends.json` dates the exchange with `exchanged_at_ms`. Under the state lock, before opening
chat state, startup reads only the checkpoint named by that pointer, in `restore-sends/<exchange>.bin`,
and verifies it. If the pointer is absent, startup reads no checkpoint. If the pointer or named
checkpoint cannot be read or verified, health and Doctor report that chat storage is blocked; startup
does not fall back to an older checkpoint. The checkpoint preserves accepted sends so retries do not
run them twice.

After 30 days, an hourly full retention pass replaces the pointer with a short form and removes the
list. The short form retains the exchange ID so a fresh chat created at a reused address does not
share the old chat's history identity, but no longer answers for any sends. That pass also reclaims
the chats kept after Undo from `restore-kept/<exchange>/`, after 30 days from the exchange date saved
in its own `record.json`. Retention never does this at startup or when it does not trust the clock. Doctor
reports the kept folders, their size and, when known, their keep-until date. The pointer, lists and
kept folders belong only to this computer and are never backed up.

One folder lies outside the state root: `<data home>/cortexkit/tool-outputs/broca/` holds the whole
text of tool results that were cut for the model, one folder for each session, for at most seven
days and never encrypted (llm-runner 11.3.1). The tools that open the files look there, so
`BROCA_STATE_ROOT` doesn't move it. Backups leave it out, and nothing is lost when it is deleted.

Only one `ck-broca` process may serve a state root. At boot, before it touches anything else
in the root, it takes an exclusive OS advisory lock on `broca.lock` (`flock` on Unix,
`LockFileEx` on Windows) and holds it until it exits; the kernel releases it however the
process dies. A second process finding the lock held logs one ERROR naming the root and exits
non-zero at once, without writing to the root. The file holds no data and never marks a root
as holding state. `broca-session` does not take it
(`crates/broca-module-serve/src/state_root_lock.rs`).

When Model Runner finds damage in `run-index.db`, `grants.db` or `late-results.db` at startup,
it sets aside the database and SQLite's files beside it under `<name>.damaged-<UTC time>` and
starts with a new database. Spending limits may not count usage that Spending Tracker had not
read. Model Runner asks again for saved model-tool permissions. It rebuilds the late-result
database from session records, but some results and cancellations for finished runs that started
more than seven days ago may be lost. Health reports a replacement until the first startup more
than 24 hours after the time in the file name. `ck doctor` reports the file for as long as it
exists, including `system-one.db.damaged-*` files that earlier versions kept.

Model Runner leaves a damaged `system-one.db` in place with its side files. Decision requests
that need this database return permanent `store_damaged` errors. Other requests still work.
Repair `system-one.db` or move it with any `system-one.db-wal`, `system-one.db-shm` and
`system-one.db-journal` files, then restart Model Runner.

An interrupted write is not damage. Model Runner lets SQLite undo the write before it decides
whether the database is damaged. It keeps the files that remain after SQLite recovers them.

Retention publishes an expiry marker at
`session-store-ephemeral/expired/<addr>/<session_id>` before deleting a session's head, logs
and objects, under the same session lease. A send that reuses the address while the marker
remains starts above the part, notice and history counters saved in the marker. The address is
kept for at least 30 days after the deletion, whether the session's time ran out or its owner
released it; until then `session.head` and `session.read` refuse `expired` or `unknown_session`.
The days are counted from the end of the deletion to a time that a pass read at least a day ago,
so a clock that jumps ahead for a few hours doesn't shorten them. Once
forgotten, `session.head` reports no head and `session.read` returns the empty transcript of an
unwritten session. A fresh session starts its counters over with
a new `g<16 hex digits>` message ID prefix from its first message.
An already-bound route can create that new session at its old address only if the name is
still reserved there or has no reservation. If a later bind reserved a different address,
the creating send refuses `session_address_ambiguous` without writing and must bind again.

Forgetting waits until no session files, sealed part, unsettled call or pending event still
needs the address. A move or archive marker also holds the name, so it can't be reused here while
the chat is held elsewhere. Forgetting deletes the address's session references, reservation and
census rows from `run-index.db`, then unlinks the marker, still under the lease. A crash before
the unlink leaves the evidence needed to retry. Usage facts and event rows have their own
lifetimes and aren't removed; SQLite reuses freed pages without compacting the database. The
periodic full sweep starts a separate pass over at most 2,000 marker addresses. It pauses for
100 ms between addresses while runs or batches are in flight, with no session or index locks
held during the pause. Stopping cancels the pause and prevents the next address. Index rows
without markers aren't evidence of a deletion and stay, including any brought back by an older
copy of the database. A marker with an unreadable sequence or time also stays.

Before removing markers, retention durably raises `session-store-ephemeral/forgotten` once
for the batch. This file holds a single counter and no names. A fresh keyed send uses the
higher of that counter and the address's remaining marker sequences, so reusing a send key
doesn't reuse a billed run ID. A new marker uses one more than that same maximum. Empty send
keys keep the address's own marker sequence, or use the ID minted for the session's head once
the counter exists and the address has no marker. Without a counter file, all keys use the
bind triple and send key, plus the address's marker sequence if there is one.
An unreadable counter refuses a session open or a forget rather than risking ID reuse.

`session-store-ephemeral/retention-deadlines.json` keeps the deadline retention found for each
session, with the position it read the session at, so the
first pass after a restart reads only the sessions written to since. It holds addresses,
positions and times, never content, and it is a cache: a missing or unreadable file means
every session is read again. `session-store-ephemeral/retention-clock.json` keeps the time of
the last pass. A pass whose clock is more than 30 days past it deletes nothing, until the clock
is right again or has run on for a day. All three are internal storage, not an external-reader
contract.

broca creates its folders and files owner-only (`0700` directories, `0600` files), and restricts
`run-index.db` and its `-wal`/`-shm` sidecars to `0600` when it opens them. A reader must run as
the same user.

On Windows an access list for the user's account and SYSTEM stands in for those modes. The state
root must therefore be on a drive that keeps access lists: on another one, such as an exFAT drive,
broca refuses to start and says that the data folder must be on a drive formatted with NTFS, and
`ck doctor` says so, too. The state root can be moved to another NTFS drive with a junction or a
symbolic link in its place, as with a symlink on macOS and Linux. Broca then works in the folder the
link leads to, whose access list counts (`crates/broca-module-serve/src/state_root.rs`).

---

## 2. Sessions

A session is identified by its **bind triple** `(project_root, harness, session)`. Its folders
are named by `addr`: **FNV-1a 64-bit** over the UTF-8 bytes of

```text
project_root + "\x1f" + harness + "\x1f" + session
```

(the separator is U+001F, UNIT SEPARATOR, one byte), with offset basis `0xcbf29ce484222325`
and prime `0x100000001b3`, rendered as **16 lowercase hex digits, zero-padded**. Pinned
example: `("/tmp/p", "runner", "s1")` → `31a7840439280f40`.

```python
def addr(project_root, harness, session):
    h = 0xcbf29ce484222325
    for b in f"{project_root}\x1f{harness}\x1f{session}".encode():
        h = ((h ^ b) * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
    return f"{h:016x}"
```

`project_root` is rendered as broca renders a path for display. A field containing U+001F is
rejected at bind, so the encoding is unambiguous. Changing any component of the triple
addresses a different session.

In each `session-store*` root, a session has a head (`heads/<addr>/head`, with every earlier
version kept as `heads/<addr>/v/<version>` for a restore from a backup), append-only logs under
`logs/<addr>/`, and immutable parts under `objects/`. A session's storage class is chosen when
it is created. [The session store](session-store.md) describes the layout, the records and how
a run is written and resumed.

**Session contents are not an external-reader contract.** An encrypted session's records are
sealed with its own key, so only broca can read them. Read a session through broca's RPC
surface instead: `session.read` for the transcript, `session.entries` for entries by id,
`session.head` and `run.status` for state.

---

## 3. SQLite stores

broca writes the SQLite database `run-index.db` described in this section. It uses
`journal_mode=WAL`, so recent commits sit in the `-wal` sidecar until SQLite checkpoints them
(see section 7). broca caps that sidecar at 64 MiB after a checkpoint resets it.

`run-index.db` is written by one connection per daemon. Its schema is created when the daemon
opens it (`CREATE TABLE IF NOT EXISTS`).

| Tables | What they hold |
|---|---|
| `agent_data_session_ref`, `agent_data_session_ref_v2`, `agent_data_session_ref_v2_rule`, `agent_data_census*` | The session-ref index maps each agent-data ref to a stored session, so moving a Fonso does not require reading every head. The census fills the index from the session store. No session content. |
| `session_scope_reservation` | One row per address a scoped bind reserved, with its owner and scope ref. |
| `bus_event_outbox`, `send_state_outbox` | Bus publications waiting to be sent, recorded once the records they describe are durable. |
| `route_fact_outbox` | The `run_finished` report each run routing admitted owes routing, stored with the run's end. Settled when the run's own report reaches routing; otherwise published as a `route_fact.v1` event after two minutes. |
| `export_facts`, `export_meta`, `export_imported_runs` | The usage export (below). |
| `stop_all_reply` | One row per `session.stop_all` request that was admitted: the session's address, the `request_id`, the session's latest turn when it came (`turn`), its answer as JSON (`reply`, empty until there is one) and when it came. A repeat gets the stored answer; without one it goes on only while that turn is still the latest. Deleted after 30 days, or with the session. |

None of these holds a session's records. Where a table is derived from them, the records win.

### 3.1 `export_facts`

Usage facts for metering.

| Column | Type | Notes |
|---|---|---|
| `export_seq` | INTEGER PRIMARY KEY AUTOINCREMENT | Insertion order. Increasing but **not dense**: after an older copy of the database was put back, it goes on from the time in Unix milliseconds, behind the facts the copy lacks. |
| `fact_id` | TEXT NOT NULL UNIQUE | The fact's identity (below). Independent of usage and time. |
| `run_id` | TEXT NOT NULL | Indexed (`export_facts_run_id`). Empty for a flow's System One fact. |
| `segment_json` | TEXT NOT NULL | The fact. |

`segment_json` holds one of three kinds of fact. A reader dispatches on its `kind` member:

**Segment facts** (no `kind`): one billing-homogeneous slice of a finished run. Fields:
`run_id`, `session` (identity object), `segment_ordinal`, `fact_id`, `provider`, `model`,
`auth_selection` (credential id or null), `account_ref`, `resolved_credential_id`,
`vault_request`, `work_class` (these four absent when unset), `charge_basis` (`metered_api`,
`subscription_included`, `unknown`), `charge_basis_mapping_version`, `charge_basis_overrides`
(`"none"` or a 64-hex digest), `usage_policy_version` (absent unless the run used the
separate-reasoning normalizer), `usage` (section 3.3), `usage_by_service_tier` (absent when no
step reported a tier; buckets need not sum to `usage`), `retries_used`, `pricing_at_ms`,
`pricing_at_precision`, `occurred_at_ms`, `occurred_at_precision`, `terminal_reason` (final
slice only), optional `agent_id` and `agent_run_id` for a daemon-stamped agent run, optional
`flow_id` for a daemon-stamped flow, optional `admission_id` (below), optional `warm_outcome` on a
keep-warm fact, and
`usage_in_attempts` (below). `fact_id` is SHA-256 (hex) over the length-prefixed source instance
id, session triple (project root, harness, session name), run id and segment ordinal.

New ChatGPT sign-in attempts do not count their `service_tier` echo as a report. Their token
usage is included in `usage`, not in a tier bucket, and their attempt usage rows omit
`served_service_tier`. Facts already written keep their existing bytes and `fact_id`s.

A slice ends where the run's frozen config or credential is frozen again, and where a model
call is answered by another model than the slice's: a step routed to the refusal-fallback
model or served by an Anthropic server-side fallback. The next slice's `model` is the model
that answered. For a session whose frozen storage root is exactly `broca-unscoped-v1`, the
`session` object omits `project_root`: the namespace is not a project. Fact ids still hash the
full storage triple.

**The id of the spending hold.** The spending service matches a run's cost to the hold placed for
it. The hold carries the id that routing admitted the run under. That is the run id, except for a
run that asked routing a second time before it started. In that case the run's segments and
attempts carry the second id as `admission_id`. It doesn't change when the run moves to another
account. A cache refresh checked separately has its own `admission_id` (`warm-` and 32 hexadecimal
digits), even if no hold was needed. Refreshes recorded before 0.4.290 follow the run's rule.
`admission_id` isn't part of `fact_id`.

A `system_one` fact names the caller's run, if any, not the batch's spending request. The reader
accepts an optional `admission_id` for that request. The writer still omits it.

**Attempt facts** (`kind: "model_attempt"`): one per provider attempt of a run, failed and
cut-off attempts included. Fields: `fact_id`, `run_id`, optional `agent_id` and `agent_run_id`,
optional `flow_id` for a daemon-stamped flow, optional `admission_id`, `session`, `step_id`,
`attempt`, optional
`attempt_id`, optional `reply_mid`, `outcome`, optional `http_status`,
`provider`, `model`, optional `usage_by_model` (each entry: `provider`, `model`, `usage`,
optional `served_service_tier`, and the `segment_fact_id` of the segment that also counts it),
`reasoning_included_in_output`, optional `usage_policy_version`, `requested_service_tier`,
optional `served_speed`, `content_received`, `response_bytes`, optional `auth_selection`,
`resolved_credential_id`, `account_ref`, `served_account_ref`, `charge_basis`,
`charge_basis_mapping_version`, `charge_basis_overrides`, optional `sent_at_ms`,
`recorded_at_ms`, and optional `input_transformations`. `fact_id` is SHA-256 (hex) over the
length-prefixed source instance id, triple, run id and the literal `model_attempt`, then the
attempt record's sequence number as a little-endian `u64`.

`reply_mid` is the exact stored assistant entry id from `session.read`, usable with
`session.history {from_mid}`. It names only the attempt that served the stored reply, and only
after the entry is durable. Retries of one step have separate facts. An attempt that stored no
reply omits the member, never `null`. Existing facts are not backfilled.

A run exported with attempt facts marks its segments `usage_in_attempts: true`. A reader prices
the attempts and records such a segment without pricing it, so no usage is counted twice. A run
without attempt facts has no marker, and its segments price as before. Don't infer the rule
from finding attempts: a reader may meet them before or after their segment.

**System One facts** (`kind: "system_one"`): one per decision item, with no session. Fields:
`fact_id`, `batch_id`, `item_index`, `provider`, `model`, optional `auth_selection` and
`account_ref`, optional `agent_id` for a daemon-stamped agent run, exactly one of `run_id` or
`flow_id`, `charge_basis`,
`charge_basis_mapping_version`, `charge_basis_overrides`, `usage` (only reported `input_tokens`
and `output_tokens`), and `occurred_at_ms`. Their ids use domain-separated, length-prefixed
SHA-256 over `system_one/v1`, source instance id, role, batch id, first-admission time and item
index. `system-one.db` commits the exact fact bytes to an outbox in the same transaction as the
paid outcome; publishing inserts once into `export_facts`, then acknowledges the outbox.

**Writers.** For a run with attempt evidence that accounts for all its recorded step usage so
far, broca offers each step's attempt facts for export once its `StepEnd` is durable, without
waiting for the export database. A refused attempt, or one a restart stopped mid-answer, can
still be followed by a resend of the same step, so neither publishes its attempts on its own. If the step never records a
`StepEnd`, its attempt facts are written at run end. The attempt's charge basis is the one in
force when its step ended if it was exported then. A reader may see these attempts long before
their segments, which are written at run end.

After the run's end is durable, broca still derives and inserts all the run's segment and attempt
facts in one transaction, including attempts missed by the early export, then records the run
billed in the session. A run stays owed until that billed record lands, so a crash before it bills
the run again at the next open, and the boot sweep opens every session that still owes billing.
An existing `fact_id` is **never overwritten**: inserts are `INSERT OR IGNORE`. An earlier build
that already exports model attempts derives the same ids when it finishes such a run, and writes
its segments marked as counted in the attempts. If a re-derivation differs (for example, because
the charge basis table changed across a restart), broca logs the difference and keeps the first
bytes written.

**Source of truth?** The stored rows are the authoritative record of spend: consumers have read
and cursored past them, and deriving an old fact again today can produce different bytes (a
newer mapping version, added fields) and a different `export_seq`.

### 3.2 `export_meta`

A single row (`id = 1`) naming this export stream.

| Column | Type | Notes |
|---|---|---|
| `id` | INTEGER PRIMARY KEY CHECK (id = 1) | |
| `source_epoch` | INTEGER NOT NULL DEFAULT 1 | Written as 1 and never changed. |
| `source_instance_id` | TEXT NOT NULL | Minted once when the database is created (UUID-shaped). Part of every `fact_id`. |
| `high_water` | INTEGER NOT NULL DEFAULT 0 | `MAX(export_seq)` after the latest fact batch. |

Consumers read `export_facts` with SQLite `mode=ro`. Incremental readers retain
`(source_instance_id, source_epoch, export_seq)`. A new `source_instance_id` means a different
export database, and cursors from the old one must be reset. `sqlite_sequence` also exists;
SQLite maintains it because of AUTOINCREMENT.

### 3.3 Usage

`Usage` is an object with seven optional `u64` keys:

| Key | Meaning |
|---|---|
| `input_tokens` | Fresh, **non-cached** input tokens. Disjoint from `cached_input_tokens`; do not subtract. |
| `cached_input_tokens` | Cache-read input tokens. |
| `cache_write_tokens` | Cache-creation tokens. |
| `cache_write_5m_tokens` | Provider-reported 5-minute cache writes, a subset of `cache_write_tokens`. |
| `cache_write_1h_tokens` | Provider-reported 1-hour cache writes, a subset of `cache_write_tokens`. |
| `output_tokens` | Output tokens, **including** reasoning. |
| `reasoning_tokens` | A **subset** of `output_tokens`; never add the two. |

**Absent versus zero.** A key is absent when the provider did not report that quantity. A key
with value `0` is a reported zero. `{}` means nothing was reported. When usages are summed (a
segment), a key stays absent only if no step reported it; if some steps reported it, the sum
covers those steps only, a lower bound.

**Cache-write lifetimes.** A fact carries both lifetime fields or neither; when present, their
sum equals `cache_write_tokens`. An absent lifetime is unknown and is never inferred from the
total or the requested cache lifetime, except for Kimi on Moonshot's paid API (`api.moonshot.ai`
and `api.moonshot.cn`). There the lifetime comes from the response headers
`Msh-Usage-Cache-Write-Tokens-5m` and `-1h`. Without those headers it is the lifetime the request
asked for: 1 hour, or the API's default of 5 minutes when it asked for none. Facts from the Kimi
coding plan have neither field, because the plan ignores the requested lifetime. A reply that
reports no written tokens has neither field. A response whose split is incomplete, overflows or
disagrees with its total has neither field.

**Historical boundaries.** Facts with `export_seq ≤ 122061` have all five original keys always
present, with an unreported quantity written as `0`; facts above it omit unreported keys. From
the first release after v0.3.141, OpenAI Responses and ChatGPT/Codex steps carry
`cache_write_tokens`, and their `input_tokens` excludes those written tokens; on earlier facts
the key is absent because broca did not map it, and `input_tokens` still includes them.

---

## 4. Timestamps

Every time value broca stores is **wall-clock Unix milliseconds** from the system clock of the
writing machine. None is monotonic, and none is used for ordering or identity. Order in the
export comes from `export_seq`.

- `occurred_at_ms`: the run's end time. Earlier slices of the same run get the same time.
  Absent on a closed, historical set of facts in the backfill band `export_seq` 1..5473;
  `occurred_at_precision` says `terminal` even then, so test `occurred_at_ms` for presence.
- `pricing_at_ms`: when the slice's config was frozen (the run's start, or the moment it was
  frozen again), falling back to the end time. `pricing_at_precision` is `exact` for the first
  case and `degraded` for the fallback.
- `sent_at_ms` and `recorded_at_ms` on an attempt fact: when the request was sent, and when
  broca recorded the attempt's end.
- None of these is the time the row was inserted. A run billed again after a crash inserts its
  facts late, so `export_seq` order is not time order.

---

## 5. Where a given fact lives

| Question | Read |
|---|---|
| Spend, per run or per period | `export_facts.segment_json` and its attempt facts (a stable contract). |
| Per-attempt outcome, timing, account | Attempt facts. |
| Run state by `run_id` | `run.status` over RPC. |
| When a run ended | The fact's `occurred_at_ms`. |
| Which folders are a session's | FNV-1a of the triple (section 2). |
| The transcript | `session.read` over RPC. |

---

## 6. Stability

**Stable** means external readers may rely on it: changes are additive (new optional fields),
or come with a new version marker. **Internal** means it may change without notice.

| Item | Status | Why |
|---|---|---|
| State-root path and the `run-index.db` path | Stable | The export lane's documented surface names the database path. |
| Session address: FNV-1a of the U+001F-joined triple, 16 hex digits | Stable | It names every existing session's folders; a change would orphan every session. Pinned by a test against an independent implementation. |
| Session store layout and record encoding | Internal | Encrypted sessions can't be read outside broca; read through the RPC surface. |
| `export_facts` table and `segment_json`, all three kinds | Stable | The documented metering contract. Facts are immutable; new fields are optional and change neither existing bytes nor `fact_id`. |
| `export_facts.export_seq` as an increasing cursor | Stable | Consumers cursor on it. It is not dense. |
| `export_meta` | Stable | Readers use `source_instance_id`, `source_epoch` and `high_water` to detect a replaced database and track incremental reads. |
| `Usage` keys and the absent-versus-zero rule | Stable | Shared with the export lane contract. |
| Session-ref index, scope reservations, outboxes | Internal | Operational state. |
| `system-one.db`, `grants.db`, `late-results.db` | Internal | Each is its own authority, read only by broca. |
| `leases/`, `catalog/`, `logs/`, `request-dumps/`, expiry markers, retention deadlines | Internal | Process state and diagnostics. |

---

## 7. Rules for external readers

1. **Never write.** Open files read-only, and never delete or rename anything in the state
   root.
2. **Open SQLite read-only with `mode=ro`**, for example `file:/…/run-index.db?mode=ro`, or
   `SQLITE_OPEN_READ_ONLY`. **Never `immutable=1`** on the live database. It tells SQLite to
   ignore the `-wal` sidecar, which silently hides every committed row not yet checkpointed,
   and the data just looks old. (`immutable=1` is only correct on a static copy that was
   checkpointed before it was copied.) The `-wal` and `-shm` sidecars persist across broca
   restarts, so a read-only connection can open while broca is down.
3. **Keep read transactions short.** A long-open read transaction stops SQLite from
   checkpointing, and the `-wal` sidecar grows while it is open.
4. **Read spend from `export_facts`.** It already applies slicing, charge basis, credential
   labels and the absent-versus-zero rule. Price attempts and skip segments marked
   `usage_in_attempts`, as section 3.1 says.
5. **Decode usage keys as optional.** Absent is not zero (section 3.3).
6. **Skip what you don't know.** Unknown JSON fields, unknown `kind`s and unknown enum strings
   (`outcome`, `charge_basis`, `vault_request.op`) are expected as broca grows.
7. **Read sessions through broca.** Don't parse the session store's files.
