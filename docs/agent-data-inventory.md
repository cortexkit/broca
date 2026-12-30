# Agent-data reference discovery

Agent-data finds a session by its shared ref through the session-ref index in `run-index.db`,
not a process-wide identity map or a JSON cache. `agent_data_session_ref` maps the older
triple-derived ref (32 lowercase hex characters) to the full bind triple and the session's
address; `agent_data_session_ref_v2` maps the commons llm-runner `session_ref` to the address.
The `agent_data_census*` tables record the census that fills the index from the session store.
The index holds no session content, and the session store remains the authority: a row never
proves that a session is held here.

## Completeness and admission

Session binds also use this inventory to retain an existing pair's original root.
An existing `(harness, session)` pair is positive evidence and resolves in a read
transaction without acquiring SQLite's write lock or waiting for discovery repair.
When a pair has two recorded roots and its chat is stored under exactly one of them, that one is
the answer. The other rows are removed in one transaction, each with a log line, whether a bind or
a move asked. An address that a chat moved away from isn't removed. With two stored chats, or
none, the pair refuses as ambiguous, including during repair. Only an absent pair takes an immediate transaction,
rechecks completeness and the pair's roots, and reserves a candidate if still absent.
Competing first binds share that writer transaction, so they cannot select different
roots. A refused bind or an
interrupted first send can therefore leave an identity-only candidate without a stored session.
Candidates still do not prove that content exists or is locally owned.

With subc-protocol 0.34, wire binds contain only `(harness, session)`. A uniquely
recorded pair keeps its original storage root byte-for-byte, scoped or unscoped,
even if the current stamp names a different workdir. For an absent pair whose
inventory is complete, the first reservation uses the scope's stamped `workdir`,
or `broca-unscoped-v1` when no workdir is stamped. The namespace is a storage key,
not a directory; the session's folders live in the session store under its address. Public v2
refs still omit the root, and old v1 aliases remain accepted. No existing session is
re-keyed by this choice.

Broca declares `bind-no-project/v1`; stray legacy `project_root` and `project_id`
members on inbound binds do not affect addressing or attribution. Only scope
stamps supply project attribution. Outgoing routes never serialize the storage
root or namespace as a bind project: tool/catalog routes select the frozen scope
when present, while unscoped routes (including module-level compaction, hook and
vault routes) have no folder.

An identity reservation alone remains a new session, including after an interrupted
first bind. Subscribe-before-send may create its first lineage, preserving the
subscriber's cursor origin. A session the session store holds is served from its head. One it
does not hold is unknown: reads answer it as unwritten, and only a creating send or an import
starts it. Expired reads keep `expired`; move fences keep `session_moving` and
`session_held_elsewhere`. For a move to another Mac, the refusal's `detail.holder` is the
release's `holderBox` when supplied, never the `holder` pseudonym. A send after completed
expiry can still start a fresh lineage.

The archive form of `agent_data.release` names an archive id instead of another Mac.
An archive tombstone hides the retained copy and refuses both reads and writes with
`session_held_elsewhere`. The message says that the Fonso is archived, and `detail.archive`
names the archive id. A restore uses a new cut id for `diverged`, `import`, and `activate`,
even on the original Mac. A restore from an archive file also names the archive's cut as
`sourceCutId` on `import`, `activate` and `abort` (agent-data 0.4.2). broca accepts it and
needs nothing from it: it finds the session by its ref, checks the bytes against the digest
the door serves with them, and keys the steps by the restore's own cut id. On the Mac that
wrote the archive, `activate` removes the archive tombstone and the session takes reads and
sends again; an `abort` drops only that restore's staging and leaves the archived copy and
its tombstone as the release left them. `sourceCutId` is part of the request a repeat is
compared with, so adding or dropping it on a repeat is refused `id_reused`.

A computer that a session has left, by a move or into an archive, keeps the old copy. When the
session comes back, `diverged` answers `at_cut` for that copy as long as the arriving session holds
every record of it, whatever happened to earlier moves in between. A move that was called off after
its `import` leaves the stream it brought, so the old copy is then behind that stream; that doesn't
count as newer data here.

The copy that a session leaves here, in an archive or on another computer, stays hidden until its
owner sends `session.release`, which the coordinator does when the Fonso is retired. broca then
deletes the copy, and the tombstone stays: every operation goes on refusing
`session_held_elsewhere` with the same detail, also after a restart, and no session can start at
the name. A move or an archive alone never deletes the copy, and neither does time. While a move
is under way, or was cut short and isn't finished, the release refuses `session_moving`.

A tombstone of a move to another computer names that computer by its backup author id, which no
caller is told. The box id for `detail.holder` is in the session's head. So just before the head
is deleted, broca adds the box id to the tombstone as `holderBox`. No other tombstone has that
member, and an older broca ignores it: its refusal then names no computer.

Afterwards the session can still come back. `diverged` answers `at_cut`, as for a session this
computer never held, `import` stages it, and `activate` installs it and removes the tombstone. If
broca stopped in the middle of the deletion, `activate` first removes what was left of the old
copy.

`agent_data.describe` advertises archive support with `archive: true`, and
`agent_data.release` accepts releases to an archive. Releases to another Mac are unchanged.
`describe` also declares `formats`: for each ref kind it holds, `writes` names the newest
record-fields floor this build raises for every session (`broca/record-fields-v8`), and `reads`
lists every record-fields floor it knows (`broca/record-fields-v1` to `broca/record-fields-v22`)
and both versions of an import of another runner's messages (`broca/sealed-import-v1` and
`broca/sealed-import-v2`). The strings are the floor names of `broca_records::floor::KNOWN_FEATURES`
with `/` replaced by `-`. `prepare` gives each item the `format` that `writes` names for its kind,
as the same text: the mover refuses to archive anything else. `writes` doesn't say what a single
chat needs from its reader. A chat names newer formats in its head as soon as it uses them, and
`import` checks those: it refuses a name it doesn't know as `incompatible_version`.

## Parts of a chat

A chat that has changed its harness has its older messages in sessions that it left, and perhaps in
the store of another module. Such a session travels as a part, under a ref of its own: the kind is
`broca-sealed-part`, and the ref is the part's locator. `describe` lists the kind among its
`ref_kinds`, with what it is written as in `formats.writes`.

- **A chat moves with all of its parts or not at all.** `prepare` of the session that runs the chat
  compares the parts in its head with the cut: the request's own `refs`, and `others`, the refs of the
  rest of the cut (`describe` names the feature `prepare_others`). A part of broca's is named by
  `broca-sealed-part`, one in the store of Third-Party Harnesses, the module for chats that run in
  another program, by `thalamus-sealed-part`. If one is missing, or if the mover sends no `others`
  while the chat has parts, it is refused `participant_failed` with the reason
  `sealed_history_not_carried`, before anything is frozen or sent. `busy` doesn't ask about parts,
  since only a cut can say whether it holds them. An archive follows the same rule.
- **`others`** is a part of the request, compared as a set. The cut's file keeps it beside the recorded
  requests, so that an older build can still read those and call the cut off. `export` goes by what
  `prepare` was told.
- **The hold.** `prepare` of a part freezes nothing, because nothing writes a session that was left. It
  takes a hold on the files (`session-store-moves/part-holds/<address>.json`), which ends with
  `release` or `abort`. Until then `sealed_history.release_part` answers `transient`, retention, the
  operator's deletion and an interrupted deletion leave the session alone, and another cut is
  refused `busy` with the reason code `moving`. `release` changes nothing else: the part stays on
  this computer until its owner releases it. What isn't a part of this store, or isn't one any more,
  is refused `unknown_ref`.
- **The stream** is an export as for a session, and its header has one more member, `left`: what
  the mark says that the session was left. A build that doesn't know the member refuses the stream.
  It travels in a session-door stream of its own, `session_ref {runner: "broca", harness:
  "sealed-part", session: <locator>}`, which is what `sessionRef` in the replies names. The
  copy waits in `session-store-moves/part-copies/` until the cut ends, so that a repeated
  `export` sends the same bytes.
- **The stream is filled for one move.** Afterwards both computers ask the door to discard it
  (`session.discard`). The door refuses while a cut still needs it, so broca notes the part in
  `session-store-moves/part-streams-used/` and tries again, also after a restart. Offsets never
  start again. The next `prepare` first discards what is there, if the door allows it, and goes on at
  the stream's end, with the digest state that the door keeps for what was discarded. Every copy
  begins with the format's first line, and `import` reads from the cut's floor and takes the copy
  that ends where the cut ends.
- **`busy`** answers `idle`, or `busy` while an activation of the part is pending or a cut holds it.
  Nothing changes a part.
- **`diverged` and `import`** compare the part with the session at its address here, which may be
  the one the chat ran in before it moved away. Every record held here has to be in the part,
  unchanged, except messages that a later undo took back. Both sides are compared as a compaction
  cut leaves them, so a cut on either computer is no difference, and what the copy here may lose to
  the part that replaces it is the provider's signatures and encrypted data of old reasoning.
  Otherwise `diverged` answers `advanced` with the reason `sealed_part_differs`, and `import`
  refuses `participant_failed` with the same reason. Nothing is staged then.
- **`activate`** first writes the mark of every part in the cut, then the names that say which
  session needs which part, then the files, the parts' before the chats' and each head last. While
  it is pending, the part's locator is fenced like a session's ref: the session can't be opened to
  write, and `sealed_history.release_part` answers `transient`.
- **A part on its way.** The modules put a chat's parts in place in any order. So `activate` notes
  the time for every part that the chat needs (`session-store-moves/parts-awaited/`), before the
  chat's head is in place. For ten minutes from then a read that needs a part which isn't there is
  refused `sealed_part_unreadable` with the reason `io`, and after that with `missing`. The answer
  isn't kept: the part is read as soon as it is there. The time is looked for only once a part is
  missing, so other chats are told `missing` at once.

Before a session's first record is written, its writer records the session's row. If the
index can't take it, the writer creates and syncs the owner-only, content-free
`session-ref-projection.incomplete` marker in the state root, then appends normally; only a
failure to make that marker durable prevents the append. A move's `import` records the row of a
chat the same way once the chat is staged, so that a bind before the activation finds the chat's
own address instead of reserving one with this computer's folder. `activate` records it again
before it publishes the session's verified files, for a part of a chat and for a row the index
couldn't take before. When the move is called off, broca takes the row back, unless a chat is stored
at the address or moved away from it, a scope reserved it, or another import brings the same chat.
Otherwise a chat that begins here under the name later would get the other computer's folder. Only
an identity whose derived
address matches the session's address is recorded. Writing the row first permits extra rows
after a failed or interrupted append or activation; a move resolves the session from the
session store's head, never from the row alone.

A missing ref proves absence only when the census is complete (its done marker, and no
uncovered or unreadable address) and no gap marker exists. Until then it is unknown, answered
with the existing retryable response. SQLite failures likewise never prove absence. Empty ref
sets bypass discovery.

## Census and on-demand repair

The census lists the session folders of every storage class's session store and reads each
folder's head for the bind identity it was created under, recording the rows the index lacks.
It runs on its own SQLite connection, off the serve path, so a move looking up refs meanwhile
reads the index as incomplete instead of waiting on the serving connection. The head is read
without its key, as every key-free reader of heads does to name a session; a move that follows
the index opens the head with its key and refuses one whose authentication fails. For a
damaged head the newest older version of it that can be read (`heads/<address>/v/`) names the
session, since a session keeps its identity from creation on. A head with no readable version,
at an address the index doesn't name yet, is quarantined: it prevents census
completion and never becomes absence. A damaged head at an address the index already names
hides nothing, so it doesn't hold the census up. A folder without a head holds no session and
names none, and neither does an address that has no folder once the folders were listed. When
the folders can't be listed, the pass fails and settles no address.

A quarantined address keeps answers for moves and retirements incomplete. It stops new chats
only while reading it fails (an I/O error), since the chat may be whole. Once damaged heads are
all that is missing, and no gap marker exists, a bind for an unrecorded pair goes on without
them. The recorded reason of a damaged head starts with `damaged_head: `. A reason without it,
as earlier versions wrote every one, counts as a failed read until the next census. Before such
a bind reserves a pair, it reads the damaged heads again, and if one no longer reads as damaged,
it waits for a census as above. It also looks for the pair at the damaged addresses, under every
root known here (the bind's own folder, the stamped workdir, the fixed root, and the roots in
the index). A match is the app's own damaged chat: it gets its row and opening it reports the
damage, rather than an empty chat starting under its name. A damaged chat whose root no other
chat has isn't found this way. `health.check.session_address_refusals.unreadable_chats` counts
the quarantined addresses. A pass that listed every folder and lacks only damaged heads also
removes the gap marker, as a complete one does and under the same lease check: it has read every
head the lost row could be of. A failed listing or a failed read leaves the marker.

Boot schedules the census without blocking serve startup. A bind for an unrecorded
pair that finds incomplete inventory joins that census, or starts one if none is
running. Concurrent binds share one repair and its readiness signal, rather than
polling SQLite. Known-session binds, reads and resumes keep serving. Each new bind
waits at most 60 seconds, then rechecks resolution; a timeout does not cancel the
shared repair. A later bind may start another attempt after a failed repair.

While a move brings a chat to this computer and its row isn't recorded yet, a bind for the pair
reserves nothing. It is refused `session_address_unavailable` as below, with the reason
`session_moving`, which route-open clients retry.

The refusal remains `session_address_unavailable`, with `detail.class: "transient"`
and `detail.reason` identifying `wait_expired`, `migration_failed`, or a remaining
`gap_marker` (a durable warning that some sessions may be missing from the index).
Subc-protocol 0.34.1 classifies this code as retryable on route open;
the bounded route-open retry policy applies while discovery is unavailable.
`health.check.session_address_refusals.repairs` counts started, completed and failed
attempts, and `diagnostics.findings` retains timestamped `session_inventory_repairs`
evidence. These counts describe repair attempts, not sessions or census rows.

All census writes (queueing, coverage, reset and completion)
use at most 64 work items per transaction and check a 10 ms work budget between
items. Head reads occur outside the write lock. Commit/fsync cannot be preempted; the
completion log reports the measured longest lock hold, including commit and excluding
lock-acquisition wait.
Every transaction releases the lock, yields and leaves an unlocked pacing interval
before attempting the next batch. The census connection does not run automatic
checkpoints inside its commits.

The census connection waits up to the same five-second store budget for a
write lock, polling at a fixed one-millisecond interval. SQLite's default busy
handler backs off to much longer sleeps and can repeatedly miss the short unlocked
gaps in a burst of outbox or export commits. Short polling avoids that
backoff-induced starvation without retrying failed batches or extending the wait
budget. Foreground connections keep their existing busy-timeout policy.

Census progress is durable: queued addresses, in-flight addresses and their coverage. An
address interrupted after part of its row was written is replayed rather than counted as
covered. Completion is recorded only from the same writer snapshot that finds nothing
uncovered or unreadable, and is not repeated on normal restarts.

If the gap marker exists when a census starts, the census resets coverage for addresses that
have no row and visits them again. When it completes, it removes the marker and syncs the state
root, but only if no writer of the marker took the marker's per-root lease in between: each
acquisition advances a persisted epoch, and the census removes the marker only when the epoch
advanced by exactly its own reacquisition. A failed or overlapped repair leaves the marker for
the next attempt, not a false absence or a failed run. Do not remove the marker by hand to
silence refusals.

There is no inventory thread, JSON checkpoint, persistent RAM identity map or
inventory-progress health metric.

## Read and send fencing

Ordinary reads check the session head's residence, which records that another computer holds
the session. Write checks also refuse while a release or activation of the session is pending, and
from the start of an `import` that brings the session until its `activate` or `abort`: what is
written then would be replaced, or would stop the activation. To another cut, and to `busy`, a
waiting import doesn't count, as before.
At boot a small, durable per-ref fence index (`agent-data/write-fences/`) is rebuilt from the
cut JSON files. A cut save publishes its fences before its intent, and removes them only after
completion is durable. Checks then read only the named ref's fence, not every cut JSON file. A
reader that finds the index uninitialized scans the cut files; cut JSON remains the authority.
A waiting import has a file of its own there, `<ref>.<cutId>`, which older versions don't look up
and remove at their next boot. An import that a later cut has overtaken, which was activated here
since, holds the session no longer.

Busy probes inspect the requested session for active runs, queued sends, held calls and handed-back calls whose provider still owes a result (`background_job`), with the existing actor, lease and move-fence observations. INFO events
report op, cut id, ref count and elapsed milliseconds, including cancelled calls.
`health.check.metrics.agent_data_ops` reports each operation's cumulative count.
