# The session store and resume

broca keeps every session in the session store (`crates/broca-session-store`). This page
describes how a session is laid out on disk, how its log is written and synced, how history
behind a compaction view is sealed, and how a run resumes after a crash or a restart. The run
loop that writes the records is `crates/broca-session-loop`.

## Roots and addresses

Each storage class has its own root in the state root:

| Root | Holds |
|---|---|
| `session-store/` | Ordinary sessions. |
| `session-store-durable/` | Sessions whose creating send carried a class in `backup_classes`, heads imported from another runner, and sessions an operator moved there. This root is backed up. |
| `session-store-ephemeral/` | Sessions with a retention policy. They are deleted when it expires; `expired/` holds the markers of sessions already deleted. |

A session's class is chosen at its first send and never changes. Inside a root, everything that
belongs to one session is named by its **address**: FNV-1a 64 over the session's
`(project_root, harness, session)` triple joined by U+001F, as 16 hex digits. Changing any part
of the triple addresses a different session.

| Path in a root | What it is |
|---|---|
| `heads/<address>/head` | The session's current head. |
| `heads/<address>/versions/` | Earlier head versions. The newest two are kept, subject to age; the head of a session that is moving or moved is never pruned. |
| `logs/<address>/<change-id>` | The session's append-only logs. |
| `objects/` | Immutable objects: sealed segments, directory pages and media, named under the change that wrote them. |
| `setup/`, `setup-plain/` | Setup parts (tool definitions, system text), named by their content and shared by every session that uses them. `setup-plain/` holds the parts of plain sessions. |
| `recovery-candidates/` | The sessions that may need recovery when broca starts (see Resume). |

Beside these roots, `restart-cache/` holds small files per session address that only spare a
restarted broca some work. `restart-cache/sealed-summaries/` keeps what the check of a compaction
view needs of a long sealed history, so the first view after a start reads only what was sealed
since. Each file counts only for the history it was made of, and a missing or damaged one is made
again by reading that history once.

## The head

A head holds pointers: the open log, the roots of the transcript and ledger directories, the
root of the id index, and the logs and objects a finished change still has to delete. It is
written as a new version with a compare-and-swap: a write names the version it expects and the
next one, and fails as fenced when the stored version is no longer the expected one. Versions only
grow, so the version is also the fencing token. Only the process holding the session's lease
writes, and the compare-and-swap catches a writer that lost its lease without knowing.

Place installs a new logical history for each chat from the backup, even if its contents did not
change. Local chats copied along by Place keep their history. Undo installs a new logical history
for each chat it puts back. The head keeps its physical incarnation but takes an identity derived
from the exchange and the chat address, distinct from any identity assigned when a chat is later
created at that address. Its history version rises above both copies at that address, so cursors
and history tokens for an earlier copy no longer apply.

## Records

A log holds two streams of records. The **transcript** is the conversation: inputs, assistant
messages, tool replies. The **ledger** is everything that runs it: run starts and ends, steps,
tool intents and outcomes, pauses, compaction views. Transcript record kinds are numbered 1 to 63
and ledger kinds from 64, in the `records!` list in `src/record.rs`.

New kinds and fields follow two rules:

- A new kind takes the next number. A build that meets a kind it doesn't know refuses the log
  rather than skip it.
- A new field takes a field number. A field an older reader could safely skip is ordinary; one
  whose absence would make a reader misread the record carries the must-understand mark, and an
  older reader refuses the record.

A new record kind or must-understand field takes the next `record-fields/vN` floor name. Update
the session-store codec's coverage table in the same change, and add the name to `KNOWN_FEATURES`
in a reader release at least one release before any build writes the new kind or field. The writer
must raise that name in the state root's `feature-floor` before writing, so release placement
refuses builds that cannot read those records. The name also goes to the end of the ordered list
`FORMAT_FEATURES`, which gives it the number `ck upgrade --undo` compares. A frozen render config
member that changes the bytes a run renders (such as `preserved_reasoning`) follows the same rule: it takes the next
`record-fields/vN`, listed in the coverage table's render-config member list, because a build
that drops the member would resume the run with different requests. So does a member of the
Claude refusal-fallback schedule (stored as JSON in a run start, step end or refusal) that
changes where a resumed session sends its next step; the coverage table lists those too. The
exception is a schedule member that can only end a round early (`round_account`, `round_view`):
the table lists it as skippable, it takes no floor name, and a reader that drops it keeps the
round going, as builds before it did.

`EntryFacts.reply_cleaning` (field 31) requires the reader feature `record-fields/v38`. A reply without the field
keeps the original rule (plan version 3). The field is must-understand: an older reader might
show, number or resend different text. New runs still record plan version 5. Only a run already
recorded at plan version 6 can write this field, and only for a reply whose cleaned text differs.
The store adds that name to the state root's required reader features before appending the reply,
so an older build refuses the state root rather than exposing different text.

`ModelChange` (ledger kind 124) requires `record-fields/v39`. The transition keeps the
original `RunStart` intact: its `Sending` record supplies the model settings needed from
that request on and starts another rendering episode of the same run. `Failed` can restore
the prior settings before the new model answers. Assistant or step-end evidence settles
the new settings even if an explicit `Done` is absent. A checkpoint keeps both settings
while the outcome is unresolved, including both sets of setup references.
When a seal or repair copies transcript records into a log whose ledger is already sealed,
the checkpoint keeps the model boundaries needed to interpret those copied records. Opening
the log replays each boundary at its original position without reading the sealed ledger.

A reader that does not initiate model changes continues a run left at `Sending` under
its new settings. At `Asked` it continues under the old settings while returning the unused
admission in the background. After routing answers, it writes `Dropped` if the question is
still open. `Dropped` after `Sending` means that no request had left for the new model: the old
settings apply again. If the process stops first, recovery can repeat the release for the same
admission id, but cannot release a second admission. When `Failed` keeps a new routing
request for the prior model, routing must admit that request before the run sends again.

`KeySearch` (ledger kind 125) and its open checkpoint state require `record-fields/v40`
(sessions format 46). This release reads the record but does not start a search. The latest
search of the open run survives a seal. A new run or that run's next `AuthRefrozen`, `Attempt`,
`RunEnd` or a pause other than a spending wait or restart closes it. Starting a search consumes the saved cardless precheck for
that step, not an ordinary spending question. On recovery this reader leaves any provisional
grant to expire and checks spending on the run's current key; it does not contact Routing about
the search. `AuthRefrozen.replaces` is skippable: the replacement evidence does not change the
newly frozen credentials or require a floor of its own.

A turn waiting for the Spending Tracker to add up earlier spending has pause reason
`spending_unsettled`. The `unsettled` member of `Pause` stores the start, deadline, and next try of
the wait and may include a private Routing choice. The choice is not part of run, session, or
export replies. This member requires `record-fields/v41` (sessions format 47). This release can
read the pause but does not create it or repeat the question: opening the chat ends the turn with
a retryable `spending_unsettled` error, preserving work that already finished. Until then, reads
report the saved start and deadline without reporting a spending limit.

The repetition checkpoint's optional cycle window takes no floor name. A reader that drops it
loses only the cycle count from before the cut and starts a fresh window. In contrast, the frozen
render config value `repetition_rules = 3` takes `record-fields/v7`: an older reader cannot
reproduce the cycle guidance in that run's requests.
New runs freeze that value. Before publishing their start, the store raises the name in the
state root and adds it to the authenticated session head, which carries it on a move.

The mark on the result of a call that was refused before its tool ran (`ToolResult.refused`) takes
no floor name either. Repetition guidance leaves a marked result out. An older build skips the
mark, so if it continues such a run it adds the guidance from the third refusal on, and the prompt
cache is read again from there. Results stored without the mark count as failures, as before.

A persistent-reasoning run (the render config member `persistent_reasoning`, its notes, a
runner-owned sleep's wake time and `provider_item` content) takes `record-fields/v8`. Before
publishing such a run's start, the store raises the name in the state root and the session head
the same way; the first note, sleep intent or provider item of a session raises it too.

An OpenAI Chat run frozen with `arrival_order: true` takes `record-fields/v10`. An older build
drops the unknown config member on decode and refuses a crash resume as
`frozen_render_config_drift`, even though the direct Chat request bytes are unchanged. New Chat
admissions freeze the mark. Before persisting it, the store requires this floor in the state
root and the authenticated session head. Other families and unmarked runs do not raise it.

A run frozen with the Model Catalog's trust id (the run config's `trust_id`, stored beside the
render config) and a `Retraction` whose `ended` says why and when its send ended undelivered take
`record-fields/v16`. An older build that dropped the id could continue a run on a list that is no
longer trusted, and one that skipped `ended` would report the send as retracted. Before publishing
either, the store raises the name in the state root and the authenticated session head. New runs
freeze the id of the list their settings were read from; a run whose list has none raises nothing.
This build writes `ended` only with reason `credential_vault_unavailable`, for a queued send that
waited in vain for the credential vault; `ended` with `catalog_withdrawn` it only reads. It also
keeps the trust id with the model catalog
(`catalog/fusiform-lkg.json`), with the prices of a System One batch (`system-one.db`) and with a
call held for consent (`grants.db`), and raises the name in the state root before the first such
write. If it can't raise the name, that write is refused.
`record-fields/v15` is reserved. The operational fold keeps the run of the latest undelivered send
in the ordinary optional field `undelivered`, so `session.head` and `session.read` still name that
run after a seal.

A session frozen for a move to another harness takes `record-fields/v17`: the ledger records
`HarnessFrozen` (kind 111), `HarnessThawed` (112) and `HarnessHeldResult` (113, a late tool result
saved while its call can't go on), and the fields that carry the freeze and the saved result into
a sealed checkpoint. An older build would admit messages or resume a paused run. This build writes
all three records, and raises `record-fields/v17` in the state root and in the session head before
the first freeze and the first saved result. A session is only ever frozen by
`harness_move.freeze`. The session's head keeps `record-fields/v17` after the first freeze,
including after the move ends.

A saved result whose `post_tool` hooks were asked takes `record-fields/v19`: the member `hooked` of
`HarnessHeldResult` holds what they did, and `result` is what they returned, cut to the model's
limits. The thaw then takes it without asking them again; a build that skipped the member would ask
them a second time, so it is must-understand. The store raises the name in the state root and the
session head before the first such record, and before a checkpoint that carries one. A result whose
tool has no such hook has no `hooked` and needs only `record-fields/v17`. Results that older builds
saved have none either, and go through the hooks at the thaw.

A frozen session whose messages were exported for another runner takes `record-fields/v18`: the
ledger record `HarnessExported` (kind 114), and the receipts a checkpoint carries with the freeze
(`HarnessFreeze.exports`, the newest 32). A record with a receipt says what an export answered: its
request key, its reader, whether sealed messages stay behind, the messages it covers, and the
package's length, digest, totals and time.
A record without one says that the package was released. A thaw drops all of them. The package's
bytes are never stored: each page is cut from a package made again from the frozen session and
compared with the receipt's digest. The store raises the name in the state root and the session
head before the first such record. Only the export operations write one.

A session in which someone asked to move a queued message into the running turn takes
`record-fields/v20`: the ledger record `SendPromoted` (kind 115) and the field `promoted_into` on a
waiting send in a checkpoint. One record is written for every first answer to such a request,
whatever it says, with the request's id, its caller, the send it named, the outcome and the run that
was active. A request that comes again is answered from it. Only the outcome `promoted` changes the
session: the send keeps its place in the queue and is delivered at that run's next step. If the run
ends first, the send waits like any other and starts a turn of its own. An older build would hold
the send back until the turn ends, and would decide a repeated request again. The store raises the
name in the state root and the session head before the first such record. Builds from 0.4.284 on read
it, and builds from 0.4.285 on write it.

A session with a queued message that waits, or once waited, for the credential vault to come back
from a restart takes `record-fields/v21`: the ledger record `SendWaiting` (kind 116) and the fields
`first_refused_ms` and `waits_for_vault` on a waiting send in a checkpoint. The record names the send
and what it waits for (`credential_vault_unavailable` is the only value), when that first refused the
send's run, and whether the send waits for it now. The first one is written before anybody is told
about the wait, and another one each time the send stops waiting for the vault, because something
else refused its run, or waits for it again. All of them repeat the time of the first refusal: the
message waits five minutes from there, and a restart of broca doesn't give it five more. The entry
goes with its send, when that starts or ends. An older build would begin a new wait after a restart
and could start a message whose sender was already told that it never ran. The store raises the
name in the state root and the session head before the first such record, and before a checkpoint
that carries one. Builds from 0.4.285 on read it, and builds from 0.4.286 on write it.

A session restored from a backup can hold `RestoreBoundary` (ledger kind 117) under
`record-fields/v22`. Its one field `at_ms` is when the restore occurred, not when a person wrote,
so it is not session activity; it adds no transcript entry and no checkpoint member. A boundary
requires that the latest run, if any, is finished and that the queue is empty. The operations fold
refuses a boundary in any other state with a `FoldError`, and an append checks the same rule before
raising any floor, against the state the batch reaches just before the boundary. A refused append
changes no log, head, head version or floor bytes, and leaves the writer usable. The boundary
clears `billing_owed`, `last_cache_send`, `last_cache_attempt_digest` and `last_send_run` without
writing a `Billed` record or asserting payment, and leaves the stored run, terminal, usage,
history and every other fold field untouched. Before the record is written the store raises
`record-fields/v22` in the state root and the session head, so a failure after the floor is raised
may leave the floor raised with no boundary, which retires nothing. Format number 27 in
`FORMAT_FEATURES`. This build reads the record and raises the floor for it; no product writer
emits one yet.

A message that didn't start within those five minutes ends as one whose model list was withdrawn
does: one `Retraction` holds its run's error and why it ended undelivered (`ended`, with the reason
`credential_vault_unavailable`), and takes `record-fields/v16`. The error is stored with the class
`transient`, because the stored classes are a closed list, and is served with the class
`credential_vault_unavailable`, as the runner contract names it.

Model Runner 0.4.292 reads two more session formats. It does not write either one.

- `record-fields/v22` (format 27): `RestoreBoundary` (ledger kind 117) separates a backup's
  history from new work. It clears pending usage exports and cache refresh state without marking
  work as billed. It preserves the messages, runs and usage. Its `at_ms` is the restore time, not
  session activity. The store accepts the boundary only after the last run has ended and the queue
  is empty. It checks this before raising the format floor, including for a batch that ends the run
  and records the boundary together. A raised floor alone is not evidence that a restore completed.
- `record-fields/v23` (format 28): `SessionOpening.import_generation` (field 5) identifies the
  import that a `SessionAdopted` record gives its first plan. The generation must match the pending
  import. The plan does not add a message or start a run. Until the first model turn, the import
  still supplies ownership and retention.

A message that joins a running turn has the message it became stored with its delivery, and its
receipt names that message. For a queued send that is `Delivery.message`:
the message's id and, for text that rode on a tool result, the call's key. For a steer it is
`StepStart.steers`: for each steer that waited when the step started, the seq of its `Steer` record
and the id of the message it became, which is absent when the step didn't place it. The ids are kept
here although each is also in the message's `EntryFacts`, because an undo removes the message and
must not change the receipt. A build that doesn't know the fields skips them, so they take no name in
the state root or the session head, and this build writes them on every new delivery. A delivery
recorded without them — by a build that didn't write them — is answered with the run's id, and a
build that doesn't know the fields answers every delivery so.

A message that came from another runner can carry display facts that no other stored field holds
(`EntryFacts::imported_display`). An import with such rows names `sealed-import/v1` in the state root
and the session head before its first byte. Three of the facts are newer, and an import with one of
them names `sealed-import/v2` as well: `left_out` (blocks that were shown beside a reply but were
never part of it), `joined_sends` (which bytes of a message are whose words, where a host wrote
several sends into one) and `live_id` (the id under which a message was streamed before its host
named it). A build that doesn't know the name refuses the session.

Which modules changed a person's message before it was stored is an optional field of the message's
`EntryFacts` (`changed_by`), for own messages and for those that came along. It needs no
format name in the state root or the session head, because an older build can still read the chat:
it only doesn't say who changed the message. While a message waits for its place, the names
stand in the hooks of its record (`changed_by`) and in the optional member `changed_by` of a waiting
send or steer in a checkpoint.

Only a chat that moves here from another harness brings such a message. Once a move needs
`sealed-import/v2`, you can't go back to a release that can't read that format.

What a freeze does to work that the session had accepted before it is worked out from these records
and the run's own, never from a further mark. An unfinished run goes on by itself, also after a
restart, unless it needs a person: a sign-in, a spending limit, or an open tool call whose
`ToolHeld` names a reason that is a person's wait (`consent`, `login_handoff`, `login_capture`; the
tool-provider contract's `is_person_wait`). Such a run stays where it is, and `HarnessHeldResult`
keeps a late result for it until the thaw. That record has no place for a picture or another file, so
a late result that brings one stays with its provider until then. A late result for any other held call is taken as
without a freeze and leaves no such record. The session is idle once the log holds no unfinished
run and no queued send that starts one. A frozen session takes neither, so nothing starts after
that, and a process that opens it later finds the same.

The floor names a build raises regardless of which records a session holds are
`WRITTEN_RECORD_FIELDS_FEATURES` in `broca_records::floor`, a subset of the names it knows.
This build lists `record-fields/v1` through `record-fields/v4`, `record-fields/v7` and
`record-fields/v8` there.
Before appending a mid-run `RefreshApplied` with `at_step`, it also raises
`record-fields/v5` on the state root and adds it to the session head. Declaring `mid_run_apply`
at a run start does not by itself raise `record-fields/v5`.
The v4 floor covers `tool_waits` in a run's recorded `keep_warm` or in its plan.

When broca starts on a state root whose floor already lists `session-storage/v1` or
`record-fields/v1` (a root whose sessions arrived by move), it durably adds every record-fields
name it writes before opening sessions. An empty root does not raise these names at startup.
Creating the first session raises them and `session-storage/v1` before writing it.
Installing a received session also raises every record-fields name this build writes, even if
the transfer did not declare them: the sender may have recorded the requirement in its state
root's floor instead of the session head. If a raise fails, the operation stops rather than
opening, creating, or installing a session without the required floor.

## Encryption

A session's cipher mode is chosen when it is created and recorded in its head.

- An **encrypted** session has a random 256-bit data key, minted with the session. Every frame,
  block and object of the session is sealed with XChaCha20-Poly1305 under that key, each with a
  fresh random 24-byte nonce stored before the ciphertext and its 16-byte tag. The data key is
  stored only in the head, wrapped under the deployment key and bound to the session id and key
  id, so a wrapped key copied into another head fails to unwrap. The head itself is readable and
  authenticated with the data key.
- **Deployment keys** come from the vault (`opaque:broca-deployment:<key-id>`) and stay in
  memory. broca uses the lowest-numbered readable key in its scoped vault listing for new
  encrypted data. A listing refresh can switch new writes to a lower key without a restart.
  Existing session heads and expiry markers name the key
  that locked them. Setup references carry only a content digest. To find an encrypted setup part,
  broca derives its storage name from the digest under each loaded key, starting with the key used
  for new writes. A missing encrypted part is retryable while a granted key is still loading; once
  all granted keys are loaded, a missing part is damage.
- broca starts without waiting for keys and discovers new grants when its scoped listing
  refreshes. When no key is available for new encrypted sessions, or an existing encrypted
  session's key hasn't loaded, broca refuses with `key_unavailable`, which a caller may retry.
  There is no fallback to plaintext. Pairing computers does not re-lock existing data: keep the
  old key records and grant broca read access to each key it needs.
- A **plain** session has no data key: each unit is its plaintext followed by an unkeyed check,
  which catches a torn or damaged unit but not a deliberate edit. New sessions are plain only when
  `session_storage.encryption` is `off` (the default is `on`), and a plain session opens without
  the deployment key.

## Writing a run

A run's records are appended to the open log in batches, and a batch marked as a barrier is synced
to disk before the run goes on. The barriers are exactly the points where broca is about to act
outside the process:

1. The run's start (`RunStart` and what admission froze) is synced before the first model call.
2. A tool batch's start and its `ToolIntent` records are synced before any call is dispatched.
3. Each dispatched call's result is synced as soon as it arrives, while the batch's other calls
   may still run: a reader sees it at once (a quick `say` beside a long `bash`), and a crash can't
   lose a result a reader already saw, which would leave that call's outcome unknown.
4. The batch's end, after every call's result or outcome, is synced before the next model request.
5. A step that calls no tool is synced at its end.

So a step whose model calls N tools costs N + 2 syncs: one before the dispatch, one for each
call's result, and one for the batch's end; a step with one tool call costs three. The
`storage_sync.full_flush` setting changes how a sync is made, not when: off (the default) issues a
plain `fsync`, and on macOS on selects a full drive-cache flush (`F_FULLFSYNC`). Other platforms
behave the same either way.

## Sealed history

When a compaction view cuts the conversation, the records before the cut leave the open log and
are sealed into a segment, an immutable object made of a readable header, individually sealed
blocks, a sealed index and a footer. The new log starts from a checkpoint of the conversation at
the cut. A cut must fall where an input or an assistant message starts, with no tool turn open.

The seal waits for a boundary between two steps: the step that applies a cut runs to its end on the
log it started in, and the history is sealed before the next step starts, or once the run has ended.
A step's own records, its start above all, therefore stay in the open log for as long as the step
can still be sent again, and a log starts between steps. A cut still waiting when broca stops is
sealed before the session's next step. Sessions written by earlier versions may hold logs that
start inside a step.

Blocks aim at 16 KiB of encoded records and never split a record. Each input or assistant message
starts a group, and the tool replies and facts that follow it stay in its group, so a tool call and
its results are sealed together; a group larger than the target gets a block of its own. When a
call and its result still fall in different blocks (an imported conversation can do this), a read
joins them again.

History behind the view is read back on demand, block by block: the transcript directory finds the
segment by ordinal, its header and index are read (and cached), and only the block holding the
wanted entry is fetched, authenticated, decompressed and folded.

A checkpoint's window entry (`EntryState`) may carry `fallback_reasoning` (field 4): the positions
of the reasoning a Claude refusal fallback model wrote in that answer, copied from its Assistant
record. The field is skippable and no `record-fields` floor covers it: a checkpoint without it, or
a build that drops it, leaves no fallback reasoning out of requests back to the run's own model,
which is the behaviour before the field existed.

A checkpoint's run state (`Run`) may carry `client_step` (field 35): set when the current step's
`StepStart` carries the client-mode stamp, so the run's `source_keep_warm` warms count toward the
wait's keep-warm cap and spend. The field is skippable and no floor covers it: without it a source
warm is not counted, which is how every run without a client plan folds.

## Resume

A run cut short by a crash, or stopped by a shutdown, is resumed from its records, never restarted
from its input.

- The next request is rebuilt from the conversation the records replay to and the values admission
  froze into the run's start: model, tools, setup parts, cache policy, stop conditions. Before a
  resumed run calls the provider again, broca checks that the provider still renders with the
  recorded renderer version and render configuration; if either drifted, the run ends rather than
  sending a request the original run would not have sent.
- A tool call whose intent is durable but whose outcome is not may already have had its effect.
  It is never dispatched again: the batch is closed with an `outcome_unknown` result for it (a
  call that was planned but never sent gets a not-run result instead), and the run ends
  Interrupted, naming the call in `indeterminate_tool_calls`.
- `recovery-candidates/` lists the sessions that may need work at start. A session is added
  before a run can write its start and stays registered while startup has work to do, such as
  continuing a run, exporting billing or restoring a cache warming timer. Retention and startup
  can also retire a registration when an expiry marker proves deletion by a storage policy or
  release and no storage root has a live head for the session.

## Chats in more than one session

A chat can go on in another session, or in another harness, without its older messages being
copied. The new session's head lists the chat's earlier parts, each a reference to sealed messages
in the store that holds them, and its own messages start at the number after them.

- **Left sessions.** The history the chat ran in is then left for good. A version 1 mark is
  `session-store-moves/fences/<address>.left`. A session with a replacement history identity
  has a version 2 mark, `<address>.<history in lowercase hex>.left`, with a `history` field.
  The mark counts only for the head's incarnation and history. Nothing opens that history to
  write, at start, on a timer or for a
  request, and retention gives it no deadline. It still answers what became of its messages and
  runs; everything else is refused `session_left`. A send that was still queued is answered as
  `not_delivered` with the reason `session_moved`. That is computed from the mark, because the log
  still says that the send waits. A frozen session that was released, as after a move by a whole
  copy, answers the same. An unreadable mark for this history refuses the session as well;
  marks named for other histories are not read. Marks aren't backed up. Place gives chats from
  the backup new identities, so they are usable unless the backup already held a freeze.
  A leave mark alone does not reserve an address for Place; local session files and move fences still do.
  Agent Coordination can settle that freeze or confirm a leave again. A local chat only copied
  along keeps its mark. Undo carries the marks of the histories it brings back to their new
  identities before installing them, including unreadable marks that must still keep a chat
  closed. A leave of a history installed from the backup belongs to that copy, not the original.
- **Who needs a part.** `part-names/<address of the part's session>/<address of the session that
  needs it>` is an empty file, written before the session that needs the part exists. A part is
  deleted only when none of these sessions has a head any more, or their heads say that they
  moved to another computer or into an archive. The folder is only an index of the
  heads, and its existence says that it is complete. Place and Undo rename it to
  `part-names.partial` before exchanging the heads. While the complete name is missing, broca
  reads the durable sessions' heads after it starts and finishes the index. While a head
  can't be read the folder isn't created, and no part is released. Sessions whose files came back
  into a root that has the folder are added to it by `session.restore_from_backup`, before it
  repairs anything.
- **A move that is given up.** The import's receipt keeps the id of the move that brought the
  messages (`ImportReceipt.move_id`, optional; older builds skip it). `harness_move.abort` for that
  move releases the new session: one `Retention` record, from which on it takes no message, and
  then its deletion. A process that ends in between finds the release at its next start and deletes
  the session, or does so when the abort is repeated. With the head gone, its name no longer holds
  a part. Once a message was sent to the new session, the abort is refused `harness_move_started`.
- **Copies of the chat.** A move to another computer and an archive take the chat with all of its
  parts, or refuse it with the reason `sealed_history_not_carried` (see
  [parts of a chat](agent-data-inventory.md#parts-of-a-chat)). While a move copies a part, a hold
  beside the store's roots keeps its files from being deleted.
- **Restoring from a backup.** `session.restore_from_backup` reports a session that was left as
  kept when everything it names is there. One that lacks a file is refused: a repair would take it
  back to an older state, and the chat that needs it would miss messages. It can't tell whether
  every part of a chat came back, since some may be in another module's store.

## Tests that hold these rules

The session loop's cut tests (`crates/broca-session-loop/tests/differential.rs`) save the log at
every durable append, resume each prefix, and check that an intent in the prefix is never
dispatched again, that an unknown outcome is never retried, and that every resumed request equals
the uninterrupted run's. Named cases cover tool runs, photos, parallel calls, unknown outcomes,
unsent calls, step limits, pauses and compaction.
