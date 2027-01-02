# broca as a subc module

This document describes the module's session and run contracts, durable lineage
model, and coordinator invariants.

## Session inspection CLI

`broca-session --subc CONNECTION --project-root ROOT --harness HARNESS --session NAME
admission --run-id RUN` prints the daemon's `run.admission` JSON reply without reading
encrypted session files in the client. It uses the same session authorization as
`run.status`. This is a read-only management query; it does not admit a turn.

### Frozen run admission

`run.admission {"run_id":"…"}` reads the requested run's own start, not the latest baseline
of its session. A known run returns:

```json
{"run_id":"…","session_class":"sidekick","started_at_ms":123,"storage":"store","fetches":[{"provider":"aft","declarations_frozen":{"late_results":true}}],"scope":{"owner":{"kind":"reserved","module_id":"core"},"ref":"worker-1","epoch":1,"principal":{"kind":"reserved","module_id":"core"}}}
```

`storage` is always `store` (the session's log format is no longer produced).
`session_class` and each fetch's `declarations_frozen` are omitted when absent in the recorded
admission; absence is not replaced by an empty value. `fetches` contains only provider names and
 their frozen declarations, not tools, messages, system text or credentials. A run admitted
without a fetch plan has an empty `fetches` array. An unknown run returns `{"state":"unknown"}`,
as `run.status` does. The required `run_id` is scoped to the bound session; unknown parameter
keys are refused.
An older start without a recorded timestamp is unreadable through this query, not assigned a
fabricated start time.

`scope` is omitted for an unscoped start, preserving its existing reply bytes. For a
scoped start, `scope.owner`, `scope.ref` and `scope.epoch` project the recorded scope's
owner principal, reference and `scope_epoch`; `scope.principal` is the recorded driving
principal, omitted when the start did not record one. These fields come from the
requested run's own start, never from the caller's current bind or
the session's latest ownership. They expose no tool arguments, transcript or credentials;
adding scope metadata does not change which callers may read `run.admission`. A worker
class or a fetch from the `aft` tool provider alone does not establish a scope.
The query uses the run-id index to find the run's `RunStart` and resolves the setup parts it
froze, without a transcript walk.

`broca-session --subc CONNECTION read <id>` (also `--session <id> read`) looks the session up
by name. It tries the supplied name first, then `alfonso:<id>` for an unprefixed name. The
lookup scans only the compact session-ref inventory, with the name predicate in SQL. Lookup
duration is logged at debug level. Missing names refuse with the searched spellings; an
incomplete inventory is identified rather than claiming the session is unknown, and a single
candidate is not treated as unique until the inventory is complete. Ambiguous names list up to
100 candidates' project-root, harness, and session values, say when more were omitted, and
refuse to choose one.

`--state-root DIR` overrides the normal state-root resolver for the lookup. Explicit
`--project-root ROOT --harness HARNESS` bypass lookup and keep the session name literal; use the
full recorded session name (including `alfonso:` when present) when selecting an ambiguous
candidate. Existing read calls with only one bind flag use lookup and require that flag to
match the recorded identity. Other daemon commands still accept their original bind flags. The
connection file is only an argument; its path and contents are not printed on connection
failures.

`broca-session --subc CONNECTION compose-plan --items FILE [--scope OWNER/REF/EPOCH]`
composes a tool-only plan from live provider catalogs without creating a session or sending
a turn. With `--scope`, every provider's catalog is fetched on a scoped `tool-provider: v1`
route as a Direct carrier. The scope owner must authorize `direct` as a carrier for those
providers. The command reads the private 32-byte
bind proof as exactly 64 hex characters on stdin, optionally followed by a newline, and
requires EOF. A missing or malformed proof is refused before connecting to the daemon;
the proof never belongs in argv, an environment variable, the items file, or diagnostics.
Without `--scope`, catalog fetches and plan output are unchanged and stdin is not read.
The flag belongs only to `compose-plan`: it does not scope `send`, `run`, `read`, or any
other `broca-session` route. Creating a scoped session remains the scope owner's job;
a carrier may compose its plan but cannot create the session.
The daemon must advertise `scopes/v1` and `scope-bind-proof/v1`; unsupported daemons
are refused rather than silently falling back to unscoped routing. Scope selectors
are sent only in `route.open`, never in catalog request bodies. Tool presets come
from the plan's tool items, so there is no `--preset` flag.

### Carry an owner's scope

For `compose-plan --scope <owner>/<ref>/<epoch>`, the owner is a reserved module id,
not `direct` ownership: a Direct process cannot register or own the scope. The
explicit epoch prevents a reused scope ref from silently selecting another session.

After the owner has synced and received acceptance for its record, it hands the
child a **32-byte random bind proof privately**, encoded as exactly 64 hex
characters on a private piped stdin, optionally followed by a newline, then closes
the pipe. Never put the proof in argv, an environment variable, a log, or a shell
command printed by an orchestrator. Missing or malformed input is refused as
`scope_bind_proof_required` or `scope_bind_proof_invalid` before any daemon connection.

```text
broca-session --subc <connection-file> compose-plan --items <items-file> \
  --scope rig-owner/run-42/1
```

The command deliberately contains no proof argument. The selector sent to subc
uses base64url without padding over the decoded 32 bytes. The proof hash is
SHA-256 over those raw bytes, **not** the 64-character hex representation.

For example, the reserved module `rig-owner` syncs this scope record, replacing
the folder with its canonical absolute rig folder and the hash with its proof's
lowercase 64-character SHA-256 digest:

```json
{
  "ref": "run-42",
  "scope_epoch": 1,
  "kind": "head",
  "workdir": "/absolute/rig-folder",
  "bind_proof_sha256": "<sha256-of-the-raw-32-byte-proof>",
  "carriers": [
    {
      "principal": {"kind": "direct"},
      "targets": ["aft"]
    }
  ],
  "attributes": {}
}
```

The owner is established by its supervised module connection, not by adding an
owner field to the record. A wrong proof is refused by subc as
`scope_bind_proof_mismatch`. Every provider catalog route opened for the plan
carries the selector and proof; the daemon stamps the record's workdir on that
route. A local `--project-root` does not override it. Keep `targets` narrow: the
owner must explicitly authorize every tool provider the plan needs. There is no
fallback to a folder claimed by the CLI.

The process-level **Fusiform catalog and vault routes stay unscoped and need no
carrier entry**. The proof lives only in the tool plane, never in the composed
plan, session identity, model input, or the session's records. Composing a plan does not create a
session or authorize a subsequent session route to carry the scope.

---

## 1. What it is

broca is an **orchestration tier**: a subc module that runs agentic LLM loops for
consumer modules while consuming tools, credentials, and model-routing services.
`broca-session` controls and inspects that supervised module rather than running
an agentic loop in-process.

### 1a. Runtime precondition: a model catalog must be reachable ONCE

A FRESH broca CANNOT SERVE ANY MODEL UNTIL IT HAS A CATALOG. This is a precondition on the
environment, not on the caller, and it does not appear in any wire contract — so a harness that
builds broca from source in a clean environment meets it as an admission failure reading
`model catalog unavailable: no in-memory catalog`, with nothing naming the cause.

The catalog is served by `fusiform` and cached on disk at
`$BROCA_STATE_ROOT/catalog/fusiform-lkg.json`. The LKG survives restarts and the
poller refreshes it every 30 minutes. A new state root needs a catalog before it
can serve models. After such a start the poller reads again every 2 minutes for the
first 10 minutes, because a newly installed `fusiform` serves its current models before the
rows it derives from the price history.

Either of these satisfies it:

- `fusiform` reachable over subc at least once, so the poller can write the LKG; or
- a seeded `fusiform-lkg.json` in the state root, which is what broca's own e2e rig does.

A build-from-source deployment must provide a reachable catalog or seed the LKG
file before serving models.

The ordinary catalog read requests `catalog.get` with `paged: true`, the catalog fact
prefixes, and `include_retired: true`. It echoes opaque `next_page_token` strings
as `page_token`, omitting the token on page one. A response without a continuation
token is complete, including an older fusiform's unpaged response. Pages are
assembled before the existing catalog parser, monotonicity checks, and atomic
LKG write run; no partial catalog is installed.

All pages must agree on `catalog_version`, `resolved_at_ms` and `trust_id`. A mismatch or a
response with code `catalog_changed` discards the assembly and restarts from page
one, at most twice. Every other refusal, including `refused`, remains terminal on
both first-page and continuation requests. Message wording is diagnostic only;
no message text controls restarts. A poll is bounded to 256
page requests and 64 MiB of serialized response JSON, including tool envelopes
and abandoned attempts. Exhaustion is a named refusal; malformed pages, duplicate
model identities or qualification rows, and repeated continuation tokens are
protocol errors. A failed poll retains the previous memory snapshot and LKG and
counts once toward catalog health, just as an unpaged failure does.

After the ordinary pages, the poller makes one additional `catalog.get` call on the
same route for `openai`, `auth_method: "chatgpt"`, and `limit.context`. The producer
does not support paging a provider- or auth-scoped read. The overlay and ordinary
rows are published and saved together. A failed or version-skewed plane reply keeps
the previous overlay, if any; a successful reply replaces it, and an explicit
no-coverage reply clears it. A plane reply whose `trust_id` differs from the pages'
fails the whole poll.

The catalog is served and saved with the `trust_id` of the reply it came from, or
without one when the producer sends none. While the id stays the same, a refresh
refuses a lower version or a missing model identity, keeps published names at an equal
version, and keeps the previous row for one it cannot use. When the id differs from the
installed catalog's, or only one of the two has an id, the new reply replaces the whole
catalog at any version: no row, name or overlay is carried over, and a failed plane reply
leaves the overlay absent. Before the first id is saved, broca adds `record-fields/v16` to
the state root's `feature-floor`; if it cannot, the refresh fails and the previous catalog
stays.

Boot with a last-known-good catalog and subsequent run admissions still do not wait for a
catalog request. On first boot without a catalog, the overlay call adds one round trip to
the initial refresh.

A fresh ChatGPT sign-in run prefers the plane's context limit over the ordinary
row when it has a value. An explicit caller limit still wins, API-key runs use the
ordinary row, and a resume uses the limit already frozen in the run.

Routing is resolved from each model row's `wire.npm`, `wire.api` and optional
`wire.shape`; provenance (`from`) is an open string. A row without `wire.npm`
(Model Catalog's hand-kept rows) is routed by its `wire.family` token instead,
such as `openai.responses`. An unstated endpoint, or an unsupported
package, shape or family token, refuses a new send with the model and the
missing fact named. Native defaults are now published as curated facts, not local endpoint pins.
A row whose `model.type` is exactly `realtime` is a model for live calls. A chat with it is refused
before anything is written or sent (`open_failed`, class `permanent`), whatever `wire.family` says,
like a chat with a model whose stated `model.kind` isn't `chat`. Such a row never decides how its
provider's other models are routed.
Code Assist and Meta subscription credentials permanently select their own required
client protocol and endpoint. Go rows that Pi does not route have no published
`wire.api`; they refuse because that fact is missing, with the model and missing fact
named, without a local model list or guessed provider-default URL. Unknown members such as `wire_corrections.notes`
remain diagnostic data and do not affect decoding or routing.

Code Assist reasoning tiers use `route.reasoning_wire_ids` and
`route.reasoning_default`. A historical tier-suffixed id is recognized only by
reverse lookup in the published tier map. A withdrawn model's `successor` is
replacement advice, never a redirect. `wire_corrections` is logged for diagnosis
and never selects a route. A resume restores its entire recorded render config
before any catalog lookup, so changed or withdrawn routing facts cannot change
the endpoint, wire family, model id or request bytes of an admitted run.

The fusiform catalog service's reference pagination request/response fixtures
have not yet been published. Until those fixtures confirm interoperability,
Broca makes these compatibility assumptions:
pages retain the existing flat `models` map keyed by `provider/model`, with whole
providers grouped into pages in provider-id order; `source` is unchanged;
`withheld` and `uncertain` are per-page arrays concatenated in page order, with
duplicate rows refused; every page carries the version and page one's resolved
instant; the final continuation token is absent, not null. Error codes arrive as
a routed error or a direct/tool-result JSON error document. A stale continuation
uses the distinct `catalog_changed` code; `refused` and other codes do not signal
a snapshot restart.

### 1b. Provider credentials

Real provider calls read credentials only from the claustrum vault, by credential id
and the supervised module's read grant. A missing vault configuration or refused
credential read never falls back to another application's credential store. Mock
providers selected with `BROCA_PROVIDER_BASE_URL` need no credential route.

Credential keys resolve from the daemon's cached `credential.list_scoped` rows, never from
`auth-methods.json` or `vault.credential_ids`. Those obsolete settings are ignored with one
boot warning each and can be deleted. Active exact ids win; otherwise one row must name both
the method and the catalog provider in `provider_ids` (not the vendor `provider` field).
Retired rows and rows without `provider_ids` are not eligible. For `google`, the selected
model determines the sign-in: a direct Gemini API model uses a paid API key, and a Code
Assist model uses Antigravity. This also applies to saved model choices. An incompatible
sign-in is refused; a failed subscription does not fall back to a paid key.
Where the model does not specify a route and the caller did not specify a method, the default
order is `chatgpt`, `oauth`, `antigravity`, then `apikey` among eligible methods.
Frozen vault ids are reused on resume; older selections without a resolved id look up their
frozen key by the same row rule, without changing their method.

New sends refuse with code `transient` and
`detail: {class: "transient", cause: "credentials_unavailable"}` while no listing has loaded:
the listing loads by itself, so the same send may be admitted on retry, and `transient` is the
runner contract's retryable code. An ambiguous fixed key refuses `credential_ambiguous` with
`detail: {class: "permanent", credential: <broca key>, candidate_ids: [<vault ids>]}`;
it never chooses a row silently. Existing missing-credential refusals are unchanged.

Foreground developer probes and live tests use a separately provisioned capability
handle, loaded through `vault_config::load_devtools_handle` and read through subc.
Live tests require `BROCA_LIVE_TESTS=1` before loading
any handle or reading a credential, and use the same dev-tools handle map
(`BROCA_DEVTOOLS_HANDLES` or `~/.config/cortexkit/broca/dev-tools-handles.json`).
`BROCA_LIVE_SUBC` or `SUBC_SOCKET` can select their subc connection file.

### 1c. Routing provider discovery

`account_selection.routing_module` in `broca.jsonc` is an optional explicit module id. When
set, broca opens exactly that id, without catalog discovery or an id fallback. When unset,
all routing calls use the daemon catalog's sole provider of the `routing/v1` capability.
Only entries with `nonce_verified: true` count: the daemon sets that field after verifying
the supervised module's launch nonce, so a self-registered process cannot claim routing.

Broca caches the discovered module id separately from its management route. An open refused
with `unknown_module`, `target_unavailable` or `module_removed` clears the id and re-reads
the catalog once; another disappearance refusal ends that open. A warming provider retains
bounded backoff without another catalog read. A stale route handle alone reopens the cached
provider, and requests are retried only when the stale handle proves non-delivery.
No verified provider counts as no routing answer. Multiple verified providers also count as
no answer, without opening either, and log the distinct diagnostic `routing_provider_ambiguous`.
If routing gives no answer at admission, including a timeout or malformed reply, broca can reuse
the account frozen by the session's immediately preceding `routed` or `unreachable` run. The
provider must match, the credential must still be listed and usable without sign-in, and that
run must not have ended on a credential refusal or an account limit whose reset is still ahead.
The new run records `unreachable` with no routing admission or reports. Without a usable previous
account the send is refused with transient `account_selection_refused`, to be sent again after
five seconds. Routing's own refusal is never
overridden.

Broca declares `decision_accounts_only` in `role.describe`. A run with a caller's
`route_decision_id` sends model requests only on accounts Routing granted for that run and
decision, including an account that Routing granted through a continuation. Without a usable
grant the send follows the existing Routing-unavailable policy; it never uses the previous run's
account or a local pick. An unstarted grant must still be valid when the run starts. A recorded
grant remains usable for its started run, including across pauses and restarts, unless Routing
refuses it, replaces it, or the account fails. Routing's shared-pin lease tracks whether the
admission is live for affinity; it is not a request deadline for a run that already started.
Cache refreshes repeat the source run's request and are skipped if its granted account cannot be verified.
Side questions are independent operations with their own account and spending admission.

#### What broca advertises to routing

Broca's HELLO `routing/v1` slot declares one harness, `broca`, with `output_cap`.
`role.describe {"serves": true}` returns its current provider and model lists, including ChatGPT
logins (`openai`). Models that take no chat, such as models for live calls, are left out. OpenAI
and Anthropic API keys use the vault's `openai-platform` and
`anthropic-platform` account provider ids. OpenCode Zen routes are not placed on broca.

Broca reads the loaded catalog and its own vault listing for this answer. If it cannot give a
harness's complete list yet, it omits that harness rather than claiming it serves nothing.
Routing uses the lists, usable vault logins and the catalog's model login facts to place routes.
An unresolved URL template in a catalog row excludes that model from its direct provider's
list, except for the `${CLOUDFLARE_ACCOUNT_ID}` account path segment on Workers AI chat routes.
The run's vault credential must supply a valid account id for that segment. A login or gateway
that supplies a separate endpoint can still serve the model. Discovery does not consider local
operator URL overrides; admission checks the URL it actually selects.
Other describe calls advertise the `serves` capability but do not return the lists.

This is a clean cut: deploy this build with routing 0.8.0 and the corresponding Thalamus build
in one restart window. An older routing reader requires the deleted runner `pairs` declaration.

## 2. Two consumer roles

- **Drivers** start or steer work and inject prompts.
- **Observers** read session content and watch it live.

A consumer can be both. The surface is **session-centric**: consumers address
*sessions*; a *run* is an episode.

## 3. Foundational model: a session is a LINEAGE OF RUNS (turns)

- **Session / lineage** — the durable conversation. One single-writer **lease** and one session
  in the session store, keyed `{project_root, harness, session}`.
  The storage root is resolved before acknowledging a session bind: an existing
  `(harness, session)` pair keeps its unique inventory root; a new scoped pair uses
  stamped `workdir`. A new pair without stamped workdir uses the fixed storage namespace
  `broca-unscoped-v1`, not a directory. The session's folders live in the state root's
  session store, at the inventory-assigned address. A stamp's `project_id` never
  keys a session. A pair with two inventory roots keeps the one its chat is stored under; with
  two stored chats, or none, it refuses `session_address_ambiguous` (permanent);
   Known pairs resolve immediately from positive inventory evidence even during repair.
   An absent pair waits on shared discovery readiness for at most 60 seconds; incomplete
   discovery then refuses `session_address_unavailable` (transient), never a guess. A chat
   whose head is damaged for good doesn't hold new pairs up (`docs/agent-data-inventory.md`).
   Its `detail.reason` distinguishes `wait_expired`, `migration_failed` and a remaining
   `gap_marker`, and `session_moving` while a move is bringing the pair's chat to this computer
   and its address isn't recorded here yet. Boot and on-demand repairs are single-flight and do not block serve
   startup. Existing-pair lookups use a read transaction; only absent pairs take the
   write lock, recheck discovery, and reserve a root before any actor or session opens.
   A stamped bind that reserves a new pair also records its stamp's owner and scope `ref`
   (not its epoch), in the same transaction. Until that session's first episode,
   `session.send` and `session.import` are admitted only over a route stamped with a scope of
   that owner and `ref`, at any epoch; any other send or import, and a later stamped bind
   under another owner or `ref`, is refused `scope_owner_mismatch` (`detail.kind`
   `first_principal`, `first` naming the reserving owner) before anything is written. Pairs
   reserved without a stamp, or before this record existed, keep the earlier rules.
  Wire binds carry only `harness` and `session` on subc-protocol 0.34. Broca declares
  `bind-no-project/v1` and ignores stray legacy bind project members. Project attribution
  comes only from the daemon's scope stamp (`workdir`, optional `project_id`), never
  the inbound connection. Scoped outgoing tool/catalog routes select the frozen scope;
  unscoped routes carry no folder. Compaction, hook and vault module-level routes are
  unscoped. Neither storage roots nor the namespace are sent as wire bind projects.
  Tool routes to the plan's compaction or step-transform providers bind the session's own
  harness and session; other tool modules bind `runner` with the unchanged session string.
  AFT (`module_id: aft`) additionally receives the real harness `broca` only when its daemon
  catalog manifest declares `scope-background-tasks/v1`, so background-command completion
  notices can address that session. The existing catalog snapshot supplies this decision;
  no entry, no readable snapshot, or no capability means `runner`, with no discovery call per
  route. If a stale snapshot permits `broca` but the target refuses that bind, Broca tries
  `runner` once. A successful fallback is remembered until the snapshot refreshes; if it
  fails too, the first refusal is returned unchanged. Transport/decoding failures and the
  daemon's own routing, scope and permission refusals do not trigger this fallback; temporary
  refusals retain their existing retry policy. Snapshots refresh after a route is invalidated
  because it is no longer live, or once when batch routing cannot resolve a provider; there
  is no timer. Each plan fetcher uses a separate catalog snapshot, shared by that admission's
  provider lookups. Existing routes keep their bind.
  Other harnesses still become `runner`; this exception changes neither the attested
  principal, the frozen scope, nor the session string.
  Keeping one `(harness, session)` bind pair per session at a provider relies on the session
  string being unique per consumer and provider, which every caller today satisfies
  (Core names each session with its own task id).
- **Run = one turn's loop execution** — a user message in → the agent loops until its
  response → a terminal. Each run begins with a `RunStart` record (input, frozen config,
  `origin` and `submission_id`). Runs **accumulate** in the session's records:
  `RunStart₁ …turn-1… RunEnd₁ RunStart₂ …turn-2… …`. **One ACTIVE run per
  lineage at a time** (lease-enforced); idle between runs. **Chosen: one run per turn.**
- **Runs in sequence:** only the **last** run is a resume target; all earlier runs are
  immutable conversation history. A `RunEnd` for run N ends run N, not the session. An idle
  `session.send` after a finished run starts a fresh run with its own `RunStart`, distinct from
  resuming the last unfinished one.
- **Conversation history** = the prefix across all closed episodes ⊕ the current episode.
- **Submission** = one prompt injection. PENDING (durably queued, retractable) → consumed
  into a run (the actor writes `RunStart{submission_id}`) → ACTIVE → TERMINAL.
- **Session coordinator** (§12) — the in-process lineage owner that drains the durable
  queue and starts each run.
- **Fork** (future) — a separate lineage `SeededFrom` a parent; v4 lands the durable
  `origin` field (§18); the cross-lineage prefix read is deferred.

## 4. The wire surface

Unary reply frames larger than **4,194,304 bytes including the fixed 21-byte frame header** are
never sent: broca answers that correlated request with an error and keeps the connection open.
The 21-byte header is `subc-protocol` 0.32.4's `HEADER_LEN` (`src/lib.rs:417`), encoded by
`EnvelopeHeader::encode` (`src/lib.rs:714-725`). `session.read` and `run.result` use the typed
`reply_too_large` refusal when an indivisible message or group would cross that limit; other
unary replies use the transport adapter's generic oversize refusal. The codec's larger
`MAX_FRAME_BODY_LEN` is only an allocation ceiling, not the daemon's response-frame limit.

A TCP reset on either half instead ends the connection with the classified
`reset` serve cause, not a generic serve error. Sibling calls cannot survive an
RST: [RFC 9293 §3.10.7.4](https://www.rfc-editor.org/rfc/rfc9293.html#section-3.10.7.4)
requires outstanding SEND/RECEIVE operations to receive reset responses and moves
TCP to CLOSED. An unrelated write error remains a serve error.

broca has no spend-cap operations. `cap.install` and `spend.delta` were removed: a call to
either gets the ordinary `unknown_method` refusal and writes nothing. Budget enforcement
across sessions is not built (see SECURITY.md).

```
session.read { from_ordinal?, limit?, include_tools?, after_mid?, history_version?, max_bytes?,
                 include_originals?, include_rich_ui? }
    → { messages: [{ ordinal, mid, message, written_at?, rich_ui?,
                     tool_calls?: [{ tool_call_id, call_key?, dispatched_to?, indeterminate }] }],
        next_from_ordinal?, head?, incarnation, history_version, lineage_state,
        tools?: [{ name, description, input_schema, module? }], tools_run_id? }
                                                                      (OBSERVER; §15)

session.history { cursor?, from_mid?, before_mid?, from_ordinal?, before_ordinal?,
                  limit?, max_bytes?, media?, include_originals?, view?, form?, limits? }
    → { messages: [{ ordinal, mid, written_at, message | row, part_keys?, ... }],
        incarnation, history_version, older?, newer? }
session.output_refs { set_id, after? } → { records, next? }
session.output_ref_read { ref_id, offset, length } → { format, size, data }

session.head {} → { incarnation, history_version, first_ordinal?, last_ordinal?, cut?: { mid, digest, written_at },
                       head?, last_run_state?, updated_at?,
                       cache?: { last_sent_at_ms, ttl_ms?, expires_at_ms?, expiry_basis },
                       fallback?: { requested, answered, since_ms, until, until_ms?, category?, remaining_replies? },
                       title?, model?: { provider, model, variant? }, usage?,
                       sender?: { modes, interrupt, owner?: true }, last_run_rich_ui?,
                       last_run_reply_method?, plan_reply?: { reply_method?, turn_end_word },
                       sealed_formats?: { <store>: [name] } }
session.warm { lineage_id? } (owner only)
    → { request_body_sha256, warm_body_sha256, cache_read_tokens?, cache_write_tokens?,
        input_tokens?, ttl_ms, expires_at_ms, expiry_basis: "estimated" } (§4a)
run.result { run_id } → { run_id, state, usage, reason?, error?, final_message?: { ordinal, mid, text } }
run.tool_calls { run_id, after?, limit? }
    → { run_id, calls: [{ tool_call_id, call_key?, name, args, outcome,
                          result_bytes?, dispatched_to?, ordinal }], next? }
session.baseline {} → { state: "not_yet" | "ready", baseline? } (owner only)
role.describe { serves? } → the llm-runner/v1 major, ops, capabilities, max_bytes, and the live serves lists only on `serves: true`

session.subscribe { from?: "start" | "live" | cursor, lanes?: ["control"] | ["control", "display"] } (dedicated route; §9)
    → stream of events (control reliable+replayable, display live+lossy); see §7,§8,§16

    session.send { session, prompt, system?, send_id?, session_class?, retention?, cache?, model?, tool_providers?, stop_when?, seed_from?, context_management?, delivery?, conversation_key?, title? }
    title?: 1-200 Unicode scalar values, not blank, no control characters; else invalid_params {field: "title"}
    account_route?: {provider: nonempty string, model: nonempty string}, no other members;
        accepted for the listed routed_accounts methods only. These are the routing select
        answer's names for account admission, not the model-call names. Frozen per run:
        joining omission inherits, an explicit different route refuses invalid_params
        {field: "account_route"} before any write. An independently queued run freezes its
        own route. Malformed or unsupported account_route also refuses before any write.
    → { state: "active" | "pending" | "finished", run_id?, submission_id?, reason?, baseline? } (DRIVER; §11)

session.retract { session, submission_id }
    → "retracted" | "already_started" | "not_pending" (§11)
    Any other params member (for example the caller's own send_id) refuses invalid_params:
    a retract names only the submission id broca returned.

session.promote { send_id, request_id }
    → { outcome: "promoted" | "delivered" | "not_queued" }
    | { outcome: "not_promoted", reason: "no_active_run" } (§11)
    Declared as `send_promote`. Another member, or a malformed one, refuses invalid_params naming it.

run.cancel { run_id, at?: "now" | "step_boundary", reason?: string } → "ack" | "not_active" (§13)

session.stop_all { request_id, run_id? }
    → { providers: [{ provider, outcome: "answered" | "no_answer" | "not_declared" | "unreachable",
                      items?, more? }], runner: { items } } (§13.1)
    Declared as `stop_all`. Another member, or a malformed one, refuses invalid_params naming it.

run.status { run_id | session }
    auth_selection?: credential id exactly as frozen at admission (also on run.result); omitted, never empty, when none was frozen or its config is not cheaply readable; never re-derived from current routing.
send.status { send_id }
    → { state, run_id?, step?, last_error?, head: cursor, title?, usage } (state enum §14)
```

`session.fork_ask` cleans part numbers from returned answers, including repeats, if the base run
was set to render them and was not in final-text structured-output mode. Forks prepared before
this rule still return the original text, and follow-up asks always carry the model's original text.

A side question (`session.fork_ask`) runs only on the account the chat's request went to, because the
provider's prompt cache is there. While routing holds that account, the question is refused as
`fork_account_held`. If routing named a time, the refusal's `detail` says how long to wait before
asking again: `retry_after_s` in whole seconds and `retry_after_secs` with the same number, named as
in a refused send. The `message` says it in words. Without a time from routing, both are absent.

`session.history` follows llm-runner §4.6 and §4.7 (`host_history`, `history_display`):
absent `form` serves raw entries; `form: "display"` serves canonical rows with optional
UTF-8 tool-payload `limits`. Newest pages and `before_*` seeks page backward; `from_*`
seeks page forward. Entries are always oldest first, and opaque `older`/`newer` cursors
are bound to the session's incarnation and history version. Ordinals start at one;
normal appends keep the version, while destructive recovery advances it before serving history.
A backward page is read from its newest end, as far as the largest reply has room. Older entries
within its `limit` that don't fit are not looked at. An entry that can't be served, such as one too
large for any reply (`reply_too_large`), therefore refuses the page that reaches back to it, and the
newer entries are served until then.
If the legacy `session.read` timestamp derivation has no creation time, history refuses the whole page with
`history_unrepresentable`, class `permanent`, and `detail: {ordinal, field}` naming
the first unrepresentable row and `written_at`. It never substitutes an
invented value or returns a partial page. Raw `session.read` remains the recovery path.
Compaction logs materialize creation times using the preceding entry's time, or zero for an
untimed prefix; later appends cannot change a time already served.
Under llm-runner 0.6.13 §4.7, assistant rows carry their recorded producing model.
Imported or adopted messages without one omit `model` (unknown); the projection
never guesses or copies the session's current model. Messages written by a run keep theirs.
Display rows alone expose the output-reference descriptors from §9.13: the reply
set on `row.output_refs`, and each opted-in call's set on its tool-call part. A reply that came
along when its chat moved here has none.
A reply's row has none of them while a reference in it leads into an earlier part of the chat that
can't be read; `session.output_refs` then refuses that reply's set as `sealed_part_unreadable`.
An output that an import or a move brought resolves like the session's own, by the number that the
request behind the reply showed. A number that this request's compaction view hid is `unknown_tag`.
Default `session.read`, `run.status`, stored messages and subscribe bytes are unchanged.

Read-entry `written_at` is an optional Unix-millisecond time in the **entry envelope**, never
inside the opaque `message`. It is part of default reads, with no request opt-in. New input
and steers record admission time; a completed assistant records the end of its successful model
attempt, before post-assistant hooks. Existing records are not rewritten: reads expose only
recorded admission or
successful-attempt times, and tool results' recorded finish times. Unknown times stay absent,
never zero.

`session.head.first_ordinal` is the first entry the applied compaction marker keeps for the
model. `cut` identifies the entry just before it, using that entry's compaction digest and
Unix-millisecond creation time. Without a marker for the applied view, a nonempty chat reports
`first_ordinal: 1` and omits `cut`. Ordinary reads still start at 1 on compacted chats.
After a move, `cut` can name the last message of the chat's earlier parts. While that part can't be
read, the head reports no cut, and the next request tries again. The head in a release's
`revision_changed` refusal names such a cut only if a head has read that message before.

`session.head.model` is the latest recorded next-send selection. Broca declares the
`head_selection` capability group in `role.describe`; it lets an admitted creating plan or
durably accepted refresh select
`plan.model: {provider, model, variant?, service_tier?}`. A changed choice appears on head
immediately, regardless of when the refresh applies its text or tools. An absent model member
leaves the selection alone; a present model's omitted tier means standard. Top-level
`session.head.service_tier` reports the non-standard default; absence means standard.

Broca declares `head_fallback`: `session.head.fallback` says that the next reply is due to go
to a refusal round's answering model. The two model ids are provider-qualified. `since_ms` is
the original recorded refusal time. `until: "idle"` carries the idle deadline in `until_ms`;
`until: "probe"` describes an older round with a reply count but no recorded idle clock. The
head tests the deadline when read, even if the session has not changed. It omits a spent round or
one whose recorded account no longer matches. It does not ask routing about a future send: if
the account isn't decided yet, a known round stays visible unless a move or sign-out is known.
Provider handoffs that do not start a round are visible on reply entries, not in the head.

A run-starting send's own model wins over that recorded selection. Its tier is its explicit
`service_tier`, otherwise the latest recorded selection's default, otherwise standard. A send's
own model or tier applies only to its run and does not change the recorded next-run choice.
A queued send that named no model takes the selection that holds when its run starts, with its
variant and default tier, whatever was selected when it was accepted.
Broca has no separate host model picker or host-switch path. Joining sends retain the running
run's model and fixed tier. Sessions with no plan selection keep the legacy joining-only
model omission rule. Unsupported plan models (including unavailable provider sign-in)
refuse `invalid_params` with `{field:"plan.model", reason:"unsupported_model"}`; unsupported
plan tiers name `plan.model.service_tier` with reason `unsupported_tier`. A creating send that
needs a vault credential listing the vault hasn't answered yet is refused with retryable
`transient` instead. These checks are read-only and precede acceptance and writes. The selection
is recovered from the creating `RunStart`'s manifest and later accepted refreshes, not from a
run's applied tier or a refetch of the original plan.

`usage`, behind the `session_usage` group, is incremental durable session spend with
`since` naming the first counted run. Its selection keys, first-use ordering and lower-bound
totals are exactly run usage's: a field no counted step reported is absent; unreported steps
are counted, not silently treated as measured zeros. `reasoning_tokens` is already included in
`output_tokens`, not an additional charge; the session and run totals preserve that breakdown
without adding it again.

`sender`, behind `head_sender`, reports
the attested caller's own effective grant, using send admission's owner and plan checks. Owners
receive all supported modes and interruption; named senders receive `idle_start` and interruption
only when their entries grant them. An absent sender means no grant. `incarnation` is the UUID v4
minted with the session and kept in its head, preserved by restart and move. A session that
has never been written reads `"unwritten"`; a read never mints one.

Sessions recorded before attested owners were stamped, and direct or unverified sessions, retain
their pre-existing unrestricted admission: any attested caller is admitted as owner. Head therefore
reports the full owner grant to those callers too; reporting absence would incorrectly deny the
permission the next send actually has. This does not tighten or otherwise change legacy admission.
Flow sessions recorded without `agent_id_frozen` retain their historical admission that ignores `agent_id`; new flow freezes compare it, including absence.
After a rollback, an older build cannot send to a flow session created with an `agent_id` and does not enforce the absence freeze on new flow sessions; existing flow sessions are unaffected.

Tool and step-transform plan items may omit `preset`. Broca preserves the omission
on catalog and declaration calls; it never substitutes an empty string. Compaction
items require a string `preset` at admission, before any write. Frozen legacy compaction
items may still omit it and make no provider calls. An explicit
`"worker"` tool preset still requires scope. A runner declaring `system_text_default` also accepts
a preset-less system-text item, but forwards it only when that provider's daemon catalog entry
declares `system-text-default/v1`. Otherwise admission refuses `system_text_preset_required`
with the provider named, before forwarding or writing. The resolved text is frozen at admission,
just like preset-selected text. A preset-less step declaration refused by its provider keeps the provider's code,
message and field; it does not invent a `preset_missing` difference for a nonexistent name.

### Health counters and per-request diagnostics

`health.check` adds `bus_unreachable` to its degradation detail after 60 seconds of failed
connection attempts and removes that reason on the next successful connection. A credential
issue failure or an authorization refusal that prevents connecting counts; an intentional
close does not. This covers the NATS link shared by event publishing and the `m_broca`
compaction consumer, not the late-results feed, which uses provider routes over SUBC.

`health.check.metrics.tool_routes` is an in-memory census of the shared tool-provider route
cache. It reports `open_session_actors`, `cached_routes`, `cached_routes_per_provider`,
`oldest_route_idle_secs` (null for an empty cache), `routes_for_closed_sessions` (normally zero),
`goodbye_failures_since_boot`, `pending_goodbyes`, `goodbye_retry_overflows_since_boot` and
`goodbye_giveups_since_boot`. Idle age is time since a route was last
acquired for a batch or warm bind, not time since the last provider frame. Close failures count
failed or timed-out enqueue attempts, including retries; a successful enqueue is not a remote
acknowledgement. Failed closes retry independently of tool calls, even after the actor's bounded
close waiter ends. Session teardown and congested late/abandoned opens share one cleanup queue
per consumer connection. It holds at most 1,024 distinct route identities; overflow is counted and
warned. Duplicate close requests can allocate additional waiters, so this identity cap is not a
bound on total cleanup heap or task allocation.
Entries expire after 30 seconds with one give-up WARN and an increment to
`goodbye_giveups_since_boot`. Retry passes run in parallel with one shared five-second budget,
with a one-second pause between passes, shortened to the earliest pending expiry. Connection loss
synchronously removes entries for the lost connection generation and rejects later cleanup
enqueues for that generation;
cleanup tasks do not retain the connection owner. A give-up is not a remote acknowledgement:
it stops local retries, and the daemon may retain that channel until the connection ends.
No session names, project paths, prompts or tool arguments appear in this
block. `open_actor_reasons` counts non-exclusive hold reasons observed at each actor-loop turn:
active runs, held calls (or unknown held state), live subscribers, manual/source warming, pending
work/cancellation, withdrawals and startup recovery. Actors with no observed hold are counted
under `idle_ttl`; asynchronous holder changes become visible on the next actor turn, at latest
its ordinary idle tick. A paused held episode alone does not prevent idle-close.
Session-close INFO records use the hashed session address, provider module ids, successful
Goodbye count and failure count; each failed or timed-out Goodbye also emits a WARN.

`health.check` includes `metrics.management_ops`, a process-lifetime counter for every
request/response operation in the management manifest and the `session.subscribe` stream. The
object always contains every operation at zero or above; counts reset when broca restarts. A
request increments after authorization and migration checks, even when its parameters or handler
later return an error. Authorization and migration refusals are not counted. The existing
`session_reads` and `actor_opens` counters remain available with their existing meanings.

`health.check.metrics.views_over_cap` counts the views of closed sessions broca loaded and didn't
keep because each alone was larger than the view cache's byte cap (96 MiB, counted by walking
each view); each read of such a session while it is closed loads it again. `memory.report` gives
the same count for its process under `closed_session_views.views_over_cap`, and each such view
logs one INFO line with the session address and its counted size. Counts reset on restart.

At most two whole closed-session view builds can run at once in the process. An actor that
delegates a read to the stored view shares these slots; live writer work and in-memory transfer
checks do not. A read joining an existing load of the same view does not take a slot.
`memory.report.closed_session_views` shows the process-wide `loads_in_flight`, `loads_waiting`,
and `longest_load_wait_ms`, the longest finished or cancelled slot wait since restart. A wait
over one second logs the session address and the reason for the load. The slot is released once
a view is built, so these counts do not include readers holding completed views.

`health.check.metrics.usage_observe` reports best-effort raw quota forwarding to insula:
`rows_sent` and `batches_sent` count rows and batches handed to the management transport
(not insula's accepted readings), `transport_failures` counts failed, refused, timed-out or
malformed batch replies, `rows_dropped` counts oversized rows or queue overflow/contention,
and `ignored` counts insula's `ignored[].reason` values. Counts reset on restart.
Only Anthropic `oauth` and OpenAI `chatgpt` runs with a frozen vault-resolved credential id
participate. The account, when present, is the run's frozen vault-returned account reference.
Broca forwards unified Claude headers and allowlisted Codex headers/raw `codex.rate_limits`
JSON, without interpreting quota values. The per-conversation `x-codex-turn-state` token
is never forwarded. No observation enters the session's records, rendering or billing lanes.

The always-on sender uses a management route to `insula` without a project scope, with the same attested
consumer connection as routing. Every 30 seconds it takes all pending readings and sends
one `usage.observe` batch, once, with a five-second budget and no retries. Each
`(credentialId, provider, headers-or-frame)` holds only its newest observation (the latest
received wins equal timestamps). At most 128 keys are pending; rows must serialize to less
than 16 KiB. New keys at capacity, oversized rows, unrepresentable non-UTF-8 headers and
rows arriving while the queue is locked are dropped and counted. Provider requests never
wait for the queue lock or insula IO. A failed batch is discarded, not requeued.

`health.check.metrics.session_readers` is a process-wide, in-memory census of authorized
read attempts, separate from the legacy numeric `metrics.session_reads`. Its `entries` array
contains `{principal, op, owner, count, last_ms}` for `session.read`, `session.history`,
`session.head`, `session.subscribe`, `run.status`, `run.admission`, `run.result`, `run.tool_calls`, `send.status`,
`session.send_status` and `session.media_read`. Authorization and migration refusals are excluded;
later parameter or handler errors still count. Subscriptions count once when opened, not once per frame.
The principal is rendered from the daemon's route stamp (`reserved:<module_id>`, `direct`,
`unverified`, or the existing principal type's other rendering); a bind from an older daemon
with no stamp is named `unattested`. Request parameters cannot change that attribution.
`owner` is true for the recorded first sender or scope owner, false for other callers, and
null when ordinary requests have not yet loaded ownership into the cache. Unknown reads
retain their own keys rather than being reclassified later. Telemetry never reads storage
or opens an actor to discover ownership. The key is `(principal, op, owner)` with at most 256
distinct keys; attempts introducing further keys increment `overflow`, while existing keys
continue counting. Counts, `overflow` and the epoch-millisecond `last_ms` values reset on
restart; `since_ms` is the daemon's process-start coverage timestamp. No census is written
to a log or store.

Sessions kept in the new session storage are encrypted unless they were created plain. The root
`broca.jsonc` setting `"session_storage": {"encryption": "off"}` makes the sessions created from
then on plain: stored without encryption, with an unkeyed check that catches damage but not a
deliberate edit, and served without the deployment key. `"on"` (the default) creates encrypted
sessions. A session keeps the mode it was created in, so changing the setting leaves existing
sessions as they are, and a deployment can hold both kinds.

broca loads every deployment key in its scoped vault listing that it can read. Each static
record is `opaque:broca-deployment:<key_id>` and holds 32 bytes as 64 lowercase hex characters.
Grant `reserved:broca` exact `read` on each record; the value is read with `credential.get_scoped`.
For new encrypted data, including new sessions and newly stored setup parts, broca uses the
lowest-numbered readable key in its scoped vault listing. It switches without restarting when
a lower key becomes readable. Rotation adds a record under a new id and never rewrites one.
Existing data stays locked with its original key.

Startup never waits for or fails on a key. When no key is available for new encrypted data, or
a session's key hasn't loaded, broca refuses the open with `open_failed`, class `transient`, and
a reason starting `key_unavailable:`. broca retries key reads with backoff and checks for new grants
on listing refresh, so a grant can make existing sessions available without a restart. Plain
sessions do not need a key. Key values stay in memory only and logs name only their ids.
`health.check.metrics.store` reports `{key_id, loaded, new_sessions, phases}`. `key_id` names the
pinned or automatically selected key for new encrypted data; `loaded` says whether that key is
available. With no pinned or readable key, `key_id` is `null` and `loaded` is `false`.
`new_sessions` is `"encrypted"` or `"plain"`.

`phases` reports process-lifetime monotonic timings for `open`, `append`, `sync`, `seal`,
`media_wait`, `run_prepare`, `request_prepare`, `media_fold`, `read`, `entries_page`, `collection`
and `collection_sweep`. Each has `{count, total_us, max_us, last_us}`, initially zero. An elapsed
duration smaller than one microsecond is reported as one; snapshots read independent relaxed
atomics, so concurrent completions can be partially reflected. Counts include failed operations
that entered a measured phase. `sync` measures the local log's disk barrier separately from
append; memory backends have no disk barrier. `run_prepare` runs from a run's start to the
preparation of its first request, without the questions the run asks the tool plane.
`request_prepare` ends at the run loop's final
`CallOptions` handoff, excludes its media wait, and does not include provider rendering or
transport. `seal` also sums `transcript_records`, `ledger_records`, `kept_records`,
`transcript_bytes`, `ledger_bytes`, `index_entries`, `merged_entries` and `forced_merges` from
successful seals. These metrics are never stored and reset on restart. Without a published
new-storage slot, `metrics.store` remains null.

A phase exceeding its budget emits one WARN on `session_storage`, with `phase`, `elapsed_us`,
`elapsed_ms` and the hashed session address (absent for a whole sweep). Budgets are open/seal
500 ms, sync 100 ms, run and request preparation 50 ms, media fold 1 s, read/entries page 200 ms and
collection/sweep 1 s. Append and media wait have counters but no slow-line policy. Normal phases
emit no lines.

The line also says where the time went. `spent_ms` lists what took a millisecond or more, longest
first, such as `folder_sync=57012 mkdir=40 other=12`: file operations by kind (`file_open`, `read`,
`write`, `file_sync`, `folder_sync`, `mkdir`, `rename`, `remove`, `list`, `lookup`), waits for a
lock (`fence_lock`, `log_lock`, `folder_lock`) or for a place to load a stored session
(`read_slot`), and `decode`, `recovery`, `feature_floor` and `expiry_markers`. A step inside
another counts for itself only. `suspended` is the time the task waited for another task or for its
turn on a thread, and `other` is what no step covers. `cpu_ms` is the processor time of the
thread and `major_faults` the page faults that read from disk (of the whole process on macOS, absent
on Windows); both are absent when the phase was suspended in between. A long `other` with little
`cpu_ms` waited for memory or for the processor.

### Repetition warnings

Fresh admissions freeze `repetition_after_input` in the render config: repetition warnings start
at each run's first model answer, not at assistant messages supplied as its input. A seeded import
with no model steps therefore adds no warning. Configs without the flag retain the previous
boundary, including on resume and offline request reconstruction; recorded request bytes are not
retroactively corrected. The conversation checkpoint may retain a derived, optional first-answer
ordinal, which older readers ignore. Older checkpoints use each message's entry facts to distinguish
model answers from caller-supplied input when available; when neither attribution nor the original
input boundary survives, rendering keeps the legacy
boundary and logs a warning naming the session rather than refusing the run.

### Per-request debug records

To see one debug record per served operation, add a `CK_LOG` value to broca's module environment
in `subc.jsonc`:

```json
{
  "modules": {
    "broca": {
      "env": {
        "CK_LOG": "info,broca.requests=debug"
      }
    }
  }
}
```

The root remains at `info`; only the `broca.requests` component is raised to `debug`. Each record
names the operation and the session string from the route bind, reports `actor_opened` as true only
when this request successfully opened a new actor, and gives elapsed microseconds. Request
parameters are not logged. Broca reads `CK_LOG` when its logger starts and does not reload the
filter, so restart the broca module after changing this setting; reloading configuration alone is
not enough.

The `llm-runner/v1` role ops (`role.describe`, `session.head`, `run.result`, `run.tool_calls`,
`session.baseline`) and the newer `session.read` members follow commons
`cortexkit-role-llm-runner/CONTRACT.md`. In broca's terms:

- `after_mid` continues at the supplied `history_version`. A mismatching version refuses
  `history_changed`; an unknown mid at the current version refuses `unknown_mid`. The old
  `lineage_id` input is accepted and discarded, not used to select history. Other unknown
  members and cursor misuse refuse `invalid_params` with `detail.field`.
- A transcript page is also capped by bytes, measured over the complete serialized reply body
  (default and maximum **3 MiB / 3,145,728 bytes**). Larger `max_bytes` requests are capped to
  that maximum. Messages and late approvals share the budget, including tools, attribution,
  head fields and continuation cursors. A single message and a late entry remain whole when they
  exceed the page target, but a complete encoded frame that exceeds the transport limit is refused
  as `reply_too_large` with the role detail `{bytes, limit, subject}`. A raw page names its
  indivisible message as `subject: {kind: "message", session, ordinal}`; a model-view page names the
  source entry as `subject: {kind: "model_group", source}`, where `source` is the published
  `EntrySource` (`message` or `replacement`). Message content is never included. Model-view pages
  use the same target and keep replacement groups and insertion/anchor groups whole. Source-less
  metadata overflow uses the adapter's generic `response_too_large` refusal because there is no
  message or model entry to name.
- `tool_calls[].call_key` preserves a recorded consent-preparation or dispatch key. Without
  such a key, a native call uses `<lineage_id>:<wal_seq>` of its own `ToolIntent` record, or of
  its outcome record when it never dispatched.
  Calls sharing a model ID still have distinct per-occurrence anchors. Imported calls and
  results synthesized into one run's input remain keyless: their shared input record cannot
  identify each call uniquely. `dispatched_to` remains the dispatch intent's recorded module,
  absent for calls never dispatched and for historical intents without that observation.
  The same durable key is served on call, read, display and live facts before and after restart.
- Every known run's `run.status` and `run.result` carry `usage` from completed `StepEnd` and
  billed `StepRefused` records, including while the run is
  active. It always has
  `steps` and `unreported_steps`; a run with no completed step reports exactly
  `{"steps":0,"unreported_steps":0,"by_model":[]}`. A step is unreported only if **all five** token
  measurements are absent; a partial report or an explicit zero is reported.
  The optional totals `input_tokens`, `cached_input_tokens`, `cache_write_tokens`,
  `output_tokens` and `reasoning_tokens` sum only reported contributions, staying absent
  until a step reports that measurement. Partial totals are lower bounds, not estimates.
  Input is fresh input only, summed across serving iterations when a step uses more than
  one model; reasoning is already included in output, never added to it.
  `by_model` is always present and empty until a step completes; then it lists contributions
  in first-seen order for each `{provider, model, variant?}`. Ordinary calls use the frozen
  episode model/variant; routed calls use their fallback model, and server handoffs use
  each provider-reported iteration model without an episode variant. When iterations are
  present, `steps` counts billed serving iterations rather than durable runner steps,
  and each iteration's measurements replace the last-iteration-only top-level counters.
  Each entry carries the same counters and optional token totals. An unnamed variant is
  omitted, never an empty string; each entry contributes to the run totals, including
  unreported steps. These counters and the model breakdown do not change subscriber
  `step_finished` / `run_finished` usage units or the record format.
  An optional `generation` list groups measured model calls by `{model, service_tier?, speed?}`
  in first-measured order. Each entry has `model_calls`, `output_tokens`,
  `sent_to_last_content_ms` and `first_to_last_content_ms`: both durations and the token total
  cover the same final attempts with reported output tokens and timestamps ordered
  `sent_at_ms <= first_content_at_ms <= last_content_at_ms`. Durations are sums of `last - sent`
  and `last - first`; they exclude tool time, failed retries and post-content bookkeeping.
  `reasoning_tokens` is included only when every counted call reports it, and is already part of
  output. Tier and speed are provider-reported facts, omitted when absent. Served models use the
  billing attribution; mixed-model calls are excluded because the log has no per-model timing
  split. Missing or reversed timestamps and unreported output tokens produce no sample, not zero.
  Empty groups and an entirely unmeasured `generation` member are omitted; older logs remain
  unmeasured. These client-side decoded-content intervals measure observed delivery, not the
  provider's internal token-generation clock.
- `run.result`'s `final_message.text` joins the final assistant message's text parts with
  nothing inserted, leaving reasoning out; a completed run with no text answers `""`.
  It is not paged and is not subject to `session.read.max_bytes`; when its complete encoded frame
  exceeds the transport limit, broca refuses `reply_too_large` and names the final message by
  session and ordinal without including its content. A run result without a final message uses
  the generic `response_too_large` refusal if its metadata alone cannot fit.
- `run.tool_calls` pages the run's durable calls in dispatch order. Every call in a
  batch has the `ordinal` of the assistant message that requested it, which is also
  the `session.read` ordinal. The assistant message is followed by one tool-role
  message at `ordinal + 1` containing all results in the order the calls were planned
  when the batch started (the same positions as the assistant message's tool-call
  blocks), even if calls completed in another order. Match calls to results by
  position in those messages: `tool_call_id` is a model display id and may repeat,
  while the per-call `call_key` identifies each prepared or dispatched call. A steer
  user message, when present, comes after the tool-result message.
  `limit` is capped to the
  transcript-read maximum (absent means its default; zero is `invalid_params` naming `limit`);
  `after` is an opaque continuation returned as `next`, and an unknown cursor is refused naming
  `after`. Pages share `session.read`'s 3 MiB serialized-body cap. A call's arguments stay whole:
  one call larger than that page target is served alone, while a complete frame larger than
  4,194,304 bytes is refused as `reply_too_large` with `subject: {kind: "tool_call", run_id,
  tool_call_id, call_key?}`. The answer includes only `result_bytes`, the byte length of the
  stored tool-result encoding; result content is never returned. Calls with a durable intent but
  no result read as `indeterminate`, not as a failed zero-byte result.
  If a step ends `length` inside a tool call, that call is refused with reason
  `arguments_incomplete`. The model receives: "Tool call `<name>` was not run: the reply hit
  the output limit before its arguments were complete. Re-issue it with complete arguments,
  and split large payloads into smaller calls." Complete calls in the same step run as usual.
  On the third consecutive `length` step with calls, none of that step's calls run and the run
  ends in a permanent `output_limit` error. A non-`length` finish resets the count; a `length`
  finish without calls is a truncated final reply.
  The model gets one note when it repeats the same tool and canonical arguments three times
  in a row. Broca stops with a permanent `tool_loop` error instead of dispatching the 20th such
  call if the previous 19 settled results were identical. A different result resets the stop
  count. Parallel sibling calls don't wait for one another; if the streak crosses 20 inside
  a parallel batch, broca checks it at the next batch boundary.
  A call that was refused before its tool ran is not a failure of the tool. That is a call a
  `pre_tool` hook refused (`pre_tool_denied`, `pre_tool_unavailable`), one the approval policy
  denied, and a held call its provider settled `not_started`, whatever the reason. Its result
  never gets a note, since every note suggests another way to the goal. It neither adds to nor
  clears the counts behind the notes about failures and unchanged results, so failures before
  and after it count together. It counts as before towards `tool_loop`. An unknown tool, invalid
  arguments, an unreachable tool and a provider's refusal of a call it received still count as
  failures. The mark is stored with the result and is on no page, entry, event, digest or move
  package; results stored before it existed keep the notes they were sent with.
- `session.baseline` and the admitting send's `baseline`: sessions are admitted without a fetch
  plan, so `items` is empty and `composition_digest` absent; `tool_names` are the first
  episode's tools; both generations are 0. The send reply carries it only when the session's
  first episode runs under the send's own run id, from what the session's actor holds; it
  reads nothing.
- `session.head`'s `updated_at`, for a retained session, is the durable activity that sets its
  expiry: lifecycle and send records advance it, but cache warms and other maintenance do not.
  Its `title` is the newest title a send recorded.
- A `steer` or `interrupt` into a session that has an episode takes every runner parameter it
  omits (`model` with its variant, `tool_choice`, `generation`, `stop_when`, `cache`, `budget`,
  `context_limit`, `work_class`) from the configuration saved for the session's last turn.
  The `context_limit` it takes is the one the latest
  episode's caller asked for, never the window that routing or the model list gave that episode:
  each run gets the window of its own model. Episodes recorded before 0.4.291 don't distinguish a
  caller's limit from the model's, so the next run inherits no context limit from them.
  An ordered delivery list inherits only if it
  contains a mode that can join an episode (`steer`, `tool_result`, or `turn_system`); an
  `idle_start`-only list takes defaults, like a plain queue send. A session with no episode
  has nothing to inherit: it requires `model` and takes defaults for other omitted runner
  parameters, even if the session already exists with no run. If the session's history cannot be
  read, a send needing it refuses with class `transient` rather than assuming the session has none. `tools` and `context_management` already inherit on
  omission for every send. Any other send must name `model`. When an inheriting send is
  queued behind a running turn, its recorded request carries the frozen model itself, so a
  build that does not know the inherited set still runs it on the session's model.
  The service tier follows the per-run rules below.

- Ordered delivery advertises `tool_result`, `turn_system`, `steer` and `idle_start` globally.
  A `turn_system` delivery requires a validated plan template and a legal position on the
  frozen provider route. Responses renders a `developer` input item in conversation order,
  never top-level `instructions`. Anthropic requires the provider's explicit
  `capability.mid_conversation_system` catalog fact and renders a persistent `system` message
  after a user turn or tool result, at the end of the request; it adds neither `clear_at` nor
  a beta header. An absent fact is unsupported, not an admission failure. Gemini and other
  unsupported routes skip to the next listed mode, or keep the send pending if none is
  possible. A stored system entry switched to an unsupported route renders as user text
  without changing the stored role, text or delivery mode.
- Only the start of a turn records a scope. So a message that can't start one, because its list
  has no `idle_start` or because it has expired, neither gives a session its scope nor reopens it
  at a later epoch: it is refused `scope_freeze_busy`, before a hook is asked and before anything
  is written. Without a run or a pause to name, the detail's `kind` is `queue_nonempty`. Once a
  turn has started under that scope, the same message is taken.

`role.describe` lists all supported sign-in methods in `routed_accounts`: `oauth`, `chatgpt`,
`apikey`, `antigravity` and `gateway`. Callers do not need to pin `auth.account` to use a pool.
Broca asks AI Model Routing to choose an account through `route.account_for`, even with one
eligible credential, and reports the run through `route.account_observe`. The exception is an
explicitly pinned API key as described below. A subscription or gateway pin without routing
hints or a decision limits the offer to the named account; routing still admits the run.
If broca cannot list the candidates, it refuses rather than using a static credential.

A provider's HTTP 429 alone does not trigger a switch. For a routed turn at a five-hour or
seven-day quota limit, broca can ask routing to continue on another account. This requires
the original routing decision and admission IDs and the identity of the account that hit the
limit. The new credential must match the provider and sign-in method. An empty credit balance
does not qualify for this retry.

For a listed method, `auth.pool` is sent as `route.account_for.pool`, and optional
`auth.credential_id` is sent only as `requested_account.credential_id`, a preference the router
may overrule. Either hint requires routing even with a single candidate. If the vault cannot
provide its candidate credential list, or routing answers `account_selection_disabled`, broca
refuses rather than using the configured default credential without honoring the hints.
A routing refusal reaches the caller with an outer code that says whether to wait:
`account_limit_exhausted` for an exhausted pool, a hold or unknown quota,
`account_selection_refused` for another refusal that may clear, and `account_selection_final`
for a permanent one (including every routing code broca does not know, and the hinted
`account_selection_disabled` refusal above), which waiting can't change. See the
[error class contract](error-class-contract.md).
Both hints are ignored for unlisted methods before request storage and identity comparison.
A strict `auth.account` pin cannot be combined with either hint for a listed method:
`invalid_params` names `auth.account` before storage or any routing request. Queued requests
retain their original hints across restart; a resumed run keeps its frozen credential/decision
and accepts no fresh auth pin. The repeat of a send whose run is paused for a sign-in carries
that send's `auth` again, because the same `send_id` with another `auth`, or with none, is refused
`send_id_reuse` naming `auth` and leaves the run paused. The repeated `auth` chooses nothing: the
run goes on with the credential it froze.

The static exception is an API-key send that explicitly pins `auth.account` and supplies no
pool, credential hint, account route or routing decision. That pin must name an exact eligible
vault row; if it is no longer listed, broca refuses permanently rather than using another key.
Other API-key sends ask routing with
`mode: "admit"` and load the answered `account.credential_id`, never the credential hint.
Broca validates that the answer declares method `apikey` and names an active, readable API key
in its own vault listing. Its `provider_ids` must contain the credential provider. If that list
is empty, the key's `serves` list must name exactly one provider known to the catalog, and
it must be the requested one. Broca offers those keys as candidates and refuses an
answer outside the offered account/credential pairs. A key's account id is the vault's
`account_id`, or its credential id when that metadata is absent. `run_finished` with the
admission id releases the routed key, just as for subscriptions.

For a run admitted by routing under any sign-in method, an uncleared
provider error classified at its source as `transient` reports one `transient_backoff` before
`run_finished`. The final model attempt's recorded outcome must be a failure, not a successful
or cancelled attempt.
Its stable event id is `<id>:backoff`, distinct from the release, and `retry_at_ms` is always
present: the final attempt's receipt time plus the structured provider retry delay
(`retry_after_secs`), or plus 5,000 ms when no delay is supplied. Broca never infers timing from
message text. A transient recovered by broca's own retries is not reported as backoff;
`account_limit_exhausted` and `credential_refused` keep their own paths and method rules.
The observation is sent only when the
router's `role.describe` declares `observe_backoff`. Discovery uses the management route's
capability cache, also used for `service_tier`, and refreshes when that route is reopened.
Broca uses `mode: "renew"` with `expected_pin` to renew the lease of a routed classification
batch, not for chat turns.

For a routed admission ending in `billing_exhausted`, `credit_insufficient`,
`account_not_entitled`, `usage_not_included`, `oauth_not_allowed_for_organization` or
`TOS_VIOLATION`, broca sends `credential_refused` before `run_finished`, blocking that credential
for every runner. The Anthropic code comes from HTTP 403 `permission_error` with
`error.details.error_code` saying the organization no longer allows OAuth. The Google code comes
from a Gemini or Code Assist `google.rpc.ErrorInfo` detail with reason `TOS_VIOLATION`, in an HTTP
error or a stream error. These policy refusals end the run without a sign-in pause, since sign-in
cannot restore access. A key also reports an unrecovered `auth_required` HTTP 401/403, including
an `AuthRequired` pause: the pause is preserved and sends no `run_finished`. That goes for a
provider's own API key (`apikey`) and for the key of a company's gateway (`gateway`), so a key that
the company withdrew isn't chosen for the next run.
Other OAuth and ChatGPT auth pauses send no credential refusal. The report
names `admission_id`, includes `credential_id` when known and `provider_code` verbatim when present,
and never includes `retry_at_ms`. It is sent only when the router declares
`observe_credential_refused` and its prerequisite `observe_backoff`; resettable account limits
and transient rate limits keep their existing reports.

When OpenCode Go (`opencode-go`) refuses an attempt with HTTP 410 and the structured
`error.type` `ModelDeprecated`, broca also sends `model_retired` after that attempt's own report
and before `run_finished`. Only that exact status and code on a request for an `opencode-go`
model counts. A body whose `error.code` or top-level `type` disagrees does not count, and neither
does any other status, code, provider or message. The report is sent only when the attempt went
to the model this run's own routing admission was asked for. A fallback model, a static pick, or
an earlier run's reused admission sends nothing. The report names `admission_id`, the `provider`
and `model` exactly as `route.account_for` named them (the account route's names when the run
has one), `provider_code: "ModelDeprecated"`, `status: 410` and the refusal's receipt time
`observed_at_ms`. Its stable event id is the attempt's with `:model_retired` appended. An optional
display-only `replacement` is included only when the message is exactly `Model <wire id> has
been deprecated. Use <model> instead.`, names the attempted wire model, and suggests a plain
model id. A message in that wording naming another model sends no report. The message itself
is never sent. The report goes out only when the router positively declares
`observe_model_retired` and its prerequisite `observe_backoff`. An undeclared, unreadable or
slow description sends nothing, and the attempt and end reports go out unchanged.

An exactly identified subscription spending or credit wall is instead reported through
`route.account_observe` as `account_limit_exhausted` with `limit_window: "credit"`.
Broca includes reset timing only when the provider supplied it; no reset is invented for a
top-up. A credit wall does not start an account-limit continuation, even with a retry hint.
Prepaid API-key balance refusals retain the `credential_refused` path above. Timed quotas
keep their existing window and reset evidence, and `route.report` has no `limit_window`.

Broca sends the effective `service_tier` on `route.account_for` only when the router's
`role.describe` declares `service_tier`. A tier-aware answer's `service_tier_chosen` must be a
known level, must be present for an explicit request, and cannot upgrade it. An unbound
admission may step down; broca applies that chosen level. A decision-bound non-standard request
must receive exactly its fixed level, not a second choice at a lower level. Legacy routers
receive no tier member and their absent chosen tier is not treated as confirmation of a
non-standard level. Broca does not report `service_tier_applied` or
`service_tier_served` to account routing.

#### Service-tier admission and reporting

broca declares `service_tier` and `role.describe.service_tiers`, and accepts only the abstract
`standard`, `fast` and `ultrafast` levels on `session.send`.

- A `queue` (also the default), `interrupt` or `idle_start` starts a new run. Its tier is the
  explicit choice on the send, then the latest recorded plan default at run start, then `standard`.
- A `steer` joining a run inherits its tier. A different explicit tier, even `standard`, is
  refused with `invalid_params`, detail `{field: "service_tier", reason: "run_tier_fixed"}`.
- A delivery list containing `steer`, `tool_result` or `turn_system` has the same check against
  the active run, even if it also lists `idle_start`. An omitted tier stays undecided until
  delivery. A waiting send with an explicit tier cannot join a later run at a different tier.

Unknown levels and unsupported routes refuse before a model call with detail
`{field: "service_tier", reason: "unsupported_tier"}`. An unsupported route names the
level and model. Fast renders OpenAI `priority`; ultrafast renders `ultrafast`.
ChatGPT sign-in routes (`openai_responses_chatgpt`) accept both levels without a priced mode:
account routing applies the plan's eligibility rules, but the reply does not reliably report
which tier was served.
On an API-key route, Fast and Ultrafast each require their own input and output prices.
If the route uses another provider's catalog entry, broca looks up prices on that entry
but keeps the original route for account selection. Discovery lists family support, not
model pricing or account eligibility.

For metered steps, broca estimates the reservation at the speed routing chose. For example,
if routing lowers Ultrafast to Fast, broca requests Fast and reserves at Fast prices.
A step counts as metered unless the vault's current listing says the sign-in it uses is
covered by a plan. A missing, unknown, invalidated or older-than-60-second answer counts as
metered, as does a plan answer whose `charge_basis_until_ms` has passed. Prices still come
from the catalog.
Resuming a run keeps the recorded speed. If its required prices are no longer available,
broca stops before sending with `service_tier_unavailable`, also between two attempts of one
request. This also applies after routing approves a choice of account. A step already waiting
for the Spending Tracker to approve its estimated cost, however, stays paused while broca
cannot rebuild that estimate. It does not switch levels.
Flex reserves at the Standard price, but only while the catalog also has a Flex price.

If the catalog has no Standard price for the model, broca can't estimate the step. To a Spending
Tracker that declares `budget-unpriced/v1` and `budget-unpriced-extend/v1` it says so: the step's
`budget.verdict` leaves `est_cost_nanos` out. Any other gets an estimate of 0. The two questions
have different ids, `<run id>:step-<n>:unpriced` and `<run id>:step-<n>`, so an id always stands
for one form. If the longer id would exceed the contract's 128 bytes, the initial estimate is 0.
The question that opens the run's hold buys nothing and always has an estimate of 0.

When bought-credit checks are enabled, a routing choice marked `paid_credits: true` is checked
before every model step, even without an existing hold. A change to paid credits on the same
sign-in starts a new charge; a covered step does not extend its hold. The estimate uses the
catalog's dated credit price for that request's model, service level, and prompt size, not the
plan's included rate or the API-key rate. If the credit price is unknown, the request omits the
estimate when the Tracker accepts unpriced steps; otherwise the same policy for an unpriced
API-key step applies. A cache refresh or side question is checked against its own recorded
choice and uses its own reservation. These checks are off by default.

While a step is waiting for approval, broca checks again at least once a minute while running
and when the chat reopens. It repeats the question with the same id. If a price needed for a
previously estimated step disappears, broca waits for the price instead of asking about a free
or partly priced step. A published zero still counts as a price. Once the price returns, the
Spending Tracker must still allow the step. The person can stop the turn while it waits.

When the estimate uses a separate count of reasoning tokens, those tokens are already part
of the output. Broca counts them once. For a retry, it needs either their own price or an
explicit catalog rule that bills them as output. In the latter case the output price must
cover the applicable service level and prompt size. A missing rule is not a price.

A refusal fallback is a second paid request: before broca sends one, it needs a price for its own
model and a reservation of its own (`<run id>:step-<n>:fallback-<k>`, on the run's hold, asked for
with `card: "never"`). Without either, the fallback is not sent and the model's refusal stands.

Tier-bearing queued sends retain the open `service_tier_level` string and require a reader
supporting `service-tier-queue/v1`, available since broca 0.3.298. The legacy closed
`service_tier_request` decoder stays for old render bundles; it does not gain abstract variants.

`run.status` and `run.result` can include `usage.service_tier_applied` (non-standard only) and
`usage.service_tier_served`. Served comes
only from provider statements, including an explicitly reported standard. Missing reports do
not vote; conflicting reports leave served absent, including after restart. Unmapped served
strings remain verbatim. For new ChatGPT sign-in attempts, the reply's `service_tier` echo
is not a report. It contributes no served tier to run usage, including `usage.generation`,
or to export facts; it does not change the applied tier or token counts.
The existing durable run/step records rebuild this projection;
there is no new durable usage accumulator. A compaction session sends `compaction.ride` with
cause `tier_change` before the first changed-tier request,
including a return to standard, and its next notice
carries the change event and non-standard condition. Unchanged tiers do not ride.

broca uses its own `route.account_for` / `route.account_observe` protocol for account routing.
Account requests carry the requested level only to tier-aware routers as described above;
observations still carry neither applied nor served tier. There is no second account-routing path.

#### Tool-name aliases

Provider adapters translate tool names only as needed for the provider’s name grammar, and
restore echoed names before dispatch. Stored tools and history keep their canonical names. An
older run that recorded operator-selected aliases remains readable, but cannot resume: the
runner cannot reproduce its original request names.

#### Session input-token cap

broca keeps no session input-token budget and does not declare `input_token_cap`. A send
carrying `budget.max_input_tokens` is refused `invalid_params` naming that field.

### 4a. `session.warm`

A provider caches a request's prefix for a fixed lifetime from when the request was sent. A
caller whose next round arrives later than that pays to write the whole prefix again. A warm
re-sends the session's most recent model request changed only so the provider generates nothing
(Anthropic: `max_tokens: 0`, no `stream`, no server-side `fallbacks` opt-in or its beta);
everything that shapes the cached prefix (system,
tools, messages, `cache_control` markers and their TTLs, adaptive thinking, effort, speed) is
byte-identical. The caller schedules and caps warms; broca performs each one exactly and reports
what it cost.

- **Who.** The session's owner. In a session that a local program started, that is this program
  alone; a module is refused `scope_owner_mismatch`, though it may cancel a run there. The
  `session.upload_*` operations follow the same rule, and also admit the modules listed under `senders`
  in the plan the session was started with.
- **Base.** While a run is generating, the exact bytes its in-flight attempt sent (their digest
  is the `request_body_sha256` that attempt's `model_attempt_finished` records). Otherwise the
  session's last request, rebuilt from its records and rendered from the frozen config; it is sent
  only if it renders to the digest its step recorded, else refused `warm_prefix_unavailable`. A
  running run is never a refusal.
- **Who may ask.** Only the session's owner, because a warm is a paid request on the session's
  account. Anybody else is refused `scope_owner_mismatch`, whatever state the session is in.
- **Refusals**, each decided before anything is sent and with a pinned golden body under
  `crates/broca-wire/tests/golden/warm_refusal.*.json` (`code` equals `detail.kind`):
  `lineage_changed`, `run_paused`, `account_walled` (the latest attempt hit
  `account_limit_exhausted` and `resets_at_ms` is still ahead), `warm_in_flight` (another warm
  of the session has not finished; one runs at a time), `account_changed` (the
  credential, read again as a run reads it, belongs to another account than the session froze),
  `no_step_yet`, `warm_unsupported` (any provider but first-party Anthropic; Bedrock Converse,
  which has no documented zero-output request; manual thinking, a forced `tool_choice` or a
  structured output format), `cache_expired` (the estimated expiry is unknown, or under 5 s
  away: a warm then would be a full cache write) and `warm_prefix_unavailable`. A warm that was
  sent and that the provider refused answers `warm_failed` with the provider's error.
- **Concurrency.** The session's actor only decides refusals and snapshots what the warm needs;
  the warm itself runs on its own task, so `run.cancel`, sends, steers and status for the
  session are never held behind a slow provider. Its completion comes back to the actor, which
  writes the record through the session's single writer and moves the clock; a warm finishing
  after the next run started is still recorded and billed under the run it re-sent.
- **Expiry.** The lifetime runs from the warmed request's send start; a successful warm restarts
  it at its own send start. `expiry_basis` is always `"estimated"`. The clock lives in memory, so
  after a restart it is unknown (and warms are refused `cache_expired`) until the session sends
  again.
- **Records.** Each warm writes one `Warmed` record (digests, usage, account, the raw
  `anthropic-ratelimit-unified-*` headers, expiry). `session.read` skips it; it is never a
  transcript message. Billing turns it into its own export fact marked `warm: true`, priced
  from its own usage. Absent usage stays absent. A failed warm never refreshes cache expiry.
- **Head and declaration.** `session.head.cache` reports the clock from memory, with no record
  scan. The admitting send's `baseline` and `session.baseline` carry `cache {ttl_ms,
  ttl_options_ms, read_refreshes_ttl, warm: "supported" | "unsupported", basis}`, every member
  absent when unknown; `basis` is `requested` when the session's cache request named the
  lifetime and `provider_default` when the provider's default applies.

A **subscribe cursor** is `{wal_seq, sub_index, incarnation, digest}`: the record's sequence
number, the unit's index within that record's projection, the log's incarnation, and a
16-hex-character identity of the record.
`subscribe`, `session.head.head` and `session.read.head` share this domain.
A cursor attach starts strictly after that unit, so `read → subscribe(from: head)` is a
gapless, duplicate-free handoff. `head` is absent when the log has no control unit.
Malformed `from` refuses `invalid_params` naming `from`; a parsed cursor with a missing or
different incarnation, a missing or different frame digest, an absent frame, or a
sub-index with no corresponding control unit refuses `cursor_expired` before any event. Position-only
wire cursors also expire. Normal restarts preserve cursors. Within the same log incarnation, a
cursor remains valid exactly when its record survives at the same sequence with the same
identity.
Missing or null `from`
means live. On either refusal, drop the cursor, reopen live, and read `session.head`.

The `broca-session --json-events subscribe` observer prints its last processed control
cursor in an `observed` event as an opaque string containing compact cursor JSON, alongside
the numeric `wal_seq` position. Pass the string unchanged as `subscribe --from-cursor
'<opaque cursor>'` to resume strictly after that control unit; a position-only `seq:index`
string is not a resume cursor. If no control event was delivered, both `cursor` and
`wal_seq` are null: there is no resume position, so use `subscribe --from start`.

Broca declares `notices`, with `read_display_facts`, `history_display` and `live_events`.
A notice delivered with a tool result is stored apart from the result and adds a `notices` list to its tool-result entry on opted-in reads and
to its display row, never a new transcript entry. Each fact names its stored result `part`,
carrying `call_key`, `send_id`, `sender`, exact `text` and `delivered_as: "tool_result"`.
That mode belongs to the notice fact, not the carrier: a notice never adds `delivered_as` to
the carrying transcript message, and message ordinals and mids are unchanged.
The corresponding `notice_delivered` live event names the same result and carrying call.
Carriers serve only the tool's own output on default and opt-in reads, raw and
display history, compaction entries and subscribe frames. The shared renderer adds the
recorded ride only when constructing model input; model request bytes do not change.
A delivery recorded before notices were stored apart keeps its joined read/history output and emits
neither a notice fact nor a notice event. Its subscribe result and compaction entry still
contain only the tool's own output, without riding text. Compaction's separate `delivered`
list retains the recorded send text and attribution.
An unkeyed send's notices name the submission ID broca's reply gave that send; client-supplied
send IDs take precedence, and a colliding minted notice ID is not reported.
A replay that cannot check earlier client-supplied send IDs refuses with
`notice_send_keys_unavailable`, rather than silently omitting notices or assuming
that generated submission IDs are unique.
Neither fact enters a checksum or changes `history_version`. Default reads omit them.
With `include_display_facts`, `sender` is served beside `mid` when recorded send attribution
names a module; raw history also serves that field. Absence does not identify a human
or disprove a sender.
Broca also declares `send_ids`: those module-send entries carry their caller's `send_id`
beside `sender`, or the returned `submission_id` for an unkeyed queued send. A direct
unkeyed send or steer that returned no submission id has none. These facts never enter
message bodies, content digests or `history_version`, and default reads omit them.
An unkeyed ordered `idle_start` admitted while idle also omits the field; if admission
failed transiently and answered pending before a later drain, that send serves no `send_id`
though its reply carried one, because the recorded facts cannot distinguish those replies.
Historical ids are recovered only from exact stored send receipts. Older imports that
discarded the source id, and converted steers without a stored send id, remain unknown
and omit the field. Builds before `dabddee12` wrote converted steer receipts one record
early; even an apparently valid reference can name an adjacent steer, so reads cannot
prove those ids from the receipts alone.
Broca does not declare `sender_attribution` and serves no `provider_executed` flags:
it stores no tools that a model provider executed internally.

`session.send.system` is an OPTIONAL leading `Role::System` message for the turn: one
byte-exact text block, delivered role-scoped before the user prompt; absent, empty, or
whitespace-only means no system message.

Both `send.status` and `session.send_status` are served as names for the same operation.
`send.status {send_id}` reads that send's durable fate and answers the same reply bytes as
an identical re-send, including its baseline and final delivery receipt. An auth-paused send
instead reports its current durable pause and reason; an explicit re-send still re-drives
that run's authentication. It never admits,
delivers or re-queues work, does not update retention activity, and does not reopen a closed
session actor. An unrecorded key for the caller is refused `unknown_send` (terminal).
`run.status` also continues to accept a queued send's submission-derived run id, reporting
its pending, delivered or ended fate as described in §14; callers can migrate to `send.status`
without losing that compatibility path.

Broca declares `send_status`, `max_steps`, `temperature` and `no_tools`. The role's positive-u64
`stop_when.max_steps` object is accepted beside the legacy stop-condition list. Zero or
malformed limits are refused `invalid_params` naming `stop_when.max_steps` or
`generation.max_output_tokens`. A temperature must be a finite number in `[0, 2]`, otherwise
it is refused `invalid_params` naming `generation.temperature`. At admission, temperature is
omitted for an unsupported model or an Anthropic subscription route with interleaved thinking,
clamped to the model's known
range, or clamped to `[0, 1]` when no complete range is known. Only the effective value or its
absence is recorded; resume never re-applies current catalog facts. A joining send's explicit
temperature is normalized using the run's frozen model and current catalog facts only to check
compatibility with that recorded setting; no rendered setting changes. If the model row is
unavailable, the join compares temperatures literally. An omitted temperature still inherits
the run's setting without re-normalizing it. For a routed admission, Broca freezes each token
limit routing resolves. A caller's `context_limit` or `generation.max_output_tokens` can lower
the corresponding limit, not raise it. While routing gives no answer and a run keeps the
session's last account, it also keeps routing's own limits for that account, without what the
last run's caller took off them. If the last run was moved to another account, the next one keeps
the limits that run ended with, its caller's included, because nothing records that the new
account allows more. The compaction provider (for example Magic Context)
reserves the effective output cap, not the caller's pre-clamp value. Without a routed window,
Broca uses the caller's `context_limit` when supplied and the catalog window otherwise. Without a
routed output cap, Broca bounds an explicit cap by the model's catalog maximum when known.
When omitted, Broca uses the catalog output maximum (up to 131,072)
if it is positive and below any known context window. Otherwise it defaults to 32,000, reduced
to fit below any known positive context window. Antigravity tiers also bound the cap by the
tier ceiling even on routed runs. Without a routed output cap, ChatGPT instead defaults to 32,000,
still bounded by the model's output maximum.
The ChatGPT backend counts reasoning toward `max_output_tokens` (measured 26 Nov and 3 Dec 2026).
OpenAI routes refuse caps below 16; broca does not raise them. Older runs replay the original
renderer behavior, including ChatGPT runs frozen before the renderer sent the cap.
`tools: []` offers no tools; on a plan session
any non-null `tools` on a later send is refused `invalid_params {field: "tools"}` before
queueing, steering or interrupting, even if it repeats the frozen surface.

`session.send.send_id` is an OPTIONAL client-chosen idempotency key, unique per LOGICAL
send. A retry of the same logical send reuses it VERBATIM; the module derives the same
`run_id`, so a byte-identical retry is an idempotent replay of the same run. Reusing a
`send_id` with DIFFERENT content is a typed error (the old run_id/send_id was already used
by another send). Omitting `send_id` leaves idempotency off and the server mints a fresh
`run_id`. `title` is not part of the request identity: a keyed resend with an edited title
returns the recorded answer and keeps the first title.

A keyed resend of a terminal run returns `{state:"finished", run_id, reason}` without
starting another episode. `reason` is the recorded `RunFinishReason` snake_case value
(for example, `completed` or `interrupted`). Active retries remain `active`; paused
retries resume and return `active`. Callers must decode `state` as an open set and
handle unknown states without assuming a run is active or waiting indefinitely.

A new send with non-empty legacy `tools` is refused as `scoped_tools_require_plan` with
`detail: {class: "permanent"}` when it would run under the route's stamped scope or the
session's frozen scope without a fetch plan. Tools on a scoped session must come from a
fetch plan, because tool providers require a per-call preset on scoped routes; only the
frozen plan manifest supplies those presets. A send carrying a plan, or using a session's
already-frozen manifest, keeps the existing plan checks. Scope and plan refusals take
precedence, and keyed resends of already-admitted runs keep their existing answer.
This refusal precedes any write or catalog fetch. Unscoped legacy sends and scoped
sends with absent or empty tools remain admitted, including steers, interrupts and queued
sends that declare no tools. Flow sends retain their own `invalid_params` tool refusal.
On a scoped, planless session admitted by an older build, a later send declaring non-empty
tools is refused before it can freeze that list, even if it queues or steers; it cannot
retrofit a plan (the existing `plan_drift` rule still applies). Omitting tools does not
revalidate or replace an older run's frozen tool list.

A session freezes its fetch plan on its first episode unless its owner explicitly refreshes it.
An ordinary later send cannot enroll compaction. A session whose first episode ran
without a plan, including one seeded by `session.import`, refuses a later send's plan naming a
compaction provider as `plan_drift`, and the refused send writes nothing.

The `session_change` group serves the owner-only `session.refresh`, `session.refresh_policy`
and `session.flush_prefix` operations defined by the [llm-runner contract](https://docs.rs/crate/cortexkit-role-llm-runner/0.10.30/source/CONTRACT.md)
(§10.2). Every ready baseline
states `rungs` for tools and system text, accepted/applied generations, and any pending/effective
change. Both surfaces support `immediately` (the next run) and `on_prefix_rebuild` (the first
run after an applied compaction view, model switch, or prefix flush). A new run alone is not a
rebuild. A flush is a durable rebuild boundary; with nothing pending it does not change request
bytes or promise a provider cache miss.

A refreshed plan's hooks don't wait with the rest (`hooks_at_acceptance`). From its acceptance on,
`step_transform_items` and `user_grants` decide the hooks of every new message and every new run,
under any policy, and a run that is going on loses at once what the new plan takes away. See
[Step-transform routes](step-transform-routes.md#which-plans-hooks-count).

Both surfaces also support `on_next_view`. A pending change under this rung can apply when the
request renders a newer compaction view than the view recorded before acceptance, or when the
request otherwise loses its cached history prefix. A refused or deferred view does not count.
Without `mid_run_apply`, a view rendered inside a run lets the change apply at the next run's
first request. With the declaration, it can apply before a later step's first request. The runner
asks the compaction provider for an updated view with cause `surface_change` and renders the
request with the newest view it holds. A refreshed plan accepted after the original step start,
or a view first rendered in a same-step retry, waits for the next eligible boundary, even across
a restart.

broca also declares `plan_notes`: a refresh may wait under the policy `notes_until_rebuild`,
with a short `system_note` when it changes the requested system text. The applied plan's system
text and tools keep rendering, and the next run tells the model about changes from the applied
plan plus the notes already delivered. A correction goes in a new note rather than replacing
the earlier one. The system note and the fixed wording for each removed tool appear as
system-role turns right after the run's user turn. A call to a removed tool is refused with that
wording. Notes are runner records, so
reads and history never show them. The change applies in full at a request that does not retain
a cached history prefix. At run start, a durable prefix flush or a gap longer than the last
reported cache lifetime also lets the change apply. The
OpenAI Responses API, Kimi, and supported Anthropic Messages models can also receive a native
declaration for a new tool without changing the prefix tool list. The tool is callable from the
run that delivers it. Changed definitions, and tools that would change the transport settings of
an already-used provider, wait for the full apply. A delivered note keeps its place and bytes
until the full apply. If compaction removes the anchor of a native declaration or a text note
stored for rendering as a content block, the next run can deliver it after its own user turn.
The same applies when the anchor remains but its position violates the provider's placement rules.
Older deliveries without the content-block marker keep their original string encoding. A later
compaction view may restore a note to its original position. But if that view
keeps a thinking block the provider signed after seeing the redelivered note, moving it back would
change the prefix covered by that signature, so broca refuses the view.
When a provider's content filter triggers a retry on another model, broca uses the notes' original
request format and checks which replies that model would render at their anchors. Notes do not change
the provider's server-side fallback setting.

Broca declares `session_capabilities.mid_run_apply: true` in a new session's admitting-send
baseline and in `session.baseline`. An existing session gains the declaration at its next run's
first request and keeps it thereafter. On a declaring session, a pending `notes_until_rebuild`
change to tools and system text can also apply before a later model step if the request does not
retain a cached history prefix. Fork and code-mode requests do not apply changes mid-run. When an
apply changes the rich UI stamp, `session.subscribe` sends `rich_ui_changed` as a durable
control with the apply's cursor and no `unit`. It follows `step_started` in cursor order and
arrives before that step's display frames. Its `rich_ui` sets, replaces, or clears the stamp
for subsequent frames; replay from an earlier cursor serves the same event. Earlier messages
keep their own stamps.

The trial `mid_run_model` group is off in shipping builds. In a debug build with `test-hooks`,
`BROCA_TEST_HOOKS_MID_RUN_MODEL_V1=1` enables `session.model_change_costs` and the owner refresh's
`model_from` and `model_basis`. The preview uses the installed catalog and local request metadata;
it doesn't ask a provider or routing service. A missing or stale basis means `next_run`, not refusal.
The accepted selection appears on `session.head` immediately. While a following run still uses
another selection, its head and status report `model_change`; a display-only `run_status` prompts
subscribers to read the head again. The trial stores the choice but does not yet switch the running
model, even when it reports `next_step`. Its pending tools and system text wait with the model.

With `notice_yield`, the scope owner may mark its own or another module's plan sender
`yields: true`. An unscoped session refuses the plan member, even if it is false.
Only a marked, attested sender may send `yield: true`, and only with `"steer"` or a
delivery list beginning with `"steer"`. Notice and speaker marks keep their usual
rules. After the steer is durable, eligible waiting calls are asked to hand back
with reason `urgent_notice`, using the same mechanism and retry rules as `call_yield`.

In `session.baseline`, top-level composition and absence facts describe the frozen prefix.
After a refresh applies, `effective.composition_digest` copies the applied manifest's composition
digest (omitted when unavailable), and `effective.absent_items` reports its absent optional items
(omitted when empty). These may differ from the prefix after an `append` application; a `fold`
application rebuilds the prefix from the applied manifest. `effective.manifest_digest` remains the
identity of the whole applied manifest, not its composition digest. No `effective` object is
reported before any refresh applies.

Refresh admission uses the ordinary plan admitter and durably records the fetched manifest and
original reply before answering. Identical retries fetch and write nothing, even after restart
or application. A run-start apply freezes its manifest in `RunStart`. A mid-run apply preserves
the plan used for earlier steps and freezes the change before the first step that uses it.

An optional item whose provider gives no answer to a refresh keeps its last one (`kept_items`):
its tools, definitions and text stay as the newest accepted plan that asked the same has them,
and neither the model nor the person is told anything. Gone is something else: the service knows
no such module, the provider refuses the item itself, or its answer no longer has the tool. A
provider named in `refetch` has to answer; otherwise the refresh is refused
`fetch_unavailable {provider}` with `retryable: true`, and the plan in force stays whole.

On resume, the step uses the plan that was frozen for it. While a change is pending,
sends may carry either the effective or latest accepted plan; any other identity is `plan_drift`
against the latest accepted identity. Sessions never refreshed retain the first-plan drift rule.
A refresh carries no model. Before an episode can apply it, broca checks its model-bearing
items against that episode's resolved model, including an inherited model. A mismatch is
`plan_model_mismatch`, permanent, with `detail.generation` naming the pending refresh and
`detail.send_model` naming the resolved model. The refused send writes nothing and leaves the
change pending. The owner can supersede it with a newer refresh or select the model it expects;
carrying the old effective plan cannot bypass an immediately pending refresh.

`role.describe.capabilities` includes `send_tool_reply_bound` (a broca extension). A tool
declared directly in `session.send.tools` may carry `reply: {"max_ms": N}`, the longest one of
its calls may take to answer, with N from 1 to 86,400,000 (the bound a tool provider's catalog
`reply.max_ms` has). Broca then waits for each call of that tool by the same rule as a catalog
tool's `reply`: `max_ms`, never less than its default 120-second wait. Without `reply` the tool
keeps the default wait. If a dispatched call passes its deadline, goes silent past the provider
keepalive bound, loses its route or otherwise has an unknown outcome, broca records a durable
`outcome_unknown` result naming why and warning that the call may have run. The next model
request includes that result; broca does not re-dispatch the call. What becomes of a run whose
own scope or its parent has ended stands under "A run whose scope has ended" below. For a tool fetched through the
run's plan, the `reply` bound broca recorded from its catalog at admission takes precedence. The deadline is
frozen with the tool in the run's `RunStart` (a resume keeps it, and a later send or catalog
cannot change it); a send that omits `tools` inherits it with the rest of the tool. It is never
rendered into a provider request and never sent to the tool. `reply` is strict: a non-object,
a missing, zero, too large or non-integer `max_ms`, or any other member inside `reply` is
refused `invalid_params` naming the member (`tools[0].reply.max_ms`, `tools[0].reply.grace_ms`,
...) before anything is written. Other unknown members of a tool stay tolerated and ignored, as
before.

**A run whose scope has ended** (llm-runner §9, `scope_end_wait`). A run that needs a tool route
while its session's scope, or that scope's parent, has ended waits for it: broca asks
`scope.describe` again, at most two seconds apart, until the daemon has said for 60 seconds that
the scope is gone (`ended`, `not_live`, its parent ended, or live only at an epoch that the run
may not follow). The time counts only while the answer says `owner_synced: true` or
`owner_configured: false`. Any other answer, a failed one included, starts it anew.
- A live later epoch goes on at once. A call of which nothing has left broca is sent once, under
  that epoch, with its key and its arguments. A request that did leave keeps its epoch: refused
  before delivery, it is stored as not run (`scope_agent_changed`), and the run goes on.
- Calls of one step wait together. Results of calls that are out are stored as they arrive, and a
  route that closed under such a call ends no run.
- After the minute the calls that weren't sent are stored as not run, and the run ends `error`
  with `class: "permanent"` and `provider_code: "scope_ended"`. It isn't retried or resumed; a
  new send under a live scope starts a new run. Broca before 0.4.287 ended such a run at once, as
  `interrupted` with the reason `scope_ended`, `scope_not_live` or `scope_parent_ended`, and
  stored runs keep reading so.
- A person's stop ends the wait and the run at once, as `cancelled`. A drain or a stop of broca
  ends the wait and pauses the run; after the restart the minute starts anew.
- An owner that hasn't synced since the daemon started never ends the run. Each wait for it is
  bounded at 45 seconds. Then the step's calls are stored as not sent (`scope_unverifiable`), the
  model goes on with that, and its next calls ask again.
- A run that needs no route doesn't notice an ended scope. A run that is resumed only for the
  late results of held calls needs none.

Three rare cases end such a run sooner, each with its own reason: `pre_user_unavailable` when a
`pre_user` hook under `on_unavailable: "refuse"` can't be asked, `compaction_unavailable` when the
provider refused a request for its length and compaction can't be asked for a shorter one, and the
account's own limit error when routing can't be asked for another account.

`role.describe.capabilities` includes `fetch-plan-optional-tools/v1`. A caller may mark
a plan's tool item `optional: true`; literal `false`, optional compaction/transform items,
and optional persona text remain invalid. Optional tool fetches have a five-second budget
inside the shared admission deadline. An unavailable, invalid or stale optional provider
is absent, not a launch refusal; its paired text is absent too. Broca removes that provider's
whole composition entry and fetches surviving system text again against the admitted
composition. A provider with a tool item gets the same `params` and `preset` in that second
request, because it writes its text for the tools it is asked for; it has to answer the planned
tools again, and the tools of its first answer are the ones frozen. When no optional tool provider is absent, tools and text are fetched in the
original single parallel round. The frozen baseline uses
the admitted digest and one absence entry per removed item (`kind: "tool"` or
`"system_text"`, a flat `reason`, and `provider_code` for provider refusals). Later sends
and resumes use the manifest without refetching.

`session.send.conversation_key` optionally selects routing's provider-account affinity across
sessions. When present it must be a string of 1–256 bytes, all printable ASCII `0x21`–`0x7E`
(no spaces). Invalid values, including null or non-strings, are refused before anything is
written, with `invalid_params {field: "conversation_key"}`. Absent inherits the latest episode's
frozen key from the durable admission snapshot. If that episode
predates key recording, the key is derived from the session as before; older episodes are not
searched. Episodes admitted with a recorded key carry it forward for subsequent sends.
The key is part of send identity: reuse of a `send_id` with a different key is refused as
`send_id_reuse` naming `conversation_key`. A queued send retains it durably until admission,
including across a crash. A steer joining a running run accepts the key but ignores it for
routing, since no admission takes place; an interrupt admits a new episode with its own key
(or the inherited key if absent). `RunStart`'s `auth_selection.account_decision` records the
frozen `conversation_key` and `conversation_key_source: "caller" | "session" | "inherited"`,
absent on old records. The source is an open string so future values survive replay.
Raw keys are stored on `QueuedSend` and `RunStart` records, not in usage exports.

For each `route.account_for` admission request, broca also sends the top-level integer
`hold_wait_max_s`: the longest wait it permits routing to hold for the session's previous
run's frozen account. It is `floor(max(0, min(setting, cache_expiry - now)) / 1 second)`,
with `max_same_account_wait` converted from minutes to duration and `"max"` omitting that
setting bound. The setting is loaded once at boot; changes take effect at the next restart.
The shared cache-expiry computation uses that account's last accepted 2xx
attempt send time plus the previous run's frozen TTL (explicit 5 minutes or 1 hour; unknown
means 5 minutes). Setting `0`, no previous run/account, or no accepted attempt sends `0`.
Admission reads only the existing frozen snapshot and in-memory account evidence, never the
log. After a restart, the first admission of each session sends `0` until that session has
run once. `health.check.metrics.account_limit_hold_cap_unknown` counts admissions that sent
`0` because evidence was not loaded, separately from known-zero allowances. These are broca's
outgoing request fields; routing decides whether and how to honor the allowance.

`session.send.title` optionally names the work a send carries, for dashboards and logs, on
every delivery mode. When present it must be a string of 1–200 Unicode scalar values, not all
whitespace, with no control character (newline and tab included). Anything else, including null
or a non-string, is refused before anything is written, with `invalid_params {field: "title"}`;
a title is never truncated. It is recorded on the record the send writes (`RunStart`,
`QueuedSend` or `Steer`, absent when the send carried none). A queued send's title is carried
onto the `RunStart` that drains it. It is INFORMATIONAL ONLY: never rendered into
a provider request, and not part of routing, `conversation_key`, cache keys or send identity, so
a retry under a known `send_id` with a different title gets the recorded answer, is not refused
`send_id_reuse`, and keeps the first title. Run-keyed `run.status` returns the run's `title`
when one was recorded (from the run's `RunStart`), and `session.head`
returns the session's newest title across all three record kinds. Absent stays absent in both,
never `""`. Usage export facts do not carry it.

`session.send.delivery` is OPTIONAL: `"queue"` (the default; absent means this), `"steer"` or
`"interrupt"`. It decides what the message does when a run is already active on the session.
Runners that advertise `selected_turn` also accept `"selected_turn"`.
Any other value is refused as `invalid_params` naming `context_management`. The mode is part of the send's
identity: the same `send_id` with another mode is refused `send_id_reuse` naming `delivery`.
This holds from the moment the first send is queued: a message that still waits can't also join a
turn, stop one or start one by being sent again in another mode. When broca can't read the first
send's record for the moment, the repeat is refused with class `transient` and writes nothing.

- `queue`: the message is durably queued and started as the next turn once the active run
  ends; the reply is `pending`. Unchanged from a send without the field, byte for byte.
- `steer`: the message joins the RUNNING turn. It is written as a `Steer` record (synced
  before the reply) and the model sees it as a user message at the turn's next step boundary,
  never between a tool call and its result; a final answer given while it is pending is
  followed by one more step to render it, within the run's step and budget limits. The reply
  is `active` naming the RUNNING run (the run that carries the message, not a new one). A steer
  acknowledged this way is guaranteed to be in the transcript; it reaches a model in that turn
  only if another step follows (a cancel, error or limit ends the turn first, and the next turn
  then sees it as history). No new turn is started for it. A retry answers `active` while that
  run lives and its `finished` once it has ended. With no run active it is a plain send; with
  the last run PAUSED it is refused `run_paused` (`detail: {kind: "run_paused", run_id,
  reason}`), nothing written.
- `interrupt`: the message is durably queued FIRST (a `queued` record with `delivery:
  "interrupt"`), then the running run is cancelled through the `run.cancel` path (it ends
  `cancelled`), then the message starts as the next turn, ahead of any plain queued sends. The
  reply is `pending`. A paused run is ended the same way. With no run active it is a plain send. A
  crash at any point neither loses the message nor runs it twice; an unfinished interrupted run is
  sealed `interrupted` on restart.
- `selected_turn`: send again under a fresh `send_id`, with `replaces: {send_id}` naming a
  message the runner can prove was not delivered by this sender in this session. A finished
  run's error is not proof. Supply the selected provider, model and variant, and the logical
  `service_tier` (omitted means Standard). The choice must match both at acceptance and before
  the turn starts. A mismatch at acceptance writes nothing; a mismatch before start ends the
  pending send as `not_delivered` with reason `selection_changed`. The send waits for its own
  turn, cannot be promoted, and never falls back to another model. An identical repeat returns
  the current receipt, even if the choice has since changed.

What happens to a tool call that is running when the message arrives:

- `queue` doesn't touch it.
- `steer` never ends it. The message waits for the call's result. It doesn't have to wait when it
  comes from the person or is sent with `yield: true`, and the tool can hand a running call back:
  broca then asks the tool with `tool.yield`, the work goes on in the background, and the message
  reaches the model right away.
- `interrupt` ends the call as `run.cancel` does. Broca sends the tool a CANCEL and doesn't wait for
  its answer. The tool decides what that means: AFT's `bash` kills a command in the foreground and
  leaves one that already runs in the background alone. The model reads that the call was sent and
  may have run (`outcome_unknown`), and broca never sends it again. An app that offers an interrupt
  should tell the person so.

A session whose last run is PAUSED (awaiting re-authentication) takes no new message: any
`session.send` that is not the paused run's own retry is refused `run_paused` (`detail: {kind:
"run_paused", run_id, reason}`, nothing written), for `queue` and `steer` alike. The caller
re-authenticates and resends the paused run's own `send_id` (which resumes it), cancels it with
`run.cancel`, or sends with `delivery: "interrupt"`, which ends it and starts the message.

`session.send.cache` is OPTIONAL admission-only metadata: `{role?: "primary" | "ephemeral",
ttl?: "5m" | "1h" | "24h"}`. `primary` means an interactive or long-lived session and resolves to
the long tier when the provider supports it; `ephemeral` means a subagent-class session and
resolves to the short tier. The resolved policy is frozen before the run starts, survives queued
submissions, and is ignored on resume because the prior frozen render config is authoritative.
`"24h"` is accepted only on OpenAI's own API-key routes (Responses and Chat), where it renders
`prompt_cache_retention: "24h"`; the ChatGPT/Codex backend rejects that field with HTTP 400, so
there, and on every other provider, the send is refused at admission.

A cache policy with `ttl: "long"` asks each route for the longest lifetime it offers. On
Moonshot's paid API, which serves Kimi, that is 1 hour. The request carries `prompt_cache_options:
{"mode": "implicit", "ttl": "1h"}` and a `prompt_cache_key`. This holds for every provider whose
base URL is on `api.moonshot.ai` or `api.moonshot.cn`. With `short`, or with no lifetime, the
request has neither member and the API's default of 5 minutes applies. A cached beginning keeps the
lifetime it was first written with, and each hit renews it. Beginnings cached for 5 minutes and
for 1 hour are separate, so a chat that changes its policy writes its beginning again. These rules
follow Kimi's documentation and haven't been tested live on the paid API. The Kimi coding plan
(`api.kimi.ai/coding` and `api.kimi.com/coding`) accepts the setting but ignores it (measured 22
December 2026), so Model Runner doesn't send it there and `long` changes nothing. Model Runner
doesn't keep a Kimi cache warm.

`session.send.context_management` is OPTIONAL and picks how the session stays inside the model's
context window (design and rationale: `docs/context-management-design.md`):

- `"none"`: no management. A run that reaches the window ends with a context-overflow error.
- `"compaction"`: broca-native summarise-and-continue. Accepted by the parser, and refused at
  admission (`context_management_unavailable`) until the mode exists. Never run as `"none"`.
- `{"transform": "<module id>"}`: a context-management value broca does not serve. It still
  parses, because older `RunStart` records carry it. A send naming it, a later send inheriting
  it, and a resume of an episode frozen onto it are all refused by name with
  `context_management_unavailable` before anything runs, rather than run as `"none"`.

Any other value is refused as `invalid_params` naming `context_management`. Unknown FIELDS on
`session.send` are still tolerated; only this field's value is strict.

The session's FIRST episode binds the value, and it is frozen onto every `RunStart`
(`config.context_management`). A later send that omits the field inherits it; one carrying
the same value is accepted; one carrying a different value is refused permanently with
`context_management_changed`, naming both values. A resume always runs under the frozen
value and never reads process configuration. Every refusal happens before `RunStart`, so a
refused send leaves no episode. A send that queues behind an active run is admitted when it
drains, so its refusal happens then (recorded as a failed queued admission), exactly as a
queued changed system prompt is.

With the field omitted on a session's first send, the first match wins:

1. `broca.jsonc` `context_management.projects["<project_root>"]`, keyed by the session's
   resolved storage `project_root` (the inventory's existing root or stamped workdir for
   a new scoped session; a trailing `/` is ignored);
2. `broca.jsonc` `context_management.default`;
3. `"none"`.

```jsonc
{"context_management": {
    "default": "none",
    "projects": {"/workspace/scratch": "none"}
}}
```

A malformed section, a `"compaction"` default, or a `{"transform":...}` default refuses boot
by name. Changing `broca.jsonc` later never changes a session that already bound its value.

A session whose last `RunStart` carries no `context_management` binds its next new episode to
`"none"` and freezes it; `broca.jsonc` defaults never reach it, and a differing explicit value
is refused like any change. A resumed episode of such a session runs as `"none"`.

`session.send.model.variant` is an OPTIONAL reasoning variant name, sent inside the `model`
object as OpenCode sends it: `"model": {"provider": "openai", "model": "gpt-5.6-luna",
"variant": "xhigh"}`. There is no top-level spelling. The variant travels through the queue,
is recorded on the run's `RunStart` config (`variant`, absent when not sent), and a resume
keeps the recorded value. A different variant under a reused `send_id` is a different request,
reported as a changed `variant`.

**Which names a model accepts** comes from its catalog `capability.reasoning_options` (fusiform
serves models.dev's `reasoning_options` verbatim), derived exactly as OpenCode derives its
variants (`packages/core/src/models-dev.ts`, `reasoningVariants`):

- an `effort` entry gives one variant per string value, in order, plus `none` first when the
  model also has a `toggle` and its family has a toggle mapping; a `null` inside `values` is
  never a variant;
- otherwise a `budget_tokens` entry gives `high` (half the maximum, at least the published
  minimum) and `max` (the smallest of the published max, the model's output limit minus one,
  and 31,999);
- otherwise a lone `toggle` gives `none` and `thinking`;
- an entry type broca does not know contributes nothing and is logged once (`broca.catalog`).

**What each name sends** is decided by the wire family (`crates/broca-provider/src/variant.rs`,
following OpenCode's `settingsForEffort` / `toggleVariants` / `settingsForBudget`):

| Family | effort `<e>` | toggle `none` / `thinking` | budget `<n>` |
|---|---|---|---|
| Anthropic Messages | `output_config: {effort: <e>}`, plus `thinking: {type: adaptive, display: summarized}` on Claude 4.6 and later | `thinking: {type: disabled}` / `thinking: {type: adaptive, display: summarized}` | `thinking: {type: enabled, budget_tokens: <n>}` |
| OpenAI Responses and ChatGPT codex | `reasoning: {effort: <e>, summary: auto}`, `include: [reasoning.encrypted_content]` | none | none |
| OpenAI Chat and compatibles | `reasoning_effort: <e>` | none | none |
| Gemini (Code Assist: see below) | `generationConfig.thinkingConfig: {includeThoughts: true, thinkingLevel: <e>}` | `{includeThoughts: false, thinkingBudget: 0}` / `{includeThoughts: true, thinkingBudget: -1}` | `{includeThoughts: true, thinkingBudget: <n>}` |
| Bedrock Converse | none | none | none |

A variant replaces the Anthropic OAuth default `thinking: {type: enabled, budget_tokens: 1024}`.
The resolved parameters are frozen into the run's render config at admission; a resume renders
from the frozen value and never re-reads the catalog.

**Refusal.** A variant the model does not define is refused at admission, before anything is
written, naming the model and its variants: `model 'anthropic/claude-opus-4-6' does not define
variant 'max'; its variants are [none, low, medium, high]`. A model whose options are `null`
(or not served) or `[]` defines no variants, so any variant is refused. These permanent
`session.send` refusals use error code `variant_unsupported` and structured detail:
`{"model":"anthropic/claude-opus-4-6","variant":"max","defined":["none","low","medium","high"]}`.
`defined` is empty when the model defines no variants. The human message keeps its existing
`open failed: run resolution failed: ` prefix and wording. No `RunStart` or other record
is written, and no provider request is made. Also refused (as `open_failed`, not
`variant_unsupported`): an Anthropic budget variant when the output cap does not exceed the budget. A ChatGPT `-pro` id is not a variant: it resolves
only if the catalog lists that exact model, and maximum reasoning is `model.variant: "max"`.
Omitting the variant renders exactly what the same send rendered before variants existed.

**Code Assist (Antigravity) renders a variant as a backend tier.** Which levels a model
accepts still comes from its catalog row; fusiform serves alias rows for several Antigravity ids
(`antigravity-gemini-3.8-flash` carries `gemini-3.8-flash`'s facts). How a level is sent is the
family's: Code Assist selects the backend id published in `route.reasoning_wire_ids`, so `high` on
`antigravity-gemini-3.8-flash` sends `gemini-3.8-flash-high` with that tier's thinking settings,
exactly as if the caller had spelled the tier in the id. With no variant the bare id keeps its
default tier (`gemini-3.8-flash-medium`). A level the row defines but the live route has no tier
for is refused with the same `variant_unsupported` code and detail, naming the tiers the route
has in the message. For example, if a row defines `minimal` but Code Assist has only `[low, high]`
tiers for that route, the refusal identifies that route limit rather than claiming the catalog
lacks the variant. `defined` still lists the model's variants, not the route's tiers. A level the
row does not define is refused as above.

A variant is also refused with `variant_unsupported` if the id has no catalog row (its variants
cannot be known), or the Code Assist route has no tiers for the model (it cannot apply the
variant). The message identifies the missing catalog row or route tiers; `defined` is empty
without a catalog row and otherwise lists the catalog-defined variants. A fresh send without
a variant still requires a published tier map and default; no suffix or bare-id fallback is
guessed when those route facts are missing.

`antigravity-gemini-4-argon` defaults to `gemini-4-argon-medium`; its `low`, `medium`, and `high`
variants select the corresponding native tier ids. Argon tiers use uppercase `thinkingLevel`
(`LOW`, `MEDIUM`, `HIGH`) with `includeThoughts: true`, no `thinkingBudget`, and no `toolConfig`.

**`session.send.reasoning_mode`** (llm-runner 0.10.23 §9.3.7, capability group `persistent_reasoning`)
is an OPTIONAL top-level string naming a reasoning mode in place of an effort. The one mode is
`"persistent"`; any other string decodes and is refused at admission. It is per run: it travels
through the queue in the queued request, is part of the send's identity (a reused `send_id`
with another mode is `send_id_reuse` naming `reasoning_mode`), is never inherited by a later
send, and a steer or interrupt that names the mode but omits the model takes the session's model
without its variant. A joining steer may name only the mode its run has (`invalid_params`, field
`reasoning_mode`, otherwise). `broca_protocol::reasoning_mode` re-exports the contract's
`ReasoningMode` and `ReasoningModeProblem` and its code and capability constants.

Refusals, all before any record is written and before any provider request:

In the contract's order (`SendRequest::check_reasoning_mode`):

- `invalid_params` with `detail.field: "reasoning_mode"`, checked on the raw params before
  decoding: the mode is not a string, or the send also sets an effort parameter, which is
  `model.variant` (the one broca reads) or any of `model.effort`, `model.reasoning_effort`,
  `effort`, `reasoning_effort` and `reasoning`. Admission refuses a variant beside the mode
  the same way, for a request that reached it without this check.
- `reasoning_mode_unsupported`, class `permanent`, detail `{class, reasoning_mode}` (the
  contract's `ReasoningModeProblem::Unsupported`), the model named in the message: a
  mode broca doesn't know; a model whose catalog row doesn't state
  `capability.persistent_reasoning: true` (absent and `false` alike, and a model reached through
  an endpoint override, which has no row); a route other than the OpenAI Responses family (API
  key) or the ChatGPT Responses family (sign-in); and, on a ChatGPT sign-in, a models-endpoint
  answer without `persistent_turn_budget` for the model or not listing it. A
  `persistent_cost_budget` in its place is read, and the message then names it, but no run is
  admitted with one yet.
- `invalid_params` with `detail.field: "reasoning_mode"`: the model and route take the mode
  but the send asks for no tools (`RunControl::send_disabled_tools`): it carries `tools: []`,
  or, on a planless session, leaves its tools out after a latest run that was itself sent
  `tools: []`. The mode needs its clock tools. A plan that offers no tools is admitted.
- `transient`, detail `{class, cause: "reasoning_mode_prerequisite", retry_after_secs?}`: on a
  ChatGPT sign-in, the models endpoint can't be read now and no answer from the last day for the
  same credential and URL is kept; or the send holds no usable sign-in (it needs signing in,
  routing hasn't admitted it, or the endpoint answered 401 or 403, which also drops the answer
  kept for that credential). A queued send meets it when it drains and ends with it, like a
  direct send; the queue behind it goes on.

A queued send meets the admission refusals when its run starts; its terminal error carries the
same code. Admission freezes the mode into the render config's `persistent_reasoning` member at
the persistent renderer version (OpenAI Responses 8, ChatGPT Responses 11), with no effort and no
catalog default effort; a ChatGPT run freezes the texts the models endpoint served
(`{base}/models?client_version=0.179.0`, read with the run's own headers and checked against
the credential's hosts, never without a credential, cached 5 minutes per resolved credential
id and URL, at most 64 answers, least recently used dropped first) and its budget start. A
resumed run whose request names a mode its recorded config lacks is refused
`reasoning_mode_unsupported` rather than resumed without it. Before the
run's start record, the store raises `record-fields/v8` in the state root and the session head.

On the wire of a run: the runner-owned `clock.curr_time` and `clock.sleep` calls are ordinary
`tool_call`/`tool_result` parts named in the `clock` namespace, which no plan declares; they are
never dispatched to a tool module. A sleeping run stays `active`. An API key's timing items
(`reasoning_deadline`, `current_time_reminder`, `clock_call`, `clock_call_output`) are
`provider_item` parts carrying the provider's item. A run cut off by its deadline ends
`error`, class `permanent`, `provider_code: "reasoning_deadline"`, keeping the partial reply.

### 4b. `classifier/v1`: System One decision models

broca also serves the `classifier/v1` role (`cortexkit-role-classifier`, with the
batch rules of `cortexkit-model-batch`) from the same management surface, for the
decision models it routes: TypeSafe's `typesafe/jev-1.13.0`, `typesafe/jev-1.14.0`
and `typesafe/jev-1.16.0`, Cloudflare Workers AI's
`cloudflare-workers-ai/@cf/cloudflare/clef` and `.../clef-flash`, and OpenAI's
`openai/gpt-6-luna-decisions` in this build.
The manifest lists `classifier/v1` in `capabilities.provides`.

- **One route, one role.** A `route.open` declaring `role_versions
  {"classifier": "v1"}` is a classifier route. On it `role.describe` answers the
  classifier describe (`{role, limits, models}`, its models resolved from the live
  catalog) and `classify.run` is served; every llm-runner op is refused
  `unknown_method`. A route without that declaration is an llm-runner route and
  refuses `classify.run` with `unknown_method`. A bind declaring both `classifier`
  and `llm-runner`, or a `classifier` version other than `v1`, is refused at bind
  with `role_versions_unsupported`.
- **No session.** A classifier route names no session: nothing opens a session,
  takes a lease, or touches the session store. Each call runs on its own task,
  capped per process and per model, and holds none of the connection's request slots.
- **Work scope.** `classify.run` requires a daemon-stamped run scope (`agent_id` and
  `run_id`) or flow scope (`flow_id`), otherwise `scope_required` before any write or
  provider call. `reserved:basal` requires a flow, even when it presents a run stamp,
  otherwise `flow_scope_required`. A batch freezes its first attribution; a retry
  under another scope gets `batch_scope_mismatch`, without changing its ceiling or
  stored outcomes. A flow is never attributed to its owner agent. `role.describe`
  remains available without a work scope.
- **Durable batches.** `system-one.db` under the state root records each admitted
  batch and every item outcome before the reply, and is the authority for them.
  Batches a dead process left `running` are released at startup. A batch and its
  outcomes are deleted seven days after first admission. The file is excluded from
  Engram backups.
- **Damaged decision database.** If `system-one.db` is damaged at startup, Model Runner
  keeps it in place. `classify.run`, `extract.run` and the model tools refuse new calls with
  `store_damaged` (`detail.class: "permanent"`, `detail.retryable: false`). Discovery and other
  requests still work. Existing consent cards stay open. An approval settles the held model call
  with `store_damaged` instead of sending it to the provider. Health stays degraded until Model
  Runner restarts with a repaired or new database.
- **Metering.** Each paid item commits an immutable measurement intent alongside its
  outcome, then publishes it to `run-index.db`'s `export_facts` before replying. Startup
  republishes pending intents idempotently. These sessionless facts carry
  `kind: "system_one"`; existing session facts keep their bytes and ids. Only reported
  tokens enter `usage`; estimates and prices stay inside batch ceiling accounting.
  Consumers must deploy kind-aware decoding before these facts are produced.
- **Health.** Channel-0 `health.check` metrics include `system_one`, with the in-flight
  batch gauge, answered/refused batch calls, newly recorded answered/failed items,
  nanodollars of batch-accounted spend newly exported per model since process start,
  and the last provider error code per provider. This spend uses frozen ceiling rates
  (and input estimates when unreported), not Astrocyte's pricing of measurements.
  It contains no item content. Replayed facts and
  served cached outcomes do not increase item or spend counters.
- **Catalog.** A row whose `model.kind` is `decision` is a classifier; another
  serving kind, `classifier`, is accepted too, as defined by the classifier contract.
  Any other stated kind, or no kind, is refused `model_not_classifier`; a model the catalog
  does not list is `model_unknown`.
- **Routed models.** A live routing readiness check for consumer `broca.classifier`
  adds `routed_models: {}` to describe. When a new `classify.run` omits `model`,
  routing picks the cheapest eligible model with a decision grade (`iq: 1`). A
  supplied model is a strict routing pin without fallback. One durable model,
  account and decision is frozen before provider dispatch. Replies name the model
  actually used and its `decision_id`, including on replay. Routing failures never
  fall back to a fixed credential. See [System One routing](system-one.md) for
  retry, admission and report recovery rules.
  Unlike `classify.run`, `llm_classify` requires a model pin to identify the provider
  before checking consent to send content or spend money.
- **Providers.** Jev is called at `POST https://api.typesafe.ai/v1/systemone` with
  the vault credential `apikey:typesafe`. Clef and Clef-flash are called at `POST
  https://api.cloudflare.com/client/v4/accounts/{account_id}/ai/run/@cf/cloudflare/{model}`
  with `apikey:cloudflare-workers-ai`, whose vault record carries the account id
  beside the token; their answers are read from the `result` member of Cloudflare's
  reply envelope. OpenAI Decisions uses `POST https://api.openai.com/v1/decisions`
  with `gpt-6-luna` and the vault credential `apikey:openai`, resolved through
  row-based credential lookup like the other System One credentials: a key saved under
  exactly that id, or else the only active key for the provider.
  `providers.<id>.base_url` (`typesafe`, `cloudflare-workers-ai`, `openai`)
  replaces the corresponding base. The OpenAI override also applies to chat calls
  using that provider id. Decisions requests disable prompt caching with explicit
  mode and no marked boundaries, so frozen input-only billing remains correct.
  Unexpected nonzero cache usage warns without discarding answers; cache counts
  never enter the classifier reply. OpenAI 429/5xx are transient, 401 is
  `auth_required`, and other 4xx are permanent; its diagnostic error code stays
  in the message and provider health metric, and `Retry-After` is preserved.
  Workers AI errors map by their `errors[].code` first: a
  daily allocation used up (3036) or an account not entitled (5035, 5016, 3023)
  ends the whole batch. Routed batches retain account errors with their frozen
  choice, subject to the single
  pre-answer reselection described in [System One routing](system-one.md).

## 5. Reliability model (the egress reality)

subc module→client egress is best-effort `try_send` into a 64-deep buffer; a full client
queue **CLOSES** that client (verified subc-core router.rs/server.rs). So **"reliable
control lane" = DURABLE + REPLAYABLE**, never guaranteed-live — a dropped consumer
**re-subscribes from its last cursor and replays**. **Display = live-only + lossy**
(coalesce/drop + `DisplayGap`; no per-token durability).

### 5.1 Display loses bytes two ways, and only one of them announces itself

`DisplayGap` is not the enumeration of display loss, it is one member of it.

1. **Ring lag** — the subscriber falls behind, broca drops deltas and delivers an in-band
   `DisplayGap { dropped }`. Self-announcing: the evidence is in the stream.
2. **Stream end** — the subscription ends (detach, route teardown, reconnect) and a new one
   begins at the **live edge of the display ring**, which bears no relation to the client's
   last processed byte. **The amount lost is unbounded and unrelated to how long the reattach
   took**: it spans everything from the client's last delta to the current write position,
   including deltas that were already buffered before the disconnect. Reasoning "the
   reconnect was fast, so little was lost" is the wrong model. And **the new stream contains
   no evidence that anything preceded it** — there is no marker broca can send, because the
   gap exists *between* two subscriptions rather than within one, and the engine cannot know
   whether a client that reattached is the same renderer resuming or a fresh one starting.

**Why this is a correctness requirement and not a fidelity nicety.** Concatenating display
text across a stream end is not merely lossy at the byte level — it is corrupting at the
*parse* level. An unterminated construct before the hole can adopt a delimiter from after it
(an unclosed code fence closing on a later fence), so the render is **wrong rather than
short**, and a reader cannot tell anything is missing. Any lossy lane feeding a stateful
parser converts subtractive loss into structural corruption; that is a property of the
pairing, so neither side's tests find it alone.

**What a client must do.** The only witness to a stream-end gap is the client's own reattach.
That imposes a *structural* requirement, not a behavioural one:

- **The reattach must be observable to whatever holds the render state.** A transport layer
  that reconnects transparently is behaving correctly for every other purpose — reattach is
  genuinely irrelevant to dispatch, ordering, and control-lane delivery — so a layer boundary
  drawn on any other axis will cut this event off. It has to cross a boundary it has no other
  reason to cross, which is why this is easy to violate without making a mistake.
- **Mark when a run is in flight, not when you hold partial text.** The second rule is exactly
  wrong in the case where the loss was total: a reattach during an active run with an empty
  live tail is indistinguishable from one where everything streamed so far was lost. Marking
  under that uncertainty is the honest reading.
- **Do not mark an idle-session reattach.** There is no torn construct to repair, and a false
  gap in unbroken prose is its own fidelity bug.
- **Evaluate the in-flight test against state as of the disconnect, not after processing the
  resumed stream.** The control replay may carry the run's own terminal, which would
  retroactively classify a torn run as an idle one and skip the mark in exactly the case that
  needed it. This is an ordering property rather than a state one, so it is invisible at the
  call site: a client whose guard happens to sit before its resubscribe is correct by
  accident and stays correct only until someone reorders the two.

**The repair is guaranteed only on a completing run.** The control lane's `AssistantMessage`
carries the authoritative text and replaces the streamed tail wholesale, so on a normal run a
marker is visible only for the seconds between reattach and that message. A run cancelled or
failed mid-step never produces one — the assembled message is projected from
`StepEnd`, which that run never reaches — so **the torn tail is what the transcript
keeps, and the marker is permanent**. Do not size the effort by the seconds-long case.
Display is a latency optimisation, never a source of truth — which is also why the lane will not be made replayable: durable
per-token replay would let a slow subscriber backpressure the single-writer loop, and the
reliable lane already carries the complete text.

## 6. Multi-client fan-out + per-subscriber backpressure

subc is 1:1, with no broadcast, so broca owns the fan-out. Per subscriber, the display lane is
lossy (coalesce or drop, then `DisplayGap`) and the control lane is bounded, then detaches the
route so the subscriber resubscribes from its cursor. A slow subscriber never blocks the run or
co-subscribers, and control units are never silently dropped.

## 7. The control stream and its cursor

The control stream is projected from the session's records, addressed by the cursor
`(wal_seq, sub_index)` described in §4a. Because it comes from the records, not process memory,
a cursor survives the actor closing and reopening the session. How an attach replays and then
streams live without a gap or a duplicate is in [session actors](session-actors.md) §5.
`from:"live"` replays no history and waits for future units. Display events are live-only: a
finished turn shows assembled text, not re-typed tokens.

## 8. Replay scope

`from:"start"` (or a cursor) replays the projection from that point, then streams live. The
replay is semantically equivalent to the original live stream, not event-identical: display
tokens are not reproduced, but step boundaries, finish reasons, tool names and error detail are.

## 9. Subscribe routing

`session.subscribe` is a **dedicated long-lived stream route**, never multiplexed with
`cancel`/`status`/`read`. `from:"live"` replays the running step's durable events, if any,
and remains attached on an idle or terminal lineage until a later run publishes units (§16).

When `role.describe` declares `subscribe_lanes` beside `live_events`, use `lanes: ["control"]`
for just the durable events with their usual cursors. Omit `lanes` or send both `"control"`
and `"display"` in either order for the unchanged stream. Other values, including `null`,
are refused as `invalid_params` with `detail.field: "lanes"`.

Control-only subscriptions keep the same durable replay for `"start"`, `"live"` and cursor
attaches. They have no display snapshot or live deltas. They omit `run_status` (a display
event) but keep `run_paused`. `live_ids` and `block_order` have no effect on a control-only
stream; `limits` still applies. `seq` counts the frames the stream actually sends. No control
event waits for a subscriber's words. Losing words never causes a gap on this stream; if it
cannot continue (for example after history is replaced), it may send a final `display_gap`.
To switch lanes, open a new subscription from the last applied control cursor and close the
old one after the new attach; apply any overlapping control events only once.

Stamped `route.bind` authorization runs outside frame ingress. Until that check succeeds
and broca acknowledges the bind, its channel/epoch is not published: a request arriving
early is dropped as unbound (or stale if another epoch is still published), not queued
for dispatch after authorization. That never drops a real request, because the daemon
forwards nothing on a route before the module acknowledges its bind: `route.open` waits
for the module's `RouteBindAck` before it returns the channel and epoch to the client,
and while the bind is pending the daemon refuses any request on that channel with
`unknown_channel` instead of forwarding it. broca records the route as bound before it
sends `RouteBindAck`, so a client's first request after the acknowledgement finds it.

A route `GOODBYE` closes only the channel/epoch it names. A pending replacement can be
canceled without closing the published route or its stream, and closing the published
route does not cancel authorization of a different pending epoch. After the replacement
is accepted, a `GOODBYE` naming the old epoch is stale; accepting the replacement is what
ends the old epoch's subscribe stream.

A stream unit whose frame would exceed the transport frame limit (4 MiB including the header),
or that cannot be encoded at all, is never put on the wire. The stream ends with a typed
`subscribe_unit_undeliverable` Error and no `StreamEnd`. Its detail names `reason`
(`too_large` or `unencodable`), the unit's control `cursor` (`{wal_seq, sub_index}`, or null for
a display event), and for `too_large` the `frame_bytes` and `limit`. The served bytes are pinned
by `crates/broca-module-serve/tests/golden/subscribe_unit_undeliverable.too_large.json`.
For a control unit, resubscribing from before its cursor reaches the same unit again.

Route requests authorize the caller before method parameter validation or migration
checks. In particular, an unauthorized `session.subscribe` reports the authorization
refusal even when its parameters are invalid. A replacement subscription cancels the
active stream only after authorization and validation both succeed; a refusal leaves
deliveries on the original stream correlation.

## 10. Admission barrier + early failure

Idle `session.send` returns `{state:"active", run_id}` only after the run's `RunStart` is
synced. Model and auth resolution happen before `RunStart`, so a resolution failure is a
typed `session.send` error, not a ghost run. A failure after `RunStart` is a short terminal
run answerable via `run.status`, with its error recorded.

When `role.describe` declares `on_spend_limit`, `session.send` accepts the optional
`on_spend_limit: "wait" | "refuse"`. Omission means `wait`, which keeps the normal spending
approval behavior. `null` and other values are `invalid_params`. The choice belongs to the
run started by the send, survives restart, and must match on a repeated `send_id`. A steer
that joins another run does not change that run's policy.

A run with `refuse` does not pause for spending approval. It asks for no card where the
spending service supports that request. A limit known before the send is accepted returns
`spend_limit_reached` with its spending detail and writes no send. A waiting send that has
not reached the chat ends `not_delivered`; once its words reach the chat, only its run ends.
Completed tool results stay in the chat. The run error reports `nothing_ran: true` when no
model request left the runner. This policy does not change provider account limits.

### 10.1 A vanished project root refuses WRITES and still serves READS

If an unscoped session's `project_root` no longer exists on disk, the split is by
operation class, not by session:

| refused at admission | still served |
| --- | --- |
| `session.send`, `session.import` | `session.read`, `session.subscribe`, `run.status`, `run.cancel`, `session.retract` |

The refusal is a typed `invalid_project_root` naming the exact path. Recreating the
directory revives the session; nothing about it was destroyed.
The exact `broca-unscoped-v1` storage namespace is exempt: it is never a filesystem
directory, even if a directory with that name exists in the process's working directory.

A scoped chat follows its project's current `workdir` from its next turn start, including
when a queued send starts. The chat keeps its original `project_root`. Broca checks the
session owner's scope, even for an app send, and refuses a folder it cannot open as a
directory with `invalid_params` and `problem: workdir_missing`, naming only that `workdir`.
If the current folder cannot be confirmed, a direct start returns `transient` and a queued
send stays pending. If the owner cannot answer, an existing chat may use its last locally
confirmed folder. A head waits through a live epoch without a folder; other scopes also wait
if the chat had a folder or its history is unknown. A scope known never to have had a folder
can still start without one after waiting at most one second for the owner's answer.

**This is deliberate.** Writes create durable state under a key derived from the bind
triple, and appending new state beneath a root that is gone (or running tools there) is
how a lineage ends up describing a place that does not exist. Reads have no such
problem: the session store does not live under the project root, so a transcript outlives
the directory it was recorded in.

**What a consumer must not infer.** `!root.exists()` does NOT mean the session is dead
or unopenable. It opens, pages its full history, and only continuation fails. A UI that
treats a missing root as a corpse and offers to prune it has the advice backwards: the
transcript still reads, and forgetting the record is then the only action that loses it.


### 10.2 Open failures and their classes

A session that cannot be opened answers `open_failed`. When the producer knows the remedy, it
adds `detail.class`: `transient`, `permanent`, `auth_required`, or `context_overflow`.
Admission and run-resolution failures use `RunError::admission_error_class`; for example, an
OpenAI Chat provider that cannot honour cache preferences returns `permanent`. An open that may
succeed when repeated is not answered `open_failed`: it takes the contract's retryable code
`transient`, with `detail.class: "transient"` and `detail.cause` naming the cause
(`key_unavailable` while the session store's key is still loading after a start), because
callers decide retries by code alone. A message that can't be saved because the disk is full is
refused the same way, with the cause `disk_full`: nothing of it is stored, and it goes through once
there is room. Corruption and errors whose causes were erased remain
unclassified: `detail` is absent. Absent is not a retry recommendation; consumers retain their
fallback only for absent classes. The served bytes are pinned by `open_failed_permanent.json`
and `open_transient.json` under `crates/broca-wire/tests/golden/`.

A log holding a record kind or a must-understand field this build does not know was written by
a newer broca. Each new kind or must-understand field has a `record-fields/vN` name. A reader
release recognizes the name and the new data before a later release writes them. The writer
adds the name to the state root's `feature-floor` before the first write. Release placement
refuses a build whose `--known-features` does not cover that list.

When the session is already open, `session.subscribe` attaches and then replays its records in the
stream; a record it cannot read there ends the stream with `subscribe_replay_failed`.

## 11. Submission lifecycle + durable queue + retract

Broca declares `sender_succession`. A plan sender's optional `succeeds` names one
predecessor module. For keyed retries and `send.status`, that predecessor's durable
send record is checked before the caller's own record, even after a refresh removes
the predecessor from the plan. A conflicting retry is `send_id_reuse`, never a new
send. Succession is one hop and grants no delivery, cancellation or withdrawal
permission. The latest accepted refresh supplies the sender policy immediately.

- **Idle send** → starts a run (active, run_id).
- **Running send** → durably queued as a `QueuedSend{submission_id, input, …}` record, which
  carries the submission's identity, not just the message. State "pending".
- **Retract** → a durable `Retraction{submission_id}` record. The actor is the session's only
  writer, so a retraction and a start that race are ordered by whichever record it writes
  first (remove-if-pending vs `already_started`).
- **Consume** → the actor writes `RunStart{submission_id, run_id, …}` referencing the
  submission. A queued send whose admission fails is closed by a `SendEnded` record instead.
  A drained run's id is `"run-" + submission_id` (the submission id itself carries a
  `sub-` prefix, so the id reads `run-sub-…`). The string formula is diagnostics-only:
  consumers correlate a queued send to its drained run by matching `submission_id`,
  never by parsing the run id.
- **Recovery is unambiguous:** the pending set is the queued sends with no retraction, no
  consuming `RunStart` and no `SendEnded`. A crash before the consuming `RunStart` leaves the
  send pending (started on re-open); a
  crash AFTER ⇒ that run is active/resumable, never double-consumed. FIFO; each queued
  prompt becomes its own episode.

**Sending a waiting message into the running turn.** `session.promote {send_id, request_id}` moves a
message that waits for the end of the running turn into that turn (llm-runner `send_promote`). On the
command line it is `broca-session promote --send-id <id> --request-id <id>`.

- Whoever may send with `delivery: "steer"` under the session's current plan may ask, for a message
  of their own. The right is checked every time, also when a request is repeated; without it the
  answer is `scope_owner_mismatch` and nothing is written.
- `promoted`: the message was waiting and a turn is active. It joins that turn at its next step, at
  the turn's service tier, with the text its `pre_user` hooks left when it was accepted. Waiting tool
  calls are asked to hand back as they are for a steer of the same sender. If the turn ends before
  another step, the message waits like any other queued one: it starts a turn of its own from its old
  place, with its own settings, and a new request can move it into a later turn. It is never dropped:
  an expiry it was sent with no longer counts. A newer message with its dedupe key still replaces
  it, and `session.retract` still withdraws it.
- `delivered`: it had already started a turn or joined one.
- `not_promoted` with `no_active_run`: no turn is active that a steer could join, so it keeps waiting
  as before. A turn paused for a restart or for a held tool call counts as active, one that waits for
  a sign-in, an account's limit or a spending limit doesn't.
- `not_queued`: the caller has no such message, or it ended without being delivered.

`request_id` (1 to 128 printable ASCII characters) names the request. The first answer is stored
before it is given, and a repeat gets the same answer, also after a restart. The same `request_id`
for another message is refused `request_id_reuse`. The message's own states and receipts don't
change. A chat that is frozen for a move to another harness refuses `session_moving`. While the
module shuts down for a restart the request is accepted, and the turn takes the message when it goes
on. Recorded examples are in `crates/broca-module-serve/tests/samples/broca-send-promote-v1/`.

Broca declares `retract_own_send` with `retract`. On a session with a recorded owner,
`session.retract {submission_id}` also admits the submission's recorded daemon-attested
sender: the delegated sender for an ordered send, the attested principal for an ordinary one.
Request-body sender claims never grant access. Missing,
unverified or ambiguous attribution grants no exception to the owner's existing path.
Answers and durable tombstones are identical to an owner's withdrawal: `retracted`,
`already_started` or `not_pending`. A delivered steer is `not_pending`. This does not
extend `run.cancel` by itself, or change sessions without a recorded owner.

Plan-named senders may share a `send_id` without sharing a submission. The first sender
keeps the legacy run ID; a later delegated sender colliding with another recorded sender
uses `<legacy-run-id>-sender-<digest>`, where `digest` is the lowercase, 64-character
SHA-256 of the fixed bytes `v1\0reserved\0` followed by the daemon-stamped reserved
principal's `module_id` in UTF-8 (`\0` is a NUL byte). This versioned identity encoding
does not use serde or any other principal fields. Its submission ID remains `sub-`
followed by that run ID. Retries and `send.status` resolve the same ID from durable
attribution, including after restart. Owner IDs and the first episode's recorded model,
tool configuration, owner scope and plan manifest are unchanged.

## 12. Session actors

One in-process actor per open session, reached through a registry; every `session.*` and
`run.*` op for the session goes through it. The registry's slot states, the actor's lease and
when it closes, and how races between a send, a close and a reopen resolve are described in
[session actors](session-actors.md) §2-3. A subscriber across a close has its route closed and
resubscribes from its durable cursor on re-open. Parking an idle actor is the exception: the
subscriber's route stays open while the registry waits for the actor to reopen. Durable queued
work also wakes the actor, even when the latest run has already finished, so a crash cannot
leave the queue idle.

## 13. Cancel token + provider watchdog (core change)

`run.cancel` admits the session's owners. Broca also declares `run_cancel_by_interrupt`:
an attested named sender whose current effective grant has `interrupt: true` may cancel
with omitted `at` or `at: "now"`, but never `step_boundary`. The latest accepted refresh
controls this grant even before its execution plan applies; removed senders and callers
named only in another session are refused `scope_owner_mismatch` without writes. Sender
cancels use the same `"ack"` / `"not_active"` replies and `cancelled` terminal as owners,
with no sender field added to either. The accepted sender stop is durable before `"ack"`,
so recovery finishes the cancellation without dispatching an in-flight call again.

Omitted `at` (or `at: "now"`) retains immediate cancellation:
the model stream is cancelled and sent tool calls retain the existing at-most-once recovery
rules. `at: "step_boundary"` finishes the in-flight model step and its entire tool batch,
records the results, and writes no further `StepStart` before `RunEnd{Cancelled}`.
Discovery advertises `run_cancel.at: ["now", "step_boundary"]` under the existing `run_cancel`
capability group. An unlisted or non-string `at` is refused as `invalid_params` naming `at`,
with no writes. Both modes answer the JSON string `"ack"` or `"not_active"`.

`reason`, when present, is a nonempty snake_case word; a malformed value is refused as
`invalid_params` naming `reason`. It does not change admission, the cancel point or the reply.
A later cancel can supply a missing reason, and omitting it never removes one already stored.
`person_stopped` also tells a tool provider to close its approval: Broca sends `tool.withdraw`
for calls with a `call_key` that are still running, before cutting their requests. It also
withdraws unanswered held calls the run still waits on, including calls held as `running`.
A call handed back to run in the background is not withdrawn. Broca stops without waiting for
the provider's answer and retries an explicit refusal of `arguments.reason` once without that
member. Recovery reads the reason from the session log. Other valid words are preserved and
passed along on withdrawals Broca would have made without a reason.

`session.stop_all` supplies `person_stopped` internally; its request still takes no `reason`.
So does an interrupt from a plan sender marked `person: true`, if the stored message is neither
a notice nor speaking for someone else. Scope endings, moves, retention and shutdown are not
person stops.

A boundary request is durable (a `CancelRequest` record) before `"ack"`. Duplicate boundary requests are idempotent; a later immediate request durably
escalates it. Recovery never repeats a sent call or starts another model step: it completes
recorded tool work using the existing dispatch evidence, or repairs ambiguous calls with
their unknown-outcome results. A model response lost in a crash is not regenerated. A terminal
the current step reaches first, including `completed`, `max_steps` or `error`, still wins.

A paused run is already at a boundary and is cancelled without another model step. A queued
submission is not an active run: cancellation answers `"not_active"`; use `session.retract`
to remove it. An active tool batch awaiting human approval still owns that wait, so boundary
cancellation waits for the decision/expiry and the batch's results; an immediate cancellation
can end the wait. V2 Setup, notices and rides finish within their call budgets before the next model request.
They do not create durable provider-wait states.

**What a stopped answer leaves (`stopped_reply`, llm-runner §6.2).** Broca declares
`stopped_reply`. For every run that ends `cancelled` while the model is still answering — by
`run.cancel` with omitted `at` or `at: "now"`, or by `delivery: "interrupt"` — broca keeps three
rules, and a reader may show the live words it already saw apart from the conversation and say
the model doesn't have them only because broca declares it:

- **The unfinished reply isn't kept.** None of the step's streamed text, reasoning or partial
tool-call arguments is written to a transcript record or placed as a message. `session.read`
(also with `include_originals`), `session.history` (raw and display), `session.entries`,
`run.result` and `session.subscribe` replay from `"start"` serve nothing of it; live display
deltas of the step are advisory only, and `RunEnd` clears the step's live replay state. It
takes no ordinal and no `§N§` part number: ordinals and `tag_base` advance only for placed
messages. The step's `StepStart` still names an announced `mid` (`g<generation>.<seq>`) that
was stamped on its live deltas; because no message is placed under it and sequence numbers
of durable records never repeat, that `mid` resolves to no message (`session.history` with
`from_mid` refuses it `unknown_mid`) and is never used again — a new run's `StepStart` mints
its `mid` from its own, later `seq`. Only a step retried within an unended run after a pause
or restart reuses its announced `mid`, and a person's stop ends the run instead.
- **The model isn't told.** The next model request carries neither the unfinished part nor a
sentence saying a person stopped it. It carries the person's next message: for `delivery:
"interrupt"` the interrupting message itself (durable in the queue before the cancel, ending
that run `cancelled`, never `interrupted`, and starting the next turn ahead of plain queued
sends), and for `run.cancel` the next send's message. A cancelled HTTP stream is dropped and
not retried; a cancelled Codex/ChatGPT websocket attempt also retires its socket and clears its
continuation receipt, and a continuation is used only when the next request's `input` equals
the previous request's input plus that response's output items, so `previous_response_id`
can never carry a dropped reply into the next turn either.
- **Reads are the truth.** Everything the run keeps is durable in the same barrier as
`RunEnd{Cancelled}` (or before it, for results of an already-started tool batch), and
`run_finished` on `session.subscribe` is projected only from that durable end. So what is not
in `session.read` when `run_finished` arrives, the model never gets; what is kept in
`session.read` is what the next model request carries. Usage of the stopped step is reported
as before from `Attempt` evidence (`stopped_usage` / `stopped_after_start`) and the terminal
ledger `StepEnd` (`stopped: true`, which places no message): `run.result` and `run.status`
count it in `usage.stopped_steps` with estimated tokens, not in completed `usage.steps`.

Broca dispatches a step's tool calls only after that step's stream has finished and its
`Assistant` and `StepEnd` are stored, so no tool of an unfinished reply ever starts while the
reply is still arriving. When a reply's tool batch has already started and the run is
cancelled, that reply therefore stays with its calls and its results: running ordinary tool
calls are waited on to their answers, results are recorded as they arrive, provider-held calls
are closed with a recorded result, and then `BatchEnd` and `RunEnd{Cancelled}` are written
with no further model step in that run. The next run's model request carries that reply, its
calls and their results.

Outside these rules are `at: "step_boundary"` (which finishes the current step and its whole
tool batch and keeps that reply and its results before ending `cancelled`), a step cut by a
restart or lost connection (sent again), a reply cut at an output limit (§14.7), and a runner
shutdown or drain (pauses `restart` or ends `interrupted`, never a person's cancel). A run that
`session.stop_all` ended (§13.1) is under these rules as one that `run.cancel` ended at `now`.

The provider-call watchdog is separate from caller cancellation. A timed-out provider attempt
ends `Interrupted`, not `Cancelled`. A writer whose sync never returns remains a process-level
failure for the supervisor, not a bounded close-out; ownership is not released early.

### 13.1 Stopping everything a session runs

`run.cancel` ends the turn and nothing else: a command that was put into the background, a remote
build or a worker goes on. `session.stop_all {request_id, run_id?}` (llm-runner `stop_all`) ends the
turn and then stops those as well. It never withdraws a message.

**Who may ask.** Whoever may cancel the turn at once: the session's owners, and a module that the
plan's `senders` give `interrupt: true`. The right is checked on every request, also on a repeat.
Without it the answer is `scope_owner_mismatch`, and nothing is stopped or written.

**What happens, in this order:**

1. The active or paused turn is cancelled as by `run.cancel` at `now`. With `run_id` only that run is;
   one that has ended already needs no cancel. A `run_id` that isn't a run of this session refuses
   `invalid_params {field: "run_id"}`.
2. Once the turn's end is stored, the session's tool modules are asked, all at the same time, to stop
   what they run for it (`tool.stop_session` with the same `request_id`). Those are the modules of the
   tools that the run was started with (the given run, else the one just ended, else the latest) and of
   the tools in the plan in force. A module is also asked on each other computer that a tool route of
   the plan in force names, or that a call of that run went to. Each is asked over the session's own
   tool route: a module finds the work by the identity of that route.
3. Side questions (`session.fork_ask`) that are being answered are cut. Whoever asked gets
   `finish: "model_error"` with the usage so far, and the fork takes the next question.
4. The answer is stored in `run-index.db`, then sent.

**The answer.** `providers` has one entry for each module and computer. An entry for another computer has
`peer`, the name that the plan's tool routes give that computer; without it the module runs here.

| `outcome` | Meaning |
| --- | --- |
| `answered` | `items` and `more` are what the module said, unchanged. Expect kinds, outcomes and members that you don't know. |
| `no_answer` | It was asked and didn't answer in time, refused, or answered something that can't be read. |
| `not_declared` | It doesn't offer `stop-session/v1`, so it wasn't asked. |
| `unreachable` | There is no route to it: it isn't running, or its computer isn't connected. |

One module's trouble changes no other entry. `runner.items` lists the side questions that were cut,
as `{kind: "side_question", id: <fork_id>, label: "Side question", outcome: "stopped"}`.

**Time.** All steps together have 15 seconds, not each module; a repeat that waits for the first request
has them from then on. When the turn hasn't ended by then, the request is refused as
`stop_all_turn_not_ended` with `detail.class: "transient"`: no module was asked and no answer is stored. The cancel stays recorded, so send the same `request_id` again (see Repeats).

**No turn starts meanwhile.** A module stops everything that belongs to the session when it is asked,
so a turn that a waiting message started in between would lose its first commands. From the cancel
until the answer is stored, or until the request is refused or dropped, waiting messages keep waiting
and a new one is queued behind them (`pending`). They then start in their order.

A run that is paused, and that the request wasn't about, doesn't go on meanwhile either. It isn't
cancelled, and `run.cancel` still ends it. When it was due to go on in that time, because a limit
ended, a late result came or the runner restarted, it goes on by itself afterwards. So does one that
waits for a sign-in and whose own send is repeated: that repeat is answered `paused`, and needs no
other one. A run that is going is left alone, also when it asks again at that moment whether a sign-in or
a spending limit lets it go on.

**Repeats.** A request with the same `request_id` gets the stored answer: nothing is asked again, and
nothing that began later is stopped. The caller must still have the right to ask. A repeat that comes
while the first is going on waits for it, and runs itself if the first was refused.

A request that got no answer, because it was refused or cut, may only go on for the turn it was sent
in. Before Model Runner cancels or asks anything it records which turn is the session's latest, or that
there is none, also when `run_id` names an older one. A repeat goes on while the recorded turn is still
the latest. Otherwise it is refused as `stop_all_superseded` with `detail.class: "permanent"`, and stops
and asks nothing: "A later turn has begun. Stop it with a new request."

Model Runner invites a repeat only once that turn is on record. If it can't be recorded, because the 15
seconds are over, the vault is locked, a write fails or the runner is restarting, the request is refused
as `stop_all_superseded`, too, and stops nothing. The sentence is another one then, since nothing is known
about a later turn: "Model Runner could not confirm which turn to stop. Choose Stop everything again to
make a new request." What is certain about a request keeps its own refusal: `invalid_params`,
`scope_owner_mismatch`, `session_moving`, `session_held_elsewhere`, `expired`.

A request is kept for 30 days, or until the session is deleted. A session whose modules are being asked
is deleted only afterwards; `session.release` answers `pending` meanwhile. Another session that gets the
name of a deleted one never gets the deleted one's answers. This holds for one installation and
its `run-index.db` only. After a move to another computer, or when that database was lost, the same
request counts as a new one and can end work that began later. So don't repeat it by yourself then:
show what you know and leave a new press to the person.

A chat that is moving or lives elsewhere is refused as `run.cancel` refuses it. Recorded
examples are in `crates/broca-module-serve/tests/samples/broca-stop-all-v1/`.

## 14. run.status states and busy-vs-stale

Startup recovery seals runs left in flight by a previous process as `interrupted`, with
an optional `error` diagnostic on `run.status`: `{class: "transient", provider_code:
"previous_process_ended_unsealed", message: "the previous broca process ended without sealing
this run: host crash, kill, or power loss"}`. This is the `RunEnd` record's error, not a new
terminal reason. The control lane projects the diagnostic as `ControlUnit::Error` before the
`interrupted` terminal; that final reason remains authoritative. Export
facts carry `terminal_reason: "interrupted"`, but no interruption diagnostics. Graceful seals
keep their existing behavior and omit this diagnostic.

- **State enum:** `Idle | Active{run_id, step} | Paused{run_id, reason} | Interrupted{run_id} |
  Terminal{run_id, reason} | Error{run_id, detail}`. `run.status(session)` resolves the
  in-process active run first, then the session's records.
- **Timed account pauses:** the root `broca.jsonc` setting `max_same_account_wait` defaults to
  `15`. A non-negative integer caps the same-account wait in minutes; `0` disables that wait, and `"max"` removes
  the cap but still respects cache expiry. Other values refuse boot by name. The obsolete
  `account_limit_pause` key is ignored with one boot warning naming the replacement.
  The setting is loaded once at boot; changes take effect at the next restart, like other
  `broca.jsonc` settings. Each fresh run freezes only consent (`setting != 0`) on its
  `RunStart`; a new pause uses the executor's in-memory cap. For a source-classified transient
  account limit,
  `wake` is the latest blocking reset/retry floor (including any scheduling jitter),
  `cache_expiry` is the last 2xx attempt's send time on that account in this session plus the
  run's frozen cache TTL (explicit 5 minutes or 1 hour; unknown means 5 minutes), and
  `cap = now + setting` (`"max"` has no cap). Pause only if
  `wake <= min(cache_expiry, cap)`. A 2xx response counts even if its stream did not complete;
  a refusal cannot refresh the cache. No accepted response on this account means no pause.
  A declined wait can lead the run to ask routing for another account. A committed pause
  replays its recorded wake without re-deciding these bounds and resumes on the same frozen
  selection, never through a routing account switch. `run.status` reports `state: paused`,
  `reason: account_limit`, `pause_reason: account_limit`, the original structured error and
  optional `resume_not_before_ms`. The durable subscribe `paused` control carries the same
  floor after its barrier; the subscription stays attached for ordinary resume progress.
  `session.head.last_run_state` remains reason-only, with no new ordinal or deadline member.
  An idempotent resend returns the pause/current continuation rather than scheduling a second
  execution. Unrelated sends and steers receive `run_paused`; cancel remains available.
  Newly stale reset refusals retain the terminal path and increment the always-present lifetime
  health metric `account_limit_stale_resets`. `health.check.metrics.account_limit_pause_declined`
  always reports lifetime counts for `disabled`, `no_accepted_response`, `cache_expires_first`
  and `beyond_cap`; each decline logs reset, wake, cache expiry, cap and reason at info level.
- **Routing capacity wait:** when routing refuses a mid-run quota continuation with `no_route`,
  `detail.reason: concurrency_full` and a future `detail.reset_at_ms`, the step can pause once
  with `pause_reason: account_limit`. `awaits.party: runner` and `resume_not_before_ms` describe
  a wake at the recheck time, capped at 30 minutes. The routing recheck time and reason appear in
  `error.account_continue.until_ms` and `.reason`, separate from the provider's reset and retry
  hints. At the wake the step re-enters on its frozen account; another wall can ask routing to
  move it. A second refusal cannot renew the wait in that step, even after a restart. An
  ordered send refused at admission does not pause: its run-shaped error retains the original
  routing detail at `error.detail.routing_detail`. A `concurrency_full` admission refusal still
  reports the routing wait time as `error.resets_at_ms`. On a usage-limit refusal, the time
  to ask routing again is not the time the provider refills an account. A direct refusal
  reports that wait in `detail.retry_after_s` and `detail.retry_after_secs` when known.
  A queued send reports it in `error.retry_after_secs`. When routing gives both a time and
  a delay, the time wins. The runner rounds the remaining wait up to whole seconds when
  it receives the refusal. With only a delay, the runner uses that delay. Neither path
  uses a quota recheck as `resets_at_ms`. A run that reached the provider can still report
  its account's own reset.
- **Waiting while a saved reset is used:** when every account a request may use has reached the
  provider's limit, routing can have one of the person's saved resets used, and meanwhile
  answers with `detail.waiting_for: saved_reset` and a time to ask again. Broca waits for it in
  two places. A send in the queue whose run is refused with `no_route`,
  `detail.reason: concurrency_full` and this `waiting_for` stays queued: its sender hears `pending`,
  `session.send_status` keeps saying `pending`, and its run is asked for again under the same
  run id. The session stays open and takes every command. Later sends queue behind it, an
  interrupting send goes ahead at once, `session.retract` takes it back, and `run.cancel`
  answers `not_active`, as for any queued send. A step at a quota wall waits in place when the
  continuation's `hold` or its `concurrency_full` refusal carries the member; `run.status` stays
  `active` with `step.phase: retrying`, and a cancel or a shutdown ends the wait at once. Broca
  asks again at the time routing names, no sooner than 1 second and no later than 15 seconds
  from the answer. An answer 90 seconds after the first one, any other value of `waiting_for`
  and an answer without a time have the effect described above. Nothing about the wait is
  recorded: after a restart a queued send asks again by itself, and an interrupted step is sent
  again. A send started directly, whose caller waits for the answer, is refused at once with
  `resets_at_ms`.
- **Waiting without a network:** a model request that couldn't connect is tried again for 30
  minutes, and then the step ends with the transient `connection_failed` (or `proxy_unreachable`,
  see "A proxy between the runner and the provider"). Before each new try the
  runner asks whether this computer has a network at all. It asks the same before it retries a
  request that was sent and then lost its connection: no answer came, or the answer was cut in the
  middle or fell silent, over HTTPS or over the ChatGPT WebSocket. An answer with an error status
  is no lost connection. The computer has a network when a provider answered any
  run of this process after the failure, when a TCP connection to the request's own host and port
  opens, or when one to `models.cortexkit.io:443` does. For a request that goes through a proxy,
  the proxy is asked in place of the request's host; the other connection stays direct, so a
  laptop that left the network of its proxy counts as connected. These connections carry no bytes;
  each gets 3 seconds, one question is asked at a time for the whole process, and an answer stands
  for 10 seconds. While the answer is no, no attempt is made or recorded, the question is asked again
  every 15 seconds, and the step waits without a limit. Once it is yes, the request goes out at
  once, with the bytes rendered at first and a token that is valid then, and the 30 minutes start
  anew. Meanwhile the run is `active` with `awaits: {party: "runner", reason: "no_network",
  since_ms, message: {text: "Waiting for the network.", from: "runner"}}` on `run.status`,
  `session.head` and the subscribe stream. It has no `next_ms` and no `deadline_ms`: nobody knows
  when, and broca doesn't give up. While there is a network and only the provider can't be
  reached, `awaits` is an ordinary `provider_retry` with `next_ms`. A lost connection is then
  retried after the ordinary delay and within the ordinary limits. A provider that takes a request
  and sends no byte for 300 seconds may bill it all the same, so a second such silence in the same
  step ends it, while this computer has a network. (Requests to OpenAI's Responses API, with an API key or a ChatGPT sign-in, follow
  [Codex's retry rules](chatgpt-websocket.md#retries) instead.) With or without a wait, the lost
  attempt keeps its record and counts as a retry; the wait spends none of those limits. The plain
  30 minutes or the ordinary retries apply,
  and nothing is asked, for a host on this computer or in the local network (loopback, private and
  link-local addresses), for a refused certificate, for a proxy that refuses or wants a sign-in, and
  for the run of a send with `one_shot` (`llm_complete` among them), whose caller waits in a call
  of its own. A cancel ends the wait at once. So does a restart: a step that waits without a
  network has no request out, so the run pauses for the restart right away, in an accepting drain
  too, and sends the step again afterwards. Such a pause isn't one of the cuts that end a run with
  `restart_loop`, except when the step's newest attempt was sent and lost its connection: then it
  counts as one cut, and later restarts in the same outage, whose attempts can't connect, don't.
- **A proxy between the runner and the provider:** every connection to a provider takes the proxy
  that is set on the computer: the one from `HTTPS_PROXY` (`HTTP_PROXY` for an `http://` address),
  else from `ALL_PROXY`, else from the network settings of macOS or Windows. This computer and
  private addresses go direct, and so does what `NO_PROXY` names. The proxy is looked up for each
  new connection, so a change of the network settings needs no restart. A script that chooses the
  proxy isn't run. A proxy that fails is never gone around. When a step ends because of it, the
  error's `provider_code` says how, and its message names the proxy's host and port, never its name
  or password:
  - `proxy_unreachable`, transient: the proxy can't be reached, doesn't open the connection within
    its 30 seconds, or its setting can't be used. It is retried like any failed connection.
  - `proxy_wants_sign_in`, permanent: it wants a name and password that it didn't get. The step
    waits two minutes.
  - `proxy_refused`, permanent: it doesn't connect to this host. The step waits two minutes, or 30
    when the host answered earlier in this process, since a proxy also refuses while the line behind
    it is down.

  After a step has ended with one of the two permanent codes, the next steps for that host end at
  their first attempt while the same proxy answers the same. The attempts' outcome is
  `connect_failed` for all three: nothing was sent to the provider. For a provider at an `http://`
  address, a proxy's refusal is an ordinary HTTP answer with its status, such as 407. The failures
  of decision models keep their codes and carry the same sentence.
- **A queued send whose run is refused for the moment:** a send in the queue whose run is refused
  before its start because one of the runner's helpers isn't there stays queued. These refusals
  are the retryable `transient` of a vault listing, a sign-in or a model catalog that can't be
  read yet, a routing module that gives no answer, and routing's own `routing_not_ready` and
  `account_selection_unavailable`. Its run is asked for again under the same run id after 2
  seconds, doubling to 60, for up to 10 minutes of time in which this computer has a network (see
  "Waiting without a network"; a queued send has no provider host yet, so only
  `models.cortexkit.io`, the proxy to it if one is set, and the answers of providers count). A
  computer's sleep doesn't count either. After that the send ends with the refusal. A vault that
  is reloading (the daemon refused twice to forward the request to it) has the next item's
  five-minute rule instead, not this ten-minute window. Everything else is as in the wait for a
  saved reset above: the send stays `pending`, without `send_awaits`, one send of a session waits at a
  time, an interrupting send goes ahead at once, `session.retract` takes it back, nothing is
  recorded, and after a restart it asks anew. Every other refusal still ends the send at once: a
  permanent one, a used-up account limit, whose refusal says when to try again, one the send may
  have caused itself, and a `transient` one that can't pass for this send: the session's scope has
  ended, or the plan change waiting to apply is damaged in the store. A send started directly is
  refused at once, as before.
  - **What the store can't give yet counts the same.** A queued send whose record, order, tools or
    plan can't be read when its turn comes waits by this rule when the read can succeed later: a
    failed read, or a part under a storage key that is granted and hasn't loaded. When a key loads,
    its run is asked for at once. A part that is damaged, or that no granted key opens once all have
    loaded, ends the send. So does a plan, class or service tier that refuses its run: with the
    code, class and message that a direct send is refused with.
- **A queued send that waits for the credential vault, recorded and told:** this build always
  stores the wait and tells the sender about it; builds from 0.4.285 on can read it. Its recorded
  answers are pinned for readers in
  `crates/broca-module-serve/tests/samples/broca-vault-wait-v1`. A send whose run a reloading
  vault refuses waits like this:
  - The time of the first refusal is stored with the send (`SendWaiting`, see
    [Session storage](session-store.md)) before anybody hears of the wait. Its end is five minutes
    after that, always: a later refusal, a restart of broca or another wait in between doesn't move
    it. If the time can't be stored, the send ends with the refusal.
  - While it waits, `send_awaits` is `{party: "runner", reason: "credential_vault_unavailable",
    since_ms, deadline_ms}` in the answer to `session.send`, also when the same send is repeated,
    and in `session.send_status`. `session.head` lists no queued sends and doesn't change. A module
    that sent it gets a send state notice when the wait begins and when it ends without a start.
  - The run is asked for again after 2 seconds, doubling to 60, and for the last time ten seconds
    before the end.
  - When something else refuses the run, the wait for the vault is over: `send_awaits` goes, and the
    send ends or waits by that refusal's own rule. If the vault refuses it again later, the same two
    times are announced again, and past the end the send ends at once.
  - At the end the send answers `not_delivered` with the reason `credential_vault_unavailable`, so
    its sender can send the same words again. Its run ends `error` without a model step, with
    `class` and `provider_code` `credential_vault_unavailable` and `cause: "module_reloading"`. The
    send and its run end in one record. That happens on time, also while an interrupting send's run
    is going or the vault hasn't answered the last try. The event stream announces such a run only
    when no other run of the session is open.
  - No run starts after the end. A run asked for in time is refused if its start would be written
    later, and one whose start was written in time goes on, however long the disk takes to confirm
    it. After a restart past the end, the send ends without a try.
  - `session.retract`, an expiry of the send's own, a newer send with its dedupe key, an interrupting
    send and a move to another harness come first, as for any queued send.
- **The run's own account after a quota wall:** routing may offer an account that already
  refused the step, once it has seen the account open again. The step takes such an account
  once more. An account that refused the step twice, or that lost its sign-in during the step,
  is not taken, also after a restart.
- **Run ids survive restart:** run-keyed ops find a run through the session store's id index,
  and a resumed run keeps its original `run_id`.
- **Busy-vs-stale:** `session.send` on a live-active lineage returns `session_busy{run_id,
  state}` vs `lease_stale`.
- **Reading a terminal promptly:** `run.status{run_id}` resolves the live actor's state first,
  then the session's records. A consumer that needs the terminal at the moment it is written
  reads the subscription stream.
- **`TransformUnavailable` is read, never written:** older records carry it, and readers report
  it (`run.status`, `session.read`), but this build never ends a run with it. It is terminal, not a pause: a pause preserves a resolvable nonterminal
  cause and the same run rather than sealing the episode.
- **Active step liveness (`step_liveness`):** run-keyed `run.status` includes `step` once an
  active run has started its first model step. `phase` is an open string: `awaiting_response`
  before a model response record; `streaming` once records arrive; `running_tools` while tools
  execute or are held; `waiting` when the run's `reason` and `deadline_ms` describe a bounded
  context or compaction wait. Broca also uses `preparing` for setup and handoffs with no request
  in flight, and `retrying` during retry backoff, including waits for a connection that could
  not be established before sending a model request. Model deadlines apply only in
  `awaiting_response` and `streaming`.
  `last_event_at_ms` is the latest complete model response record on this attempt, including
  keepalives, and is absent until the first record. `idle_deadline_ms` and `content_deadline_ms`
  are the transport's live deadlines in `awaiting_response` and `streaming`. The idle limit is
  300 seconds from the last record (or HTTP response headers), with a 30-minute first-header
  allowance for loopback and private HTTP routes. The content limit is 30 minutes from the send
  or most recent text, reasoning or tool-argument record, including ChatGPT. When either limit
  expires, the transport stops the attempt; the retry policy may start a fresh attempt with new
  deadlines. A caller can read again at the earlier deadline, rather than managing its own timer.
  Live diagnostics still include `step_id`, `started_at_ms`, `attempt`, `attempt_started_at_ms`,
  `last_content_at_ms`, `max_content_gap_ms` and `max_content_gap_ended_at_ms` when known. Times
  are Unix milliseconds. Attempts are zero-based, content diagnostics reset on reissue, and gap
  fields are absent until two content records arrive. See the real-serve fixture at
  `crates/broca-wire/tests/golden/run_status.active_with_step.json`.
- **A queued send's run id (broca extension).** A queued send's reply names only its
  `submission_id`, `sub-<run_id>`; the run it would start takes that `run_id`. Core derives the
  run id from the submission id and polls `run.status` and `session.read` on it, so broca answers
  that id for as long as the send exists, even when the send never becomes a run of its own (a
  send using the `delivery_order` group can be delivered into the run already going). The
  llm-runner role contract does not define these answers: there an id naming no run answers
  `unknown`, and llm-runner will not adopt them. Core (the
  session's owner) needs them until it tracks each send by its `send_id` instead of by this run
  id. The answers come from the session's records alone, so they are the same on a live session
  and a closed one, before and after a restart:
  - while the send is queued: `{state: "pending"}`
    (`run_status.provisional_pending.json`);
  - delivered into a run X that was already going (as a steer, with a tool result, or as a
    turn-scoped system message): X's whole status, exactly as `run.status {run_id: X}` answers
    it, plus `delivered: {as: "step", ref}` naming the stored message
    (`run_status.provisional_delivered_steer.json`, taken after a restart). The answer has no
    `run_id`, so once `ref` names the message it doesn't say which run the message joined. Take
    the run from `session.send_status`. `run.cancel` on the send's run id answers `not_active` and
    never cancels X;
  - started its own run (`idle_start`, or the plain queue): that run's status, with no
    `delivered` (`run_status.provisional_started.json`);
  - ended undelivered: `{state: "superseded"}`, `{state: "expired"}` or
    `{state: "retracted"}`, for good;
  - not delivered when its run was due, with the reason in its record: the run's own status,
    `{state: "error", error, awaits}`, where `awaits.since_ms` is when it ended. The send itself
    answers `{state: "not_delivered", run_id, submission_id, reason}`. This build writes one when a
    queued send waited in vain for the credential vault (`reason` `credential_vault_unavailable`);
    other undelivered reasons in such a record, such as `catalog_withdrawn`, it only reads;
  - of unknown delivery, for good: the session's stored log was damaged while the send waited, so
    nothing says whether it was delivered. The send answers
    `{state: "finished", submission_id, delivered: {as: "unknown"}}` and names no run, and
    `run.status` answers `{state: "unknown"}`. It may have run, so nobody sends it again.
  An identical re-send, `send.status`, and `session.send_status` report the queued send's fate
  (§9 of the llm-runner role contract). Once delivered into X, they answer X's state with `run_id: X` and
  `delivered: {as: "step", ref}` (below). Once a send starts its own run Y, whether immediately or
  from the queue, `session.send` and the status methods answer Y's state with `run_id: Y` and
  `delivered: {as: "turn", ref: Y}`. These receipts come from durable delivery or start records,
  so a restart never takes them back to `pending` or absent.
- **A step's receipt (`delivered: {as: "step", ref}`):**
  - `ref` is the `mid` that `session.read` serves for the message. If one send placed several
    messages, it is the first one's. This holds for a steer, a promoted message, and a queued send
    delivered in `steer` or `turn_system` mode, in the answers of `session.send`,
    `session.send_status`, `send.status` and of `run.status` on the send's run id.
  - A send that rode on a tool result (`tool_result` mode) has in `ref` the `mid` of the message that
    holds the result, beside `call_key`. If that message isn't stored yet, `ref` is absent and is
    added once it is. `run.status` on the send's run id gives `call_key` too, which it doesn't for
    a receipt that names the run.
  - `run.status` on the run id that a queued message was given has no `run_id`, so when its `ref`
    names the message that answer doesn't name the run the message joined. `session.send` and
    `session.send_status` do.
  - `as: "turn"`: `ref` is the id of the run the send started.
  - The message is stored with the delivery (see [Session storage](session-store.md)), so the
    receipt stays the same after a restart, a seal and an undo that takes the message away. A
    delivery recorded without its message keeps answering with the run's id, and one recorded with
    it keeps naming the message. Take the run from `run_id`, never from the `ref` of a step, since
    both forms exist in stored sessions.
  - `crates/broca-module-serve/tests/samples/broca-delivered-message-v1` has the recorded answers.

### Run waits on the new storage

Sessions kept by `broca-session-store` (see "Temporary storage cutover" above) additionally
report llm-runner's optional `awaits` object on
`run.status`, `session.head.last_run_state` and subscribe status/paused controls. Legacy
storage omits it, and broca does not yet declare the `run_awaits` capability. A held tool is
`active` on all three surfaces with `party: runner`, `reason: tool_held`. The internal durable
tool-held pause records where to continue the same held tool batch after a restart; it is
not a caller-owned pause. Account-limit and
restart pauses wait on the runner; sign-in pauses wait on a person. Known automatic resume
times appear as `next_ms` only while future. The old `reason`, `deadline_ms` and
`resume_not_before_ms` fields retain their meanings.

In-step provider retry waits are actor-held memory, never durable records. They appear once
the wait has lasted a second, or immediately when a delay of at least a second is known or when
nobody knows how long it lasts (`no_network`).
Subscribe carries live wait changes as display events, `event.type: run_status`, with no durable
cursor. A plain subscriber attaching during a wait also gets a status snapshot rebuilt from the
actor-held retry slot; a cleared wait or a passed `next_ms` cannot reappear on replay. A subscriber
that opts in to `block_order` gets only the reset, announcements and deltas in its display
snapshot; it can read the current wait on `session.head`. Older readers decode an unfamiliar
display event as `DisplayReset`, clearing their buffered token text. Broca emits retry status only
after abandoning a failed generation and before another attempt produces text. An old reader's
`DisplayReset` therefore clears only abandoned or empty text, never a live generation. The retry
slot is cleared before the next attempt and when the step ends.

Terminal errors carry the same ending `awaits` on status, head, error/run-finished controls
and `run.result`, using the recorded run-end time. Other terminals omit it, and nonterminal
results never carry it. When a stored error has no code, the shared served-error boundary
supplies one from its caller-facing class: `transient`, `auth_required`, or `context_overflow`;
all other classes use `provider_error`. This applies on both storages and does not rewrite
stored records. Existing codes and finer provider diagnostics stay unchanged. Error endings
on `broca-session-store` use that normalized error for `awaits`. Terminal reason fields keep each
surface's existing encoding.
An account display name is the frozen credential key's explicit label, else a cached vault
row's nonblank email, never an opaque account or credential ID. Quoted messages retain their
known provider/runner origin; unknown provenance and deliberately withheld WebSocket text
remain absent.

### Attempt content telemetry

`model_attempt_finished` optionally carries `first_content_at_ms`, `last_content_at_ms`,
`max_content_gap_ms`, `max_content_gap_ended_at_ms`, `content_bytes`, `non_content_bytes`,
`event_types`, `non_content_bytes_after_last_content`, and `events_after_last_content`.
The maximum content gap is the longest interval between consecutive real-content events, and
its end time is the later event's timestamp. Both fields are absent with fewer than two content
events. Provider and model come from the run's `run_started`. These fields are informational
and need no reader feature; older readers ignore them.

Content is explicitly classified per wire family: text, reasoning/summary, function-argument,
and refusal deltas. Lifecycle events, completed item snapshots, signatures, usage, pings and
keepalive comments are not content. Unknown event types are non-content and carry `unknown:true`
in the tally. SSE and WebSocket data bytes count UTF-8 payloads (including JSON envelopes), not
SSE framing; SSE keepalives count comment bytes. Bedrock counts event JSON payload bytes.
The tally holds the top sixteen event types by count, ties ordered by name, plus an `other`
bucket for remaining types. Each entry has `event_type`, `count`, measured `bytes`, and optional
`unknown`. WebSocket ping/pong are exposed by the socket pump without their payload lengths:
their counts are observed but their byte count, and any aggregate containing it, stay absent.
Exact counts are retained until the attempt ends so a late frequent event can enter the top sixteen.

No observed content means absent content timestamps, content byte count and suffix counters,
not synthetic zeroes. Once content is observed, the suffix counters reset to measured zero;
subsequent non-content records increment them. A byte class never observed stays absent.
This telemetry and the attempt log's `last_content_ms` do **not** change the existing idle or
content deadlines, retry policy, or rate-floor policy.

Provider-attempt ordinals are scoped to the episode's step. A refusal resend and a
resume of an unfinished step continue after that step's largest durable attempt ordinal;
live `step.attempt` uses the same offset. These ordinals are not stable global IDs.
Accounting event IDs use `lineage_id:wal_seq`, and timestamps are not join keys.

## 15. session.read consistency + pagination

`session.read` cuts each page from one view of the session. The response's optional
`head: {wal_seq, sub_index, incarnation, digest}` is the last durable control unit covered by
that same view. `session.subscribe {from: head}` therefore
starts strictly after the read snapshot without a race, gap, or duplicate.

An explicit `from_ordinal` is one-based (`0` aliases `1`) and returns the forward range
`[from_ordinal, from_ordinal + limit)`, capped at the transcript's end. With no cursor the newest
page is returned. `next_from_ordinal` is present only when more entries follow. To walk backward,
request `from_ordinal = max(1, first_ordinal - limit)`.
There is no direction field, and `session.read` refuses one with `invalid_params`.

**Leniency is per-operation, not a property of the surface.** `run.status` and
`session.read` are STRICT, because absence there changes the question: a misspelled `run_id`
produces `run_id: None` (SESSION status), and a misspelled `from_ordinal` produces the newest
page instead of the range asked for. Either way the caller gets a well-formed answer about the
wrong subject. `session.send` stays lenient for the opposite reason: it accepts additive optional fields, and a newer caller against an older daemon must degrade
rather than fail every call. Lenient is not silent: the module logs each top-level
`session.send` key it does not read, and each unread key inside `model`, at warn (`broca.wire`),
naming the key and the caller's harness, once per key per process. `model.variant` is read, so it
is never reported as unknown. Before making an operation strict, verify that its
callers do not send unsupported fields and check compatibility tests.

Each entry's `ordinal` is its stored position plus one. Mids of older logs stay `m<position>`;
logs whose first `RunStart` has `compaction_plan_version` use `m<lineage-prefix>.<position>`,
where the prefix is the lineage's first eight hex characters. Never derive a mid from an ordinal.
Native sessions on the new storage mint unique message ids, including after a cancelled step
announced an id but placed no message; converted sessions retain their positional ids and may
reuse that abandoned position for the next message.
Every head/read/history page, even empty, carries `history_version` and `incarnation`. A durable
address-keyed high-water row survives log retention and recreation. An absent log reads as
`unwritten`, without creating a log, lease or history row. Destructive same-lineage recovery
fences reads with retryable `history_rewriting` until its writer has durably finished.
`session.resolve`, tag rows and model-view read pages are not served in llm-runner 0.8.
On the new storage, the base llm-runner `history_version` is one above the head's stored version
because replies are cleaned of tag notation where their writing run says to clean them
(`EntryFacts::clean_reply`). The display lanes and their attach snapshots show such a reply's text
cleaned the same way; its `assistant_message` control unit keeps the text as written. File
imports, including harness moves, also clean tag notation from imported assistant replies on
display. For these sessions, `session.read`, `session.history` and
`session.head` add `2^52` to the base version so a client discards pages cached with raw replies.
Starting or ending a run and changing the applied view do not change this offset. Clients compare
versions for equality, not order. Stored history versions, output-reference ids, compaction
entries and run notices are unchanged.

**Display facts (opt-in).** Broca declares `read_display_facts`. On transcript reads,
`include_display_facts: true` also exposes the recorded assistant `completed_at` and readable Responses `reasoning_summaries` indexed by stored content part, never opaque or encrypted reasoning; default message bytes and digests are unchanged.
`created_at` is an opt-in host creation fact on any role: send entries use recorded acceptance (including original queue/steer acceptance), and native assistants use the producing request's recorded send time, never row-write, ingest, finish or serve time. Unknown facts stay absent; `written_at` keeps its existing meaning, and host clock steps impose no ordering against completion.
Rows cached before display-fact timestamps were recorded omit those facts; the nullable columns are added without defaults, backfill or an index in the `store.schema` boot step `message_display_fact_times`.
`include_display_facts: true` adds a stored `client_message_id` to its user entry and
`tool_times` to an assistant entry carrying calls, beside `mid`, never inside `message`.
Calls remain in message order. `started_at` is the recorded dispatch time;
`finished_at` is that call's recorded answer time, not the batch's closing time.
`unanswered` names a recorded closure without an answer (`interrupted`, `cancelled`,
`denied` or `not_executed`). A call that got no answer after somebody asked for the run's
cancel has the `outcome` `cancelled`, also when it had been sent and its effect is unknown;
without such a request it is `interrupted`. Missing facts stay absent. Display-history tool parts
expose the same times and closure reasons. Default transcript reads and raw history do
not request these timing facts. Reads containing tools nevertheless load the sidecar's
exact native outputs to keep envelope notices out of application message content.
Because broca also declares `call_identity`, each call's opt-in timing item copies its
projected `call_key` and `schema_pin` when known. The key identifies the durable call;
the pin encodes the tool name, schema digest and semantics version frozen at dispatch.
Both read envelopes and display rows
use the same stored strings, not a current tool catalog. A prepared call declined before
dispatch keeps its key but has no dispatch schema pin.
`reply_model: {provider, model}` on an assistant entry names the model that wrote it, as recorded
with it. It is absent when nobody recorded one, and on an entry that a runner wrote itself. A move
package carries it, so a reply that came along has it as well.
`joined_sends: [{part, start, end, sender, …}]` on a user entry says that another runner's host wrote
several sends into this one message, and which bytes of its texts are whose words. The entry and its
display-history row carry it, for messages that came with a chat and for closed ones. Broca never
joins sends itself, so no other message has it, and raw history leaves it out.

**Who changed a message.** `changed_by: ["<module id>", …]` on a user entry names the modules that
changed the message before it was stored, in the order in which they did. It doesn't say what they
changed. Every read has it without a flag: `session.read`, both forms of `session.history`, and the
`message_started` and `message_finished` events. `digest` and `part_digests` don't cover it. A
message that was moved here with its chat keeps its `changed_by`. The text from before the change is
stored nowhere, see [Step-transform routes](step-transform-routes.md#the-persons-messages). A move
package made here doesn't carry the member yet: another runner refuses a package with a fact that it
doesn't know, so every runner has to read it for one release first. Recorded examples are
in `crates/broca-module-serve/tests/samples/broca-changed-by-v1/`.

**Messages that came along with a chat.** A message that a move brought into a session is served as
it was before the move, whether broca or another runner wrote it: with its `run`, `completed_at`,
`part_orders`, `rich_ui`, `model_fallback`, `delivered_as`, calls, times and notices, and with what
only another runner records (`host_parts`, `host_frames`, `runner_entry`, `file_names`, a call's
shown name). Each member needs the same opt-in as on broca's own messages: `run`, `delivered_as` and
`tool_calls` none, `rich_ui`, `reply_method` and `turn_end_word` their own, every other one
`include_display_facts`. `file_names` needs it too, except on a page of closed rows.

- `run` names the run that wrote the message in the session it came from. The new session never ran
  it, so `run.status` and `run.result` don't know it.
- A reply that came along has no output references: its display row has no `output_refs`, and
  `session.output_refs` refuses its set. They are known only where the reply was written.
- The message itself can differ where the move has no place for something: the failing module of a
  tool error (its text still names it), and blocks that only a provider can read when no request can
  send them back. After such a block the part names move up.

For sessions held by `broca-session-store`, an assistant reply routed to the refusal fallback
carries `model_fallback: {requested, answered, by, cause, category?}` on a `session.read` entry
with `include_display_facts: true` and on its display-history row. The requested id comes from
`RunStart.model`; `StepStart.mid` links the reply to its `StepEnd`. A recorded client route
distinguishes `refused_here` (a retry of this step) from `round` (a prior refusal). A recorded
provider fallback iteration can also establish a handoff. Both ids are provider-qualified like
the row's `model`, and the answered id must match the reply's stored origin. The category is
omitted if the provider did not record one; a schedule alone or model names in text never prove
a fallback. This changes no stored messages, model-bound bytes, content digests, tags,
compaction or message identity.
The fact is a bounded, non-encoded session projection populated while existing append,
open-log load/view and recovery folds pass the evidence. Reads never fetch ledger records
to establish it. A sealed transcript or checkpoint alone lacks that evidence, so a fresh
view may omit an older fact, as may cache eviction; absence means no claim.

**Message marks.** Broca declares `message_marks` and `notice_with_speaks_for`. A scoped
session's attested owner can send `speaks_for: {agent_id, name?}`, where `name` is a
display-only 1–64 printable ASCII byte string and never an identity. Any admitted sender can
send `notice: true` for its own automatic message. The owner may combine both marks on one
send for a Fonso's automatic message. Invalid marks refuse before opening
a writer. Flow- and run-stamped routes are senders, never owners. Marks are durable
metadata beside the entry: opted-in reads, raw history and display rows expose them;
default message bodies, content digests and `history_version` do not change. A send delivered
alongside a tool result is represented by `notices` facts and `notice_delivered` events;
these carry `speaks_for`, never a redundant `notice` flag.
An identical `send_id` retry compares normalized marks as well as the request: changed
marks refuse `send_id_reuse` with `detail.field` naming `speaks_for` or `notice`, while
absent and `notice: false` compare equal and retain the original answer. `speaks_for` is
compared whole, so a changed, added or removed `name` refuses naming `speaks_for`.
A runner without `notice_with_speaks_for` refuses a combined notice naming `notice`, and a
speaker's `name` naming `speaks_for.name`. The reader of names shipped one release before
the writer. Every stored speaker with a name has a must-understand `named_speaker` field
beside it. After named speakers have been written, rolling back requires
a build with that reader; older builds refuse such a record rather than drop the name.

**Kept notices.** Broca declares `notice_keep`. The session's scope owner may add `keep: true`
to a notice it sends, to say the notice carries the person's own words. `keep` without
`notice: true`, `keep` from any other sender, and `keep` on a send whose delivery order lets it
ride a tool result each refuse `invalid_params` naming the field, before any write; `keep:
false` is the same as absent. The mark is stored with the other marks and served the same
way: opted-in reads, raw history and display rows carry `keep: true`, and the notice's
compaction entries carry `notice.keep: true`, which tells the compaction provider never to drop
it on its own. An unkept notice serializes as before, so its entry digest doesn't change. A
`send_id` retry with a different `keep` refuses `send_id_reuse` naming `keep`. Every stored
kept notice has a must-understand `kept_notice` field beside its marks; its reader shipped one
release before the writer, and older builds refuse such a record rather than serve the notice
unkept.

**Compaction entry attribution.** A marked send's user entries carry `speaks_for`
(`agent_id` and, when sent, `name`) in `session.entries` pages and `compaction.notice`
entries. This applies only when the session's compaction provider lists
`compaction-entry-speaks-for/v1` in its catalog entry. Broca reads that declaration from the
catalog at every Setup and keeps it until the next Setup. An actor that has not sent Setup
yet reads the catalog once for the provider the plan names. Every other provider gets
entries without the member. Attribution is outside every checksum, so it never changes entry
digests, `history_version` or views. On today's storage, entries projected before this
release keep no attribution until their projection is rebuilt.

**Media-only references.** Broca declares `media_refs`. `media: "media_refs"` on
`session.read` or raw `session.history` replaces byte-backed media outside tool results with exactly
the `media_ref` metadata served by descriptors, including decoded-byte SHA-256, MIME and
byte size. Large text, reasoning and tool arguments remain inline, without the descriptors
threshold. Existing `blocks`, `descriptors` and default reads keep their previous bytes.
All tool results, including media-bearing ones, keep inline's flattened text byte-for-byte,
including media markers and text above the descriptors threshold. Tool output has no
multi-part read form under the contract; placement of tool-result media references remains
undefined and is not invented by this renderer.

**Rich UI teaching stamp.** Broca declares `rich_ui_stamp`. A teaching provider's fetched
`system_text.rich_ui` value (`{dialect, catalog_digest}`) is frozen at admission, never read
from caller-supplied metadata or fetched again for later runs. Conflicting stamps refuse
admission as `plan_stale`, with `differences` naming the stamped providers in plan order.
Every assistant display row in `session.history` and the live `run_started` event carry
`rich_ui` when the run has a stamp. `session.head.last_run_rich_ui` describes only the
head's last run and is stored with its start. `session.read` includes `rich_ui` beside
each assistant entry's `mid` only with `include_rich_ui: true`; default reads keep their
previous bytes. All these members are omitted, never null, on unstamped runs, including
older manifests that did not freeze teaching metadata. User, system and tool messages
never carry the stamp.

**Declared tools (opt-in).** `include_tools: true` adds `tools` and `tools_run_id` to the
response: the tool list frozen on the durable `RunStart` of the session's LATEST episode
(`name`, `description`, `input_schema`, and `module` when the episode recorded one), in
recorded order, and the run whose `RunStart` it came from. It is copied from the recorded
tools as written, never rebuilt. The list comes from the same view as the page; reading it
costs an extra setup-part read, which is why it is opt-in. A session with no episode omits both fields (never `tools: []`); an episode admitted
with no tools returns `tools: []`. If the run's recorded tools cannot be read, the read fails
rather than omit `tools`, since omission would claim the session never ran. Without the flag the response bytes are exactly what they were before the
flag existed, and the request omits `include_tools` when false. `include_tools` is a known
field only in that spelling: `ReadParams` stays strict, so an older daemon refuses it with
`invalid_params` instead of silently answering without tools.

## 15a. `session.plan_view`: the applied plan

`session.plan_view {session}` is a read on the new session storage, addressed and
admitted like `session.read`. It returns `{"result": ...}` with the plan that
built the latest run's requests, not a provider-rendered prompt:

- `generation` is the applied plan generation (`0` before a refresh applies),
  and optional `applied_at_ms` is the stored start time of the run that applied
  it (the first run for generation zero). When that run recorded no time, the
  member is absent; its age is unknown, not derived from another event.
- `system.text` is the manifest's system text, byte for byte. Optional `items`
  attribute nonempty text ranges to their `provider` and optional `preset`.
  `start` and `end` are UTF-8 byte offsets, inclusive and exclusive respectively;
  separators belong to no item. Empty and unanswered optional providers have no
  range. If this build cannot reproduce the stored join, it omits `items` rather
  than returning unchecked offsets.
- `tools` contains `name`, `description`, `input_schema`, and `provider` in offer
  order. Optional `tokens: {count, exact}` describes a per-definition estimate,
  using the same definition counter as compaction's `tools_tokens` with
  `exact: false`, not an additional model or provider measurement. The estimate
  excludes operator-selected name aliases, like the as-planned tool list.
- Optional `newest_step` identifies the newest request with a recorded send time
  under that generation, not necessarily the request in flight. It uses the
  stored attempt's `sent_at_ms` and, only when it produced an assistant message,
  `reply_mid` matching the message id returned by `session.read`.
  Undated requests do not displace a dated request. If the applied generation
  has no dated request, the member is absent, even if an older generation did.
- Optional `pending: {generation}` identifies an accepted refresh that has not
  yet applied. It does not replace the applied system text or tools and has no
  `notes` member because broca has not told the model about the pending change.
- Optional `turn_end_word` is the word that only ends a turn (llm-runner
  `turn_end_word`, §9.27) carried by the applied plan, and is absent when that
  plan carries none. A pending plan's word is served only once a run applies that
  plan.
- `as_planned` is always `true`. It excludes the identity line broca prepends on
  a Claude subscription route and tool-name rewrites to a provider's grammar
  during rendering.

A session admitted with system text and tools on its first send, without a plan
manifest, refuses with `no_plan`; it never returns an empty substitute plan. A
reply that would exceed the read frame limit refuses with `too_large`; it is
never truncated.
Sessions kept on the old storage refuse with `not_served_on_old_storage`.

### The word that only ends a turn

Broca declares `turn_end_word`. A plan, on a first send, a queued send or a
`session.refresh`, may carry `turn_end_word`: 1 to 32 bytes of UTF-8 with no
leading or trailing whitespace, no control character and no line break. Any
other value refuses `invalid_params` with `detail.field: "plan.turn_end_word"`
before anything is fetched or written. The word is kept in the plan as admitted,
so it is part of the plan's identity.

The word is display data. Broca never sends it to the model and never matches it
against a reply, so request bytes are the same with or without it. A refresh that
changes only the word applies at the next run start like any refresh, and
applying it does not by itself make that run a prefix rebuild: the run keeps the
session's tool definitions and its prompt cache. Where a waiting refresh may
apply between two steps of a run, one that changes the word may too.

### One reminder to answer the person

Broca declares the Model Runner's `answer_check` capability. A plan may carry
`answer_check: {tool, text}` to name the answering tool and the reminder to
send to the model. A malformed rule is refused as `invalid_params` with
`detail.field: "plan.answer_check"`.

When the model ends the turn on its own, rather than a cancellation or a limit
ending it, the rule in the applied plan can add one step to the same run. It
does so only if the latest message from a person in that turn has not been
answered: the model must have seen that message in the request for a reply
that successfully called the named tool. If the tool is unavailable, the run
cannot take another step, or the reminder cannot be sent, the original reply
stands. Omitting the rule leaves the turn unchanged.

### How the reply reached the person

When `role.describe` declares `reply_method`, a plan may name `reply_method: "say"`
for replies delivered through a message tool, or `reply_method: "text"` for
answers delivered as final plain text. A runner without the declaration, or one
given any other value (including `null`), refuses the member as `invalid_params`
with `detail.field: "plan.reply_method"`. It changes the plan's identity but is
never sent to the model.

An assistant message keeps the method of the plan under which its step was sent.
Display rows serve that stamp; `session.read` serves it beside `mid` only with
`include_reply_method: true`, which requires the declaration. An imported
assistant message keeps a stamp only if its own source row recorded one. No
stamp is inferred from the current plan or another message.

`run_started` serves the starting method, `session.head` serves the newest
step's method as `last_run_reply_method`, and `session.plan_view` serves the
applied plan's method, not a pending plan's. These members are omitted when
unknown. A mid-run apply that changes the method sends a durable
`reply_method_changed` control before the new step's message starts, with
`reply_method: null` if it cleared the method.

### The word each reply could end with

A reader that hides a closing line needs the word of the plan that the reply was
written under, which today's plan may no longer have. So broca stamps the word
on each reply, beside the reply method. Every place below gives one of three
answers in `turn_end_word`: the word, `null` when the plan had none, or no
member when it isn't known.

Broca stores the stamp with every assistant message that a model step writes
under a plan, taken from the plan in force when that step's request was sent.
A later plan or a restart doesn't change it. A reply written without a plan has
no stamp, and neither has one from before broca stored them: broca doesn't fill
those in. User, steered and tool messages never have one. A chat that moves to
another computer keeps its stamps, since they are part of its log. An import
takes a stamp only from the reply's own source row, a word or `null`. A move
package made here doesn't carry the word yet, because runners in use refuse a
package with a fact they don't know. One that arrives with it is read.

The rest is served when `role.describe` declares `turn_end_stamp`. A build that
doesn't declare it stores the stamps and serves none of these members, and
refuses `include_turn_end_word` as `invalid_params` with that field's name:

- display rows of assistant messages have `turn_end_word`, and `session.read`
  serves it beside `mid` with `include_turn_end_word: true`. Without the flag a
  page has the same bytes as before;
- `run_started` names what the plan the run started with says;
- a mid-run apply that changes the word sends the durable control
  `turn_end_word_changed` before the new step's message starts, with
  `turn_end_word: null` if the new plan has none. It is separate from
  `reply_method_changed`: each is sent only when its own value changed;
- `session.head` has `plan_reply: {reply_method?, turn_end_word}`, what the plan
  in force says about replies. It is absent without a plan. A waiting plan isn't
  in it, and during a run it speaks for the run's next words. A change of it
  moves neither `history_version` nor `updated_at`. It says nothing about stored
  replies, which have their own stamps.

## 15b. Plan-named readers

Broca declares `app_readers` for sessions kept in the new storage. A plan's optional
`readers` array contains distinct principal strings, matched exactly against the route's
attested module identity, never a request parameter. A malformed or duplicate entry refuses
`invalid_params` with `detail.field: "plan.readers"` before writing. A session kept on today's
storage refuses any plan carrying the member, including an empty list, by that same field.
Omitting `readers` preserves existing read admission.

When `readers` is present, `session.head`, `session.read`, `session.plan_view`,
`session.history`, `run.status`, `role.describe` and `session.subscribe` admit only named
readers, the session owner, the effective plan's compaction provider, and direct local
operator connections. Missing, unverified and unknown caller identities do not match a
reader string. Everyone else gets `scope_owner_mismatch` before operation dispatch. A closed
session usually checks authorization from verified owner, plan and send receipt facts without
loading a stored view. When those facts cannot be established, the ordinary stored read path
can still refuse the request. A refused caller never opens an actor or builds a page.

`session.media_read`, `session.output_refs` and `session.output_ref_read` open what the transcript
refers to, so they admit exactly the callers that `session.read` admits. The two output reference
operations also admit a route opened under the session's own scope, which is how a tool reads
another tool's output that it was given a reference to.

`run.result`, `run.tool_calls` and `run.admission` hold the chat's text and the arguments of its
tool calls, and every run event names a run id. So they admit the callers that `session.read`
admits, and also a plan-named sender, for a run that its own send opened. A run that it only
steered isn't its own, and `succeeds` gives no right to the runs of a predecessor.

`awaits.person.on` names the account a run waits for, which often is the person's email address.
With or without `readers`, only the session's owner, the listed readers and direct local operator
connections get it. Everybody else who may read an answer or event with `awaits` gets it without
`on`.

A durably accepted refresh changes reader admission immediately, even during a run or when
tools and system text must wait for a later prefix or history rebuild. Reader-only changes
alter neither tools nor system text. Each open subscription rechecks its own caller and ends
with `scope_owner_mismatch` when admission is
lost; subscribers still admitted remain connected. The implicit compaction grant follows
the effective plan, not a pending refresh: adding the first compaction provider grants it
read access only when the next run applies that plan.

A reader grant authorizes no send, cancel or retract. `session.send_status` and `send.status`
retain their own-send checks: under a reader policy, only the owner and current plan-named
senders are admitted, with a sender limited to its own sends or the predecessor named by
its current `succeeds` grant. The reader member is stored inside the existing opaque plan and its refresh setup parts;
plans omitting it keep their previous stored bytes.

When linked billing is enabled, a session whose stored payer was linked has a restricted
unscoped route if the service confirms that its own scope's parent has ended. The route
names the original harness and session without a scope. Only the recorded child scope's
owner, attested by the service, may use `run.result`, `session.send_status` and
`session.release`. Existing parameters and release guards still apply. The route cannot
start paid work; every other method, including `send.status`, is refused. The service
check is made again on every bind. If it cannot confirm the ended link within one second,
ordinary route rules apply.

## 16. Subscribe to a terminal run

Terminal state does not special-case attach behavior. `from:"start"` or a historical cursor
replays every strictly eligible durable unit, including the run's terminal or pause, and then
stays quietly attached for a later episode. `from:"live"` resolves at the attach barrier to
strictly after the current durable head, so it replays no terminal or other history and
stays quietly attached. Idle pinning keeps either stream open; a subsequent `session.send`
can append another episode whose units arrive on the same subscription.

## 17. Auth failure mid-run = a resumable pause

A mid-run `needs_reauth`/revoke writes a non-terminal `Pause{reason: auth_required, error}`
record, not a `RunEnd`: the run is paused, not finished. After re-auth, resume continues the
same `run_id` from the last durable boundary; no new episode starts until the pause is resolved
or cancelled. The error detail is recorded for `run.status`.

A routed run may instead move to another compatible account
through `route.account_for` with `mode: "continue"` and `exhausted.limit_window: "signed_out"`.
This requires all three current declarations: `account_continue`, `account_continue_resume`
and `account_continue_signed_out`; unknown support counts as no support. The signal is a vault
`needs_reauth` with no usable held token, or an authentication-class HTTP 401/403 whose
post-rejection vault read says `needs_reauth` or supplied a newer token that was also refused.
When the vault read after a 401 fails, or returns the same token version, the 401 alone does
not prove the sign-in is lost: the run keeps today's auth pause and does not ask routing. An unreachable vault, transient failure or
timeout never triggers the exchange.
A still-unexpired held token remains usable even when its refresh needs sign-in.

**A sign-in that is taken out of the vault isn't used any more.** A run reads its key or token once,
when it starts, and an API key never expires. So before each request of a run the runner looks at the
vault's listing that it holds in memory; it asks the vault nothing for this. If the run's sign-in was
in a listing before and is now missing, `retired`, or another sign-in under the same id (another
`incarnation`), the runner drops the held token and sends nothing more with it. This counts as a lost
sign-in with no usable token, as above: the run goes on with the account routing offers, or else
pauses with `auth_required`. A request that is already on its way is not cut off. The run goes on as
before when the listing proves nothing: it couldn't be read, is older than a minute, or never had
this sign-in. A successful empty listing means that no sign-ins are visible. A run also stops
using a key when it loses permission to read it.

If the vault lists another version of the same API or gateway key, the runner reads it before
the next attempt. This also covers a restore to an earlier version. If the read fails, the
runner does not use the previous key. A normal OAuth renewal doesn't trigger this extra read.
The runner follows the vault's change notices and also refreshes its listing every 45 seconds.

An offer uses the existing durable account move before another send: `AuthRefrozen`, together
with `ConfigRefrozen` when the renderer carries account identity. A live move writes no pause;
a move of an already paused run writes the refreezes and `Resumed` in one batch. A hold retains
the auth pause and re-asks with a fresh selection id at `until_ms`, or at the next credential
re-check when no time was supplied. Restoring the original credential first resumes that
account and cancels the re-ask. Outside the open-time check below, a refusal, unreachable router
or missing declaration retains the auth pause. The actor remembers the typed outcome and does not
ask again for that pause during its life after a refusal or unreachability. Discovery that did not
send a request, failed admission, and an offer rejected locally do not consume that exchange; a
prior timed hold survives them.
A hold time at or before receipt is clamped to a re-ask floor 30 seconds after receipt.
Opening an actor probes an existing sign-in pause once after dependency routes are ready,
including pauses written before this behavior existed. A usable offer moves the run; an explicit
hold keeps it paused and schedules another check. In a kept chat, a now-usable original credential
resumes the run on its own account (see "A kept chat goes on by itself" below). Otherwise, if the vault listing has already
loaded and a fresh, successful, nonempty listing confirms that the frozen credential is absent,
retired or removed, broca ends the run as `interrupted`. The end detail names the missing login,
and queued sends can proceed. A listed credential in `needs_reauth` still exists, so the run keeps
waiting. A cold, failed or empty listing does not justify ending the run; broca can check again on
the next open. An unrelated admission failure leaves the pause unchanged during this probe, and so
does a now-usable original credential in a session that isn't a kept chat.
There is no new storage record or reply member.

**A kept chat goes on by itself once its sign-in works again.** A kept chat is a session in the
backed-up store, so one whose class is in `backup_classes`, by default a Fonso's chat. Nobody sends
the paused run's message again there, so the run doesn't wait for that. The runner looks at the
sign-in when the session opens, and again whenever the vault's listing has a usable sign-in that it
didn't have before: one that was signed out, a new one, or another key under the same id. A renewed
token doesn't count. A session that is closed is opened for this look. If the run's own sign-in
works, or routing offers another account, the run resumes under the same `run_id`. Otherwise it stays
paused and nothing is written. In every other session the caller sends the paused run's message
again, as before, because it may have started the work anew elsewhere meanwhile.

A timed account-limit pause checks for this sign-in loss once its recorded deadline is due.
An offer lifts that pause in the same account-move/resume batch, without an intermediate auth
pause. Without an offer it becomes today's auth pause; a refusal or unreachable router is not
asked again during that actor's life.

Recorded Anthropic fallback settings are frozen on resume, even if the current switches
are off. If the resolved credential method is not OAuth, restoring an episode that froze
either fallback produces a permanent configuration refusal naming
`frozen_fallback_auth_mismatch`, before any provider request or render-config refreeze.
Resume with OAuth credentials rather than silently dropping the frozen opt-in for an API key.

## 17a. A run paused at a spending limit

A side question, a classifier batch or a one-off completion cannot wait for approval. When
Routing declares `account_for_card`, Model Runner asks for an account with `card: "never"`
for these calls. The same applies to a batch renewal. A completion also asks the spending
service directly for no card, whether or not a price is available. If Routing refuses the
completion at a spending limit, no turn starts. Ordinary chat and worker turns can still
pause for approval. This choice never skips the spending check.

If the run ends while it is still paused at a spending limit, Broca asks whoever posed the latest
question—the spending-limit owner or the routing module that selects accounts—to take back its
approval card. This includes a stop, an interrupting message, and deletion of the paused session.
The request goes out after the end or deletion is durable, without delaying the next message or the
close. A spending-limit owner must
declare `budget-card-wait/v1` to receive the withdrawal. A run that already continued does not
withdraw its old card. If the service cannot be reached, or Broca restarts before asking, the card
expires on its own; Broca does not save a withdrawal to send later.

When linked-chat billing is enabled, Model Runner names the linked chat's own `run_id` on
model step questions to a Tracker that declares `budget-run-approval/v1`. It still asks with
`card: "never"`: the linked chat cannot open an approval card or use the parent's run approval.
A zero-estimate question requires `budget-run-approval-placement/v1` as well. A repeated step
question keeps the terms originally saved for it, including whether it named the run. Only the
final hold release for an ended run can carry `ended_run_id`.

A linked chat does not start paid work while its parent is pending or ended. An ended parent
uses the run's ordinary 60-second ended-scope wait: only continuous service answers from a
synced or unconfigured owner count. A pending answer is not evidence that the scope ended.
That wait respects stop, drain, and the send's own expiry. If the service attests a live scope
again, Broca compares the payer with the chat's saved binding before resuming the waiter's work.

## 17b. The metering lane: direct read-only storage

`usage.export` was removed in release **0.3.156**. Requests to that method receive the
normal `unknown_method` refusal; there is no compatibility flag or replacement RPC.
Consumers read `export_facts` in `run-index.db`, opening SQLite with `mode=ro`.
`export_meta` retains the source identity and high-water mark for incremental readers.
The table spans all sessions in the daemon.

Facts are usage-only — no pricing, no money — because a consumer prices them with its own table and a
price frozen here would be wrong the moment that table changed.

**Reading a fact's timestamps.** `occurred_at_ms` is optional and `occurred_at_precision` does
NOT tell you whether it is present: the precision field describes how a timestamp would be
derived, so it reads `terminal` even on facts that carry none. A consumer deciding whether a
fact can be placed in a time window MUST test `occurred_at_ms` directly. The undateable facts
are a closed historical set (the backfill that re-derived facts for runs predating envelope
timestamps), so the share shrinks as traffic accumulates and cannot grow. `pricing_at_precision`
is the field that does track its timestamp: every fact without `pricing_at_ms` reads `degraded`.

**Cursor identity.** `source_instance_id` binds a cursor to one export database; it is minted
once at database creation and survives every process restart, so a changed value means the
database was replaced, not that the daemon bounced. An incremental reader whose saved identity
no longer matches must reset its position rather than continue from a sequence in the previous
database. `export_seq` is insertion order, NOT event order — a run billed again after a crash
gets fresh high sequence numbers — so ordering a report by `export_seq` orders by when broca
learned a fact, and ordering by `occurred_at_ms` orders by when it happened.

**Delivery.** Facts are insert-once and never rewritten, so a re-read of the same range returns
the same bytes. A terminal run is expected to produce its facts; a run that ends without any is
a defect on this side, not a consumer-side filter to work around.

## 18. Session records

A session's records are defined in `crates/broca-session-store/src/record.rs`; their meaning,
and how a run is written and resumed, are in [the session store](session-store.md). A new
record kind or must-understand field ships in a reader release before any build writes it.

## 19. SubcToolPlane hardening

**Call keepalives.** Dispatch declares `call-keepalive/v1` only when the admitted provider's
manifest listed that promise. The frozen plan carries the promise across resume; an older
manifest without it retains legacy waits and unchanged bind bytes. Negotiated calls are hung
after 90 seconds without a PUSH or terminal frame. Any PUSH resets only that silence timer;
`{"kind":"keepalive"}` bodies are never displayed, stored as tool output, or sent to the model.
A tool without `reply` gets the contract's 24-hour ceiling instead of the runner fallback.
A declared `reply` keeps its existing deadline calculation, never shorter than the runner's
fallback. It is an absolute terminal deadline on every route, negotiated or not, and PUSH
frames cannot extend it. The budget starts only after the request enters the writer queue;
route-open, bind, module-restart and writer-capacity waits do not consume it. Broca does not
stamp a deadline into the tool request body. Only non-negotiated tools without a declared
`reply` keep the previous per-frame wait, normally 120 seconds, including the existing
`aft` provider's shell/watch argument-derived fallback (defined in
[`tool_deadline.rs`](../crates/broca-subc/src/tool_deadline.rs)). Whenever broca abandons an outstanding tool request,
including run cancellation and shutdown, its existing abandonment guard sends a best-effort
CANCEL without waiting for the provider. Late frames find no waiter and cannot produce another
result; an ambiguous call is never re-sent. A provider-held call (described under
[Provider-held calls](#provider-held-calls) below) has already ended its original REQUEST with
an interim held reply. Cancelling its continuing work still uses `tool.withdraw`, not CANCEL.

The manifest promise is read from one admission-local daemon `catalog.list` snapshot, shared
with the existing presetless system-text capability read when present. `tool.catalog` does
not publish manifest `provides`, so otherwise one additional control request is needed.
Optional discovery runs alongside the required provider fetch and is never awaited after
that fetch finishes. A failed lookup, or one still unfinished when the required reply arrives,
freezes no promise instead of refusing the send. A warning is limited to once per minute;
`health.check.metrics.tool_keepalive_discovery` separately counts `lookup_failed` and
`lookup_unfinished`. Its `probes` and wall-clock `wait_us_total`/`wait_us_max` include cache
hits and are not production daemon RTT measurements. Required system-text capability checks
retain their previous fail-closed and retry behavior.

Fence keyed `(session, tool_call_id)` **with eviction** on batch/run terminal; **per-route
window** resolved from the specific provider at route-open (not memoized once); **route
eviction** (TTL/LRU + GOODBYE on idle) against `u16` channel exhaustion; **route
invalidation on GOODBYE/status** (learn a dead route); document the per-module
`run-index.db` `Mutex<Connection>` as a scalability limit (read/write split or pool if it
bites).

**Reverse requests are refused, not dropped.** Broca opens its tool and vault
routes with no reverse-request capabilities, because it fronts no person who could answer
an elicitation or a sampling request. A `Request` a module sends toward broca on a route
channel is answered at once with an `Error` frame carrying code `reverse_request_unhandled`
and "no reverse-request handler is registered for <family>", the same reply the subc Rust
consumer SDK sends. It never reaches a pending call, even one with the same corr, and each
refusal is counted in `health.check` as `reverse_requests_refused`.

**Tool result formats and provider-held calls.** The daemon's dispatch routes declare
`consumer_capabilities: ["tool-result/v1", "held-reply/v1", "call-yield/v1"]` in every build. Typed result
decoding still requires the result-format opt-in in the provider's frozen catalog. Negotiating
`tool-result/v1` does not change the stored text or error payload bytes. A failed result from a tool's
module that answers with an `errorCode` stores that code in `provider_error_code` beside the result
(`tool-result/v1` or a legacy `isError` envelope), cut or not, whether it arrives on dispatch, as a
held call's late result, or after the run starts stopping, with or without `post_tool` hooks, and over
a route to another computer. A `post_tool` replace keeps `provider_error_code`; a result withheld by
an unavailable required hook is the runner's own `post_tool_unavailable` result and keeps no
`provider_error_code`. The runner's own errors (`outcome_unknown`, `not_started` and so on) keep their
code only in `ToolOutput::Error.code` and never set `provider_error_code`.

`provider_error_code` is never model text and never enters a model request. `tool-result/v1` already
requires a snake_case `errorCode` through `tool-provider` validation; on top of that every code stored
in `provider_error_code` is at most 128 bytes of printable ASCII without spaces (bytes `0x21..=0x7E`).
A code outside that bound is dropped (the result stores without `provider_error_code`), never cut, and
does not cut the result's text. Only codes written after this change have it: results stored without
it keep their stored bytes, served bytes and digests unchanged, and broca never rewrites stored chats
to add a code.

Readers of a stored tool result see `provider_error_code` according to the surface they use:

- `session.read`, raw `session.history` and the live `session.subscribe` `ToolResult` control unit
  serialize the stored `ToolResult`, so `provider_error_code` is present when `Some` and omitted when
  `None`.
- `session.history` in display form and `session.entries` project to fields that have no
  `provider_error_code` and never show it. `run.tool_calls` serves no result JSON: its `result_bytes` is
  the byte length of the serialized stored `ToolResult`, so it includes this member's bytes only on a
  result that stores a code, and `ToolOutcome.reason` is not set from it.
- Compaction and compaction-client digests (`session.entries` entry and part digests, `session.head`'s
  cut digest and move border digests) hash the compaction projection, which has no `provider_error_code`;
  tool-repetition digests also omit it. They never change when a code is stored or omitted.
- `session.read` in `descriptors` mode (`digest`, `part_digests`) or `media: "blocks"` mode on a message
  with media or structured tool output hashes the serialized message (`content_digest`), which
  includes `provider_error_code` when present. A
  result's code is fixed when its `ToolReply` record is written, so for any message already in a chat
  that digest is the same live and after a resume, and is `None`-omitted for every result without a code.
  Live events carry no `content_digest`.
- Move packages (`broca-neutral` over `harness_move`) have no member for `provider_error_code`. A move
  carries `cut`, output text and files, imports `provider_error_code` as absent into the new session's
  rows, and never changes `session.entries` or move border digests; the source chat's stored rows are
  not rewritten.

Dispatch captures images and PDFs through the session's
media-capture handle. The frozen model's media profile decides which captures reach a model
request; unsupported kinds remain text markers. Role discovery and management routes do not
negotiate tool results.

The group `saved_output`: when a result is over the model's limits and the chat's plan offers a
tool that opens such files (`output.read/v1`), the whole text goes into a file, and the note at the
end of the stored result names it. A result's `structuredContent` goes only to the `post_tool`
hooks that read it. Broca neither stores nor serves it. Both are described in
[Step-transform routes](step-transform-routes.md#tool-results).

### Model-based media input

Media input follows the frozen model's catalog input modalities for every session class,
including heads, workers and sidekicks. No process configuration is required.
`test-attachments` provides attachment test helpers that cannot be built into release binaries;
it is not a deployment prerequisite.

Every fresh episode whose model explicitly supports a non-text input modality
freezes its adapter media profile, even for text-only input: a tool may return an image
after the first model request. Requests without media retain their ordinary rendered bytes.
Resume never adds a profile to an older recorded configuration; those runs keep their media
markers until a fresh episode is admitted. Existing per-family carrier gates remain in force.
The profile freezes the catalog's `limit.images_per_request` when stated; absent or null counts
keep the adapter's existing per-family count (including Anthropic's context-window rule).
Malformed counts exclude the catalog row rather than becoming zero or unlimited. A later
catalog change affects fresh admissions only, never a resumed episode's frozen count.

`role.describe` always declares the llm-runner `attachments` and `media_only_send` groups and its upload
and `session.media_read` operations. A non-template send with committed media may omit `prompt` or send it empty, storing media parts alone without an empty text part; a send with neither text nor media is refused as `invalid_params` naming `template`. Upload staging is available independently of the model;
sending an upload requires the frozen profile to accept its kind and exact MIME type.
The operations follow the pinned llm-runner contract §9.12. In particular,
`session.media_read {sha256, offset, length}` serves at most 2,097,152 decoded bytes as
`{data, size, mime}`. Zero length omits `data`; EOF returns empty data, and an offset
past EOF refuses by name. Only durable captures in the bound session authorize a digest:
another session's objects and unreferenced committed uploads return `unknown_media`.
Read admission is the same as `session.read`.
Capture authorization reads the session's media index, not a replay of the transcript for
every chunk.

Upload appends are strictly contiguous; replaying a chunk refuses
`upload_offset_mismatch` with the current `received` count. Sends preserve the upload refusal
codes (`unknown_upload`, `upload_gone`, `upload_not_committed`) instead of reporting a failed
session open. A send carrying a kind the model cannot accept is refused before admission.

One session can have 128 uploads with 512 MiB together, and all sessions together 4 GiB. An upload counts
from its `session.upload_begin` until it expires, one hour after its commit, or until a send that
names it is accepted. It stays readable for the whole hour, so another send can name it again.

`session.head.input` reports a finished episode's next model's accepted input kinds and exact
MIME types from the in-memory catalog
and adapter MIME filter without changing the recorded config or fetching catalog data.
Known per-image `max_image_bytes` (uploaded file bytes, not base64 bytes) and `max_image_dimension` (longest side for one image) come from that same profile; unknown limits are omitted, never zero. A committed image exceeding a reported limit is refused before writing as non-retryable `media_too_large`, whose detail contains only the exceeded limits.
These facts come from the session's latest frozen run config.

Default reads keep media as text markers. `session.read` with `media: "blocks"` returns
stored references; descriptors and history display rows expose refs rather than payload
bytes. Blocks reads include a digest of each media-bearing message and digests identifying
each of its content parts. Default model-view reads also use not-requested text markers; explicit
blocks mode keeps native media references. Provider rendering uses the frozen family's media profile; unsupported person input
is refused before publication, including audio on OpenAI models that do not list audio input.
Sessions holding media refuse
agent-data moves before any cut or freeze because move transport currently carries WALs
only. The existing Engram catalog already includes `media-durable` as a portable filetree
and excludes temporary, retained and ephemeral media stores; model-based admission needs no
descriptor change.

### Provider-held calls

When a person sends a message or an urgent notice arrives, an eligible running call can
hand back control without cancelling the work. If the message arrives while the model is
still answering, each eligible call in that answer is asked to hand back as soon as it
starts. A message already included in the model request does not trigger a hand-back.
If the provider answers `not_yieldable`, the runner asks again after two seconds or
when another such message arrives, whichever comes first. If the provider answers
`unknown_call`, it may not have registered the call yet. While the original call is
open, the runner can ask again at 100 ms intervals up to three times. A later message
or restart can still ask for control. Only one hand-back request is pending at a time.
An accepted or unanswered request is not repeated. The original tool call is never sent again.

At graceful stop begin, a running call may be handed back through `tool.yield` on its original
route, with `reason: "runner_restart"`. Admission freezes `yield_tools` in each provider's
declarations only when its catalog snapshot declares `call-yield/v1` and its tool catalog
declares `late_results`; the set contains only canonical tool names tagged `call.yield/v1`
using `tool-result/v1`. Dispatch also requires a call key and a route declaring `call-yield/v1`.
Older manifests without the set never yield. A provider that answers `not_yieldable` is asked
again every five seconds until it agrees or the call ends, because one call that stays holds the
restart up for its whole drain. The yield answer does not settle the call: its
original terminal frame does. A result is recorded normally; a held final frame follows the
same durable hold and recovery path below. Refusals and accepted yields without a final frame
within grace keep the existing abort, CANCEL and unknown-outcome seal. An accepted yield
abandoned without its final frame logs the provider, tool and call key.

The daemon installs the provider-held runtime (`broca-module-serve/src/held_runtime.rs`) on
its tool plane: the waiting slots a held call's batch waits in, a late-results intake store
(`late-results.db` under the state root, a dispatch-registration projection kept out of the backup
catalog), one puller per provider module, and boot recovery. Installing that runtime enables
held-reply negotiation without an environment switch, in release and debug builds alike.
`role.describe` advertises `held_calls` beside `run_status`. Tool planes without the held
runtime do not declare held replies or register plain-call keys with the late-results intake;
result-only negotiation remains independent. Role and plan-fetch routes declare neither
capability. A reply carrying `held` on
an undeclared route becomes a malformed-reply error result with reason
`malformed_provider_held_reply`, without pausing or exposing its interim content to the model.

With the capabilities declared, the core batch passes durable intent keys through its keyed
dispatch methods and registers each dispatch group in one synced intake transaction before
sending it. For providers that declare `late_results`, plain keys (`<lineage_id>:<seq of the
call's ToolIntent>`) go only on a consumer-identity connection with held replies enabled.
A provider that declares `call_key` without `late_results` also gets the plain key, without
registering with the intake. Approved calls keep their deferred key and exact argument bytes.
For a scoped call, the expected answer names the owner, reference and epoch of the tool
route, not necessarily the epoch at the start of the run. If that route reopens at a later
epoch before the call leaves, broca syncs the new epoch for that call and its withdrawal
before sending. Calls already sent keep their own epochs.

When broca knows the epoch used for dispatch, the reply must match it exactly. An older
registration, or one rebuilt from the chat, may have only the run's epoch. For that call
broca accepts epochs from the recorded one through the latest one it can confirm for the
same scope, inclusive.

To confirm a later epoch, broca asks the daemon for the current identity of the scope
(`scope.describe`). The answer must say `live` and match the owner, reference and any
known run, flow and agent. An `ended` answer lacks those details. While broca cannot
confirm the identity, the provider keeps the reply. If the owner has synced and the
scope is absent, or no owner remains, the later reply cannot match.

If the right provider sends a terminal reply to the registered receiving program for a
waiting call, but the owner, scope reference or epoch does not match, broca ends the wait
as `outcome_unknown`. The command may have run. Broca neither sends it again nor passes
on the reply's content.
If the model already received an interim result, that result stays and the final notice
reports the unknown outcome. A `held` entry never ends a wait, and an answer already
settled stays settled.

Dispatch uses the run's frozen plan manifest and recorded transport overrides, never a live
catalog. An accepted held reply first syncs a `ToolHeld` record, then waits in its slot beside the
step's other calls. Its result is taken as soon as it arrives, also while those still run (see
below). Once only held calls without a result are left, the run pauses `tool_held` (an internal
`Pause` record) and sends nothing to the model; if every held call has its result by then, the step
ends without a pause. This provider-owned wait remains `active` on `run.status`; it does not
emit `run_paused` on `session.subscribe`.

With `held_release`, a person's steer or an admitted urgent steer still joins the active run
while it waits on a provider hold. After storing the message, broca asks each eligible held
call's provider to release it. It delivers at most one release request per call per broca
start. The tool must have the frozen `call.yield/v1` tag and the provider must declare
`held-release/v1`.
Broca first opens a fresh route for `tool.yield` under the call's original carrier and scope epoch.
Only if the daemon refuses that open with `scope_ended` may the release follow a live later epoch
of the same owner and scope ref, keeping any frozen run, flow and agent identity; the call itself
is not sent again. On `accepted`, broca prompts the provider's late-results reader to pull
immediately. The release arrives as the call's ordinary result, not a late-result notice. The
steer joins at the first eligible step boundary after the run continues. A refusal or no answer
leaves the hold and the queued message unchanged.

Each change to the ordered `held_calls` list emits a durable subscribe control frame from
the existing held/terminal records. The frame has `unit: {type: "status", run_id}`, top-level
`state`, a durable `cursor`, and the stream's next `seq`; it includes top-level `held_calls`
only when that list is nonempty. It has no
`event` member: this is a status snapshot, not a live lifecycle or display reset. The list
uses the same fold of the session's records as `run.status`. Clearing the final held call emits another status
frame with `held_calls` omitted; absence means none. Ordinary sessions acquire neither new
frames nor new fields. Live display sequence numbers are not replayed, so a reconnect's
`seq` starts again, while its durable units, cursors and status lists are unchanged.

A late result IS the held call's result: held continuation preserves at-most-once dispatch
of the original arguments. Withdrawal is a separate idempotent operation, not exactly-once
delivery of withdrawal packets.
The puller pulls `late_results` under broca's own principal on one unscoped route per module
(the custodian is the carrier, tool-provider contract §7), every 3 s while the module needs
its feed, backing off to 30 s after errors. A provider can list the answer of every registered call
in its feed, also of one it answered on the call itself, and keeps it until it is acked. So that such
answers don't pile up while no call is held, the feed is also read once after calls to its provider
ended: at most every minute, page by page, and not while broca drains or stops. With no calls ending,
no feed is read. Each entry is classed from the intake registrations
and the registered session's own records, never from a projection: an entry for an open held
call
is mapped with the same `content/v1` mapper a synchronous reply uses (`not_started` and
`expired` become error results whose text is pinned by golden) and deposited in the call's slot.
The run's batch takes it from there: at once if the batch is live, or after the session's actor has
resumed a paused run into its original batch. The batch asks the tool's
`post_tool` hooks, cuts what they return to the model's limits, writes the result
as the call's result and syncs it. Only then is the entry acked,
through exactly the cursor the provider returned. A result that arrives while other calls of the
step still run is written and acked in the same way and doesn't wait for them: a provider keeps a
limited number of unacked results, and a step can run for hours. From then on it is an ordinary
result. `held_calls` no longer lists the call, the model's next request has the results in the
order of the calls, and a cancel or a crash before the step's end leaves the result in the chat, as
it leaves that of a call answered on its dispatch. The one exception is a chat frozen for a move
whose run needs a person: while other calls of the step run, the entry stays with the provider, and
once only held calls are left the result is saved for the thaw. A result with a picture or another
file is never saved that way, because the saved record has no place for the file: its entry stays with
the provider, unacked, until `harness_move.abort` lifts the freeze, and is then taken like any other.
Pictures and files of a late result are otherwise those of a result that came on the call itself: the
same checks, limits and markers, stored as the session's own objects before the result that names
them, and served by `session.media_read`. An entry whose call already has its terminal
(including an inline answer), whose dispatching run has ended, whose kind is unknown, or which
no registration names is acked as a no-op. A durable intent with no terminal or held record is
pending only while its dispatching run is open; unreadable session storage remains blocked. An answer
for a call already closed as `outcome_unknown` never changes its result or enters a later run.
A `not_started` entry with `reason: "scope_ended"` is the same never-run error result,
not a request to dispatch the call again.
Entries are deduplicated on
`(provider, custodian, call_key, event_id)`, and `cursor_incarnation_changed` re-reads from the
start. The ack advances only over a settled prefix. An unsettled entry pins the ack: no ack may
cover that entry until it settles. An entry that pins the ack for five minutes logs one WARN
per entry with its module, call key and event id; `health.check`'s `provider_held.overdue_pins`
counts currently pinned entries at least five minutes old, without reading any session.
Batch completion prunes registrations after the terminals and commit are durable. The puller
also retires old inline-terminal registrations as it encounters them. A maintenance sweep
checks at most 64 registrations every 3 s, starting after recovery, even for modules without
a running puller. It lazily retires stale terminal rows without scanning every log at startup;
held calls that still owe a batch commit keep their registrations for recovery.
A session that is owed the result of a handed-back call answers `busy` (`background_job`) to
an agent-data move until that result is stored as a notice, the session refuses the notice for
good, or the registration is retired, and for at most 24 hours after the call was handed back,
since broca can't tell that a provider is gone for good. A stored notice that only waits for the next run doesn't
hold the move. An entry for a session that has moved away or was archived is acked without
delivery, and its registration is retired as `session_moved`, so it can't hold back the ack of
the provider's later entries.
The intake reads the durable intent, held and terminal records and the operational run state. Delivery uses the same slots and the store actor's `ResumeHeld`
continuation; a cancelling or ended run cannot take an answer, nor can a later run take an
earlier run's key. Deferred entries and retired registrations log their session address,
call key and reason.

At boot tombstoned lineages are pruned from the intake without opening an actor. Every remaining
session with a registration is opened so its open-time recovery runs, then each
module that still needs its feed gets its puller. A missing or unreadable `late-results.db` is
rebuilt off the startup path by reading the operational state and active run records of every
session in the session store's inventory across all backup classes, including intent-only calls whose registration may precede
their held reply. It also reads the runs started within the last seven days, finished or not,
for what they still owe a provider: a call handed back for the person's steer whose notice
isn't in the session yet, and a held call its provider never answered, whose withdrawal may
still be owed and is sent again by withdrawal recovery. Such an obligation of an older run is
lost with the database: its late entry is acked without delivery, and its withdrawal is not
sent again. The rebuild
retains each episode's original scope. A chat that provably has no waiting call here is passed
over: one that was left for another session, one that moved to another computer or into an archive,
and one whose creation never finished. Anything that can't be told, such as an unreadable head,
log, folder or mark, leaves the chat unread. After the first scan recovery goes on, and broca reads
only the unread chats again, after 30 s and then at doubling intervals up to an hour, until each
could be read or is gone. Until then an entry whose call no registration names is held back and
pins the ack: its call may be one of an unread chat's. An entry of a registered call is delivered
as always, also from behind one that is held back. Only roots with no registration history may skip
a rebuild scan. An existing unheld database starts no scan, reads no session and gains no writes;
boot adds only a read-only probe of the rebuild fence.

Model Runner keeps a damaged `late-results.db` and its side files under a `.damaged-<UTC time>`
name. If Model Runner finds damage only after it opens the database, it may keep only the main
file. Health reports the possible loss for recent replacements. `ck doctor` reports the file for
as long as it exists.

After a held run's cancel seal is synced, broca first opens the original provider's tool route
for `tool.withdraw` with the call's frozen scope, under broca's carrier identity. Only if the
daemon refuses that open with `scope_not_live` or `scope_ended` does broca check for a live later
epoch of the same owner and scope ref, keeping any frozen run, flow and agent identity. If it
finds one, it opens a route once under that epoch for the same withdrawal. A provider reply
does not trigger this fallback, and neither the call nor its stored epoch changes. The
cancellation outcome does not wait for withdrawal. A held call that broca closes because the
run's scope ended is withdrawn the same way, right after its end is stored; the outbox row, not
the run's records, then says that the withdrawal is owed. The daemon usually refuses that first one,
since the scope has just ended. Such a withdrawal stays owed, counted in
`provider_held.withdrawals.pending`, and broca asks again when the chat next runs and at each start,
until seven days after the scope's end. A private SQLite outbox retains registrations
independently of intake pruning and records attempts and replies, so recovery retries the
seal-to-send crash gap without reopening or dispatching the call. An attempt that reached the
provider, or may have, counts: after three that got no answer, or a refusal that may
lift, the withdrawal is failed. An attempt that never reached it doesn't count: the provider is being restarted, its route
is gone, or the connection to the daemon is being made again. Those go on for up to ten minutes, at
most 30 seconds apart, before the withdrawal is failed; a stop of Model Runner ends that wait and
leaves the withdrawal pending. A provider the daemon doesn't expect back has three attempts too. A
later startup can ask a failed withdrawal again with a fresh budget. A database rebuild cannot recover prior attempt
counts. Final answers and terminal route refusals end the current retry cycle. Providers that
implement tool-provider before 0.15.43 refuse a later epoch with `withdraw_not_permitted`.
That refusal and an `unknown_call` answer are final even across a restart; broca logs either
reply at a later epoch. Provider answers are idempotent under tool-provider 0.15.43 contract §5,
including the ambiguous send-to-record crash gap. Recovery may resend an outstanding withdrawal
for an already-durably-cancelled call. Neither shutdown nor restart creates a withdrawal intent
by itself, and a call that completed before its sibling was cancelled is not withdrawn. The
registry's stop signal suppresses new withdrawal attempts and retries during drain; an earlier
request may already have reached the provider. Health exposes pending/failed withdrawals and
their refusal codes. Route refusals `scope_not_live` and `scope_ended` with no usable later route
mean no withdrawal was confirmed, not that the held call was cancelled or its outcome is known.
For a call a person's stop closed, and for one closed at its scope's end after those seven days,
they count in `provider_held.withdrawals.scope_gone`, not `failed`, and do not degrade
health; `scope_gone_details` retains at most ten diagnostics with the same `code`, `answer`
and `reason` fields as `failure_details`. All other refusals and errors still count as failures.
After a cancelled call's terminal is durable, a later result is only receipted and acked as a
no-op when the module's on-demand feed next drains, not guaranteed to be delivered to the run.

Late-result pullers start before withdrawal recovery, which runs independently and obeys the
registry's stop signal. Withdrawal recovery snapshots the outbox once, groups rows by session,
and reads each session's records once, in batches of at most four sessions separated by 3 s. As it
reads, it retires inline-terminal watches and their registrations in one transaction; normal
inline batch completion performs the same retirement without reading the session again. Ordinary
intake pruning still preserves a held call's withdrawal watch if broca crashes after the run's
cancellation seal is durable but before `tool.withdraw` is sent.
Each sweep logs one summary with sessions read, rows settled, withdrawals sent and elapsed time.
`provider_held.withdrawals.sweep_running` and `rows_remaining` report whether a sweep is running
and how many snapshot rows remain to examine; `watching` counts retained watches at the last
completed sweep or withdrawal attempt. All these health values are cached, not session reads.

Ack guarantee, narrowed: broca puts no bound of its own on a hold. A provider keeps at most
1,000 unacked results per session and drops the oldest first; a held call whose entry was
dropped that way never receives one and its run stays paused until caller cancellation;
planned daemon shutdown preserves the hold. A finished session that retention
deletes while its ack is still owed keeps its feed row, and entries for its lineage are then
no-ops.

For a retention session, held calls last only as long as the session. Before retention or an
operator deletes a session, broca sends `tool.withdraw` for every call a provider still holds
in it: a held call with no completed terminal, one its run cancelled included. Nobody can
collect a result once the session is gone, so the provider is asked to stop work that would
only be thrown away. Each withdrawal carries the identity read from the session's plan while
its ledger still says whose call it is, and can follow a later epoch by the same rule.
A call already withdrawn, or never registered for withdrawal, is not asked again. Deletion waits
only for the first bounded attempt. A withdrawal the provider asks to repeat is retried after
the deletion with that same identity, and an attempted
withdrawal of a deleted session that can't be repeated any more counts in
`provider_held.withdrawals.scope_gone`, not `failed`.

Deletion leaves the session's registrations and receipts in place. The intake retires a
registration as `session_deleted` the next time it reads it and finds no session at its triple,
or finds a session recreated there whose call keys name another lineage. Late entries for the
deleted calls are then acked as no-ops, and their receipts go with the acks that cover them, as
for any other entry. The shared module feed row, cursor and owed ack survive so other sessions
can still receive their results.

The intake store doesn't hold deletion back: an intake registration, a missing or unreadable
`late-results.db` and the rebuild fence below all leave it to proceed. What keeps a session
with a held call is the session's own state. An operator's deletion refuses a session whose run
is active or paused, a run paused on a held call included, and a frozen retention policy isn't
due while a run is active or paused. Before the first registration, `late-results-registered`
is synced at the state root so losing the rebuildable database cannot erase that history.
Recreating a missing projection with held history leaves `late-results-rebuild-required` set.
That fence also resumes a rebuild when a partial database exists after restart. It is removed
and its directory synced only after every chat in the session store's inventory has been read
and all rebuilt rows are committed with SQLite synchronous FULL. An unread chat keeps
the fence. Calls created after the scan register durably in this same database before
dispatch. A crash after commit and before removal repeats the scan safely.

An undone update or a restored backup can put back an older `late-results.db` beside newer
chats. A call registered since that copy would be missing from it, and its late answer would be
acknowledged as nobody's. So before a process registers its first call it writes a new random
number both into the database (SQLite's `application_id`; no table and no schema number changes)
and into `late-results.copy-number` beside it, which must not be copied or put back with the
database. When the two differ at a start, broca sets `late-results-rebuild-required` before it
reads any feed. A copy made and put back between two starts holds the newest number and isn't
noticed. `run-index.db` has the same number in `run-index.copy-number`, renewed at every start;
an older copy of it lists the stored chats again.

## 20. Persistence + storage

```
~/.local/share/cortexkit/broca/
  session-store/, session-store-durable/, session-store-ephemeral/
                            ← the session store, one root per storage class: heads, logs,
                              objects and setup parts, under each session's address
  run-index.db              ← SQLite: session-ref index, scope reservations, bus outboxes,
                              usage export facts
  leases/                   ← single-writer lease files
```
A session's records are its authority; everything in `run-index.db` is either its own
authority (the export facts) or operational state. The full layout, with every file, is
maintained in [data-model.md §1](data-model.md#1-the-state-root); that list wins where the two
differ.

The path shown above is the default on macOS and Linux. See
[the state root](data-model.md#1-the-state-root) for how broca chooses the path on each platform.
Astrocyte reads `run-index.db` at that data-home path, so the location is a contract. Older
builds defaulted to `broca-state` beside the subc connection file; when only that old
directory holds state and `BROCA_STATE_ROOT` is unset, broca refuses to start and names both
paths.

## 21. Core and store invariants

The rules a run keeps across a crash, a restart or a stop are in the
[durability contract](durability-contract.md). The ones callers see on this surface:
1. **A session is a sequence of runs.** Each admitted send opens a run with `RunStart`; it ends
   with `RunEnd` or stops at a `Pause`. Resume continues the last open run with its own frozen
   config, run id and counters, never the first run's.
2. **Durable cursor.** Control units are keyed by `(wal_seq, sub_index)` plus the log's
   incarnation, so a recreated log refuses a stale cursor with `cursor_expired`. A cursor
   advances only past records that are durable, and it does not reset between runs.
3. **Durable queue and identity.** Queued sends, retractions and steers are records, so a
   queued send survives a restart and is consumed exactly once.
4. **Auth required is a pause.** A run that loses its sign-in pauses `auth_required` and
   resumes under the same run id.
5. **One writer per session**, held by the session lease and the head's version check.

## 22. Session CLI

`broca-session` sends turns to the supervised module; it does not own a separate
in-process run loop. A single-turn session is a lineage with one episode, using
the same admission, durability and coordination contracts as other consumers.

## 23. Thin-core fit (subc)

**Zero subc-CORE changes**. All `session.*`/`run.*` are opaque
management-surface RPCs; fan-out, replay, backpressure and the session actors are
module-side. The §21 rules live in broca's own crates, not in subc-core.

## 24. Conformance coverage

- Multi-episode crash-cut resume, including a cut within a later episode, must
  preserve prior episodes and never let an episode terminal seal the lineage.
- Queue retract/consume races must remain unambiguous across crashes; durable
  cursors must remain continuous across reopening; authentication continuation
  retains the run_id; cancellation seals Cancelled.
- Module tests cover actor admission, fan-out backpressure, the attach barrier, run-id
  lookup across restart, and tool-route lifecycle.
- End-to-end tests cover multiple clients, reopening, multiple turns, terminal
  subscriptions, status, and session-read pagination.

## 25. Explicit deferrals

Fork UX (cross-lineage prefix read) · interrupt-steering (v1 = queue + retract) · auto
pause→refresh→continue (v1 = manual resume of a paused run) · router-driven model
selection · cross-machine portability (distributed lease) · consumer-provided custom
tools.

## Graceful restart policy

`session.send` accepts `on_restart: "resume" | "interrupt"`, and omitting it is allowed.
The key no longer changes what a run does at a restart: broca continues every run a restart
stops or cuts, whatever the send named. Invalid values are still refused as `invalid_params`
naming `on_restart` before anything is written. The value is still kept: durable queued
submissions retain it in their request, `RunStart` freezes it for the episode, and it is part
of keyed-send identity exactly as before (an omitted value and `"interrupt"` are the same
identity, and `"resume"` another), so a retry of an existing send still matches its run.

On the daemon's channel-0 `module.draining` push, broca stops new admission and
queued dispatch immediately, without starting its final seal timer. Requests refused
because broca is stopping answer code `transient` with
`detail: {class: "transient", cause: "module_stopping"}` (see
[module lifecycle and shutdown](module-lifecycle.md)). A run finishes its current work and
writes a `Pause{reason: restart}` record at the next clean step-entry boundary, or between a
model answer and its tool batch. GOODBYE (or connection loss) starts the final 10 s grace and
20 s total shutdown budget: a tool gets the daemon's drain window **plus** the grace to reach
that boundary. A run whose model step is still in flight after grace, with no call of that
step dispatched, is paused for the restart too, and the replacement sends that step again from
its start with the same request bytes; crash recovery does the same for a run a crash left
mid-step. A step cut three times in a row ends the run `Interrupted` with reason
`restart_loop`. A step that waits without a network is not cut but pauses at once (see
"Waiting without a network" above). A tool still in flight after grace is sealed `Interrupted` with
`outcome_unknown`. A retry of a paused run's send while it waits for the restart is answered
with the pause, naming the run.
The manifest declares `runs_in_flight`, `opening`, `closing`, and
`system_one_batches_in_flight` as busy health gauges; paused actors are idle, so a restart pause does not hold the drain open.
See [module lifecycle and shutdown](module-lifecycle.md) for timings and the
daemon's irreversible drain contract.

After the serving connection registers, boot recovery resumes restart-paused
sessions through the existing admission checks: the recorded model must still
resolve, its recorded account must match the served account, tool routes must be
available, and stamped scopes must pass synchronization and access checks. It
continues the same run and send IDs, records a `Resumed` record, and reconstructs
provider request bytes from the session's records. A readable session refused by admission is
sealed `Interrupted` with the refusal reason, except when the refusal is transient, such as a vault
that can't serve the sign-in yet: the run then stays paused and is tried again after 2 s, with
the wait doubling to at most 60 s, until its pause is older than the window below. An unreadable session is only logged at WARN: no
bytes or metadata are changed, and other sessions still resume.

A restart pause is continued within 14 days of the time it records, as long as a sign-in is
waited for, so a chat goes on by itself after a night, a weekend or a holiday with the computer
off. An older run, or one whose pause records no time, is not continued: when its session is next opened (at startup for every session with an
unfinished run) the run is sealed `Interrupted` with `restart_resume_expired`, no provider
request is sent for it, and the session's queue drains. The caller decides whether to send
again. A paused run with a cancel pending still ends `Cancelled`.

New episodes freeze image-only labeling for multipart image-notice text; older episodes keep
their literal text projection on resume, while a new episode adopting the rule may rebuild its
prompt cache once, like a renderer-version bump.

Restart and authentication pauses diverge in the actor's `on_send`, `send_plain`,
and `steer_submission` paths. Restart pauses answer keyed retries `paused`, queue
plain sends behind the unfinished episode, and persist steers for its next step.
Auth pauses still refuse unrelated plain sends and steers as `run_paused`; their
own keyed retry remains an explicit re-auth resume. Both pauses support cancel.
`run.status` reports restart pauses with `state: "paused"`, `reason: "restart"`
and `pause_reason: "restart"`. Authentication-pause `run.status` responses retain
their existing format (`reason: "auth_required"`, without `pause_reason`).

### Session class and backup placement

`session.send.session_class` is an optional top-level opaque label beside `send_id`
and `retention`. Its grammar is `[a-z0-9_-]{1,32}`; explicit null, non-string values,
uppercase, whitespace and all other characters are refused as `invalid_params`,
naming `session_class`. The first send freezes the label. Later sends may omit it
or repeat the same label, but cannot change it. An unlabelled session adopts
the first later run start's label only if that label would place it in the folder
already holding the session; otherwise the label is ignored. Adoption never moves
files or changes the class labels recorded for earlier runs. A queued send adopts
when its run starts.
The label is recorded on the run's `RunStart`, not sent to model providers.

The daemon reads `backup_classes` from `broca.jsonc`, defaulting to `["head"]`.
`role.describe.capabilities` includes `session_class`, and its
`session_class.backup_classes` lists the configured labels. The session store keeps one
complete store per class: `session-store-durable/`, `session-store/` (ordinary) and
`session-store-ephemeral/`. A first send whose class is listed creates the session in
`session-store-durable/`; unclassed sessions and other labels use `session-store/`. A send with
`retention` always uses `session-store-ephemeral/` and is never backed up, even if its class is
listed: deletion takes precedence. A send with a storage policy (`retention_policy`, below) is
placed by its policy instead. Changing configuration never moves an existing session. The
root holding a session's head is authoritative afterwards, and a head found in two roots is
refused `session_in_two_classes`.

Engram captures only `session-store-durable/`. A Fonso's main chat is backed up only when it is
created with `session_class: "head"` (or another label listed in `backup_classes`). A file
import (`session.import` with a file source, which brings a Fonso's main chat from OpenCode 1,
OpenCode 2, Pi or Oh My Pi into broca) carries no label. It uses ephemeral storage if it carries a retention
policy, else `session-store-durable/`, whatever `backup_classes` lists. Its optional
`retention` (seconds, with a send's limits; a larger value is `invalid_params`) is that policy:
the seeded run records it, and the session is deleted once that long passes after its last
activity with no run active or paused. The import's own time counts as activity. `retention`
is part of the import's payload, so a repeat must carry the same value. Session addressing and
leases remain keyed by the original session triple.

### Storage policies and release

`role.describe` declares llm-runner's `session_retention` with `max_days: 3650`,
`max_unreleased_hold_ms: 86400000`, `required: false` and `release_expect: true`, and lists
`session.release`.

`session.send.retention_policy` is `{keep, archive_after_days, backup, request_dumps}`, where
`keep` is `"none"`, `{"days": N}` (1 to 3650) or `"forever"`. A value that fails the contract's
check refuses `invalid_params` naming the member's path, and a send carrying both
`retention` and `retention_policy` refuses `invalid_params` naming `retention_policy`; nothing
is written for a refused send. The first send carrying a policy freezes it in a `Retention`
record, written in the same batch as the send's own record. A later send carrying the same
policy writes nothing; a different one refuses `retention_conflict` with `detail.frozen`.

A new session is placed by its policy: `backup: true` in `session-store-durable/`, else
`keep: "forever"` in `session-store/`, else `session-store-ephemeral/`. A session whose
starter sent none keeps a policy broca assigns (`retention_state.source: "runner"`) from what
already decides its storage: `keep: {days}` from its `retention` seconds, rounded up to whole
days, else `forever`, backed up in the durable root. Its owner (the principal of its first
send) may replace an assigned policy once; another sender's different policy refuses
`retention_conflict`, and a replacement that changes `backup` refuses `backup_unsupported`
(`reason: "backup_fixed_at_creation"`), because a session never moves between roots.
`archive_after_days` is checked and changes nothing: broca has one storage tier.

A session is deleted at its deadline: last activity plus `days`, or last run end plus
`max_unreleased_hold_ms` for `keep: "none"`, or the release time once released. Nothing is
due while a run is active or paused or a send is queued; a released session is kept only by a
queued send that can start a run. A session outside the ephemeral root that can come due is marked
(`retained/<address>` in its root), so retention's pass reads it without reading every head.

`session.release {}` answers `{state}`: `deleted` when the session was deleted before the
answer, `pending` while a run, a pause or a queued send that can start a run holds it, and
`absent` when no session is at the name. Only the principal of the session's first send may release
it; another principal, a parent scope's owner included, refuses `scope_owner_mismatch`. A session that no
send has started and that holds nothing belongs to nobody, so any caller may release it. An
import that is refused leaves such an empty session behind. A release stops
idle cache warming at once. Until deletion, `session.head` carries `released: {at_ms,
delete_after_ms}`, reads serve as before, and every send refuses `session_released` with
`detail.delete_after_ms`.

A queued send whose list has no `idle_start` waits for a run that another send starts, and a
released session takes no such send any more. So the release takes it back in the same write, or
right after the run that is still going on has ended without it. `session.send_status` then answers
`send_retracted` for it, as after `session.retract`, until the session is deleted. A re-send hears
`session_released` like every other send. A session that is frozen for a move answers
`not_delivered` with `session_moved` instead.

To release only the revision you read, pass `session.release {expect: {incarnation,
history_version, last_ordinal?}}` with values copied from `session.head`. Omit `last_ordinal`
only if the head omitted it (an empty transcript). After checking ownership, broca answers an
already released or absent session as it does without `expect`. Otherwise it compares the three
values before checking for work: a mismatch refuses `revision_changed` with the current
`session.head` result in `detail.head`. A matching head with work refuses `run_active` with
`detail.state` (`active`, `paused` or `queued`). `queued` counts every queued send, also one that
can't start a run, because the head you compared doesn't show it. Neither refusal records a
release. Read the head again and decide again before retrying. Without `expect`, release still
records while a run or queued send holds the session.

A session that is held elsewhere, because it moved to another computer or into an archive, can be
released too. broca deletes the copy that it kept here and answers `deleted`; a repeat answers
`absent`. The same rules hold for the owner and for `expect`. What an archived session's runs
spent and didn't export yet is written to the usage export first. The name stays held: sends and
every other operation go on refusing `session_held_elsewhere`, and only a move back or a restore
clears that. While a move is under way the release refuses `session_moving`. A session that was
left in a harness switch answers `sealed_part_in_use` first, while a part of a chat holds its
messages.

Deleting a session, for whatever reason, leaves its setup parts (its system prompt, tools and
other settings, stored once under the name of their content), because other sessions may use the
same ones. Nothing deletes setup parts today. Usage facts that wait in the export stay as well.

`session.head` carries `retention_policy` (the frozen or assigned policy, exactly as accepted)
and `retention_state: {source, request_dumps_unsupported?}`. broca saves no request dumps
(`session.request_dump` rebuilds requests from records), so `request_dumps: true` sets
`request_dumps_unsupported`. A session a policy or a release deleted is gone: its head and reads
refuse `unknown_session`, `session.media_read` refuses `unknown_media`, and the next send starts
a new incarnation. Its expiry marker stays: it holds no content, only the next free tag and
notice numbers, so a session started again at the name never reuses a number.

For Oh My Pi, `import.list_sources` and `session.import` each look for the installed agent
folders and profiles at the time of the request. A new installation needs no runner restart.
On the chat's active branch in the Oh My Pi journal, a summary marked `fromExtension: true` and
`details.source: "magic-context"` does not replace the original messages during import.
Resets and other compactions still limit the history. This does not change previous imports.

A file import records its attested owner and scope but applies no plan. The owner can apply
the first plan after import with `session.adopt {send_id, plan}` when the runner declares
`adopt_import`. This does not start a turn,
change the imported messages or change where the session is stored. A sender the plan allows
to start a turn can then send the first message. The plan must match any model and compaction
preset selected at import. Repeating the adoption with the same ID and body returns the
stored answer, even after a restart.

Without an adoption, the owner's first `session.send` must carry `plan` and passes ordinary
plan admission, including compaction enrollment and model selection. An omitted plan is
`invalid_params` naming `plan`; another principal is refused `scope_owner_mismatch`.
The imported history precedes the first send's prompt. Install a moved head's view with
`session.install_view` before adoption or the first send; installation is refused once
the session has run.

OpenCode 1 sources are single-session SQLite extracts made by `ck-import opencode1-extract`, not the live
host database; the source is digest-checked before reading and deleted only after durability.
Both import list shapes carry `newest: {ordinal, mid, digest}`, all required: the exact last
entry the import placed, including the digest `session.entries` serves. It is not the current
session head. The receipt records the imported message count and move ids; retries reproject
that original immutable entry and its facts through the same stored-entry code as
`session.entries`, checking its id against the receipt. Source deletion, views and later owner
runs do not change it. No extra receipt field is needed; a missing/replaced original entry
refuses recovery instead of answering with another entry.

A long head's move list does not fit one reply frame (4 MiB, about 60,000 rows). The import's
optional `moves_from` asks for the list in pages: the reply's `moves` holds the rows from that
zero-based index, up to 2 MiB of rows, with `total` (the rows in the whole list) and, while rows
remain, `next_from` (the `moves_from` of the next page): `moves: {shape, rows, total,
next_from?}`. Every other reply member is the same on every page, and the pages concatenated are
the list an unpaged reply carries. `moves_from` is not part of the payload digest, so a repeat
asking for any page matches the import's receipt and is answered from it without importing
again. A caller sends `moves_from: 0` with the import and repeats with each `next_from` until it
is absent. Without `moves_from` the reply carries the whole list, and one too large for the frame
is refused `response_too_large`, though the import itself is durable. A `moves_from` past the
list's end is `invalid_params`. Like the import, a page is refused `session_busy` while the
session runs a run.

#### Sealed harness moves onto broca

When a Thalamus chat moves onto broca, its file import can also carry `move_list`:

```json
{"reader":"magic-context","preset":"head","model":{"provider":"anthropic","model":"claude-haiku-5-5"},"source_map":{"path":"/absolute/import-sources/source-map.json","sha256":"…"}}
```

`model.variant` is optional. The required `source_map` uses the same import roots and digest
check as the OpenCode 2 export. It names the old chat in `source: {harness, session}` and has
`rows: [{id, source_mid, source_entry}]`, where `id` is the exported message id. Each exported
id occurs once, in export order. Source ordinals are positive and strictly increasing. A source
message folded into an earlier exported message has `id: null` and `merged_into` naming that
export id. A map that cannot account for the export, including a merge target that gets no broca
entry, refuses `import_source_map_invalid` before publishing the import. The map is deleted under
the same rules as the export once the import is durable.

The whole `move_list` is part of the import payload. An identical retry (also after reopening)
answers the original list identity; a change under the same `import_id` refuses `send_id_reuse`.
Only these imports add `list: {id, messages, bytes, sha256}` to the reply. Its count covers all
rows, including merged, omitted and broca-added rows. The digest covers all bytes of the sealed
Magic Context request. The import publishes the immutable, encrypted chunks with its history;
the receipt's optional metadata can be skipped by older readers, with no change to the session's
required log features.

Read `harness_move.list_page {list_id, offset, limit}` on the destination's session-bound
`compaction-runner/v1` route, the same route as `session.entries`. The daemon-attested `reader`
may open this route before there's a plan, but that grants only list access. `offset` and `limit`
are byte counts, starting at offset 0; a positive limit is capped at 1,048,576. The bare page is
`{list_id, offset, data_base64, next_offset}`, with `next_offset: null` after the last byte.
`harness_move_list_gone` means the list is unknown to this session, the session was released, or
the first run has started. After that, an import retry can still identify its original list but
cannot make it readable again. Another module is refused `compaction_not_permitted`.

A sealed row with a destination message can carry `parts`, the message's top-level blocks
in order. Each part has `part` and `kind`, with `call_id` on tool calls, `signed: true` on
reasoning that retains a provider signature, and `empty: true` on empty text. New lists also
carry `edit_id` and `digest` on each part that `session.entries` serves. These match that entry's
part id and digest: use `edit_id` to name the part in a view's `Drop` or `Replace`, and use
`digest` as `Replace.expect`. Both are absent on parts that `session.entries` does not serve,
such as empty text and tool results, where `part` is only a position. Older lists may omit both
members even for served parts. List access alone is enough to get these values before a plan
admits `session.entries`.

A chat that moves to another harness is frozen first, with `harness_move.freeze` on its session.
Broca answers this operation as an unknown method until it is switched on
(`broca_module::sealed_history::SERVED`). From the first freeze the session refuses new messages
with `session_moving`. What it accepted before still finishes, and the coordinator asks again until
the answer says `idle: true`:

- A run that waits for a restart, for an account's limit, or for a tool's late result goes on by
  itself. The answer is `idle: false` without `paused`.
- A run that needs a person stays where it is until `harness_move.abort` lifts the freeze: a
  sign-in, a spending limit, or a held call whose provider gave `consent`, `login_handoff` or
  `login_capture` as its reason. The answer names it in `paused` as `auth_required`, `spend_limit`
  or `tool_held`. `awaits.party` stays `runner` for every held call. One call for a person keeps
  its whole batch. What arrives meanwhile starts nothing and isn't lost: late results are saved,
  as their `post_tool` hooks and the cut left them, and after the abort the run takes them. One with
  a picture or another file waits at its provider instead, and the answer goes on naming the held
  call, as it also does once a late result is saved.
- A run whose account limit is known to last more than 15 minutes from now is named as well, as
  `account_limit`. It keeps its timer, so it goes on at that time if the freeze still stands.
- After `idle: true` nothing runs in the session until the freeze is lifted, in this process or a
  later one. The late result of a call that was handed back is queued as a notice, counted in
  `queued`, and taken by the next turn after an abort.
- The cache is not kept warm while the chat is frozen, apart from the tool waits of a run that is
  going.

`session.install_view {view, tag_checkpoint?}` accepts the checkpoint only when it equals the
highest imported part number, counting from `tag_floor`. Otherwise it refuses
`tag_checkpoint_mismatch` with `detail: {expected, sent}` and does not install the view. A repeat
with the same view and checkpoint answers the same way as the original install. The sealed move's
first `session.send` must use the sealed provider, model, optional variant and compaction preset;
otherwise `move_model_mismatch` reports `detail: {sealed, sent}` and writes no send.

A session can continue a chat whose older messages stayed in sealed parts elsewhere. The last of
those messages is the border. There the checkpoint counts the whole chat, and a view has to cut at
the border or after it: one that cuts earlier, or not at all, is refused `cut_before_move` with
`detail: {moved_through}`, the border's message id. A cut at the border keeps every message of the
session. `session.apply_view` and a view answered to a running step refuse the same with their own
`cut_before_move`. An id that neither the session nor its head knows is looked up in the earlier
parts. If one of them can't be read, `session.install_view` and `session.apply_view` refuse
`sealed_part_unreadable` with `detail: {through, reason}`, and a running step's view is refused
`cut_before_move`, because a step never waits for an earlier part.

OpenCode 1 source rows cover every session message, ordered by `time_created`, then id, even
when a row projects nothing and has `entry: null`. The extract preserves both ordering columns.
`finished_summary` is true when summary is true/numeric 1 and finish is `stop`, regardless of
role or error, exactly `COALESCE(json_extract(data,'$.summary'),0) = 1 AND
COALESCE(json_extract(data,'$.finish'),'') = 'stop'`. A summary object or another finish is false.
Move rows have no `source_entry` member, not even null.
An older OpenCode 1 message's `pending` or `running` tool part is a historical interruption:
it keeps its recorded input (or `{}`) and the host's error result
`[Tool execution was interrupted]`. Only such a part in the last source message row refuses
`import_open_call`, because that row can still be live. Source-row order is `time_created`, then
message id; a later row that projects no message still makes an earlier unfinished call historical.

Before importing, an operator can run `ck-import opencode1-check --extract FILE --session ID`.
It uses the import reader and the same media byte/type admission without needing a store. It
prints one counts-only JSON object: source/imported roles, calls, exclusive result kinds,
distinct media byte objects and occurrences, dropped systems, rows projecting nothing (including
systems), and finished summaries (including errored summaries). A refusal prints only its code
and one-based source message ordinal, or null when no source row is responsible, and exits 1; it prints
neither source diagnostics nor message ids/content. The check does not exercise import-root,
digest or idempotency checks, or store-write/encryption/durability admission. Without
`--moves-out`, it also does not check whether imported part numbers fit above the caller's
highest already-shown number (`tag_floor`). A successful check is not a promise that a later
durable import cannot fail.

With `--moves-out FILE` and optional `--tag-floor N` (default 0), the checker also runs the real
import seeder without a daemon or store. It creates a new owner-only file with wrapper
`{offline: true, unminted_prefix: "unminted:", moves, newest}`. The `moves` member remains
wire-decodable: source rows are exact; every added row keeps its exact ordinal and `added: true`
but its mid is `unminted:<n>` counting added rows from 1. The real store must mint those ids
from its message-id prefix and next record sequence. `newest.ordinal` is exact; its mid/digest
are exact for a source newest, or both `unminted:` markers for an added newest. A single stderr
line reports the count and reason. The wrapper prevents this partial rehearsal list from
being mistaken for a real import reply, and contains no message content. `--tag-floor` requires
`--moves-out`; seeding also validates that imported part numbers fit above that floor.

### Moving a chat between harnesses without copying its closed history

Model Runner serves the `harness_move` and `sealed_history` groups of `llm-runner/v1`
(sections 9.29 and 9.31 of `CONTRACT.md` in the `cortexkit-role-llm-runner` crate).
`role.describe` lists both groups and their nine operations:

```json
{"harness_move": {"format": "harness-move/v1", "exports": ["broca"], "imports": ["broca"]},
 "sealed_history": {"store": "broca", "reads": ["broca", "thalamus-harness"],
                    "formats": {"broca": ["record-fields/v1", …], "thalamus-harness": […]}}}
```

`formats` lists the storage formats this build can read for each store in `reads`.
The destination must be able to read every part the source names.

The module that owns a chat moves it. It freezes the chat's session, exports the messages in use
for the runner that takes them, and has that runner import them. The closed messages stay where
they were written, as *sealed parts* that the new session names. After the new session has started,
the old one is left, for good.

| Operation | On the route of | Answers | Refusals of its own |
| --- | --- | --- | --- |
| `harness_move.freeze {move_id, request_key, sealed?}` | the old session | `{idle, queued, paused?, through?, sealed?}`; ask again until `idle` | `harness_move_conflict`, `harness_move_key_reused`, `sealed_history_required`, `sealed_history_unavailable {reason}`, `session_left` |
| `harness_move.export {move_id, through_mid, reader, request_key, sealed?}` | the old session | `{package_id, format, bytes, sha256, entries, media}` | `harness_move_not_frozen`, `harness_move_source_advanced {newest_mid}`, `harness_move_unsupported {harness}`, `harness_move_key_reused`, `sealed_history_required`, `sealed_history_unavailable {reason}`, `session_left` |
| `harness_move.package_page {package_id, offset, limit}` | any session | `{package_id, offset, data_base64, sha256, next_offset}` | `harness_move_package_gone` |
| `harness_move.media_page {package_id, media_ref, offset, limit}` | any session | the same, with `media_ref` | `harness_move_package_gone` |
| `harness_move.import {package, move_id, to, model, session_name?, request_key, sealed?}` | the new session | `{session_id_new, session_ref_new, list?}` | `harness_move_package_invalid {reason, line?}`, `harness_move_source_unavailable`, `harness_move_package_gone`, `harness_move_numbering_differs {source_entry}`, `harness_move_unsupported {harness}`, `harness_move_key_reused`, `message_id_repeated {mid}`, `sealed_part_unreadable {through, reason}`, `session_exists`, `session_left` |
| `harness_move.abort {move_id, request_key}` | the old or the new session | `{}` | `harness_move_started`, `harness_move_conflict`, `harness_move_key_reused`, `session_left` |
| `harness_move.release_package {package_id}` | any session | `{}` | |
| `sealed_history.leave {move_id, request_key}` | the old session | `{}` | `session_not_frozen` |
| `sealed_history.release_part {part, request_key}` | any session | `{released}` | `sealed_part_in_use` |

Each of them also answers `invalid_params {field}` for a request it can't read, and `transient`
when the same request may succeed later.

**Who may ask.** Only the module that owns the session, on a route of its own and not on one of a
flow or a run. A page is also read by the module that the export named as `reader`. Everyone else
is refused `harness_move_not_permitted`, before anything about the chat is said: not whether it is
frozen, was left, or came from elsewhere. broca checks this itself for each operation, from the
principal and the scope that the daemon stamped on the route.

**What the operations rely on.**

- `session.head` carries `sealed_formats`: the names of the storage formats that another
  runner has to know to go on with the chat, for broca's own store and for each store of the chat's
  earlier parts, including those that the move itself adds. It is absent while the head of one
  earlier part can't be read. A freeze with `sealed` answers the same as `sealed.formats`, and is
  refused `transient` while they can't be told. A run that still goes on can write a newer format,
  so the next answer can have one name more.
- While a chat is frozen, `session.send` is refused `session_moving` and reads are answered. What
  the chat had accepted before runs to its end.
- An export stores only a receipt. Each page is cut from a package made again from the frozen
  session, so the same bytes come after a restart. A package can be read for 24 hours, and until
  the freeze is lifted, a later freeze seals more messages, the session is left or the package is
  released.
- A freeze with `sealed` seals the messages before the cut of the applied view. The same move may
  ask again under a new `request_key`, for example after the chat was summarized: broca then
  applies the newer view and answers the later end of the sealed messages. The first key keeps its
  answer.
- A chat that never closed a message answers an empty list of parts. Its package holds every
  message, and it needs no part afterwards. When a view cuts but nothing before its cut can be
  sealed, `idle` comes without `sealed`, and the export is refused `sealed_history_unavailable
  {reason: "cut_not_sealed"}`.
- An import reads the package of another runner on a route to that runner's `llm-runner/v1` role,
  and a package of broca itself directly. It publishes the new session whole or not at all.
- A message that reached the chat before it moved isn't run again. A `session.send` with the
  `client_message_id` and the sender of a message that came along, or of one of the newest 4,096
  sealed messages of broca's last session of the chat, is answered as delivered with that
  message's id. For sealed messages this holds for seven days before and after the import. The
  same ids with another text are refused `send_id_reuse {field: "client_message_id"}`.
  Where the message has `changed_by`, its text isn't compared, as it isn't the sender's any more.
- `harness_move.abort` in the old session lifts the freeze. In the new session it deletes what the
  same move brought there, as long as no message was sent to it; after that it is refused
  `harness_move_started`. For any other move it changes nothing and answers `{}`.
- Every request can be repeated after a lost answer or a restart, and gets the answer it would have
  had.
- `sealed_history.release_part` doesn't wait for a chat that moved to another computer or into an
  archive, although the copy that stayed behind still lists the part. It answers `transient` while a
  move is bringing the part here or copying it to another computer.
- A chat moves to another computer, or into an archive, only together with all of its parts:
  `agent_data.prepare` takes the rest of the cut in `others` and refuses the chat
  `participant_failed` with the reason `sealed_history_not_carried` when one is missing. The rules
  are in [parts of a chat](agent-data-inventory.md#parts-of-a-chat), and
  `crates/broca-module-serve/tests/samples/broca-move-with-parts-v1` has the recorded requests and
  answers of a whole move.

### Restoring the new storage from a backup

Engram copies `session-store-durable/` by walking its live files, without a snapshot. It
lists every file first, then reads them, and may read a file again later. So a restored
session can hold a head newer than the logs and objects beside it, for example one a seal
wrote after the listing, and an open log holding records that name a medium, a setup part,
an import's id map or an enrollment's overlay written after the listing. A log read while a
batch was being appended is stored cut in the middle of that batch, which loading treats as a
torn tail. Normal loading never falls back: a session whose head names a file the store
lacks is refused by name.

Replacement restore of the whole computer is not advertised yet. In that restore, a chat whose
storage key Credential Vault confirms is absent stays in inventory, but stays unreadable even if
the key later returns. It cannot run, accept sends or pull late results. A locked or unreachable
vault, a missing grant, or an older vault that cannot confirm absence does not authorize installing
such a chat. Plain chats do not need a vault. Retention does not guess when an unreadable chat
expires; Undo removes the copy that restore installed.

To make such a session whole again, every head version is also kept as its own file,
`heads/<addr>/v/<version>`, beside `heads/<addr>/head`, which is the only head loading
reads. A version is deleted once the version after it has existed for 24 hours, and the
newest two are always kept. After restoring the files and starting broca, the operator runs
`session.restore_from_backup` (operator only):

```sh
broca-session --subc <connection file> --project-root <root> --harness <harness> \
  --session <session> restore-from-backup          # that session
broca-session --subc <connection file> --project-root <root> --harness <harness> \
  --session <session> restore-from-backup --all    # every session in the new storage
```

With `--all`, the session named only attaches the command to the daemon. The restore runs
inside the daemon, since checking an encrypted session needs the key that wrapped the head
version being checked. For each
session it:

- keeps a session whose head and every file it names (open log and checkpoint, directory
  pages, sealed segments, id index pages, and the media, setup parts, import objects and
  enrollment overlay that records name) pass their checks and the required format markers
  are present. Nothing is written, and the session isn't held;
- takes exclusive access to a session that needs repair. If the current head needs change
  files that are missing, it checks `v/*` newest first and writes the newest complete head
  as a new version above every kept one. That rolls back incomplete changes: a seal
  moving records out of the open log into sealed segments, a revert, or a recovery;
- if the open log refers to a missing file, cuts the log just before the first batch that
  needs that file. The cut bytes are kept beside the log, as
  `logs/<addr>/<log>.restore-cut-<ms>`.

A backup can copy the head before a spending limit pauses a turn and copy the log afterwards.
The log can then contain the routing request saved for that pause even though the head or
the state root lacks its format marker. Restore checks the records it will keep and restores
the missing marker. This repair alone does not roll back the chat or cut its log.

Restore deletes nothing, and refuses a session that fails to load for any other reason: a
head or open log that fails its checks, or a recovery in progress. A session an actor still
serves is reported busy and left alone; run the command again once it has been idle. The next
load treats a restored session as after a crash: a seal the restored version hadn't
committed, whose intent record ends its log, is undone, a torn tail is cut, and an unfinished run
ends interrupted, with calls whose results are missing left indeterminate and never sent again.
A message id is never reused, since each load starts a new writer generation. When repair rolls
back a head or cuts a log, the repaired head records a sequence floor above the records the backup
holds, so the reopened session does not reuse their tool-call keys. It also gives the history a
new incarnation and history version: the runner refuses an old subscribe cursor with
`cursor_expired` and an `after_mid` read with the old history version with `history_changed`.

The command prints one line per session (`--json-events`: one JSON object, the line in its
`report` field) and exits 0 when every session was kept or restored, 1 otherwise:

- `kept`: the final head version. The report says if restore repaired a format marker
  without changing the history;
- `rolled_back`: the version it had, the version restored, and the version that was written;
- `log_cut`: the log, the first record cut, the record naming the file the backup lacks and
  that file, and the sidecar keeping the cut bytes (a rollback can cut too);
- `unrecoverable`: what each kept version lacks, for example a sealed segment no kept version
  can do without; nothing changed;
- `refused`, `busy` or `key_unavailable`: why the session was left alone;
- `failed`: the operation failed. It may have written changes before the error. Keep the
  backup and check the report before trying again.

### Request bodies of one run

`session.request_dump` (operator only, like `session.tag_map`, and not one of the runner role's
operations) rebuilds the request each step of one run sent, for a session kept in the new
storage. That storage keeps each attempt's request digest, not its bytes. Each step is rebuilt
from the session's records the way a warm-up rebuilds a recorded request, rendered with the
run's frozen render config, and written only when its SHA-256 equals the digest the step's last
attempt recorded. A written file is therefore the body the provider received. Another caller is
refused `operator_required` before anything reads the session.

Request: `{"run_id": "<run id>"}`. A run the session holds no attempt of is refused
`unknown_run`; an unknown field is refused `invalid_params`. The bodies go to
`request-dumps/<session address>/<run id>/s<step>.json` under the state root, in a folder and
files only the owner can read. Dumps are deleted a day after they are written. The reply names the
folder and each step, never any content:

```json
{"run_id": "r1", "folder": "<state root>/request-dumps/<address>/r1",
 "steps": [{"step": 1, "recorded_sha256": "<hex>", "outcome": "written", "bytes": 1834},
           {"step": 2, "recorded_sha256": "<hex>", "outcome": "digest_mismatch",
            "detail": "rebuilt to <hex>"}]}
```

`outcome` is `written`, `digest_mismatch` (rebuilt to other bytes; nothing written) or
`not_rebuilt` (with `detail` saying why; for example, a request carrying media isn't rendered,
since that needs the media delivery a running run's actor holds). A step outside the session's
current window, behind a later compaction seal, may not rebuild. `broca-session request-dump
--run-id <id>` calls it with a ten-minute reply budget.

### Deleting a session

`session.delete` (operator only, and not one of the runner role's operations) deletes one
session kept in the new storage, in either storage class, with or without a retention policy:
for a session nobody uses any more, such as an import that will be redone. It is deleted as
retention deletes an expired session: its expiry marker first, so reads of its runs answer
expired afterwards and a session created later at the same address continues its counters, then
what a move from today's storage left, then the session's head, logs and objects.

Request: `{}`; the route names the session, and an unknown field is refused `invalid_params`.
Reply: `{"deleted": true}`, or `{"deleted": false}` when no session is stored there. A session
holding work a deletion would lose (a run active or paused, a queued send, or spend not yet
exported) is refused `session_busy`, naming which. One an actor holds open, or a move is
finishing, is refused `transient`: it can be deleted once its actor closes idle. Another caller
is refused `operator_required` before anything reads the session; a session today's storage
keeps is refused `not_served_on_old_storage`. `broca-session delete` calls it.

### Credential audit

`vault.audit` (operator only, and not one of the runner role's operations) lists the credentials
the vault gives broca, with their account ids and states, and names each one broca's settings
need that the vault didn't list. Any other caller gets `operator_required`, and nothing is asked
of the vault.

### Part number map

`session.tag_map` (operator only: only a direct operator connection may call it, and it is
not one of the runner role's operations) names, for a session
kept in the new storage, which message and part each part number belongs to: the number broca
renders in front of a numbered part, as the model is shown it. No caller-facing read carries
these rows. Another caller is refused `operator_required` before anything reads the session.
A session today's storage keeps is refused `not_served_on_old_storage`, by name; an unknown
session answers as `session.read` reads it, an empty transcript that numbers nothing.

Request: `{"after_ordinal": <u64, optional>, "limit": <u64, optional>}`. `limit` counts
messages, not rows, so a message's parts are never split across pages; it defaults to 500 and
is held between 1 and 2000. An unknown field is refused `invalid_params`. Reply:

```json
{"numbered": true,
 "rows": [{"tag": 12, "mid": "<message id>", "ordinal": 7, "part": 0, "role": "user"}],
 "next_after_ordinal": 7}
```

One row per numbered part, in transcript order, sealed history included. `mid` and `ordinal`
are the message's id and ordinal (from 1) as `session.read` and `session.entries` serve them,
`part` is the zero-based index of the part's block within its message (its id in
`session.entries`), and `role` is the message's role. `next_after_ordinal` is present only
when more messages follow. `numbered` is true when the session's latest run shows the model
numbers, or when the page holds a part that an earlier run numbered; when it is false the page
has no rows. Ids and numbers only: the reply carries no content.

On the current compaction contract a part takes the number `session.entries` serves it with;
off it, the number its run's own tag rules gave it. Both are read from what was recorded when
each message was placed, so a page costs work for its own messages only. The read uses a
read-only view of the session as stored: it never takes the session's lease or occupies its
actor, and with an actor open it sees what the actor has made durable.

```sh
broca-session --subc <connection file> --project-root <root> --harness <harness> \
  --session <session> tag-map --out map.json   # {"session": "<session>", "rows": [...]}
```

## External session and call identities

New external session references use the llm-runner v2 derivation over
`{runner: "broca", harness, session}`. Folder spelling is not part of that reference.
The session's storage address, lease and store identity remain the full
`(project_root, harness, session)` triple. At startup, broca maps v2 references to
their sessions and continues to accept the older folder-based v1 references. A v2
reference shared by multiple roots is ambiguous and does not resolve to an arbitrary
session. Queued events keep the reference from their body; their publication headers
carry that same reference. Provider conversation IDs remain scoped
to the full triple and are not the external session references described above.

With `call_identity`, display-history tool-call parts and live `tool_started` and
`tool_finished` frames carry the durable call's `call_key` and its recorded
`schema_pin`. Ordinary keys are `<lineage id>:<ToolIntent sequence>`; approved calls preserve
the preparation key recorded on their `ToolIntent`. Plan sessions freeze actual provider
catalog pins at admission. A later catalog cannot change a recorded pin.
Legacy non-plan tools and older manifests have no recorded provider semantics, so
their pins remain absent rather than being invented from the argument schema.
Default `session.read` and `run.status` gain no call-identity members.
For approved calls only, existing `session.read` attribution and tool-result delivery
keys now preserve that recorded preparation key instead of incorrectly naming the later
dispatch intent. `run.tool_calls` already preserved it. Ordinary keys and all `run.status`
bytes remain unchanged.

With `tool_versions`, `session.subscribe` emits `tool_changed {provider, tool, expected, current}`
for each dispatched call that its local provider refuses with `tool_major_changed` or
`tool_schema_changed` and usable pin evidence. Each event rides the boundary of the assistant
message that made the call and is replayed from the call's stored outcome. Repeated refusals of
the same tool still emit one event per refused call. For a schema refusal, the runner verifies
the tool and expected pin against what it sent and copies the refusal's expected and current
values verbatim, whether bare schema digests or full pins. The refusal code is the signal, even
if the digests are equal. Routed-target refusals, missing or malformed schema evidence,
`tool_semantics_changed` refusals, and successful calls do not emit this event. The call's error
result still reaches the model, subject to the usual post-tool hooks and then the cut to the model's
limits (see [Step-transform routes](step-transform-routes.md#tool-results)). The runner neither retries
the call nor fetches a catalog in response to the refusal.

Broca sends a top-level `step: {message_id, index, earlier, done}` on a model
message's `tool.call` requests to providers. `message_id` identifies the recorded
assistant message. Broca uses a stable digest if the id does not fit the
`call_key` format (1–256 bytes, each printable ASCII from `0x21` to `0x7E`).
`index` counts tool calls from zero in model order. `earlier` lists
lower positions sent or still planned for the same provider module after tool
routing; it excludes calls known not to have been sent. `done` is the subset
with a durable result at dispatch. On restart broca uses the recorded message,
positions and routing facts again, and reads which results are now durable.
This metadata does not change broca's concurrent or sequential dispatch policy.
Calls without a known model message position, including programmatic calls,
omit `step`.

An error `session.head` can carry `last_run_error: {class, retry_after_secs?,
resets_at_ms?, provider_code?, limit_window?, cause?}`. Its values come from the error `run.status` reports
for the same named run, with the same caller-facing class mapping. Fractional retry
delays are preserved; a missing delay remains absent. `provider_code` copies that
run error's `provider_code` string verbatim, including `billing_exhausted` and
`account_limit_exhausted`; an error without a code leaves the member absent.
Only `account_limit_exhausted` errors can carry `limit_window`. It names the
usage limit when known (`five_hour`, `seven_day`, `monthly`, or `credit`), and
the head copies it from that run error. It is for display, not retry decisions.
`cause` copies that run error's `cause` and is absent when the error has none.
Paused, interrupted, successful and never-written sessions carry no error summary.

Compaction Setup continues to omit `ride_wait_max_ms`, `view_apply` and child-run
`session_retention`: broca does not promise provider-chosen ride waits, marked
next-step view application, or storage policies for a compaction provider's child runs.

## Compaction

A log whose first `RunStart` carries `compaction_plan_version` is a compaction log.
New compaction sessions use one session-scoped `compaction-provider/v2` route. Broca declares
`compaction-runner/v1`; a route for that role is authorized only for the provider in the
session's effective plan, not a pending refresh. Provider, preset and params remain fixed for
the session's lifetime.

Setup is content-free. A compaction send must resolve a real context limit before
admission; otherwise it refuses `invalid_params`, field `context_limit`, without writing.
Frozen legacy sessions do not acquire that prerequisite. An invalid frozen compaction run that
reaches execution without a limit ends `compaction_unavailable` before model I/O, naming the
missing limit. Setup reports the frozen model, window, output reserve, library rules,
all supported ride causes, applied view and newest entry. A refusal, unknown answer or timeout
without an applied view ends the run `error` with `provider_code: compaction_unavailable`
before any model call; Setup is retried before the next send. With an applied view, that view
remains usable.

The provider reads `session.entries`, pushes `session.apply_view` and reads
`session.applied_view`. Acceptance means the full validated view is durable, not yet applied.
Application occurs only at a step boundary and is recorded separately, including ride answers
used for that same request. Notices, applied-view reads and `generated_under` name the applied
view. Notices are serialized, coalesced in memory, and flushed completely before every ride;
they create neither records nor bus outbox work. broca does not use a length estimate to stop a
request: a provider's context-length refusal asks for a fold (a ride with cause `over_limit`).
If the ride goes unanswered, the run ends `error` with `provider_code: context_overflow` and
the original provider message, including any counts it reported. Otherwise broca resends once,
and a second refusal ends the run `context_ceiling`.

broca waits as long as the ride's `deadline_ms` says: 15 seconds, or 30 when `cache_expired` is
among the causes. Setup and notices get 2 seconds. When the provider gave no answer to Setup, up
to 4 seconds of the ride's time go to sending Setup again: once it is accepted, the ride gets the
time that is left, and otherwise the request goes out without a ride. A cancel, an interrupting
send or the end of the process ends the wait at once: a cancelled run ends as it does during a
model call, and a run cut by a restart pauses and rides again when it resumes, also when an
earlier view is applied. A step whose request may have gone out before the restart keeps the view
it had. No view is accepted from a ride that was cut, and the provider can still push the view
with `session.apply_view`. An accepting drain doesn't cut a ride; its deadline does. The same
signals end the wait for an answer to Setup, both the two seconds of one call and the up to two
minutes a chat without a view waits for a provider that gives no answer. The chat's next request
then asks for Setup again.

### Negotiated media limits

If the session's compaction provider declares `compaction-media-limits/v1`, Setup lists
`media_over_limit` and Setup, notices and rides carry `rules.media` from the serving model's
frozen [media profile](media-families.md#profile-selection). Omitted fields are unknown. A
real route or model change brings the new limits. A one-step fallback can use another media
profile but does not change the session's model identity or cause a `model_change` ride.
Only runs admitted while the session's compaction provider declares the capability record the
frozen compaction media override. An empty
override still identifies a run using the frozen table policy. Older broca can resume ordinary
runs; it refuses to resume a negotiated run after that body's first send when the config no
longer matches. Before the first provider call, an older broca re-resolves the run's frozen
config from the current catalog, as it always has, and that can drop the marker.

With that declaration, the request renderer does not use broca's age-out budget. It still
checks per-item eligibility and the stated request-wide limits. Known count and side breaks can
join an earlier ride; the request-byte check uses the complete encoded body after rendering.
A `media_over_limit` ride names the broken limits in `media_over`. The answer applies to the
same step. If the answer is `nothing` or fitting is still needed, broca replaces items with its
stable `reason=request_cap` note. It chooses anew for each request from the whole chat, in an order
that keeps the choice the same from step to step, so the cached prompt survives:

1. Some providers take large images only up to a number of images in a request, for example none
   over 3,000 pixels once there are more than 20. When that is the only broken limit, the images
   over the side length are left out, all at once, if they are at most a quarter of the number and
   the model has answered since each of them arrived.
2. Otherwise the oldest go, as many as the request is over the limit, rounded up to a multiple of a
   quarter of the limit. At a limit of 100 images, the 101st makes the oldest 25 go, and the next
   change comes with the 126th. Bytes go in the same steps.

Unanswered user media are never replaced. A new attachment over its own per-item limit fails
`media_too_large`; an item that cannot be sent at all does not cause a ride. If the remaining
request is still oversized and no more media can be marked, the model provider decides whether it
fits.

A positively identified upstream media refusal on the negotiated path gives compaction a chance
to provide a smaller view before one resend, unless the step's view is frozen. A frozen step
uses the same last-resort fit without a ride. A retry that cannot produce a different fitting
body ends with the original refusal; a second refusal also ends the run
`error` with `provider_code: media_limit_exceeded` and `detail: {limit}` when known, not
`context_overflow`. Without the compaction declaration, broca sends no new Setup, notice or
ride fields and keeps its existing request rendering, aging and refusal behavior.

When the provider catalog that decides an entry's attribution cannot be read,
`session.entries` refuses with `projection_not_ready` and `detail.class: "transient"`, for
ordinal, message-id and tag selections alike. The caller may retry; this refusal does not mean
an empty transcript or missing ids/tags.

Numbered parts follow the latest host marker's checkpoint. A marker naming another harness or
session refuses the log on load. Tool-result deliveries are a separate `delivered` list, with
sender and template attributed by submission id; the render plan edits the stored output before
appending kept deliveries. Every first-sent result kind can carry a queued tool-result send.

Each run freezes a compaction plan version. New runs record the view library's version (5).
The release before the one that started recording 5 already read it, so a rollback by one
release can still resume every run. An unfinished run resumes only under a version broca plans:
2, 3, 4 or the library's current version. Runs recorded at 2, 3 or 4 check and plan their views
at 4, where an encrypted reasoning part (OpenAI Responses, ChatGPT) is never bound to the history
before it, so their requests keep their bytes. A run recorded at 5 plans at 5, where under
`signed_parts: bound` an encrypted part is bound as signed thinking is. A new run after completed
older-version history freezes the version broca records and renders history under it, with one
prompt-cache rewrite rather than a permanent session freeze.

The view rules' `signed_parts` come from the view library's `rules::for_model`. A run that froze
the catalog's `preserved_reasoning` fact passes broca's own decision whether it drops reasoning
from before the latest change (bound when it does, none when it doesn't); a run that froze none
passes no fact and keeps the library's default for its model.

Legacy logs never enroll in v2. They render their last applied v1 view, or raw history if they
never applied one, and drop an outstanding v1 `view_due`. They make no v1 provider calls or new
notice/outbox work, and decide an over-window request themselves without waiting.

### ChatGPT chain resets

Before rendering a ChatGPT step, a known missing response chain can request a bounded
`compaction.ride` RPC with cause `chain_reset`. Age retirement uses the transport's 40-minute
decision, and run-start acquisition supplies its existing idle/absent-socket decision. The
transport records why the socket has no usable completion receipt in the attempt's
`full_input_reason` (for example, `new_connection_age`). The pre-render request and the
attempt use that same retirement decision, not an elapsed-gap guess. A retry or refusal
discovered during sending does not re-enter this boundary and never announces a new
chain-reset request. Cache warms neither produce these signals nor replace the previous model
request's [cache-evidence fingerprint](cache-evidence.md).

## Retired ride-placement trial

New runs always render a ride (text a send delivered with a tool result) inside its carrying
result. The 12 November project-folder trial has ended; the state-root `experiments.json` file
is no longer read and cannot change admissions.

Runs admitted while the trial switch was on still carry `ride_placement: "after_results"` in
their frozen render config. Decoding and rendering that value remain supported so resumes and
rebuilt requests reproduce their recorded bytes: each ride is its own text block after all of
the turn's tool results, which hold only the tools' own output. This compatibility can be
removed once those stored runs no longer need rendering. An older build that drops the member
refuses such a resume (`frozen_render_config_drift`) rather than using the other placement.
