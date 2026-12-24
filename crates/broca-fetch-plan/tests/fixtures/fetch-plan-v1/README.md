# fetch-plan-v1: the fetch plan, the composition and relayed-call correlation

Copied from prefrontal `61916e784b`, `test-vectors/fetch-plan-v1/`; paths below are that
repository's. Take the whole folder again when it changes, this page included. Broca refuses a
plan with `composition.compaction`, so of the two-phase example that has one it checks only the
identity.

These synthetic vectors pin fetch plans sent to the runner, the canonical
composition passed to tool providers, and call correlation keys. See the
[plan producer](../../crates/prefrontal-base/src/fetch_plan/mod.rs) and the
[independent vector checks](../../crates/prefrontal-core/tests/it/fetch_plan_v1_vectors.rs).

## Contract summary

- `composition_digest` is SHA-256 over all RFC 8785 (JCS) composition bytes,
  written as 64 lowercase hex characters.
- The composition lists every plan provider. Text-only and hook-only providers
  have empty tool lists.
- A provider chooses variants by module IDs, tool names, capability tags,
  preset, params and configuration. Identity does not affect these bytes
  except as described under [Persona text exception](#persona-text-exception).
- The runner must advertise the `llm-runner/v1` major, the `plans` group and
  its ops in `role.describe` before core sends a plan.
- On Broca, core excludes its own `web_search` so the runner uses Plexus directly.
- The onward relay key is `pf:<relay record id>`. The relayed call examples
  also pin the separate optional `origin` containing the carrier and its key.

## Files

Every digested vector is three files with one stem:

| File | Content |
|---|---|
| `<name>.json` | pretty JSON, keys in a readable order |
| `<name>.jcs` | the exact RFC 8785 bytes: UTF-8, no trailing newline |
| `<name>.sha256` | SHA-256 of the `.jcs` bytes: exactly 64 lowercase hex characters, no trailing newline |

`.gitattributes` marks `.jcs` and `.sha256` as binary so no checkout rewrites
them.

| Folder | What |
|---|---|
| `compositions/` | one triple per composition |
| `plans/` | one triple per plan. The `.sha256` is the plan identity (below). |
| `sends/` | `session.send` first-send bodies carrying a plan |
| `calls/` | future relayed tool calls with `origin` (pending subc-protocol 0.28.0), and `pf-call-keys.json` (the key bound) |
| `subscriptions.json` | complete hook and phase vocabulary, including stage-3 `approve` |
| `catalog-requests.json` | tool preset/params and text-only fetch request shapes |
| `admission/` | admission outcomes: what Broca must do with a plan, including refusals |
| `generate.py` | lays the files out from hand-written values and computes bytes and digests |

`browser_use` and `computer_use` go to Cerebellum; `web_search` goes to Plexus.
`calls/relayed-web-search-from-opencode-plugin.json` preserves the historical
relay example for a plugin call with no originating key. The example uses a
`pf:` key and no `origin`. It records the model's `query`, `max_results`,
`include_domains` and `recency` arguments alongside an illustrative
`agent_assertion`, not a valid signature. Core does not emit this frame.

The vectors hold only objects, arrays, null, ASCII strings, booleans and small
integers; no floats. Within that domain every RFC 8785 implementation agrees.
`crates/prefrontal-core/tests/it/fetch_plan_v1_vectors.rs` recomputes every file
with a full RFC 8785 implementation (UTF-16 key order, ECMAScript number form
including exponents), independent of the generator, requires
prefrontal-core's shared `prefrontal_core::rfc8785` to produce the same bytes
wherever it accepts a value, and checks every `pf:` key with subc-protocol's
`validate_call_key`.

The independent test also verifies the pinned
[`tool-provider/v1` composition vectors](commons/tool-provider-v1-composition-digest.json).
They cover non-ASCII characters, floats and key ordering.

Provider ids are module ids (`prefrontal-core`, `aft`, `magic-context`,
`plexus`). A provider's preset, when its default catalog lists it, is the
session role: `head`, `worker` or `reader`; otherwise the item omits it.
Tool names, param values and capability tags are illustrative; the
shapes, ordering rules and bytes are pinned. Core's catalog refuses any other
preset name.

## Shapes

### `session.send` with a plan

The first `session.send` carries the plan as a top-level `plan` member.

| Field | Type | Required | Producer → consumer |
|---|---|---|---|
| `prompt` | string | yes | core → Broca |
| `send_id` | string | yes | core → Broca |
| `model` | object `{provider, model, variant?}` | yes | core → Broca |
| `plan` | Plan | first send, or identical later repeat, when the runner's `role.describe` declares the `plans` group naming the plan ops | core → Broca |
| `tools`, `system`, `context_management` | — | absent when `plan` is present; presence refuses `invalid_params {field}` naming the offending send member | |

The plan names no session: the route stamp supplies its scope. A retry after
an auth pause repeats the first send byte for byte, with the same `send_id`
and plan. See the [head](sends/broca-head-first-send.json) and
[worker](sends/broca-worker-first-send.json) examples.

### Plan

| Field | Type | Required | Producer → consumer |
|---|---|---|---|
| `tool_items` | array of Item | yes, may be empty | core → Broca |
| `system_text_items` | array of Item | yes | core → Broca |
| `compaction_item` | Item | no: omitted when the session has none or the runner does not declare the `compaction` group in `role.describe` | core → Broca |
| `step_transform_items` | array of StepItem | yes, may be empty | core → Broca |
| `composition` | Composition | yes | core → Broca → every provider, verbatim |
| `composition_digest` | string, 64 lowercase hex | yes | core → Broca |

The `llm-runner/v1` contract refuses a plan carrying `compaction_item` when
its runner does not declare the `compaction` group in `role.describe`. Broca
accepts `compaction_item` when that group is declared (since 0.3.192), but
acceptance of `composition.compaction`, which the contract requires alongside
the item, is still pending in Broca. No production Broca plan or Broca-named
vector carries a compaction item.

Broca does not declare hook support either. Until its `role.describe`
declaration includes hooks, it refuses every non-empty `step_transform_items`
list with `invalid_params {field: "plan.step_transform_items"}`. Core's plan
builder refuses to build steps for a runner whose declaration lacks hooks. A
Magic Context step-transform item also requires a Magic Context compaction
item in the same plan.

Magic Context's preset is always the session role. The old `primary`,
`subagent`, `tools-only` and placeholder `default` names are retired from
plans. Compaction is represented only by the compaction item and
`composition.compaction: {"provider": "<module id>"}`: the composition member
exists if and only if the plan has a compaction item, names the same provider,
and is otherwise omitted entirely, never `null`. There is no
per-item `compacts` flag.

Heads receive Magic Context tools and text whether or not they compact. A
non-compacting head receives exactly `ctx_memory`, `ctx_note`, `ctx_search`,
sorted by name, as Magic Context's tool catalog serves them. A worker or
reader receives no Magic Context tool or text item unless Magic Context is the
plan's compaction provider; when it is, the role's reduced subagent catalog is
used. A compacting head instead receives the full Magic Context catalog. No
current production runner compacts, so no production worker or reader plan
includes Magic Context. Reduction hooks require tags and `ctx_reduce`; the
four hook plans are synthetic fixtures for a runner that declares both hooks
and compaction. They carry a Magic Context compaction item so the hooks have a
compacting session, and each has a paired admission case for a runner without
hooks. Neither set is a production Broca plan.

| Plan vector | When core sends it | MC presets |
|---|---|---|
| `plans/broca-head` | Broca declares `plans`; `composition.compaction` support is pending | `head` for tools/text; non-compacting tools, empty step transforms, no compaction item |
| `plans/broca-head-no-compaction` | same head, retained for existing vector consumers | `head` for tools/text; identical to `broca-head` |
| `plans/broca-worker` | Broca worker; `composition.compaction` support is pending | no Magic Context items |
| `plans/broca-worker-unknown-provider` | worker with a required unavailable provider | no Magic Context items |
| `plans/broca-reader` | Broca reader; `composition.compaction` support is pending | no Magic Context items |

The Broca worker and reader vectors have no Magic Context tool, text, or
compaction items. The worker vectors are `plans/broca-worker` and
`plans/broca-worker-unknown-provider`; `plans/broca-reader` pins the reader
case. The separate synthetic hook vectors do not represent production worker
or reader plans.

Rules:

- **Join.** System texts are joined with `"\n\n"` (join version 1); an empty
  text contributes nothing. Each text's bytes are joined verbatim, with no
  trimming or newline normalisation.
- **Order.** `system_text_items` order is precedence, and `prefrontal-core`
  is first. `step_transform_items` order determines the operation order.
  `tool_items` use model-facing order, provider by provider, each in the
  provider's catalog order, frozen at admission.
- **One list per role, two-phase fetches.** A provider with both a tool
  item and a text item (AFT, Magic Context) appears once in each list. The
  runner first fetches tools without `system_text`. After admitting the tool
  providers, it fetches text with the tool item's `preset` and `params` unchanged,
  the text item as `system_text`, and the admitted composition (after optional tool
  providers are removed). Without the tool item's members the provider would answer
  with its default tools and write the text for those.
  The four collections (`tool_items`, `system_text_items`, `compaction_item`,
  `step_transform_items`) separate providers by role. A provider appears at most
  once in each list; a duplicate is refused as `invalid_params {field}`
  naming that plan list.
- **Text-only fetch.** A provider with a text item and no tool item is fetched
  with `params: {}` and the text item's preset and params in `system_text`,
  and answers an empty tool list. A tool item's `preset` is an optional
  top-level field on `CatalogRequest`. The runner passes `item.preset` and
  `item.params` unchanged.
- **Optional.** Tool and system-text items may carry `optional: true`;
  producers omit the member otherwise, and a missing member means required.
  Core marks only direct search tool providers optional; repository (AFT),
  Magic Context and core items stay required. Broca refuses literal `false`
  on any item, and any `optional` member on compaction or step-transform items,
  as `invalid_params {field}`. A head's persona item is never optional.
  **Runner advertisement:** optional tool items require the exact token
  `fetch-plan-optional-tools/v1` in the runner's `role.describe.capabilities`
  array, in addition to its existing `llm-runner/v1` plans declaration.
  Core omits nonessential search providers entirely when that token is absent
  or discovery fails; it never falls back to required search items. Required
  repository, core and Magic Context items are unchanged. The optional-tool
  admission vectors record the token in `runner_declaration.capabilities`.
  The token is not a plan member and does not change any plan or composition digest.
  This replaces the former system-text-only rule: `refuse-optional-non-text`
  now tests compaction, not tools; `refuse-optional-false-tool` pins literal false.
  Admission fetches tools first. A refused, timed-out, unknown or stale optional
  tool provider goes to `absent_items` with `kind: "tool"` and reason
  `refused | timeout | unknown_module | plan_stale`. Its text item, if any, also
  goes absent (`kind: "system_text"`) without being fetched, even if required.
  Before fetching any text, remove that provider's **whole entry** from
  `composition.providers`; preserve surviving order, step-transform items,
  compaction and unknown members unchanged. Do not rebuild or normalize them.
  Freeze `composition_digest` over this admitted composition's JCS bytes.
  Every second-phase text `tool.catalog` request carries the admitted
  composition, and its reply must match the admitted digest.
  `admit-optional-tool-two-phase` pins both phases, the admitted composition's
  JSON/JCS/SHA-256 triple and `catalog-requests/optional-tool-two-phase-text`
  request triple, including opaque members and ordered frozen steps.
- **Every provider is composed.** In the planned composition, every provider
  named in a plan list appears exactly once in `composition.providers`, and
  no other provider does.
- **Digest.** `composition_digest` equals SHA-256 of the JCS bytes of
  `composition`. Broca recomputes it over the composition as received and
  refuses a mismatch as `invalid_params {field: "plan.composition_digest"}`,
  using commons' `composition_digest()`. Tool fetch replies
  are checked against the planned digest; text fetch replies against the
  admitted digest after optional tool providers have been removed.
- **No deadline in the plan.** Broca's one 10 s admission deadline applies.
  Each optional tool fetch has its own 5 s budget capped by that shared deadline.

#### Item

| Field | Type | Required | Producer → consumer |
|---|---|---|---|
| `provider` | string, module id | yes | core → Broca (route target) |
| `preset` | string | no; see the role-specific discovery rules below | core → Broca → provider, verbatim when present |
| `params` | object | yes, may be `{}` | core → Broca → provider, verbatim |
| `optional` | `true` | no, tool and system-text items only | core → Broca |

`params` is opaque to Broca and carried verbatim. Its shared vocabulary is
`behavior`, `scope`, `tool_descs` and `exclude`, plus provider-specific fields.

Core first asks each provider with exactly `{"params":{}}`. Only a default
answer whose `presets` list contains the session's exact preset permits that
preset and its variant params on a tool, compaction or step-transform item.
Otherwise that item omits `preset` entirely (never `null` or an empty string)
and uses `params: {}`.

System-text items use a separate compatibility rule: core omits their preset
only when the carrying runner declares the `system_text_default` describe group
and the provider's daemon catalog entry declares `system-text-default/v1` in
`capabilities.provides`. Either fact alone, or neither, keeps the named preset.
Text params are preserved. A runner's `system_text_preset_required` refusal names
the provider and is reported as a terminal launch failure, never a timed retry.

`presetless-items` and
`admit-presetless-items` pin absent presets in every item role and default
transform declarations. The existing `refuse-declared-preset-gone` and
`refuse-declared-preset-gone-two-subscriptions` cases still refuse an explicitly
named preset that disappeared, not an omitted preset.

#### StepItem

An Item plus:

| Field | Type | Required | Producer → consumer |
|---|---|---|---|
| `subscriptions` | array of `{hook, tools?, ops, phase?, on_unavailable, budget_ms}` | yes | core → Broca |

`hook` is one of `pre_user`, `post_assistant`, `pre_tool`, `post_tool`.
`tools` limits the subscription to named tools and is omitted for all tools.
`ops` lists `prepend`, `append`, `replace` on text hooks and is empty on
`pre_tool`: `mutate` answers pass or rewritten input, `validate` answers pass
or deny, and `approve` answers pass or a human question.
A plan with `append` on `pre_tool` is refused as `invalid_params`, with
`detail {field: "plan.step_transform_items", item, subscription,
problem: "ops_on_pre_tool"}`.
`phase` is `mutate | validate |
approve` and appears on `pre_tool` only. A provider wanting two phases declares
two subscriptions. `approve` is the runner-side approve gate, whose decline
reason is `pre_tool_declined`. The subscription vocabulary includes this
phase even when a plan does not use it.

Core copies `on_unavailable` (`pass | refuse`) and `budget_ms` (positive
integer milliseconds) from the provider's per-preset declaration into every
subscription while composing. An omitted declaration policy means `refuse`,
except on `post_assistant`, which always passes; declaring `refuse` there is
malformed. These values are frozen in
the plan and inside its composition digest, and the runner caps each call's
budget with its own engine-wide limit.

Admission compares against the current declaration, not for equality. Equal
or stricter subscriptions admit and remain frozen: `refuse` is stricter than
`pass`, and a budget no greater than the declared budget is within bounds.
A looser policy or budget, or planned `tools` or `ops` no longer covered by
the declaration, refuses `plan_stale` with
`detail.differences: [{kind: "subscription_loosened", provider, hook, phase, field}]`.
Core derives plans from declarations, so wider planned tools or ops mean the
current declaration narrowed after the plan froze; rebuilding the plan is the
remedy. Omitted `tools` means all tools on either side; listed tools and ops
must be subsets of the declared bounds.
A missing declared subscription refuses with
`{kind: "subscription_missing", provider, hook, phase}`. Every subscription-scoped
difference requires `phase`, set to `null` for hooks without phases, so two
`pre_tool` phases remain distinguishable. A gone preset produces exactly one
`{kind: "preset_missing", provider, preset}` per item, regardless of its
subscription count.
Vectors: `plans/pre-tool-{declared,tightened,two-phase}` and the corresponding
`admission/admit-pre-tool-*`, `refuse-subscription-loosened-*`,
`refuse-declared-{hook,preset}-gone`, `refuse-declared-preset-gone-two-subscriptions`,
and `refuse-pre-tool-append`. The two-phase admission refusal changes only
`validate`, not `mutate`. The hook vectors carry Magic Context compaction and
have admitted outcomes with runner declarations `{hooks: true, compaction:
true}`; `refuse-runner-without-hooks-*` twins pin the same plans against
`{hooks: false, compaction: true}`. Every shared admission outcome records
both runner declarations explicitly.

### Composition

```json
{"providers": [{"provider": "<module id>", "tools": [{"name": "<tool>", "capabilities": ["<tag>", ...]}, ...]}, ...], "step_transform_items": [{"provider": "<module id>", "preset": "worker", "params": {}, "subscriptions": [{"hook": "pre_tool", "phase": "validate", "ops": [], "on_unavailable": "pass", "budget_ms": 1000}]}]}
```

| Field | Type | Required | Producer → consumer |
|---|---|---|---|
| `providers` | array | yes | core → Broca → every provider, verbatim |
| `compaction` | object `{provider: "<module id>"}` | only when the plan has a compaction item; omitted otherwise, never `null` | core → runner → every provider, verbatim |
| `step_transform_items` | array of StepItem, identical to the plan's ordered list | core always sends it, `[]` when empty; consumers also accept it omitted | core → Broca → every provider, verbatim |
| `providers[].provider` | string, module id | yes | |
| `providers[].tools` | array, empty for text-only and hook-only providers | yes | |
| `providers[].tools[].name` | string, the final model-facing name after removals | yes | |
| `providers[].tools[].capabilities` | array of capability tags | yes, may be empty | |

A provider chooses its text and tool variant only from provider ids, tool names, capability tags, preset, params and config; scope, agent and session identity never enter a fetched byte.

#### Persona text exception

Head persona text is the one named exception to the sentence above:

1. **Who.** Only prefrontal-core's head persona item. No other provider reads scope, agent or session identity to choose bytes, and the composition never carries them.
2. **What selects it.** The verified stamp's `agent_id` only. Params, preset and composition cannot name an agent, and a request naming one is refused.
3. **Frozen.** The persona's digest is frozen in the manifest at admission like every other item, so a rename or rebind mid-session never changes the bytes. Change policy decides when a refreshed persona applies.
4. **Workers.** Worker role text (`persona.material`, `kind=role`) is gated on its scope ref, not on an agent.

Rules:

- **Canonical order.** Providers sort by module id, tools by name, and each
  tool's capabilities, all bytewise (ASCII), with no repeats. So the
  provider list depends only on the session's final tool set. The ordered
  step-transform list is also hashed, so its order affects the digest, but
  text-item order does not (vector `plans/broca-head-text-reordered`: same composition
  digest as `plans/broca-head`, different plan identity). Broca refuses
  non-canonical order or repeats as `invalid_params {field: "plan.composition"}`.
- **Frozen step transforms.** `composition.step_transform_items` mirrors
  the plan's items, including provider, preset, params and subscriptions with
  frozen policy and budget. Core always sends it, as `[]` when there are no step transforms; a consumer also accepts it omitted.
  No scope or identity enters the composition.
- **Compactor.** `composition.compaction` names the compaction item's provider
  and participates in both digests. It is omitted without a compaction item.
- **Who reads it.** Providers resolve their own text against the composition.
  The runner carries it verbatim, hashes it and checks each tool provider's
  fetched names and capability tags against its entry.

The commons vector `tool-provider-v1/composition-digest.json` uses a
different, flatter composition to illustrate the digest rule only. This
folder pins the shape.

### Plan identity

The plan's `.sha256` file is SHA-256 over the JCS bytes of the whole plan as
received. A later send repeating the identical plan is a no-op accept. A
different plan is refused as `plan_drift {frozen, sent}`, with these identities.
A plan on a session whose first episode had none is refused as `plan_drift`
with `frozen` absent.

### Relayed tool call

A tool call core forwards (browser, computer, the `web_search` relay) is an
ordinary `ToolCallRequest` (subc-protocol) with one added top-level
member:

```json
{"name": "browser_use", "arguments": {...}, "call_key": "pf:<relay record id>",
 "origin": {"carrier": {"kind": "reserved", "module_id": "broca"}, "call_key": "<the carrier's key>"}}
```

| Field | Type | Required | Producer → consumer |
|---|---|---|---|
| `call_key` | string, `pf:` + relay record id | yes on every call core relays | core → Cerebellum, Plexus |
| `origin` | `Option<CallOrigin>`, pending subc-protocol 0.28.0 | future: when the originating call carried a `call_key`; core does NOT send it today | core → Cerebellum, Plexus |
| `origin.carrier` | typed `Principal` identifying the original caller, copied verbatim from subc's route stamp; e.g. `{"kind":"reserved","module_id":"broca"}` | yes | |
| `origin.call_key` | string, that carrier's key, verbatim | yes | |

Rules:

- **Never inside `arguments`.** Both providers refuse undeclared argument fields.
- **Caller-stated.** Providers record `origin` for attribution only, and
  never key, dedupe, authorize or withdraw on it. Every shared record keys on
  `(stamped principal, call_key)`, here `(reserved:prefrontal-core, pf:…)`.
- **Absent origin.** The historical plugin relay example has no originating
  carrier key, so it has no `origin` (`calls/relayed-from-opencode-plugin.json`).
- **The key.** The relay record id is durable, printable ASCII (0x21–0x7E,
  no space), 1 to 253 bytes, so `pf:` plus the id passes subc-protocol's
  `validate_call_key` (1 to 256 bytes). A resend of the same relayed call
  reuses its record and key. `calls/pf-call-keys.json`
  pins the bound: a 253-byte id is accepted, 254 is refused by the validator,
  and an empty id (`pf:`) passes the validator but is refused by core's own
  record-id rule.
- **Carriers, not module ids.** The stamped principal is a typed object, never a bare module id or the display
  string `reserved:broca`.
  Confirmed from subc-protocol 0.27.0 `src/lib.rs`: `#[serde(tag = "kind",
  rename_all = "snake_case")]`, `Reserved { module_id: String }`, `Direct`,
  `Unverified`; wire kind values are `reserved`, `direct`, `unverified`.
- **Pending subc-protocol 0.28.0; core doesn't send it until then.**
  `origin: Option<CallOrigin>` is top-level beside `call_key` and `schema_pin`,
  omitted when None. `CallOrigin { carrier: Principal, call_key: String }` is
  validated by `validate_call_origin`, which checks the key through
  `validate_call_key` and names the field `origin.call_key`.
  These vectors retain the optional shape. A late-result entry's
  `invocation_id` equals the `pf:` key.

## Admission outcomes

Each `admission/*.json` names a plan (or inline plan), simulated fetches where
needed, and Broca's answer. Refusals write nothing to the session WAL, so a
retried first send starts clean.

The frozen baseline carries the admitted `composition_digest` and, when
nonempty, `absent_items: [{provider, kind, reason, provider_code?}]`.
`session.send` returns these inside `result.baseline`; `session.baseline`
returns the same baseline. With no absences, omit `absent_items` and retain
the plan's digest, preserving existing baseline bytes. Older optional-text
outcome vectors show `absent_items` directly under `expected` as a shorthand
for that baseline member; the optional-tool vectors pin the baseline nesting.
Core accepts a changed digest only when its own subtraction of the absent
optional tool providers produces exactly that digest. An absent required
tool provider or any other digest change refuses admission locally.

- `fetch_unavailable {provider, reason}` is class `transient` for required
  items, including unknown modules. `reason` is `timeout`, `unknown_module`,
  or `refused` (with the provider's code).
- Optional text-phase fetch failures admit with `absent_items:
  [{provider, kind: "system_text", reason}]`, with the same reason values.
  Text-only absence leaves the composition and digest unchanged. Optional tool
  failures additionally allow `plan_stale`, remove the provider
  before text fetches, and report the admitted `composition_digest`.
- `plan_stale {differences: [...]}` always uses internally tagged objects:
  - `{kind: "composition_digest", provider, expected, got}`
  - `{kind: "tools", provider, missing, unexpected}`
  - `{kind: "capabilities", provider, tool, expected, got}`
  - `{kind: "text_tool_names", provider, missing, unexpected}`
  - `{kind: "subscription_loosened", provider, hook, phase, field}`
  - `{kind: "subscription_missing", provider, hook, phase}`
  - `{kind: "preset_missing", provider, preset}`
  `field` names only a subscription field (`tools`, `ops`, `on_unavailable`,
  or `budget_ms`). Subscription differences always include `phase` (`null`
  without phases); preset differences occur once per item.
- `tool_name_collision {name, providers}` names the colliding model-facing
  name and its providers.
- `invalid_params {field}` covers duplicate providers in a role list,
  forbidden send members, invalid optional encoding, digest mismatch and
  non-canonical composition. Malformed subscriptions use
  `invalid_params {field: "plan.step_transform_items", item, subscription, problem}`.
  Malformed admissions consistently use the runner's `invalid_params` code.
  Plan drift follows [Plan identity](#plan-identity).

The admission vectors pin both the defect and the refusal. The Rust vector
check tests both. A provider refusal has `reason: "refused"` and a separate
`provider_code`, distinct from the admission refusal's top-level `code`. A
`timeout` or `unknown_module` reason does not carry `provider_code`. These
rules apply to both `fetch_unavailable` and `absent_items`.

## Explicit `bash runon`

Worker AFT params carry only `remote_exec: {enabled, default_demand?}` and
`siblings: [canonical absolute path, ...]`. Heads and workers use explicit
`runon: "linux"` for Linux-safe builds and tests, following AFT's bash guidance.
Command-prefix matching is retired. Core resolves
trusted authorization before preflight and freezes these params on the worker's
first send. AFT routes explicit `runon` calls. It does not read project config to
authorize a remote run. The `runon` parameter is exposed only when `enabled` is true.

Run `python3 test-vectors/fetch-plan-v1/generate.py` to regenerate the JSON,
JCS, digests, and derived send and admission vectors together. Add `--check`
to verify generated bytes without writing files. The worker example uses
explicit synthetic sibling roots; the generator does not inspect a checkout.

## Current digests (role presets and compaction)

Generated by `generate.py`. All Broca vectors omit compaction; every item
uses a role preset. Earlier migration tables are historical, not current pins.

| Plan vector | Plan identity SHA-256 | Composition SHA-256 |
|---|---|---|
| `broca-head` | `8f3ac238ef62c3ea5018135445beb0db6b568cdeba8674a2edadb5de03490022` | `e5d6c646c78f48fe16b1e3f3d1ee8a656f7bbd5447ba6b8b02a4837d44c4d3a7` |
| `broca-head-no-compaction` | `8f3ac238ef62c3ea5018135445beb0db6b568cdeba8674a2edadb5de03490022` | `e5d6c646c78f48fe16b1e3f3d1ee8a656f7bbd5447ba6b8b02a4837d44c4d3a7` |
| `broca-head-text-reordered` | `14531e80b0af6cc5340b03c5722a6499873cfe1fd31688ac39731c29986c8b92` | `e5d6c646c78f48fe16b1e3f3d1ee8a656f7bbd5447ba6b8b02a4837d44c4d3a7` |
| `broca-worker` | `b43df613b0e80cff008a8067d79c489441755a8db968d8ef04d5255fdd72fbfc` | `c39930d6b85fdc167adf31d66ce8f5b00adc1dc697eb8428d70ce76e0ecd1788` |
| `broca-worker-policy-absent` | `c46920db8a1c43b6e578cb8540ff28f38a37138b39b2ca168089369d39f507aa` | `c39930d6b85fdc167adf31d66ce8f5b00adc1dc697eb8428d70ce76e0ecd1788` |
| `broca-worker-policy-disabled` | `54f290fff4bef7e6c04f30c824f9195eefbe022fb5a07d896a2729ae5bbba4f3` | `c39930d6b85fdc167adf31d66ce8f5b00adc1dc697eb8428d70ce76e0ecd1788` |
| `broca-reader` | `91ddc383e4abf1ffb72339d674590ff0627d892e8d2740a281ec2165dea0668c` | `437daa8dd11309877f49113a646ac30242d36975fd0aa444b218b3fb198c9f3e` |
| `text-only-and-hook-only` | `0d49d4ce41feaf6ae99ccd0ff29bb1190b3f36b5121f20d20ec7292de59dcc12` | `4fbb7040e057600736798e3def78aa85af81305cb1b1d217638f7bad8457b623` |
| `broca-head-plexus-direct` | `05766eb539d5c21cada0f403049c705639be4749915803d85952485713b86785` | `9ce573eb40d0f5915ad1b1dd25a3e69c5c07713cefbdeac92f1135192367afd1` |
| `broca-head-plexus-no-exclude` | `b8445bb61d5aecf28a5c874e7c11edc0127a9db176a4906fb9160fb7860cb9f3` | `9c3f75fe0ab282e77cbb3f2da80041e425818be953ad286f7edbd65c0d5854c5` |
| `broca-head-optional-text` | `2364a41294deba1c7a283d4be2847b1e267badeac526eb584ef336e235b102b2` | `c5128fb525aa4af8f05b3a7ee015b506e83ea26820aa04d3ab1ab2b437e56723` |
| `broca-worker-unknown-provider` | `0174d5171773124661ee296e522ce963c00bdb5eaacfb0708a468641e45fa3c5` | `40e7a83842d0bccd11b3670645fe42c32accae60c3761eac05b6302e6489d24f` |
| `pre-tool-declared` | `93cb52994ad60bdee3feac440532f51f2584861643b8732613f9feee6b87af1a` | `0482cc96fe3b2a69a8a81a10d43a23a18151ed81450d39c3d3d24fa82cb2189c` |
| `pre-tool-tightened` | `4bc9fbe2e74b02ac92ceac4ff7315f2fabe60ac85adf41856442bac1d5c0ae96` | `12107bb71f007a0eb61bc98ebdee4bd0c6299967ccd576fe3807a8935f350dd9` |
| `pre-tool-two-phase` | `b9f8da8516ca579ac8a026df2e319fb976aaa99390edb80f40cfb37cf926fc42` | `269eea6f25a2e32d586de78e255fa49aa6debe8ce3d5545a6be2052298e59745` |
| `broca-worker-optional-tool` | `d5e82d08512dc140c15b5255ba13908ee21ffec6a87795e598b1ade17f04f8cd` | `dcaa55d3339b3317212be7c4d17d28910f2948ded66e506ae829df6dda5813c9` |
| `broca-worker-optional-tool-with-text` | `95044db70dcd2f3559291aa6e1748939534ef7329584b207e69a172009bc5d94` | `dcaa55d3339b3317212be7c4d17d28910f2948ded66e506ae829df6dda5813c9` |
| `optional-tool-two-phase` | `1d3ca7fe7cd9f8c2a1371783c6c2180338c253f85ee196c85390c634c179a9fb` | `600786dfbeacf1e5587437d75b38ab6c82a18674f9faf72e6827688c3649b8fe` |
| `presetless-items` | `d492a72c238a50e3ffaa7bca195630854e17c0821a2e602a104909734797abd2` | `643cf48b3e2e2d8ceb33b3b35dbbe394f4ad8ce70ad5a9d2934b333206d84246` |

Admitted compositions remove whole provider entries only. The two-phase text
requests are also pinned as JSON, JCS and SHA-256.

| Admitted composition / request | SHA-256 |
|---|---|
| `compositions/broca-worker-optional-tool-admitted` | `c39930d6b85fdc167adf31d66ce8f5b00adc1dc697eb8428d70ce76e0ecd1788` |
| `compositions/broca-worker-optional-tool-with-text-admitted` | `c39930d6b85fdc167adf31d66ce8f5b00adc1dc697eb8428d70ce76e0ecd1788` |
| `compositions/optional-tool-two-phase-admitted` | `0856d31b85000103ca214234dfedc2a935733d1e5b887b4757f618f88c492ab4` |
| `compositions/broca-worker-optional-tool-two-phase-admitted` | `c39930d6b85fdc167adf31d66ce8f5b00adc1dc697eb8428d70ce76e0ecd1788` |
| `catalog-requests/optional-tool-two-phase-text` | `5daf0364c69eb6717e0fe225a77549c04bac430c3016bf5460b1e0cec1822667` |
| `catalog-requests/optional-tool-two-phase-broca-text` | `d05128f21961fd5da7e52ff3ca198fef5ce0f9c4b86252c21da0bfaeb719e30b` |
