# Step-transform routes

`SubcHookPlane::new(Arc<SubcConnection>)` implements `broca_core::HookPlane`.
It opens a session-bound module route with `step-transform-provider: v2` and the
session's actual harness. `transform.hook` uses the commons `OpRequest<HookCall>`
wire envelope; the route supplies session identity, so bodies carry no harness,
session or lineage. Discovery uses commons `check_describe`
before any declaration or hook is sent.

Scoped sessions open under the same frozen `(owner, ref, epoch)` selector as tool
routes, including admission's declaration and every hook phase. Unscoped sessions
omit the selector as before. A send that adopts a scope for its session, or reopens it at a
later epoch, has its `pre_user` hooks asked under that scope, which its run then records,
however the send is delivered. A scoped-open refusal is returned without falling
back to an unscoped route. Compaction uses the same scope selection and role-route
machinery for discovery, Setup, `view.get` and ride, but keeps the session's real
harness rather than translating it to `runner`.

Daemon refusals of scoped role opens are counted by code in
`health.check.metrics.scoped_role_route_refusals`. The routing WARN names the
session identity, provider, role and refusal code, at most once per minute per
`(provider, code)`. Counts include suppressed warnings. Setup and hook failure
classification is unchanged: these diagnostics do not turn a failed call into
a successful unscoped retry or change the run's terminal error.

Routes are cached by the complete caller `BindIdentity`, provider and scope selector
(including owner and frozen epoch). Calls on
the same route serialize, including discovery and any retries; that wait is
inside the deadline. A refusal, transport/decode failure, timeout or cancellation
evicts the route, and the next call opens and discovers again. Failed known
handles are closed best-effort outside the hook's window; the connection handles
late responses to cancelled route opens.

`HookPlane` has no budget parameter. Core wraps the entire trait future with
`min(budget_ms, STEP_TRANSFORM_HOOK_CAP)`, including the cache wait, route-open
retry loop, discovery and at most one transient hook retry. The adapter also
bounds direct trait calls by the core cap, **30,000 ms**. The pinned commons
contract requires a positive budget and does not set a maximum; this is the
runner's own cap, not a contract maximum. Callers with an absolute deadline can
use `SubcHookPlane::hook_with_deadline`.

## What a call names

A provider that keeps something from one hook to the next needs to know which step a call belongs
to, and one that asks for the session's description needs to know which plan. So every hook call
carries:

- `plan_id`, the identity of the plan whose tools and system text the model has at that step. When a
  changed plan comes into force inside a run, the calls name it from that step on. A changed plan
  that still waits is never named. All calls of one step name the same plan.
- `step_id` in `post_assistant`, `pre_tool` and `post_tool`: `<run id>:step-<n>`, counted from 1
  (`broca_core::hooks::step_name`). It is unique in the session. `(step_id, tool_call_id)` names one
  tool call in all its hooks, also after a restart and when the result comes later: from a held
  call, for a chat that is frozen for a move, or from a call that was handed back.

`role.describe` says so with the group `hook_plan_id`.

## Which plan's hooks count

A person who takes back what a module may do with a chat expects it to stop seeing the chat now, not
when the prompt is built anew or when the run ends. So the hooks don't wait with the rest of a
refreshed plan (`role.describe` group `hooks_at_acceptance`):

- **A new message and a new run** take `step_transform_items` and `user_grants` from the newest plan
  the session accepted, under every policy, also while the rest of that plan waits
  (`broca_core::hooks::HookPlan::of`).
- **A run that is going on** keeps the hooks it started with, less what the newest accepted plan
  doesn't have: the same provider, hook and phase, with a filter that covers the tool, and only the
  operations and grants that both plans name. Broca looks before each single hook call
  (`HookPlane::accepted_plan`). A module that is taken away and allowed again is asked again; one
  that is new in the plan waits for the next run, but gets the messages sent from then on.
- **The applied plan** still says who compacts the chat, what a tool's catalog allows on its results,
  and which `plan_id` the calls name.

A run whose hooks come from another plan than its own names that plan in its start
(`run_choices.hooks_manifest`), so it has the same hooks after a restart. Only the difference is
written. An older broca doesn't know the member and takes the hooks of the plan in force. A late
result goes by the hooks of the chat's latest run in the same way.

## The person's messages

A person can allow a module to change their own messages, for example to take passwords out
(`user_grants` with `hook: "pre_user"`, `role.describe` group `pre_user_replace`). Broca refuses a
plan in which another module than the chat's compaction provider subscribes to `replace` on
`pre_user` without such a grant. Every hook may also subscribe with an empty `ops`: it is asked and
reads, and can change nothing.

**Nothing keeps the text from before.** What such a module takes out is exactly what must not stay
anywhere:

- The modules with a grant are asked first, about every message of the send, before anybody else is
  asked and before anything is written (`pre_user::transform_input`). What they leave is the message
  from then on. The other modules get that text. When one of them changes the message,
  `Hooks::original` keeps the text as the last module with a grant left it, never an earlier form.
- `SentWords::keep_only` then overwrites the send itself. So the record of a queued, ordered or
  steered message has the new text as its input, the same as the start of a run.
- An app often makes a title from the first words of a message, shortened or tidied up. So a send
  whose message was changed loses the title it came with, whatever the title says.
- Broca makes the text of a send with a template from the values in its slots. When a module changed
  that text, the stored order holds a digest of the values in their place
  (`admission::digest_slots`). Nothing reads the values after the text is made, except to compare a
  repeated send, and that compares the digest.
- When a module with a grant can't be used under `on_unavailable: "refuse"`, some messages may still
  hold what it would have taken out. The send is refused with `pre_user_unavailable` and nothing of
  it is stored. (When another module refuses, a run starts and ends with that error.)
- A send that is repeated under its `send_id` is recognised by the digest of the request as it came,
  never by the stored text.

**The change is visible.** `changed_by` on the message names the modules that changed it, in the
order in which they did. A module that only added text, or put the same text back, isn't in it, and
neither is the compaction provider. The record of the send carries the names in
`Hooks::changed_by`, one list for each user message, until the message is placed. Then they stand in
the message's own facts.

## Tool results

A `post_tool` hook sees a tool's answer before broca cuts it to the model's limits (51,200 bytes
or 2,000 lines). A hook that masks secrets wouldn't recognise a key that the cut had gone through.
`broca_core::UncutResult` is an answer on its way: no record, event or message takes one, and
`UncutResult::settle` is the only way to a `ToolResult`. It asks the hooks, then cuts what they
return, for every answer of a provider:

- a result and a refusal that came back on the call, and what a long call says when it is handed
  back: its provider ends the call early, so that the run can go on, and sends the result later;
- the late result of a held call, whose provider answers it when a person or another service has,
  also when the run takes it after a restart or before it pauses for a sign-in;
- a late result that is saved because the chat is frozen for a move. The hooks run before it is
  written, in the session's actor, and the thaw takes it without asking them again. One with a
  picture or another file isn't saved: it stays with its provider, and the hooks are asked after the
  thaw;
- the final result of a call that was handed back, before broca builds the notice that brings it
  into the chat. The notice has no place for the hooks' trace.

A result that broca wrote itself, such as `outcome_unknown` or "the tool never ran", isn't given to
a hook. Neither is a result without a text form (JSON).

A failed result's own `errorCode` is kept in the stored result's `provider_error_code` beside its
text, cut or not and through a hook's `replace`, when it is at most 128 bytes of printable ASCII
without spaces (a code outside that is dropped, never cut). It never enters model text. A result
withheld under `on_unavailable: refuse` keeps none of it: broca stores its own `post_tool_unavailable`
result with reason `post_tool_unavailable` and no `provider_error_code`.

What a hook gets, and what broca does with its answer:

- `blocks` are the result's text parts, in order. Pictures and files aren't listed and stay where
  they stand. A result of pictures alone has no blocks; the hook is asked, and can take no
  operation.
- `blocks` is at most 1,048,576 bytes as compact JSON (`HOOK_BLOCKS_MAX_BYTES`), before each hook
  of a chain. When it's more, broca first cuts the result's own text to that. What is left out here
  isn't kept, also when the hook changes nothing, and the counts of the final cut and its note
  include it. The call's `cut` says how many lines and bytes are missing at the end. When what
  hooks added is over the bound by itself, the next hook isn't asked and counts as unavailable.
- Text from `prepend` and `append` doesn't count toward the model's limits and is never cut away. It
  stands before or after what is left of its own part. Text from `replace` counts and can be cut.
  The cut's note is the last part.
- Broca keeps the operations and the hooks that were unavailable, never the text from before them:
  not in a record, a page, an event or a log. Records of older versions can still hold it
  (`hooks.original`). When a hook replaced or withheld a refusal's text, only the tool's name and the
  digests of its schema (`expected`, `current`) stay of the refusal's detail. Digests are made from the text after hooks and cut.

The tool's own provider may keep the full output, for example in a file it names. A hook doesn't
change that copy.

### Structured data

Many tools send data for programs (`structuredContent`) beside the text for the model. Broca gives
it to hooks and to nothing else: no record, page, event, log or model request ever holds any of it,
with or without hooks. A hook gets it because a module that looks for something, such as a key,
would otherwise judge half of the answer.

- A subscription with `reads_structured` gets the data as `structured`, as the hooks before it left
  it. Every other subscription gets neither the data nor a word about it.
- Text and data share the bound of 1,048,576 bytes. The text comes first. Data that doesn't fit
  beside it is left out whole, the call says `structured_omitted: true`, and no later hook gets it.
- `replace_structured` with a `value` changes the data for the next hook, and without one takes it
  away. It needs the operation and `reads_structured` in the plan and the same `user_grants` entry
  as `replace`. A value that isn't an object, or an answer to a call without data, makes the whole
  answer invalid, and the hook counts as unavailable.
- When a hook that doesn't read the data replaces text, the data goes: what was wrong with the text
  may stand in the data as well. A hook that is unavailable under `pass` leaves the data as it is.
- It is the same for the late result of a held call, for one that is saved while the chat is frozen,
  and for what a handed-back call says first and last.

Calls that a code program makes don't pass here: the program's own module runs them and asks the
hooks.

`role.describe` lists the group `hook_structured`. A plan may also have a `post_tool` hook without
any operation, which only reads. Whatever such a hook answers with, nothing of it is applied.

### The saved output

When the final cut leaves out text of a result, broca writes the whole text into a file and names
the file in the cut's note (llm-runner 11.3.1, group `saved_output`). A tool of the chat can then
read on, instead of making the call again.

- **When.** Only if the chat's plan offers a tool with the tag `output.read/v1` whose provider runs
  on this computer, and never for a chat with `retention_policy.keep: "none"`. When a hook didn't
  see the whole text, because of the bound above, there is no file either.
- **What.** The text as the last hook left it, never what a hook took out and never structured data.
- **Where.** `<data home>/cortexkit/tool-outputs/broca/<session folder>/<file>`. The names are
  digests of the harness and session of the reading tool's route, and of the call's key. For AFT the
  route can carry the chat's own harness; for most other tools it carries `runner`.
- **Before the result.** The file is written first, and the result is stored after it. If broca
  stops in between, the file is replaced when the call's answer comes again, or it goes with the
  chat, and after seven days at the latest. A file that can't be written, as on a full disk, is one
  line in the log, and the result goes on with the note that names no file.
- **How long.** Seven days, or less when all files together are over 200,000,000 bytes: then the
  oldest go first. Broca looks after each file it writes, at its start and about once an hour. A
  chat's files go when the chat is deleted or expires. A chat that moves to another computer leaves
  them behind, and they go after the seven days.
- **Readable.** Chats are encrypted by default and these files aren't, because another program has
  to read them. Only the person's own account can open them.

When broca restarts between a tool's answer and the hook's, nothing of the answer is on disk. The
provider of a held or handed-back call still has its entry in `late_results`, so the entry is pulled
again and the hook is asked again. An ordinary answer is lost: the call ends as `outcome_unknown`
and is never sent again by itself.

Broca doesn't pass on live output of a running call. If a host shows such output, it goes to the
person only and passes no hook.

When a person stops a run while the model is still answering (`run.cancel` with omitted `at` or
`at: "now"`, or `delivery: "interrupt"`), the unfinished reply isn't kept and makes no
`post_assistant` call. Its tool calls never start either, so it makes no `pre_tool` or `post_tool`
call and leaves no hook trace or `hooks.original` of them. If the reply's tool batch had already
started, broca keeps that reply with its calls and their results (llm-runner §6.2 `stopped_reply`):
results that running tools return still go through `post_tool` and the cut before they are stored,
while broca's own "tool not run" results for calls never dispatched pass no hook, as above.

## Declarations

`SubcHookPlane::declare(provider, bind, scope, &DeclareRequest, deadline)` sends
`transform.declare` on the same role route and discovery, with the caller's
shared `tokio::time::Instant` deadline. It returns the complete declaration
JSON and propagates `FetchError`, including refusal details and retryability.
The caller owns declaration retries; the hook's one-transient-retry policy
does not apply to declarations. Session retirement calls
`close_session_routes(&BindIdentity)`.

## Proofs

`tests/it/hook_routes.rs` uses real `ck-subc` and an in-process SDK provider.
Frozen vectors under `tests/fixtures/step-transform/` were copied byte-for-byte
from commons commit `498a5edfcc8563fef121d5c9727807c95d6bf24c`, step-transform-provider/v2. Wire assertions
compare JSON values against those independent fixtures: object member order is
not pinned, and commons structs and JSON maps serialize in different orders.
