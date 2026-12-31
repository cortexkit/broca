# A run that was admitted twice

Before a run starts, Model Runner asks routing for an account (`route.account_for`). It asks under an
admission id, which for a run's first ask is the run's id (`example-run`). A run that hasn't started
may have to ask a second time. That ask gets an admission id of its own: the run id, a colon and 16
hex digits, here `example-run:00000000000000a1`. In all three scenarios the run starts under this
second admission id, and its usage facts name it as `admission_id`. In the files below, the random
suffix of that id is always `00000000000000a1`; the recorder's source calls it `SECOND`.

On a key that is paid by use and has a spending limit, routing reserves money for the run at the
spending service. That hold carries the admission id as its `request_id`. The run's usage facts name
the admission id as `admission_id`, so that a hold can be matched with what the run really cost. A
fact of a run that was admitted only once has no such member, and its hold is matched with `run_id`.
A key on which no spending limit applies is allowed without a hold: routing's answer then names no
`budget_hold`.

For a request with `caller`, routing takes the same admission id with a changed `candidates` or
`view_digest` to be the same admission: a changed list of keys, or a new view of the vault's list, is
no conflict, and routing gives the first grant again, with its hold. Routing refuses the id with
`admission_conflict` only when one of the members it compares changed: `provider`, `model`,
`affinity_model`, `conversation_key`, `mode`, `expected_pin`, `requested_account`,
`preferred_existing_account`, `pool`, `parent_conversation_key`, `service_tier`, `warm_credential`,
`fork_of` or `head_turn`.

| Scenario | What happens |
| --- | --- |
| `asked-again` | The list of models changes while the run is being admitted on a paid key. The first admission is given back, and routing is asked under a new id. The run answers one step. Model Runner restarts in the second one, looks the hold up again, and finishes. |
| `moved` | The run is admitted twice on a paid key A (`apikey:example-paid-a`) where no spending limit applies, so it starts without a hold. The first key's limit is reached and routing moves the run to another paid key B (`apikey:example-paid-b`, `mode: "continue"`), where it places the first hold, under the admission id the run started with. Broca asks nothing more for the moved step; after a tool call, step 2 on B finds routing's hold by that admission id and extends it. |
| `conflict` | Routing admits the run, but its answer gets lost, so the send is refused for the moment (`routing_unavailable`) and the unanswered question is released twice. Model Runner restarts and forgets the fresh id it would have used for the retry. Its service tier changes: omitted in the first ask (the caller named no tier), `standard` in the second. Routing still knows the initial admission id with a different request and refuses it (`admission_conflict`). Model Runner releases it again and retries with a fresh id. |

Each scenario has three files of JSON lines:

| File | One line is |
| --- | --- |
| `<scenario>.routing.jsonl` | A request to routing and its reply, in the order they happened. |
| `<scenario>.spending.jsonl` | A request to the spending service and its reply. |
| `<scenario>.usage.jsonl` | One usage fact of the run, as the usage export stores it: its segments, then its model attempts. |

What to look for:

- Model Runner gives back an unused admission with `route.account_release`. Only the admission
  that started has `admission_started` and `run_finished` observations. In `asked-again` and
  `moved`, the first admission (`example-run`) is released because the model list changed before
  the run started. In `conflict`, the runner releases the unanswered question when it gives up
  and again after the original timeout, since a release may arrive before the account question.
  The conflict after restart causes one more idempotent release. The new ask doesn't wait for that
  release. The stand-in for routing waits so that the exchanges always appear in the same order.
- `budget.verdict` with a `hold_id` adds a step to the hold. Its `request_id` is
  `<run id>:step-<n>`, with the run id, as for any other run.
- `budget.verdict` without a `hold_id` (`est_cost_nanos: 0`) looks the run's hold up by `request_id`,
  or opens it, and reserves nothing itself. In `asked-again` it names the admission id after the
  restart and finds `example-hold-2`. In `moved` it asks under the admission id on key A before
  step 1 (allowed without a hold, because no limit applies on A), and again under the admission id
  on key B before step 2, where it finds `example-hold-1` — the hold routing placed at the move.
- In `moved`, routing places the first hold only at the move to key B, and still under the admission
  id that the run started with (`example-run:00000000000000a1`), not the run id. Broca checked step 1
  on key A, so it sends nothing further to the spending service for that step after the move; step
  2 on key B finds the hold and extends it. Every segment and model attempt on both keys names the
  admission id in `admission_id`.
- In `asked-again`, Model Runner gives back the hold of the first admission itself, because routing's
  answer had named it (`example-hold-1`). In `conflict` it never learned of that hold, so only
  `route.account_release` frees it.
- The `moved` and `conflict` files end with the last spending question of the run's work. How a run
  looks its hold up and gives it back when it ends is in `asked-again` (`asked-again` includes its
  `budget.release` lines; for the second admission id in `moved` or `conflict` the same release
  follows).

Routing declares `account_first_step` here, so every `route.account_for` says with
`request_input_tokens` how large the run's first model request is (an estimate, 2 in this small
chat). The stand-in answers without `first_step_nanos`, as routing does when the spending service
can't take a price with the placement, so Model Runner still asks about the first step itself. To a
routing that doesn't declare the capability the member isn't sent; version 2 of this set shows that.

The questions that routing itself asks the spending service aren't here, because Model Runner doesn't
see them. The stand-in for routing places each hold as routing would: under the admission id, and on
a key with a spending limit. On key A in `moved` no spending limit applies, so its admission replies
carry no `budget_hold` and the spending stand-in answers Model Runner's lookup on key A with `allow`
and no `hold_id`. On key B a limit applies. The spending stand-in keeps one hold for each `request_id`
and gives that hold to a question that names the `request_id` and no `hold_id`.

In `conflict` `service_tier` is the member that a repeated send changes. When a caller omits
`service_tier`, broca takes the level for a fresh run from the session's model selection on each fresh
try before a run has started. If a plan refresh or model-selection change alters that selection's
tier on the same model between a failed first ask and the retry of the same send, `provider` and
`model` stay as they were while `service_tier` changes (or appears where it was absent, as `standard`
here).

The requests are what Model Runner's real executor and run loop send, in one process with stand-ins
for routing, the spending service, the vault and the model. The requests to the spending service are
taken before the client sends them. A chat with an owner has `agent_id` or `project_id` there, too.
The names, keys and texts are synthetic. The recorder keeps everything as it was sent, except the
random part of the admission id, the ids of the attempts, the session and its entries, and every time
in milliseconds, which reads 1800000000000.

`SHA256SUMS` holds the SHA-256 of this README and of every `.jsonl` file in the folder.

To record the set again on Linux, run this from the repository root:

```sh
BROCA_UPDATE_GOLDEN=1 cargo nextest run --locked -p broca-module-serve --bin ck-broca \
  --features broca-module/test-clock,broca-module-serve/test-clock \
  -E 'test(second_admission_samples)'
```

Without `BROCA_UPDATE_GOLDEN` the same test fails when Model Runner writes anything else than these
files.
