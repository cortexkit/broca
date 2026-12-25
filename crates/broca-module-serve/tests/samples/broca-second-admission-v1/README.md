# A run that was admitted twice

Before a run starts, Model Runner asks routing for an account (`route.account_for`). It asks under an
admission id, which is the run's id. A run that hasn't started may have to ask a second time. That
ask gets an admission id of its own: the run id, a colon and 16 hex digits, here
`example-run:00000000000000a1`. This set shows what the routing service and the spending service
hear about such a run, and the usage facts it leaves behind.

On a key that is paid by use, routing reserves money for the run at the spending service. That hold
carries the admission id as its `request_id`. The run's usage facts name the same id as
`admission_id`, so that a hold can be matched with what the run really cost. A fact of a run that was
admitted only once has no such member, and its hold is matched with `run_id`.

| Scenario | What happens |
| --- | --- |
| `asked-again` | The list of models changes while the run is being admitted on a paid key. The first admission is given back, and routing is asked under a new id. The run answers one step. Model Runner restarts in the second one, looks the hold up again, and finishes. |
| `moved` | A run that was admitted twice starts on a key that a plan covers, so it has no hold. The plan's limit is reached, and routing moves the run to a paid key (`mode: "continue"`). |
| `conflict` | Routing admits the run, but its answer gets lost. The same message comes again after the vault's list of keys changed. Routing knows the admission id with another request and refuses it (`admission_conflict`). The first admission is given back, and the same request goes out once more under a new id. |

Each scenario has three files of JSON lines:

| File | One line is |
| --- | --- |
| `<scenario>.routing.jsonl` | A request to routing and its reply, in the order they happened. |
| `<scenario>.spending.jsonl` | A request to the spending service and its reply. |
| `<scenario>.usage.jsonl` | One usage fact of the run, as the usage export stores it: its segments, then its model attempts. |

What to look for:

- An admission that no run used ends with a `run_finished` that names no account and no
  `terminal_reason`: nothing was sent under it. In `conflict`, the run never reported
  `admission_started` for it either. The new ask doesn't wait for that report. The stand-in for
  routing makes it wait, so that the lines always have the same order.
- `budget.verdict` with a `hold_id` adds a step to the hold. Its `request_id` is
  `<run id>:step-<n>`, with the run id, as for any other run.
- `budget.verdict` without a `hold_id` opens the run's hold or finds it again, and reserves nothing
  itself. It names the admission id: after the restart in `asked-again`, and in `moved` as the first
  question on the paid key.
- In `asked-again`, Model Runner gives back the hold of the first admission itself, because routing's
  answer had named it. In `conflict` it never learned of that hold, so only `run_finished` frees it.
- In `moved`, the hold is placed only at the move, and still under the id that the run was admitted
  under. The attempts on both keys name it.
- The `moved` and `conflict` files end with the last question to the spending service. How a run
  gives back its own hold at the end is in `asked-again`.

The questions that routing itself asks the spending service aren't here, because Model Runner doesn't
see them. The stand-in for routing places each hold as routing would: under the admission id, and
only on a key that is paid by use.

The requests are what Model Runner's real executor and run loop send, in one process with stand-ins
for routing, the spending service, the vault and the model. The requests to the spending service are
taken before the client sends them. A chat with an owner has `agent_id` or `project_id` there, too.
The names, keys and texts are synthetic. The recorder keeps everything as it was sent, except the
random part of the admission id, the ids of the attempts, the session and its entries, and every time
in milliseconds, which reads 1800000000000.

To record the set again on Linux, run this from the repository root:

```sh
BROCA_UPDATE_GOLDEN=1 cargo nextest run --locked -p broca-module-serve --bin ck-broca \
  --features broca-module/test-clock,broca-module-serve/test-clock \
  -E 'test(second_admission_samples)'
```

Without `BROCA_UPDATE_GOLDEN` the same test fails when Model Runner writes anything else than these
files.
