# Stop everything a chat is running

`session.stop_all` ends the running turn and then asks every tool module of the chat to stop its
background work (llm-runner `stop_all`). A file is named
`<scenario>.<step>.session.stop_all.<request|reply>.json`, and the steps are numbered in the order they
happened.

| Scenario | What happens |
| --- | --- |
| `turn` | A turn runs. Of the four tool modules of its plan, `aft` answers with two pieces of work it stopped, one it could not stop, and two more that it doesn't list (`more`). `calendar` can't be reached, `mail` doesn't answer in time, and `old-notes` doesn't offer to stop anything. The same request again gets the same answer, and nothing is stopped twice. |
| `idle` | Nothing runs. The modules are asked all the same, since background work outlives its turn, and each says that it stopped nothing. |
| `refused` | A `run_id` of another chat and an unknown member are `invalid_params` with the member's name. A caller that may not stop the turn is `scope_owner_mismatch`. A turn that doesn't end within 15 seconds is `stop_all_turn_not_ended` with the class `transient`: no module was asked and no answer is stored, so the same request may be sent again. It is sent again after the next turn began, and is `stop_all_superseded` with the class `permanent`: it was about the turn before, and that later one goes on. Stopping it takes a request with a new `request_id`. A request of which Model Runner couldn't record the turn it is about gets the same code with another sentence, since nothing is known about a later turn then. |

`providers` has one entry for each module, in the order of the plan. An entry for a module on another
computer also has `peer`, the name that the plan's tool routes give that computer; there is none here. `items` and `more` are there only
with the outcome `answered` and come from the module unchanged: a reader must expect kinds, outcomes
and members that it doesn't know. `runner.items` has the same shape and lists what Model Runner itself
stopped: side questions (`session.fork_ask`) that were being answered. There were none here.

The turn ends as with `run.cancel`, so a subscriber sees `run_finished` with the reason `cancelled`.

The replies come from Model Runner's real serve connection, in one process with a scripted model
and scripted tool modules. The names, ids and labels are synthetic.

To record the set again on Linux, run this from the repository root:

```sh
BROCA_UPDATE_GOLDEN=1 cargo nextest run --locked -p broca-module-serve \
  --features test-clock -E 'binary(=stop_all) & test(=samples::stop_all_samples)'
```

Without `BROCA_UPDATE_GOLDEN` the same test fails when Model Runner answers anything else.
