# Persistent reasoning

How a caller asks for a run that works for up to a day, and what the Model Runner does with it.

A `session.send` may carry `reasoning_mode: "persistent"` (the llm-runner `reasoning_mode`
member). The Model Runner declares the capability group `persistent_reasoning` in
`role.describe`. The mode belongs to the one run the send starts: a later send without it runs
as usual, and a steer may name only the mode its run already has.

- **Where it runs.** Only where the Model Catalog states `capability.persistent_reasoning: true`
  for the served model (GPT-6.3 Astra), on an OpenAI API key or a ChatGPT sign-in.
- **On an API key** the request asks OpenAI for a 24-hour deadline and offers OpenAI's clock
  tool. OpenAI's timing items come back in the reply. They are stored as `provider_item` parts
  in reply order and sent back unchanged.
- **On a ChatGPT sign-in** the Model Runner runs the loop itself, as Codex does. It reads the
  persistent instructions and the task budget from ChatGPT's models endpoint, with the run's own
  sign-in, and reuses that sign-in's answer for 5 minutes (at most 64 answers are kept, the
  least recently used going first). It falls back to Codex's built-in instructions
  only when the endpoint serves none, and logs that. At the run's start it sends the
  instructions (only when they differ from what the session was sent last) and a fresh task
  deadline. It renews the deadline every 12 hours and adds time reminders. It serves the clock
  tools `clock.curr_time` and `clock.sleep` (up to 12 hours) itself; they show as ordinary tool
  calls from a namespace no plan names, and run in the order the model asked for them: a sleep
  starts when the call before it ends, so two sleeps in one reply each sleep their full length.
  Sleeps start once the reply's other calls have their results. While a tool's provider holds one of
  them, the run pauses for that result, stores it as soon as it comes and sleeps afterwards.
  A sleeping run stays active. A sleep survives a restart: when the runner shuts down
  mid-sleep, the run pauses for the restart without answering the sleep, and the resumed run
  waits only for the time that is left of the original deadline. The same holds when the runner is
  killed mid-sleep: the next start writes that pause. A call whose provider had not answered
  when the runner was killed still ends the run, since it may have run.
- **What ends a sleep early.** New input for the running run wakes it with Codex's "Sleep
  interrupted by new input." answer: a steer, an interrupting send, or an ordered send that can
  be delivered at a step boundary. A plain queued send waits for the run to end and doesn't wake
  it. Separately, a cancel (or an interrupt, which cancels the run) ends the sleep with the run.
- **How it ends.** When the deadline passes before the model finishes, the run ends `error`,
  class `permanent`, with `provider_code: "reasoning_deadline"`, and keeps the partial reply.

A send is refused, and nothing is recorded, when:

- it also names a reasoning effort: `model.variant`, or any of `model.effort`,
  `model.reasoning_effort`, `effort`, `reasoning_effort` or `reasoning` (other runners'
  spellings of an effort). The refusal is `invalid_params` with `detail.field:
  "reasoning_mode"`.
- the served model and its route can't run the mode: the catalog doesn't state the fact as
  `true`, the route is neither an OpenAI API key nor a ChatGPT sign-in, or the mode is one this
  build doesn't know. The refusal is `reasoning_mode_unsupported`, class `permanent`, with the
  mode in `detail.reasoning_mode`. On a ChatGPT sign-in the same refusal follows when the models
  endpoint lists no task budget for the model, or doesn't list the model. A budget in cost units
  (`persistent_cost_budget`), which the endpoint can list for newer clients, isn't enough: a
  resumed run would have to go on from the balance it had, and the Model Runner doesn't store
  that yet.
- the model takes the mode but the send asks for no tools: it carries `tools: []`, or, on a
  session without a plan, it leaves its tools out after a run that was sent `tools: []`. The
  mode needs its clock tools. The refusal is `invalid_params` with
  `detail.field: "reasoning_mode"`. A plan that offers no tools is admitted; the clock tools are
  added as usual.
- ChatGPT's models endpoint can't be read just now and no answer from the last day is kept for
  the sign-in: `transient`, with `retry_after_secs` when the endpoint asked callers to wait.
- the ChatGPT sign-in isn't usable: it needs signing in again, routing hasn't admitted the send
  yet, or the models endpoint rejected it (401 or 403). The answer kept for a rejected sign-in
  is dropped, so it never stands in. The refusal is `transient`.

A queued persistent send is checked again when its run starts, and refused the same way, ending
with that refusal, if the model no longer takes the mode or the sign-in isn't usable. It never
holds the queue: the sends behind it go on, and its sender sends again once the sign-in works.

**Rollback.** Persistent runs are stored under the `record-fields/v8` floor, which this build
raises in the state root before it writes a persistent run's start. Release placement then
refuses builds that can't read them; 0.4.224 can. One case degrades on 0.4.224: a persistent send
still queued behind another run when the machine rolls back starts as an ordinary run, because
0.4.224 doesn't know `reasoning_mode`.
