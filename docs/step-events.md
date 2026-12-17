# Live model-step hints

Broca always publishes model-step hints when a bus connection is available; there
is no enable/disable setting. Without a bus connection, no hints are published.
`role.describe` always advertises the llm-runner `STEP_EVENTS` capability with
`per_attempt` granularity (a hint for each model attempt) and a `step_ref` history
key (the durable step reference links the hint to recorded history).

The subject is `ck.{account}.live.broca.step.finished.v1`. The account comes from
broca's daemon-attested ck-bus credential, never the caller. Hints share broca's
broker connection and credential renewal with run events, but use plain NATS
publication: no JetStream acknowledgement, outbox, replay or retry.

Both storage paths use the same content-free `StepFinished` builder. `runner` is
`broca`; `harness` and `session` come from the bind; `attempt_id` names that
storage's durable attempt. `harness_step_ref` would name the caller's own step;
the bind carries no such reference, so that optional field stays absent. Each storage keeps
its own log incarnation and sequence. The new-storage writer fills its existing
optional attempt-id field when recording a model attempt; automatic keep-warms
record an id and observed completion metadata in the existing warm record.

On session-store storage, `message_id` is the assistant message's `mid` served by
`session.read` and `session.entries`, copied from its stored entry facts, only
on the attempt whose reply placed that message. Failed attempts (including those
retried), cancelled or interrupted attempts, warm-ups (idle or in a tool wait),
and attempts that placed no message omit the member entirely, not as `null`.
The id is opaque, with 1–256 visible ASCII bytes; it is neither a provider message
id nor an attempt or harness step reference.
Attempts accepted after cutting trailing whitespace from tool arguments also
omit `message_id`: their events currently publish as `failed` before their
assistant message is placed.

The step-event observer is installed alongside, not instead of, transcript fanout. It buffers
only attempt metadata until the append's durability barrier. A completed model attempt receives
its own recorded usage, from the refusal record if the model refused and the step was retried,
or from the step end otherwise. Its context limit is the one frozen when the request was sent,
including any earlier recorded change to the window. Warm request sizes
are included only when measured by the sender. Unknown measurements stay absent.
New-storage model attempts do not record physical request size, so that optional
field is omitted rather than filled with canonical uncompressed bytes. An attempt
without a recorded send time cannot satisfy the event schema's required start
time and produces no hint; its durable record remains available to billing.

For live session-store model attempts, `view_version` names the compaction view applied to the
sent request, or is `0` when the request used no view. It describes the same request as
`tools_digest` and `system_digest`, including when the attempt was refused, failed, cancelled,
or cut by a graceful stop.

Publication is best-effort. Queues are bounded and never wait on a session writer.
Account discovery and publication have a two-second deadline on the independent
publisher task; a failure drops the hint and logs at most once per minute.
Neither an outage nor a slow consumer changes a run's result or durable billing.
Opening a session does not replay predecessor attempts to repair missed live
hints. Durable billing remains authoritative, including after a crash.
