# Run references samples

Recorded by `run_references::run_reference_samples` through `session.send` and
`session.read` in the serve test harness. The provider replies and chat names are synthetic.
The runs freeze a synthetic OpenAI API-key selection; the shipped billing table
classifies it as metered API usage. Each prefix has the exact JSON Canonicalization
Scheme (JCS) bodies from the lifecycle outbox, the stored
`model_attempt` fact bodies (one per line, in export order), and the complete read
reply with `include_display_facts: true`. Mids can be compared directly to the
`mid` of each matching entry in `result.messages`.

| Prefix | Case |
| --- | --- |
| `head-tool` | One tool call and two served steps; each fact names its own reply. |
| `retry` | An HTTP 503 then a successful retry of the same step; only the second fact has a reply. |
| `summary-first` | The summary begins with a system entry and then its start entry. |
| `summary-next` | Another run on that chat; its start event does not repeat the prior system entry. |
| `no-reply` | A terminal provider error before any reply. |
| `idle-steer` | A send with `delivery: "steer"` to an idle chat starts a run; an active steer only joins an existing run. |
| `long-session` | The session name is too long for the start body, so only the body omits it. |

Re-record from the repository root with:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 BROCA_RECORD_RUN_REFERENCES=1 cargo nextest run --locked -p broca-module-serve --features test-clock -E 'test(=run_references::run_reference_samples)'
```

Run `shasum -a 256 -c SHA256SUMS` from this directory. New recordings have new
run ids, timestamps, and stored message ids; compare references within a recording.
