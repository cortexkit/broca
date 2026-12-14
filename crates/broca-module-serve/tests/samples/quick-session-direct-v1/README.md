# Quick session, direct Chat Views access (v1)

These are requests and replies from a real `ck-broca` under a private `ck-subc`
daemon, with a loopback model serving scripted answers. The session, scope,
project, prompt text, and picture are synthetic. Prefrontal (`reserved:prefrontal`)
opens the chat under a `head` scope with a `project_id` and absolute `workdir`, but
with no `agent_id` or agent driving it. The first send's plan selects the model
and names `occipital` as a reader and as a sender with `idle_start` and `interrupt`.
The plan takes bare module ids; the daemon attests the reserved identity. There
is no plan refresh, and Chat Views sends omit a model. Chat Views
(`reserved:occipital`) opens an unscoped management route with only the harness
`broca` and session name in the bind identity.

| Files (each stem has `.request.json` and the indicated reply) | Meaning |
| --- | --- |
| `role.describe` (`.reply.json`) | The runner's actual role declaration (without the conformance-only tool-routes switch). |
| `session.head` (`.reply.json`) | The head after Prefrontal's first turn, with the three delivery modes all named senders receive plus the plan's `idle_start` and `interrupt` grants. |
| `session.read` (`.reply.json`) | Newest page, with display facts, rich UI, and both media-reference options requested. |
| `session.history` (`.reply.json`) | One entry starting at the assistant mid taken from that page. |
| `session.subscribe.live` (`.frames.jsonl`) | Live attach and the follow-up turn through `run_finished`. Each line is a stream-data body. |
| `session.subscribe.reconnect` (`.frames.jsonl`) | Reattach from the live turn's `run_started` cursor after the turn ends, through the replayed terminal. The cursor's own event is not replayed. |
| `session.send.follow-up` (`.reply.json`), `session.send_status` (`.reply.json`) | Chat Views starts turn two with its own send id and reads that send's status while the model is held. |
| `run.cancel` (`.reply.json`), `run.status.cancelled` (`.reply.json`) | Immediate Stop on a held, Prefrontal-started turn, followed by its terminal status. |
| `session.upload_begin`, `session.upload_append.first`, `session.upload_status`, `session.upload_append.last`, `session.upload_commit` (all `.reply.json`) | Image upload in two chunks, with one status read while the upload is still open. |
| `session.send.picture`, `session.read.picture`, `session.media_read` (all `.reply.json`) | Send the committed upload, find its `media_ref` in the newest page, and read the picture by the returned digest. |
| `session.send.not-granted` (`.reply.json`) | `scope_owner_mismatch` when Chat Views sends to a different quick session whose plan doesn't list it. |
| `session.read.never-created`, `session.head.never-created` (both `.reply.json`) | A never-created name is **not refused** by Model Runner: it returns an empty page and head with `incarnation: "unwritten"`. |
| `session.read.deleted` (`.reply.json`) | `unknown_session` for a synthetic session the owner created and released, after the release deleted it. |
| `route.open.ambiguous` (`.reply.json`) | `session_address_ambiguous` for one harness and session name seeded under two project roots. This is a route-open refusal: there is no route on which to send a read. |
| `README.md`, `SHA256SUMS` | This index and regeneration guide, and SHA-256 for every file here except `SHA256SUMS` itself. |

Request, terminal reply and stream-data bodies are not reformatted. The
ambiguous route-open request redacts the temporary daemon launch nonce; its
reply is unchanged. Generated identifiers, timestamps and checksums change
when re-recorded. The recorder validates the set in memory before writing it.

Regenerate from the repository root with the staged real daemon and caller
stand-in:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 \
  BROCA_RECORD_QUICK_SESSION_DIRECT=1 BROCA_REQUIRE_SUBC=1 \
  SUBC_CORE_BIN="$PWD/.test-rigs/ck-subc" \
  FAKE_AFT_STUB_BIN="$PWD/.test-rigs/fake-aft-stub" \
  cargo nextest run --locked -p broca-module-serve --test llm_runner_conformance \
  -E 'test(=quick_session_direct::record_quick_session_direct_samples)'
```

Check the committed capture without starting the daemon:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 \
  cargo nextest run --locked -p broca-module-serve --test llm_runner_conformance \
  -E 'test(=quick_session_direct::quick_session_direct_samples_decode_and_match_grants_refusals_and_picture)'
```
