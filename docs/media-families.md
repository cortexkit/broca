# Media family facts

This is the table later media work cites for provider facts. For each wire family
(`WireFamilyId`, `crates/broca-provider/src/spec.rs`) and each `openai_chat` provider
profile, it records how a provider's request format carries images, PDFs, audio and
video, with which limits, and how broca estimates their token cost. It also records the
fixed per-kind store maximum and Fusiform's input-modality fact.

Facts were read from the cited primary sources on 2026-10-22. A value marked
**broca choice** is not a provider fact: it is the value broca uses where the provider
documents nothing, or documents something broca cannot evaluate (for example a
per-page or per-second rate, when broca does not parse page counts or durations).

Rules every entry follows:

- Transport is inline base64 only. Provider file-upload APIs, `file_id`, `fileData`
  and fetched URLs are out of scope, so their limits are not listed.
- "Encoded bytes" means the size after base64, which is what counts against a request
  cap. Base64 makes a payload about 4/3 of its raw size.
- A cell reading **not documented** means the cited sources say nothing. A profile
  treats an undocumented carrier as unavailable (marker for tool media, `carrier`
  refusal for a person's media) until a live check against the real provider (a few
  requests, run on a maintainer's machine, never from a test sandbox) says otherwise.
- "Tool result" means the provider's native tool-result slot. Where that slot cannot
  hold a kind, the profile uses the follow-up user message (only after a live check
  shows the provider accepts it and prompt caching stays stable) or a marker.

### Running the live checks

Only an operator runs live checks, on the Mac outside a worker sandbox.
The bounded probe uses the explicit prepared-media renderer, the family's real
endpoint and normalizer, and broca's HTTP client with redirects and automatic
retries disabled. It never prints a credential, handle, request headers, response
body or provider error message. Unknown provider codes are `other_redacted`.
An optional `--error-detail <file>` appends only error type, code and message to
a local owner-only file (Unix mode 0600), with each encoded JSON line capped at
1 KiB including its newline. Existing non-private files and links are refused.
No headers enter that file, known token/account values are redacted, and its contents
are never copied to stdout or stderr. Without the flag, no error-detail file is
opened. The flag has no effect during a dry-run.

```sh
# Default dry-run: 6 serving families, at most 18 planned requests; sends nothing.
cargo run --locked -p broca-provider --features live --example media-live-check -- --dry-run
# The checked-in plan is crates/broca-provider/examples/media-live/plan.json.
# Preview any operator edits before explicitly requesting live traffic.
cargo run --locked -p broca-provider --features live --example media-live-check -- --dry-run --plan <plan.json>
BROCA_LIVE_TESTS=1 cargo run --locked -p broca-provider --features live --example media-live-check -- --live --plan crates/broca-provider/examples/media-live/plan.json --subc "$HOME/.local/share/cortexkit/run/subc-connection.json"
```

The checked-in plan uses operator-confirmed serving models and vault credential
names, not an automatically refreshed catalog snapshot: Anthropic Haiku 5.5,
OpenAI GPT-6 Luna on Chat, Responses and ChatGPT, Gemini 3.8 Flash, and its
Antigravity route. Recheck these selections when serving routes change. An
operator override may set the wire model, named dev-tools credential, provider
`quirk` (for a compatible endpoint), and any `base_url` or `aws_region`.
An optional non-secret `frozen` object supplies a serving `FrozenRenderConfig`
including provider-specific identity and quirks instead of family defaults. No
token or capability handle belongs in the plan. Credentials are read by name only
through the dev-tools handle map and subc, and only after `--live` and
`BROCA_LIVE_TESTS=1`. `--subc` and `--timeout-secs` are optional.

For Anthropic, a missing frozen cache policy is filled by
`broca_module_serve::cache_routing::default_cache_policy` for the `anthropic`
provider, with no caller override or declared tail. This is the same default
used by production's `resolve_cache_policy`: five-minute markers with the `ttl`
field omitted, as in production. An explicitly supplied frozen policy is kept.
The provider renderer chooses every breakpoint; the probe does not place any.

The Anthropic route selects the long-standing `oauth:anthropic` subscription
credential; ChatGPT selects `chatgpt:openai`. The temporary live-check handles
have been revoked. API-key Anthropic routes remain supported for funded keys.
OAuth uses the provider's identity-lead, persona, header and beta derivation,
never a separate handwritten header list. Its devtools metadata accessor preserves
the optional `credential.get` reply's `account_id` beside the token. The probe
passes that value to production's `claude_code_identity::fresh_persona`; the
factory maps UUID account IDs to `account_uuid` and uses the selected credential
ID when the vault has no account ID. There is no separate required vault
`account_uuid` field, so OAuth no longer skips for absent account metadata.

The reply contract and mapping are owned here: `GetOutcome::Success` and
`decode_get_reply` in `crates/broca-subc/src/vault.rs:411-431,476-503` retain
`account_id`; `fresh_persona` in
`crates/broca-module-serve/src/claude_code_identity.rs:209-241` applies the
production identity/fallback rules. These local definitions describe the vault
reply contract this client consumes. Live setup uses the normal persisted
install identity and probe session identity. Dry-run calls the same factory with
an explicit synthetic install seed and no account ID; it reads no credential or
install file.

Bedrock is absent from the serving plan because the operator has no Bedrock
credential; the summary records it as not live-checked with reason
`no_credential`. Code Assist's account-project discovery is not part of this
standalone probe. It still renders all three dry-run requests, but a live run
without an explicit resolved `project_id` reports `skipped: project_id_required`
before reading any credential or sending anything. The offline preview uses an
empty project field only in its temporary render config; no account project ID
is hard-coded or inferred, and the unresolved live config is unchanged.

One route consumes all three request slots for its family; duplicate families
are refused before credential access. Request 1 checks person PNG/PDF input where
the profile carries it. Request 2 checks a tool PNG/PDF with different readable
values, using the candidate follow-up user carrier where necessary. Request 3
extends the same history to measure cache stability. In the checked-in plan, ChatGPT checks
only a person image, a distinct tool image, and the cache follow-up. It uses GPT-6 Luna, which
rejected audio. To check GPT-6.3 Astra instead, use the audio probe below.
Fixtures are synthetic and checked in beside the example; no session data is read.

Dry-run JSON lines list family, wire model, profile, carrier, media kind, MIME,
decoded byte size, digest, and complete rendered request size/digest.
`cache_control_paths` lists the JSONPath of each `cache_control` field in the
actual rendered body, including tool-result wrappers; it never prints the
marker-bearing object or content. Live lines
report HTTP status, allowlisted provider code, usage including cached tokens, and
fixed-string media-check booleans, never the answer. `cache_stable` requires a
positive reported cache hit on request 2 and no decrease on request 3; missing
usage, zero hits or interrupted runs are inconclusive, not passes. Media checks
must also pass independently. A provider rejection spends a slot and is never
retried. The probe only changes candidate profiles in memory, never the production
registry or a running admission's frozen config.

Prefix stability compares prior rendered message content. For Anthropic it
ignores only block-level `cache_control` annotations, which the production
planner may move as the tail grows; tool input and media bytes still must match.
This comparison never changes the sent bodies or the reported breakpoint paths.

Paste results beside the matching profile below in this format (one row per
request; use `not serving` for a family not exercised):

| operator-run UTC / revision | wire model / endpoint profile | request / carrier / MIME | HTTP / provider code | media checks | input / cached / cache-write / output tokens | cache stable | decision |
|---|---|---|---|---|---|---|---|
| pending | pending | pending | pending | pending | pending | unmeasured | keep gate unset |

Record refusals as well as passes. A pass for one compatible provider or Gemini
generation does not enable another profile. Code Assist's current all-kind
flag must not be enabled from PNG/PDF-only evidence:
audio/video remain unverified by those checks. Untested profiles retain markers.

The results below combine the operator's local evidence file
`.cortexkit/internal-docs/investigations/media-live-check-2026-10-29.md` with
subsequent operator-reported reruns. Evidence stays outside version control;
recording these outcomes does not make any worker-run provider request.

## Kinds, MIME types and catalog modalities

broca stores four kinds. The MIME type is detected from the bytes at capture.

| kind | MIME types broca captures | catalog modality that gates it |
|---|---|---|
| `image` | `image/png`, `image/jpeg`, `image/gif`, `image/webp` | `image` |
| `document` | `application/pdf` | `pdf` |
| `audio` | per family below; the union is `audio/wav`, `audio/mpeg` (MP3), `audio/aac`, `audio/ogg`, `audio/flac`, `audio/aiff`, `audio/mp4` (M4A) | `audio` |
| `video` | per family below; the union is `video/mp4`, `video/mpeg`, `video/quicktime` (MOV), `video/webm`, `video/x-flv`, `video/x-ms-wmv`, `video/3gpp`, `video/x-matroska` | `video` |

A family accepts a MIME type only if its entry below lists it. Any other type is a
`mime` refusal for a person's send and a `mime` marker for tool media. Some providers
spell a type differently from its registered name (Gemini's `audio/mp3` and
`video/mov`, Kimi's `video/mov`); the entry lists the provider's spelling, and the
renderer writes that spelling for the type broca detected.

## Fixed per-kind store maximum

These maximums are the same for every profile, model and family. A payload above its
kind's maximum is not stored (reason `too_large`). A payload at or below it is stored
even when the frozen profile cannot show it, so it can render after a later model
switch. The profile's own per-item limit (below) is checked separately: at send time
for a person's media, at render time for stored tool media.

| kind | store maximum (decoded bytes) |
|---|---|
| `image` | 33,554,432 (32 MiB) |
| `document` | 52,428,800 (50 MiB) |
| `audio` | 52,428,800 (50 MiB) |
| `video` | 67,108,864 (64 MiB) |

**broca choice.** The llm-runner role contract (`cortexkit-role-llm-runner` 0.5.1)
sets no upload or per-kind size, so these values are broca's. Each one covers the
per-item limits the profiles below document for that kind, up to what a profile's
request cap can carry once base64-encoded:

- image: 32 MiB is DeepSeek's per-image limit, the largest except Meta's 50 MB; a
  32 MiB image is about 43 MiB encoded, which still fits Meta's 50 MB request cap,
  while a 50 MB image would not.
- document and audio: 50 MiB covers OpenAI's and Gemini's 50 MB PDF limits and
  Meta's 50 MB inline file limit.
- video: 64 MiB is about 85 MiB encoded, which fits the largest request cap below
  (Kimi's 100 MB); no profile could send a much larger inline video.

## Fusiform input-modality fact

broca admits sends from Fusiform's catalog facts on the live serving path.

- **Fact key:** `capability.input_modalities`, requested through `catalog.get` with
  the `fact_prefixes` argument (an array of prefix strings).
- **Value:** a JSON array of strings, or `null` when the upstream published no
  modalities. An empty array is a distinct statement from `null`.
- **Vocabulary:** `text`, `image`, `audio`, `video`, `pdf`. Fusiform keeps any other
  string verbatim as an unknown modality instead of rejecting it; broca ignores
  unrecognized entries.
- **broca reading:** `image` gates kind `image`, `pdf` gates `document`, `audio` gates
  `audio`, `video` gates `video`. An absent, `null` or malformed value reads as unknown
  for every modality; it never excludes the row.

Sources (Fusiform repository at commit `75d934eb3caffe4e9ed3fbaf7c19665130776e20`):
`crates/fusiform-module/src/lib.rs:219-244` (the `catalog.get` tool schema and its
`fact_prefixes` argument), `docs/wire-contract.md:117-128` and
`crates/fusiform-protocol/src/lib.rs:1069-1077` (the fact and its value),
`crates/fusiform-core/src/lib.rs:127-153` (recognized spellings),
`crates/fusiform-store/src/ingest.rs:425-427, 524-550` (null versus empty list, unknown
strings kept).

The models.dev snapshot path reads `modalities.input` with the same vocabulary
(https://github.com/anomalyco/models.dev, the `[modalities] input` list in each
`providers/<provider>/models/<model>.toml`).
The two sources are never merged.

## Fixed token estimates where a provider documents no usable rule

**broca choice.** Used per item when a family's entry says "fixed estimate", either
because the provider documents no rule or because its rule needs data broca does not
extract (page count, duration, frame rate).

| kind | fixed estimate (tokens per item) |
|---|---|
| `image` | 4,800 |
| `document` | 30,000 |
| `audio` | 16,000 |
| `video` | 64,000 |

The image value sits just above the largest fixed per-image cost documented below
(Anthropic's high-resolution tier cap, 4,784; Gemini 3's default is 1,120 and
DeepSeek's cap 1,024). OpenAI's patch rule can exceed it, but OpenAI families use their
own rule. The others are round budgets: about ten dense PDF pages, about eight minutes
of audio at Gemini's 32 tokens per second, and about four minutes of video at Gemini's
263 tokens per second.

## Profile selection

A profile is chosen from the frozen `WireFamilyId`, a frozen provider quirk, and a
per-family wire-model-pattern table for documented generation splits. Gemini 3
versus earlier Gemini controls tool-result carriers. OpenAI Responses and ChatGPT
enable person audio only on catalog rows that explicitly list `audio` in their input
modalities.

Providers on `openai_chat` share one grammar, so the family entry below gives the
grammar, and each provider profile is told apart by a frozen media quirk keyed by the
provider. Today's frozen quirks cannot do this alone: DeepSeek and Kimi carry identical
`reasoning_echo` fields, and the Llama API carries no `openai_chat` quirk at all
(`crates/broca-provider/src/policy.rs:44-79`, `crates/broca-catalog/src/lib.rs:519-593`).

| profile | media quirk value | catalog provider ids (`crates/broca-catalog/data/overlay.json`) |
|---|---|---|
| OpenRouter | `openrouter` | `openrouter` |
| xAI | `xai` | `xai`, only for models the overlay overrides to `openai_chat` (its provider default is `openai_responses`) |
| DeepSeek | `deepseek` | `deepseek` |
| Kimi | `kimi` | `moonshotai`, `moonshotai-cn`, `kimi-code-plan-global`, `kimi-code-plan-cn` |
| Meta | `meta` | `llama` (Llama API, `https://api.llama.com/compat/v1/`) |

A provider on any family with no profile entry gets the conservative profile: a
person's media is refused (`carrier`) and tool media renders as markers.

One gateway has a narrower entry. OpenCode Go (`opencode-go`) on `openai_responses`
takes the OpenAI Responses profile for images only: a person's image and a tool's image
are sent natively, and every other kind renders as a marker. It was live-checked on
29 Nov 2026 on `muse-spark-1.3-contributor`. Both images were read and the prompt
cache held, while a request carrying a PDF failed. OpenCode Go's other families keep
the conservative profile (`GATEWAY_CHECKED_ROUTES` in
`crates/broca-provider/src/media_profile.rs`).

At admission broca freezes the serving model's limits. A catalog refresh does not
change a running or resumed episode. Invalid facts are ignored rather than excluding
the model. The tables below describe broca's local policy and fallbacks:

| Limit | Ordinary sessions | Sessions with `compaction-media-limits/v1` |
|---|---|---|
| Whole request bytes | `limit.request_bytes` for the serving wire family, otherwise the profile cap. OpenAI Chat and Responses use the smaller of that and the catalog's `limit.document_bytes_per_request` when the budget is stated, otherwise at most the 50 MB profile cap as a proxy for the separate combined-file budget. | The catalog's `limit.request_bytes` when stated, otherwise the profile cap. |
| Request-wide count | `limit.images_per_request` when stated, otherwise the profile's image count; counts images only. Other per-kind totals are local policy. | Catalog count and `limit.images_per_request.counted_kinds` where stated. A catalog count without kinds counts both images and documents. Other per-kind totals stay local. |
| Image sides | A catalog `limit.image_long_edge_px` replaces the table dimensions along with its conditional `limit.image_long_edge_px.above_images.<n>` facts. Without a base, table dimensions still apply. | Base bound as in ordinary sessions. The request-wide compaction check also uses a catalog conditional even without a base; it counts image and document blocks, and the tightest applicable bound wins. |
| Per-item bytes, formats, and carriers | broca's profile, wire adapter, and store rules. A format alone does not establish an inline carrier. broca does not measure document pages. | Same local checks. |

Ordinary fitting measures the complete rendered body. Its aging budget comes from the
local profile, not from a larger catalog cap: increasing that budget would change which
earlier images are still shown even in requests that fit the smaller cap. If the catalog
cap is smaller, broca clamps the byte aging thresholds to stay within it. Sessions with
negotiated media limits (`compaction-media-limits/v1`) don't use this aging.

For sessions with negotiated media limits, the runner recognizes only captured aggregate-media refusals: Anthropic Messages
reports too many images and documents in a 400 or `request_too_large` in a 413;
OpenAI Chat reports `max_images_per_request` in a 400; OpenAI Responses reports
that code in the stream after HTTP 200. The fixtures live in
`crates/broca-provider/tests/fixtures/media-refusals/`. Bedrock Converse, Gemini,
Google Code Assist and ChatGPT/Codex remain unclassified. Gemini's observed 500
`INTERNAL` after a large image count is not evidence the request broke a media
limit. Neither a generic HTTP 400 or 413, a context-length refusal, nor an
unsupported media type is sufficient.

---

## `anthropic_messages` (Anthropic Messages API)

**Live check, 2026-10-28/29:** `claude-haiku-5-5` with the platform API key was not
verified: HTTP 400, "Your credit balance is too low to access the Anthropic API."
The subsequent `oauth:anthropic` subscription check passed all three requests:
person image/PDF, tool image/PDF and the follow-up. Cache writes and reads were
zero on every request (`cache_stable: false`): that probe had no explicit
`cache_control` policy. Media acceptance is verified; cache placement with the
production policy still needs the operator's rerun.

Sources: https://platform.claude.com/docs/en/build-with-claude/vision ·
https://platform.claude.com/docs/en/build-with-claude/pdf-support ·
https://platform.claude.com/docs/en/agents-and-tools/tool-use/handle-tool-calls ·
https://platform.claude.com/docs/en/api/overview (request size limits)

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `{"type":"image","source":{"type":"base64","media_type":M,"data":B64}}` | `{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":B64}}` | not supported | not supported |
| MIME types | png, jpeg, gif, webp (animated: first frame only) | `application/pdf` (no passwords or encryption) | — | — |
| tool result | native: the same `image` block inside `tool_result.content` | native: the same `document` block inside `tool_result.content` | marker | marker |
| per-item limit | 10 MB base64-encoded; 8000×8000 px | covered by the request cap | — | — |
| count limit per request | 600 images (100 for models with a 200k-token context window) | 600 PDF pages (100 when the request's context window is under 1M tokens); pages, not documents | — | — |

- **Count-dependent dimension limit:** the catalog states 3000 px above 20 image
  and document blocks. Without a catalog base bound, the legacy table still uses
  2000 px above 20 image blocks. Earlier turns and nested `tool_result` blocks count.
- **Request cap:** the catalog states 128 MB for Claude's own Messages API.
  broca retains its 32 MB fallback for routes without the fact and keeps the separate
  aging budget derived from that fallback.
- **Tool results for computer-use and browser-use toolset members** accept only
  `text` and `image` blocks, and the API rejects an oversized `tool_result` image there
  instead of downscaling it. broca's tool results are ordinary client tools, so this
  does not apply unless broca sends those toolsets.
- **Token estimate:**
  - image: `min(⌈w/28⌉ × ⌈h/28⌉, 4,784)`. Anthropic bills `⌈w/28⌉ × ⌈h/28⌉` visual
    tokens after downscaling to the model's tier (high-resolution tier, Claude 4.7 and
    later: at most 2,576 px long edge and 4,784 tokens; standard tier: 1,568 px and
    1,568 tokens). The cap at 4,784 makes the estimate an upper bound for both tiers.
    The older documented approximation `w × h / 750` gives almost the same value
    (28² = 784) and is superseded by the patch rule.
  - document: fixed estimate (30,000). Anthropic documents 1,500–3,000 text tokens per
    page plus the page's image cost, which needs a page count broca does not extract.

## `bedrock_converse` (AWS Bedrock Converse)

**Live check:** pending operator-run results; native image/PDF carriers are documented,
not yet verified by this probe. The current serving plan omits Bedrock because
there is no vault credential (`no_credential`); it is not live-checked.

Sources: https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_Message.html ·
https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_ContentBlock.html ·
https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_ImageBlock.html ·
https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_DocumentBlock.html ·
https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_AudioBlock.html ·
https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_VideoBlock.html ·
https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_ToolResultContentBlock.html ·
https://docs.aws.amazon.com/nova/latest/userguide/modalities-video.html ·
https://platform.claude.com/docs/en/api/overview (Bedrock request size)

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `{"image":{"format":F,"source":{"bytes":B64}}}` | `{"document":{"format":"pdf","name":N,"source":{"bytes":B64}}}` | `{"audio":{"format":F,"source":{"bytes":B64}}}` | `{"video":{"format":F,"source":{"bytes":B64}}}` |
| formats (`format` value ← MIME) | `png`, `jpeg`, `gif`, `webp` | `pdf` ← `application/pdf` (other document formats are out of scope) | `wav`, `mp3`, `aac`, `flac`, `ogg`, `m4a`, `mpeg` (the API also lists opus, mp4, mkv, mka, x-aac, mpga, pcm, webm) | `mp4`, `mov`, `webm`, `flv`, `mpeg`, `mpg`, `wmv`, `three_gp`, `mkv` |
| tool result | native: `image` in `toolResult.content` (documented for Amazon Nova and Anthropic Claude 3 and 4) | native: `document` in `toolResult.content` | marker (`ToolResultContentBlock` has no audio member) | native: `video` in `toolResult.content` |
| per-item limit | 3.75 MB; 8000×8000 px | 4.5 MB | not documented | one video per request whose whole payload stays within 25 MB (Amazon Nova) |
| count limit per request | 20 images | 5 documents | not documented | 1 (Amazon Nova) |

- **Count-dependent dimension limit:** for Claude models on Bedrock, Anthropic's rule
  applies, and document blocks count toward the 20: above 20 image-or-document blocks,
  each image must be at most 2000 px per side. The Converse message limit of 20 images
  already keeps most requests at or below that threshold.
- **Request cap:** 20 MB from the catalog on covered Claude rows. The 20 MB broca
  fallback also covers other Bedrock models, including Amazon Nova's 25 MB payload limit.
- Images and documents may appear only in `user` messages.
- The Converse reference notes the `image` member as supported by Anthropic Claude 3
  models. Whether a given Bedrock model accepts a kind is decided by the catalog
  modality, not by this table.
- **Token estimate:** image: the Anthropic rule `min(⌈w/28⌉ × ⌈h/28⌉, 4,784)` (an
  upper bound for Claude; Bedrock documents no rule for other models). Document, audio,
  video: fixed estimates.

## `openai_responses` (OpenAI Responses API)

**Live check, 2026-10-28/29:** `gpt-6-luna` with `apikey:openai` was not verified:
HTTP 200 followed by a `billing_exhausted` stream error, "You have no credits
remaining." The Meta Responses profile is separately untested and its
follow-up-user carrier remains a marker.

Sources: https://developers.openai.com/api/docs/guides/images-vision ·
 https://developers.openai.com/api/docs/guides/file-inputs ·
 https://developers.openai.com/api/docs/guides/function-calling ·
 https://developers.openai.com/api/docs/guides/audio-understanding.md ·
 https://developers.openai.com/api/reference/resources/responses/methods/create

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `{"type":"input_image","image_url":"data:M;base64,B64"}` | `{"type":"input_file","filename":N,"file_data":"data:application/pdf;base64,B64"}` | `{"type":"input_audio","audio_url":"data:M;base64,B64"}` | not supported |
| MIME types | png, jpeg, webp, non-animated gif | `application/pdf` (other `input_file` types are out of scope) | `audio/wav`, `audio/mpeg`, `audio/mp4` (M4A), `audio/ogg` | — |
| tool result | native: `function_call_output.output` as an array of `input_text` / `input_image` / `input_file` parts | native: `input_file` in that array | marker | marker |
| per-item limit | at most 30,000 32-px patches after the model's resizing; above that the API rejects the image | under 50 MB per file | 50 MiB per full data URL; provider also limits recordings to 20 minutes | — |
| request-wide media limit | 1,500 images | all files together at most 50 MB | 64 MiB decoded across all included recordings, including earlier turns | — |

- **Count-dependent dimension limit:** none documented.
- **Request cap:** the catalog states 512 MB total for covered models, and
  `limit.document_bytes_per_request` states the separate 50 MB combined file budget.
  Ordinary fitting caps at the smaller stated catalog fact when the budget is stated,
  otherwise at most the 50 MB body cap as a proxy for that budget. Inline audio data URLs
  do not spend this fitting budget; their encoded per-item and decoded request limits
  apply separately. A catalog whole-body ceiling under `compaction-media-limits/v1`
  still applies to the complete request.
- **Audio:** GPT-6.3 Astra lists audio input; GPT-6.2 Astra does not. Tool audio stays a
  marker. broca does not measure duration. PCM needs a sample rate broca does not
  extract, and WebM is detected as video, so neither format is admitted as audio.
- **Token estimate:** image: `⌈1.2 × min(⌈w/32⌉ × ⌈h/32⌉, 30,000)⌉`. OpenAI's current
  models bill 32-px patches times a 1.2 multiplier, after resizing to the model's
  detail budget (for example 2,500 patches at `high`, 10,000 at `original` on
  `gpt-5.5`; `auto` is `original` on the newest models). Using the raw patch count,
  capped at the 30,000-patch rejection limit, gives an upper bound for patch-billed
  models. Older tile-billed models (`gpt-4o`, `gpt-4.1`, `gpt-5.1`) use base tokens
  plus tokens per 512-px tile instead; `gpt-4o-mini`'s large per-tile count (5,667) can
  exceed this bound. Document: fixed
  estimate (PDF input bills extracted text plus page images, which needs a page count).
  Audio: fixed estimate (16,000 tokens); the usage record has no audio-token split.
- Provider `meta` (`https://api.meta.ai/v1`) is on this family. Its limits are the
  Meta Model API's (see the Meta profile under `openai_chat`), not OpenAI's.

## `openai_responses_chatgpt` (ChatGPT / Codex backend)

**Live checks:** The ChatGPT Codex backend (client 0.177.1) accepted a spoken WAV using
an `input_audio` part with `audio_url` on GPT-6.3 Astra. GPT-6 Luna previously rejected audio with
HTTP 400, `invalid_request_error`, parameter `input`: "Audio input is not available."
With audio removed, the person PNG passed (HTTP 200; 12,537 input tokens).
The subsequent image-only rerun also passed the person image, tool image and
cache follow-up, with `cache_stable: true`. PDFs were not checked live. Image
and PDF profile behavior is unchanged: images are native and PDFs remain
unavailable on this backend.

The ChatGPT backend takes the Responses body at the ChatGPT Codex endpoint and has no
public reference. The primary source is OpenAI's own Codex client, which serializes
these items directly into that body:
https://github.com/openai/codex/blob/ffda54f5b8d5595eb0963594de32e206f98cc77f/codex-rs/protocol/src/models.rs
(`ContentItem`, lines 883-912; `FunctionCallOutputContentItem`, lines 2249-2269).

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `{"type":"input_image","image_url":"data:M;base64,B64"}` | not evidenced (Codex sends no `input_file`) | as `openai_responses` | not supported |
| MIME types | as `openai_responses` | — | as `openai_responses` | — |
| tool result | native: `input_image` in `function_call_output.output` | marker | marker | marker |
| per-item limit | as `openai_responses` | — | as `openai_responses` | — |
| request-wide media limit | as `openai_responses` | — | as `openai_responses` | — |

- **Audio:** as `openai_responses`. A new run must freeze a catalog profile that lists audio;
  legacy audio flags and MIME lists do not enable it. Older binaries still read stored media
  references but refuse to resume new audio-capable runs because they cannot reproduce the
  renderer version. Runs without audio capability keep their previous renderer version.
- **Count-dependent dimension limit:** none documented.
- **Request cap:** not documented. **broca choice:** 50 MB, with the same separate audio limits
  as `openai_responses`.
- **Token estimate:** image and audio use the `openai_responses` rules.

### GPT-6.3 Astra audio probe

Each invocation renders one synthetic WAV recording with the production media renderer. The dry
run reports the rendered part and payload sizes without credentials or network access. The
operator can omit `--dry-run` and pass `--credential` with a temporary credential name from the
developer handle map (`apikey:openai[:label]` or `chatgpt:openai[:label]`). Each live invocation
attempts at most one request and does not print the model's reply.

```sh
cargo run --locked -p broca-module-serve --example openai-cache-breakpoint-probe -- --only audio --route api --dry-run --out audio-api.jsonl
cargo run --locked -p broca-module-serve --example openai-cache-breakpoint-probe -- --only audio --route chatgpt --dry-run --out audio-chatgpt.jsonl
```

## `openai_chat` (OpenAI Chat Completions grammar)

**Live check, 2026-10-28/29:** `gpt-6-luna` with `apikey:openai` was not verified:
HTTP 429, `insufficient_quota` / `credit_balance_exhausted`. OpenAI's tool-media
follow-up-user carrier remains a marker; acceptance and cache stability are
unmeasured with a funded key.
On 2026-11-29 a funded key reached Chat Completions, and `gpt-6-luna` refused the probe's
first request before reading any media, because it sets `max_tokens` (HTTP 400,
`unsupported_parameter`). No media was checked, so this profile is unverified and keeps
markers. broca sends OpenAI's own models through `openai_responses`, which carries tool
media natively, so this profile serves only other routes on the OpenAI quirk.

Sources: https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create ·
https://developers.openai.com/api/docs/guides/images-vision ·
https://developers.openai.com/api/docs/guides/file-inputs ·
https://developers.openai.com/api/docs/guides/audio-chat-completions

This entry is the grammar every provider profile below uses, and the profile for
OpenAI's own Chat Completions endpoint.

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `{"type":"image_url","image_url":{"url":"data:M;base64,B64"}}` | `{"type":"file","file":{"filename":N,"file_data":"data:application/pdf;base64,B64"}}` | `{"type":"input_audio","input_audio":{"data":B64,"format":"wav"\|"mp3"}}` | not supported |
| MIME types | png, jpeg, webp, non-animated gif | `application/pdf` only | `audio/wav`, `audio/mpeg` | — |
| tool result | not supported: a `tool` message's content is a string or `text` parts only. Follow-up user message (live-gated) or marker | same | same | marker |
| per-item limit | as `openai_responses` | under 50 MB | not documented | — |
| count limit per request | 1,500 images | 50 MB for all files together | not documented | — |

- **Count-dependent dimension limit:** none documented.
- **Request cap:** the same 512 MB catalog whole-body limit and the same catalog
  `limit.document_bytes_per_request` combined-file budget as `openai_responses`;
  ordinary fitting uses the smaller stated fact, otherwise the 50 MB proxy.
- **Token estimate:** image: the `openai_responses` rule. Document and audio: fixed
  estimates.

### `openai_chat` profile: OpenRouter (quirk `openrouter`)

**Live check, 2026-11-29:** `google/gemini-3.8-flash` with `apikey:openrouter` was not
verified: HTTP 402, because OpenRouter requires a $0.50 balance for requests carrying files.
Tool media remain markers. Another provider's pass does not enable this profile.

Sources: https://openrouter.ai/docs/guides/overview/multimodal/image-understanding ·
https://openrouter.ai/docs/guides/overview/multimodal/pdfs ·
https://openrouter.ai/docs/guides/overview/multimodal/audio ·
https://openrouter.ai/docs/guides/overview/multimodal/videos ·
https://openrouter.ai/docs/api/reference/overview

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `image_url` with a data URL | `file` with `file_data` data URL (works on any model; OpenRouter parses the PDF when the model has no native file input) | `input_audio` with `data` and `format` (base64 only) | `{"type":"video_url","video_url":{"url":"data:M;base64,B64"}}` |
| MIME types | png, jpeg, webp, gif | `application/pdf` | `wav` documented; other formats vary by upstream | `video/mp4` documented; others vary by upstream |
| tool result | not supported: the API reference types `tool` message content as a string ("ContentParts are only for the user role"). Follow-up user message (live-gated) or marker | same | same | same |
| per-item limit | varies by upstream; not documented | not documented | not documented | not documented |
| count limit per request | varies by upstream; not documented | not documented (the `mistral-ocr` engine forwards at most 8 page images) | not documented | not documented |

- **Count-dependent dimension limit:** not documented.
- **Request cap:** not documented. **broca choice:** 20 MB, the smallest request cap
  among the upstream families in this table (Bedrock, Gemini), since OpenRouter routes
  to them.
- **Token estimate:** fixed estimates for every kind; cost depends on the upstream
  model.

### `openai_chat` profile: xAI (quirk `xai`)

**Live check, 2026-11-29:** `grok-4.3` with `oauth:xai` passed a person PNG and a tool PNG
carried as a follow-up user message: the model read the value drawn in each. The second and
third requests read 12,672 and 13,440 cached input tokens, with the rendered prefix unchanged. The
follow-up-user carrier is on for tool images (`LIVE_CHECKED_GATES`); other kinds stay as
the table says.

**Live check, 2026-12-25:** `grok-4.3` with `oauth:xai` read the number drawn in a lossless WebP over
Chat Completions and over Responses, although xAI's documents name only PNG and JPEG.

Sources: https://docs.x.ai/developers/model-capabilities/images/understanding ·
https://docs.x.ai/developers/rest-api-reference/inference/chat-completions

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `image_url` with a data URL | not documented on Chat Completions | not documented | not documented |
| MIME types | `image/jpeg`, `image/png`; `image/webp` by the live check | — | — | — |
| tool result | not documented: follow-up user message (live-gated) or marker | marker | marker | marker |
| per-item limit | 20 MiB | — | — | — |
| count limit per request | no limit | — | — | — |

- **Count-dependent dimension limit:** none documented.
- **Request cap:** not documented. **broca choice:** 20 MiB, one maximum-size image.
- **Token estimate:** image: fixed estimate (xAI documents no rule).
- Most xAI models are on `openai_responses` in the overlay. This profile covers only
  the models the overlay overrides to `openai_chat`.

### `openai_chat` profile: DeepSeek (quirk `deepseek`)

**Live check, 2026-11-29:** `deepseek-v4-flash` with `apikey:deepseek` passed a person PNG and a tool PNG
carried as a follow-up user message: the model read the value drawn in each. The second and
third requests read 13,568 and 13,696 cached input tokens, with the rendered prefix unchanged. The
follow-up-user carrier is on for tool images (`LIVE_CHECKED_GATES`); other kinds stay as
the table says.

Sources: https://api-docs.deepseek.com/guides/vision ·
https://api-docs.deepseek.com/api/create-chat-completion

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `image_url` with a data URL (or `file` with `file_data` holding an image) | not supported | not supported | not supported |
| MIME types | jpeg, png, gif, webp (detected from content) | — | — | — |
| tool result | conflicting: the API reference lets a `tool` message carry image parts, but the vision guide says images are supported in user messages only. Follow-up user message (live-gated) or marker until a live check settles it | marker | marker | marker |
| per-item limit | 32 MiB | — | — | — |
| count limit per request | 600 images; 64 MiB of inline images in total | — | — | — |

- **Count-dependent dimension limit:** at most 8192 px per side; at most 4096 px per
  side when the request holds 15 or more images.
- **Request cap:** 48 MiB request body.
- **Token estimate:** image: 1,024 (DeepSeek resizes every image and states an upper
  bound of 1,024 tokens per image, counted independently).

### `openai_chat` profile: Kimi (quirk `kimi`)

**Live check, 2026-11-29:** `k3.1-pro` with `apikey:kimi-for-coding` passed a person PNG and a tool PNG
carried as a follow-up user message: the model read the value drawn in each. The second and
third requests read 12,544 and 12,800 cached input tokens, with the rendered prefix unchanged. The
follow-up-user carrier is on for tool images (`LIVE_CHECKED_GATES`); other kinds stay as
the table says.

Sources: https://platform.kimi.ai/docs/guide/use-kimi-vision-model ·
https://platform.kimi.ai/docs/api/chat

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `image_url` with a data URL | not supported | not supported | `{"type":"video_url","video_url":{"url":"data:M;base64,B64"}}` |
| MIME types | jpeg, png, gif, webp (also bmp, heic, heif, outside broca's image set). Animated GIF and WebP may be billed as video | — | — | `video/mp4`, `video/mpeg`, `video/mov`, `video/avi`, `video/x-flv`, `video/mpg`, `video/webm`, `video/wmv`, `video/3gpp` |
| tool result | not documented (examples show text only): follow-up user message (live-gated) or marker | marker | marker | follow-up user message (live-gated) or marker |
| per-item limit | not documented; recommended at most 4096×2160 | — | — | not documented; recommended at most 1920×1080 |
| count limit per request | no limit on images | — | — | not documented |

- **Count-dependent dimension limit:** none documented.
- **Request cap:** 100 MB request body.
- **Token estimate:** fixed estimates (Kimi documents dynamic counting through its
  estimate-tokens endpoint, not a formula).

### `openai_chat` profile: Meta (quirk `meta`)

**Live check:** pending operator-run acceptance and cache-stability results; tool media
remain markers. This does not cover the separate Meta Responses profile.

The `llama` provider's Llama API documentation now redirects to the Meta Model API
documentation, which covers both Chat Completions and Responses.

Sources: https://dev.meta.ai/docs/image-understanding ·
https://dev.meta.ai/docs/file-handling ·
https://dev.meta.ai/docs/video-understanding ·
https://dev.meta.ai/docs/protocols/chat-completions

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | `image_url` with a data URL | `file` with `file_data` data URL | `input_audio` with `format` `wav` | `video_url` with a data URL |
| MIME types | jpeg, png, gif, webp (also `image/x-icon`, outside broca's set) | `application/pdf` | `audio/mpeg`, `audio/wav` | `video/mp4` |
| tool result | not documented: follow-up user message (live-gated) or marker | same | same | same |
| per-item limit | 50 MB | 50 MB inline | 50 MB inline | 50 MB inline |
| count limit per request | 50 images; a PDF contributes up to its first 50 page images to this budget | (page images count toward the 50) | not documented | not documented |

- **Count-dependent dimension limit:** none documented.
- **Request cap:** not documented beyond the 50 MB inline file limit. **broca
  choice:** 50 MB.
- **Token estimate:** fixed estimates. Meta documents only measured examples (a
  ~1280 px image adds roughly 1,300–1,500 tokens) and points to its token-count
  endpoint.

## `gemini` (Gemini API and Vertex AI `generateContent`)

**Live check, 2026-10-28/29:** `gemini-3.8-flash` passed person PNG/PDF, tool PNG/PDF
and the cache follow-up. Request 2 reported 15,286 cached input tokens; request 3
reported 16,639, with the rendered prefix stable. This verifies the Gemini 3
native carriers, not earlier Gemini's follow-up-user carrier, which stays a marker.

Sources: https://ai.google.dev/gemini-api/docs/image-understanding ·
https://ai.google.dev/gemini-api/docs/document-processing ·
https://ai.google.dev/gemini-api/docs/audio ·
https://ai.google.dev/gemini-api/docs/video-understanding ·
https://ai.google.dev/gemini-api/docs/file-input-methods ·
https://ai.google.dev/gemini-api/docs/tokens ·
https://ai.google.dev/gemini-api/docs/media-resolution ·
https://docs.cloud.google.com/vertex-ai/generative-ai/docs/multimodal/function-calling
(section "Multimodal function responses") ·
https://docs.cloud.google.com/vertex-ai/generative-ai/docs/multimodal/image-understanding ·
https://docs.cloud.google.com/vertex-ai/generative-ai/docs/multimodal/audio-understanding ·
https://docs.cloud.google.com/vertex-ai/generative-ai/docs/multimodal/video-understanding ·
https://github.com/googleapis/python-genai/blob/main/google/genai/types.py
(`FunctionResponsePart`, `FunctionResponseBlob`)

| | image | document | audio | video |
|---|---|---|---|---|
| user-message shape | part `{"inlineData":{"mimeType":M,"data":B64}}` | same `inlineData` part, `mimeType` `application/pdf` | same `inlineData` part | same `inlineData` part |
| MIME types | png, jpeg, webp (also heic, heif, outside broca's set; gif is not listed) | `application/pdf` | `audio/wav`, `audio/mp3`, `audio/mpeg`, `audio/aiff`, `audio/aac`, `audio/ogg`, `audio/flac`, `audio/m4a` | `video/mp4`, `video/mpeg`, `video/mov`, `video/avi`, `video/x-flv`, `video/mpg`, `video/webm`, `video/wmv`, `video/3gpp` |
| tool result, Gemini 3 and later | native: `{"functionResponse":{"name":…,"response":{…},"parts":[{"inlineData":{"mimeType":M,"data":B64}}]}}` (preview on Vertex); accepted types image/png, image/jpeg, image/webp | native: `functionResponse.parts` with `application/pdf` | marker (not an accepted `functionResponse.parts` type) | marker (not accepted) |
| tool result, earlier Gemini | not supported: `functionResponse` has no `parts`. Follow-up user message (live-gated) or marker | same | marker | marker |
| per-item limit | 7 MB inline (Vertex AI; the Gemini API states only the request cap) | 50 MB; 1,000 pages | bounded by the request cap | bounded by the request cap |
| count limit per request | 3,000 images (Vertex AI; the Gemini API allows 3,600) | 1,000 pages over all documents | 1 audio file (Vertex AI) | 10 video files (Vertex AI; the Gemini API states 10 for Gemini 2.5 and later) |

- **Wire-model pattern:** wire model ids starting `gemini-3` (and later major
  versions) use the Gemini 3 tool-result row; every other Gemini model uses the
  earlier row. A `functionResponse` part that carries media in its structured
  `response` may also reference a part by `{"$ref": displayName}`; broca does not need
  that form.
- **Count-dependent dimension limit:** none documented.
- **Request cap:** 500 MiB from the catalog for covered Vertex AI Gemini models.
  For the Gemini API, the image, audio and video guides state 20 MB total for inline
  data, while the file-input-methods guide states 100 MB per request (50 MB for PDFs).
  **broca choice:** 20 MB as the fallback where the catalog does not state a cap.
- **Token estimate:**
  - image, Gemini 3: 1,120 per image (the default `unspecified` media resolution).
  - image, earlier Gemini: 258 when both sides are at most 384 px; otherwise
    `258 × ⌈w/768⌉ × ⌈h/768⌉` (768×768 tiles at 258 tokens each).
  - document: fixed estimate. Gemini 3 bills 560 tokens per page by default and
    earlier models 258 per page, which needs a page count.
  - audio: fixed estimate. Documented rate: 32 tokens per second (Gemini 3: 25 per
    second), which needs a duration.
  - video: fixed estimate. Documented rate: 263 tokens per second (258 per frame at
    1 frame per second plus 32 for audio; Gemini 3 default: 70 per frame), which needs
    a duration.

## `google_codeassist` (Antigravity / Code Assist)

**Live check:** pending operator-run results for both generation profiles. All Code
Assist production media gates remain unset; a PNG/PDF pass cannot enable untested
audio/video carriers. Without a resolved project ID, the standalone probe reports
`skipped: project_id_required` before credential access; its dry-run still renders
the family's three planned requests.

The Code Assist endpoint (`cloudcode-pa`) wraps a Gemini `generateContent` request in
an envelope and has no public reference. The primary source is Google's own client,
which converts a `generateContent` request into that envelope unchanged:
https://github.com/google-gemini/gemini-cli/blob/main/packages/core/src/code_assist/converter.ts
(`toGenerateContentRequest`).

- **Shapes, MIME types and tool-result rows:** as `gemini`, including the Gemini 3
  versus earlier split. Every media row is **live-gated**: the endpoint is
  undocumented, so a person's media is refused (`carrier`) and tool media is a marker
  until a live check passes for that kind.
- **Per-item and count limits:** not documented. **broca choice:** the `gemini`
  values.
- **Request cap:** not documented. **broca choice:** 20 MB, as `gemini`.
- **Token estimate:** the `gemini` rules.
