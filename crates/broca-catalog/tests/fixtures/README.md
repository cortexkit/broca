# Fusiform wire-family fixtures

These are offline catalog test inputs, not credentials or captured user traffic.
`served-payloads.json` is Fusiform's synthetic served-response golden, copied
byte-for-byte from `cortexkit/fusiform` at commit
`851e5a93b30230c7836df2eb91fe4b988a29e142`, path
`crates/fusiform-module/fixtures/served-payloads.json`.

Its SHA-256 is
`845d8d3119301ddfa6fac28a680ddc8443bb1a0d9daf8c851016ae5d74126153`.
The fixture was checked for credentials, private keys, bearer tokens and private
filesystem paths before vendoring; it contains only synthetic catalog examples
and public provider/source metadata.

To refresh just the exact served golden from a local Fusiform checkout:

```sh
git -C "$FUSIFORM_CHECKOUT" show 851e5a93b30230c7836df2eb91fe4b988a29e142:crates/fusiform-module/fixtures/served-payloads.json > crates/broca-catalog/tests/fixtures/served-payloads.json
```

`fusiform-chatgpt-context.json` is a minimal synthetic `catalog.get` pair based
on `6f4418dcc4d39faa8fa00548c0d51a6f46bf50c1`. The `plane` shape is from the
"ChatGPT plane" cases in Fusiform's `served-payloads.json` (those cases request
rates only); the context values are from that commit's
`chatgpt_context_limits_do_not_change_ordinary_or_apikey_reads` test and
`crates/fusiform-module/data/fact-overrides.json`.

## Bulk rule coverage

The served golden has 142 model-row occurrences, of which 50 publish a
family. It cannot provide broad package-table coverage. `wire-family-rows.jsonl`
is a compact projection of the **public models.dev seed**, not a live store or
private traffic. It contains 8,936 seed rows plus 64 distinct auth-plane/alias
routes from Fusiform commit `119258da721c5fac0e197d38f318e62100f8598e`
(protocol 0.49.0). The script preserves model ids, provider ids, package and
shape, and joins them against Fusiform's own curated
`data/wire-families.json`; it never consults Broca's table to produce expectations.
Model-level npm overrides provider npm; shape has no provider fallback.

This bulk projection tests the producer's exact rule lookup **before** current-read
endpoint corrections/withholding, historical filtering or fact-prefix selection.
It is not a full `catalog.get` export. The exact served golden independently tests
the served shape and those omissions. Auth-plane declarations come from
`data/billing-planes.json`; Code Assist aliases carry their own family from
`data/model-aliases.json`, not their target model's protocol.

Producer implementation references, all at the pinned commit:

- `crates/fusiform-core/src/normalize/mod.rs:518-527,646-654`: npm/shape projection.
- `crates/fusiform-module/src/wire_families.rs:58-86,96-100`: exact selector lookup.
- `crates/fusiform-module/src/route.rs:1791-1793,2392-2401,5737-5739`: auth-plane,
  plain-row and alias family facts respectively.

`wire-family-rows.meta.json` records every source path and SHA-256, the separate
bulk and served commit pins, row/token counts and both output hashes. The bulk
extract SHA-256 is
`7350e9ab518d73dd94d2942679258cbdbd83026bb3deb7ddebd91a2f9f0e6506`.
To regenerate **both** fixtures and their provenance, from the Broca root:

```sh
python3 crates/broca-catalog/tests/fixtures/refresh-wire-families.py "$FUSIFORM_CHECKOUT"
```

Add `--check` to compare the committed bytes against a fresh projection of the
pinned Git objects without writing anything. The script reads only the named
commits, regardless of the sibling checkout's current branch or working tree.

## Comparison and interpretation

Run the adjacent unit tests with output to see counts and every one-sided row:

```sh
cargo test --locked -p broca-catalog --lib family::agreement_tests:: -- --nocapture
```

The `live` feature makes the production serving layer's auth-method mapping
available; the tests themselves are offline. Only rows with a family on both
sides must agree. An absent Fusiform fact is **not verified**, not unsupported.
One-sided rows are listed, not failed. A token outside the closed vocabulary is
an error even when Broca cannot map that row. The bulk test requires at least
1,000 comparisons and a comparison for every token below.

| Fusiform token | Broca `WireFamilyId` | Production authority |
| --- | --- | --- |
| `anthropic.messages` | `AnthropicMessages` | `crates/broca-catalog/src/family.rs:31` |
| `openai.responses` | `OpenAiResponses` | `crates/broca-catalog/src/family.rs:25-30`; Meta OAuth: `:11-16` |
| `openai.chat_completions` | `OpenAiChat` | `crates/broca-catalog/src/family.rs:27,34-37` |
| `openai.chatgpt_responses` | `OpenAiResponsesChatgpt` | `crates/broca-module-serve/src/auth_routing.rs:42-49` |
| `google.generate_content` | `Gemini` | `crates/broca-catalog/src/family.rs:32` |
| `google.code_assist` | `GoogleCodeAssist` | `crates/broca-module-serve/src/auth_routing.rs:42-49` |
| `aws.bedrock_converse` | `BedrockConverse` | `crates/broca-catalog/src/family.rs:33` |

The bulk fixture compares 7,647 rows: messages 240, responses 391, chat
completions 6,717, ChatGPT responses 52, generate content 56, Code Assist 5,
Bedrock Converse 186. Its remaining 1,353 rows have no family on either side;
it has no one-sided rows.

The served fixture also contains the vendor's explicit `true` and `false`
preserved-reasoning facts and a Google row where the fact is absent. The
catalog reader tests the three cases separately from wire-family agreement.

The fixtures contain no credentials, private keys, bearer tokens or private
filesystem paths. The extract intentionally drops upstream environment-variable
names, endpoints, rate cards and prose; it retains only public routing data.
The models.dev data is covered by the MIT notice in the repository's
`THIRD-PARTY-NOTICES.md` ("models.dev — MIT").
