# Oh My Pi 19.4.9 import fixtures

These are synthetic Oh My Pi journals. This directory is also a synthetic agent
directory: `sessions/fixture` is the project bucket and `blobs/` is the image
store. `01-compaction/` contains a Task child, not another bucket. The alias
symlinks exercise path admission; the outside files are synthetic targets and
are not discoverable as sessions. The oversized cases use sparse files created
by the tests, not gigabytes of fixture data.

`generate.ts` writes with `SessionManager` and `BlobStore` from npm
`@oh-my-pi/pi-coding-agent@19.4.9` (Oh My Pi tag `v19.4.9`). It does not start the
agent, select a target model, or call the SDK open path. It then applies the
recorded mutations and opens each oracle journal with the same manager. The
`context` in `builder.json` is the result of `manager.buildSessionContext()`;
`origins` attaches the source entry id and 1-based position from the manager's
selected branch, using the fixtures' unique timestamps to join them. Legacy
migrations mint random IDs in Oh My Pi; the generator fixes the random UUID
sequence so their short IDs can be compared with the import's stable IDs.

Fixture names `01` through `10` correspond to the scenarios in order. Lettered
variants exercise both sides of that scenario (for example 04a and 04b have
archive text and summary-only snapcompaction respectively). The projection test
removes excluded custom and notebook messages, developer messages, redacted
thinking, provider-native blocks, signatures, and archive image frames only
from the upstream context. It compares user-text wrappers by id and role
without reproducing the importer's rendering. The persisted native records,
raw builder result, and checked projection are intentionally separate.

To regenerate in an isolated staging directory from the repository root:

```bash
fixtures=crates/ck-session-import/tests/fixtures/omp-19.4.9
stage=target/scratch/omp-regenerate
mkdir -p "$stage"
cp "$fixtures"/{generate.ts,inputs.json,mutations.json} "$stage/"
printf '%s\n' '{"name":"omp-fixture-generator","private":true}' > "$stage/package.json"
(cd "$stage" && bun add --exact @oh-my-pi/pi-coding-agent@19.4.9)
bun "$stage/generate.ts" target/scratch
```

The script sets its own scratch HOME, XDG data and Oh My Pi agent directory
before it loads any Oh My Pi code. The resulting fixtures live next to the
staged script. `INPUT_SHA256` is SHA-256 over the concatenated bytes of
`generate.ts`, `inputs.json`, and `mutations.json`, in that order. Tests require
neither Bun nor access to the npm package or a user's agent directory.
