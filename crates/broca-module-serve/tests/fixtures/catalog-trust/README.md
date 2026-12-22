# Catalog trust compatibility samples

These are byte-for-byte copies of the shared contract samples.
`catalog-withdrawn.json` contains runner responses. The other sixteen JSON files
are the `fusiform-catalog-trust-v1` samples: trust files, status bodies, a data
reply and a catalog refusal. The tests in `src/catalog_trust_contract_tests.rs`
read these copies offline using the published types.

Some runner head summaries predate `last_run_error.cause`; they are input-only
examples, not expectations for a runner's output. The pending file and status
are catalog wire samples only. The runner responses for pending after a reset
are synthesized in the tests.
