# Session-ref vector provenance

`session-ref-v1.json` is a byte-for-byte copy of
`test-vectors/llm-runner-v1/session-ref-v1.json` in the published crate
`cortexkit-role-llm-runner` 0.10.79. In cortexkit/commons the file was last
changed by commit `701bae8fea1d9bdf6b05f1cf5f8f6087479ca2c4`
(release 0.7.0), which made folder-based references the legacy format.

SHA-256: `276aeacef268f691be6e162a47a119e9c34ed98220177b37fb013172d0dd3d40`.

`session_ref_fixture_bytes_are_pinned` pins these bytes independently of the
dependency's bundled vectors. `legacy_session_reference_matches_shared_vectors`
checks broca's ref mapping against all four cases, including the distinction
between paths with and without a trailing slash and the escaped/non-ASCII case.
Do not normalise paths or replace this fixture with newly calculated values.
