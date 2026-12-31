# Own record state v1

`samples.json` records requests and daemon response bodies from a route where the daemon vouched
for the caller as `reserved:broca`. It includes all five states and the uniform refusal for another
module's name.
Names and stored payloads are invented; no reply contains a payload.

`catalog-entry.json` shows the vault entry's module ID and provided capabilities, using
the default-feature daemon's manifest and the service catalog's field names. Check for `own-record-state/v1`
before calling the operation. `SHA256SUMS` pins both JSON files.

Regenerate all three pins with the same test that compares them in ordinary runs:

```sh
CK_EMIT_OWN_RECORD_STATE_SAMPLES=1 cargo test --locked -p claustrum-daemon --lib own_record_state_samples_match_the_daemon_and_its_manifest
```
