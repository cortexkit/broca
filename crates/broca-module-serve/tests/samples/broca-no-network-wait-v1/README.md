# A chat that waits for a network

A model request can't be sent because the computer has no network. The run stays
`active` and says so in `awaits`, with the reason `no_network`. There is no
`next_ms` and no `deadline_ms`, because nobody knows when the network comes back
and Model Runner doesn't give up. `since_ms` is when the request first failed.

| File | Meaning |
| --- | --- |
| `wait-begins.subscribe_frame.json` | The `run_status` display frame on a live `session.subscribe` when the wait begins. |
| `waiting.run_status.json` | The reply to `run.status` during the wait. |
| `waiting.session_head.json` | The reply to `session.head` during the wait. |
| `wait-ends.subscribe_frame.json` | The `run_status` display frame when there is a network again, just before the request goes out. It has no `awaits`. |
| `SHA256SUMS` | SHA-256 of every other file here. |

The replies and frames come from Model Runner's real serve connection and its real
provider transport, in one process. The test decides whether there is a network and
answers the model request itself, so nothing leaves the computer. The chat, its text
and the ids are synthetic. The recorder keeps the bytes as they were sent, except
that it fixes the ids, the cursor's digest, the history version and every time:
each time reads 1800000000000, so the times say nothing about how long the wait was.

To record the set again on Linux, run this from the repository root:

```sh
BROCA_UPDATE_GOLDEN=1 cargo nextest run --locked -p broca-module-serve \
  --features test-clock -E 'binary(=no_network_wait_samples) & test(=no_network_wait_reader_samples)'
```

Without `BROCA_UPDATE_GOLDEN` the same test fails when Model Runner writes
anything else than these files.
