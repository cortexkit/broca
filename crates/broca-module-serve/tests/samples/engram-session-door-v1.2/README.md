# Recorded calls of Engram's session door

Copied unchanged from [Engram](https://github.com/cortexkit/engram), tag `engram-session-door-v1.2`
(commit `7cac188ff65badeacf52944126836db2046058dd`), folders `contract-samples/engram-session-door-v1`
and `contract-samples/session-discard-v1`. The README in each of those folders says how a sample was
recorded. `SHA256SUMS` has the checksum of every copy.

The two-daemon tests of moves use a stand-in for the session door
(`tests/agent_data/real_daemon/session_door.rs`). Its test
`it_answers_as_engram_did_when_it_was_recorded` asks it each of these requests and compares the whole
answer with Engram's.

Not copied are the samples about what the stand-in doesn't do: the cloud backup (checkpoint, trim and
a lease that is being acquired), a cut that was called off, a takeover that failed or isn't finished,
and history that is damaged or missing.
