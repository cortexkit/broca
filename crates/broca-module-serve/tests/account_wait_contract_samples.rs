use cortexkit_role_llm_runner::{
    read::HeadMeta,
    run::RunResult,
    send::{SendReply, SendRequest},
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;

fn assert_round_trip<T: DeserializeOwned + Serialize>(name: &str, sample: &Value) {
    let decoded: T =
        serde_json::from_value(sample.clone()).unwrap_or_else(|error| panic!("{name}: {error}"));
    assert_eq!(&serde_json::to_value(decoded).unwrap(), sample, "{name}");
}

#[test]
fn published_account_wait_samples_round_trip() {
    let examples: Value =
        serde_json::from_str(include_str!("fixtures/llm-runner-v1/wait-for-account.json")).unwrap();
    assert_round_trip::<SendRequest>("send", &examples["send"]);
    for reason in [
        "account_limit",
        "account_free",
        "concurrency_full",
        "auth_required",
    ] {
        assert_round_trip::<SendReply>(reason, &examples["pending"][reason]);
    }
    assert_round_trip::<HeadMeta>("head", &examples["head"]);
    assert_round_trip::<SendReply>("start_refused", &examples["start_refused"]);
    assert_round_trip::<RunResult>("start_refused_run", &examples["start_refused_run"]);
}
