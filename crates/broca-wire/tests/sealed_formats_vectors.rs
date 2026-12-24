//! The contract's samples of format names decode into the types that broca fills.

use broca_wire::HeadResponse;
use cortexkit_role_llm_runner::sealed::{
    check_formats, missing_format, FreezeAnswer, MissingFormat, SealedHistory,
};
use cortexkit_role_llm_runner::vectors::sealed_history;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;

/// The sample `name`, which the type gives back as it was.
fn sample<T: DeserializeOwned + Serialize>(name: &str) -> T {
    let mut files = sealed_history::FILES.iter();
    let (_, text) = files.find(|(file, _)| *file == name).unwrap();
    let sample: Value = serde_json::from_str(text).unwrap();
    let decoded: T = serde_json::from_value(sample.clone()).unwrap();
    assert_eq!(serde_json::to_value(&decoded).unwrap(), sample, "{name}");
    decoded
}

#[test]
fn the_samples_of_format_names_decode() {
    let described: SealedHistory = sample("describe-member-formats.json");
    described.check().unwrap();
    let head: HeadResponse = sample("head-sealed-formats.json");
    let needed = head.sealed_formats.unwrap();
    check_formats(&needed).unwrap();
    let frozen: FreezeAnswer = sample("freeze-formats.json");
    assert_eq!(frozen.sealed.unwrap().formats.as_ref(), Some(&needed));
    let readable = described.formats.as_ref();
    assert_eq!(missing_format(Some(&needed), readable), Ok(()));
    let unknown = missing_format(HeadResponse::default().sealed_formats.as_ref(), readable);
    assert_eq!(unknown, Err(MissingFormat::NeededUnknown));
}
