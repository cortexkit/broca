use super::{
    send_encoded_response, send_error_body, EgressSender, Frame, ResultEnvelope, ServeIoError,
};
use serde_json::Value;

pub(super) fn redact_detail(value: &mut Value) {
    match value {
        Value::Array(values) => values.iter_mut().for_each(redact_detail),
        Value::Object(object) => {
            if object.get("limit").is_some_and(|limit| {
                limit.get("scope").is_some_and(Value::is_string)
                    && limit.get("limit_nanos").is_some_and(Value::is_u64)
            }) {
                object.remove("keys_exhausted");
            }
            for (field, value) in object.iter_mut() {
                // A model message or tool result may carry unrelated caller data.
                if matches!(
                    field.as_str(),
                    "result"
                        | "error"
                        | "detail"
                        | "last_run_error"
                        | "status"
                        | "spend_limit"
                        | "last_run_spend_limit"
                        | "event"
                        | "unit"
                        | "units"
                        | "control"
                        | "delivered"
                        | "receipt"
                ) {
                    redact_detail(value);
                }
            }
        }
        _ => {}
    }
}

pub(super) fn for_route(mut body: Vec<u8>, accepts: bool) -> Vec<u8> {
    const FLAG: &[u8] = b"\"keys_exhausted\"";
    if !accepts && body.windows(FLAG.len()).any(|bytes| bytes == FLAG) {
        if let Ok(mut value) = serde_json::from_slice::<Value>(&body) {
            let old = value.clone();
            redact_detail(&mut value);
            if value != old {
                body = serde_json::to_vec(&value).expect("a JSON response re-encodes");
            }
        }
    }
    body
}

pub(super) async fn response<T: serde::Serialize>(
    writer: &EgressSender<Frame>,
    route: (u8, u16, u32, u64),
    result: &T,
    accepts: bool,
) -> Result<(), ServeIoError> {
    let (version, channel, epoch, correlation) = route;
    let body = serde_json::to_vec(&ResultEnvelope { result })
        .map_err(|error| ServeIoError(error.to_string()))?;
    send_encoded_response(
        writer,
        version,
        channel,
        epoch,
        correlation,
        for_route(body, accepts),
    )
    .await
}

pub(super) async fn error(
    writer: &EgressSender<Frame>,
    route: (u8, u16, u32, u64),
    mut body: subc_protocol::ErrorBody,
    accepts: bool,
) -> Result<(), ServeIoError> {
    let (version, channel, epoch, correlation) = route;
    if !accepts && body.code == broca_protocol::spend_budget::SPEND_LIMIT_REACHED {
        if let Some(detail) = &mut body.detail {
            redact_detail(detail);
        }
    }
    send_error_body(writer, version, channel, epoch, correlation, body).await
}

#[test]
fn key_search_receipt_keeps_exhaustion_only_for_capable_readers() {
    let body = br#"{"result":{"error":{"detail":{"keys_exhausted":true,"limit":{"scope":"sign_in","limit_nanos":15}}},"message":{"keys_exhausted":true}}}"#.to_vec();
    assert_eq!(for_route(body.clone(), true), body);
    let redacted: Value = serde_json::from_slice(&for_route(body, false)).unwrap();
    assert!(redacted["result"]["error"]["detail"]
        .get("keys_exhausted")
        .is_none());
    assert_eq!(
        redacted["result"]["error"]["detail"]["limit"]["limit_nanos"],
        15
    );
    assert_eq!(redacted["result"]["message"]["keys_exhausted"], true);
}
