use super::*;
use broca_protocol::caller::ControlUnit;
use cortexkit_role_llm_runner::live::{LiveEvent, MessageEvent, RichUiChanged};

#[test]
fn event_only_control_carries_a_cursor_without_a_unit() {
    let cursor = CursorWire::new(12, 0);
    let event = LiveEvent::RichUiChanged(RichUiChanged::new(None));
    let bytes = encode_event_only_control(cursor.clone(), 10, &event).unwrap();
    assert_eq!(
        bytes,
        br#"{"kind":"control","cursor":{"wal_seq":12,"sub_index":0},"seq":10,"event":{"type":"rich_ui_changed","rich_ui":null}}"#
    );
    assert_eq!(
        decode_subscribe_event(&bytes).unwrap(),
        SubscribeEvent::EventOnlyControl {
            cursor,
            event: serde_json::json!({"type":"rich_ui_changed", "rich_ui":null}),
        }
    );
}

#[test]
fn unknown_control_units_keep_their_name_cursor_and_payload() {
    let value = serde_json::json!({"kind":"control","cursor":{"wal_seq":7,"sub_index":9,"incarnation":"lineage","digest":"0123456789abcdef"},"unit":{"type":"future_message_boundary","mid":"m8","future":{"kept":true}}});
    let event = decode_subscribe_event(&serde_json::to_vec(&value).unwrap()).unwrap();
    assert!(
        matches!(&event, SubscribeEvent::UnknownControlUnit { cursor, unit_type, unit } if cursor.wal_seq == 7 && cursor.sub_index == 9 && unit_type == "future_message_boundary" && unit == &value["unit"])
    );
    assert_eq!(serde_json::to_value(&event).unwrap(), value);
}

#[test]
fn a_known_reset_is_not_an_unknown_control_unit() {
    let event = decode_subscribe_event(br#"{"kind":"control","cursor":{"wal_seq":1,"sub_index":0},"unit":{"type":"display_reset"}}"#).unwrap();
    assert!(matches!(
        event,
        SubscribeEvent::Control {
            unit: ControlUnit::DisplayReset,
            ..
        }
    ));
    assert!(decode_subscribe_event(br#"{"kind":"control","cursor":{"wal_seq":1,"sub_index":0},"unit":{"type":"step_started","step_id":"not a number"}}"#).is_err());
}

#[test]
fn live_members_follow_the_unchanged_borrowed_control_bytes() {
    let unit = ControlUnit::MessageBoundary { mid: "m3".into() };
    let old = encode_subscribe_control(4, 2, &unit).unwrap();
    let event = LiveEvent::MessageFinished(MessageEvent::new("m3"));
    let live = encode_live_subscribe_control(4, 2, &unit, 12, Some(&event)).unwrap();
    let mut expected = old;
    assert_eq!(expected.pop(), Some(b'}'));
    expected.extend_from_slice(br#","seq":12,"event":{"type":"message_finished","mid":"m3"}}"#);
    assert_eq!(live, expected);
    let value: serde_json::Value = serde_json::from_slice(&live).unwrap();
    assert_eq!(value["seq"], 12);
    assert_eq!(LiveEvent::decode_strict(&value["event"]).unwrap(), event);
    let display = DisplayEvent::DisplayReset;
    let old = encode_subscribe_display(&display).unwrap();
    let live = encode_live_subscribe_display(&display, 13).unwrap();
    let mut expected = old;
    expected.pop();
    expected.extend_from_slice(br#","seq":13}"#);
    assert_eq!(live, expected);
}
