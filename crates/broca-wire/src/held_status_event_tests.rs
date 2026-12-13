//! Live subscribe control frames: verified cursor members and held-call status bytes.

use super::*;

#[test]
fn verified_cursor_members_extend_control_and_status_bytes_without_reordering_payloads() {
    use broca_protocol::{caller::ControlUnit, RunId, StepId};
    use cortexkit_role_llm_runner::{live::LiveEvent, run::RunStatus};
    for unit in [
        ControlUnit::StepStarted { step_id: StepId(1) },
        ControlUnit::Status {
            run_id: RunId("run".into()),
            status: Box::new(RunStatus::new("active")),
        },
    ] {
        let before =
            encode_live_subscribe_control(7, 0, &unit, 12, Some(&LiveEvent::DisplayReset)).unwrap();
        let mut cursor = CursorWire::new(7, 0);
        cursor.incarnation = Some("lineage".into());
        cursor.digest = Some("0123456789abcdef".into());
        let after = encode_live_subscribe_control_with_cursor(
            cursor,
            &unit,
            12,
            Some(&LiveEvent::DisplayReset),
        )
        .unwrap();
        let decoded = decode_subscribe_event(&after).unwrap();
        let round_trip = serde_json::to_value(decoded).unwrap();
        assert_eq!(
            round_trip["cursor"],
            serde_json::from_slice::<serde_json::Value>(&after).unwrap()["cursor"]
        );
        let mut stripped = String::from_utf8(after).unwrap();
        for field in [
            "\"incarnation\":\"lineage\"",
            "\"digest\":\"0123456789abcdef\"",
        ] {
            assert!(stripped.contains(field));
            if stripped.contains(&format!(",{field}")) {
                stripped = stripped.replacen(&format!(",{field}"), "", 1);
            } else {
                stripped = stripped.replacen(&format!("{field},"), "", 1);
            }
        }
        assert_eq!(
            stripped.as_bytes(),
            before,
            "only cursor members may change"
        );
    }
}

#[test]
fn held_status_control_uses_the_shared_envelope_without_a_live_lifecycle() {
    use cortexkit_role_llm_runner::{
        live::LiveEvent,
        run::{HeldCall, RunStatus},
    };
    let held = HeldCall::new("lineage:6", "ask", "tools", "consent", 42);
    for calls in [vec![held], vec![]] {
        let unit = broca_protocol::caller::ControlUnit::Status {
            run_id: broca_protocol::RunId("run-1".into()),
            status: Box::new(RunStatus::new("active").with_held_calls(calls.clone())),
        };
        let bytes =
            encode_live_subscribe_control(7, 0, &unit, 12, Some(&LiveEvent::DisplayReset)).unwrap();
        let frame: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
            serde_json::from_slice(&bytes).unwrap();
        assert_eq!(frame.kind, "control");
        assert_eq!(frame.seq(), Some(12));
        assert_eq!(frame.live_event(), None);
        assert!(!frame.body.contains_key("event"));
        assert_eq!(frame.body["state"], "active");
        assert_eq!(frame.held_calls().unwrap(), calls);
        assert_eq!(frame.body.contains_key("held_calls"), !calls.is_empty());
        let decoded = decode_subscribe_event(&bytes).unwrap();
        assert_eq!(
            decoded,
            SubscribeEvent::Control {
                cursor: CursorWire::new(7, 0),
                unit
            }
        );
        let replay = encode_subscribe_control(
            7,
            0,
            match &decoded {
                SubscribeEvent::Control { unit, .. } => unit,
                _ => unreachable!(),
            },
        )
        .unwrap();
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), replay);
    }
}
