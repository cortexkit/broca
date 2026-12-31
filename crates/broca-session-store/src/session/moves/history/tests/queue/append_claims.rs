use super::*;
use crate::record::ResultAppend;
use broca_protocol::ids::ToolCallId;

cipher_tests!(incoming_queue_does_not_share_a_tool_append_with_another_sender);

fn append(text: &str) -> Record {
    Record::ResultAppend(ResultAppend {
        run_id: "run".into(),
        tool_call_id: ToolCallId("call".into()),
        text: text.into(),
        notice: None,
        written_at_ms: None,
        send_id: Some("shared-send".into()),
        ride: None,
    })
}

fn receipt(id: &str, text: &str) -> Record {
    let mut delivery = placements::delivery("tool_result", Vec::new());
    delivery.submission_id = id.into();
    delivery.tool_call_id = Some(ToolCallId("call".into()));
    delivery.appended_text = Some(text.into());
    Record::Delivery(delivery)
}

fn sender(id: &str, name: &str) -> Record {
    let Record::QueuedSend(mut send) =
        send(id, Some("shared-send"), vec![text_message("queued text")])
    else {
        unreachable!()
    };
    send.receipt = Some(json!({"sender":name}).into());
    Record::QueuedSend(send)
}

fn incoming_queue_does_not_share_a_tool_append_with_another_sender(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let pending = fixture
            .extend(&seed, &[sender("submission", "original sender")])
            .await;
        let restored = fixture.extend(&pending, &[retract(false, None)]).await;
        let branch = fixture
            .extend(
                &pending,
                &[
                    sender("other-submission", "other sender"),
                    started("run"),
                    input("run", "original tool input"),
                    tool_turn("run", &["call"]),
                    reply("run", "call", "original result"),
                    append("payload"),
                ],
            )
            .await;

        let single = fixture
            .extend(&branch, &[receipt("submission", "payload"), ended("run")])
            .await;
        fixture
            .check(
                "unrelated pending submission with same send ID",
                &single,
                &restored,
                Preserved,
            )
            .await;
        for competitor_first in [false, true] {
            for same_append in [false, true] {
                let mut records = vec![receipt("submission", "payload")];
                let other = receipt(
                    "other-submission",
                    if same_append {
                        "payload"
                    } else {
                        "unrelated payload"
                    },
                );
                records.insert(usize::from(!competitor_first), other);
                if !same_append {
                    records.insert(0, append("unrelated payload"));
                }
                records.push(ended("run"));
                let arriving = fixture.extend(&branch, &records).await;
                fixture
                    .check(
                        "tool receipt claiming an append already claimed by another sender",
                        &arriving,
                        &restored,
                        if same_append { Different } else { Preserved },
                    )
                    .await;
            }
        }
    });
}
