use super::*;

/// A sealed part has six old numbers between two known checkpoints, but only three rows
/// survive there. The next known row starts with the checkpoint, not a recount.
#[test]
fn lost_numbers_between_known_checkpoints() {
    on_a_large_stack("lost_numbers_between_known_checkpoints", || async {
        let mut chat = chat(vec![
            text_step("next-1", "Yes."),
            tool_step("next-2"),
            text_step("next-3", "Finished."),
        ])
        .await;
        let previous = &chat.parts[1].part;
        let base = previous.through.tag_checkpoint;
        let first = previous.through.ordinal + 1;
        let mut rows = chat::plain(first, base, 5, 5);
        for row in &mut rows[0].rows[1..4] {
            row.facts.tag_base = base + 1;
            row.facts.imported_display = Some(Box::new(broca_protocol::json::Json::from_value(
                &json!({"numbers_unknown": true}),
            )));
        }
        // A known hole after the gap is not another lost number.
        let last = &mut rows[0].rows[4].facts;
        last.tag_base = base + 7;
        last.imported_display = Some(Box::new(broca_protocol::json::Json::from_value(
            &json!({"part_numbers": [base + 9]}),
        )));
        let gap = chat::archive(&chat.archives(), "middle", previous, rows).await;
        assert_eq!(gap.part.through.tag_checkpoint, base + 9);
        chat.parts[2] = gap;
        chat.side.key = chat::continuing(&chat.side, &chat.parts, "after-gap").await;
        super::super::tag_map_tests::note_a_tool(&chat.side, ["k1", "kq", "k2"]).await;
        closed(&chat.side).await;
        let (side, key) = (&chat.side, &chat.side.key);
        let call = read_one(side, key, first + 8).await;
        let call = call["tool_times"][0]["call_key"].as_str().unwrap();
        for (number, ordinal) in [(1, first), (9, first + 4), (10, first + 5)] {
            let answer = named::tag_read(side, key, base + number, call, true)
                .await
                .unwrap();
            assert_eq!(answer["entry"]["ordinal"], ordinal);
        }
        for n in 2..=7 {
            let refusal = named::tag_read(side, key, base + n, call, true)
                .await
                .unwrap_err();
            assert_eq!(named::code(&refusal), "unknown_tag");
            assert!(
                matches!(
                    refusal,
                    ServeError::TagReadRefused {
                        cause: Some("numbers_unknown"),
                        ..
                    }
                ),
                "{refusal:?}"
            );
        }
        for n in [8, 100] {
            let missing = named::tag_read(side, key, base + n, call, true)
                .await
                .unwrap_err();
            assert_eq!(named::code(&missing), "unknown_tag");
            assert!(matches!(
                missing,
                ServeError::TagReadRefused { cause: None, .. }
            ));
        }
        let page = json!({"by":"after", "after_ordinal": first - 1, "limit":5});
        assert!(PROVIDES.get().is_empty());
        let refused = entries_as_declared(side, key, page.clone())
            .await
            .unwrap_err();
        assert_eq!(refused["code"], "numbers_unknown");
        assert!(refused.get("detail").is_none());
        let all = entries(side, key, page).await.unwrap();
        let found = all["entries"].as_array().unwrap();
        assert_eq!(found.len(), 5);
        for row in &found[1..4] {
            assert_eq!(row["numbers_unknown"], true);
            assert!(row["parts"][0].get("tag").is_none());
        }
        let known = entries(
            side,
            key,
            json!({"by":"tags", "tags":[base+1,base+8,base+9]}),
        )
        .await
        .unwrap();
        assert_eq!(
            by_number(&known, "entries")
                .into_iter()
                .map(|(ordinal, _)| ordinal)
                .collect::<Vec<_>>(),
            [first, first + 4]
        );
        let mixed = entries(
            side,
            key,
            json!({"by":"tags", "tags":[base+1,base+2,base+5,base+8,base+9]}),
        )
        .await;
        let refused = mixed.expect_err("a query spanning lost tags must not return a partial list");
        assert_eq!(refused["code"], "numbers_unknown");
        assert_eq!(refused["detail"], json!({"tags": [base+2, base+5]}));
    });
}
