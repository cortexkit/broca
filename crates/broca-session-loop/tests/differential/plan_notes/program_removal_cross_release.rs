use super::*;

fn fixture(file: &str) -> (Record, Record) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/program-removal")
        .join(file);
    let value: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let records = value["records"].as_array().unwrap();
    let read = |kind| {
        let hex = records
            .iter()
            .find(|record| record["kind"] == kind)
            .expect("the fixture contains both a delivery and a run-start apply")["body"]
            .as_str()
            .unwrap();
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect::<Vec<_>>();
        Record::decode(kind, &bytes).expect("the cross-release record decodes")
    };
    (read(109), read(104))
}

#[tokio::test]
async fn program_removal_cross_release() {
    for (name, moved, wording) in [
        ("a-legacy.json", false, READ_PLAIN),
        ("simulated-b.json", true, READ_MOVED),
        ("b-recorded.json", true, READ_MOVED),
    ] {
        let (notes, applied) = fixture(name);
        let Record::PlanNotes(delivery) = &notes else {
            unreachable!()
        };
        let Record::RefreshApplied(apply) = &applied else {
            unreachable!()
        };
        let generation = apply.generation;
        let mut before = scenario(&["read", "find"]);
        // The captured delivery follows earlier turns. Seed a user entry at its recorded
        // ordinal without changing the note or any of its persisted fields.
        let anchor = usize::try_from(delivery.anchor).unwrap();
        before
            .input
            .splice(0..0, (1..anchor).map(|_| user("Earlier input")));
        let seed = new_source(&before, None, before.steps.clone()).await;
        let mut cut = before_first_request(&seed, "r1");
        append_recorded(&mut cut, vec![notes]).await;
        let plane = Spy::new(StubToolPlane::new().with_canned_text("find", "found"));
        let resumed = Box::pin(new_source_with_plane(
            &before,
            Some(cut),
            batch(&["read", "find"]),
            &plane,
        ))
        .await;
        assert_removal(&resumed, "read", wording);
        assert_direct_calls(&resumed, &plane, &["find"]);
        assert!(resumed.outcome.requests[0]
            .prompt
            .iter()
            .any(|message| text_of(message) == wording));

        let pending_start = conservative::refresh(seed, generation);
        let after = scenario(&["find", "codemode"]);
        let seeded = FRESH_RUN
            .scope(
                "applied",
                Box::pin(new_source(&after, Some(pending_start), after.steps.clone())),
            )
            .await;
        let mut cut = before_first_request(&seeded, "applied");
        append_recorded(&mut cut, vec![applied]).await;
        let plane = Spy::new(StubToolPlane::new().with_canned_text("find", "found"));
        let resumed = Box::pin(new_source_with_plane(
            &after,
            Some(cut),
            batch(&["read", "find"]),
            &plane,
        ))
        .await;
        if moved {
            assert_removal(&resumed, "read", READ_MOVED);
        } else {
            assert_unknown(&resumed, "read");
        }
        assert_direct_calls(&resumed, &plane, &["find"]);
    }
}
