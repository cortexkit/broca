use super::*;
use crate::spend_limit::FirstStepGrant;
use broca_records::record::AuthSelection;
use broca_session_store::record::AuthRefrozen;

#[test]
fn first_step_grant_keeps_recorded_usage_facts_byte_for_byte() {
    let unchanged = stored("cache-write-split");
    let parts = MemoryParts {
        parts: unchanged.parts,
    };
    let mut records: Vec<_> = unchanged
        .records
        .into_iter()
        .zip(1_u64..)
        .map(|(record, seq)| (seq, record))
        .collect();
    let start_index = records
        .iter()
        .position(|(_, record)| matches!(record, Record::RunStart(start) if start.run_id == "r1"))
        .unwrap();
    let Record::RunStart(start) = &mut records[start_index].1 else {
        unreachable!()
    };
    let selection = start
        .auth_selection
        .get_or_insert_with(
            || serde_json::json!({"credential_id": "apikey:example", "auth_method": "apikey"}),
        )
        .clone();
    records.insert(
        start_index + 1,
        (
            0,
            Record::AuthRefrozen(AuthRefrozen {
                replaces: None,
                run_id: "r1".into(),
                ts_ms: None,
                auth_selection: selection,
            }),
        ),
    );
    for (index, (seq, _)) in records.iter_mut().enumerate() {
        *seq = index as u64 + 1;
    }
    let bytes = |records: &[(u64, Record)]| {
        let usage = billing_records(records, "r1", &bind(), &parts).unwrap();
        let facts = broca_core::billing::compute_segments_for_run(
            &usage,
            &broca_protocol::RunId("r1".into()),
            "source",
        );
        assert!(!facts.is_empty());
        serde_json::to_vec(&facts).unwrap()
    };
    let expected = bytes(records.as_slice());
    let grant = FirstStepGrant {
        hold_id: "private-hold".into(),
        issuer: "private-owner".into(),
        first_step_nanos: 200,
        request_input_tokens: 70,
        service_tier: "fast".into(),
        cache_credential: Some("apikey:example".into()),
    };
    for (_, record) in &mut records[start_index..=start_index + 1] {
        let selection = match record {
            Record::RunStart(start) => start.auth_selection.as_mut().unwrap(),
            Record::AuthRefrozen(auth) => &mut auth.auth_selection,
            _ => unreachable!(),
        };
        let typed = |raw| serde_json::from_value::<AuthSelection>(raw).unwrap();
        let expected = typed(selection.clone());
        grant.store_in(selection);
        // The two records carry open JSON. The auth decoder reads the same sign-in as before.
        let decoded = Record::decode(record.kind(), &record.encode_body()).unwrap();
        let saved = match decoded {
            Record::RunStart(start) => start.auth_selection.unwrap(),
            Record::AuthRefrozen(auth) => auth.auth_selection,
            _ => unreachable!(),
        };
        assert_eq!(typed(saved.clone()), expected);
        assert!(FirstStepGrant::from_selection(&saved).is_some());
    }
    assert_eq!(bytes(records.as_slice()), expected);
}
