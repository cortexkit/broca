use super::*;
use broca_core::system_one_fact::UsageExportSegment;

const BASIS_KEYS: [&str; 3] = [
    "charge_basis",
    "charge_basis_mapping_version",
    "charge_basis_overrides",
];

#[test]
fn usage_reader_reopens_mixed_history_and_keeps_rows_on_stamped_replay() {
    let path = broca_test_support::scratch_root().join(format!(
        "broca-usage-reader-{}-{}.db",
        std::process::id(),
        test_fixture_nonce()
    ));
    let run = RunId("mixed-history".into());
    let (frames, attempts) = records_with_attempts(&run.0);
    let store = SqliteStore::open(&path).unwrap();
    store
        .emit_export_run_with_attempts(&frames, &run, &attempts)
        .unwrap();
    let old_page = store.read_export_page(None, 10).unwrap();
    assert_eq!(old_page.facts.len(), 4);
    let old_rows = export_fact_rows(&store.conn.lock().unwrap());
    // This writer stores none of the group. Rewrite three rows as older writers stored them, in
    // their own serializer's field order: a segment from before the override digest, a
    // stamped segment and a stamped attempt. The last attempt stays as this writer wrote it.
    let stamp_segment = |bytes: &[u8], digest: Option<&str>| {
        let mut fact: SpendSegment = serde_json::from_slice(bytes).unwrap();
        assert_eq!(fact.charge_basis, None);
        fact.charge_basis = Some(broca_core::ChargeBasis::MeteredApi);
        fact.charge_basis_mapping_version = Some(7);
        fact.charge_basis_overrides = digest.map(str::to_owned);
        serde_json::to_string(&fact).unwrap()
    };
    let mut attempt: broca_core::billing::attempt::AttemptFact =
        serde_json::from_slice(&old_rows[2].3).unwrap();
    assert_eq!(attempt.charge_basis, None);
    attempt.charge_basis = Some(broca_core::ChargeBasis::MeteredApi);
    attempt.charge_basis_mapping_version = Some(7);
    attempt.charge_basis_overrides = Some("none".into());
    for (row, stored, retired) in [
        (
            &old_rows[0],
            stamp_segment(&old_rows[0].3, None),
            &BASIS_KEYS[..2],
        ),
        (
            &old_rows[1],
            stamp_segment(&old_rows[1].3, Some("none")),
            &BASIS_KEYS[..],
        ),
        (
            &old_rows[2],
            serde_json::to_string(&attempt).unwrap(),
            &BASIS_KEYS[..],
        ),
    ] {
        assert_eq!(
            classify_collision(&stored, std::str::from_utf8(&row.3).unwrap()),
            CollisionKind::ChargeBasisRetired {
                retired: retired.iter().map(|key| (*key).to_string()).collect(),
                added: vec![],
            }
        );
        // The reverse direction: an older build that stamps re-deriving this writer's fact
        // finds only added keys.
        assert_eq!(
            classify_collision(std::str::from_utf8(&row.3).unwrap(), &stored),
            CollisionKind::SchemaEvolution
        );
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE export_facts SET segment_json=?2 WHERE export_seq=?1",
                rusqlite::params![row.0, stored],
            )
            .unwrap();
    }
    let mixed_rows = export_fact_rows(&store.conn.lock().unwrap());
    drop(store);

    let reopened = SqliteStore::open(&path).unwrap();
    let page = reopened.read_export_page(None, 10).unwrap();
    assert_eq!(page.next, old_page.next);
    assert_eq!(page.high_water, old_page.high_water);
    let legacy = page.facts[0].segment.as_session().unwrap();
    assert_eq!(
        legacy.charge_basis,
        Some(broca_core::ChargeBasis::MeteredApi)
    );
    assert_eq!(legacy.charge_basis_mapping_version, Some(7));
    assert_eq!(legacy.charge_basis_overrides, None);
    let stamped = page.facts[1].segment.as_session().unwrap();
    assert_eq!(
        (
            stamped.charge_basis,
            stamped.charge_basis_mapping_version,
            stamped.charge_basis_overrides.as_deref()
        ),
        (
            Some(broca_core::ChargeBasis::MeteredApi),
            Some(7),
            Some("none")
        )
    );
    let UsageExportSegment::Attempt(stamped) = &page.facts[2].segment else {
        panic!("expected a stamped attempt");
    };
    assert_eq!(**stamped, attempt);
    let UsageExportSegment::Attempt(unstamped) = &page.facts[3].segment else {
        panic!("expected an unstamped attempt");
    };
    assert_eq!(
        (
            unstamped.charge_basis,
            unstamped.charge_basis_mapping_version,
            &unstamped.charge_basis_overrides
        ),
        (None, None, &None)
    );
    assert_eq!(page.facts[3], old_page.facts[3]);

    reopened
        .emit_export_run_with_attempts(&frames, &run, &attempts)
        .unwrap();
    assert_eq!(export_fact_rows(&reopened.conn.lock().unwrap()), mixed_rows);
    assert_eq!(reopened.read_export_page(None, 10).unwrap(), page);
    drop(reopened);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn usage_reader_rejects_the_whole_export_page_on_every_read() {
    let store = SqliteStore::open_in_memory().unwrap();
    let run = RunId("partial-basis-group".into());
    let (frames, attempts) = records_with_attempts(&run.0);
    store
        .emit_export_run_with_attempts(&frames, &run, &attempts)
        .unwrap();
    let prefix = store.read_export_page(None, 1).unwrap();
    {
        // Leave the first two segments and the last attempt intact. The first attempt gets a
        // basis and version but no digest, which was valid for segments only.
        let conn = store.conn.lock().unwrap();
        let rows = export_fact_rows(&conn);
        let mut broken: Value = serde_json::from_slice(&rows[2].3).unwrap();
        assert_eq!(broken["kind"], "model_attempt");
        let object = broken.as_object_mut().unwrap();
        assert!(object.get(BASIS_KEYS[2]).is_none());
        object.insert(BASIS_KEYS[0].into(), "metered_api".into());
        object.insert(BASIS_KEYS[1].into(), 7.into());
        conn.execute(
            "UPDATE export_facts SET segment_json=?2 WHERE export_seq=?1",
            rusqlite::params![rows[2].0, broken.to_string()],
        )
        .unwrap();
    }
    let stored = export_fact_rows(&store.conn.lock().unwrap());
    for _ in 0..2 {
        let result = store.read_export_page(prefix.next.clone(), 10);
        assert!(
            matches!(result, Err(ExportError::Storage(ref error)) if error.contains("invalid charge basis field group")),
            "{result:?}"
        );
        assert_eq!(store.read_export_page(None, 1).unwrap(), prefix);
        assert_eq!(export_fact_rows(&store.conn.lock().unwrap()), stored);
    }
}
