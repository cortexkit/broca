use broca_session_store::record::{ViewApplied, ViewRef};
use cortexkit_role_compaction::read::Role as EntryRole;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};

use super::decision::{append, begin, decision, remind, TOOL};
use super::replies::{batch, batch_end, intent, success};
use super::*;
use crate::answer_check::{Decision, Reason as End};

pub(super) fn reference(view: &View) -> ViewRef {
    ViewRef {
        version: view.version,
        checksum: view.checksum.to_string(),
    }
}

pub(super) fn view_record(previous: Option<&View>, view: &View) -> Record {
    let previous = previous.cloned().map(Into::into);
    crate::compaction::view_record(previous.as_ref(), &view.clone().into(), None).unwrap()
}

pub(super) fn applied(view: &View, step_id: u64) -> Record {
    Record::ViewApplied(ViewApplied {
        version: view.version,
        checksum: view.checksum.to_string(),
        step_id,
        head_kept: None,
    })
}

pub(super) async fn answer<B: SessionBackend>(
    session: &mut Session<B>,
    step: u64,
    under: Option<ViewRef>,
) {
    let ordinal = session.conversation.placed + 1;
    let mid = format!("answer-{step}");
    let mut start = step_start(step);
    start.mid = Some(mid.clone());
    let mut placed = facts(ordinal, &mid, Some(RUN), true);
    placed.generated_under = under.map(Into::into);
    let batch_id = format!("answer-batch-{step}");
    let id = "answer-id";
    append(
        session,
        &[
            Record::StepStart(start),
            assistant(step, vec![call(id, TOOL)], false),
            Record::EntryFacts(placed.into()),
            batch(step, &batch_id, &[id]),
            intent(&batch_id, id, &format!("writer:answer-{step}")),
        ],
    )
    .await;
    append(session, &success(&batch_id, id)).await;
    append(
        session,
        &[
            entry_facts(
                ordinal + 1,
                &format!("results-{step}"),
                Some(RUN),
                None,
                None,
            ),
            batch_end(&batch_id),
        ],
    )
    .await;
}

pub(super) async fn guard<B: SessionBackend>(session: &mut Session<B>) -> u64 {
    let ordinal = session.conversation.placed + 1;
    append(
        session,
        &[
            input(RUN, Role::User, Placement::BudgetNudge),
            entry_facts(ordinal, "guard", Some(RUN), None, None),
        ],
    )
    .await
}

pub(super) async fn assert_open_and_sealed(
    fixture: &Fixture,
    backend: &MemoryBackend,
    mut session: Session<&MemoryBackend>,
    cut: u64,
    accepted: Option<&View>,
    applied_view: Option<&View>,
    expected: Decision,
) {
    let before = (session.position(), session.next_seq());
    assert_eq!(decision(&session).await, expected);
    assert_eq!((session.position(), session.next_seq()), before);
    let mut carried = Vec::new();
    if let Some(view) = applied_view {
        carried.push(view_record(None, view));
        let Record::ViewApplied(mut applied) = applied(view, 1) else {
            unreachable!()
        };
        applied.head_kept = Some(true);
        carried.push(Record::ViewApplied(applied));
    }
    if let Some(view) = accepted.filter(|view| Some(*view) != applied_view) {
        carried.push(view_record(applied_view, view));
    }
    let carry = Carry {
        records: &carried,
        ..Carry::default()
    };
    let sealed = session.seal_carrying(Some(cut), &carry, 50).await.unwrap();
    assert!(sealed.ledger_records > 0 && sealed.transcript_records > 0);
    let reopened = fixture.view(backend.snapshot()).await;
    assert_eq!(decision(&reopened).await, expected);
    drop(reopened);
    assert!(matches!(
        session.cold(100, 1, &carry).await.unwrap(),
        Cold::Applied { .. }
    ));
    session.close().await.unwrap();
    let reopened = fixture.view(backend.snapshot()).await;
    assert_eq!(decision(&reopened).await, expected);
}

fn drop_person(version: u64) -> Edit {
    Edit::new(
        version,
        EditOp::Drop {
            mid: "person".into(),
            part: None,
        },
    )
}

#[tokio::test]
async fn recorded_view_keeps_or_shortens_an_entry_under_its_own_id() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for shortened in [false, true] {
            let fixture = Fixture::new(cipher);
            let backend = MemoryBackend::default();
            let mut session = fixture.create(&backend).await;
            begin(&mut session).await;
            let cut = guard(&mut session).await;
            let source = session.entries(1, 1).await.unwrap().pop().unwrap();
            let edit = shortened.then(|| {
                Edit::new(
                    1,
                    EditOp::Replace {
                        mid: "person".into(),
                        part: "0".into(),
                        field: "text".into(),
                        value: json!("short"),
                        expect: crate::entries::project(&source).unwrap().parts[0]
                            .digest
                            .clone(),
                    },
                )
            });
            let view = View::seal(1, edit.into_iter().collect());
            append(&mut session, &[view_record(None, &view), applied(&view, 1)]).await;
            answer(&mut session, 1, Some(reference(&view))).await;
            assert_open_and_sealed(
                &fixture,
                &backend,
                session,
                cut,
                Some(&view),
                Some(&view),
                Decision::End(End::Answered),
            )
            .await;
        }
    }
}

#[tokio::test]
async fn recorded_view_summary_is_not_the_original_entry() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for cut_instead_of_drop in [false, true] {
            let fixture = Fixture::new(cipher);
            let backend = MemoryBackend::default();
            let mut session = fixture.create(&backend).await;
            begin(&mut session).await;
            let cut = guard(&mut session).await;
            let remove = if cut_instead_of_drop {
                Edit::new(
                    1,
                    EditOp::Cut {
                        through: "person".into(),
                    },
                )
            } else {
                drop_person(1)
            };
            let view = View::seal(
                1,
                vec![
                    remove,
                    Edit::new(
                        1,
                        EditOp::Insert {
                            at: InsertAt::Start,
                            message: InsertedMessage::new(
                                "summary",
                                EntryRole::User,
                                vec!["same words".into()],
                            ),
                        },
                    ),
                ],
            );
            append(&mut session, &[view_record(None, &view), applied(&view, 1)]).await;
            answer(&mut session, 1, Some(reference(&view))).await;
            assert_open_and_sealed(
                &fixture,
                &backend,
                session,
                cut,
                Some(&view),
                Some(&view),
                remind(),
            )
            .await;
        }
    }
}

#[tokio::test]
async fn later_accepted_view_does_not_change_what_the_candidate_saw() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for earlier_cut in [false, true] {
            let fixture = Fixture::new(cipher);
            let backend = MemoryBackend::default();
            let mut session = fixture.create(&backend).await;
            begin(&mut session).await;
            let cut = guard(&mut session).await;
            let earlier = View::seal(
                1,
                if earlier_cut {
                    vec![drop_person(1)]
                } else {
                    Vec::new()
                },
            );
            let later = View::seal(
                2,
                if earlier_cut {
                    Vec::new()
                } else {
                    vec![drop_person(2)]
                },
            );
            append(
                &mut session,
                &[view_record(None, &earlier), applied(&earlier, 1)],
            )
            .await;
            answer(&mut session, 1, Some(reference(&earlier))).await;
            append(&mut session, &[view_record(Some(&earlier), &later)]).await;
            let expected = if earlier_cut {
                remind()
            } else {
                Decision::End(End::Answered)
            };
            assert_open_and_sealed(
                &fixture,
                &backend,
                session,
                cut,
                Some(&later),
                Some(&earlier),
                expected,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn missing_or_mismatched_view_is_unknown_unless_another_reply_proves_an_answer() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for missing in [false, true] {
            for other_shows in [false, true] {
                let fixture = Fixture::new(cipher);
                let backend = MemoryBackend::default();
                let mut session = fixture.create(&backend).await;
                begin(&mut session).await;
                let cut = guard(&mut session).await;
                let view = View::seal(1, vec![]);
                append(&mut session, &[view_record(None, &view), applied(&view, 1)]).await;
                if other_shows {
                    answer(&mut session, 1, Some(reference(&view))).await;
                }
                let mut reference = reference(&view);
                if missing {
                    reference.version += 1;
                } else {
                    reference.checksum = "wrong checksum".into();
                }
                answer(&mut session, 2, Some(reference)).await;
                let expected = Decision::End(if other_shows {
                    End::Answered
                } else {
                    End::UnknownVisibility
                });
                assert_open_and_sealed(
                    &fixture,
                    &backend,
                    session,
                    cut,
                    Some(&view),
                    Some(&view),
                    expected,
                )
                .await;
            }
        }
    }
}

async fn previous_view<B: SessionBackend>(session: &mut Session<B>) -> View {
    let view = View::seal(
        4,
        vec![Edit::new(
            4,
            EditOp::Drop {
                mid: "old".into(),
                part: None,
            },
        )],
    );
    append(
        session,
        &[
            start(PREVIOUS, true),
            input(PREVIOUS, Role::User, Placement::RunInput),
            entry_facts(1, "old", Some(PREVIOUS), None, None),
            input(PREVIOUS, Role::User, Placement::BudgetNudge),
            entry_facts(2, "old-tail", Some(PREVIOUS), None, None),
            view_record(None, &view),
            applied(&view, 1),
            end(PREVIOUS),
        ],
    )
    .await;
    view
}

#[tokio::test]
async fn inherited_view_shows_an_entry_placed_in_the_new_run_even_after_replacement() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        let inherited = previous_view(&mut session).await;
        begin(&mut session).await;
        let cut = guard(&mut session).await;
        answer(&mut session, 1, Some(reference(&inherited))).await;
        assert_eq!(decision(&session).await, Decision::End(End::Answered));
        let latest = View::seal(6, vec![drop_person(6)]);
        append(
            &mut session,
            &[view_record(Some(&inherited), &latest), applied(&latest, 2)],
        )
        .await;
        assert_open_and_sealed(
            &fixture,
            &backend,
            session,
            cut,
            Some(&latest),
            Some(&latest),
            Decision::End(End::Answered),
        )
        .await;
    }
}

#[tokio::test]
async fn a_seal_copy_does_not_make_an_inherited_view_a_later_view() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        let inherited = previous_view(&mut session).await;
        begin(&mut session).await;
        let cut = guard(&mut session).await;
        answer(&mut session, 1, Some(reference(&inherited))).await;
        assert_open_and_sealed(
            &fixture,
            &backend,
            session,
            cut,
            Some(&inherited),
            Some(&inherited),
            Decision::End(End::Answered),
        )
        .await;
    }
}

#[tokio::test]
async fn delta_projects_copied_edits_without_reading_a_base_from_an_older_run() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        let inherited = previous_view(&mut session).await;
        begin(&mut session).await;
        let cut = guard(&mut session).await;
        let mut edits = inherited.edits.clone();
        edits.push(drop_person(5));
        let intermediate = View::seal(5, edits.clone());
        let recorded = View::seal(6, edits);
        append(
            &mut session,
            &[
                view_record(Some(&inherited), &intermediate),
                view_record(Some(&intermediate), &recorded),
                applied(&recorded, 1),
            ],
        )
        .await;
        answer(&mut session, 1, Some(reference(&recorded))).await;
        assert_open_and_sealed(
            &fixture,
            &backend,
            session,
            cut,
            Some(&recorded),
            Some(&recorded),
            remind(),
        )
        .await;
    }
}

#[tokio::test]
async fn later_answer_without_the_entry_does_not_discard_an_earlier_answer() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        begin(&mut session).await;
        let cut = guard(&mut session).await;
        let shows = View::seal(1, vec![]);
        let hides = View::seal(2, vec![drop_person(2)]);
        append(
            &mut session,
            &[view_record(None, &shows), applied(&shows, 1)],
        )
        .await;
        answer(&mut session, 1, Some(reference(&shows))).await;
        append(
            &mut session,
            &[view_record(Some(&shows), &hides), applied(&hides, 2)],
        )
        .await;
        answer(&mut session, 2, Some(reference(&hides))).await;
        assert_open_and_sealed(
            &fixture,
            &backend,
            session,
            cut,
            Some(&hides),
            Some(&hides),
            Decision::End(End::Answered),
        )
        .await;
    }
}

#[tokio::test]
async fn a_reply_checksum_must_match_the_accepted_view_even_without_an_apply_record() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        begin(&mut session).await;
        let cut = guard(&mut session).await;
        let accepted = View::seal(1, vec![]);
        let claimed = View::seal(1, vec![drop_person(1)]);
        append(&mut session, &[view_record(None, &accepted)]).await;
        answer(&mut session, 1, Some(reference(&claimed))).await;
        assert_open_and_sealed(
            &fixture,
            &backend,
            session,
            cut,
            Some(&accepted),
            None,
            Decision::End(End::UnknownVisibility),
        )
        .await;
    }
}

#[tokio::test]
async fn a_view_accepted_earlier_in_the_same_run_cannot_hide_a_later_message() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        begin(&mut session).await;
        append(
            &mut session,
            &[
                input(RUN, Role::User, Placement::BudgetNudge),
                entry_facts(2, "before-view", Some(RUN), None, None),
            ],
        )
        .await;
        let view = View::seal(1, vec![drop_person(1)]);
        append(&mut session, &[view_record(None, &view)]).await;
        let receipt = append(&mut session, &[steer(Some(principal(PERSON)), None)]).await;
        append(
            &mut session,
            &[
                linked_input(Placement::Steer, Some(receipt), None),
                entry_facts(3, "later-person", Some(RUN), Some(PERSON), None),
            ],
        )
        .await;
        let cut = guard(&mut session).await;
        append(&mut session, &[applied(&view, 1)]).await;
        answer(&mut session, 1, Some(reference(&view))).await;
        assert_open_and_sealed(
            &fixture,
            &backend,
            session,
            cut,
            Some(&view),
            Some(&view),
            Decision::End(End::Answered),
        )
        .await;
    }
}

#[tokio::test]
async fn a_view_with_matching_identity_but_damaged_edits_cannot_prove_an_answer() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = Fixture::new(cipher);
        let backend = MemoryBackend::default();
        let mut session = fixture.create(&backend).await;
        begin(&mut session).await;
        let cut = guard(&mut session).await;
        let original = View::seal(1, vec![drop_person(1)]);
        let mut damaged = View::seal(1, vec![]);
        damaged.checksum.clone_from(&original.checksum);
        // The reply and both ledger records agree on the identity. Only rebuilding the edits
        // detects that the body no longer belongs to that checksum.
        append(
            &mut session,
            &[view_record(None, &damaged), applied(&original, 1)],
        )
        .await;
        answer(&mut session, 1, Some(reference(&original))).await;
        assert_open_and_sealed(
            &fixture,
            &backend,
            session,
            cut,
            Some(&damaged),
            Some(&damaged),
            Decision::End(End::UnknownVisibility),
        )
        .await;
    }
}
