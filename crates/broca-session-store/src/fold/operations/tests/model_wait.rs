use super::{ended, fold, start, step_end, Operations, Record};
use crate::codec::{Digest, Message as _};
use crate::record::{
    ModelChange, ModelChangePhase, ModelFollow, ModelMoment, ModelTiming, RunSettings,
    SessionRefresh,
};
use serde_json::json;

fn following() -> Record {
    let Record::RunStart(mut start) = start() else {
        unreachable!()
    };
    start.model_follow = Some(Box::new(ModelFollow { tier: None }));
    Record::RunStart(start)
}

fn choice(generation: u64, model: &str, from: Option<ModelMoment>) -> Record {
    Record::SessionRefresh(SessionRefresh {
        generation,
        policy: "immediately".into(),
        run_in_progress: true,
        applies_from_next_run: true,
        setup: vec![],
        manifest: None,
        selection: Some(json!({"provider":"p", "model":model})),
        refetch: vec![],
        system_note: None,
        accepted_at_ms: Some(50 + generation),
        model_timing: from.map(|from| ModelTiming {
            requested: from,
            basis: (from == ModelMoment::NextStep).then(|| "seen".into()),
            effective: from,
        }),
    })
}

#[test]
fn waiting_model_from_an_untimed_log_survives_either_checkpoint_cut() {
    let records = [
        following(),
        choice(1, "better", None),
        choice(2, "better", None),
    ];
    let full = fold(&records).unwrap();
    let waiting = full.run.as_ref().unwrap().model_wait.as_ref().unwrap();
    assert_eq!((waiting.from, waiting.since_ms), (ModelMoment::NextRun, 51));
    for cut in [1, 2, 3] {
        let mut read = Operations::decode(&fold(&records[..cut]).unwrap().encode()).unwrap();
        for record in &records[cut..] {
            read.apply(record).unwrap();
        }
        assert_eq!(read.run.unwrap().model_wait.as_ref(), Some(waiting));
    }
    assert!(!fold(&[start(), records[1].clone()])
        .unwrap()
        .model_wait_blocks_plan());
}

#[test]
fn waiting_model_is_replaced_withdrawn_and_cleared_on_end() {
    let mut ops = fold(&[
        following(),
        choice(1, "better", Some(ModelMoment::NextStep)),
    ])
    .unwrap();
    assert!(
        ops.model_wait_blocks_plan(),
        "the request boundary cannot swap yet"
    );
    ops.apply(&choice(2, "better", None)).unwrap();
    let wait = ops.run.as_ref().unwrap().model_wait.as_ref().unwrap();
    assert_eq!((wait.from, wait.since_ms), (ModelMoment::NextStep, 51));
    ops.apply(&choice(3, "different", None)).unwrap();
    let wait = ops.run.as_ref().unwrap().model_wait.as_ref().unwrap();
    assert_eq!((wait.from, wait.since_ms), (ModelMoment::NextRun, 53));
    ops.apply(&choice(4, "m", None)).unwrap();
    assert!(!ops.model_wait_blocks_plan());
    ops.apply(&choice(5, "better", None)).unwrap();
    ops.apply(&ended("r")).unwrap();
    assert!(!ops.model_wait_blocks_plan());
}

#[test]
fn waiting_model_ends_with_the_answer_of_the_chosen_model_and_not_before() {
    let Record::RunStart(old) = start() else {
        unreachable!()
    };
    let mut model = old.model;
    model.model_id = "better".into();
    let settings = RunSettings {
        model,
        setup: vec![],
        renderer_version: 1,
        render_identity: None,
        context_limit: None,
        service_tier: None,
        auth_selection: None,
        refusal_schedule: None,
        choices: None,
        admission_id: None,
        render_key: Digest([7; 32]),
    };
    let change = |phase, settings| {
        Record::ModelChange(Box::new(ModelChange {
            run_id: "r".into(),
            generation: 1,
            phase,
            step_id: 1,
            attempt: 0,
            at_ms: 60,
            question: None,
            settings,
            causes: vec![],
        }))
    };
    let mut sending = fold(&[
        following(),
        choice(1, "better", Some(ModelMoment::NextStep)),
        change(ModelChangePhase::Asked, None),
        change(ModelChangePhase::Sending, Some(Box::new(settings))),
    ])
    .unwrap();
    assert!(sending.model_wait_blocks_plan());

    let mut failed = sending.clone();
    let failure = change(ModelChangePhase::Failed, None);
    failed.apply(&failure).unwrap();
    failed.apply(&step_end(0, false)).unwrap();
    assert!(
        failed.model_wait_blocks_plan(),
        "the old model answered, so the choice waits on"
    );

    let mut other = sending.clone();
    other.apply(&choice(2, "different", None)).unwrap();
    other.apply(&change(ModelChangePhase::Done, None)).unwrap();
    assert!(
        other.model_wait_blocks_plan(),
        "a newer choice isn't the one that the run took"
    );

    let mut unsaid = sending.clone();
    unsaid.apply(&step_end(0, false)).unwrap();
    assert!(!unsaid.model_wait_blocks_plan());
    sending
        .apply(&change(ModelChangePhase::Done, None))
        .unwrap();
    assert!(!sending.model_wait_blocks_plan());
}

#[test]
fn waiting_model_checkpoint_opens_in_a_reader_that_does_not_know_field_44() {
    crate::message! {
        #[derive(Debug, Clone, PartialEq)]
        struct PreviousRun { 1 req run_id: String }
    }
    crate::message! {
        #[derive(Debug, Clone, PartialEq)]
        struct PreviousOperations { 1 opt run: PreviousRun }
    }
    let bytes = fold(&[following(), choice(1, "better", None)])
        .unwrap()
        .encode();
    assert_eq!(
        PreviousOperations::decode(&bytes)
            .unwrap()
            .run
            .unwrap()
            .run_id,
        "r"
    );
}
