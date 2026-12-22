//! When a call its provider can't answer yet is told as ended.

use super::super::intake::Intake;
use super::*;

/// A held call has no end, on any surface, for as long as its provider holds it: its hold is
/// not an answer. Its late answer ends it, at the time and with the size of that answer.
#[tokio::test]
async fn a_held_call_ends_with_its_late_answer() {
    let side = Side::scripted(
        Cipher::XChaCha20Poly1305,
        Script::new(
            &[("held", Answer::Held), ("fast", Answer::Text("quick"))],
            &[],
        ),
        vec![
            calls_step(&[("held", "read"), ("fast", "read")]),
            super::super::super::super::tests::text_step("last", "done"),
        ],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    live.ends(1).await;
    side.idle().await;
    let fast = ended("fast", 0, "ok", 5, None);
    let shown = side
        .shows(
            "the run waits for the held call",
            &[running("held"), fast.clone()],
            false,
        )
        .await;
    live.told(std::slice::from_ref(&fast), &shown);
    assert_eq!(side.updated().await, 0);

    let rig = Intake::new(&side).await;
    side.script().at(60);
    rig.tick().await;
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    live.run_end().await;
    let held = ended(
        "held",
        60,
        "ok",
        "late answer from event-1".len() as u64,
        None,
    );
    let calls = [held.clone(), fast.clone()];
    let shown = side.shows("the late answer came", &calls, true).await;
    live.told(&[fast, held], &shown);
    side.keeps_after_reopen_and_seal(Some(live), &calls).await;
    assert!(side.registry.stop_and_seal().await);
}

/// A call its provider hands back ends at once, with the interim content it was handed back
/// with. The provider's own answer comes later, as a notice, while the step's batch is still
/// open: it is another size and changes nothing about the call's end, which is told once.
#[tokio::test]
async fn a_handed_back_call_ends_once_with_its_interim_content() {
    let side = Side::scripted(
        Cipher::XChaCha20Poly1305,
        Script::new(
            &[
                ("back", Answer::Yielded("still building")),
                ("slow", Answer::Text("done slowly")),
            ],
            &["slow"],
        ),
        vec![
            calls_step(&[("back", "read"), ("slow", "read")]),
            super::super::super::super::tests::text_step("last", "done"),
        ],
    )
    .await;
    let mut live = Live::of(&side).await;
    side.send_planned(false).await;
    live.ends(1).await;
    let back = ended("back", 0, "ok", 14, None);
    let running_on = [back.clone(), running("slow")];
    let shown = side
        .shows("the call was handed back", &running_on, false)
        .await;
    live.told(std::slice::from_ref(&back), &shown);

    let rig = Intake::for_key(&side, shown.keys["back"].clone().unwrap()).await;
    side.script().at(60);
    rig.tick().await;
    assert_eq!(
        rig.delivery.calls.load(Ordering::SeqCst),
        1,
        "the provider's own answer reached the session as a notice"
    );
    side.shows("the notice is stored", &running_on, false).await;

    side.script().at(80);
    side.script().let_answer("slow");
    live.run_end().await;
    let requests = side.executor.provider.inner.calls();
    assert!(
        serde_json::to_string(&requests.last().unwrap().prompt)
            .unwrap()
            .contains("back finished: late answer"),
        "the model was shown the notice"
    );
    let slow = ended("slow", 80, "ok", 11, None);
    let calls = [back.clone(), slow.clone()];
    let shown = side.shows("the run ended", &calls, true).await;
    live.told(&[back, slow], &shown);
    side.keeps_after_reopen_and_seal(Some(live), &calls).await;
    assert!(side.registry.stop_and_seal().await);
}
