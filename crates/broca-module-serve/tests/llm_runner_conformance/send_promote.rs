//! The kit's cases of a queued send that is moved into the running turn (`send_promote`), against the
//! real program behind the real daemon.

use super::*;

/// The verdicts of the cases in the whole suite, as the other pin files spell them. A build that
/// can't hold a queue skips the cases.
pub(super) fn pins() -> impl Iterator<Item = &'static str> {
    let pins = include_str!("../golden/llm_runner_01069.applicability.txt").lines();
    pins.filter(|_| cfg!(all(debug_assertions, feature = "test-clock")))
}

/// What the cases need. The suite skips every other case that needs more.
pub(super) const CAPABILITIES: &[Capability] = &[
    Capability::SendPromote,
    Capability::Steer,
    Capability::Queue,
    Capability::TranscriptReads,
    Capability::RenderedModelInput,
    Capability::RunOps,
    Capability::HoldToolCalls,
    Capability::RunCancel,
    Capability::DeliveryOrder,
    Capability::SendStatus,
    Capability::Retract,
];

impl BrocaSubject {
    /// The folder in which a file named like a session holds that session's queue.
    pub(super) fn held_queues(&self) -> PathBuf {
        self.project_root.with_file_name("held-queues")
    }

    /// Holds the queue of a promotion case. Other cases of the kit ask for a held queue too. They
    /// get none, because their expected verdicts are the ones of a runner that can't hold one.
    pub(super) fn hold_queue(&self, session: &str) -> Result<bool, HarnessError> {
        if !session.contains("send_promote") {
            return Ok(false);
        }
        let folder = self.held_queues();
        std::fs::create_dir_all(&folder)
            .and_then(|()| std::fs::write(folder.join(session), []))
            .map_err(|error| HarnessError::new(error.to_string()))?;
        Ok(true)
    }

    /// The next time the session is asked about the queued send, it starts it.
    pub(super) fn release_queue(&self, session: &str) -> Result<(), HarnessError> {
        std::fs::remove_file(self.held_queues().join(session))
            .map_err(|error| HarnessError::new(error.to_string()))
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kits_promotion_cases_pass() {
    for (name, env_key) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        if !sibling_bin(name, env_key).exists() {
            assert!(!require_subc(), "{name} is missing");
            println!("SKIP: {name} is missing; BROCA_REQUIRE_SUBC=1 makes that a failure");
            return;
        }
    }
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");
    let scratch = broca_test_support::scratch_root()
        .join(format!("broca-kit-promotion-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    std::fs::create_dir_all(&scratch).unwrap();
    let mut subject = BrocaSubject::new(&scratch).await;
    subject.only_send_promote = true;
    subject.process_kills_disabled = true;
    let work_dir = scratch.join("suite");
    std::fs::create_dir_all(&work_dir).unwrap();
    let report = Box::pin(run_suite_with(&subject, &work_dir, SuiteOptions::new()))
        .await
        .expect("the suite set up");
    let of_promotion: Vec<_> = report
        .cases
        .iter()
        .filter(|case| case.case.starts_with("send_promote_"))
        .map(|case| (case.case, case.outcome.clone()))
        .collect();
    println!("{of_promotion:#?}");
    let passed: Vec<&str> = of_promotion
        .iter()
        .filter(|(_, outcome)| *outcome == CaseOutcome::Passed)
        .map(|(name, _)| *name)
        .collect();
    assert_eq!(
        passed,
        [
            "send_promote_active_next_step",
            "send_promote_turn_ended_first",
            "send_promote_run_ends_before_step",
            "send_promote_parked",
            "send_promote_sender_namespace",
            "send_promote_steer_admission",
            "send_promote_request_replay",
            "send_promote_requires_steer",
        ],
        "{of_promotion:#?}"
    );
    // The last one asks a runner that doesn't declare the group.
    assert_eq!(of_promotion.len(), passed.len() + 1, "{of_promotion:#?}");
    // Its services still have files open in the folder, which Windows then refuses to delete.
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}
