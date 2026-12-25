//! Releasing a session that no send has started.

use super::*;
use crate::serve::{ServeHandler, SessionChangeError};
use broca_protocol::{BindPrincipal, SendScope};
use cortexkit_role_llm_runner::session_retention::{ReleaseExpect, ReleaseState};

const CLASS: StorageClass = StorageClass::Ordinary;

fn caller(id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: id.into(),
    }
}

async fn release(
    rig: &Rig,
    key: &BindIdentity,
    from: &str,
    expect: Option<ReleaseExpect>,
) -> Result<ReleaseState, SessionChangeError> {
    let from = caller(from);
    let scope = SendScope::Unstamped;
    let reply = rig
        .registry
        .session_release(key, Some(&from), &scope, expect);
    reply.await.map(|reply| reply.state)
}

/// It belongs to nobody and holds nothing, so whoever asks gets it deleted. A repeat finds
/// nothing, and the name can be used again.
#[tokio::test]
async fn a_session_that_nobody_started_is_released_by_any_caller() {
    let rig = Rig::new("release-unstarted", Duration::from_secs(600)).await;
    let key = rig.key("unstarted");
    for round in 0..2 {
        rig.seed_in(CLASS, &key, &[], false).await;
        let said = release(&rig, &key, "coordinator", None).await;
        assert_eq!(said.unwrap(), ReleaseState::deleted(), "{round}");
        assert_eq!(rig.runtime.class_of(&key).unwrap(), None);
        let said = release(&rig, &key, "somebody-else", None).await;
        assert_eq!(said.unwrap(), ReleaseState::absent(), "{round}");
    }
}

/// `expect` is compared for it as for every other session.
#[tokio::test]
async fn an_unstarted_session_is_released_only_at_the_expected_revision() {
    let rig = Rig::new("release-unstarted-expect", Duration::from_secs(600)).await;
    let key = rig.key("unstarted");
    rig.seed_in(CLASS, &key, &[], false).await;
    let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
    let current = crate::store_head::revision(&view);
    drop(view);
    let mut other = current.clone();
    other.incarnation = "another".into();
    let said = release(&rig, &key, "coordinator", Some(other)).await;
    // The refusal would carry the session's head, which can't say yet when it last changed.
    assert!(
        matches!(&said, Err(SessionChangeError::Transient(text))
            if text.contains("session_time_unknown")),
        "{said:?}"
    );
    assert_eq!(rig.runtime.class_of(&key).unwrap(), Some(CLASS));
    let said = release(&rig, &key, "coordinator", Some(current)).await;
    assert_eq!(said.unwrap(), ReleaseState::deleted());
}

/// A session that ran was started by somebody, also when its first send recorded no principal.
/// One that holds a message without any run is somebody's as well.
#[tokio::test]
async fn a_started_session_without_a_principal_stays_unowned() {
    let rig = Rig::new("release-unowned", Duration::from_secs(600)).await;
    let ran = [
        store_start("r1", None, STARTED_MS),
        store_end("r1", ENDED_MS),
        store_billed("r1"),
    ];
    let message = super::ledger_deadline::message(1, STARTED_MS, 10);
    for (name, records) in [("ran", &ran[..]), ("message", &message[..])] {
        let key = rig.key(name);
        rig.seed_in(CLASS, &key, records, false).await;
        let said = release(&rig, &key, "coordinator", None).await;
        assert!(
            matches!(&said, Err(SessionChangeError::Unsupported(text))
                if text.contains("the session's first send recorded no principal")),
            "{name}: {said:?}"
        );
        assert_eq!(rig.runtime.class_of(&key).unwrap(), Some(CLASS), "{name}");
    }
}
