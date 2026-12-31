use super::{
    authorization_read_checked, change_read_from_checked, ChangeRead, ServeError,
    SessionChangeError,
};
use crate::store_reads::{query, query::Query, PlanChangeRead, StoreReadReply};

fn check_reply_mismatch() -> ServeError {
    query::HeldCalls::check_reply(StoreReadReply::Baseline(Ok(None)))
        .expect_err("a Baseline reply does not answer a HeldCalls question")
}

fn word_wal(message: String) -> String {
    format!("cannot read the session's log: {message}")
}

fn assert_transient(got: Result<ChangeRead, SessionChangeError>, expected: String) {
    match got {
        Err(SessionChangeError::Transient(message)) => assert_eq!(message, expected),
        other => panic!("expected Transient({expected:?}), got {other:?}"),
    }
}

#[test]
fn plan_change_checked_layers_separate_mismatch_from_same_words_outer_error() {
    let mismatch = check_reply_mismatch();
    let ServeError::Open(bare, _) = &mismatch else {
        panic!("check_reply mismatch is ServeError::Open, got {mismatch:?}");
    };
    let bare = bare.clone();
    assert_ne!(word_wal(format!("{mismatch:?}")), bare);

    assert_transient(
        change_read_from_checked(Ok(Some(Err(mismatch.clone()))), word_wal),
        bare,
    );
    // The identical error in the outer slot is an ordinary read refusal, not a mismatch.
    assert_transient(
        change_read_from_checked(Err(mismatch.clone()), word_wal),
        word_wal(format!("{mismatch:?}")),
    );
    assert_transient(
        change_read_from_checked(Ok(Some(Ok(Err("fold broke".into())))), word_wal),
        word_wal("fold broke".into()),
    );
    let Ok(default_read) = change_read_from_checked(Ok(None), word_wal) else {
        panic!("a missing session is ChangeRead::default()");
    };
    assert!(default_read.first_run.is_none() && default_read.opener.is_none());
    let Ok(read) = change_read_from_checked(
        Ok(Some(Ok(Ok(PlanChangeRead(ChangeRead {
            opener: Some("op".into()),
            ..ChangeRead::default()
        }))))),
        word_wal,
    ) else {
        panic!("a matching Ok reply is Ok");
    };
    assert_eq!(read.opener.as_deref(), Some("op"));
}

#[test]
fn authorization_read_checked_layers_reword_only_non_mismatch_errors() {
    // Models read_error_after_retention once the session has been removed meanwhile.
    let removed = |error: ServeError| match error {
        ServeError::Open(..) => ServeError::UnknownSession,
        other => other,
    };
    let mismatch = check_reply_mismatch();
    let ServeError::Open(expected_message, expected_class) = &mismatch else {
        panic!("check_reply mismatch is ServeError::Open, got {mismatch:?}");
    };

    match authorization_read_checked(Ok(Some(Err(mismatch.clone()))), removed) {
        Some(Err(ServeError::Open(message, class))) => {
            assert_eq!(&message, expected_message);
            assert_eq!(&class, expected_class);
        }
        other => panic!("a mismatch must not be reclassified by retention, got {other:?}"),
    }
    assert!(matches!(
        authorization_read_checked(Err(mismatch.clone()), removed),
        Some(Err(ServeError::UnknownSession))
    ));
    assert!(matches!(
        authorization_read_checked(Ok(Some(Ok(Err(mismatch)))), removed),
        Some(Err(ServeError::UnknownSession))
    ));
    assert!(matches!(
        authorization_read_checked(
            Err(ServeError::Expired {
                expired_at_ms: 1234
            }),
            removed
        ),
        Some(Err(ServeError::Expired {
            expired_at_ms: 1234
        }))
    ));
    assert!(authorization_read_checked(Ok(None), removed).is_none());
    assert!(matches!(
        authorization_read_checked(Ok(Some(Ok(Ok(())))), removed),
        Some(Ok(()))
    ));
}
