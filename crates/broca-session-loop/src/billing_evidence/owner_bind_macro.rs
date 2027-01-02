/// Record owner-bind evidence in debug test-hook builds only.
#[doc(hidden)]
#[macro_export]
macro_rules! note_owner_bind {
    ($stage:expr, $detail:expr $(,)?) => {{
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        $crate::billing_evidence::owner_bind($stage, &$detail);
        #[cfg(not(all(debug_assertions, feature = "test-hooks")))]
        let _ = || {
            // Borrow the arguments without evaluating expressions just for evidence.
            let _ = (&$stage, &$detail);
        };
    }};
}
