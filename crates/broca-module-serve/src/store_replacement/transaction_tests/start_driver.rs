use cortexkit_restore::run::RestoreRunReply;

use super::*;

pub(in crate::store_replacement) async fn drive(
    lock: &StateRootLock,
    at_ms: u64,
    keys: impl FnOnce(super::super::KeyRequirements) -> io::Result<PreparationKeys>,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    clock: impl Clock,
    mut answer: impl FnMut() -> CheckResult<RestoreRunReply>,
) -> CheckResult<()> {
    start_with(
        lock,
        at_ms,
        |required| std::future::ready(keys(required)),
        project,
        hook,
        clock,
        async |journal: &Journal| {
            journal
                .placement
                .confirm_start_typed(lock, &journal.original, &answer()?)
        },
    )
    .await
}
