use super::*;

pub(in crate::store_replacement) async fn drive(
    call: &Call,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    answer: CheckResult<RestoreRunReply>,
) -> CheckResult<()> {
    with_answer(Mode::Immediate, call, project, hook, async || answer)
        .await
        .map(drop)
}
