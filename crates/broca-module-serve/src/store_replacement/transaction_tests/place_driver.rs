use super::*;

pub(in crate::store_replacement) async fn drive(
    call: &Call,
    at_ms: u64,
    space: impl FnOnce(u64) -> CheckResult<()>,
    hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    answers: impl FnMut() -> CheckResult<RestoreRunReply>,
) -> CheckResult<()> {
    let mut answers = answers;
    place_with_answers(call, at_ms, space, hook, || std::future::ready(answers())).await
}
