//! The file with the whole text of a result that was cut.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime};

use cortexkit_role_llm_runner::saved_output::{file_name, folder, KEEP};

use super::*;
use crate::saved_output::OutputFolder;

/// A data folder of its own, removed at the end.
struct Data(PathBuf);

impl Data {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!(
            "core-saved-output-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = broca_test_support::scratch_root().join(name);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn outputs(&self) -> OutputFolder {
        OutputFolder::new(&self.0).unwrap()
    }

    fn saver(&self) -> OutputSaver {
        self.outputs().for_route("broca", "session")
    }

    fn folder(&self, harness: &str, session: &str) -> PathBuf {
        folder(&self.0, "broca", harness, session).unwrap()
    }

    /// Where the file of the call that [`settle_with`] makes belongs.
    fn file(&self) -> PathBuf {
        self.folder("broca", "session").join(file_name("lineage:1"))
    }

    fn is_empty(&self) -> bool {
        std::fs::read_dir(&self.0).unwrap().next().is_none()
    }

    /// `result` through the hooks `scripts`, with its whole text saved here.
    async fn settle(&self, result: impl Into<UncutResult>, scripts: &[Script]) -> SettledResult {
        let plan = plan(scripts.len(), "pass");
        let saver = self.saver();
        settle_with(result, &plan, scripts, Some(&saver)).await.0
    }
}

impl Drop for Data {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The note that names `file`, as it is written now.
fn note(cut: &ResultCut, file: &Path, long_lines: bool) -> String {
    let until = SystemTime::now() + KEEP;
    tool_result_limit::cut_note_saved(cut, file.to_str().unwrap(), until, long_lines)
}

#[tokio::test]
async fn a_cut_result_names_the_file_with_its_whole_text() {
    let data = Data::new();
    let whole = "line\n".repeat(2_500);
    let cut = ResultCut::new(500, 2_500);
    // With a hook that changes nothing the result is the same as without one.
    for scripts in [&[] as &[Script], &[change_nothing]] {
        let settled = data.settle(text(whole.clone()), scripts).await;
        assert_eq!(std::fs::read_to_string(data.file()).unwrap(), whole);
        assert_eq!(settled.result.cut, Some(cut));
        let note = note(&cut, &data.file(), false);
        assert_eq!(
            settled.result.output.model_text(),
            "line\n".repeat(2_000) + &note
        );
    }
    let settled = data.settle(text("x".repeat(LIMIT + 1)), &[]).await;
    let note = note(&ResultCut::new(0, 1), &data.file(), true);
    assert!(settled.result.output.model_text().ends_with(&note));
}

#[cfg(unix)]
#[tokio::test]
async fn a_saved_output_is_closed_to_other_accounts() {
    use std::os::unix::fs::PermissionsExt;
    let data = Data::new();
    data.settle(text("line\n".repeat(2_500)), &[]).await;
    let file = data.file();
    let modes = file.ancestors().take(4).map(|path| {
        let mode = std::fs::metadata(path).unwrap().permissions().mode();
        mode & 0o777
    });
    assert_eq!(modes.collect::<Vec<_>>(), [0o600, 0o700, 0o700, 0o700]);
}

#[tokio::test]
async fn the_file_holds_the_text_as_the_hooks_left_it() {
    let data = Data::new();
    let settled = data
        .settle(text(key_across_the_limit()), &[hide_key, add_line])
        .await;
    let hidden = key_across_the_limit().replace(KEY, MASK);
    let saved = std::fs::read_to_string(data.file()).unwrap();
    assert_eq!(saved, format!("first\n{hidden} added line"));
    let shown = settled.result.output.model_text();
    assert!(shown.starts_with("first\nxx") && shown.contains(" added line\n[The runner cut"));
    assert!(shown.ends_with(&note(&settled.result.cut.unwrap(), &data.file(), true)));
}

/// Parts keep their pictures, and the note that names the file is the last part.
#[tokio::test]
async fn a_result_with_pictures_saves_its_texts_alone() {
    let data = Data::new();
    let result = parts(vec![part("a".repeat(LIMIT)), picture(), part("b")]);
    let settled = data.settle(result, &[]).await;
    let whole = std::fs::read_to_string(data.file()).unwrap();
    assert_eq!(whole, format!("{}\nb", "a".repeat(LIMIT)));
    let note = note(&settled.result.cut.unwrap(), &data.file(), true);
    assert_eq!(
        settled.result.output,
        ToolOutput::Parts {
            parts: vec![
                part("a".repeat(LIMIT)),
                picture(),
                part(format!("\n{note}"))
            ],
        }
    );
}

/// The runner's words about files can stand after the cut's note, and a refusal keeps its code
/// beside the text: the note is changed where it stands.
#[tokio::test]
async fn the_note_changes_where_it_stands() {
    let data = Data::new();
    let cut = ResultCut::new(0, 1);
    let old = tool_result_limit::cut_note(&cut);
    let kept = "x".repeat(LIMIT);
    let stored = ToolResult {
        cut: Some(cut),
        output: ToolOutput::error(format!("{kept}\n{old}\n[a file not shown]")),
        provider_error_code: Some("busy".into()),
        is_error: true,
        ..text("")
    };
    let whole = ToolResult {
        output: ToolOutput::error(format!("{kept}x\n[a file not shown]")),
        cut: None,
        ..stored.clone()
    };
    let answer = UncutResult::over_limits(whole, stored);
    let settled = data.settle(answer, &[]).await;
    let note = note(&cut, &data.file(), true);
    assert_eq!(
        settled.result.output,
        ToolOutput::error(format!("{kept}\n{note}\n[a file not shown]"))
    );
    assert_eq!(settled.result.provider_error_code.as_deref(), Some("busy"));
}

/// No file, and exactly the result that a runner without saved outputs gives.
#[tokio::test]
async fn no_file_holds_text_that_was_not_cut_or_that_a_hook_did_not_see() {
    let over_the_bound = "z\n".repeat(750_000);
    let cases: [(ToolResult, &[Script]); 5] = [
        (text("short"), &[]),
        (text("line\n".repeat(2_000)), &[change_nothing]),
        // The end went before the hook saw the text.
        (text(over_the_bound.clone()), &[change_nothing]),
        // The second hook isn't asked, because the first added too much.
        (
            text("line\n".repeat(2_500)),
            &[add_too_much, change_nothing],
        ),
        // An older version cut the answer, and what it cut off is gone.
        (
            without_hooks(text("line\n".repeat(2_500))).await,
            &[add_line],
        ),
    ];
    for (at, (result, scripts)) in cases.into_iter().enumerate() {
        let data = Data::new();
        let settled = data.settle(result.clone(), scripts).await;
        assert!(data.is_empty(), "case {at}");
        let plain = settle(result, "pass", scripts).await.0;
        assert_eq!(settled.result, plain.result, "case {at}");
    }
    // Without a hook there is nobody who could have missed the end.
    let data = Data::new();
    data.settle(text(over_the_bound.clone()), &[]).await;
    assert!(std::fs::read_to_string(data.file()).unwrap() == over_the_bound);
}

/// An answer that an older version cut before it was saved has no whole text any more. When a hook
/// makes it so long that it is cut again, no file may promise one.
#[tokio::test]
async fn an_answer_whose_end_is_gone_names_no_file_when_it_is_cut_again() {
    const LONGER: Script =
        |_| Ok(json!([{"op": "replace", "block": 0, "value": "word\n".repeat(2_100)}]));
    let saved = without_hooks(text("line\n".repeat(2_500))).await;
    let gone = saved.cut.unwrap();
    let data = Data::new();
    let settled = data.settle(saved, &[LONGER]).await;
    let all = ResultCut::new(gone.lines_omitted + 100, gone.bytes_omitted + 500);
    assert_eq!(settled.result.cut, Some(all));
    let plain = "word\n".repeat(2_000) + &tool_result_limit::cut_note(&all);
    assert_eq!(settled.result.output.model_text(), plain);
    assert!(data.is_empty());
}

/// Under `pass` an absent hook counts as none: the chat gets the text, and so does the file.
#[tokio::test]
async fn a_hook_that_does_not_answer_under_pass_keeps_no_text_from_the_file() {
    let data = Data::new();
    let whole = "line\n".repeat(2_500);
    let settled = data.settle(text(whole.clone()), &[unavailable]).await;
    assert_eq!(settled.hooks.unwrap().unavailable.unwrap(), ["p0"]);
    assert_eq!(std::fs::read_to_string(data.file()).unwrap(), whole);
    let note = note(&settled.result.cut.unwrap(), &data.file(), false);
    assert!(settled.result.output.model_text().ends_with(&note));
}

#[tokio::test]
async fn a_withheld_result_leaves_no_file() {
    let data = Data::new();
    let (plan, saver) = (plan(1, "refuse"), data.saver());
    let result = text(key_across_the_limit());
    let (settled, _) = settle_with(result, &plan, &[unavailable], Some(&saver)).await;
    assert_eq!(settled.reason.as_deref(), Some("post_tool_unavailable"));
    assert!(data.is_empty());
}

/// When no file can be written, as on a full disk, the result goes on with the note that names
/// none.
#[tokio::test]
async fn a_result_whose_text_cannot_be_saved_goes_on_without_a_file() {
    let data = Data::new();
    std::fs::write(data.0.join("tool-outputs"), "in the way").unwrap();
    let whole = text("line\n".repeat(2_500));
    for scripts in [&[] as &[Script], &[add_line]] {
        let settled = data.settle(whole.clone(), scripts).await;
        let plain = settle(whole.clone(), "pass", scripts).await.0;
        assert_eq!(settled.result, plain.result);
    }
}

/// The same call again, as after a crash between the file and the stored result.
#[tokio::test]
async fn a_repeated_call_replaces_its_own_file() {
    let data = Data::new();
    data.settle(text("old\n".repeat(2_500)), &[]).await;
    data.settle(text("new\n".repeat(2_500)), &[]).await;
    let files = std::fs::read_dir(data.file().parent().unwrap()).unwrap();
    assert_eq!(files.count(), 1);
    let saved = std::fs::read_to_string(data.file()).unwrap();
    assert_eq!(saved, "new\n".repeat(2_500));
}

#[tokio::test]
async fn a_deleted_chat_takes_its_files_with_it() {
    let data = Data::new();
    let saved = |harness: &str, session: &str| {
        let folder = data.folder(harness, session);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join(file_name("call")), "text").unwrap();
        folder
    };
    // The tool's route carries one of these harnesses, whichever the chat has.
    let own = ["opencode", "broca", "runner"].map(|harness| saved(harness, "session"));
    let others = [saved("broca", "another"), saved("pi", "session")];
    data.outputs()
        .forget(&BindIdentity::new("/project", "opencode", "session"));
    assert!(own.iter().all(|folder| !folder.exists()), "{own:?}");
    assert!(others.iter().all(|folder| folder.exists()));
}

#[tokio::test]
async fn files_go_after_seven_days() {
    let data = Data::new();
    data.settle(text("line\n".repeat(2_500)), &[]).await;
    let almost = SystemTime::now() + KEEP - Duration::from_secs(60);
    data.outputs().clean(almost);
    assert!(data.file().exists());
    data.outputs().clean(almost + Duration::from_secs(120));
    assert!(!data.file().exists());
}

#[test]
fn a_chat_that_keeps_nothing_gets_no_files() {
    use crate::saved_output::may_save;
    let policy = |keep: Value| json!({"keep": keep, "archive_after_days": 0, "backup": false, "request_dumps": false});
    assert!(may_save(None));
    assert!(may_save(Some(&policy(json!("forever")))));
    assert!(may_save(Some(&policy(json!({"days": 3})))));
    assert!(!may_save(Some(&policy(json!("none")))));
    assert!(!may_save(Some(&policy(json!("a word of a later version")))));
}
