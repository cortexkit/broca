use super::{request_shape, run_start_rides};
use broca_protocol::{
    CallOptions, ContentBlock, Message, Role, ToolCallId, ToolOutput, ToolResult,
};
use broca_provider::{
    families::{
        openai_chat::{appended_endings_after, OpenAiChat},
        openai_chat_frozen_config,
    },
    wire::WireFamily,
};

fn text(role: Role, text: &str) -> Message {
    Message::new(role, vec![ContentBlock::Text { text: text.into() }])
}

fn result(id: &str) -> Message {
    Message::new(
        Role::Tool,
        vec![ContentBlock::ToolResult(ToolResult {
            tool_call_id: ToolCallId(id.into()),
            output: ToolOutput::Text {
                text: "result".into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        })],
    )
}

#[tokio::test]
async fn chat_append_skips_joined_render_without_changing_the_seam_verdict() {
    let frozen = openai_chat_frozen_config("gpt-4.1");
    let render = |opts: &CallOptions| OpenAiChat.render(&frozen.for_step(opts), opts);
    let shape = |bytes: &[u8]| request_shape::from_body(frozen.family_id, bytes).unwrap();
    for ending_turns in [18, 19] {
        let mut history = vec![text(Role::User, "first"), text(Role::Assistant, "old")];
        history.extend((0..ending_turns).map(|_| text(Role::User, "ending")));
        history.push(result("history"));
        let previous = shape(&render(&CallOptions::new(history.clone())));
        history[1] = text(Role::Assistant, "edited");
        let candidate_opts = CallOptions::new(history);
        let plain_bytes = render(&candidate_opts);
        let candidate = shape(&plain_bytes);
        for extra_user in [false, true] {
            let mut input = vec![Message::new(Role::Tool, Vec::new()), result("new")];
            if extra_user {
                input.push(text(Role::User, "new user ending"));
            }
            let mut joined_opts = candidate_opts.clone();
            joined_opts.prompt.extend_from_slice(&input);
            let joined_bytes = render(&joined_opts);
            let joined = shape(&joined_bytes);
            let full_render = run_start_rides(
                &previous,
                &candidate,
                &input,
                (),
                |_, _| None,
                |_| async { Ok(joined.endings) },
            )
            .await
            .unwrap();
            let skipped = run_start_rides(
                &previous,
                &candidate,
                &input,
                &candidate_opts,
                |opts, change| appended_endings_after(&frozen, opts, &input, &candidate, change),
                |_| async { panic!("a text-only Chat append need not render the joined request") },
            )
            .await
            .unwrap();
            assert_eq!(skipped, full_render);
            assert_eq!(skipped, ending_turns + 1 + usize::from(extra_user) >= 20);
            assert_eq!(render(&candidate_opts), plain_bytes);
            assert_eq!(render(&joined_opts), joined_bytes);
        }
    }
}

#[test]
fn chat_append_bounds_leave_body_fit_checks_to_the_full_render() {
    let frozen = openai_chat_frozen_config("gpt-4.1");
    let mut opts = CallOptions::new(vec![
        text(Role::User, "first"),
        text(Role::Assistant, "old"),
    ]);
    let shape = |opts: &CallOptions| {
        request_shape::from_body(frozen.family_id, &OpenAiChat.render(&frozen, opts)).unwrap()
    };
    let previous = shape(&opts);
    opts.prompt[1] = text(Role::Assistant, "edited");
    let candidate = shape(&opts);
    let input = [text(Role::User, "input")];
    opts.media_fit = broca_protocol::media_limits::Fit::Check;
    assert_eq!(
        appended_endings_after(
            &frozen,
            &opts,
            &input,
            &candidate,
            &previous.difference(&candidate).unwrap()
        ),
        None
    );
}
