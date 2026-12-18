//! Host discovery is admission-only; resumed episodes use recorded identity, even absence.

use broca_protocol::BindIdentity;
use broca_provider::chatgpt_wire::{ChatgptWire, ChatgptWireProfile};
use broca_provider::spec::WireFamilyId;

/// Resolve the policy before constructing the provider. The lazy factory must never run on
/// resume: a different host or process must not replace the episode's original identity.
pub fn for_episode(
    family: Option<WireFamilyId>,
    recorded_config: Option<&serde_json::Value>,
    fresh: impl FnOnce() -> Result<ChatgptWire, String>,
) -> Result<Option<ChatgptWire>, String> {
    if let Some(config) = recorded_config {
        return config
            .get("chatgpt_wire")
            .filter(|value| !value.is_null())
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|error| format!("invalid recorded ChatGPT wire profile: {error}"));
    }
    if family != Some(WireFamilyId::OpenAiResponsesChatgpt) {
        return Ok(None);
    }
    fresh().map(Some)
}

pub fn fresh(
    install_id: &str,
    session: &BindIdentity,
    turn_id: &str,
    admitted_at_ms: u64,
) -> Result<ChatgptWire, String> {
    let os = os_info::get();
    let terminal = terminal_user_agent(&|name| std::env::var(name).ok());
    let user_agent = format!(
        "{}/{} ({} {}; {}) {}",
        ChatgptWire::ORIGINATOR,
        ChatgptWire::VERSION,
        os.os_type(),
        os.version(),
        os.architecture().unwrap_or("unknown"),
        terminal
    )
    .chars()
    .map(|c| if matches!(c, ' '..='~') { c } else { '_' })
    .collect();
    let bind = serde_json::to_string(session).map_err(|error| error.to_string())?;
    let thread_id = ChatgptWire::scoped_id("chatgpt-thread", &bind);
    Ok(ChatgptWire {
        profile: ChatgptWireProfile::Codex0179,
        user_agent,
        originator: ChatgptWire::ORIGINATOR.into(),
        session_id: session.session.as_str().to_string(),
        // Codex 0.163 names a context window `{thread_id}:{window_number}` and keeps it when a
        // conversation resumes in a new process (`Session::current_window_from_state`). The
        // number moves only when Codex compacts its own history, which broca never does, so a
        // session keeps window 0 across broca restarts as a Codex conversation keeps its window.
        window_id: format!("{thread_id}:0"),
        thread_id,
        // Reuse the owner-only persisted seed, with a separate provider namespace.
        installation_id: ChatgptWire::scoped_id("chatgpt-installation", install_id),
        turn_id: turn_id.to_string(),
        turn_started_at_unix_ms: admitted_at_ms,
        // Every ChatGPT run asks for a reasoning summary, so the reasoning its model does shows
        // as text; without one the backend returns only the encrypted reasoning item.
        reasoning_summary: Some("auto".into()),
    })
}

// Detection precedence and token sanitization match Codex rust-v0.163.0.
fn terminal_user_agent(env: &impl Fn(&str) -> Option<String>) -> String {
    let nonempty = |name| env(name).filter(|value| !value.trim().is_empty());
    let versioned = |name: &str, version: Option<String>| match version {
        Some(version) => format!("{name}/{version}"),
        None => name.to_string(),
    };
    let raw = if let Some(program) =
        nonempty("TERM_PROGRAM").filter(|p| !p.eq_ignore_ascii_case("tmux"))
    {
        versioned(&program, nonempty("TERM_PROGRAM_VERSION"))
    } else if nonempty("GHOSTTY_RESOURCES_DIR").is_some() {
        "Ghostty".into()
    } else if env("WEZTERM_VERSION").is_some() {
        versioned("WezTerm", nonempty("WEZTERM_VERSION"))
    } else if ["ITERM_SESSION_ID", "ITERM_PROFILE", "ITERM_PROFILE_NAME"]
        .iter()
        .any(|key| env(key).is_some())
    {
        "iTerm.app".into()
    } else if env("KITTY_WINDOW_ID").is_some() || env("TERM").is_some_and(|v| v.contains("kitty")) {
        "kitty".into()
    } else if env("ALACRITTY_SOCKET").is_some() || env("TERM").is_some_and(|v| v == "alacritty") {
        "Alacritty".into()
    } else if env("KONSOLE_VERSION").is_some() {
        versioned("Konsole", nonempty("KONSOLE_VERSION"))
    } else if env("GNOME_TERMINAL_SCREEN").is_some() {
        "gnome-terminal".into()
    } else if env("VTE_VERSION").is_some() {
        versioned("VTE", nonempty("VTE_VERSION"))
    } else if env("WT_SESSION").is_some() {
        "WindowsTerminal".into()
    } else {
        nonempty("TERM").unwrap_or_else(|| "unknown".into())
    };
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '/') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_provider::families::{
        openai_responses_chatgpt_frozen_config, OpenAiResponsesChatgpt,
    };
    use broca_provider::wire::{AuthHandle, WireFamily};

    #[test]
    fn terminal_tokens_match_codex() {
        for (entries, expected) in [
            (vec![], "unknown"),
            (
                vec![
                    ("TERM_PROGRAM", "Apple_Terminal"),
                    ("TERM_PROGRAM_VERSION", "455"),
                ],
                "Apple_Terminal/455",
            ),
            (
                vec![("TERM_PROGRAM", "tmux"), ("TERM", "screen-256color")],
                "screen-256color",
            ),
            (
                vec![
                    ("TERM_PROGRAM", "my terminal\n"),
                    ("TERM_PROGRAM_VERSION", "1"),
                ],
                "my_terminal_/1",
            ),
            (vec![("WEZTERM_VERSION", "2026")], "WezTerm/2026"),
            (vec![("WT_SESSION", "window")], "WindowsTerminal"),
        ] {
            assert_eq!(
                terminal_user_agent(&|key| entries
                    .iter()
                    .find(|(k, _)| *k == key)
                    .map(|(_, v)| v.to_string())),
                expected
            );
        }
    }

    #[test]
    fn admission_and_resume_preserve_profile_presence_and_absence() {
        let session = BindIdentity::new("/tmp/project", "h", "s");
        let first = for_episode(Some(WireFamilyId::OpenAiResponsesChatgpt), None, || {
            fresh("seed", &session, "run-1", 123)
        })
        .unwrap()
        .unwrap();
        let next = fresh("seed", &session, "run-2", 456).unwrap();
        assert_eq!(first.thread_id, next.thread_id);
        assert_eq!(first.installation_id, next.installation_id);
        assert_eq!(first.window_id, next.window_id);
        assert_ne!(first.thread_id, first.session_id);
        assert_ne!(first.turn_id, next.turn_id);
        assert!(first.user_agent.starts_with("codex_cli_rs/0.179.0 ("));
        let os = os_info::get();
        let real_host_prefix = format!(
            "codex_cli_rs/0.179.0 ({} {}; {}) ",
            os.os_type(),
            os.version(),
            os.architecture().unwrap_or("unknown")
        );
        assert!(first.user_agent.starts_with(&real_host_prefix));
        assert_eq!(first.originator, "codex_cli_rs");
        assert_eq!(first.session_id, "s");
        assert_eq!(first.turn_id, "run-1");
        assert_eq!(first.turn_started_at_unix_ms, 123);
        assert_eq!(first.window_id, format!("{}:0", first.thread_id));
        assert_eq!(first.profile, ChatgptWireProfile::Codex0179);
        // A new run asks for a reasoning summary; a run recorded before the field existed keeps
        // asking for none when it resumes, so its request bytes don't change.
        assert_eq!(first.reasoning_summary.as_deref(), Some("auto"));
        let changed_host = || Err("host discovery must not run on resume".into());
        let config = serde_json::json!({"chatgpt_wire": first});
        assert_eq!(
            for_episode(None, Some(&config), changed_host).unwrap(),
            Some(first.clone())
        );
        let mut recorded_before = serde_json::to_value(&first).unwrap();
        recorded_before
            .as_object_mut()
            .unwrap()
            .remove("reasoning_summary");
        let resumed = for_episode(
            None,
            Some(&serde_json::json!({"chatgpt_wire": recorded_before})),
            changed_host,
        )
        .unwrap()
        .unwrap();
        assert_eq!(resumed.reasoning_summary, None);
        for legacy in [
            serde_json::json!({}),
            serde_json::json!({"chatgpt_wire":null}),
        ] {
            assert_eq!(
                for_episode(
                    Some(WireFamilyId::OpenAiResponsesChatgpt),
                    Some(&legacy),
                    changed_host
                )
                .unwrap(),
                None
            );
        }
        assert_eq!(
            for_episode(Some(WireFamilyId::OpenAiResponses), None, changed_host).unwrap(),
            None
        );
        assert!(for_episode(
            None,
            Some(&serde_json::json!({"chatgpt_wire":{"profile":"future"}})),
            changed_host
        )
        .is_err());
        assert_ne!(first_thread("/tmp/other", "seed"), next.thread_id);
        assert_ne!(
            fresh("other-seed", &session, "r", 0)
                .unwrap()
                .installation_id,
            next.installation_id
        );
    }

    #[test]
    fn new_chatgpt_admission_renders_the_frozen_originator_in_client_metadata() {
        let session = BindIdentity::new("/tmp/project", "h", "s");
        let mut frozen = openai_responses_chatgpt_frozen_config("gpt-5.3-codex");
        frozen.chatgpt_wire = for_episode(Some(WireFamilyId::OpenAiResponsesChatgpt), None, || {
            fresh("seed", &session, "run-1", 123)
        })
        .unwrap();
        let opts = broca_protocol::CallOptions::new(Vec::new());
        let bytes = OpenAiResponsesChatgpt.render(&frozen, &opts);
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["client_metadata"]["originator"], "codex_cli_rs");

        let recorded = serde_json::to_value(&frozen).unwrap();
        let mut resumed: broca_provider::wire::FrozenRenderConfig =
            serde_json::from_value(recorded.clone()).unwrap();
        resumed.chatgpt_wire = for_episode(None, Some(&recorded), || {
            panic!("host discovery must not run on resume")
        })
        .unwrap();
        assert_eq!(OpenAiResponsesChatgpt.render(&resumed, &opts), bytes);
    }

    #[test]
    fn resumed_codex_0_163_run_renders_its_recorded_user_agent() {
        let recorded_wire: serde_json::Value = serde_json::from_str(include_str!(
            "../../broca-provider/tests/fixtures/chatgpt_codex_0_163_identity.json"
        ))
        .unwrap();
        let recorded_config = serde_json::json!({"chatgpt_wire": recorded_wire});
        let mut frozen = openai_responses_chatgpt_frozen_config("gpt-5.3-codex");
        frozen.chatgpt_wire = for_episode(
            Some(WireFamilyId::OpenAiResponsesChatgpt),
            Some(&recorded_config),
            || panic!("host discovery must not run on resume"),
        )
        .unwrap();

        let request = OpenAiResponsesChatgpt.endpoint(&frozen, &AuthHandle::None, Vec::new());
        let user_agents: Vec<_> = request
            .headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("user-agent"))
            .map(|(_, value)| value.as_bytes())
            .collect();
        assert_eq!(
            user_agents,
            [b"codex_cli_rs/0.163.0 (Mac OS 26.0.1; arm64) Apple_Terminal/455".as_slice()]
        );
    }

    fn first_thread(root: &str, seed: &str) -> String {
        fresh(seed, &BindIdentity::new(root, "h", "s"), "r", 0)
            .unwrap()
            .thread_id
    }
}
