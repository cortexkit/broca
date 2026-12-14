/// Refreezes `frozen`'s Claude Code persona for the account `selection` names, when that
/// differs from `previous_account`, the account the run last ran on (see
/// `claude_code_identity::moved_persona`). A config without a persona, or a selection on the
/// same account, is left as it is.
pub(super) fn persona_for_resumed_account(
    frozen: &mut broca_provider::wire::FrozenRenderConfig,
    install_id: Option<&str>,
    previous_account: Option<&str>,
    selection: Option<&broca_core::AuthSelection>,
    session: &broca_protocol::BindIdentity,
) -> Result<(), String> {
    let (Some(persona), Some(selection)) = (frozen.claude_code_persona.as_ref(), selection) else {
        return Ok(());
    };
    let Some(account) = selection.account_ref.as_deref() else {
        return Ok(());
    };
    if previous_account
        .is_some_and(|previous| broca_records::account_identity::same_account(previous, account))
    {
        return Ok(());
    }
    let install_id =
        install_id.ok_or("no installation id to derive the new account's persona from")?;
    let moved = broca_module_serve::claude_code_identity::moved_persona(
        persona,
        install_id,
        Some(account),
        &selection.credential_id,
        session,
    )
    .map_err(|error| format!("the resumed account's persona: {error}"))?;
    // The refusal-fallback model's config carries the same persona as the source, so a step
    // re-sent there after the change names the new account too.
    if let Some(fallback) = frozen.refusal_fallback.as_mut() {
        if fallback.frozen.claude_code_persona.is_some() {
            fallback.frozen.claude_code_persona = Some(moved.clone());
        }
    }
    frozen.claude_code_persona = Some(moved);
    Ok(())
}

/// Puts `persona`, refrozen for another account, in a recorded render config: the config's
/// own `claude_code_persona`, and its refusal-fallback model's
/// (`refusal_fallback.frozen.claude_code_persona`) when that carries one, since the fallback
/// renders with the same persona as the source. Every other byte of the config is kept.
pub(super) fn refreeze_persona(render_config: &mut serde_json::Value, persona: serde_json::Value) {
    const PERSONA: &str = "claude_code_persona";
    if let Some(fallback) = render_config
        .get_mut("refusal_fallback")
        .and_then(|fallback| fallback.get_mut("frozen"))
        .and_then(serde_json::Value::as_object_mut)
        .filter(|fallback| {
            fallback
                .get(PERSONA)
                .is_some_and(|persona| !persona.is_null())
        })
    {
        fallback.insert(PERSONA.into(), persona.clone());
    }
    render_config[PERSONA] = persona;
}
