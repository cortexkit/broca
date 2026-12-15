//! Shared allocation of tool names under each provider family’s grammar.
pub use broca_protocol::tool_name_alias::*;

#[cfg(test)]
thread_local! {
    static MAP_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_map_builds() {
    MAP_BUILDS.with(|count| count.set(0));
}

#[cfg(test)]
pub(crate) fn map_builds() -> usize {
    MAP_BUILDS.with(std::cell::Cell::get)
}

/// Allocate wire names under the family’s grammar. The renderer and transport share this
/// map so echoed names are restored to the same canonical tools.
pub fn map_for(
    frozen: &crate::wire::FrozenRenderConfig,
    tools: &[broca_protocol::request::Tool],
    prompt: &[broca_protocol::content::Message],
) -> ToolNameMap {
    #[cfg(test)]
    MAP_BUILDS.with(|count| count.set(count.get() + 1));
    ToolNameMap::build_with_inline_in(tools, prompt, grammar_for(frozen.family_id))
}

/// The tool-name grammar of wire family `family`: Gemini and Code Assist, which sends Gemini's
/// request body, take only a letter or an underscore first.
pub fn grammar_for(family: crate::spec::WireFamilyId) -> NameGrammar {
    match family {
        crate::spec::WireFamilyId::Gemini | crate::spec::WireFamilyId::GoogleCodeAssist => {
            NameGrammar::LetterFirst
        }
        _ => NameGrammar::Any,
    }
}
