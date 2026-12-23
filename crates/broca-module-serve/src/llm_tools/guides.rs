//! What an agent reads before it writes a program that calls a model tool.
//!
//! The input schema gives the names of the arguments, but not what a question looks like or what
//! the numbers in an answer mean. The guides say it, with one whole example each. The tests check
//! every example against the contract's own types.

use std::collections::BTreeMap;

use cortexkit_role_tool_provider::catalog::CapabilityGuide;
use serde_json::Value;

const GUIDES: [(&str, &str); 3] = [
    (
        cortexkit_llm_tools::classify::TAG,
        include_str!("guides/classify.md"),
    ),
    (
        cortexkit_llm_tools::extract::TAG,
        include_str!("guides/extract.md"),
    ),
    (
        cortexkit_llm_tools::complete::TAG,
        include_str!("guides/complete.md"),
    ),
];

/// The guides for `tools`, a catalog answer's list, by capability. An answer may carry a guide
/// only for a capability that one of its tools has.
pub(super) fn of(tools: &Value) -> BTreeMap<String, CapabilityGuide> {
    let tools = tools.as_array().map_or(&[][..], Vec::as_slice);
    let offered = |tag: &str| {
        let mut tags = tools
            .iter()
            .filter_map(|tool| tool["capabilities"].as_array())
            .flatten();
        tags.any(|offered| offered == tag)
    };
    GUIDES
        .iter()
        .filter(|(tag, _)| offered(tag))
        .map(|(tag, guide)| ((*tag).to_owned(), CapabilityGuide::new(*guide)))
        .collect()
}

#[cfg(test)]
mod tests {
    use cortexkit_llm_tools::{classify, complete, extract};
    use serde::de::DeserializeOwned;
    use serde_json::json;

    use super::*;

    /// The arguments and the result that the guide for `tag` shows.
    fn examples<Request: DeserializeOwned, Result: DeserializeOwned>(
        tag: &str,
    ) -> (Request, Result) {
        let (_, guide) = GUIDES.iter().find(|(known, _)| *known == tag).unwrap();
        let blocks: Vec<&str> = guide
            .split("```json\n")
            .skip(1)
            .map(|rest| rest.split("```").next().unwrap())
            .collect();
        let [arguments, result] = blocks[..] else {
            panic!("{tag}: a guide shows the arguments and the result, not {blocks:?}");
        };
        (
            serde_json::from_str(arguments).unwrap(),
            serde_json::from_str(result).unwrap(),
        )
    }

    #[test]
    fn every_example_is_what_the_contract_accepts() {
        let (request, result) = examples(classify::TAG);
        classify::validate_request(&request).unwrap();
        classify::validate_result(&result).unwrap();

        let (request, result) = examples(extract::TAG);
        extract::validate_request(&request).unwrap();
        extract::validate_result(&result).unwrap();

        let (request, result) = examples(complete::TAG);
        complete::validate_request(&request).unwrap();
        complete::validate_result_for_request(&request, &result).unwrap();
    }

    /// The classify guide shows each kind of question, with its answer.
    #[test]
    fn the_classify_guide_answers_every_question_it_asks() {
        let (request, result) = examples::<Value, Value>(classify::TAG);
        let questions = request["questions"].as_object().unwrap();
        let kinds: Vec<&Value> = questions
            .values()
            .map(|question| &question["type"])
            .collect();
        for kind in ["noul", "choice", "score"] {
            assert!(kinds.contains(&&json!(kind)), "{kind}");
        }
        for (id, question) in questions {
            assert_eq!(result["answers"][id]["type"], question["type"], "{id}");
        }
    }

    #[test]
    fn only_offered_tools_have_a_guide() {
        let tool = |tag: &str| json!({"name": "tool", "capabilities": [tag]});
        assert!(of(&json!([])).is_empty());
        let both = of(&json!([tool(complete::TAG), tool(classify::TAG)]));
        assert_eq!(
            both.keys().collect::<Vec<_>>(),
            [classify::TAG, complete::TAG]
        );
    }
}
