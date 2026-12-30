//! Private-content consent text. Identity belongs to the daemon stamp; the labels here are
//! display names resolved by the caller, never identifiers or request-supplied paths.

use serde_json::{json, Value};
use subc_control::CatalogEntry;

use crate::{
    catalog_entry_is_present, catalog_entry_provides, consent::CONSENT_MODULE, SourceKind,
};

/// The capability of an Approvals that has the person's setting for everyday cards.
const CARD_CHECK_SETTING: &str = "card-check-setting/v1";

/// The private-content card `body` as it is sent to the Approvals that `catalog` lists.
///
/// The person decides once, with "Verify it's you for approvals", whether allowing something
/// needs that check or only a tap. Approvals applies this only to a card marked `everyday`, so
/// this card is. An Approvals without the setting refuses a marked card, so it gets an unmarked one.
/// The stored card stays unmarked: it can be sent again later, to another version of Approvals.
pub(crate) fn as_everyday(body: &Value, catalog: &[CatalogEntry]) -> Value {
    let mut body = body.clone();
    let has_setting = catalog.iter().any(|entry| {
        entry.module_id == CONSENT_MODULE
            && catalog_entry_is_present(entry)
            && catalog_entry_provides(entry, CARD_CHECK_SETTING)
    });
    if has_setting {
        body["everyday"] = json!(true);
    }
    body
}

/// Build the generic consent body without an expiry. The call's ten-minute wait is separate
/// from the person's opportunity to answer the card later.
pub fn private_content_card(
    provider: &str,
    model: &str,
    sources: &[SourceKind],
    dedup_key: &str,
) -> Result<Value, &'static str> {
    private_content_card_for_project(provider, model, sources, dedup_key, None)
}

/// Offer a project-wide grant only for a project id carried by the daemon's scope stamp.
/// Approvals supplies the Fonso and project names from the filing route's stamped subject.
pub fn private_content_card_for_project(
    provider: &str,
    model: &str,
    sources: &[SourceKind],
    dedup_key: &str,
    project_id: Option<&str>,
) -> Result<Value, &'static str> {
    if [provider, model]
        .iter()
        .any(|label| label.trim().is_empty())
    {
        return Err("private-content consent needs provider and model display names");
    }
    if dedup_key.len() != 64
        || !dedup_key
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err("private-content consent dedup_key must be lowercase SHA-256 hex");
    }
    let labels: Vec<_> = [
        (SourceKind::PersonBrowser, "your Chrome"),
        (SourceKind::DesktopApp, "a desktop app"),
        (SourceKind::SignedInSite, "a site where you are signed in"),
    ]
    .into_iter()
    .filter_map(|(kind, label)| sources.contains(&kind).then_some(label))
    .collect();
    let source = match labels.as_slice() {
        [] => return Err("private-content consent needs a recognized source"),
        [one] => (*one).to_owned(),
        [one, two] => format!("{one} and {two}"),
        [one, two, three] => format!("{one}, {two} and {three}"),
        _ => unreachable!("only three source kinds have display text"),
    };
    let mut options = vec![
        json!({"id": "allow_run", "label": "Allow for this program run", "effect": "grant"}),
        json!({"id": "allow_24h", "label": "Allow for 24 hours", "effect": "grant"}),
    ];
    if project_id.is_some() {
        options.push(json!({"id": "allow_always", "label": "Always allow for this Fonso in this project", "effect": "grant"}));
    }
    options.push(json!({"id": "deny", "label": "Deny", "effect": "decline"}));
    Ok(json!({
        "kind": "consent",
        "title": format!("Send what this Fonso read to {provider}?"),
        "prompt": format!("This Fonso read content from {source}.\n\nA program it is running now wants to make a model call with {provider} ({model}). The call may include some of that content.\n\nThis approval covers only {provider}. Another provider needs its own approval."),
        "options": options,
        "default": "deny", "on_expiry": "deny", "urgency": "normal",
        "material_damage": false, "late_execution": "execute",
        "target": {"kind": "provider", "label": provider},
        // Cingulate treats `scope` as opaque content; it names only what the approval covers.
        // The requesting Fonso comes from the daemon's stamp, never from this body.
        "scope": {"provider": provider},
        "dedup_key": dedup_key, "requester_ref": dedup_key,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_content_cards_match_consent_fixtures_with_and_without_a_project() {
        let key = "0ab378f55349aebe99550e29113304f58add2abe9c4fb03825326dfa2992b733";
        for (project, fixture) in [
            (
                None,
                include_str!("../tests/fixtures/consent/broca/private-content-card.json"),
            ),
            (
                Some("project-a"),
                include_str!("../tests/fixtures/consent/broca/private-content-card-project.json"),
            ),
        ] {
            let actual = private_content_card_for_project(
                "TypeSafe",
                "Jev 1.13",
                &[SourceKind::PersonBrowser],
                key,
                project,
            )
            .unwrap();
            let expected: Value = serde_json::from_str(fixture).unwrap();
            assert_eq!(actual, expected);
            assert!(!actual.to_string().contains("project-a"));
        }
        assert_eq!(
            include_bytes!("../tests/fixtures/consent/broca/private-content-card.json"),
            include_bytes!(
                "../../broca-module-serve/tests/fixtures/llm-tools/private-content-card.json"
            ),
            "the original no-project fixture must remain byte-identical",
        );
    }

    #[test]
    fn private_card_text_and_options() {
        let key = "a".repeat(64);
        let card =
            private_content_card("TypeSafe", "Jev", &[SourceKind::PersonBrowser], &key).unwrap();
        assert_eq!(card["title"], "Send what this Fonso read to TypeSafe?");
        assert_eq!(card["prompt"], "This Fonso read content from your Chrome.\n\nA program it is running now wants to make a model call with TypeSafe (Jev). The call may include some of that content.\n\nThis approval covers only TypeSafe. Another provider needs its own approval.");
        assert_eq!(
            card["options"],
            json!([
                {"id":"allow_run","label":"Allow for this program run","effect":"grant"},
                {"id":"allow_24h","label":"Allow for 24 hours","effect":"grant"},
                {"id":"deny","label":"Deny","effect":"decline"}
            ])
        );
        assert_eq!(card["default"], "deny");
        assert_eq!(card["on_expiry"], "deny");
        assert_eq!(card["requester_ref"], key);
        assert_eq!(card["scope"], json!({"provider":"TypeSafe"}));
        assert!(card.get("expires_in_ms").is_none());
    }

    #[test]
    fn source_labels_drop_unknowns_and_join_in_display_order() {
        let key = "0".repeat(64);
        for (sources, expected) in [
            (vec![SourceKind::Other("secret-id".into())], None),
            (
                vec![SourceKind::DesktopApp, SourceKind::PersonBrowser],
                Some("your Chrome and a desktop app"),
            ),
            (
                vec![
                    SourceKind::SignedInSite,
                    SourceKind::PersonBrowser,
                    SourceKind::DesktopApp,
                    SourceKind::PersonBrowser,
                ],
                Some("your Chrome, a desktop app and a site where you are signed in"),
            ),
        ] {
            let card = private_content_card("TypeSafe", "Jev", &sources, &key);
            match expected {
                None => assert!(card.is_err()),
                Some(source) => assert!(card.unwrap()["prompt"]
                    .as_str()
                    .unwrap()
                    .starts_with(&format!("This Fonso read content from {source}."))),
            }
        }
        assert!(private_content_card("", "Jev", &[SourceKind::DesktopApp], &key).is_err());
        assert!(
            private_content_card("TypeSafe", "Jev", &[SourceKind::DesktopApp], "raw-key").is_err()
        );
    }
}
