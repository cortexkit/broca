//! Identity comparisons for legacy and organization-qualified vault account IDs.

fn parts(id: &str) -> (&str, Option<&str>) {
    match id.split_once(':') {
        Some((person, organization)) => (person, Some(organization)),
        None => (id, None),
    }
}

/// The person component of a vault account ID, without the organization suffix.
pub fn person_part(id: &str) -> &str {
    parts(id).0
}

/// A legacy ID without an organization can match a qualified ID for the same person.
/// A colon with nothing after it is an explicit empty organization; only an absent colon is
/// treated as legacy. This is a pairwise comparison, not a key for grouping accounts.
pub fn same_account(a: &str, b: &str) -> bool {
    let (a_person, a_org) = parts(a);
    let (b_person, b_org) = parts(b);
    a_person == b_person && (a_org.is_none() || b_org.is_none() || a_org == b_org)
}

/// Only legacy selections without explicit auth metadata encode their method in the lookup key.
pub fn selection_uses_oauth(selection: &crate::record::AuthSelection) -> bool {
    selection.auth_method.as_deref().or_else(|| {
        selection
            .credential_id
            .split_once(':')
            .map(|(method, _)| method)
    }) == Some("oauth")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vault_account_ids_match_by_person_and_compatible_organization() {
        for (a, b, expected) in [
            ("A", "A", true),
            ("A", "A:O", true),
            ("A:O", "A:O", true),
            ("A:O1", "A:O2", false),
            ("A", "B:O", false),
            ("A:O", "B:O", false),
            ("A:O:tail", "A:O", false),
            ("A:O:tail", "A:O:tail", true),
            ("A:", "A", true),
            ("A:", "A:", true),
            ("A:", "A:O", false),
            ("", "", true),
            ("", ":", true),
            ("", "A", false),
            (":", ":O", false),
        ] {
            assert_eq!(same_account(a, b), expected, "{a:?}, {b:?}");
            assert_eq!(same_account(b, a), expected, "{b:?}, {a:?}");
        }
    }
}
