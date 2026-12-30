use serde_json::{json, Value};
use subc_config::{RefusalCode, Schema};

use super::{review, READERS, SCHEMA_ONLY};

fn schema() -> Schema {
    Schema::new(serde_json::from_str(super::super::SCHEMA).unwrap()).unwrap()
}

/// A key the schema gains without a reader here would reach broca unreviewed.
#[test]
fn every_schema_key_has_one_reviewer() {
    let schema = schema();
    let mut keys: Vec<&str> = schema.normalized()["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    let mut reviewed: Vec<&str> = READERS
        .iter()
        .flat_map(|reader| reader.keys.iter().copied())
        .chain(SCHEMA_ONLY.iter().copied())
        .collect();
    reviewed.sort_unstable();
    assert_eq!(reviewed, keys);
}

#[test]
fn the_defaults_pass_review() {
    let tuple = review(&schema(), &json!({})).unwrap();
    assert_eq!(tuple.effective, schema().defaults());
}

/// A file sets `anthropic_fallbacks.mode` alone; a view that still carries a removed switch is
/// refused under the block, beside the mode or without it.
#[test]
fn a_fallback_mode_passes_review_and_a_removed_switch_is_refused() {
    let tuple = review(
        &schema(),
        &json!({"anthropic_fallbacks": {"mode": "server"}}),
    )
    .unwrap();
    assert_eq!(
        tuple.effective["anthropic_fallbacks"],
        json!({"mode": "server"})
    );
    for view in [
        json!({"anthropic_fallbacks": {"mode": "client", "server_side": true}}),
        json!({"anthropic_fallbacks": {"refusal_resend": {"enabled": true}}}),
    ] {
        let refusal = review(&schema(), &view).unwrap_err();
        assert!(
            refusal.path.starts_with("/anthropic_fallbacks"),
            "{view}: {refusal:?}"
        );
    }
}

#[test]
fn a_view_a_reader_refuses_is_refused_at_its_key() {
    let refusal = review(
        &schema(),
        &json!({"account_selection": {"routing_module": "   "}}),
    )
    .unwrap_err();
    assert_eq!(refusal.code, RefusalCode::ValueInvalid);
    assert_eq!(refusal.path, "/account_selection");
}

#[test]
fn a_reader_reading_two_keys_names_the_one_the_view_sets() {
    let providers: Vec<Value> = (0..17).map(|n| json!(format!("p{n}"))).collect();
    let refusal = review(&schema(), &json!({"private_content_providers": providers}));
    // Whether the schema or the reader refuses, the refusal names the key the view set.
    assert_eq!(refusal.unwrap_err().path, "/private_content_providers");
}

#[test]
fn a_schema_refusal_passes_through() {
    let view = json!({"no_such_key": true});
    let context = subc_config::ValidationContext::new("broca", None);
    assert_eq!(
        review(&schema(), &view).unwrap_err(),
        schema()
            .validate_layer(subc_config::Layer::User, &view, &context)
            .unwrap_err()
    );
}

#[test]
fn a_valid_view_passes_with_its_sources() {
    let tuple = review(
        &schema(),
        &json!({"storage_sync": {"full_flush": true}, "chatgpt_force_https": true}),
    )
    .unwrap();
    assert_eq!(tuple.effective["storage_sync"]["full_flush"], json!(true));
    assert!(tuple.sources.iter().any(
        |(path, layer)| path.starts_with("/storage_sync") && *layer == subc_config::Layer::User
    ));
}

mod requests {
    use serde_json::{json, Value};
    use subc_config::{ApplyKind, Layer};
    use subc_protocol::config::{
        ConfigLayer, ConfigLayerSnapshot, ConfigReviewRequest, ConfigStatus, ConfigView,
    };

    use super::super::review_request;
    use super::schema;

    fn user_file(text: Option<&str>) -> ConfigLayerSnapshot {
        ConfigLayerSnapshot::file(
            "broca",
            ConfigLayer::User,
            "/synthetic/broca.jsonc",
            text.map(|text| text.as_bytes().to_vec()),
        )
    }

    /// The view approved from `user`, as the daemon would supply it as a review's base.
    fn approved(user: Value) -> ConfigView {
        let tuple = super::super::review(&schema(), &user).unwrap();
        ConfigView::new(
            1,
            tuple.effective,
            tuple.sources,
            Vec::new(),
            ConfigStatus::Active,
        )
    }

    fn changed_paths(reply: &subc_protocol::config::ConfigReviewReply) -> Vec<&str> {
        reply
            .fields
            .iter()
            .map(|field| field.path.as_str())
            .collect()
    }

    #[test]
    fn an_edit_reports_the_fields_it_changes_with_their_apply_kind_and_sources() {
        let base = approved(json!({}));
        let request = ConfigReviewRequest::new(
            1,
            vec![user_file(Some(
                "{\n  // outage switch\n  \"chatgpt_force_https\": true,\n  \"storage_sync\": {\"full_flush\": true},\n}\n",
            ))],
            Some(base),
        );
        let reply = review_request(&schema(), &request);
        assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
        let mut paths = changed_paths(&reply);
        paths.sort_unstable();
        assert_eq!(paths, ["/chatgpt_force_https", "/storage_sync/full_flush"]);
        for field in &reply.fields {
            assert_eq!(field.old_source, Layer::Default);
            assert_eq!(field.new_source, Layer::User);
            let expected = match field.path.as_str() {
                "/chatgpt_force_https" => ApplyKind::Live,
                _ => ApplyKind::ModuleRestart,
            };
            assert_eq!(field.apply, expected, "{}", field.path);
        }
    }

    #[test]
    fn old_transfer_settings_are_accepted_without_a_restart() {
        for value in [true, false] {
            let text = json!({"harness_switch": value}).to_string();
            let file = user_file(Some(&text));
            let request = ConfigReviewRequest::new(1, vec![file], Some(approved(json!({}))));
            let reply = review_request(&schema(), &request);
            assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
            assert_eq!(changed_paths(&reply), ["/harness_switch"]);
            assert_eq!(reply.fields[0].apply, ApplyKind::Live);
        }
    }

    #[test]
    fn the_approved_file_again_changes_nothing() {
        let user = json!({"storage_sync": {"full_flush": true}});
        let request = ConfigReviewRequest::new(
            1,
            vec![user_file(Some(&user.to_string()))],
            Some(approved(user)),
        );
        let reply = review_request(&schema(), &request);
        assert!(
            reply.fields.is_empty() && reply.refusals.is_empty(),
            "{reply:?}"
        );
    }

    #[test]
    fn with_no_base_every_field_is_new_from_null() {
        let reply = review_request(
            &schema(),
            &ConfigReviewRequest::new(0, vec![user_file(None)], None),
        );
        assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
        assert!(!reply.fields.is_empty());
        for field in &reply.fields {
            assert_eq!(
                serde_json::to_value(&field.old).unwrap(),
                serde_json::to_value(subc_config::RecordedValue::new(Value::Null)).unwrap(),
                "{}",
                field.path
            );
        }
    }

    /// The daemon checks a reply's paths against the leaves of its views: a map's entries and a
    /// tagged choice's members, never the object above them, and an empty map at its own path.
    #[test]
    fn fields_are_the_leaves_the_views_name() {
        let reply = review_request(
            &schema(),
            &ConfigReviewRequest::new(
                0,
                vec![user_file(Some(
                    r#"{"cache": {"provider_ttl": {"anthropic": {"kind": "markers", "primary": "1h", "ephemeral": "5m"}}}}"#,
                ))],
                None,
            ),
        );
        let paths = changed_paths(&reply);
        for leaf in [
            "/max_same_account_wait",
            "/context_management/default/kind",
            "/cache/provider_ttl/anthropic/primary",
            "/providers",
        ] {
            assert!(paths.contains(&leaf), "{leaf} missing from {paths:?}");
        }
        for path in &paths {
            assert!(
                !paths
                    .iter()
                    .any(|other| other.starts_with(&format!("{path}/"))),
                "{path} is an object above other fields"
            );
        }
    }

    /// A change inside a map is reported at the leaves it changes, with the apply kind of the
    /// setting they belong to. The scalar wait is one field, and a map entry the file repeats
    /// unchanged is no field.
    #[test]
    fn changes_inside_maps_and_choices_name_their_leaves() {
        let request = ConfigReviewRequest::new(
            1,
            vec![user_file(Some(
                r#"{"max_same_account_wait": 60,
                    "cache": {"provider_ttl": {
                        "anthropic": {"kind": "markers", "primary": "1h", "ephemeral": "5m"},
                        "openai": {"kind": "retention", "retention": "24h"}}}}"#,
            ))],
            Some(approved(json!({"cache": {"provider_ttl": {
                "anthropic": {"kind": "markers", "primary": "1h", "ephemeral": "5m"}
            }}}))),
        );
        let reply = review_request(&schema(), &request);
        assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
        let field = |path: &str| {
            reply
                .fields
                .iter()
                .find(|field| field.path == path)
                .unwrap_or_else(|| panic!("{path} missing from {:?}", changed_paths(&reply)))
        };
        let wait = field("/max_same_account_wait");
        assert_eq!(wait.apply, ApplyKind::ModuleRestart);
        assert_eq!(wait.new_source, Layer::User);
        assert_eq!(
            serde_json::to_value(&wait.new).unwrap(),
            serde_json::to_value(subc_config::RecordedValue::new(json!(60))).unwrap()
        );
        let added = field("/cache/provider_ttl/openai/retention");
        assert_eq!(added.apply, ApplyKind::ModuleRestart);
        assert_eq!(added.old_source, Layer::Default);
        assert!(!changed_paths(&reply)
            .iter()
            .any(|path| path.starts_with("/cache/provider_ttl/anthropic")));
    }

    #[test]
    fn a_file_in_an_older_shape_is_refused_not_converted() {
        let request = ConfigReviewRequest::new(
            1,
            vec![user_file(Some(
                r#"{"max_same_account_wait": {"kind": "max"}}"#,
            ))],
            Some(approved(json!({}))),
        );
        let reply = review_request(&schema(), &request);
        assert!(reply.fields.is_empty());
        assert_eq!(reply.refusals.len(), 1, "{reply:?}");
    }

    /// Old-shape values the schema refuses are named by their JSON pointer in `config.review`,
    /// and `review` keeps the schema's broken rule (`Type` says what type was expected).
    #[test]
    fn old_shape_values_are_refused_at_their_key_with_the_rule() {
        for (text, path, rule, expected) in [
            (
                r#"{"max_same_account_wait":"max"}"#,
                "/max_same_account_wait",
                "Type",
                "integer",
            ),
            (
                r#"{"max_same_account_wait":{"kind":"minutes","minutes":30}}"#,
                "/max_same_account_wait",
                "Type",
                "integer",
            ),
            (
                r#"{"context_management":{"default":"none"}}"#,
                "/context_management/default",
                "Type",
                "object",
            ),
            (
                r#"{"anthropic_fallbacks":{"server_side":true}}"#,
                "/anthropic_fallbacks/server_side",
                "Undeclared",
                "Undeclared",
            ),
            (
                r#"{"anthropic_fallbacks":{"refusal_resend":{"enabled":true}}}"#,
                "/anthropic_fallbacks/refusal_resend",
                "Undeclared",
                "Undeclared",
            ),
        ] {
            let user: Value = serde_json::from_str(text).unwrap();
            let refusal = super::super::review(&schema(), &user).unwrap_err();
            assert_eq!(refusal.path, path, "{text}: {refusal:?}");
            let debug = format!("{:?}", refusal.rule.as_deref());
            assert!(
                debug.contains(rule) && debug.contains(expected),
                "{text}: expected {rule} with {expected}, got {debug}"
            );

            let reply = review_request(
                &schema(),
                &ConfigReviewRequest::new(1, vec![user_file(Some(text))], None),
            );
            assert_eq!(reply.refusals.len(), 1, "{text}: {reply:?}");
            assert_eq!(reply.refusals[0].paths, [path], "{text}: {reply:?}");
        }

        // An untagged cache row is refused under its provider's `provider_ttl` key.
        let cache_text =
            r#"{"cache":{"provider_ttl":{"anthropic":{"primary":"1h","ephemeral":"5m"}}}}"#;
        let cache_user: Value = serde_json::from_str(cache_text).unwrap();
        let cache_refusal = super::super::review(&schema(), &cache_user).unwrap_err();
        assert!(
            cache_refusal.path.starts_with("/cache/provider_ttl"),
            "{cache_refusal:?}"
        );
        assert!(cache_refusal.rule.is_some(), "{cache_refusal:?}");
        let cache_reply = review_request(
            &schema(),
            &ConfigReviewRequest::new(1, vec![user_file(Some(cache_text))], None),
        );
        assert_eq!(cache_reply.refusals.len(), 1, "{cache_reply:?}");
        assert!(
            cache_reply.refusals[0].paths[0].starts_with("/cache/provider_ttl"),
            "{cache_reply:?}"
        );

        for key in [
            "tool_results",
            "media",
            "billing",
            "charge_basis",
            "account_limit_pause",
            "wal_archive_idle_retention_days",
        ] {
            let text = format!(r#"{{"{key}":{{}}}}"#);
            let user: Value = serde_json::from_str(&text).unwrap();
            let refusal = super::super::review(&schema(), &user).unwrap_err();
            assert_eq!(refusal.path, format!("/{key}"), "{text}: {refusal:?}");
            assert_eq!(
                refusal.rule.as_deref(),
                Some(&subc_config::RefusalRule::Undeclared),
                "{text}: {refusal:?}"
            );
            let reply = review_request(
                &schema(),
                &ConfigReviewRequest::new(1, vec![user_file(Some(&text))], None),
            );
            assert_eq!(reply.refusals.len(), 1, "{text}: {reply:?}");
            assert_eq!(
                reply.refusals[0].paths,
                [format!("/{key}")],
                "{text}: {reply:?}"
            );
        }
    }

    #[test]
    fn a_reader_refusal_names_its_key() {
        let request = ConfigReviewRequest::new(
            1,
            vec![user_file(Some(
                r#"{"account_selection": {"routing_module": "   "}}"#,
            ))],
            None,
        );
        let reply = review_request(&schema(), &request);
        assert_eq!(reply.refusals[0].code, "value_invalid");
        assert_eq!(reply.refusals[0].paths, ["/account_selection"]);
    }

    #[test]
    fn unreadable_bytes_and_other_layers_are_refused() {
        let unreadable = ConfigReviewRequest::new(1, vec![user_file(Some("{not json"))], None);
        assert_eq!(
            review_request(&schema(), &unreadable).refusals[0].code,
            "value_invalid"
        );
        let mut project = user_file(Some("{}"));
        project.layer = ConfigLayer::Project;
        let other = ConfigReviewRequest::new(1, vec![project], None);
        assert_eq!(
            review_request(&schema(), &other).refusals[0].code,
            "layer_forbidden"
        );
    }
}
