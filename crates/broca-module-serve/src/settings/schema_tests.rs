//! broca's settings schema is one the daemon's settings contract accepts, and its defaults
//! are the defaults broca's readers already use.

use serde_json::json;
use subc_config::{Layer, Schema, ValidationContext};

use super::{Settings, SCHEMA};
use crate::config::{
    AnthropicFallbackConfig, ImportConfig, SessionStorageConfig, StorageSyncConfig,
};

fn schema() -> Schema {
    Schema::new(serde_json::from_str(SCHEMA).unwrap())
        .unwrap_or_else(|refusal| panic!("the contract refuses the schema: {refusal:?}"))
}

fn context() -> ValidationContext {
    ValidationContext::new("broca", None)
}

/// The keys whose shape or meaning the schema changes: today's readers can't read their schema
/// defaults, or read them as something else.
const NEW_SHAPES: [&str; 5] = [
    "account_selection",
    "import",
    "max_same_account_wait",
    "cache",
    "context_management",
];

#[test]
fn the_schema_defaults_are_the_readers_defaults() {
    let mut defaults = schema().defaults();
    assert_eq!(defaults["session_storage"], json!({"encryption": "on"}));
    let object = defaults.as_object_mut().unwrap();
    for key in NEW_SHAPES {
        object
            .remove(key)
            .unwrap_or_else(|| panic!("{key} has a default"));
    }
    let from_schema = Settings::parse(&defaults.to_string()).unwrap();
    let empty = Settings::default();
    macro_rules! same {
        ($($reader:ty),+ $(,)?) => {$(
            assert_eq!(
                <$reader>::from_settings(&from_schema).unwrap(),
                <$reader>::from_settings(&empty).unwrap(),
                stringify!($reader),
            );
        )+};
    }
    same!(
        StorageSyncConfig,
        SessionStorageConfig,
        AnthropicFallbackConfig,
        crate::session_class::BackupClasses,
    );
    let providers = |settings| {
        format!(
            "{:?}",
            crate::provider_overrides::ProviderOverrides::from_settings(settings).unwrap()
        )
    };
    assert_eq!(providers(&from_schema), providers(&empty));
    let tools = |settings| crate::config::LlmToolsConfig::from_settings(settings).unwrap();
    let (schema_tools, empty_tools) = (tools(&from_schema), tools(&empty));
    assert_eq!(
        schema_tools.private_content_providers,
        empty_tools.private_content_providers,
    );
}

#[test]
fn the_new_shapes_default_to_what_broca_does_today() {
    let defaults = schema().defaults();
    assert_eq!(defaults["max_same_account_wait"], json!(15));
    assert_eq!(
        broca_core::SameAccountWait::default(),
        broca_core::SameAccountWait::Minutes(15)
    );
    // The mode's default is what a file without the block runs: broca retries refusals itself.
    assert_eq!(defaults["anthropic_fallbacks"]["mode"], json!("client"));
    assert_eq!(
        crate::config::AnthropicFallbackConfig::default()
            .mode
            .as_str(),
        "client"
    );
    for key in ["server_side", "refusal_resend"] {
        assert!(
            super::schema_document()["properties"]["anthropic_fallbacks"]["properties"]
                .get(key)
                .is_none(),
            "{key}"
        );
    }
    assert_eq!(
        defaults["context_management"],
        json!({"default": {"kind": "none"}, "projects": {}})
    );
    assert_eq!(defaults["providers"], json!({}));
    assert_eq!(defaults["cache"], json!({"provider_ttl": {}}));
    // Empty roots will mean broca's own import folder, as an absent list does today. Today an
    // empty list means no folder at all.
    assert_eq!(defaults["import"], json!({"roots": []}));
    // An empty routing module will mean: find the one routing provider, as an absent one does
    // today. Today an empty name is refused.
    assert_eq!(defaults["account_selection"], json!({"routing_module": ""}));
    assert_eq!(
        crate::account_routing::AccountSelectionConfig::from_settings(&Settings::default())
            .unwrap()
            .routing_module,
        None
    );
    assert_eq!(
        ImportConfig::from_settings(&Settings::default()).unwrap(),
        ImportConfig { roots: None }
    );
    // Spending follows the vault's answer for each sign-in, so no setting values usage.
    assert!(defaults.get("billing").is_none(), "{defaults}");
}

#[test]
fn a_file_in_todays_unchanged_shapes_is_a_valid_user_layer() {
    let file = json!({
        "storage_sync": {"full_flush": false},
        "backup_classes": ["head", "worker"],
        "providers": {"typesafe": {"base_url": "http://127.0.0.1:9/v1"}},
        "anthropic_fallbacks": {"mode": "server"},
        "session_storage": {"encryption": "on"},
        "harness_switch": true,
    });
    schema()
        .validate_layer(Layer::User, &file, &context())
        .unwrap();
    for refused in [
        json!({"storage_sync": {"full_flush": true, "extra": 1}}),
        json!({"no_such_key": true}),
        json!({"max_same_account_wait": "max"}),
        json!({"max_same_account_wait": {"kind": "max"}}),
        json!({"max_same_account_wait": 61}),
        json!({"session_storage": {"encryption": "maybe"}}),
        json!({"billing": {"charge_basis": {}}}),
        json!({"harness_switch": "on"}),
        json!({"context_management": {"projects": {"synthetic": {"kind": "none"}}}}),
        json!({"context_management": {"projects": {"C:synthetic": {"kind": "none"}}}}),
    ] {
        assert!(
            schema()
                .validate_layer(Layer::User, &refused, &context())
                .is_err(),
            "{refused}"
        );
    }
}

#[test]
fn every_new_shape_takes_each_of_its_forms() {
    let file = json!({
        "max_same_account_wait": 60,
        "cache": {"provider_ttl": {
            "anthropic": {"kind": "markers", "primary": "1h", "ephemeral": "5m"},
            "openai": {"kind": "retention", "retention": "24h"},
        }},
        "context_management": {"projects": {
            "/synthetic": {"kind": "none"},
            "C:\\Synthetic": {"kind": "none"},
            "d:/synthetic": {"kind": "none"},
            "\\\\server\\share": {"kind": "none"},
        }},
    });
    schema()
        .validate_layer(Layer::User, &file, &context())
        .unwrap();
}

#[test]
fn visible_settings_carry_their_level_section_order_and_plain_title() {
    let document = super::schema_document();
    assert_eq!(document["title"], "Model Runner");
    for (path, title, level, section, order) in [
        (
            "/session_storage/encryption",
            "Encrypt saved chats",
            "simple",
            "Storage",
            1,
        ),
        (
            "/backup_classes",
            "Chats kept in backups (Fonso chats, workers, sidekicks...)",
            "advanced",
            "Storage",
            2,
        ),
        (
            "/storage_sync/full_flush",
            "Flush the drive's cache on every save (macOS)",
            "expert",
            "Storage",
            3,
        ),
        (
            "/max_same_account_wait",
            "Wait for an account's limit to reset (minutes)",
            "advanced",
            "Prompt cache",
            1,
        ),
        (
            "/cache/provider_ttl",
            "Cache lifetime by provider",
            "expert",
            "Prompt cache",
            2,
        ),
        (
            "/private_content_providers",
            "Providers trusted with private browser content",
            "advanced",
            "Privacy",
            1,
        ),
        (
            "/context_management",
            "Context management (Magic Context or none), by project",
            "advanced",
            "Context",
            1,
        ),
        (
            "/import/roots",
            "Folders imports may read",
            "advanced",
            "Importing chats",
            1,
        ),
        (
            "/account_selection/routing_module",
            "Routing module to use when several are installed",
            "expert",
            "Routing",
            1,
        ),
        (
            "/anthropic_fallbacks/mode",
            "When Claude refuses a reply (Model Runner retries / Anthropic retries / off)",
            "advanced",
            "Providers",
            1,
        ),
        (
            "/providers",
            "Provider address overrides",
            "expert",
            "Providers",
            2,
        ),
        (
            "/chatgpt_force_https",
            "Send ChatGPT requests over HTTPS (troubleshooting)",
            "expert",
            "Providers",
            3,
        ),
    ] {
        let setting = path
            .split('/')
            .skip(1)
            .fold(document, |node, segment| &node["properties"][segment]);
        assert_eq!(setting["title"], title, "{path}");
        assert_eq!(setting["x-ck-level"], level, "{path}");
        assert_eq!(setting["x-ck-section"], section, "{path}");
        assert_eq!(setting["x-ck-order"], order, "{path}");
    }
}

#[test]
fn old_transfer_switch_is_hidden_and_never_controls_the_offer() {
    let schema = schema();
    let property = &schema.normalized()["properties"]["harness_switch"];
    assert_eq!(property["x-ck-hidden"], true);
    assert_eq!(property["x-ck-guards"], false);
    assert_eq!(schema.defaults()["harness_switch"], true);
    for value in [true, false] {
        let file = json!({"harness_switch": value});
        let settings = Settings::parse(&file.to_string()).unwrap();
        assert!(settings.accepted_by_declared_schema());
    }
    for value in [json!(null), json!(1), json!("on"), json!({}), json!([])] {
        let file = json!({"harness_switch": value});
        let error = Settings::parse(&file.to_string()).unwrap_err();
        assert_eq!(error, "harness_switch must be true or false");
        assert!(schema
            .validate_layer(Layer::User, &file, &context())
            .is_err());
    }
}

#[test]
fn retired_settings_are_refused_by_name() {
    for (file, path, key) in [
        (
            json!({"bus_run_events_enabled": false}),
            "/bus_run_events_enabled",
            "bus_run_events_enabled",
        ),
        (
            json!({"service_tier": {"enabled": false}}),
            "/service_tier",
            "service_tier.enabled",
        ),
        (
            json!({"llm_tools": {"advertise_tags": false}}),
            "/llm_tools",
            "llm_tools.advertise_tags",
        ),
        (
            json!({"llm_tools": {"image_references": false}}),
            "/llm_tools",
            "llm_tools.image_references",
        ),
        (
            json!({"tool_name_aliases": {"oauth:anthropic": {"kind": "names", "names": {"read": "Read"}}}}),
            "/tool_name_aliases",
            "tool_name_aliases",
        ),
        (
            json!({"session_storage": {"deployment_key_id": 7, "encryption": "on"}}),
            "/session_storage/deployment_key_id",
            "deployment_key_id",
        ),
    ] {
        let refusal = super::review::review(&schema(), &file).unwrap_err();
        assert_eq!(refusal.path, path, "{file}: {refusal:?}");
        let error = Settings::parse(&file.to_string())
            .and_then(|settings| SessionStorageConfig::from_settings(&settings))
            .unwrap_err();
        assert!(error.contains(key), "{file}: {error}");
    }
}

#[test]
fn dependency_hints_name_what_each_setting_needs() {
    let document = super::schema_document().clone();
    // Building the schema runs subc-config's hint checks: `shown-when` must point at
    // another visible leaf, `requires` must name `capability/vN` strings, and `platforms`
    // must name a subset of the supported platforms.
    let schema =
        Schema::new(document.clone()).expect("the settings schema's dependency hints are valid");
    // The hints change what the apps show, never what the daemon accepts: a user layer
    // setting every hinted node still validates.
    schema
        .validate_layer(
            Layer::User,
            &json!({
                "storage_sync": {"full_flush": true},
                "backup_classes": ["head"],
            }),
            &context(),
        )
        .unwrap();
    let hint = |setting: &str, key: &str| {
        let node = setting
            .split('/')
            .skip(1)
            .fold(&document, |node, segment| &node["properties"][segment])
            .clone();
        node.get(key)
            .unwrap_or_else(|| panic!("{setting} carries {key}"))
            .clone()
    };
    assert_eq!(
        hint("/storage_sync/full_flush", "x-ck-platforms"),
        json!(["macos"])
    );
    assert_eq!(
        hint("/backup_classes", "x-ck-requires"),
        json!(["backup/v1"])
    );
}

#[test]
fn a_shown_when_hint_must_point_at_a_real_leaf() {
    let mut broken = super::schema_document().clone();
    broken["properties"]["storage_sync"]["properties"]["full_flush"]["x-ck-shown-when"] =
        json!({"setting": "/no_such_setting", "equals": "on"});
    assert!(
        Schema::new(broken).is_err(),
        "a shown-when pointer must name a real leaf"
    );
}

#[test]
fn only_the_user_layer_may_set_broca() {
    let file = json!({"chatgpt_force_https": true});
    for layer in [Layer::Workspace, Layer::Project] {
        assert!(schema().validate_layer(layer, &file, &context()).is_err());
    }
}
