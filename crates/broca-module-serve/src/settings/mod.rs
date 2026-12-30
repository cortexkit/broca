//! broca's settings: the top-level object of `broca.jsonc`, read once at start.
//!
//! Every component the file shapes reads its own section from this one document instead of
//! reading the file itself. So the document can come from somewhere other than the file, such
//! as the daemon's managed settings, without any reader changing. A reader that still parses
//! JSON text takes [`Settings::text`]: the document as plain JSON, which the readers' JSONC
//! parsing accepts unchanged.
//!
//! The document is always in the shapes of broca's settings schema (`schema.json`), read as
//! written: a file written in an older shape is never converted or rewritten here.

use serde_json::{Map, Value};

pub mod gate;
pub mod review;

/// The settings file the service reads for broca under managed settings:
/// `<config home>/cortexkit/broca.jsonc`, with the config home resolved exactly as the service
/// resolves it. `Err` when that home would be relative, which the service refuses.
pub fn daemon_settings_file() -> Result<std::path::PathBuf, String> {
    let home = std::path::PathBuf::from(cortexkit_store_types::resolve_config_home());
    if !home.is_absolute() {
        return Err(format!(
            "the config home {} isn't an absolute path: set XDG_CONFIG_HOME or HOME",
            home.display()
        ));
    }
    Ok(home.join("cortexkit").join("broca.jsonc"))
}

/// The settings document and where it came from.
#[derive(Clone, Debug, PartialEq)]
pub struct Settings {
    root: Map<String, Value>,
    /// `root` as plain JSON.
    text: String,
    /// Where the document came from, named in refusals: a file path, or `broca.jsonc` for text
    /// handed in directly.
    source: String,
}

/// The empty document: every section keeps its default.
impl Default for Settings {
    fn default() -> Self {
        Self::from_root(Map::new(), String::new())
    }
}

impl Settings {
    /// `broca.jsonc` at the path broca reads it from: `$BROCA_CONFIG_PATH` when set and non-empty,
    /// else [`daemon_settings_file()`] (the service's settings file). An absent file, or a config
    /// home that can't be resolved, is an empty document, so every section keeps its default. A
    /// file that can't be read or parsed refuses start.
    pub fn read_file() -> Result<Self, String> {
        if let Some(explicit) = std::env::var_os(crate::cache_routing::CONFIG_PATH_ENV)
            .filter(|value| !value.is_empty())
        {
            return Self::read(&std::path::PathBuf::from(explicit));
        }
        match daemon_settings_file() {
            Ok(path) => Self::read(&path),
            Err(_) => Ok(Self::default()),
        }
    }

    /// The document in the file at `path`; an absent file is an empty document.
    pub fn read(path: &std::path::Path) -> Result<Self, String> {
        let source = path.display().to_string();
        match std::fs::read(path) {
            Ok(bytes) => {
                let text = String::from_utf8(bytes)
                    .map_err(|error| format!("read broca config {source} as utf-8: {error}"))?;
                Self::parse_from(&text, source)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Ok(Self::from_root(Map::new(), source))
            }
            Err(error) => Err(format!("read broca config {source}: {error}")),
        }
    }

    /// The document `text` holds: JSON with comments and trailing commas, as `broca.jsonc` is
    /// written.
    pub fn parse(text: &str) -> Result<Self, String> {
        Self::parse_from(text, "broca.jsonc".into())
    }

    fn parse_from(text: &str, source: String) -> Result<Self, String> {
        let text = crate::cache_routing::strip_trailing_commas(
            &crate::cache_routing::strip_jsonc_comments(text),
        );
        // Read as written, never converted from an older shape: the service checks the same
        // bytes against the schema (`review`), so a shape it refuses must refuse here too.
        let root: Map<String, Value> = serde_json::from_str(&text)
            .map_err(|error| format!("parse broca config {source}: {error}"))?;
        // A daemon without managed settings does not validate the file against the schema.
        // Refuse unknown root keys here too, before any section reader can ignore them.
        let declared = &schema_document()["properties"];
        if let Some((key, value)) = root.iter().find(|(key, _)| declared.get(*key).is_none()) {
            let members = value
                .as_object()
                .into_iter()
                .flatten()
                .map(|(member, _)| format!("{key}.{member}"))
                .collect::<Vec<_>>();
            let members = if members.is_empty() {
                String::new()
            } else {
                format!(" (contains {})", members.join(", "))
            };
            return Err(format!(
                "broca config {source}: unknown setting {key}{members}"
            ));
        }
        // A switch can stay in older files after its runtime reader is gone. When the daemon
        // doesn't manage settings, this is the only place left to check its type.
        for (key, value) in &root {
            if declared[key]["type"] == "boolean" && !value.is_boolean() {
                return Err(format!("{key} must be true or false"));
            }
        }
        Ok(Self::from_root(root, source))
    }

    /// A view the daemon delivered, already in the schema's shapes: never converted. A view that
    /// isn't an object is read as the empty document; the schema never admits one.
    pub fn from_view(view: &Value, source: &str) -> Self {
        let root = view.as_object().cloned().unwrap_or_default();
        Self::from_root(root, source.into())
    }

    fn from_root(root: Map<String, Value>, source: String) -> Self {
        let text = Value::Object(root.clone()).to_string();
        Self { root, text, source }
    }

    /// Whether the document satisfies the schema advertised to the daemon. The doctor uses this
    /// to leave schema-detectable problems to the service's settings finding, and diagnoses only
    /// the derived-config failures that schema cannot express.
    pub fn accepted_by_declared_schema(&self) -> bool {
        let context = subc_config::ValidationContext::new("broca", None);
        schema()
            .review_tuple(
                &[subc_config::LayerValue::new(
                    subc_config::Layer::User,
                    Value::Object(self.root.clone()),
                )],
                &context,
            )
            .is_ok()
    }

    /// The document as plain JSON text.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The value of the top-level `key`, when the document sets it.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.root.get(key)
    }

    /// The top-level section `key` read as `T`; its default when the document doesn't set it.
    pub fn section<T>(&self, key: &str) -> Result<T, String>
    where
        T: serde::de::DeserializeOwned + Default,
    {
        match self.root.get(key) {
            None => Ok(T::default()),
            Some(value) => {
                serde_json::from_value(value.clone()).map_err(|error| format!("{key}: {error}"))
            }
        }
    }

    /// The whole document read as `T`, for a reader that takes several top-level keys at once.
    pub fn whole<T: serde::de::DeserializeOwned>(&self) -> Result<T, String> {
        serde_json::from_value(Value::Object(self.root.clone()))
            .map_err(|error| format!("parse broca config {}: {error}", self.source))
    }

    /// The document's top-level keys, in the order the document lists them.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.root.keys().map(String::as_str)
    }

    /// Where the document came from, as refusals name it.
    pub fn source(&self) -> &str {
        &self.source
    }
}

/// The schema broca declares to the daemon's managed settings ([`gate`]). Several keys have a
/// shape or meaning here that differs from older files (`max_same_account_wait`,
/// `cache.provider_ttl`, `context_management`, `import.roots`, `account_selection.routing_module`);
/// files are read as written in these shapes, never rewritten.
const SCHEMA: &str = include_str!("schema.json");

/// broca's settings schema, as `config.declare` proposes it to the daemon.
pub(crate) fn schema_document() -> &'static Value {
    static DOCUMENT: std::sync::OnceLock<Value> = std::sync::OnceLock::new();
    DOCUMENT.get_or_init(|| serde_json::from_str(SCHEMA).expect("broca's settings schema is JSON"))
}

/// broca's settings schema, checked. Its tests prove the shipped schema is valid.
pub fn schema() -> &'static subc_config::Schema {
    static SCHEMA_CHECKED: std::sync::OnceLock<subc_config::Schema> = std::sync::OnceLock::new();
    SCHEMA_CHECKED.get_or_init(|| {
        subc_config::Schema::new(schema_document().clone())
            .expect("broca's settings schema is valid")
    })
}

#[cfg(test)]
mod module_page_tests;

#[cfg(test)]
mod schema_tests;

#[cfg(test)]
mod tests {
    use super::Settings;

    #[test]
    fn retired_tool_result_cut_setting_refuses_startup_by_name() {
        assert!(super::schema_document()["properties"]
            .get("tool_results")
            .is_none());
        for cut in [false, true] {
            let file =
                format!(r#"{{"tool_results": {{"cut": {cut}}}, "chatgpt_force_https": true}}"#);
            let error = Settings::parse(&file).unwrap_err();
            assert!(error.contains("unknown setting tool_results"), "{error}");
            let refusal = super::review::review(
                super::schema(),
                &serde_json::json!({"tool_results": {"cut": cut}}),
            )
            .unwrap_err();
            assert_eq!(refusal.path, "/tool_results");
        }
    }

    /// Editors on Windows can save the file with a byte order mark. It reads like the same file
    /// without one, and reading leaves the file's bytes alone.
    #[test]
    fn a_byte_order_mark_changes_nothing() {
        let marked = "\u{feff}{\n  // Mine.\n  \"storage_sync\": {\"full_flush\": true},\n  \"chatgpt_force_https\": true,\n}\n";
        let unmarked = marked.strip_prefix('\u{feff}').unwrap();
        assert_eq!(
            Settings::parse(marked).unwrap(),
            Settings::parse(unmarked).unwrap()
        );

        let dir = broca_test_support::scratch_root().join(format!(
            "settings-bom-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("broca.jsonc");
        std::fs::write(&path, marked.as_bytes()).unwrap();
        assert_eq!(
            Settings::read(&path).unwrap().text(),
            Settings::parse(unmarked).unwrap().text()
        );
        assert_eq!(std::fs::read(&path).unwrap(), marked.as_bytes());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_section_keeps_its_default_unless_the_document_sets_it() {
        let settings = Settings::parse(
            r#"{
                // A comment, and a trailing comma, as broca.jsonc allows.
                "storage_sync": {"full_flush": true},
            }"#,
        )
        .unwrap();
        let set: serde_json::Value = settings.section("storage_sync").unwrap();
        assert_eq!(set["full_flush"], true);
        let unset: Option<u8> = settings.section("import").unwrap();
        assert_eq!(unset, None);
        assert_eq!(settings.keys().collect::<Vec<_>>(), ["storage_sync"]);
    }

    #[test]
    fn an_absent_file_is_an_empty_document_and_a_broken_one_refuses() {
        let dir = broca_test_support::scratch_root().join(format!(
            "settings-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let absent = Settings::read(&dir.join("broca.jsonc")).unwrap();
        assert_eq!(absent.keys().count(), 0);
        std::fs::write(dir.join("broken.jsonc"), "{ not json").unwrap();
        let refused = Settings::read(&dir.join("broken.jsonc")).unwrap_err();
        assert!(refused.contains("broken.jsonc"), "{refused}");
        std::fs::write(dir.join("not-utf8.jsonc"), [0xff, 0xfe, 0x00]).unwrap();
        let refused = Settings::read(&dir.join("not-utf8.jsonc")).unwrap_err();
        assert!(refused.contains("not-utf8.jsonc"), "{refused}");
        let refused = Settings::read(&dir).unwrap_err();
        assert!(refused.contains(&dir.display().to_string()), "{refused}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A current settings file gives the same settings under the service's review and when read
    /// directly as a file, comments and trailing commas included.
    #[test]
    fn a_current_settings_file_gives_the_same_settings_with_and_without_the_gate() {
        let text = r#"{
            // A current settings file, with comments and trailing commas.
            "chatgpt_force_https": true,
            "storage_sync": {"full_flush": true},
            "max_same_account_wait": 30,
            "anthropic_fallbacks": {"mode": "server"},
            "session_storage": {"encryption": "off"},
            "cache": {"provider_ttl": {
                "anthropic": {"kind": "markers", "primary": "1h", "ephemeral": "5m"},
            }},
            "context_management": {"default": {"kind": "none"}},
        }"#;
        let direct = Settings::parse(text).unwrap();
        assert_eq!(
            direct.get("max_same_account_wait"),
            Some(&serde_json::json!(30))
        );

        let snapshot = subc_protocol::config::ConfigLayerSnapshot::file(
            "broca",
            subc_protocol::config::ConfigLayer::User,
            "/synthetic/broca.jsonc",
            Some(text.as_bytes().to_vec()),
        );
        let reply = super::review::review_request(
            super::schema(),
            &subc_protocol::config::ConfigReviewRequest::new(1, vec![snapshot], None),
        );
        assert!(reply.refusals.is_empty(), "{reply:?}");

        let json = crate::cache_routing::strip_trailing_commas(
            &crate::cache_routing::strip_jsonc_comments(text),
        );
        let user = serde_json::from_str::<serde_json::Value>(&json).unwrap();
        let reviewed = super::review::review(super::schema(), &user).unwrap();
        let managed = Settings::from_view(&reviewed.effective, "managed settings");
        // The daemon's view also carries schema defaults (such as empty `projects` maps), so
        // equality holds for what broca builds from the settings: each section's reader output.
        assert_eq!(
            managed.get("chatgpt_force_https"),
            direct.get("chatgpt_force_https")
        );
        assert_eq!(
            crate::config::StorageSyncConfig::from_settings(&managed).unwrap(),
            crate::config::StorageSyncConfig::from_settings(&direct).unwrap()
        );
        assert_eq!(
            crate::config::SessionStorageConfig::from_settings(&managed).unwrap(),
            crate::config::SessionStorageConfig::from_settings(&direct).unwrap()
        );
        assert_eq!(
            crate::config::AnthropicFallbackConfig::from_settings(&managed).unwrap(),
            crate::config::AnthropicFallbackConfig::from_settings(&direct).unwrap()
        );
        assert_eq!(
            crate::config::AccountLimitPauseConfig::from_settings(&managed).unwrap(),
            crate::config::AccountLimitPauseConfig::from_settings(&direct).unwrap()
        );
        assert_eq!(
            crate::context_management::ContextManagementConfig::from_settings(&managed).unwrap(),
            crate::context_management::ContextManagementConfig::from_settings(&direct).unwrap()
        );
        assert_eq!(
            crate::CacheTtlTable::from_settings(&managed).unwrap(),
            crate::CacheTtlTable::from_settings(&direct).unwrap()
        );
    }

    /// Without the gate, an old-shape key or value refuses, naming the key and the shape
    /// expected in its place, instead of being dropped or converted.
    #[test]
    fn old_shape_values_refuse_naming_the_key_and_what_is_expected() {
        use crate::config::{AccountLimitPauseConfig, AnthropicFallbackConfig};

        for (text, key) in [
            (r#"{"tool_results":{"cut":true}}"#, "tool_results"),
            (r#"{"media":{"enabled":true}}"#, "media"),
            (r#"{"billing":{}}"#, "billing"),
            (r#"{"charge_basis":{}}"#, "charge_basis"),
            (r#"{"account_limit_pause":true}"#, "account_limit_pause"),
            (r#"{"refusal_fallback":{}}"#, "refusal_fallback"),
            (r#"{"vault":{}}"#, "vault"),
        ] {
            let error = Settings::parse(text).unwrap_err();
            assert!(error.contains(key), "{text}: {error}");
        }

        for value in [
            r#""max""#,
            r#"{"kind":"minutes","minutes":30}"#,
            r#"{"kind":"max"}"#,
        ] {
            let text = format!(r#"{{"max_same_account_wait":{value}}}"#);
            let settings = Settings::parse(&text).unwrap();
            let error = AccountLimitPauseConfig::from_settings(&settings).unwrap_err();
            assert!(error.contains("max_same_account_wait"), "{error}");
            assert!(error.contains("integer from 0 through 60"), "{error}");
        }

        for (text, key) in [
            (
                r#"{"anthropic_fallbacks":{"server_side":true}}"#,
                "anthropic_fallbacks.server_side",
            ),
            (
                r#"{"anthropic_fallbacks":{"refusal_resend":{"enabled":true}}}"#,
                "anthropic_fallbacks.refusal_resend",
            ),
        ] {
            let settings = Settings::parse(text).unwrap();
            let error = AnthropicFallbackConfig::from_settings(&settings).unwrap_err();
            assert!(error.contains(key), "{text}: {error}");
            assert!(error.contains("anthropic_fallbacks.mode"), "{error}");
        }

        for row in [
            r#"{"primary":"1h","ephemeral":"5m"}"#,
            r#"{"retention":"24h"}"#,
            "{}",
        ] {
            let text = format!(r#"{{"cache":{{"provider_ttl":{{"anthropic":{row}}}}}}}"#);
            let settings = Settings::parse(&text).unwrap();
            let error = crate::CacheTtlTable::from_settings(&settings).unwrap_err();
            assert!(
                error.contains("cache.provider_ttl.anthropic"),
                "{text}: {error}"
            );
            assert!(error.contains("kind"), "{text}: {error}");
        }

        for value in [r#""none""#, r#"{"transform":"ck-mc"}"#] {
            let text = format!(r#"{{"context_management":{{"default":{value}}}}}"#);
            let settings = Settings::parse(&text).unwrap();
            let error =
                crate::context_management::ContextManagementConfig::from_settings(&settings)
                    .unwrap_err();
            assert!(
                error.contains("context_management.default"),
                "{text}: {error}"
            );
            assert!(error.contains("kind"), "{text}: {error}");
        }
    }
}
