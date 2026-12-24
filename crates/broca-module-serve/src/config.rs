//! Operator policy for model tools. Missing configuration is deliberately conservative:
//! private content stays within the explicitly trusted provider set.

/// How the session store makes its writes durable (`storage_sync` in broca.jsonc). Off by
/// default: on macOS each sync is a plain `fsync`, which survives a broca crash, kill or restart
/// but not a power loss or kernel panic before the drive empties its cache. `full_flush` makes
/// each sync a full flush of the drive's cache (`F_FULLFSYNC`) instead, about 4 ms each, for a
/// machine that can lose power. Other platforms sync fully either way (see
/// `broca_session_store::durable`).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageSyncConfig {
    pub full_flush: bool,
}

impl StorageSyncConfig {
    /// Its section of broca's settings.
    pub fn from_settings(settings: &crate::settings::Settings) -> Result<Self, String> {
        Self::parse(settings.text())
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let text = crate::cache_routing::strip_trailing_commas(
            &crate::cache_routing::strip_jsonc_comments(text),
        );
        let mut file: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&text).map_err(|error| format!("parse storage_sync: {error}"))?;
        match file.remove("storage_sync") {
            None => Ok(Self::default()),
            Some(value) => {
                serde_json::from_value(value).map_err(|error| format!("storage_sync: {error}"))
            }
        }
    }
}

#[cfg(test)]
mod storage_sync_config_tests {
    use super::StorageSyncConfig;
    #[test]
    fn storage_sync_defaults_to_the_plain_sync_and_is_strict() {
        for text in [
            "{}",
            r#"{"storage_sync":{}}"#,
            r#"{"storage_sync":{"full_flush":false}}"#,
        ] {
            assert!(!StorageSyncConfig::parse(text).unwrap().full_flush);
        }
        assert!(
            StorageSyncConfig::parse(r#"{"storage_sync":{"full_flush":true}}"#)
                .unwrap()
                .full_flush
        );
        for text in [
            r#"{"storage_sync":{"full_flush":1}}"#,
            r#"{"storage_sync":{"fullflush":true}}"#,
        ] {
            assert!(StorageSyncConfig::parse(text)
                .unwrap_err()
                .contains("storage_sync"));
        }
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LlmToolsConfig {
    pub private_content_providers: Vec<String>,
}

impl Default for LlmToolsConfig {
    fn default() -> Self {
        Self {
            private_content_providers: vec!["anthropic".into(), "anthropic-platform".into()],
        }
    }
}

impl LlmToolsConfig {
    /// Its section of broca's settings.
    pub fn from_settings(settings: &crate::settings::Settings) -> Result<Self, String> {
        Self::parse(settings.text())
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        #[derive(serde::Deserialize)]
        struct File {
            private_content_providers: Option<Vec<String>>,
        }
        let text = crate::cache_routing::strip_trailing_commas(
            &crate::cache_routing::strip_jsonc_comments(text),
        );
        let file: File = serde_json::from_str(&text)
            .map_err(|error| format!("parse model-tool config: {error}"))?;
        let config = Self {
            private_content_providers: file
                .private_content_providers
                .unwrap_or_else(|| Self::default().private_content_providers),
        };
        if config.private_content_providers.len() > 16
            || config.private_content_providers.iter().any(|provider| {
                provider.is_empty()
                    || provider.len() > 64
                    || !provider
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            })
        {
            return Err("private_content_providers requires at most 16 provider ids, each 1-64 lowercase letters, digits or hyphens".into());
        }
        Ok(config)
    }
}

/// The `anthropic_fallbacks` key of `broca.jsonc`: how a Claude refusal is handled.
///
/// ```jsonc
/// {"anthropic_fallbacks": {"mode": "client"}}
/// ```
///
/// `mode` is `client` (the default: broca retries a refusal on a fallback target and runs
/// refusal rounds), `server` (Anthropic hands a refusal on to another model itself) or `off` (a
/// refusal stands). It is frozen per episode at admission. The fallback targets are fixed in code
/// (`broca_core::refusal_fallback::CLIENT_FALLBACK_TABLE`), with no per-model override.
///
/// The two keys earlier builds read, `server_side` and `refusal_resend`, are gone: settings are
/// read as written, and the schema and this reader refuse either by name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnthropicFallbackConfig {
    pub mode: broca_core::refusal_fallback::RefusalFallbackMode,
}

impl Default for AnthropicFallbackConfig {
    fn default() -> Self {
        Self {
            mode: broca_core::refusal_fallback::RefusalFallbackMode::Client,
        }
    }
}

impl AnthropicFallbackConfig {
    /// Its section of broca's settings.
    pub fn from_settings(settings: &crate::settings::Settings) -> Result<Self, String> {
        Self::parse(settings.text())
    }

    /// Parse the mode out of a whole `broca.jsonc`. The key is strict about its shape: an
    /// unknown member or a malformed value refuses boot rather than being read as a default,
    /// because an operator who wrote the key meant to change behaviour and a silent default
    /// would hide the typo until a refusal surprised them in production.
    pub fn parse(text: &str) -> Result<Self, String> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fallbacks {
            #[serde(default, deserialize_with = "present")]
            mode: Option<broca_core::refusal_fallback::RefusalFallbackMode>,
        }
        // A written key is read as its own type, so `null` is refused rather than read as an
        // absent key.
        fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
        where
            D: serde::Deserializer<'de>,
            T: serde::Deserialize<'de>,
        {
            T::deserialize(deserializer).map(Some)
        }
        let text = crate::cache_routing::strip_trailing_commas(
            &crate::cache_routing::strip_jsonc_comments(text),
        );
        let mut file: serde_json::Map<String, serde_json::Value> = serde_json::from_str(&text)
            .map_err(|error| format!("parse anthropic_fallbacks: {error}"))?;
        for legacy in [
            "refusal_fallback",
            "anthropic_refusal_fallback",
            "anthropic_server_side_fallback",
        ] {
            if file.contains_key(legacy) {
                return Err(format!(
                    "{legacy}: retired root key; configure anthropic_fallbacks.mode instead"
                ));
            }
        }
        let Some(block) = file.remove("anthropic_fallbacks") else {
            return Ok(Self::default());
        };
        for retired in ["server_side", "refusal_resend"] {
            if block.get(retired).is_some() {
                return Err(format!(
                    "anthropic_fallbacks.{retired}: removed; anthropic_fallbacks.mode replaced it"
                ));
            }
        }
        let fallbacks: Fallbacks = serde_json::from_value(block)
            .map_err(|error| format!("anthropic_fallbacks.mode: {error}"))?;
        Ok(fallbacks
            .mode
            .map_or_else(Self::default, |mode| Self { mode }))
    }
}

/// What admission asks of the catalog for one episode under an [`AnthropicFallbackConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FallbackAdmission {
    /// Ask Anthropic to hand a refusal on itself, where the model and auth allow it.
    pub server_side: bool,
    /// Freeze a client-mode fallback plan, where the model has a table entry and the episode
    /// is eligible.
    pub client_plan: bool,
}

impl AnthropicFallbackConfig {
    /// What admission asks for: `server` the server-side hand-off, `client` a plan for a fresh
    /// episode (a resume keeps what its recorded config froze), `off` neither.
    pub fn admission(&self, fresh_episode: bool) -> FallbackAdmission {
        use broca_core::refusal_fallback::RefusalFallbackMode;
        FallbackAdmission {
            server_side: self.mode == RefusalFallbackMode::Server,
            client_plan: fresh_episode && self.mode == RefusalFallbackMode::Client,
        }
    }
}

#[cfg(test)]
mod anthropic_fallback_config_tests {
    use super::AnthropicFallbackConfig;
    use broca_core::refusal_fallback::RefusalFallbackMode;

    #[test]
    fn the_mode_defaults_to_client_and_reads_each_value() {
        for text in ["{}", r#"{"anthropic_fallbacks": {}}"#] {
            assert_eq!(
                AnthropicFallbackConfig::parse(text).unwrap().mode,
                RefusalFallbackMode::Client,
                "{text}"
            );
        }
        for mode in [
            RefusalFallbackMode::Client,
            RefusalFallbackMode::Server,
            RefusalFallbackMode::Off,
        ] {
            let text = format!(
                r#"{{"anthropic_fallbacks": {{"mode": "{}"}}}}"#,
                mode.as_str()
            );
            assert_eq!(AnthropicFallbackConfig::parse(&text).unwrap().mode, mode);
        }
    }

    #[test]
    fn each_mode_asks_admission_for_its_own_fallback() {
        let config = |mode| AnthropicFallbackConfig { mode };
        for (mode, fresh, server_side, client_plan) in [
            (RefusalFallbackMode::Client, true, false, true),
            (RefusalFallbackMode::Client, false, false, false),
            (RefusalFallbackMode::Server, true, true, false),
            (RefusalFallbackMode::Server, false, true, false),
            (RefusalFallbackMode::Off, true, false, false),
        ] {
            assert_eq!(
                config(mode).admission(fresh),
                super::FallbackAdmission {
                    server_side,
                    client_plan
                },
                "{mode:?}, fresh {fresh}"
            );
        }
    }

    /// The keys earlier builds read are refused by name, alone or beside `mode`, as are a
    /// misspelt or null mode, an unknown member, and the retired root keys.
    #[test]
    fn removed_keys_and_malformed_values_refuse_by_name() {
        for (block, named) in [
            (
                r#"{"server_side": true}"#,
                "anthropic_fallbacks.server_side",
            ),
            (
                r#"{"refusal_resend": {"enabled": true}}"#,
                "anthropic_fallbacks.refusal_resend",
            ),
            (
                r#"{"mode": "client", "server_side": false}"#,
                "anthropic_fallbacks.server_side",
            ),
            (r#"{"mode": "clients"}"#, "clients"),
            (r#"{"mode": null}"#, "mode"),
            (r#"{"modes": "client"}"#, "modes"),
        ] {
            let error =
                AnthropicFallbackConfig::parse(&format!(r#"{{"anthropic_fallbacks": {block}}}"#))
                    .unwrap_err();
            assert!(error.contains(named), "{block}: {error}");
        }
        for key in [
            "refusal_fallback",
            "anthropic_refusal_fallback",
            "anthropic_server_side_fallback",
        ] {
            let error =
                AnthropicFallbackConfig::parse(&format!(r#"{{"{key}": {{}}}}"#)).unwrap_err();
            assert!(error.contains(key), "{error}");
        }
    }
}

/// Root-level same-account wait cap loaded at boot. Consent is frozen at admission.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AccountLimitPauseConfig {
    pub max_same_account_wait: broca_core::SameAccountWait,
}

impl AccountLimitPauseConfig {
    /// Its section of broca's settings: a number of minutes from 0 through 60. Older tagged
    /// forms and `"max"` refuse by name rather than converting.
    pub fn from_settings(settings: &crate::settings::Settings) -> Result<Self, String> {
        let max_same_account_wait = match settings.get("max_same_account_wait") {
            None => broca_core::SameAccountWait::default(),
            Some(value) => match value.as_u64().filter(|minutes| *minutes <= 60) {
                Some(minutes) => broca_core::SameAccountWait::Minutes(minutes),
                None => {
                    return Err("max_same_account_wait must be an integer from 0 through 60".into())
                }
            },
        };
        Ok(Self {
            max_same_account_wait,
        })
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        Self::from_settings(&crate::settings::Settings::parse(text)?)
    }
}

#[cfg(test)]
mod account_limit_pause_config_tests {
    use super::AccountLimitPauseConfig;

    #[test]
    fn max_same_account_wait_defaults_and_typed_values() {
        for text in ["{}", r#"{"storage_sync":{"full_flush":true}}"#] {
            assert_eq!(
                AccountLimitPauseConfig::parse(text)
                    .unwrap()
                    .max_same_account_wait,
                broca_core::SameAccountWait::Minutes(15)
            );
        }
        for (value, expected) in [
            ("0", broca_core::SameAccountWait::Minutes(0)),
            ("42", broca_core::SameAccountWait::Minutes(42)),
            ("60", broca_core::SameAccountWait::Minutes(60)),
        ] {
            assert_eq!(
                AccountLimitPauseConfig::parse(&format!(r#"{{"max_same_account_wait":{value}}}"#))
                    .unwrap()
                    .max_same_account_wait,
                expected
            );
        }
        for value in [
            "null",
            "true",
            "false",
            "-1",
            "61",
            "1.5",
            "1.0",
            "\"15\"",
            "\"MAX\"",
            "{}",
            "[]",
            "\"max\"",
            r#"{"kind":"minutes","minutes":90}"#,
            r#"{"kind":"max"}"#,
        ] {
            let error =
                AccountLimitPauseConfig::parse(&format!(r#"{{"max_same_account_wait":{value}}}"#))
                    .unwrap_err();
            assert!(error.contains("max_same_account_wait"), "{value}: {error}");
            assert!(
                error.contains("integer from 0 through 60"),
                "{value}: {error}"
            );
        }
    }

    /// `account_limit_pause` was replaced by `max_same_account_wait`. Settings are read as
    /// written now, so the removed key refuses by name instead of being dropped.
    #[test]
    fn the_removed_account_limit_pause_key_is_refused_by_name() {
        for value in ["true", "false", "null", "1", "{}", "[]", "\"bad\""] {
            let error =
                AccountLimitPauseConfig::parse(&format!(r#"{{"account_limit_pause":{value}}}"#))
                    .unwrap_err();
            assert!(error.contains("account_limit_pause"), "{value}: {error}");
        }
    }
}

/// Whether this module offers to move chats between harnesses: `harness_switch` in `broca.jsonc`,
/// off when absent. It is read once at boot, because `role.describe` must say the same for as
/// long as the module runs. The key goes away when every module offers it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HarnessSwitchConfig {
    pub offered: bool,
}

impl HarnessSwitchConfig {
    pub fn from_settings(settings: &crate::settings::Settings) -> Result<Self, String> {
        match settings.get("harness_switch") {
            None => Ok(Self::default()),
            Some(serde_json::Value::Bool(offered)) => Ok(Self { offered: *offered }),
            Some(_) => Err("harness_switch must be true or false".into()),
        }
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        Self::from_settings(&crate::settings::Settings::parse(text)?)
    }

    /// What to offer when this module reads other modules' parts in `folders`.
    pub fn switch(
        self,
        folders: &[broca_module::chat_parts::PartFolder],
    ) -> Option<broca_module::sealed_history::offer::HarnessSwitch> {
        use broca_module::sealed_history::offer::HarnessSwitch;
        self.offered.then(|| HarnessSwitch::reading(folders))
    }
}

#[cfg(test)]
mod harness_switch_config_tests {
    use super::HarnessSwitchConfig;

    /// Chats are offered to move only where somebody wrote `true`. Anything that isn't a boolean
    /// refuses the configuration instead of being read as a default.
    #[test]
    fn moving_chats_is_off_unless_the_setting_turns_it_on() {
        for (text, offered) in [
            ("{}", false),
            (r#"{"harness_switch": false}"#, false),
            (r#"{"harness_switch": true}"#, true),
        ] {
            let config = HarnessSwitchConfig::parse(text).unwrap();
            assert_eq!(config.offered, offered, "{text}");
            assert_eq!(config.switch(&[]).is_some(), offered, "{text}");
        }
        for value in ["null", "1", r#""on""#, "{}", "[]"] {
            let refused = HarnessSwitchConfig::parse(&format!(r#"{{"harness_switch": {value}}}"#));
            assert!(refused.unwrap_err().contains("harness_switch"), "{value}");
        }
    }
}

/// Where a head's file-source import may read from: `import.roots` in `broca.jsonc`, each an
/// absolute folder. Absent, broca's own import folder under its state root is the only root,
/// the folder Thalamus's `session.export` writes to. A source is read only under a root,
/// resolved after symlinks, and deleted after its import only inside broca's own folder. Loaded
/// once at boot and handed to the session store's runtime (`StoreRuntime::with_import_roots`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ImportConfig {
    pub roots: Option<Vec<std::path::PathBuf>>,
}

impl ImportConfig {
    /// Its section of broca's settings.
    pub fn from_settings(settings: &crate::settings::Settings) -> Result<Self, String> {
        Self::parse(settings.text())
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        #[derive(serde::Deserialize)]
        struct File {
            #[serde(default)]
            import: Option<Section>,
        }
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Section {
            #[serde(default)]
            roots: Option<Vec<std::path::PathBuf>>,
        }
        let text = crate::cache_routing::strip_trailing_commas(
            &crate::cache_routing::strip_jsonc_comments(text),
        );
        let file = serde_json::from_str::<File>(&text).map_err(|e| format!("parse import: {e}"))?;
        // An empty list, the settings' default, means broca's own import folder, as no list does.
        let roots = file
            .import
            .and_then(|section| section.roots)
            .filter(|roots| !roots.is_empty());
        if let Some(root) = roots.iter().flatten().find(|root| !root.is_absolute()) {
            return Err(format!(
                "import.roots holds {}, which is not an absolute folder",
                root.display()
            ));
        }
        Ok(Self { roots })
    }
}

/// How the session store is configured: `session_storage` in `broca.jsonc`.
///
/// `encryption`, `"on"` (the default) or `"off"`, chooses the mode of the sessions created from
/// now on: encrypted, or plain, stored without encryption and served without the deployment key.
/// A session keeps the mode it was created in, so changing it leaves existing sessions as they
/// are, and a deployment can hold both kinds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionStorageConfig {
    pub encryption: Encryption,
}

/// `session_storage.encryption`: whether the sessions the session store creates are encrypted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Encryption {
    #[default]
    On,
    Off,
}

impl SessionStorageConfig {
    /// The mode of the sessions the session store creates.
    pub fn new_sessions(&self) -> broca_session_store::keys::Cipher {
        match self.encryption {
            Encryption::On => broca_session_store::keys::Cipher::XChaCha20Poly1305,
            Encryption::Off => broca_session_store::keys::Cipher::None,
        }
    }

    /// Its section of broca's settings.
    pub fn from_settings(settings: &crate::settings::Settings) -> Result<Self, String> {
        Self::parse(settings.text())
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        #[derive(serde::Deserialize)]
        struct File {
            #[serde(default)]
            session_storage: Option<Section>,
        }
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Section {
            #[serde(default)]
            encryption: Option<Encryption>,
        }
        let text = crate::cache_routing::strip_trailing_commas(
            &crate::cache_routing::strip_jsonc_comments(text),
        );
        let file = serde_json::from_str::<File>(&text)
            .map_err(|e| format!("parse session_storage: {e}"))?;
        let section = file.session_storage;
        let defaults = Self::default();
        Ok(Self {
            encryption: section
                .and_then(|section| section.encryption)
                .unwrap_or(defaults.encryption),
        })
    }
}

#[cfg(test)]
mod session_storage_config_tests {
    use super::{Encryption, SessionStorageConfig};
    use broca_session_store::keys::Cipher;

    /// Encryption is on unless `session_storage.encryption` turns it off, which makes the
    /// sessions created from then on plain. Any other value refuses the configuration.
    #[test]
    fn encryption_is_on_unless_session_storage_turns_it_off() {
        let default = SessionStorageConfig::parse(r#"{"session_storage": {}}"#).unwrap();
        assert_eq!(default.encryption, Encryption::On);
        assert_eq!(default.new_sessions(), Cipher::XChaCha20Poly1305);
        let on =
            SessionStorageConfig::parse(r#"{"session_storage": {"encryption": "on"}}"#).unwrap();
        assert_eq!(on.new_sessions(), Cipher::XChaCha20Poly1305);
        let off =
            SessionStorageConfig::parse(r#"{"session_storage": {"encryption": "off"}}"#).unwrap();
        assert_eq!(off.encryption, Encryption::Off);
        assert_eq!(off.new_sessions(), Cipher::None);
        for refused in [r#""none""#, r#""OFF""#, "false", "0"] {
            assert!(
                SessionStorageConfig::parse(&format!(
                    r#"{{"session_storage": {{"encryption": {refused}}}}}"#
                ))
                .is_err(),
                "{refused}"
            );
        }
    }
}

#[cfg(test)]
mod import_config_tests {
    use super::ImportConfig;

    #[test]
    fn import_roots_default_to_brocas_import_folder() {
        assert_eq!(ImportConfig::parse("{}").unwrap(), ImportConfig::default());
        // An absolute folder on the platform the test runs on.
        let root = if cfg!(windows) {
            r"C:\srv\heads"
        } else {
            "/srv/heads"
        };
        let config = ImportConfig::parse(&format!(
            r#"{{"import": {{"roots": [{},],}}, // a comment
            }}"#,
            serde_json::Value::from(root)
        ))
        .unwrap();
        assert_eq!(config.roots, Some(vec![root.into()]));
        assert!(ImportConfig::parse(r#"{"import": {"roots": ["heads"]}}"#).is_err());
        assert!(ImportConfig::parse(r#"{"import": {"root": ["/x"]}}"#).is_err());
    }
}
