//! Why Model Runner calls itself degraded. Each reason has a note for operators (`detail`), which
//! may hold numbers and internal names, and a sentence for the person (`summary`). `ck health` and
//! the apps show a person only the sentence.

use super::*;

use broca_catalog::{CatalogHealth, CatalogUnavailable};
use subc_protocol::session::HealthStatus;

/// The reasons found for one health reply.
#[derive(Default)]
pub(crate) struct Faults {
    notes: Vec<String>,
    sentence: Option<&'static str>,
}

impl Faults {
    /// `sentence` says what the reason means for the person, and what to do if anything helps. The
    /// daemon drops one of more than 200 characters, and one with words after its `ck` command.
    /// Only the first reason's is shown, so the reason that stops the most is added first.
    fn add(&mut self, note: impl Into<String>, sentence: &'static str) {
        self.notes.push(note.into());
        self.sentence.get_or_insert(sentence);
    }

    /// The reply's status, detail and summary. `info` tells operators of something that is no
    /// fault.
    pub(crate) fn report(
        mut self,
        info: Option<String>,
    ) -> (HealthStatus, Option<String>, Option<String>) {
        let status = if self.notes.is_empty() {
            HealthStatus::Ok
        } else {
            HealthStatus::Degraded
        };
        self.notes.extend(info);
        let detail = (!self.notes.is_empty()).then(|| self.notes.join("; "));
        (status, detail, self.sentence.map(str::to_owned))
    }
}

pub(super) const VAULT_AWAY: &str = "Credential Vault doesn't answer, so chats can't use your \
                                     sign-ins right now. See why with `ck health claustrum`.";
pub(super) const VAULT_AWAY_CACHED: &str = "Credential Vault doesn't answer. Chats go on with the \
                                            sign-ins read before, until those run out. See why \
                                            with `ck health claustrum`.";
pub(super) const NO_MODEL_LIST: &str = "The list of AI models hasn't arrived, so no chat can \
                                        start a turn yet. See why with `ck health fusiform`.";
pub(super) const MODEL_LIST_WITHDRAWN: &str =
    "The list of AI models was withdrawn. No chat can go \
                                               on until a new list arrives, which happens by \
                                               itself. See why with `ck health fusiform`.";
pub(super) const OLD_MODEL_LIST: &str = "The list of AI models couldn't be renewed several times. \
                                         Chats go on with the last one as long as Model Catalog \
                                         confirms it. See why with `ck health fusiform`.";
pub(super) const LATE_RESULTS_REBUILD: &str = "Broca is looking up again which tool results its \
                                               chats still wait for. A result that comes later \
                                               than its call can take longer until that's done.";
pub(super) const WITHDRAWAL_FAILED: &str = "A stopped turn couldn't take back everything that it \
                                            still waited for, so an approval card may stay open. \
                                            You can decline it.";
pub(super) const DECISIONS_DAMAGED: &str = "The database for decision requests is damaged, so \
                                             Model Runner refuses those. Your chats work as \
                                             usual. See how to repair it with `ck doctor`.";
pub(super) const DATABASE_REPLACED: &str = "Model Runner found a damaged database and started a \
                                            new one. Your chats aren't kept in it. See what was \
                                            lost with `ck doctor`.";
pub(super) const UNREADABLE_CHATS: &str = "Some stored chats can't be read, so they aren't \
                                           deleted when their time is up. Your other chats work \
                                           as usual.";
pub(super) const BUS_AWAY: &str = "The message hub doesn't answer. Chats work, but the apps may \
                                   show changes late. See why with `ck callosum hub show`.";

/// What one look at the running parts found: the reasons, and the readings that the reply's
/// metrics show as well.
pub(super) struct Reasons {
    pub(super) faults: Faults,
    pub(super) vault: &'static str,
    pub(super) catalog: Option<Result<CatalogHealth, CatalogUnavailable>>,
    /// That the model list is still on its way, which is no fault.
    pub(super) catalog_info: Option<String>,
    pub(super) held_runtime: serde_json::Value,
    pub(super) retention_unreadable: usize,
}

pub(super) fn look(
    vault: &VaultReading,
    now_ms: i64,
    catalog_cache: Option<&broca_catalog::CatalogCache>,
    list_withdrawn: bool,
    registry: &LineageRegistry,
    bus_connector: Option<&NatsConnector>,
    database_faults: &[String],
) -> Reasons {
    let mut faults = Faults::default();
    // First, because it names what a person has to do before any chat goes on.
    if let Some(sentence) = crate::store_key::key_missing(vault.state == VaultGauge::CONNECTED) {
        faults.add(sentence, sentence);
    }
    let vault_metric = match vault.state {
        VaultGauge::CONNECTED => "connected",
        VaultGauge::BROKEN => {
            if vault.serving_cached {
                faults.add(
                    "vault unreachable; serving cached credentials",
                    VAULT_AWAY_CACHED,
                );
            } else {
                let stale_s = (now_ms - vault.last_error_ms).max(0) / 1000;
                let note = format!(
                    "credential vault unreachable (last failure {stale_s}s ago); \
                     runs needing vault auth will fail admission or pause"
                );
                faults.add(note, VAULT_AWAY);
            }
            "broken"
        }
        VaultGauge::DISCONNECTED => {
            faults.add("vault: credentials module not catalog-live", VAULT_AWAY);
            "disconnected"
        }
        _ => "disconnected",
    };
    // Before the other reasons about the list: a withdrawn one isn't renewed either, and the
    // sentence for that says that chats go on.
    if list_withdrawn {
        faults.add("model catalog withdrawn", MODEL_LIST_WITHDRAWN);
    }
    let mut catalog_info = None;
    let catalog = catalog_cache.map(|cache| {
        let health = cache.health(now_ms);
        if let Err(error) = &health {
            catalog_info = note_catalog_absence(cache, error, &mut faults);
        }
        health
    });
    // Repeated refusals degrade, where ordinary staleness does not.
    //
    // A single missed poll is routine and the served LKG is a complete catalog, so
    // staleness alone leaves status Ok. But the completeness guard compares against the
    // identities this cache HOLDS and a refused refresh does not install, so the
    // comparison basis never advances: once a producer serves content that trips it, the
    // refusal repeats for as long as that content is served. The catalog then freezes at
    // the last accepted document while every reading still looks ordinary.
    //
    // Three is one hour at the 30-minute poll interval -- past a restart or a transient
    // producer fault, short of a working day of silent drift.
    //
    // DEGRADING HERE IS CORRECT EVEN THOUGH THE CONDITION USUALLY CLEARS ITSELF, and the
    // distinction is frequency rather than duration. Fusiform reports that their identity
    // set re-converges on their first changed poll -- including re-writing tombstones a
    // restore dropped -- so a refusal is normally bounded by that gap, which they measured
    // at 62 minutes average and 208 at worst. Three refusals is 90 minutes, so the tail of
    // that distribution degrades during a recovery that is working.
    //
    // That is acceptable BECAUSE THE TRIGGER IS RARE. An alarm trains itself away by
    // firing during ORDINARY operation; this one fires only after a producer restore or a
    // genuinely degraded response, both abnormal, and an operator wants to know either
    // happened. The detail below therefore says what to expect rather than implying a
    // human must intervene.
    //
    // WHAT A CLIMBING COUNT DOES AND DOES NOT TELL YOU. It says the expected self-heal has
    // not happened, which is what an operator needs. It does NOT say why, and reading it as
    // evidence about any one cause is the mistake to avoid: a count past 7 (208 minutes,
    // fusiform's worst observed gap over 30 observations, so not a bound) is equally
    // consistent with fusiform being down, their upstream being unreachable so no CHANGED
    // poll occurs at all, models.dev simply being quiet, or their identity set failing to
    // re-converge. Only the last is a defect in the mechanism this threshold assumes.
    //
    // THE DISCRIMINATOR IS ON THE PRODUCER, not here: `ck models status` lists recent polls
    // with outcomes. Changed polls landing while this count climbs puts the re-convergence
    // claim in trouble; nothing changed means the claim is untested and the upstream is
    // quiet. This gauge observes a refusal continuing, which is a different reading from
    // what occurred upstream of it.
    //
    // Either way the response is to look, not to raise the threshold -- raising it hides
    // the only signal that any of these are happening.
    if let Some(Ok(catalog)) = &catalog {
        if catalog.consecutive_refusals >= 3 {
            let note = format!(
                "catalog refresh refused {}x in a row; serving the last accepted catalog. \
                 This normally clears on the producer's next changed poll (measured: 62 \
                 minutes average, 208 worst). Persisting well past that is a real fault{}",
                catalog.consecutive_refusals,
                catalog
                    .refusal_reason
                    .as_deref()
                    .map(|reason| format!(": {reason}"))
                    .unwrap_or_default()
            );
            faults.add(note, OLD_MODEL_LIST);
        }
    }
    let held_runtime = crate::held_runtime::health_gauges();
    if held_runtime["rebuild_required"] == true {
        faults.add(
            "late-results-rebuild-required: intake completeness is unknown",
            LATE_RESULTS_REBUILD,
        );
    }
    note_database_faults(database_faults, &mut faults);
    note_failed_withdrawals(&held_runtime["withdrawals"], &mut faults);
    let retention_unreadable = registry.retention_unreadable_sessions();
    if retention_unreadable > 0 {
        let note = format!(
            "{retention_unreadable} retained logs blocked by unreadability without a current \
             projection"
        );
        faults.add(note, UNREADABLE_CHATS);
    }
    if bus_connector.is_some_and(NatsConnector::bus_unreachable) {
        faults.add("bus_unreachable", BUS_AWAY);
    }
    Reasons {
        faults,
        vault: vault_metric,
        catalog,
        catalog_info,
        held_runtime,
        retention_unreadable,
    }
}

/// A missing model list is a fault once it has had its time to arrive; before that, what the
/// caller may tell operators about the wait.
pub(crate) fn note_catalog_absence(
    cache: &broca_catalog::CatalogCache,
    error: &CatalogUnavailable,
    faults: &mut Faults,
) -> Option<String> {
    let info = cache.poll_warmup_detail(tokio::time::Instant::now().into_std());
    if info.is_none() {
        faults.add(error.to_string(), NO_MODEL_LIST);
    }
    info
}

/// Databases that this start found damaged ([`crate::start_databases::health_faults`]).
fn note_database_faults(database_faults: &[String], faults: &mut Faults) {
    for note in database_faults {
        let sentence = if note == crate::start_databases::DECISION_DB_DAMAGED {
            DECISIONS_DAMAGED
        } else {
            DATABASE_REPLACED
        };
        faults.add(note, sentence);
    }
}

pub(super) fn note_failed_withdrawals(withdrawals: &serde_json::Value, faults: &mut Faults) {
    if withdrawals["failed"].as_u64().unwrap_or(0) > 0 || withdrawals.get("error").is_some() {
        faults.add(
            "provider-held tool.withdraw failures need attention",
            WITHDRAWAL_FAILED,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The daemon's rule for a health `summary`: it drops one that breaks it, and the person then
    /// reads a general line that says nothing.
    #[test]
    fn every_sentence_keeps_the_daemons_rule() {
        for sentence in [
            super::super::StartupBlock::RESTORE.summary,
            VAULT_AWAY,
            VAULT_AWAY_CACHED,
            NO_MODEL_LIST,
            MODEL_LIST_WITHDRAWN,
            OLD_MODEL_LIST,
            LATE_RESULTS_REBUILD,
            DECISIONS_DAMAGED,
            DATABASE_REPLACED,
            WITHDRAWAL_FAILED,
            UNREADABLE_CHATS,
            BUS_AWAY,
        ] {
            let length = sentence.chars().count();
            let limit = subc_protocol::session::HEALTH_SUMMARY_MAX_CHARS;
            assert!(length <= limit, "{length}: {sentence}");
            assert!(!sentence.contains(['\n', '{', '[', '\t']), "{sentence}");
            assert!(!sentence.contains("  "), "{sentence}");
            match sentence.matches('`').count() {
                0 => {}
                2 => {
                    assert!(sentence.ends_with("`."), "{sentence}");
                    assert!(sentence.contains(" `ck "), "{sentence}");
                }
                _ => panic!("{sentence}"),
            }
        }
    }

    /// A decision store that refuses requests needs repair. A database that was replaced works
    /// again, so the person reads another sentence for it.
    #[test]
    fn a_damaged_database_says_whether_it_needs_repair() {
        let shown = |note: &str| {
            let mut faults = Faults::default();
            note_database_faults(&[note.to_owned()], &mut faults);
            faults.report(None)
        };
        let refusing = crate::start_databases::DECISION_DB_DAMAGED;
        for (note, sentence) in [
            (refusing, DECISIONS_DAMAGED),
            ("Model Runner replaced grants.db", DATABASE_REPLACED),
        ] {
            let expected = (
                HealthStatus::Degraded,
                Some(note.into()),
                Some(sentence.into()),
            );
            assert_eq!(shown(note), expected);
        }
    }

    /// Operators read every reason, and the person the first one.
    #[test]
    fn a_reply_names_every_reason_and_shows_the_first_sentence() {
        let mut faults = Faults::default();
        faults.add("vault: credentials module not catalog-live", VAULT_AWAY);
        faults.add("bus_unreachable", BUS_AWAY);
        let (status, detail, summary) = faults.report(Some("a note".into()));
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(
            detail.as_deref(),
            Some("vault: credentials module not catalog-live; bus_unreachable; a note")
        );
        assert_eq!(summary.as_deref(), Some(VAULT_AWAY));
        let quiet = Faults::default().report(Some("a note".into()));
        assert_eq!(quiet, (HealthStatus::Ok, Some("a note".into()), None));
        assert_eq!(
            Faults::default().report(None),
            (HealthStatus::Ok, None, None)
        );
    }
}
