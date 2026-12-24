//! Handing a frozen chat's messages in use to another runner: the export, the pages it is read
//! by, and its release.
//!
//! The export stores only a receipt. A page is cut from a package that is made again from the
//! frozen session (`crate::move_package`), and kept in memory for the page after it.
//!
//! A package's id begins with the address of its session. Whoever reads one names nothing else:
//! the reader's own route is bound to another session, and no index of packages is kept.

use std::sync::Arc;

use broca_protocol::{BindPrincipal, SendScope};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::codec::hex;
use broca_session_store::fold::operations::{HarnessExport, Operations};
use broca_session_store::keys::random_id;
use broca_session_store::record::HarnessPackage;
use broca_session_store::session::{NoPartRef, Position, Session};
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::sealed::{ExportAnswer, ExportMedia, ExportRequest, SealedPart};

use super::leaving::{may_move, MAX_MOVE_ID, MAX_REQUEST_KEY};
use super::{LineageKey, LineageRegistry, OpenError, RegistryHandle};
use crate::chat_border::Served;
use crate::move_package::{
    self, BuildError, Held, MadeFrom, Order, Package, PackageMedium, Packages, PAGE_MAX,
};
use crate::serve::ServeError;
use crate::store_export::ExportError;
use crate::store_import::{RecordExportCommand, StoreCommand, StoreOutcome};
use crate::store_open::StoreRuntime;

type View = crate::store_read::StoredView<LocalBackend>;

/// How long the pages of a package are served.
const LIFETIME_MS: u64 = 24 * 60 * 60 * 1_000;

/// The longest ids a request may carry, in characters. A receipt holds no longer ones.
const MAX_READER: usize = 256;
const MAX_THROUGH_MID: usize = 1_024;

/// Why an export, a page or a release was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PackageError {
    InvalidParams {
        field: &'static str,
        message: String,
    },
    /// The chat can't be handed over, whoever asks and whenever.
    Unsupported(String),
    /// The session runs under another harness name than the one this runner exports.
    OtherHarness(String),
    /// The caller is neither the session's owner nor the module the package is for.
    NotPermitted,
    /// The request's key made an export with other parameters.
    KeyReused,
    /// The session isn't frozen by this move, or isn't idle yet.
    NotFrozen(&'static str),
    /// The session has a newer message than the one the caller wants the package to go through.
    SourceAdvanced {
        newest_mid: String,
    },
    Gone,
    /// Older messages of the chat are in sealed parts, and the request doesn't say that they
    /// stay there.
    HistoryRequired,
    /// The request says that messages stay in sealed parts, and the chat has none to name.
    HistoryUnavailable(&'static str),
    /// The session's chat runs in another session already.
    SessionLeft,
    /// Something is in the way that passes; the same request may succeed later.
    Transient(String),
}

impl PackageError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidParams { .. } => errors::INVALID_PARAMS,
            Self::Unsupported(_) | Self::OtherHarness(_) => errors::HARNESS_MOVE_UNSUPPORTED,
            Self::NotPermitted => errors::HARNESS_MOVE_NOT_PERMITTED,
            Self::KeyReused => errors::HARNESS_MOVE_KEY_REUSED,
            Self::NotFrozen(_) => errors::HARNESS_MOVE_NOT_FROZEN,
            Self::SourceAdvanced { .. } => errors::HARNESS_MOVE_SOURCE_ADVANCED,
            Self::Gone => errors::HARNESS_MOVE_PACKAGE_GONE,
            Self::HistoryRequired => errors::SEALED_HISTORY_REQUIRED,
            Self::HistoryUnavailable(_) => errors::SEALED_HISTORY_UNAVAILABLE,
            Self::SessionLeft => errors::SESSION_LEFT,
            Self::Transient(_) => errors::TRANSIENT,
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::InvalidParams { message, .. }
            | Self::Unsupported(message)
            | Self::Transient(message) => message.clone(),
            Self::OtherHarness(_) => "this runner exports no chats of the session's harness".into(),
            Self::NotPermitted => {
                "only the session's owner and the package's reader may do this".into()
            }
            Self::KeyReused => "the request key belongs to an export with other parameters".into(),
            Self::NotFrozen(reason) => format!("the session can't be exported yet: {reason}"),
            Self::SourceAdvanced { .. } => {
                "the session's newest message isn't the one the export names".into()
            }
            Self::Gone => "the package isn't there any more; export the session again".into(),
            Self::HistoryRequired => {
                "the chat's older messages are in sealed parts, which this export doesn't name"
                    .into()
            }
            Self::HistoryUnavailable(reason) => {
                format!("the chat's sealed parts can't be named: {reason}")
            }
            Self::SessionLeft => OpenError::SessionLeft.to_string(),
        }
    }

    /// The refusal's `detail`, when its code has one.
    pub fn detail(&self) -> Option<serde_json::Value> {
        Some(match self {
            Self::InvalidParams { field, .. } => serde_json::json!({ "field": field }),
            Self::Unsupported(_) => serde_json::json!({ "harness": move_package::HARNESS }),
            Self::OtherHarness(harness) => serde_json::json!({ "harness": harness }),
            Self::SourceAdvanced { newest_mid } => serde_json::json!({ "newest_mid": newest_mid }),
            Self::HistoryUnavailable(reason) => serde_json::json!({ "reason": reason }),
            _ => return None,
        })
    }

    fn invalid(field: &'static str, message: impl Into<String>) -> Self {
        let message = message.into();
        Self::InvalidParams { field, message }
    }
}

impl From<OpenError> for PackageError {
    fn from(error: OpenError) -> Self {
        match error {
            OpenError::SessionLeft => Self::SessionLeft,
            error => Self::Transient(error.to_string()),
        }
    }
}

impl From<ServeError> for PackageError {
    fn from(error: ServeError) -> Self {
        crate::store_reads::open_error(error).into()
    }
}

/// Some bytes of a package or of a file it names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub bytes: Vec<u8>,
    /// Where the next page starts, or `None` after the last one.
    pub next_offset: Option<u64>,
}

impl LineageRegistry {
    /// Exports the messages that the frozen session `key` has in use, for the module
    /// `request.reader`, and answers how large the package is. The same request again answers the
    /// same.
    ///
    /// The session has to be frozen by the request's move and to have nothing left to do.
    pub async fn export_session(
        &self,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        request: &ExportRequest,
    ) -> Result<ExportAnswer, PackageError> {
        for (field, text, max) in [
            ("move_id", &request.move_id, MAX_MOVE_ID),
            ("through_mid", &request.through_mid, MAX_THROUGH_MID),
            ("reader", &request.reader, MAX_READER),
            ("request_key", &request.request_key, MAX_REQUEST_KEY),
        ] {
            if text.is_empty() || text.chars().nth(max).is_some() {
                let message = format!("{field} must have 1 to {max} characters");
                return Err(PackageError::invalid(field, message));
            }
        }
        let not_frozen = PackageError::NotFrozen("it isn't frozen by this move");
        let Some(runtime) = self.store_holding(key)? else {
            return Err(not_frozen);
        };
        let addr = SessionAddr(broca_core::session_addr(key));
        // Before anything else, so that nobody else learns even that the chat went on elsewhere.
        let ownership = self.owner_ownership(key).await?;
        if !may_move(&ownership, principal, scope) {
            return Err(PackageError::NotPermitted);
        }
        runtime.refuse_left(&addr)?;
        // The header names the harness by the one word that this runner exports, and the chat's
        // compaction provider finds what it knows of the chat by the session's own.
        if key.harness != move_package::HARNESS {
            return Err(PackageError::OtherHarness(key.harness.clone()));
        }
        let view = self.package_view(&runtime, key).await?;
        let view = view.ok_or_else(|| not_frozen.clone())?;
        let freeze = view.operations.harness_freeze.as_ref();
        let freeze = freeze.filter(|freeze| freeze.move_id() == request.move_id);
        let freeze = freeze.ok_or(not_frozen)?;
        if let Some(export) = freeze.export_by_key(&request.request_key) {
            return repeated(export, request);
        }
        if let Some(reason) = crate::store_open::left::unfinished(&view.operations) {
            return Err(PackageError::NotFrozen(reason));
        }
        let sealed = sealed_for(&view, request.sealed).await?;
        let newest_mid = newest_mid(&view, sealed.as_deref().unwrap_or_default()).await?;
        if newest_mid != request.through_mid {
            return Err(PackageError::SourceAdvanced { newest_mid });
        }

        let order = Order {
            package_id: format!("{}.{}", addr.0, hex(&random_id().0)),
            runner_module: runtime.executor().runner_module().to_owned(),
            sealed,
            created_at_ms: self.now_ms(),
        };
        let packages = &self.inner.packages;
        let making = packages.making.lock().await;
        let package = make(packages, &runtime, key, &view, &order)
            .await
            .map_err(cant_build)?;
        check_media(&view, &package).await?;
        let checked = Arc::clone(&package);
        // Reading all lines again takes a processor for a while.
        tokio::task::spawn_blocking(move || checked.check())
            .await
            .map_err(|error| PackageError::Transient(error.to_string()))?
            .map_err(cant_build)?;
        let receipt = HarnessPackage {
            request_key: request.request_key.clone(),
            reader: request.reader.clone(),
            through_mid: request.through_mid.clone(),
            after: border(order.sealed.as_deref().unwrap_or_default()),
            bytes: package.length(),
            sha256: package.sha256.clone(),
            entries: package.count,
            media: package.media.len() as u64,
            media_bytes: package.media_bytes,
            created_at_ms: order.created_at_ms,
            sealed: request.sealed.then_some(true),
        };
        // Kept before it is recorded, so that packages in memory are counted at all times.
        packages.keep(
            &addr.0,
            Held {
                package_id: order.package_id.clone(),
                receipt: receipt.clone(),
                package,
                made_from: MadeFrom::of(&*view),
                seen_at: None,
            },
        );
        drop(making);
        let command = RecordExportCommand {
            move_id: request.move_id.clone(),
            package_id: order.package_id.clone(),
            receipt,
        };
        let command = StoreCommand::RecordExport(Box::new(command));
        let recorded = match self.route_store_command(key, command).await {
            Ok(StoreOutcome::Exported(export)) if export.package_id == order.package_id => {
                return Ok(answer(&export));
            }
            // Another request with this key was faster.
            Ok(StoreOutcome::Exported(export)) => repeated(&export, request),
            Ok(StoreOutcome::NotFrozen | StoreOutcome::Refused(_)) => {
                Err(PackageError::NotFrozen("it changed while it was exported"))
            }
            Ok(StoreOutcome::Transient(message)) => Err(PackageError::Transient(message)),
            Ok(other) => Err(PackageError::Transient(format!(
                "the export was answered {other:?}"
            ))),
            Err(error) => Err(error.into()),
        };
        packages.forget(&addr.0, Some(&order.package_id));
        recorded
    }

    /// A page of the package `package_id`, for its reader or the session's owner.
    pub async fn package_page(
        &self,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        package_id: &str,
        offset: u64,
        limit: u64,
    ) -> Result<Page, PackageError> {
        let key = self.session_of_package(package_id)?;
        let held = self.package(&key, principal, scope, package_id).await?;
        check_limit(limit)?;
        let page = held.package.page(offset, limit);
        let (bytes, next_offset) = page.ok_or_else(past_the_end)?;
        Ok(Page { bytes, next_offset })
    }

    /// A page of the file that the package `package_id` calls `media_ref`, for the package's reader
    /// or the session's owner.
    ///
    /// A stored file is sealed and checked as one piece, so none of its bytes can be trusted, or
    /// served, before all are read: reading only the page's range would skip that check. The file
    /// is read into the 64 MiB of memory that `session.media_read` shares, which the largest file a
    /// chat takes just fits, and pages are cut from there until other files need the room.
    pub async fn media_page(
        &self,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        package_id: &str,
        media_ref: &str,
        offset: u64,
        limit: u64,
    ) -> Result<Page, PackageError> {
        let key = &self.session_of_package(package_id)?;
        let held = self.package(key, principal, scope, package_id).await?;
        let medium =
            held.package.media.get(media_ref).ok_or_else(|| {
                PackageError::invalid("media_ref", "the package names no such file")
            })?;
        check_limit(limit)?;
        let cut = move_package::cut(medium.bytes, offset, limit);
        let (from, to, next_offset) = cut.ok_or_else(past_the_end)?;
        let Some(store) = self.store_holding(key)? else {
            return Err(PackageError::Gone);
        };
        let _reading = self.inner.packages.reading.lock().await;
        let stored = crate::uploads::stored_medium(self, &store, key, &medium.sha256).await?;
        let unread = || PackageError::Transient("the file couldn't be read; try again".into());
        let stored = stored.ok_or_else(unread)?;
        let bytes = stored.bytes.map_err(|error| {
            tracing::warn!(session = ?key, digest = %medium.sha256, error, "read a file of an exported message");
            unread()
        })?;
        let bytes = bytes.get(from..to).ok_or_else(unread)?.to_vec();
        Ok(Page { bytes, next_offset })
    }

    /// Lets the package `package_id` go. Its pages are gone from then on, also after a restart.
    /// Does nothing for a package that is gone already.
    pub async fn release_package(
        &self,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        package_id: &str,
    ) -> Result<(), PackageError> {
        let key = match self.session_of_package(package_id) {
            Err(PackageError::Gone) => return Ok(()),
            key => key?,
        };
        let Some(runtime) = self.store_holding(&key)? else {
            return Ok(());
        };
        let ownership = self.owner_ownership(&key).await?;
        if !may_move(&ownership, principal, scope) {
            return Err(PackageError::NotPermitted);
        }
        let addr = SessionAddr(broca_core::session_addr(&key));
        if runtime.left_mark(&addr)?.is_some() {
            return Ok(());
        }
        let view = self.package_view(&runtime, &key).await?;
        let export = view.as_ref().and_then(|view| exported(view, package_id));
        if export.is_some_and(|export| export.released != Some(true)) {
            let command = StoreCommand::ReleasePackage(package_id.to_owned());
            match self.route_store_command(&key, command).await? {
                StoreOutcome::PackageReleased => {}
                StoreOutcome::Transient(message) => return Err(PackageError::Transient(message)),
                // A run is going, so the freeze was lifted, and its packages went with it.
                StoreOutcome::Refused(_) => {}
                other => {
                    let message = format!("the release was answered {other:?}");
                    return Err(PackageError::Transient(message));
                }
            }
        }
        self.inner.packages.forget(&addr.0, Some(package_id));
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn packages(&self) -> &Arc<Packages> {
        &self.inner.packages
    }

    /// The session whose package `package_id` is.
    pub fn session_of_package(&self, package_id: &str) -> Result<LineageKey, PackageError> {
        let addr = package_id.split_once('.').map(|(addr, _)| addr);
        let addr = addr.filter(|addr| broca_records::part_names::is_address(addr));
        let addr = SessionAddr(addr.ok_or(PackageError::Gone)?.to_owned());
        let runtime = self.store_runtime().ok_or_else(|| {
            PackageError::Transient("the session store isn't open yet; try again".into())
        })?;
        let head = runtime.stored_head_at(&addr).map_err(|error| {
            tracing::warn!(session = %addr.0, error, "look for the session of a package");
            PackageError::Transient("the package's session couldn't be read; try again".into())
        })?;
        let triple = head.ok_or(PackageError::Gone)?.triple;
        Ok(LineageKey::new(
            triple.project_root,
            triple.harness,
            triple.session,
        ))
    }

    /// The package `package_id` of the session `key`, from memory or made again, if it may be read
    /// by the caller and is still there. Writes nothing.
    ///
    /// The session's head and the length of its log are read for every page. The session itself is
    /// loaded only when it was written since the page before.
    async fn package(
        &self,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        package_id: &str,
    ) -> Result<Held, PackageError> {
        let Some(runtime) = self.store_holding(key)? else {
            return Err(PackageError::Gone);
        };
        let addr = SessionAddr(broca_core::session_addr(key));
        let packages = &self.inner.packages;
        if runtime.left_mark(&addr)?.is_some() {
            packages.forget(&addr.0, None);
            // Its packages are gone, which only their readers and the session's owner hear.
            let view = runtime.current_view(key).await?;
            if let Some(export) = view.as_ref().and_then(|view| exported(view, package_id)) {
                self.admit(key, principal, scope, &export.receipt).await?;
            }
            return Err(PackageError::Gone);
        }
        let position = stored_position(&runtime, key, &addr).await?;
        let held = packages.get(&addr.0, package_id);
        if let Some(held) = held.filter(|held| position.is_some() && held.seen_at == position) {
            self.admit(key, principal, scope, &held.receipt).await?;
            self.check_age(&addr, package_id, &held.receipt)?;
            return Ok(held);
        }
        let view = self.package_view(&runtime, key).await?;
        let view = view.ok_or(PackageError::Gone)?;
        let export = exported(&view, package_id).ok_or_else(|| {
            packages.forget(&addr.0, Some(package_id));
            PackageError::Gone
        })?;
        let receipt = &export.receipt;
        self.admit(key, principal, scope, receipt).await?;
        if export.released == Some(true) {
            packages.forget(&addr.0, Some(package_id));
            return Err(PackageError::Gone);
        }
        self.check_age(&addr, package_id, receipt)?;
        // Under one freeze a later view can still be applied and more messages sealed. A package
        // from before isn't the session's any more, though it is in memory.
        let made_from = MadeFrom::of(&*view);
        let current = |held: &Held| held.made_from == made_from;
        if let Some(held) = packages.get(&addr.0, package_id).filter(current) {
            packages.seen(&addr.0, package_id, view.position());
            return Ok(held);
        }

        let _making = packages.making.lock().await;
        // Whoever held it before may have made this very package.
        if let Some(held) = packages.get(&addr.0, package_id).filter(current) {
            return Ok(held);
        }
        packages.forget(&addr.0, Some(package_id));
        let sealed = match sealed_for(&view, receipt.leaves_sealed()).await {
            Ok(sealed) => sealed,
            Err(PackageError::Transient(message)) => return Err(PackageError::Transient(message)),
            Err(_) => return Err(PackageError::Gone),
        };
        let order = Order {
            package_id: package_id.to_owned(),
            runner_module: runtime.executor().runner_module().to_owned(),
            sealed,
            created_at_ms: receipt.created_at_ms,
        };
        let made = make(packages, &runtime, key, &view, &order).await;
        let package = match made {
            Ok(package) if package.sha256 == receipt.sha256 => package,
            // The freeze sealed more since, or another build exported it, whose lines this one
            // doesn't write.
            Ok(_) => {
                tracing::warn!(session = %addr.0, "an exported package isn't the same any more");
                return Err(PackageError::Gone);
            }
            Err(error) => {
                return Err(match cant_build(error) {
                    PackageError::Transient(message) => PackageError::Transient(message),
                    _ => PackageError::Gone,
                })
            }
        };
        let held = Held {
            package_id: package_id.to_owned(),
            receipt: receipt.clone(),
            package,
            made_from,
            seen_at: Some(view.position()),
        };
        packages.keep(&addr.0, held.clone());
        Ok(held)
    }

    /// Refuses a caller that is neither the package's reader nor the session's owner.
    async fn admit(
        &self,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        receipt: &HarnessPackage,
    ) -> Result<(), PackageError> {
        let reader = BindPrincipal::Reserved {
            module_id: receipt.reader.clone(),
        };
        if principal == Some(&reader) {
            return Ok(());
        }
        let ownership = self.owner_ownership(key).await?;
        if !may_move(&ownership, principal, scope) {
            return Err(PackageError::NotPermitted);
        }
        Ok(())
    }

    fn check_age(
        &self,
        addr: &SessionAddr,
        package_id: &str,
        receipt: &HarnessPackage,
    ) -> Result<(), PackageError> {
        if self.now_ms() < receipt.created_at_ms.saturating_add(LIFETIME_MS) {
            return Ok(());
        }
        self.inner.packages.forget(&addr.0, Some(package_id));
        Err(PackageError::Gone)
    }

    /// The session as stored. This opens a session whose log a crash left torn, which repairs it.
    async fn package_view(
        &self,
        runtime: &StoreRuntime,
        key: &LineageKey,
    ) -> Result<Option<Arc<View>>, PackageError> {
        Ok(Box::pin(runtime.durable_view(self, key, "harness_move.export")).await?)
    }
}

impl RegistryHandle {
    /// Drops the package of the session `key` that is in memory. For whoever ends the freeze it
    /// was made under: what may be read is decided by the session's own records, so this only
    /// gives the memory back.
    pub(crate) fn drop_packages(&self, key: &LineageKey) {
        let addr = broca_core::session_addr(key);
        self.inner.packages.forget(&addr, None);
    }
}

/// The answer to `request`, whose key made `export`.
fn repeated(export: &HarnessExport, request: &ExportRequest) -> Result<ExportAnswer, PackageError> {
    let receipt = &export.receipt;
    let same = receipt.through_mid == request.through_mid
        && receipt.reader == request.reader
        && receipt.leaves_sealed() == request.sealed;
    if !same {
        return Err(PackageError::KeyReused);
    }
    Ok(answer(export))
}

fn answer(export: &HarnessExport) -> ExportAnswer {
    let receipt = &export.receipt;
    ExportAnswer::new(
        export.package_id.clone(),
        receipt.bytes,
        receipt.sha256.clone(),
        receipt.entries,
        ExportMedia::new(receipt.media, receipt.media_bytes),
    )
}

fn exported<'a>(view: &'a View, package_id: &str) -> Option<&'a HarnessExport> {
    let operations: &'a Operations = &view.operations;
    let freeze = operations.harness_freeze.as_ref()?;
    freeze.export(package_id)
}

/// The sealed parts that an export of `view` leaves behind, if it is asked to leave any. An empty
/// list says that nothing of the chat is sealed yet.
async fn sealed_for(view: &View, sealed: bool) -> Result<Option<Vec<SealedPart>>, PackageError> {
    if !sealed {
        return match view.earlier().is_empty() {
            true => Ok(None),
            false => Err(PackageError::HistoryRequired),
        };
    }
    let parts = move_package::sealed_parts(view).await;
    let parts = parts.map_err(|error| match error {
        NoPartRef::Session(error) => {
            tracing::warn!(session = %view.address().0, ?error, "name the sealed messages of an exported chat");
            PackageError::Transient("the chat's sealed messages couldn't be read; try again".into())
        }
        NoPartRef::NoFacts { .. } => PackageError::HistoryUnavailable("no_message_ids"),
        NoPartRef::CallsUnanswered { .. } => PackageError::HistoryUnavailable("calls_unanswered"),
        NoPartRef::EnrollmentNotSealed => {
            PackageError::HistoryUnavailable("enrollment_not_sealed")
        }
    })?;
    if parts.is_empty() && move_package::view_cuts(view).await.map_err(cant_build)? {
        return Err(PackageError::HistoryUnavailable("cut_not_sealed"));
    }
    Ok(Some(parts))
}

/// The number of the last message that stays behind, or 0.
fn border(sealed: &[SealedPart]) -> u64 {
    sealed.last().map_or(0, |part| part.through.ordinal)
}

/// The id of the session's newest message, which is the last sealed one when none is in use.
async fn newest_mid(view: &View, sealed: &[SealedPart]) -> Result<String, PackageError> {
    let newest = Served::of(view).newest;
    if let Some(border) = sealed.last().map(|part| &part.through) {
        if border.ordinal == newest {
            return Ok(border.mid.clone());
        }
    }
    let entries = crate::store_read::served_compaction_entries(view, newest, 1).await;
    let entries = entries.map_err(|error| cant_build(ExportError::Session(error).into()))?;
    let facts = entries.first().and_then(|entry| entry.state.facts.as_ref());
    facts.map(|facts| facts.mid.clone()).ok_or_else(|| {
        PackageError::Unsupported("the session has no message that could be handed over".into())
    })
}

async fn make(
    packages: &Packages,
    runtime: &StoreRuntime,
    key: &LineageKey,
    view: &View,
    order: &Order,
) -> Result<Arc<Package>, BuildError> {
    let class = runtime
        .class_of(key)
        .map_err(|error| BuildError::Read(error.to_string()))?
        .ok_or_else(|| BuildError::Read("the session is gone".into()))?;
    let parts = runtime.parts_for(class, view.head().cipher());
    let room = |bytes| packages.make_room(bytes);
    let package = Box::pin(move_package::build(view, parts, order, &room)).await?;
    Ok(Arc::new(package))
}

/// Refuses a package with a file whose bytes were never stored: whoever takes the chat in would
/// ask for it and never get it.
async fn check_media(view: &View, package: &Package) -> Result<(), PackageError> {
    // The open log's own records are in memory. Only for a file that they don't bring the bytes
    // of are all records read, once, because an older message may have.
    let missing = |medium: &&PackageMedium| {
        let known = view.open_log_medium(&medium.sha256);
        !known.is_some_and(|known| known.stored())
    };
    let mut unknown: Vec<_> = package.media.values().filter(missing).collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let index = view.named_media_index().await;
    let index = index.map_err(|error| cant_build(ExportError::Session(error).into()))?;
    unknown.sort_by_key(|medium| medium.ordinal);
    let stored = |medium: &&PackageMedium| {
        let known = index.get(&medium.sha256);
        known.is_some_and(|known| known.stored())
    };
    match unknown.iter().find(|medium| !stored(medium)) {
        None => Ok(()),
        Some(medium) => Err(PackageError::Unsupported(format!(
            "message {} shows a file whose bytes were never stored",
            medium.ordinal
        ))),
    }
}

async fn stored_position(
    runtime: &StoreRuntime,
    key: &LineageKey,
    addr: &SessionAddr,
) -> Result<Option<Position>, PackageError> {
    let Some(class) = runtime.class_of(key)? else {
        return Err(PackageError::Gone);
    };
    let backend = runtime.backend(class);
    let position = Session::stored_position(&backend, addr, runtime.deployment());
    // What stands in its way is told by the full read that follows.
    Ok(position.await.unwrap_or_default())
}

fn cant_build(error: BuildError) -> PackageError {
    let refused = |reason: String| PackageError::Unsupported(reason);
    match error {
        BuildError::TooLarge => refused(format!(
            "the chat's messages in use take more than {} MiB",
            move_package::MAX_BYTES >> 20
        )),
        BuildError::Empty => refused("the session has no message that could be handed over".into()),
        BuildError::NoPreset => {
            refused("the chat's compaction provider has no preset to go on with".into())
        }
        BuildError::Export(ExportError::InsideToolTurn { .. } | ExportError::Running { .. }) => {
            PackageError::NotFrozen("its last turn isn't finished")
        }
        BuildError::Export(ExportError::Project { ordinal, reason }) => {
            refused(format!("message {ordinal} can't be handed over: {reason}"))
        }
        BuildError::Export(ExportError::Row(error)) | BuildError::Convert(error) => match error {
            broca_neutral::ConvertError::Unsupported { ordinal, reason } => {
                refused(format!("message {ordinal} can't be handed over: {reason}"))
            }
            error => PackageError::Transient(error.to_string()),
        },
        BuildError::Export(ExportError::OutOfRange) => {
            refused("the session doesn't hold the messages after its sealed ones".into())
        }
        BuildError::Refused(error) => refused(format!("the package isn't valid: {error}")),
        unread => {
            tracing::warn!(error = ?unread, "read a session to export");
            PackageError::Transient("the session couldn't be read; try again".into())
        }
    }
}

fn check_limit(limit: u64) -> Result<(), PackageError> {
    if (1..=PAGE_MAX).contains(&limit) {
        return Ok(());
    }
    let message = format!("limit must be 1 to {PAGE_MAX}");
    Err(PackageError::invalid("limit", message))
}

fn past_the_end() -> PackageError {
    PackageError::invalid("offset", "offset is past the end")
}
