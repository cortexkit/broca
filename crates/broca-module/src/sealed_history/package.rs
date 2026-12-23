//! The wire forms of the operations that hand a frozen session's messages to another runner.

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_protocol::{BindPrincipal, SendScope};
use cortexkit_role_llm_runner::ops;
use cortexkit_role_llm_runner::sealed::ExportRequest;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use super::strict;
use crate::registry::exporting::{PackageError, Page};
use crate::registry::leaving::SealedHistoryError;
use crate::registry::{LineageKey, LineageRegistry};

/// An operation and its decoded request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operation {
    Export(ExportRequest),
    PackagePage(PackagePageRequest),
    MediaPage(MediaPageRequest),
    ReleasePackage(ReleasePackageRequest),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackagePageRequest {
    pub package_id: String,
    pub offset: u64,
    pub limit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaPageRequest {
    pub package_id: String,
    pub media_ref: String,
    pub offset: u64,
    pub limit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleasePackageRequest {
    pub package_id: String,
}

/// The answer to both page operations.
#[derive(Debug, Serialize)]
struct PageAnswer<'a> {
    package_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    media_ref: Option<&'a str>,
    offset: u64,
    data_base64: String,
    /// The digest of the page's own bytes.
    sha256: String,
    /// `null` on the last page.
    next_offset: Option<u64>,
}

impl<'a> PageAnswer<'a> {
    fn new(package_id: &'a str, media_ref: Option<&'a str>, offset: u64, page: Page) -> Self {
        Self {
            package_id,
            media_ref,
            offset,
            sha256: broca_session_store::codec::hex(&Sha256::digest(&page.bytes)),
            data_base64: STANDARD.encode(page.bytes),
            next_offset: page.next_offset,
        }
    }
}

/// Decodes `method`'s request, or `None` for a method that isn't one of these.
pub(super) fn decode(
    method: &str,
    params: &Value,
) -> Option<Result<Operation, SealedHistoryError>> {
    Some(match method {
        ops::HARNESS_MOVE_EXPORT => strict(params).map(Operation::Export),
        ops::HARNESS_MOVE_PACKAGE_PAGE => strict(params).map(Operation::PackagePage),
        ops::HARNESS_MOVE_MEDIA_PAGE => strict(params).map(Operation::MediaPage),
        ops::HARNESS_MOVE_RELEASE_PACKAGE => strict(params).map(Operation::ReleasePackage),
        _ => return None,
    })
}

/// Runs `operation` for the caller of a route bound to `session`. Only an export is about that
/// session. The others name a package, and the reader of one has a route to a session of its own.
pub(super) async fn run(
    registry: &LineageRegistry,
    session: &LineageKey,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    operation: Operation,
) -> Result<Value, PackageError> {
    let answer = match &operation {
        Operation::Export(request) => {
            let export = registry.export_session(session, principal, scope, request);
            serde_json::to_value(export.await?)
        }
        Operation::PackagePage(request) => {
            let (package_id, offset) = (request.package_id.as_str(), request.offset);
            let page =
                registry.package_page_for(principal, scope, package_id, offset, request.limit);
            serde_json::to_value(PageAnswer::new(package_id, None, offset, page.await?))
        }
        Operation::MediaPage(request) => {
            let (package_id, offset) = (request.package_id.as_str(), request.offset);
            let media_ref = request.media_ref.as_str();
            let page = registry.media_page_for(
                principal,
                scope,
                package_id,
                media_ref,
                offset,
                request.limit,
            );
            let page = page.await?;
            serde_json::to_value(PageAnswer::new(package_id, Some(media_ref), offset, page))
        }
        Operation::ReleasePackage(request) => {
            let release = registry.release_package(principal, scope, &request.package_id);
            release.await?;
            Ok(serde_json::json!({}))
        }
    };
    answer.map_err(|error| PackageError::Transient(error.to_string()))
}
