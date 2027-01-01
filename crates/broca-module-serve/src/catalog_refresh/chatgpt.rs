use std::collections::BTreeMap;

use broca_catalog::runtime::AuthMethodContextLimits;
use broca_catalog::PackedCatalogResponse;
use broca_protocol::AuthMethod;
use tokio::time::Instant;

use super::{
    read_reply, CatalogPoller, PollError, PollRouteHandle, ReadError, RefreshKey,
    FUSIFORM_CATALOG_TOOL,
};

const PROVIDER: &str = "openai";
const CONTEXT_FACT: &str = "limit.context";

impl CatalogPoller {
    /// Fetch just the context limits on the ChatGPT sign-in plane. The producer does not support
    /// paging scoped reads, so one reply replaces the entire plane's limits.
    ///
    /// [`ReadError::Changed`] means the reply was read under another trust id than the ordinary
    /// pages, so neither may be installed. Any other failure costs only this overlay.
    pub(super) async fn read_chatgpt_context_limits(
        &self,
        handle: &mut PollRouteHandle,
        ordinary: &PackedCatalogResponse,
        key: Option<&RefreshKey>,
        deadline: Instant,
    ) -> Result<AuthMethodContextLimits, ReadError> {
        let method = AuthMethod::Chatgpt.as_token();
        let arguments = serde_json::json!({
            "provider_id": PROVIDER,
            "auth_method": method,
            "fact_prefixes": [CONTEXT_FACT],
        });
        // This read is optional; do not make a healthy ordinary refresh wait for a route retry.
        // The unpaged overlay has its own one-call limit per pass, not the ordinary page and byte
        // budget. An optional plane must not exhaust the ordinary list's capacity.
        let mut transport_retried = true;
        let mut pages_left = 1;
        let verified = matches!(key, Some(RefreshKey::Verified(_)));
        let empty_plane = || BTreeMap::from([(method.into(), BTreeMap::new())]);
        let result = self
            .call_page(
                handle,
                &mut transport_retried,
                &arguments,
                &mut pages_left,
                deadline,
            )
            .await
            .and_then(|reply| {
                read_reply(&reply, FUSIFORM_CATALOG_TOOL, |body| {
                    let trust_id = body.string("trust_id");
                    if body.string("code").as_deref() == Some("no_coverage")
                        && (!verified || key.is_some_and(|key| key.matches(trust_id.as_deref())))
                    {
                        return Ok(None);
                    }
                    body.into_page().map(Some)
                })
            });
        let page = match result {
            Ok(Some(page)) => page,
            Ok(None) => return Ok(empty_plane()),
            Err(ReadError::Failed(PollError::Refused {
                code: Some(code), ..
            })) if code == "no_coverage" && !verified => {
                return Ok(empty_plane());
            }
            Err(ReadError::Failed(error)) => return Err(error.into()),
            Err(ReadError::Changed(reason)) => {
                return Err(PollError::Refused {
                    code: Some("catalog_changed".into()),
                    reason,
                }
                .into());
            }
        };
        if key.is_some_and(|key| !key.matches(page.catalog.trust_id.as_deref()))
            || page.catalog.trust_id != ordinary.trust_id
        {
            return Err(ReadError::Changed(
                "catalog.get trust id differs between the ordinary pages and the ChatGPT plane"
                    .into(),
            ));
        }
        if page.next_page_token.is_some()
            || page.plane["auth_method"] != method
            || page.plane["provider_id"] != PROVIDER
            || page.catalog.source != ordinary.source
        {
            return Err(
                PollError::Protocol("unexpected ChatGPT catalog plane reply".into()).into(),
            );
        }
        if page.catalog.catalog_version != ordinary.catalog_version {
            return Err(PollError::Protocol(format!(
                "ChatGPT catalog version {} differs from ordinary catalog version {}",
                page.catalog.catalog_version, ordinary.catalog_version,
            ))
            .into());
        }
        if !page.catalog.withheld.is_empty() || !page.catalog.uncertain.is_empty() {
            return Err(
                PollError::Protocol("qualified facts in the ChatGPT catalog plane".into()).into(),
            );
        }
        let mut limits = BTreeMap::new();
        for (identity, facts) in page.catalog.models {
            let Some((PROVIDER, model_id)) = identity.split_once('/') else {
                return Err(PollError::Protocol(format!(
                    "unexpected ChatGPT catalog model {identity}"
                ))
                .into());
            };
            let facts = facts.read();
            if let Some(value) = facts.get(CONTEXT_FACT).filter(|value| !value.is_null()) {
                let limit = value.as_u64().ok_or_else(|| {
                    PollError::Protocol(format!(
                        "invalid {CONTEXT_FACT} for ChatGPT catalog model {identity}"
                    ))
                })?;
                limits.insert(model_id.to_owned(), limit);
            }
        }
        let providers = (!limits.is_empty()).then_some((PROVIDER.to_owned(), limits));
        Ok(BTreeMap::from([(
            method.into(),
            providers.into_iter().collect(),
        )]))
    }
}
