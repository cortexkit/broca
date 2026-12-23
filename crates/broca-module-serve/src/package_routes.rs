//! Reads the packages of chats that come from other runners, over a route to each.

use std::sync::Arc;

use async_trait::async_trait;
use broca_module::move_in::{PackageSource, PackageSources, Page, PageError, PageRead};
use broca_protocol::BindIdentity;
use broca_subc::{PackageRouteError, SubcConnection, SubcPackageRoute};
use cortexkit_role_llm_runner::ops;
use serde_json::{json, Value};

/// Opens a route to the runner of each package, on the connection that calls providers.
pub struct PackageRoutes(pub Arc<SubcConnection>);

struct RoutedPackages(SubcPackageRoute);

#[async_trait]
impl PackageSources for PackageRoutes {
    async fn open(
        &self,
        runner_module: &str,
        bind: &BindIdentity,
    ) -> Result<Arc<dyn PackageSource>, PageError> {
        let route = SubcPackageRoute::new(Arc::clone(&self.0), runner_module, bind);
        Ok(Arc::new(RoutedPackages(route)))
    }
}

#[async_trait]
impl PackageSource for RoutedPackages {
    async fn page(&self, read: PageRead<'_>) -> Result<Page, PageError> {
        let (method, params) = request(&read);
        let answer = self.0.read(method, &params).await;
        let answer = answer.map_err(|error| match error {
            PackageRouteError::Unavailable(message) => PageError::Unavailable(message),
            PackageRouteError::Refused { code, message } => PageError::Refused { code, message },
        })?;
        Page::from_answer(read, answer)
    }
}

fn request(read: &PageRead<'_>) -> (&'static str, Value) {
    let mut params = json!({
        "package_id": read.package_id,
        "offset": read.offset,
        "limit": read.limit,
    });
    match read.media_ref {
        None => (ops::HARNESS_MOVE_PACKAGE_PAGE, params),
        Some(media_ref) => {
            params["media_ref"] = json!(media_ref);
            (ops::HARNESS_MOVE_MEDIA_PAGE, params)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_is_asked_for_by_the_contracts_names() {
        let read = PageRead {
            package_id: "p",
            media_ref: None,
            offset: 3,
            limit: 9,
        };
        let params = json!({"package_id": "p", "offset": 3, "limit": 9});
        assert_eq!(request(&read), ("harness_move.package_page", params));
        let read = PageRead {
            media_ref: Some("m"),
            ..read
        };
        let params = json!({"package_id": "p", "media_ref": "m", "offset": 3, "limit": 9});
        assert_eq!(request(&read), ("harness_move.media_page", params));
    }
}
