use std::path::Path;

use cortexkit_doctor::{Finding, Severity};

use super::finding;

const SAVED_UNREADABLE: &str = "Model Runner's saved model list can't be read, so new turns are refused until Model Catalog answers. Check Model Catalog with `ck health fusiform`.";

pub(super) fn checks(root: &Path) -> Vec<Finding> {
    let path = root.join("catalog/fusiform-lkg.json");
    match std::fs::symlink_metadata(&path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(_) => {
            return vec![finding(
                "catalog.saved_unreadable",
                Severity::Warning,
                SAVED_UNREADABLE,
                Vec::new(),
            )]
        }
    }
    // CatalogCache::open is startup's read-only eager loader. Refresh and persistence are separate
    // methods, so asking for its load error cannot repair or replace the saved document.
    let cache = broca_catalog::CatalogCache::open(path);
    if cache.lkg_load_error().is_some() {
        vec![finding(
            "catalog.saved_unreadable",
            Severity::Warning,
            SAVED_UNREADABLE,
            Vec::new(),
        )]
    } else {
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::doctor::tests::Fixture;
    use crate::doctor::{has, Mode};

    #[test]
    fn saved_catalog_is_reported_only_when_the_startup_loader_refuses_it() {
        let fixture = Fixture::new("catalog");
        assert!(!has(
            &fixture.check(Mode::Quick),
            "catalog.saved_unreadable"
        ));
        let path = fixture.state().join("catalog/fusiform-lkg.json");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            include_bytes!("../../../broca-catalog/tests/fixtures/routing-parity/fusiform-served-with-wire-facts.json"),
        )
        .unwrap();
        assert!(!has(
            &fixture.check(Mode::Quick),
            "catalog.saved_unreadable"
        ));
        std::fs::write(&path, b"not a saved catalog").unwrap();
        let findings = fixture.check(Mode::Quick);
        let finding = findings
            .iter()
            .find(|finding| finding.id().as_str() == "catalog.saved_unreadable")
            .unwrap();
        assert_eq!(finding.severity(), Severity::Warning);
    }
}
