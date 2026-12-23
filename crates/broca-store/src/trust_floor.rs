//! The state root's feature floor, as the stores that keep Model Catalog trust ids use it.

use std::path::Path;

use broca_records::floor::{raise_floor, CATALOG_TRUST_FEATURE};

/// Durably lists the format that covers trust ids in the feature floor at `floor`. A store calls
/// this before it writes an id: a build that ignores the id could otherwise be placed on this
/// state root and use prices from a list that is no longer trusted. A store that was given no
/// floor refuses the write.
pub(crate) fn raise_for_trust_id(floor: Option<&Path>) -> Result<(), String> {
    let floor = floor.ok_or("no feature floor is configured, so a trust id can't be stored")?;
    raise_floor(floor, &[CATALOG_TRUST_FEATURE]).map_err(|error| {
        format!(
            "raise the feature floor {} before storing a trust id: {error}",
            floor.display()
        )
    })
}
