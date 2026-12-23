//! Model rows held as JSON text. A parsed row is a tree of small allocations several times the
//! size of its text, and a list has thousands of rows, so a refresh keeps the text and parses one
//! row at a time where it needs the facts.

use std::borrow::Cow;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
use serde_json::Value;

use super::{usable_name, FusiformCatalogResponse, ModelBatchRow, ModelFacts};

/// One model's facts as the compact JSON object that [`ModelFacts`] serializes to. The digest and
/// the saved copy write this text unchanged, so both have the same bytes as when they were written
/// from parsed facts.
#[derive(Debug, Clone, Serialize)]
#[serde(transparent)]
pub struct PackedFacts(Box<RawValue>);

/// A whole `catalog.get` response whose rows are held as text.
pub type PackedCatalogResponse = FusiformCatalogResponse<PackedFacts>;

impl PackedFacts {
    fn pack(facts: &ModelFacts) -> Self {
        Self(
            serde_json::value::to_raw_value(facts)
                .expect("an in-memory JSON map can be serialized"),
        )
    }

    /// Parse the row's facts. The caller owns the tree and should drop it before the next row's.
    pub fn read(&self) -> ModelFacts {
        serde_json::from_str(self.0.get()).expect("packed facts are a JSON object")
    }

    /// Put back the display names `cached` has and this row lacks.
    pub(super) fn keep_names(&mut self, cached: &ModelBatchRow) {
        #[derive(Deserialize)]
        struct Names {
            #[serde(rename = "model.name", default)]
            model: Option<Value>,
            #[serde(rename = "provider.name", default)]
            provider: Option<Value>,
        }
        if cached.model_name.is_none() && cached.provider_name.is_none() {
            return;
        }
        // Nearly every row has its names, so look at those two facts without parsing the others.
        let names: Names =
            serde_json::from_str(self.0.get()).expect("packed facts are a JSON object");
        let missing: Vec<(&str, &String)> = [
            ("model.name", names.model, &cached.model_name),
            ("provider.name", names.provider, &cached.provider_name),
        ]
        .into_iter()
        .filter(|(_, served, _)| served.as_ref().and_then(usable_name).is_none())
        .filter_map(|(key, _, cached)| Some((key, cached.as_ref()?)))
        .collect();
        if missing.is_empty() {
            return;
        }
        let mut facts = self.read();
        for (key, name) in missing {
            facts.insert(key.into(), Value::String(name.clone()));
        }
        *self = Self::pack(&facts);
    }
}

impl<'de> Deserialize<'de> for PackedFacts {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Through the parsed form rather than the incoming text, which may be spaced or ordered
        // differently. The tree lives for this one row only.
        ModelFacts::deserialize(deserializer).map(|facts| Self::pack(&facts))
    }
}

impl From<FusiformCatalogResponse> for PackedCatalogResponse {
    fn from(response: FusiformCatalogResponse) -> Self {
        Self {
            source: response.source,
            trust_id: response.trust_id,
            resolved_at_ms: response.resolved_at_ms,
            catalog_version: response.catalog_version,
            models: response
                .models
                .into_iter()
                .map(|(identity, facts)| (identity, PackedFacts::pack(&facts)))
                .collect(),
            withheld: response.withheld,
            uncertain: response.uncertain,
            wire_corrections: response.wire_corrections,
        }
    }
}

/// A model row the serving index can be built from.
pub(super) trait ModelRow: Serialize {
    fn facts(&self) -> Cow<'_, ModelFacts>;
}

impl ModelRow for PackedFacts {
    fn facts(&self) -> Cow<'_, ModelFacts> {
        Cow::Owned(self.read())
    }
}

impl ModelRow for ModelFacts {
    fn facts(&self) -> Cow<'_, ModelFacts> {
        Cow::Borrowed(self)
    }
}
