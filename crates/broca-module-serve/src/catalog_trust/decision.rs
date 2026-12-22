//! What one trust check permits for the catalog data a request would use.

use cortexkit_role_llm_runner::errors::causes;
use fusiform_protocol::{CatalogTrust, CatalogUse};

/// The answer of one trust check, before it is applied to any catalog data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TrustDecision {
    Verified(CatalogTrust),
    Withdrawn,
    Pending,
    /// Model Catalog answered just now and serves no trust record.
    Legacy,
    /// Nothing answered. An earlier answer without a trust record was saved, and no trust
    /// record has ever been observed.
    SavedLegacy,
    Unreadable,
}

/// The catalog data a request would use. An id is the trust id the data was read under;
/// data from a Model Catalog that serves no trust record has none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CatalogData<'a> {
    /// No list has been saved on this computer.
    NoCopy,
    /// The saved list, which a refresh can replace.
    SavedCopy(Option<&'a str>),
    /// Settings frozen with a run or a prepared fork base. They are never refreshed.
    Frozen(Option<&'a str>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DataUse {
    Current,
    /// The saved list must be fetched again before it is used.
    Refresh,
    /// No list is available, so the results for a missing catalog apply. This is never
    /// reported as a withdrawal.
    NoCatalog,
    /// Refuse or end the work as `catalog_withdrawn`, with this cause. A withdrawn list has
    /// no cause.
    Blocked(Option<&'static str>),
}

impl TrustDecision {
    /// Judge data by this decision alone. The caller must also make sure that the check it
    /// came from has not expired when a request is sent.
    pub(crate) fn data_use(&self, data: CatalogData<'_>) -> DataUse {
        use CatalogData::{Frozen, NoCopy, SavedCopy};

        // Data that is not current: a saved list can be fetched again, but frozen settings
        // belong to a list that is no longer in use.
        let replaced = match data {
            Frozen(_) => DataUse::Blocked(Some(causes::MODEL_LIST_REPLACED)),
            NoCopy | SavedCopy(_) => DataUse::Refresh,
        };
        let unreadable = DataUse::Blocked(Some(causes::TRUST_RECORD_UNREADABLE));
        match (self, data) {
            (Self::Withdrawn, _) => DataUse::Blocked(None),
            (Self::Unreadable, _) => unreadable,
            (Self::Pending, Frozen(Some(_))) => replaced,
            (Self::Pending, _) | (Self::Verified(_) | Self::Legacy | Self::SavedLegacy, NoCopy) => {
                DataUse::NoCatalog
            }
            (Self::Verified(record), SavedCopy(id) | Frozen(id)) => match record.permits(id) {
                CatalogUse::Current => DataUse::Current,
                CatalogUse::Refresh => replaced,
                CatalogUse::Withdrawn => DataUse::Blocked(None),
            },
            (Self::Legacy | Self::SavedLegacy, SavedCopy(None) | Frozen(None)) => DataUse::Current,
            (Self::Legacy, SavedCopy(Some(_)) | Frozen(Some(_))) => replaced,
            // The saved confirmation speaks only for data without an id. For data with one,
            // this check had no answer.
            (Self::SavedLegacy, SavedCopy(Some(_)) | Frozen(Some(_))) => unreadable,
        }
    }
}
