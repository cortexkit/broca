//! Wire shape shared by the three usage facts. Keep the public and decoding fields in one
//! declaration so the group check cannot change the order or defaults of their other fields.

use serde::{Deserialize, Deserializer};

// With `default`, an absent key leaves None. A present key must decode as T, not Option<T>.
pub(crate) fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

pub(crate) fn checked_overrides<E: serde::de::Error>(
    basis_present: bool,
    version_present: bool,
    overrides: Option<Option<String>>,
    legacy_overrides: bool,
) -> Result<Option<String>, E> {
    match (basis_present, version_present, overrides) {
        (false, false, None) => Ok(None),
        (true, true, Some(Some(digest))) => Ok(Some(digest)),
        // The pre-digest segment shape also accepted a null override instead of an absent key.
        (true, true, None | Some(None)) if legacy_overrides => Ok(None),
        _ => Err(E::custom("invalid charge basis field group")),
    }
}

macro_rules! usage_fact {
    (
        $(#[$fact_attr:meta])*
        pub struct $fact:ident (legacy_overrides = $legacy:literal) {
            $($(#[$before_attr:meta])* pub $before:ident: $before_ty:ty,)*
            charge_basis_group,
            $($(#[$after_attr:meta])* pub $after:ident: $after_ty:ty,)*
        }
    ) => {
        #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
        $(#[$fact_attr])*
        pub struct $fact {
            $($(#[$before_attr])* pub $before: $before_ty,)*
            #[serde(skip_serializing_if = "Option::is_none")]
            pub charge_basis: Option<$crate::ChargeBasis>,
            /// The shipped charge-basis table version. Local overrides never raise it.
            #[serde(skip_serializing_if = "Option::is_none")]
            pub charge_basis_mapping_version: Option<u32>,
            /// `"none"` for the shipped table alone, otherwise a SHA-256 digest of local
            /// override rows. The three charge-basis fields are historical: new facts carry
            /// none of them, because the spending tracker values new usage. A stored fact that
            /// has them has all three, except a segment written before the digest existed,
            /// which has the basis and version without this field.
            #[serde(skip_serializing_if = "Option::is_none")]
            pub charge_basis_overrides: Option<String>,
            $($(#[$after_attr])* pub $after: $after_ty,)*
        }

        impl<'de> serde::Deserialize<'de> for $fact {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                use $crate::billing::fact_wire::present;

                #[derive(serde::Deserialize)]
                $(#[$fact_attr])*
                struct Wire {
                    $($(#[$before_attr])* $before: $before_ty,)*
                    #[serde(default, deserialize_with = "present")]
                    charge_basis: Option<$crate::ChargeBasis>,
                    #[serde(default, deserialize_with = "present")]
                    charge_basis_mapping_version: Option<u32>,
                    // Track presence separately so a null alone is not an absent group.
                    #[serde(default, deserialize_with = "present")]
                    charge_basis_overrides: Option<Option<String>>,
                    $($(#[$after_attr])* $after: $after_ty,)*
                }

                let Wire { $($before,)* charge_basis, charge_basis_mapping_version,
                    charge_basis_overrides, $($after,)* } = Wire::deserialize(deserializer)?;
                let charge_basis_overrides = $crate::billing::fact_wire::checked_overrides::<D::Error>(
                    charge_basis.is_some(), charge_basis_mapping_version.is_some(),
                    charge_basis_overrides, $legacy,
                )?;
                Ok(Self { $($before,)* charge_basis, charge_basis_mapping_version,
                    charge_basis_overrides, $($after,)* })
            }
        }
    };
}

pub(crate) use usage_fact;
