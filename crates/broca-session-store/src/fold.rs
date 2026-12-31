//! Folds: rebuilding a session's state by reading its records in order. Each stream has its own
//! fold, and a fold reads only its own stream's records, so the conversation can be rebuilt from
//! the transcript alone and the operational state from the ledger alone.
//!
//! A session lives for years, so no fold state may grow with its history. Every field of every
//! fold state is declared with the `state!` macro below, which makes the field's owner, its reset
//! rule and its bound part of the declaration: a field can't be added without saying what keeps it
//! small. The kinds of bound are the variants of [`Bound`], and none of them is "unbounded".

/// What keeps a fold field from growing with the session's history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
    /// A value of fixed size.
    Fixed,
    /// At most as large as a limit in the run's frozen configuration, named here.
    Config(&'static str),
    /// Holds only work that is still open, named here: one step's tool calls, or messages
    /// waiting for a step boundary. It empties when that work ends.
    OpenWork(&'static str),
    /// Grows within one run, at most by the named amount per step, and resets when the next run
    /// starts.
    PerRun(&'static str),
    /// Holds the active window: what lies above the compaction cut. The compaction contract
    /// keeps the window within the model's context.
    Window,
    /// Capped at this many items; the oldest go first.
    Capped(usize),
    /// One entry per distinct value of the named key, which grows only when a value first
    /// appears: the set of values is small and closed, such as the models a session has used.
    Distinct(&'static str),
    /// A struct whose own fields are declared with `state!`, each with its own bound.
    Declared,
}

/// One declared field of a fold state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldSpec {
    pub name: &'static str,
    /// The component whose records change this field.
    pub owner: &'static str,
    /// The record that resets it, or "never".
    pub reset: &'static str,
    pub bound: Bound,
}

/// Declares a fold state struct together with its schema, `SCHEMA` (one [`FieldSpec`] per
/// field, in declaration order), and its encoding, which a log's checkpoint carries. Each field
/// is written as
/// `<number> <cardinality> <visibility> [must]? name: Type => { owner: "...", reset: "...", bound: Bound::... },`,
/// where the number and cardinality mean what they mean in the codec's `message!`: `req` holds
/// `Type`, `opt` an `Option<Type>`, `rep` a `Vec<Type>`. As on records, `[must]` makes an older
/// reader refuse a present field it does not understand instead of dropping it.
/// A new `[must]` field follows the same feature-floor rule as one in `message!`.
///
/// A `runtime { ... }` block after the struct declares fields the fold keeps only in memory, each
/// written as `name: Type => { owner, reset, bound },` without a number. A checkpoint never
/// carries them, and a state read from one starts them at `Type::default()`. They are in
/// `SCHEMA` after the stored fields, bound like any other.
macro_rules! state {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident {
            $(
                $(#[$field_meta:meta])*
                $num:literal $card:ident $field_vis:vis $([$must:ident])? $field:ident: $ty:ty => {
                    owner: $owner:literal,
                    reset: $reset:literal,
                    bound: $bound:expr $(,)?
                },
            )*
        }
        $(
            runtime {
                $(
                    $(#[$runtime_meta:meta])*
                    $runtime_vis:vis $runtime:ident: $runtime_ty:ty => {
                        owner: $runtime_owner:literal,
                        reset: $runtime_reset:literal,
                        bound: $runtime_bound:expr $(,)?
                    },
                )*
            }
        )?
        $(=> $validate:path)?
    ) => {
        $(#[$meta])*
        $vis struct $name {
            $(
                $(#[$field_meta])*
                $field_vis $field: $crate::__codec_field_ty!($card $ty),
            )*
            $($(
                $(#[$runtime_meta])*
                $runtime_vis $runtime: $runtime_ty,
            )*)?
        }

        const _: () = assert!(
            $crate::codec::ascending(&[$($num),*]),
            concat!("field numbers of ", stringify!($name), " must ascend from 1")
        );

        impl $crate::codec::Value for $name {
            const WIRE: $crate::codec::Wire = $crate::codec::Wire::Len;
            const NAME: &'static str = stringify!($name);

            fn write(&self, out: &mut ::std::vec::Vec<u8>) {
                $(
                    $crate::__codec_put!($card, out, $num, $crate::__codec_must!($($must)?), &self.$field);
                )*
            }

            fn read(
                raw: $crate::codec::Raw<'_>,
            ) -> ::std::result::Result<Self, $crate::codec::DecodeError> {
                let at = stringify!($name);
                let bytes = $crate::codec::len_payload(raw, at)?;
                $(
                    let mut $field: $crate::__codec_slot_ty!($card $ty) =
                        ::std::default::Default::default();
                )*
                for field in $crate::codec::Fields::new(bytes, at) {
                    let field = field?;
                    match field.number {
                        $(
                            $num => $crate::__codec_take!(
                                $card,
                                &mut $field,
                                $crate::codec::declared(
                                    field,
                                    $crate::__codec_must!($($must)?),
                                    concat!(stringify!($name), ".", stringify!($field)),
                                )?,
                                concat!(stringify!($name), ".", stringify!($field))
                            )?,
                        )*
                        _ => $crate::codec::skip_unknown(field, at)?,
                    }
                }
                #[allow(unused_mut)]
                let mut decoded = Self {
                    $(
                        $field: $crate::__codec_finish!(
                            $card,
                            $field,
                            concat!(stringify!($name), ".", stringify!($field))
                        ),
                    )*
                    $($(
                        $runtime: ::std::default::Default::default(),
                    )*)?
                };
                $($validate(&mut decoded)?;)?
                Ok(decoded)
            }
        }

        impl $crate::codec::Message for $name {
            #[cfg(test)]
            const FIELDS: &'static [$crate::codec::FieldDescriptor] = &[
                $(($num, stringify!($field), $crate::__codec_must!($($must)?)),)*
            ];
        }

        $crate::__codec_floor_test!($name, [], [$($($must,)?) *]);

        impl $crate::held::HeldBytes for $name {
            fn heap_bytes(&self) -> usize {
                0 $(+ $crate::held::HeldBytes::heap_bytes(&self.$field))*
                $($(+ $crate::held::HeldBytes::heap_bytes(&self.$runtime))*)?
            }
        }

        impl $name {
            pub const SCHEMA: &'static [$crate::fold::FieldSpec] = &[
                $(
                    $crate::fold::FieldSpec {
                        name: stringify!($field),
                        owner: $owner,
                        reset: $reset,
                        bound: $bound,
                    },
                )*
                $($(
                    $crate::fold::FieldSpec {
                        name: stringify!($runtime),
                        owner: $runtime_owner,
                        reset: $runtime_reset,
                        bound: $runtime_bound,
                    },
                )*)?
            ];
        }
    };
}

pub(crate) use state;

pub mod conversation;
pub mod media;
pub mod operations;

#[cfg(test)]
mod tests;
