//! Declarative macros that define a type and its encoding in one place, so a field can't be
//! added to a struct without being encoded, or encoded under a number nobody declared.
//!
//! `message!` declares a struct. Each field is `<number> <cardinality> [must]? <name>: <type>`:
//! - `req`: the field has type `T`; omitted when it holds `T`'s default, refused when absent and
//!   `T` has no default, and refused when written holding the default, which no writer does.
//! - `present`: the field has type `T`; always written, even for the default, and refused when
//!   absent. Use this when absence is not evidence of a default value.
//! - `opt`: the field has type `Option<T>`; written whenever `Some`.
//! - `rep`: the field has type `Vec<T>`; one occurrence per element.
//! - `map`: the field's type is a `BTreeMap<K, V>`, written in full; one entry per pair.
//!
//! `[must]` sets the must-understand bit (see the `codec` module). Numbers must ascend, which a
//! compile-time assertion checks. An optional `=> validator` checks the decoded fields together.
//! `@closed` refuses unknown fields even without the must-understand bit.
//! `private fields;` gives the message's defining module exclusive access to its fields.
//! Give a new `[must]` field the next `record-fields/vN` in `codec/floor_tests.rs`. Add the name to
//! `KNOWN_FEATURES` at least one release before any writer uses the field, so rollback can reach
//! a reader that understands it.
//!
//! `oneof!` declares an enum where every variant carries one payload (use `()` for none). It
//! encodes as a message holding exactly one field, numbered by the variant.
//!
//! `values!` declares a field-less enum encoded as a varint.
//!
//! Each also implements `held::HeldBytes` from the same declaration, so the memory a type holds
//! is estimated over every field it has.

#[doc(hidden)]
#[macro_export]
macro_rules! __codec_must {
    () => {
        false
    };
    (must) => {
        true
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __codec_field_ty {
    (req $ty:ty) => { $ty };
    (present $ty:ty) => { $ty };
    (opt $ty:ty) => { ::std::option::Option<$ty> };
    (rep $ty:ty) => { ::std::vec::Vec<$ty> };
    (map $ty:ty) => { $ty };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __codec_slot_ty {
    (req $ty:ty) => { ::std::option::Option<$ty> };
    (present $ty:ty) => { ::std::option::Option<$ty> };
    (opt $ty:ty) => { ::std::option::Option<$ty> };
    (rep $ty:ty) => { ::std::vec::Vec<$ty> };
    (map $ty:ty) => { $ty };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __codec_put {
    (req, $out:expr, $num:expr, $must:expr, $value:expr) => {
        $crate::codec::put_req($out, $num, $must, $value)
    };
    (present, $out:expr, $num:expr, $must:expr, $value:expr) => {
        $crate::codec::put_one($out, $num, $must, $value)
    };
    (opt, $out:expr, $num:expr, $must:expr, $value:expr) => {
        $crate::codec::put_opt($out, $num, $must, $value)
    };
    (rep, $out:expr, $num:expr, $must:expr, $value:expr) => {
        $crate::codec::put_rep($out, $num, $must, $value)
    };
    (map, $out:expr, $num:expr, $must:expr, $value:expr) => {
        $crate::codec::put_map($out, $num, $must, $value)
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __codec_take {
    (req, $slot:expr, $field:expr, $at:expr) => {
        $crate::codec::take_req($slot, $field, $at)
    };
    (present, $slot:expr, $field:expr, $at:expr) => {
        $crate::codec::take_one($slot, $field, $at)
    };
    (opt, $slot:expr, $field:expr, $at:expr) => {
        $crate::codec::take_one($slot, $field, $at)
    };
    (rep, $slot:expr, $field:expr, $at:expr) => {
        $crate::codec::take_rep($slot, $field, $at)
    };
    (map, $slot:expr, $field:expr, $at:expr) => {
        $crate::codec::take_map($slot, $field, $at)
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __codec_finish {
    (req, $slot:expr, $at:expr) => {
        $crate::codec::finish_req($slot, $at)?
    };
    (present, $slot:expr, $at:expr) => {
        $slot.ok_or_else(|| {
            $crate::codec::DecodeError::new($at, $crate::codec::DecodeErrorKind::Missing)
        })?
    };
    (opt, $slot:expr, $at:expr) => {
        $slot
    };
    (rep, $slot:expr, $at:expr) => {
        $slot
    };
    (map, $slot:expr, $at:expr) => {
        $slot
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __codec_places {
    (map $ty:ty, $wanted:expr, $at:expr, $found:expr) => {
        <$ty as $crate::codec::MapPlaces>::places($wanted, $at, $found)
    };
    ($card:ident $ty:ty, $wanted:expr, $at:expr, $found:expr) => {
        <$ty as $crate::codec::Value>::places($wanted, $at, $found)
    };
}

// Test each declaration with a must-understand field, even when the type is new to the table.
#[doc(hidden)]
#[macro_export]
macro_rules! __codec_floor_test {
    ($name:ident, [closed], [$($must:ident,)*]) => {
        $crate::__codec_floor_test!($name, [], [$($must,)*]);
    };
    ($name:ident, [], [must, $($more:ident,)*]) => {
        #[cfg(test)]
        #[test]
        #[allow(non_snake_case)] // Use the message type's name to identify the failing declaration.
        fn $name() {
            $crate::codec::floor_tests::check_message::<$name>();
        }
    };
    ($name:ident, [], []) => {};
    ($name:ident, [fixture], [$($must:ident,)*]) => {
        #[cfg(not(test))]
        compile_error!("only a test fixture may opt out of codec floor coverage");
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __codec_unknown {
    ($field:expr, $at:expr, [closed]) => {{
        if $field.must {
            $crate::codec::skip_unknown($field, $at)
        } else {
            Err($crate::codec::DecodeError::new(
                $at,
                $crate::codec::DecodeErrorKind::BadValue("unknown member"),
            ))
        }
    }};
    ($field:expr, $at:expr, [$($mode:ident)?]) => {
        $crate::codec::skip_unknown($field, $at)
    };
}

#[macro_export]
macro_rules! message {
    (private fields; $($declaration:tt)*) => {
        $crate::message!(@fields visibility $($declaration)*);
    };
    (
        @fields $field_vis:vis visibility
        $(@$fixture:ident)?
        $(#[$attr:meta])*
        $vis:vis struct $name:ident {
            $(
                $(#[$fattr:meta])*
                $num:literal $card:ident $([$must:ident])? $field:ident : $ty:ty
            ),* $(,)?
        } $(=> $validate:path)?
    ) => {
        $(#[$attr])*
        $vis struct $name {
            $(
                $(#[$fattr])*
                $field_vis $field: $crate::__codec_field_ty!($card $ty),
            )*
        }

        const _: () = assert!(
            $crate::codec::ascending(&[$($num),*]),
            concat!("field numbers of ", stringify!($name), " must ascend from 1")
        );

        impl $crate::codec::Value for $name {
            const WIRE: $crate::codec::Wire = $crate::codec::Wire::Len;
            const NAME: &'static str = stringify!($name);

            #[allow(unused_variables)]
            fn write(&self, out: &mut ::std::vec::Vec<u8>) {
                $(
                    $crate::__codec_put!(
                        $card, out, $num, $crate::__codec_must!($($must)?), &self.$field
                    );
                )*
            }

            #[allow(unused_mut)]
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
                        _ => $crate::__codec_unknown!(field, at, [$($fixture)?])?,
                    }
                }
                let decoded = Self {
                    $(
                        $field: $crate::__codec_finish!(
                            $card,
                            $field,
                            concat!(stringify!($name), ".", stringify!($field))
                        ),
                    )*
                };
                $($validate(&decoded)?;)?
                Ok(decoded)
            }

            #[cfg(test)]
            fn places(
                wanted: &str,
                at: &str,
                found: &mut ::std::vec::Vec<::std::string::String>,
            ) {
                if wanted == stringify!($name) {
                    return found.push(at.to_owned());
                }
                $(
                    let field = concat!(".", stringify!($field));
                    $crate::__codec_places!($card $ty, wanted, &[at, field].concat(), found);
                )*
            }
        }

        impl $crate::codec::Message for $name {
            #[cfg(test)]
            const FIELDS: &'static [$crate::codec::FieldDescriptor] = &[
                $(($num, stringify!($field), $crate::__codec_must!($($must)?)),)*
            ];
        }

        $crate::__codec_floor_test!($name, [$($fixture)?], [$($($must,)?) *]);

        impl $crate::held::HeldBytes for $name {
            fn heap_bytes(&self) -> usize {
                0 $(+ $crate::held::HeldBytes::heap_bytes(&self.$field))*
            }
        }
    };
    (@fields $($invalid:tt)*) => {
        compile_error!("invalid codec message declaration");
    };
    ($($declaration:tt)*) => {
        $crate::message!(@fields pub visibility $($declaration)*);
    };
}

#[macro_export]
macro_rules! oneof {
    (
        $(#[$attr:meta])*
        $vis:vis enum $name:ident {
            $(
                $(#[$vattr:meta])*
                $num:literal $var:ident ( $ty:ty )
            ),* $(,)?
        }
    ) => {
        $(#[$attr])*
        $vis enum $name {
            $(
                $(#[$vattr])*
                $var($ty),
            )*
        }

        const _: () = assert!(
            $crate::codec::ascending(&[$($num),*]),
            concat!("variant numbers of ", stringify!($name), " must ascend from 1")
        );

        impl $crate::codec::Value for $name {
            const WIRE: $crate::codec::Wire = $crate::codec::Wire::Len;
            const NAME: &'static str = stringify!($name);

            fn write(&self, out: &mut ::std::vec::Vec<u8>) {
                match self {
                    $(
                        Self::$var(value) => $crate::codec::put_one(out, $num, false, value),
                    )*
                }
            }

            fn read(
                raw: $crate::codec::Raw<'_>,
            ) -> ::std::result::Result<Self, $crate::codec::DecodeError> {
                let at = stringify!($name);
                let bytes = $crate::codec::len_payload(raw, at)?;
                let mut found: ::std::option::Option<Self> = None;
                for field in $crate::codec::Fields::new(bytes, at) {
                    let field = field?;
                    if found.is_some() {
                        return Err($crate::codec::DecodeError::new(
                            at,
                            $crate::codec::DecodeErrorKind::OneofMultiple,
                        ));
                    }
                    found = Some(match field.number {
                        $(
                            $num => {
                                let mut slot: ::std::option::Option<$ty> = None;
                                $crate::codec::take_one(
                                    &mut slot,
                                    field,
                                    concat!(stringify!($name), "::", stringify!($var)),
                                )?;
                                Self::$var(slot.expect("take_one fills the slot"))
                            }
                        )*
                        other => {
                            return Err($crate::codec::DecodeError::new(
                                at,
                                $crate::codec::DecodeErrorKind::UnknownVariant(u64::from(other)),
                            ))
                        }
                    });
                }
                found.ok_or_else(|| {
                    $crate::codec::DecodeError::new(at, $crate::codec::DecodeErrorKind::OneofEmpty)
                })
            }

            #[cfg(test)]
            fn places(
                wanted: &str,
                at: &str,
                found: &mut ::std::vec::Vec<::std::string::String>,
            ) {
                if wanted == stringify!($name) {
                    return found.push(at.to_owned());
                }
                $(
                    let variant = concat!(".", stringify!($var));
                    $crate::__codec_places!(req $ty, wanted, &[at, variant].concat(), found);
                )*
            }
        }

        impl $crate::codec::Message for $name {}

        impl $crate::held::HeldBytes for $name {
            fn heap_bytes(&self) -> usize {
                match self {
                    $( Self::$var(value) => $crate::held::HeldBytes::heap_bytes(value), )*
                }
            }
        }
    };
}

#[macro_export]
macro_rules! values {
    (
        $(#[$attr:meta])*
        $vis:vis enum $name:ident {
            $(
                $(#[$vattr:meta])*
                $num:literal $var:ident
            ),* $(,)?
        }
    ) => {
        $(#[$attr])*
        $vis enum $name {
            $(
                $(#[$vattr])*
                $var,
            )*
        }

        const _: () = assert!(
            $crate::codec::ascending(&[$($num),*]),
            concat!("values of ", stringify!($name), " must ascend from 1")
        );

        impl $crate::codec::Value for $name {
            const WIRE: $crate::codec::Wire = $crate::codec::Wire::Varint;
            const NAME: &'static str = stringify!($name);

            fn write(&self, out: &mut ::std::vec::Vec<u8>) {
                let n: u64 = match self {
                    $( Self::$var => $num, )*
                };
                $crate::codec::put_varint(out, n);
            }

            fn read(
                raw: $crate::codec::Raw<'_>,
            ) -> ::std::result::Result<Self, $crate::codec::DecodeError> {
                let n = <u64 as $crate::codec::Value>::read(raw).map_err(|e| {
                    $crate::codec::DecodeError::new(stringify!($name), e.kind)
                })?;
                match n {
                    $( $num => Ok(Self::$var), )*
                    other => Err($crate::codec::DecodeError::new(
                        stringify!($name),
                        $crate::codec::DecodeErrorKind::UnknownVariant(other),
                    )),
                }
            }
        }

        impl $crate::held::HeldBytes for $name {
            fn heap_bytes(&self) -> usize {
                0
            }
        }
    };
}
