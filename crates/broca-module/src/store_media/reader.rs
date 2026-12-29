//! One read-only handle serves both the media objects and the records that name them.

use std::ops::Range;
use std::sync::Arc;

use broca_session_store::backend::{BackendError, SessionAddr, SessionBackend, Version};
use broca_session_store::codec::Id128;
use futures::FutureExt as _;

// Hide the reader's concrete backend type so the index can use it with any session writer.
// These are exactly the reads used by MediaObjects and a bounded StoredRecords reader.
macro_rules! reads {
    ($($method:ident($($arg:ident: $arg_type:ty),*) -> $value:ty;)*) => {
        trait ImmediateReads: Send + Sync {
            $(fn $method(&self, $($arg: $arg_type),*) -> Result<$value, BackendError>;)*
        }

        impl<R: SessionBackend + Send + Sync> ImmediateReads for R {
            $(fn $method(&self, $($arg: $arg_type),*) -> Result<$value, BackendError> {
                SessionBackend::$method(self, $($arg),*)
                    .now_or_never()
                    .ok_or_else(|| BackendError::Io(std::io::Error::other(concat!(
                        "the media projection read did not complete immediately: ", stringify!($method)
                    ))))?
            })*
        }

        impl SessionBackend for ReadBackend {
            $(async fn $method(&self, $($arg: $arg_type),*) -> Result<$value, BackendError> {
                self.0.$method($($arg),*)
            })*

            async fn read_head(&self, _: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
                Err(NOT_PINNED)
            }

            async fn get_setup(&self, _: &str) -> Result<Option<Vec<u8>>, BackendError> {
                Err(NOT_PINNED)
            }

            async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
                Err(NOT_PINNED)
            }

            reject_writes! {
                write_head(&SessionAddr, &[u8], Option<Version>, Version) -> Version;
                create_log(&SessionAddr, &Id128, Version) -> ();
                append_log(&SessionAddr, &Id128, &[u8], u64, Version, bool) -> u64;
                truncate_log(&SessionAddr, &Id128, u64, u64, Version) -> ();
                delete_log(&SessionAddr, &Id128, Version) -> ();
                put_object(&SessionAddr, &str, &[u8], Version) -> ();
                sync_objects(&SessionAddr, &Id128, Version) -> ();
                delete_object(&SessionAddr, &str, Version) -> ();
                delete_change(&SessionAddr, &Id128, Version) -> ();
                delete_session(&SessionAddr, Version) -> ();
                put_setup(&str, &[u8]) -> ();
            }
        }
    };
}

macro_rules! reject_writes {
    ($($method:ident($($arg:ty),*) -> $value:ty;)*) => {
        $(async fn $method(&self, $(_: $arg),*) -> Result<$value, BackendError> {
            Err(BackendError::Corrupt("the media projection reader cannot write"))
        })*
    };
}

const NOT_PINNED: BackendError = BackendError::Corrupt("read outside the pinned media projection");

#[derive(Clone)]
pub(super) struct ReadBackend(Arc<dyn ImmediateReads>);

impl ReadBackend {
    pub(super) fn new(reader: impl SessionBackend + Send + Sync + 'static) -> Self {
        Self(Arc::new(reader))
    }
}

reads! {
    read_log(addr: &SessionAddr, log: &Id128, range: Range<u64>) -> Vec<u8>;
    log_end(addr: &SessionAddr, log: &Id128) -> u64;
    get_object(addr: &SessionAddr, name: &str) -> Option<Vec<u8>>;
    object_size(addr: &SessionAddr, name: &str) -> Option<u64>;
    get_object_range(addr: &SessionAddr, name: &str, range: Range<u64>) -> Option<Vec<u8>>;
}

#[cfg(test)]
pub(super) mod probes;
