use broca_protocol::{json::Json, ProviderError};
use broca_session_store::record::KeySearchGrant;

pub enum KeyRoute {
    Grant(Box<KeySearchGrant>),
    NoOtherKey { keys_exhausted: bool },
    Limit(Json),
    Waiting,
    End(Box<ProviderError>),
}
