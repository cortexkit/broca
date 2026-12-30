//! Request types for `session.import`.

use broca_protocol::Message;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportParams {
    pub messages: Vec<Message>,
    pub import_id: String,
    pub origin: ImportOriginParams,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportOriginParams {
    pub kind: ImportOriginKind,
    pub source_ref: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportOriginKind {
    Import,
}
