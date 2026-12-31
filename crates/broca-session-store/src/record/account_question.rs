//! Private evidence of the account request chosen for a queued submission.

use std::fmt;

use broca_protocol::{json::Json, AuthMethod, BindPrincipal, SessionScope};
use broca_records::record::ConversationKeySource;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use super::routing_admission::{read_private_json, Envelope};
use super::{AdmissionParams, RoutingAdmission, ValidatedRoutingAdmission};
use crate::codec::{DecodeError, DecodeErrorKind, Raw, Value, Wire};
use crate::held::HeldBytes;

#[cfg(test)]
mod tests;

/// Private account request evidence, kept as one shared compact JSON value.
#[derive(Clone, PartialEq, Eq)]
pub struct AccountQuestion(Json);

/// The typed, post-negotiation request and the local facts needed to retain it.
pub struct AccountQuestionInput {
    pub params: AdmissionParams,
    pub auth_method: AuthMethod,
    pub conversation_key_source: ConversationKeySource,
    pub pinned_credential_id: Option<String>,
    pub base_wire_model_id: Option<String>,
    /// Actual catalog provider and model, which may have other names in routing params.
    pub provider: String,
    pub model: String,
    pub scope: Option<SessionScope>,
}

/// The admitted scope, catalog names, and checked routing request. This is not authorization.
#[non_exhaustive]
pub struct ValidatedAccountQuestion {
    pub scope: Option<SessionScope>,
    pub provider: String,
    pub model: String,
    pub admission: ValidatedRoutingAdmission,
}

/// A checked admission id and normalized scope, without a wire-mode or authorization check.
pub(crate) struct AccountQuestionIdentity {
    pub(crate) admission_id: String,
    pub(crate) scope: Option<SessionScope>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidAccountQuestion;

impl fmt::Display for InvalidAccountQuestion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid saved account question")
    }
}

impl std::error::Error for InvalidAccountQuestion {}

impl fmt::Debug for AccountQuestion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AccountQuestion([redacted])")
    }
}

impl AccountQuestion {
    /// Keep the exact post-negotiation request. The scope must be the normalized admitted
    /// `SessionScope` returned by `decide_scope`, not the scope stamped on the bind before
    /// admission normalizes `agent_id_frozen`, `agent_id`, and `sender`. Use `None` only for
    /// an unscoped request. This check grants no permission to use the request or scope.
    pub fn new(
        submission_id: &str,
        input: AccountQuestionInput,
    ) -> Result<Self, InvalidAccountQuestion> {
        // An unknown source can serialize as the same token as a known source.
        if matches!(
            input.conversation_key_source,
            ConversationKeySource::Other(_)
        ) {
            return Err(InvalidAccountQuestion);
        }
        if let Some(scope) = &input.scope {
            // Check the typed principal before encoding: `Unknown` can hold any JSON value,
            // including one that would deserialize as a known kind.
            validate_scope(scope)?;
        }
        let admission = Envelope {
            params: input.params,
            auth_method: input.auth_method.as_token().to_owned(),
            conversation_key_source: input.conversation_key_source,
            pinned_credential_id: input.pinned_credential_id,
            base_wire_model_id: input.base_wire_model_id,
        };
        let value = serde_json::to_value(SavedQuestion {
            admission: &admission,
            provider: &input.provider,
            model: &input.model,
            scope: input.scope.as_ref(),
        })
        .map_err(|_| InvalidAccountQuestion)?;
        let question = Self(value.into());
        let identity = question.validate_submission(submission_id)?;
        if identity.admission_id != admission.params.admission_id || identity.scope != input.scope {
            return Err(InvalidAccountQuestion);
        }
        Ok(question)
    }

    /// Check the binding when decoding the record or checkpoint entry that names the submission.
    /// This does not require the wire mode used to render the original request.
    pub(crate) fn validate_submission(
        &self,
        submission_id: &str,
    ) -> Result<AccountQuestionIdentity, InvalidAccountQuestion> {
        let value = self.0.parse();
        let parts = QuestionParts::parse(&value)?;
        let admission_id = RoutingAdmission::validate_queued_shape(parts.admission, submission_id)
            .map_err(|_| InvalidAccountQuestion)?;
        Ok(AccountQuestionIdentity {
            admission_id,
            scope: parts.scope,
        })
    }

    /// Return checked evidence. A saved base wire model still requires the caller's actual
    /// wire mode. Neither this check nor a matching submission authorizes use of the evidence.
    pub fn validated(
        &self,
        submission_id: &str,
        wire_mode_present: bool,
    ) -> Result<ValidatedAccountQuestion, InvalidAccountQuestion> {
        let value = self.0.parse();
        let parts = QuestionParts::parse(&value)?;
        let admission =
            RoutingAdmission::validate_queued(parts.admission, submission_id, wire_mode_present)
                .map_err(|_| InvalidAccountQuestion)?;
        Ok(ValidatedAccountQuestion {
            scope: parts.scope,
            provider: parts.provider.to_owned(),
            model: parts.model.to_owned(),
            admission,
        })
    }
}

impl Value for AccountQuestion {
    const WIRE: Wire = Wire::Len;
    const NAME: &'static str = "AccountQuestion";

    fn write(&self, out: &mut Vec<u8>) {
        self.0.write(out);
    }

    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        let json = read_private_json(raw, Self::NAME)?;
        let value = json.parse();
        QuestionParts::parse(&value)
            .and_then(|parts| {
                RoutingAdmission::parse_saved(parts.admission).map_err(|_| InvalidAccountQuestion)
            })
            .map_err(|_| {
                DecodeError::new(
                    Self::NAME,
                    DecodeErrorKind::BadValue("invalid account question shape"),
                )
            })?;
        Ok(Self(json))
    }
}

impl HeldBytes for AccountQuestion {
    fn heap_bytes(&self) -> usize {
        self.0.heap_bytes()
    }
}

#[derive(Serialize)]
struct SavedQuestion<'a> {
    admission: &'a Envelope,
    provider: &'a str,
    model: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<&'a SessionScope>,
}

struct QuestionParts<'a> {
    admission: &'a JsonValue,
    provider: &'a str,
    model: &'a str,
    scope: Option<SessionScope>,
}

impl<'a> QuestionParts<'a> {
    fn parse(value: &'a JsonValue) -> Result<Self, InvalidAccountQuestion> {
        let object = value.as_object().ok_or(InvalidAccountQuestion)?;
        let scope = object.get("scope").map(parse_scope).transpose()?;
        if object.len() != 3 + usize::from(scope.is_some()) {
            return Err(InvalidAccountQuestion);
        }
        let name = |key| {
            object
                .get(key)
                .and_then(JsonValue::as_str)
                .filter(|name| !name.is_empty())
                .ok_or(InvalidAccountQuestion)
        };
        Ok(Self {
            admission: object.get("admission").ok_or(InvalidAccountQuestion)?,
            provider: name("provider")?,
            model: name("model")?,
            scope,
        })
    }
}

fn parse_scope(value: &JsonValue) -> Result<SessionScope, InvalidAccountQuestion> {
    let object = value.as_object().ok_or(InvalidAccountQuestion)?;
    // Keep the stored field set closed even if SessionScope learns new fields later.
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "owner"
                | "ref"
                | "scope_epoch"
                | "flow_id"
                | "sender"
                | "agent_id"
                | "run_id"
                | "agent_id_frozen"
        )
    }) {
        return Err(InvalidAccountQuestion);
    }
    let scope = SessionScope::deserialize(value).map_err(|_| InvalidAccountQuestion)?;
    // SessionScope accepts spellings that would lose information, such as a null sender or
    // an explicit false marker. The evidence must round-trip without rewriting them.
    if serde_json::to_value(&scope).map_err(|_| InvalidAccountQuestion)? != *value {
        return Err(InvalidAccountQuestion);
    }
    validate_scope(&scope)?;
    Ok(scope)
}

fn validate_scope(scope: &SessionScope) -> Result<(), InvalidAccountQuestion> {
    fn known(principal: &BindPrincipal) -> bool {
        match principal {
            BindPrincipal::Direct | BindPrincipal::Unverified => true,
            BindPrincipal::Reserved { module_id } => !module_id.is_empty(),
            BindPrincipal::Unknown(_) => false,
        }
    }
    if scope.scope_ref.is_empty()
        || !known(&scope.owner)
        || scope.sender.as_ref().is_some_and(|sender| !known(sender))
        || [&scope.flow_id, &scope.run_id, &scope.agent_id]
            .into_iter()
            .any(|id| id.as_deref() == Some(""))
    {
        return Err(InvalidAccountQuestion);
    }
    let valid = match (&scope.flow_id, &scope.run_id) {
        (None, None) => {
            scope.sender.is_none() && scope.agent_id.is_none() && !scope.agent_id_frozen
        }
        (Some(_), None) => scope.sender.is_some(),
        (None, Some(_)) => {
            scope.sender.is_some() && scope.agent_id.is_some() && !scope.agent_id_frozen
        }
        (Some(_), Some(_)) => false,
    };
    valid.then_some(()).ok_or(InvalidAccountQuestion)
}
