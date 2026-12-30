//! `tool.withdraw`: the caller of a held model call takes it back. A call that still waits for the
//! person's consent then never runs, and any other answers how far it got.

use broca_protocol::{BindPrincipal, SendScope};
use broca_store::grants::{FinalKind, HeldCall, ScopeIdentity, Withdrawal};
use cortexkit_role_tool_provider::withdraw::{
    parse_withdraw_request, resolve_carrier, CallerProblem, CarrierResolution, RefusalReason,
    StartedOutcome, WithdrawAnswer,
};
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use subc_protocol::{tool_call::ToolCallRequest, ErrorBody};

use super::held::{
    late_entry, late_internal, late_raw, late_refusal, not_started, raw_late_entry, HeldCalls,
    WITHDRAWN,
};

pub(super) struct Withdrawn {
    pub answer: Box<RawValue>,
    /// The key of the consent card that no call waits on any more because of this withdrawal.
    pub unwanted_card: Option<String>,
}

impl HeldCalls {
    /// Answer one `tool.withdraw` request on a route the daemon stamped with `principal` and
    /// `scope`. The answer is read from the call's stored row, so a repeat gets the same one.
    pub(super) fn withdraw(
        &self,
        request: &ToolCallRequest,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        now_ms: i64,
    ) -> Result<Withdrawn, Vec<u8>> {
        let mut arguments = parse_withdraw_request(request).map_err(refused)?;
        let caller = principal
            .ok_or_else(|| {
                late_refusal(
                    "scope_required",
                    "a withdrawal requires a daemon-stamped caller principal",
                )
            })?
            .canonical_owner_string();
        let stamp = match scope {
            SendScope::Stamped(bind) => Some(super::consent::identity(&bind.scope)),
            _ => None,
        };
        // `resolve_carrier` compares owners as strings, and a module that changed its id is the
        // same owner under both.
        let canonical = |owner: &str| broca_protocol::canonical_owner(owner).into_owned();
        arguments.carrier = arguments.carrier.as_deref().map(canonical);
        if let Some(named) = &mut arguments.scope {
            named.owner = canonical(&named.owner);
        }
        let route_scope =
            stamp
                .as_ref()
                .map(|stamp| cortexkit_role_tool_provider::scope::ScopeIdentity {
                    owner: canonical(&stamp.owner),
                    scope_ref: stamp.scope_ref.clone(),
                    scope_epoch: stamp.scope_epoch,
                });
        let problem = |problem: CallerProblem| refused(problem.error());
        let (carrier, absent) =
            match resolve_carrier(&caller, route_scope.as_ref(), &arguments).map_err(problem)? {
                CarrierResolution::Carrier(carrier) => (carrier, None),
                // The scope's owner may have left out whose call it means.
                CarrierResolution::OwnerAsCarrier(owner) => {
                    (owner, Some(CallerProblem::CarrierRequired))
                }
            };
        self.withdraw_from(&carrier, &arguments.call_key, stamp.as_ref(), now_ms)
            .and_then(|withdrawn| match (withdrawn, absent) {
                (Some(withdrawn), _) => Ok(withdrawn),
                (None, Some(absent)) => Err(problem(absent)),
                (None, None) => Ok(Withdrawn {
                    answer: late_raw(WithdrawAnswer::UnknownCall.encode())?,
                    unwanted_card: None,
                }),
            })
    }

    /// End the call `carrier` raised under `call_key` if it still waits, and answer from its row.
    /// `None` when there is no such call.
    fn withdraw_from(
        &self,
        carrier: &str,
        call_key: &str,
        scope: Option<&ScopeIdentity>,
        now_ms: i64,
    ) -> Result<Option<Withdrawn>, Vec<u8>> {
        let body = not_started(WITHDRAWN);
        match self
            .store
            .withdraw(carrier, call_key, scope, &body, now_ms)
            .map_err(late_internal)?
        {
            Withdrawal::Unknown => Ok(None),
            Withdrawal::AnotherScope => Err(refused(CallerProblem::NotPermitted.error())),
            Withdrawal::Found {
                call,
                unwanted_card,
            } => Ok(Some(Withdrawn {
                answer: answer(&call)?,
                unwanted_card,
            })),
        }
    }
}

/// What the row of a call that no longer waits says to its caller.
fn answer(call: &HeldCall) -> Result<Box<RawValue>, Vec<u8>> {
    let Some(result) = &call.final_result else {
        // The person allowed it, and its request may be at the provider.
        let outcome = StartedOutcome::Unknown;
        return late_raw(WithdrawAnswer::AlreadyStarted { outcome }.encode());
    };
    if result.kind == FinalKind::NotStarted {
        let body: Value = serde_json::from_str(&result.body).map_err(late_internal)?;
        let reason = match body["detail"]["consent"].as_str().unwrap_or("unknown") {
            WITHDRAWN => return late_raw(WithdrawAnswer::Withdrawn.encode()),
            // `pending` is a call whose own ten minutes passed without an answer.
            "pending" | "expired" => RefusalReason::Expired,
            "denied" => RefusalReason::Denied,
            "scope_ended" => RefusalReason::ScopeEnded,
            other => RefusalReason::Other(other.to_owned()),
        };
        return late_raw(WithdrawAnswer::Refused { reason }.encode());
    }
    // The reply as the late result carries it, kept raw so that the numbers an `llm_extract` call
    // read stay spelled as the provider sent them.
    #[derive(Deserialize)]
    struct Entry<'a> {
        #[serde(borrow)]
        result: &'a RawValue,
    }
    #[derive(Serialize)]
    struct Completed<'a> {
        answer: &'static str,
        result: &'a RawValue,
        result_retained: bool,
    }
    let entry = raw_late_entry(call, late_entry(call)?)?;
    let entry: Entry<'_> = serde_json::from_str(entry.get()).map_err(late_internal)?;
    serde_json::value::to_raw_value(&Completed {
        answer: cortexkit_role_tool_provider::withdraw::answers::COMPLETED,
        result: entry.result,
        result_retained: true,
    })
    .map_err(late_internal)
}

/// A refusal in the contract's own body. It answers no model call, so it states no spend.
fn refused(error: ErrorBody) -> Vec<u8> {
    serde_json::to_vec(&error).expect("a withdrawal refusal encodes")
}
