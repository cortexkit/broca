use super::{decode_error_body, ConnError, Frame, FrameType, RejectedMessage};
use subc_protocol::error_codes::{MODULE_RELOADING, STALE_ROUTE_EPOCH, UNKNOWN_CHANNEL};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ToolReplyEvidence {
    Unproven,
    Provider,
    Daemon(ToolNonDelivery),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolNonDelivery {
    Reopen,
    Reload,
    DaemonUpgrade,
}

/// Decode an Error selected by the waiter for the request's channel, epoch, and correlation ID.
/// Decoding a body alone cannot establish that the daemon wrote it.
pub(super) fn decode(frame: &Frame) -> RejectedMessage {
    debug_assert_eq!(frame.header.ty, FrameType::Error);
    let mut rejection = decode_error_body(&frame.body);
    rejection.tool_reply = if frame.header.flags.is_daemon_origin() {
        match rejection.code() {
            UNKNOWN_CHANNEL | STALE_ROUTE_EPOCH => {
                ToolReplyEvidence::Daemon(ToolNonDelivery::Reopen)
            }
            MODULE_RELOADING if crate::daemon_upgrade::is_switch_refusal(&rejection) => {
                ToolReplyEvidence::Daemon(ToolNonDelivery::DaemonUpgrade)
            }
            MODULE_RELOADING => ToolReplyEvidence::Daemon(ToolNonDelivery::Reload),
            _ => ToolReplyEvidence::Unproven,
        }
    } else {
        ToolReplyEvidence::Provider
    };
    rejection
}

impl RejectedMessage {
    pub(crate) fn tool_non_delivery(&self, actual_module: &str) -> Option<ToolNonDelivery> {
        match self.tool_reply {
            ToolReplyEvidence::Daemon(proof) => Some(proof),
            // These are AFT's before-start refusals, not guarantees made by other providers
            // or by federation. Match the actual route target, never the default provider.
            ToolReplyEvidence::Provider
                if actual_module == "aft"
                    && matches!(self.code(), "route_not_bound" | "route_reclaimed") =>
            {
                Some(ToolNonDelivery::Reopen)
            }
            _ => None,
        }
    }
}

impl ConnError {
    pub(crate) fn tool_non_delivery(&self, actual_module: &str) -> Option<ToolNonDelivery> {
        match self {
            // The route handle was checked before the writer accepted the request.
            Self::StaleRouteHandle(_) => Some(ToolNonDelivery::Reopen),
            Self::Rejected(rejection) => rejection.tool_non_delivery(actual_module),
            _ => None,
        }
    }
}

#[cfg(test)]
pub(crate) fn daemon_tool_refusal_for_test(body: &[u8]) -> RejectedMessage {
    let frame = Frame::build(
        FrameType::Error,
        super::data_flags().with_daemon_origin(),
        1,
        1,
        1,
        body.to_vec(),
    )
    .unwrap();
    decode(&frame)
}
