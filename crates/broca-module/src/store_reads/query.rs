//! Typed questions for the store read path (`StoreRuntime::read`).
//!
//! Each question names one [`StoreReadRequest`] variant and carries only its inputs. Its [`Query`]
//! implementation turns the question into that raw request and accepts only the matching
//! [`StoreReadReply`] variant, keeping the reply's payload and inner error exactly as they are.
//! [`Query`] is sealed and implemented only in this module, and [`StoreReadRequest`] does not
//! implement it: a caller picks the answer's type by picking a question, never by unpacking a raw
//! reply.

use std::sync::Arc;

use broca_protocol::{BindPrincipal, RunId};
use broca_session_store::session::{Position, StoredEntry};

use super::{
    mismatched, PageAnswer, PageRequest, PlanChangeRead, RefreshedIdentities, StoreReadReply,
    StoreReadRequest, StoredMedia,
};
use crate::serve::ServeError;
use crate::store_status::MediaReadGeneration;

mod sealed {
    pub trait Sealed {}
}

/// A typed store read question. Sealed: implemented only for the questions defined in this module.
pub(crate) trait Query: sealed::Sealed {
    /// What the raw reply carries for this question's variant, including its inner `Result`
    /// and error type when the reply has one.
    type Answer;

    /// Consumes the question into the raw request it stands for.
    fn into_request(self) -> StoreReadRequest;

    /// Extracts this question's answer from `reply`, or refuses a reply of another read as a
    /// permanent protocol mismatch.
    fn check_reply(reply: StoreReadReply) -> Result<Self::Answer, ServeError>;
}

/// The one table of typed questions: `unit`, `tuple` or `named` fields, the `StoreReadReply`
/// variant answering it (`DurableView` is answered by `Position`, all others by their own name),
/// and the exact inner type of that reply variant.
macro_rules! query_table {
    ($mac:ident) => {
        $mac! {
            (
                tuple
                /// `run.admission` for one run's frozen start.
                RunAdmission(
                    /// The run whose frozen start is asked for.
                    run_id: RunId,
                ) => RunAdmission: Result<Option<broca_wire::RunAdmissionResponse>, ServeError>
            )
            (
                tuple
                /// `run.status` for one run.
                RunStatus(
                    /// The run id to read.
                    run_id: RunId,
                ) => RunStatus: Result<broca_wire::RunStatusResponse, ServeError>
            )
            (
                tuple
                /// `run.status` as the wire answers a run id, which may name a queued send.
                RunStatusReply(
                    /// The run or send id to read.
                    run_id: RunId,
                ) => RunStatusReply: Result<broca_wire::RunStatusReply, ServeError>
            )
            (
                tuple
                /// `run.result` for one run.
                RunResult(
                    /// The run id to read.
                    run_id: RunId,
                ) => RunResult: Result<broca_wire::RunResultResponse, ServeError>
            )
            (
                tuple
                /// `run.tool_calls` for one run's tool calls.
                RunToolCalls(
                    /// The tool calls page request.
                    request: cortexkit_role_llm_runner::tool_calls::ToolCallsRequest,
                ) => RunToolCalls: Result<
                    cortexkit_role_llm_runner::tool_calls::ToolCallsPage,
                    ServeError,
                >
            )
            (
                named
                /// `send.status` and `session.send_status`.
                SendStatus {
                    /// The run the send was assigned to, when known.
                    assigned: Option<RunId>,
                    /// The id of the send.
                    send_id: String,
                    /// The sender the caller asks as, when it names one.
                    principal: Option<BindPrincipal>,
                    /// Whether to collect a miss for the displaced-send checkpoint.
                    include_replaced: bool,
                    /// Whether the current stored revision must authorize the read again.
                    recheck_access: bool,
                } => SendStatus: Result<broca_wire::SendReplyWire, ServeError>
            )
            (
                unit
                /// `session.head`, as the session alone decides it.
                Head => Head: Result<Box<crate::store_head::StoreHead>, ServeError>
            )
            (
                tuple
                /// A `session.read` page.
                Page(
                    /// What the page asks of the session.
                    page: PageRequest,
                ) => Page: Result<PageAnswer, ServeError>
            )
            (
                named
                /// A page of entries, as `session.entries` reads them: up to `limit` from ordinal `from`.
                Entries {
                    /// The first ordinal to read.
                    from: u64,
                    /// At most how many entries to return.
                    limit: usize,
                } => Entries: Result<Vec<StoredEntry>, ServeError>
            )
            (
                unit
                /// Internal authorization only: ownership without forcing pending records durable.
                AuthorizationOwnership => AuthorizationOwnership: Result<broca_core::SessionOwnershipV1, String>
            )
            (
                unit
                /// The smaller ownership projection used by authorization checks.
                AuthorizationChecks => AuthorizationChecks: Result<
                    Box<crate::store_authorization::OwnershipChecks>,
                    String,
                >
            )
            (
                tuple
                /// Internal reader-policy admission, without page work or an actor recovery.
                AuthorizationRead(
                    /// The caller and operation to admit.
                    access: crate::reader_admission::ReadAccess,
                ) => AuthorizationRead: Result<(), ServeError>
            )
            (
                unit
                /// The frozen scope of a chat with a recorded linked payer.
                LinkedScope => LinkedScope: Option<broca_protocol::SessionScope>
            )
            (
                tuple
                /// Cached model and request facts, admitted against the same snapshot as head.
                ModelChangeCosts(
                    model: Box<cortexkit_role_llm_runner::head_selection::PlanModel>,
                    principal: Option<BindPrincipal>,
                ) => ModelChangeCosts: Result<Box<cortexkit_role_llm_runner::head_selection::ModelChangeCosts>, ServeError>
            )
            (
                tuple
                /// Internal authorization only: the immutable sender of a queued submission.
                AuthorizationSubmissionSender(
                    /// The submission id whose sender is asked for.
                    id: String,
                ) => AuthorizationSubmissionSender: Result<Option<BindPrincipal>, ServeError>
            )
            (
                named
                /// One `compaction-runner/v1` operation (see `store_entries::serve_compaction`).
                #[derive(Clone)]
                Compaction {
                    /// The session's bind identity.
                    key: broca_protocol::BindIdentity,
                    /// The caller the daemon identified on the route, never a request field.
                    caller: Option<String>,
                    /// The compaction operation method.
                    method: String,
                    /// The operation's raw JSON parameters.
                    params: Box<serde_json::value::RawValue>,
                } => Compaction: Result<
                    Box<serde_json::value::RawValue>,
                    broca_core::compaction_v2::protocol::wire::Refusal,
                >
            )
            (
                named
                /// What `session.history` reads about the session besides its pages, resolving `mid` when it names one.
                HistoryHead {
                    /// The message id to resolve, when one is named.
                    mid: Option<String>,
                } => HistoryHead: Result<crate::store_entries::HistoryHead, ServeError>
            )
            (
                named
                /// The medium with digest `sha256` that a record of the session names, with its bytes.
                Media {
                    /// The digest of the medium.
                    sha256: String,
                    /// The read generation guarding cached index entries and bytes.
                    generation: MediaReadGeneration,
                } => Media: Result<Option<StoredMedia>, ServeError>
            )
            (
                tuple
                /// An upload link and fresh bytes, from the current chat part only.
                UploadLink(
                    /// The upload that the link names.
                    upload: crate::upload_links::UploadTag,
                ) => UploadLink: Result<
                    crate::upload_links::UploadResolution,
                    broca_session_store::session::SessionError,
                >
            )
            (
                tuple
                /// Where part number `tag` sits, for output references.
                TagLocation(
                    /// The part number to locate.
                    tag: u64,
                ) => TagLocation: Result<broca_core::TagLocation, ServeError>
            )
            (
                named
                /// The compaction view the model step that wrote message `ordinal` (counting from 0) was rendered under.
                WritingView {
                    /// The zero-based ordinal of the message.
                    ordinal: u64,
                } => WritingView: Result<
                    Option<broca_core::compaction_provider::view::CompactionView>,
                    ServeError,
                >
            )
            (
                named
                /// Whether the request that wrote message `reply` showed part number `tag` of an imported message.
                RequestShowed {
                    /// The zero-based ordinal of the message the request wrote.
                    reply: u64,
                    /// The part number to check.
                    tag: u64,
                } => RequestShowed: Result<bool, ServeError>
            )
            (
                tuple
                /// The plan manifest run `run_id` was admitted under.
                RunManifest(
                    /// The run id whose plan manifest is asked for.
                    run_id: RunId,
                ) => RunManifest: Result<Option<Arc<broca_records::record::PlanManifest>>, ServeError>
            )
            (
                unit
                /// Output references use the original session's lineage ID after conversion,
                /// otherwise the current store incarnation, not the public history cursor.
                OutputRefNamespace => OutputRefNamespace: String
            )
            (
                named
                /// What a plan-change op's preflight reads about the session for a request naming `generation` and `send_id`.
                PlanChange {
                    /// The plan generation named by the request.
                    generation: Option<u64>,
                    /// The send id named by the request.
                    send_id: Option<String>,
                } => PlanChange: Result<PlanChangeRead, String>
            )
            (
                unit
                /// The plan identities a later send's plan is checked against once the session took a refresh.
                PlanIdentities => PlanIdentities: Result<RefreshedIdentities, String>
            )
            (
                unit
                /// What `session.baseline` reports, before its owner check and cache declaration.
                Baseline => Baseline: Result<Option<Box<crate::store_plan_change::BaselineFacts>>, String>
            )
            (
                unit
                /// The applied manifest and dated requests under it, without opening an actor.
                PlanView => PlanView: Result<
                    broca_wire::plan_view::PlanViewResponse,
                    crate::store_plan_view::Error,
                >
            )
            (
                named
                /// The ledger records how the provider-held calls named by `call_keys` are classified.
                HeldCalls {
                    /// The provider call keys to classify.
                    call_keys: Vec<String>,
                } => HeldCalls: Result<Arc<crate::late_results_puller::HeldCallRecords>, String>
            )
            (
                tuple
                /// Where the session stands as stored, for a read that runs its own code over the session. The answer is the session's position.
                DurableView(
                    /// The reason the position is read, as counted in the memory report.
                    reason: &'static str,
                ) => Position: Position
            )
        }
    };
}

macro_rules! define_one_question {
    (
        unit $(#[$meta:meta])* $name:ident => $rname:ident : $answer:ty
    ) => {
        $(#[$meta])*
        pub(crate) struct $name;

        impl sealed::Sealed for $name {}

        impl Query for $name {
            type Answer = $answer;

            fn into_request(self) -> StoreReadRequest {
                StoreReadRequest::$name
            }

            fn check_reply(reply: StoreReadReply) -> Result<Self::Answer, ServeError> {
                match reply {
                    StoreReadReply::$rname(answer) => Ok(answer),
                    _ => Err(mismatched()),
                }
            }
        }
    };
    (
        tuple $(#[$meta:meta])* $name:ident(
            $( $(#[$fmeta:meta])* $fname:ident : $fty:ty ),* $(,)?
        ) => $rname:ident : $answer:ty
    ) => {
        $(#[$meta])*
        pub(crate) struct $name( $( $(#[$fmeta])* pub(crate) $fty ),* );

        impl sealed::Sealed for $name {}

        impl Query for $name {
            type Answer = $answer;

            fn into_request(self) -> StoreReadRequest {
                let Self($($fname),*) = self;
                StoreReadRequest::$name($($fname),*)
            }

            fn check_reply(reply: StoreReadReply) -> Result<Self::Answer, ServeError> {
                match reply {
                    StoreReadReply::$rname(answer) => Ok(answer),
                    _ => Err(mismatched()),
                }
            }
        }
    };
    (
        named $(#[$meta:meta])* $name:ident {
            $( $(#[$fmeta:meta])* $fname:ident : $fty:ty ),* $(,)?
        } => $rname:ident : $answer:ty
    ) => {
        $(#[$meta])*
        pub(crate) struct $name {
            $( $(#[$fmeta])* pub(crate) $fname: $fty ),*
        }

        impl sealed::Sealed for $name {}

        impl Query for $name {
            type Answer = $answer;

            fn into_request(self) -> StoreReadRequest {
                let Self { $($fname),* } = self;
                StoreReadRequest::$name { $($fname),* }
            }

            fn check_reply(reply: StoreReadReply) -> Result<Self::Answer, ServeError> {
                match reply {
                    StoreReadReply::$rname(answer) => Ok(answer),
                    _ => Err(mismatched()),
                }
            }
        }
    };
}

macro_rules! define_questions {
    () => {};
    ($entry:tt $($rest:tt)*) => {
        define_one_question!$entry;
        define_questions!($($rest)*);
    };
}

/// Emits compile-only exhaustive matches over both raw enums. If either raw enum gains a variant,
/// one of these matches stops being exhaustive until the table names it. Each request arm takes
/// the raw request by value and builds the matching question, which is also a non-test use of
/// every question type and its inputs. Anonymous constants are never run or reported unused.
macro_rules! exhaustive_checks {
    (@acc [$($req_arms:tt)*] [$($reply_arms:tt)*]) => {
        const _: fn(StoreReadRequest) -> StoreReadRequest = |request| match request {
            $($req_arms)*
        };
        const _: fn(StoreReadReply) = |reply| match reply {
            $($reply_arms)*
            // Only the replacement-aware raw read consumes this alternative to SendStatus.
            StoreReadReply::SendStatusMiss { .. } => {},
        };
    };
    (
        @acc [$($req_arms:tt)*] [$($reply_arms:tt)*]
        ( unit $(#[$meta:meta])* $name:ident => $rname:ident : $answer:ty )
        $($rest:tt)*
    ) => {
        exhaustive_checks!(@acc
            [$($req_arms)* StoreReadRequest::$name => $name.into_request(),]
            [$($reply_arms)* StoreReadReply::$rname(answer) => { let _ = answer; },]
            $($rest)*
        );
    };
    (
        @acc [$($req_arms:tt)*] [$($reply_arms:tt)*]
        ( tuple $(#[$meta:meta])* $name:ident(
            $( $(#[$fmeta:meta])* $fname:ident : $fty:ty ),* $(,)?
        ) => $rname:ident : $answer:ty )
        $($rest:tt)*
    ) => {
        exhaustive_checks!(@acc
            [$($req_arms)* StoreReadRequest::$name($($fname),*) => $name($($fname),*).into_request(),]
            [$($reply_arms)* StoreReadReply::$rname(answer) => { let _ = answer; },]
            $($rest)*
        );
    };
    (
        @acc [$($req_arms:tt)*] [$($reply_arms:tt)*]
        ( named $(#[$meta:meta])* $name:ident {
            $( $(#[$fmeta:meta])* $fname:ident : $fty:ty ),* $(,)?
        } => $rname:ident : $answer:ty )
        $($rest:tt)*
    ) => {
        exhaustive_checks!(@acc
            [$($req_arms)* StoreReadRequest::$name { $($fname),* } => $name { $($fname),* }.into_request(),]
            [$($reply_arms)* StoreReadReply::$rname(answer) => { let _ = answer; },]
            $($rest)*
        );
    };
    ($($entries:tt)*) => {
        exhaustive_checks!(@acc [] [] $($entries)*);
    };
}

query_table!(define_questions);
query_table!(exhaustive_checks);
