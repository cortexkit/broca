//! Turns a chat's neutral messages into the rows of the session store, and back.
//!
//! A chat can run on several harnesses, one after the other. Each keeps messages in its own way,
//! so between them a message has a *neutral* form: [`NeutralMessage`]. Two programs write that
//! form into the session store. Thalamus, which runs other harnesses, keeps a chat's closed
//! messages (those that no model is sent any more) in sealed files of the store's format. Model
//! Runner takes in the messages a chat still works with. This crate is the one converter for
//! both, so that a message never depends on which of them stored it.
//!
//! [`convert`] turns messages into rows. [`restore`] turns rows into messages, and
//! [`restore_source`] into the very messages they were made from. [`read_closed`] reads rows without
//! the bytes of their files, for somebody who only shows them. None of them opens a session:
//! the caller reads and writes the store. `convert` reads back what it made and compares
//! it with what it was given, so a message that the rows can't hold in full is refused by its
//! number and by what would change, and nothing is lost without a word.
//!
//! Between two programs a message travels as an entry of the runner contract's package, with its
//! facts beside it. [`package`] turns messages into that form and back.
//!
//! The programs differ in three things, which are [`Options`]:
//!
//! - **Where results stand** ([`Results`]). Some harnesses store a call's result inside the calling
//!   message, others beside a person's words. A sealed file keeps it there. A chat that goes on
//!   needs it in a row of its own, because every provider request takes results from there.
//! - **What happens to provider signatures** ([`Signatures`]). A provider accepts a signature only
//!   from the model that made it, and a closed message is never sent again.
//! - **What happens to a part that no row can hold** ([`Unstored`]). A sealed file must hold every
//!   message in full, so there the message is refused. A chat that moves goes on without the part.

use std::collections::BTreeSet;
use std::io;

use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::text::Text;
use serde_json::{Map, Value};

mod conversion;
mod convert;
mod leave_out;
mod media;
mod normalize;
mod own_row;
pub mod package;
mod result_form;
mod signatures;

pub use conversion::{
    add_imported_facts, add_served_facts, carries_results, is_minted, read_closed, reply_model,
    served_entry, show_closed, shown_entry, tag_through, ClosedMessage, ClosedRow, Row, RowMedium,
};
pub use convert::{
    convert, restore, restore_source, BlockPlace, CarriedPlace, Converted, MessagePlace, NewCallId,
    Options, PartPlace, Places, Results, Ride, Unstored,
};
pub use cortexkit_role_llm_runner::harness_move::Signature;
pub use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
pub use leave_out::{LeftOut, LeftOutKind};
pub use media::{Fetch, Medium, MediumBytes};
pub use normalize::normalize;
pub use result_form::result_form;
pub use signatures::{provider_signature, PartSignature, SignatureForm, Signatures};

/// One message in neutral form, with everything a reader can ask for later.
#[derive(Clone, Debug, PartialEq)]
pub struct NeutralMessage {
    /// The message as `session.entries` serves it in full: its number in the chat, id, role,
    /// times and parts in order. A tool part holds its result.
    ///
    /// In a row a part's id is its position among the message's blocks. The producer gives the
    /// harness's own ids. Converting replaces them, also where `facts`, `media`, `signatures` and
    /// `left_out` name a part.
    ///
    /// The parts that `left_out` names are here too, with the digest that includes them, although
    /// `session.entries` doesn't serve them: [`served_entry`] takes them out.
    pub entry: Entry,
    /// The ids of the parts of `entry` that were never in the message: thinking that its harness
    /// showed beside a reply but kept outside it, so no model gets it. Each is a reasoning part
    /// without a signature. Empty for nearly all messages.
    ///
    /// Only a sealed row can hold this ([`Results::Inline`]). In a chat that goes on, the row that a
    /// model is sent and the one that is closed later are the same, so nothing has to tell them
    /// apart, and [`convert`] stores such a part like any other.
    pub left_out: BTreeSet<String>,
    /// The highest `§N§` number given before this message. A message can have no numbered part,
    /// and a chat can skip numbers, so this can't be derived from the parts.
    ///
    /// `None` when the source gave no numbers. Then no part has one either, and the parts are
    /// counted on from the messages before.
    pub tag_base: Option<u64>,
    /// What `session.read` serves beside the message when every display fact is asked for:
    /// the sender, notice marks, send ids, run, call keys, tool times and so on. The message
    /// itself, its number, id, role and digests are left out, because `entry` holds them.
    ///
    /// Where a read names a part by a number, a string there is the id of one of `entry`'s parts.
    /// Converting makes positions in the row of both.
    pub facts: Map<String, Value>,
    /// The results of earlier calls that this message carries, in stored order. Pi, Claude Code
    /// and Antigravity store a result apart from its call. `entry` shows the result on the
    /// calling message's tool part, so this names only its place.
    pub results: Vec<ResultPlace>,
    /// Whether this message stores the results of its own calls, each right after its call, as
    /// OpenCode does. `false` when later messages carry them. A call that never got a result
    /// has none in either form.
    pub results_inline: bool,
    /// What the results of its calls hold that a tool part has no place for, at most one for each
    /// call. Empty for most messages.
    pub result_forms: Vec<ResultForm>,
    /// The bytes of every file part and tool-result attachment, each once.
    pub media: Vec<Medium>,
    /// What the provider signed or encrypted, at most one for each part. The parts themselves
    /// hold only what a person can read.
    pub signatures: Vec<PartSignature>,
    /// Whether `session.read` lists the message. A restart can leave a message behind that has a
    /// number but was never shown to the person. Such a message has no `facts`.
    pub listed: bool,
}

/// What a call's result holds beside the text and files of its tool part.
#[derive(Clone, Debug, PartialEq)]
pub struct ResultForm {
    /// The tool part.
    pub part: String,
    /// How much of the output its runner left out. The output's text ends with a note about it.
    pub cut: Option<ResultCut>,
    /// The texts and files in the order in which the model gets them. Empty when that is one text
    /// followed by the files, as the tool part has them. Otherwise the part's `output` is all the
    /// texts, joined by line breaks, and its attachments are the files in the same order.
    pub order: Vec<ResultItem>,
}

/// One item of an ordered result.
#[derive(Clone, Debug, PartialEq)]
pub enum ResultItem {
    Text(Text),
    /// The id of an attachment of the tool part.
    File(String),
}

/// Where a message carries the result of an earlier call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultPlace {
    /// The message that made the call, and the call's id there. Model Runner stores results apart
    /// and keeps an id that a model used twice in one message. Then the results in their order
    /// belong to the answered calls with that id in theirs.
    pub call: u64,
    pub call_id: String,
    /// The result's position among all blocks of the message that carries it, counting the
    /// message's own parts and the other results.
    pub index: usize,
}

/// Why a message wasn't converted.
#[derive(Debug, thiserror::Error)]
pub enum ConvertError {
    /// The message can't be converted without losing something. [`convert`] and [`normalize`] name
    /// it by its number at the source, the functions that take rows by its row's.
    #[error("message {ordinal} can't be converted: {reason}")]
    Unsupported { ordinal: u64, reason: String },
    /// The bytes of a picture or file of the message couldn't be fetched. Trying again can help.
    #[error("a file of message {ordinal} can't be read: {error}")]
    Media { ordinal: u64, error: io::Error },
}
