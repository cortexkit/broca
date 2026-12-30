//! What a reader needs to show a part's message, beside the message.
//!
//! A model is shown a number in front of each part of a message (`§N§`), and often starts its own
//! reply with one. The stored message keeps what the model wrote. Every reader shows a reply
//! without these numbers when its run says so, and the stored facts of the message say it, not the
//! message. So a message read from a part comes with its [`PartTags`], and whoever shows it
//! through `broca_protocol` (`tags::exposed_message`, `caller_message::served`) shows the same
//! text, without knowing the rule.
//!
//! Tags are never stored and take no part in comparing two messages, so an entry still equals the
//! one that its own session serves.

use std::sync::Arc;

use broca_protocol::content::Role;
use broca_protocol::tags::{number_message_with_rule, ComputedRules, ComputedTags, PartTags};

use super::reader::Reader;
use crate::backend::SessionBackend;
use crate::session::{SessionError, StoredEntry};

impl<B: SessionBackend> Reader<'_, '_, B> {
    /// Attaches to each message the numbers that its run showed its parts with, and whether its
    /// text is shown without the numbers that the model wrote.
    ///
    /// The numbers are the ones that runs compute now. A message of a run from before that, whose
    /// numbers its own records hold, gets computed ones as well: its facts don't tell the two
    /// apart. Whether a reply is cleaned is exact for every message.
    pub(super) fn attach_tags(&self, entries: &mut [StoredEntry]) -> Result<(), SessionError> {
        for entry in entries {
            let Some(facts) = entry.state.facts.as_ref() else {
                continue;
            };
            let reply = entry.message.role == Role::Assistant;
            let clean = reply && facts.cleans_reply(self.imported());
            let reply_cleaning = facts.reply_cleaning.unwrap_or_default();
            let base = facts.run_id.as_ref().and(facts.runner_tag_base);
            let rules = ComputedRules {
                render: facts.render_tags,
                clean,
            };
            match base {
                Some(mut high) => {
                    let message = Arc::make_mut(&mut entry.message);
                    number_message_with_rule(message, rules, reply_cleaning, &mut high).map_err(
                        |_| {
                            SessionError::Fold(format!(
                                "message {}'s part numbers overflow",
                                entry.ordinal
                            ))
                        },
                    )?;
                }
                None if clean => {
                    let message = Arc::make_mut(&mut entry.message);
                    let parts = vec![None; message.content.len()];
                    message.set_tags(Some(Arc::new(PartTags {
                        parts,
                        computed: Some(ComputedTags {
                            render: true,
                            clean: true,
                            reply_cleaning,
                            base: 0,
                        }),
                    })));
                }
                None => {}
            }
        }
        Ok(())
    }
}
