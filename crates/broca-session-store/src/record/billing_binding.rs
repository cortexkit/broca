use std::fmt;

use serde::Serialize;

use crate::codec::{put_req, DecodeError, DecodeErrorKind, Message as _};

crate::message! {
    private fields;
    @closed
    /// A session's recorded billing identity and permanent lock, not permission to spend.
    #[derive(Clone, PartialEq, Eq, Serialize)]
    pub struct BillingBinding {
        #[serde(skip_serializing)]
        1 req billed_to_parent: bool,
        #[serde(skip_serializing)]
        2 opt agent_id: String,
        #[serde(skip_serializing)]
        3 opt project_id: String,
        #[serde(skip_serializing)]
        4 req changed: bool,
    } => BillingBinding::validate
}

impl BillingBinding {
    /// Create a first binding using the observed number of run starts. The store
    /// checks that the binding is still eligible when appended.
    pub fn initial(
        billed_to_parent: bool,
        agent_id: Option<String>,
        project_id: Option<String>,
        episodes: u64,
    ) -> Result<Self, &'static str> {
        Self {
            billed_to_parent,
            agent_id,
            project_id,
            changed: false,
        }
        .checked(None, episodes)
    }

    /// Lock an existing binding without replacing the payer on record.
    pub fn locked_copy(&self) -> Result<Self, &'static str> {
        Self {
            changed: true,
            ..self.clone()
        }
        .checked(Some(self), 0)
    }

    /// Lock a previously used session that has no recorded billing binding.
    pub fn legacy_lock(episodes: u64) -> Result<Self, &'static str> {
        Self {
            billed_to_parent: false,
            agent_id: None,
            project_id: None,
            changed: true,
        }
        .checked(None, episodes)
    }

    fn checked(self, current: Option<&Self>, episodes: u64) -> Result<Self, &'static str> {
        self.check_transition(current, episodes)?;
        if !crate::segment::ledger_body_fits(self.locked_body_len()) {
            return Err("the billing binding body is too large to lock");
        }
        Ok(self)
    }

    /// Keep a known payer for old receipts. If even that record was lost, use
    /// the same unnamed, permanently closed state as a locked legacy session.
    pub(crate) fn block_after_loss(binding: &mut Option<Box<Self>>) {
        let current = binding.get_or_insert_with(|| {
            Box::new(Self {
                billed_to_parent: false,
                agent_id: None,
                project_id: None,
                changed: true,
            })
        });
        current.changed = true;
    }

    /// When a staged import replaces the first log, its fresh ledger needs the
    /// original binding before the lock. Commit both in the same batch.
    pub(crate) fn replacement_records(&self) -> Vec<super::Record> {
        let mut initial = self.clone();
        initial.changed = false;
        let mut records = vec![super::Record::BillingBinding(initial)];
        if self.changed {
            records.push(super::Record::BillingBinding(self.clone()));
        }
        records
    }

    #[cfg(any(test, fuzzing))]
    pub(crate) fn new_unchecked(
        billed_to_parent: bool,
        agent_id: Option<String>,
        project_id: Option<String>,
        changed: bool,
    ) -> Self {
        Self {
            billed_to_parent,
            agent_id,
            project_id,
            changed,
        }
    }

    pub fn billed_to_parent(&self) -> bool {
        self.billed_to_parent
    }

    pub fn agent_id(&self) -> Option<&str> {
        self.agent_id.as_deref()
    }

    pub fn project_id(&self) -> Option<&str> {
        self.project_id.as_deref()
    }

    /// `true` means permanently locked regardless of the recorded identity. Check this first.
    pub fn changed(&self) -> bool {
        self.changed
    }

    fn validate(&self) -> Result<(), DecodeError> {
        for (at, id) in [
            ("BillingBinding.agent_id", self.agent_id()),
            ("BillingBinding.project_id", self.project_id()),
        ] {
            if id.is_some_and(|id| id.trim().is_empty()) {
                return Err(DecodeError::new(
                    at,
                    DecodeErrorKind::BadValue("blank identifier"),
                ));
            }
        }
        Ok(())
    }

    /// Reserve room for the lock bit even when the current encoding omits it.
    pub(crate) fn locked_body_len(&self) -> usize {
        let mut body = self.encode();
        if !self.changed {
            put_req(&mut body, 4, false, &true);
        }
        body.len()
    }

    pub(crate) fn check_transition(
        &self,
        current: Option<&Self>,
        episodes: u64,
    ) -> Result<(), &'static str> {
        self.validate()
            .map_err(|_| "invalid billing binding members")?;
        match current {
            Some(current) if current.changed => Err("the billing binding is permanently locked"),
            Some(current) => {
                if self.changed
                    && self.billed_to_parent == current.billed_to_parent
                    && self.agent_id == current.agent_id
                    && self.project_id == current.project_id
                {
                    Ok(())
                } else {
                    Err("an existing billing binding can only be locked without changing its identity")
                }
            }
            None if self.changed => {
                if episodes > 0
                    && !self.billed_to_parent
                    && self.agent_id.is_none()
                    && self.project_id.is_none()
                {
                    Ok(())
                } else {
                    Err("a first lock must be unnamed and unlinked on a previously used session")
                }
            }
            None if self.billed_to_parent && episodes > 0 => {
                Err("a previously used session cannot take a first linked billing binding")
            }
            None => Ok(()),
        }
    }
}

impl fmt::Debug for BillingBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BillingBinding")
            .field("billed_to_parent", &self.billed_to_parent)
            .field("changed", &self.changed)
            .finish_non_exhaustive()
    }
}
