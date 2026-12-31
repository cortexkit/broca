use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
};

use broca_core::{agent_session_ref, session_addr, session_refs::legacy_session_ref};
use broca_protocol::BindIdentity;
use broca_session_store::backend::SessionAddr;
use rusqlite::Transaction;

use super::{IndexError, ReadOnlyIndex};
use crate::{session_address::read_scope_reservation, SqliteStore, StoreError};

#[cfg(test)]
mod tests;

/// How the index reserves a requested bind. None of these answers authorizes replacement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BindClassification {
    /// No relevant primary row or scope reservation exists in the index.
    Unreserved,
    /// One canonical primary row names this exact bind and no joined alias contradicts it.
    Exact,
    /// A relevant row contradicts the bind, or a reservation has no exact row.
    Conflict,
}

/// Classification failed before yielding any answers. The variants carry no identifiers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClassifyError {
    DuplicateRequest,
    Index(IndexError),
}

impl fmt::Display for ClassifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateRequest => {
                f.write_str("duplicate requested address or current reference")
            }
            Self::Index(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ClassifyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::DuplicateRequest => None,
            Self::Index(error) => Some(error),
        }
    }
}

impl From<IndexError> for ClassifyError {
    fn from(error: IndexError) -> Self {
        Self::Index(error)
    }
}

impl ReadOnlyIndex {
    /// Classify distinct requested addresses and current references against one read snapshot.
    /// This does not inspect stored heads or grant permission to replace a chat.
    pub fn classify_binds(
        &self,
        binds: &[BindIdentity],
    ) -> Result<BTreeMap<SessionAddr, BindClassification>, ClassifyError> {
        let requested: Vec<_> = binds.iter().map(RequestedBind::new).collect();
        let results = {
            let mut batch = Batch::new(&requested)?;
            batch.read(&self.0)?;
            batch.results
        };
        Ok(requested
            .into_iter()
            .map(|request| request.address)
            .zip(results)
            .collect())
    }
}

struct RequestedBind<'a> {
    bind: &'a BindIdentity,
    address: SessionAddr,
    legacy: String,
    current: String,
}

impl<'a> RequestedBind<'a> {
    fn new(bind: &'a BindIdentity) -> Self {
        Self {
            bind,
            address: SessionAddr(session_addr(bind)),
            legacy: legacy_session_ref(
                &bind.harness,
                &bind.project_root.to_string_lossy(),
                &bind.session,
            ),
            current: agent_session_ref(bind),
        }
    }
}

struct Batch<'a> {
    requested: &'a [RequestedBind<'a>],
    by_address: HashMap<&'a str, usize>,
    by_name: HashMap<(&'a str, &'a str), usize>,
    by_ref: HashMap<&'a str, Vec<usize>>,
    results: Vec<BindClassification>,
}

impl<'a> Batch<'a> {
    fn new(requested: &'a [RequestedBind<'a>]) -> Result<Self, ClassifyError> {
        let mut batch = Self {
            requested,
            by_address: HashMap::new(),
            by_name: HashMap::new(),
            by_ref: HashMap::new(),
            results: vec![BindClassification::Unreserved; requested.len()],
        };
        let mut current_refs = HashSet::new();
        for (i, request) in requested.iter().enumerate() {
            if batch.by_address.insert(&request.address.0, i).is_some()
                || !current_refs.insert(&request.current)
            {
                return Err(ClassifyError::DuplicateRequest);
            }
            // The same harness and session always produce the same current reference.
            batch
                .by_name
                .insert((&request.bind.harness, &request.bind.session), i);
            for reference in [&request.legacy, &request.current] {
                batch.by_ref.entry(reference).or_default().push(i);
            }
        }
        Ok(batch)
    }

    fn read(&mut self, store: &SqliteStore) -> Result<(), IndexError> {
        let mut conn = crate::lock_connection(&store.conn)?;
        let tx = conn.transaction().map_err(StoreError::from)?;
        self.read_inventory(&tx)?;
        self.read_aliases(&tx)?;
        if self.requested.is_empty() {
            // An empty batch must not mistake a missing schema for an empty index.
            tx.prepare("SELECT 1 FROM session_scope_reservation")
                .map_err(StoreError::from)?;
        }
        for (request, result) in self.requested.iter().zip(&mut self.results) {
            let reservation = read_scope_reservation(&tx, &request.address.0)
                .map_err(|_| IndexError::UnreadableIndex)?;
            if reservation.is_some() && *result != BindClassification::Exact {
                *result = BindClassification::Conflict;
            }
        }
        tx.commit().map_err(StoreError::from)?;
        Ok(())
    }

    fn read_inventory(&mut self, tx: &Transaction<'_>) -> Result<(), StoreError> {
        let mut query = tx.prepare(
            "SELECT session_ref, address, project_root, harness, session FROM agent_data_session_ref",
        )?;
        let mut rows = query.query([])?;
        while let Some(row) = rows.next()? {
            let primary = row.get::<_, String>(0)?;
            let address = row.get::<_, String>(1)?;
            let root = row.get::<_, String>(2)?;
            let harness = row.get::<_, String>(3)?;
            let session = row.get::<_, String>(4)?;
            let at_address = self.by_address.get(address.as_str()).copied();
            if let Some(i) = at_address {
                let request = &self.requested[i];
                // Path equality ignores spelling differences that change the address.
                self.results[i] = if self.results[i] == BindClassification::Unreserved
                    && primary == request.legacy
                    && request.bind.project_root.to_str() == Some(root.as_str())
                    && harness == request.bind.harness
                    && session == request.bind.session
                {
                    BindClassification::Exact
                } else {
                    BindClassification::Conflict
                };
            }
            // Matches at another address can only conflict, even if several predicates find
            // the same row. The address lookup above considers each primary row once.
            let same_name = self.by_name.get(&(harness.as_str(), session.as_str()));
            for &i in self
                .by_ref
                .get(primary.as_str())
                .into_iter()
                .flatten()
                .chain(same_name)
            {
                if Some(i) != at_address {
                    self.results[i] = BindClassification::Conflict;
                }
            }
        }
        Ok(())
    }

    fn read_aliases(&mut self, tx: &Transaction<'_>) -> Result<(), StoreError> {
        // Use the inventory's address index to ignore orphan aliases without multiplying rows.
        let mut query = tx.prepare(
            "SELECT alias.session_ref, alias.address FROM agent_data_session_ref_v2 alias
             WHERE EXISTS(SELECT 1 FROM agent_data_session_ref entry WHERE entry.address=alias.address)",
        )?;
        let mut rows = query.query([])?;
        while let Some(row) = rows.next()? {
            let alias = row.get::<_, String>(0)?;
            let address = row.get::<_, String>(1)?;
            let at_address = self.by_address.get(address.as_str()).copied();
            if let Some(i) = at_address {
                if alias != self.requested[i].current {
                    self.results[i] = BindClassification::Conflict;
                }
            }
            for &i in self.by_ref.get(alias.as_str()).into_iter().flatten() {
                if Some(i) != at_address {
                    self.results[i] = BindClassification::Conflict;
                }
            }
        }
        Ok(())
    }
}
