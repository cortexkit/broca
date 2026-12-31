//! Durable obligations to withdraw spending cards after their run or session ends.

use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use broca_diagnostics::JobKind;
use broca_protocol::{canonical_module, RunId};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{SessionAddr, Version};
use broca_session_store::codec::Id128;
use broca_store::older_copy::CopyNumber;
use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use super::LateResultsStore;

/// Use the actual storage class and hashed address, and copy both IDs from the stored head.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct SessionIdentity {
    pub storage_class: StorageClass,
    pub address: SessionAddr,
    pub session_id: Id128,
    pub incarnation: Id128,
}

/// The exact durable end the owner intends to write.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum End {
    Run { terminal_sequence: u64 },
    Delete { head_version: Version },
}

/// The service whose card is being withdrawn.
#[derive(Clone, PartialEq, Eq, Hash)]
pub enum Target {
    /// The caller supplies the original owner's canonical module. The pause does not name it.
    BudgetOwner { module: String },
    /// Routing admissions and continuations have no owner module in the identity.
    Routing,
}

/// The complete identity of one obligation. Equality compares every field exactly, including
/// the end evidence and the unmodified request ID. Equal identities repeat the same obligation;
/// even the same request ID with different end evidence names a separate obligation.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Withdrawal {
    session: SessionIdentity,
    run: RunId,
    end: End,
    target: Target,
    request_id: String,
}

impl fmt::Debug for Withdrawal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Withdrawal").finish_non_exhaustive()
    }
}

/// Refused identity input. No supplied identifier is retained in the error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidIdentity {
    Address,
    Run,
    Owner,
    Request,
}

impl Withdrawal {
    /// Pass `SpendLimitPause.request_id` unchanged: it names the budget request, run admission,
    /// or refused continuation admission. Pass the end expected of the write, not a guess about
    /// whether it committed. This checks the spelling of the hashed address, nonempty run and
    /// request IDs, and a nonempty canonical budget module. Neither owner nor request is rewritten.
    pub fn new(
        session: SessionIdentity,
        run: RunId,
        end: End,
        target: Target,
        request_id: String,
    ) -> Result<Self, InvalidIdentity> {
        let address = session.address.0.as_bytes();
        if address.len() != 16
            || !address
                .iter()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
        {
            return Err(InvalidIdentity::Address);
        }
        if run.0.is_empty() {
            return Err(InvalidIdentity::Run);
        }
        if let Target::BudgetOwner { module } = &target {
            if module.is_empty() || canonical_module(module) != module {
                return Err(InvalidIdentity::Owner);
            }
        }
        if request_id.is_empty() {
            return Err(InvalidIdentity::Request);
        }
        Ok(Self {
            session,
            run,
            end,
            target,
            request_id,
        })
    }

    pub fn session(&self) -> &SessionIdentity {
        &self.session
    }

    pub fn run(&self) -> &RunId {
        &self.run
    }

    pub fn end(&self) -> End {
        self.end
    }

    pub fn target(&self) -> &Target {
        &self.target
    }

    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    // A format byte, length-prefixed UTF-8 strings, raw 16-byte IDs and tagged alternatives.
    // The string lengths and end evidence are fixed-width big-endian integers.
    fn key(&self) -> Vec<u8> {
        fn string(key: &mut Vec<u8>, value: &str) {
            key.extend_from_slice(&(value.len() as u64).to_be_bytes());
            key.extend_from_slice(value.as_bytes());
        }

        let mut key = vec![1];
        string(&mut key, self.session.storage_class.name());
        string(&mut key, &self.session.address.0);
        key.extend_from_slice(&self.session.session_id.0);
        key.extend_from_slice(&self.session.incarnation.0);
        string(&mut key, &self.run.0);
        let (tag, number) = match self.end {
            End::Run { terminal_sequence } => (0, terminal_sequence),
            End::Delete { head_version } => (1, head_version),
        };
        key.push(tag);
        key.extend_from_slice(&number.to_be_bytes());
        match &self.target {
            Target::BudgetOwner { module } => {
                key.push(0);
                string(&mut key, module);
            }
            Target::Routing => key.push(1),
        }
        string(&mut key, &self.request_id);
        key
    }

    fn from_key(key: &[u8]) -> Option<Self> {
        fn fixed<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
            let (bytes, tail) = input.split_at_checked(N)?;
            *input = tail;
            bytes.try_into().ok()
        }

        fn string(input: &mut &[u8]) -> Option<String> {
            let len = usize::try_from(u64::from_be_bytes(fixed(input)?)).ok()?;
            let (bytes, tail) = input.split_at_checked(len)?;
            *input = tail;
            Some(std::str::from_utf8(bytes).ok()?.to_owned())
        }

        let mut input = key;
        if fixed(&mut input)? != [1] {
            return None;
        }
        let name = string(&mut input)?;
        let storage_class = StorageClass::ALL.into_iter().find(|c| c.name() == name)?;
        let session = SessionIdentity {
            storage_class,
            address: SessionAddr(string(&mut input)?),
            session_id: Id128(fixed(&mut input)?),
            incarnation: Id128(fixed(&mut input)?),
        };
        let run = RunId(string(&mut input)?);
        let [end_tag] = fixed(&mut input)?;
        let number = u64::from_be_bytes(fixed(&mut input)?);
        let end = match end_tag {
            0 => End::Run {
                terminal_sequence: number,
            },
            1 => End::Delete {
                head_version: number,
            },
            _ => return None,
        };
        let target = match fixed(&mut input)? {
            [0] => Target::BudgetOwner {
                module: string(&mut input)?,
            },
            [1] => Target::Routing,
            _ => return None,
        };
        let withdrawal = Self::new(session, run, end, target, string(&mut input)?).ok()?;
        (withdrawal.key() == key).then_some(withdrawal)
    }
}

/// A withdrawal backed by a durable Ready row when issued. Only the store can issue one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfirmedWithdrawal(Withdrawal);

impl ConfirmedWithdrawal {
    pub fn withdrawal(&self) -> &Withdrawal {
        &self.0
    }
}

/// Authority to forget one uncommitted attempt, until superseded or ended.
#[derive(Clone, PartialEq, Eq)]
pub struct Claim {
    withdrawal: Withdrawal,
    serial: u64,
}

impl fmt::Debug for Claim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Claim").finish_non_exhaustive()
    }
}

impl Claim {
    pub fn withdrawal(&self) -> &Withdrawal {
        &self.withdrawal
    }
}

/// Failure to operate on an obligation or to acquire startup ownership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Unavailable,
    InvalidRow,
    Missing,
    AlreadyCaptured,
    DriverStarted,
}

impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Self::Unavailable
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "the spending withdrawal store is unavailable",
            Self::InvalidRow => "the spending withdrawal row is invalid",
            Self::Missing => "the spending withdrawal row is missing",
            Self::AlreadyCaptured => "startup spending withdrawals were already captured",
            Self::DriverStarted => "the spending withdrawal driver has already started",
        })
    }
}

impl std::error::Error for Error {}

#[derive(Debug, PartialEq, Eq)]
pub enum PrepareOutcome {
    Prepared(Claim),
    AlreadyReady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForgetOutcome {
    Forgotten,
    Absent,
    Superseded,
    AlreadyReady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcknowledgeOutcome {
    Acknowledged,
    RefusedPrepared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Prepared,
    Ready,
}

impl State {
    fn read(value: ValueRef<'_>) -> Result<Self, Error> {
        match value {
            ValueRef::Text(b"prepared") => Ok(Self::Prepared),
            ValueRef::Text(b"ready") => Ok(Self::Ready),
            _ => Err(Error::InvalidRow),
        }
    }
}

/// A row in the requested state, or an invalid row regardless of its state.
#[derive(Debug, PartialEq, Eq)]
pub enum ListedWithdrawal {
    Prepared(Withdrawal),
    Ready(ConfirmedWithdrawal),
    Invalid,
}

/// Opaque position after the last raw key inspected.
#[derive(Clone)]
pub struct Cursor(Vec<u8>);

pub struct Page {
    pub rows: Vec<ListedWithdrawal>,
    /// A full page always has a continuation, even if the next page will be empty.
    pub next: Option<Cursor>,
}

pub struct PreparedSnapshot {
    pub claims: Vec<Claim>,
    pub invalid_rows: usize,
}

/// Accessed only while holding the same connection lock that protects row transactions.
#[derive(Default)]
pub(super) struct Bookkeeping {
    claims: HashMap<Withdrawal, u64>,
    captured: bool,
    driver_started: bool,
    renewed: bool,
}

impl Bookkeeping {
    fn is_current(&self, claim: &Claim) -> bool {
        self.claims.get(claim.withdrawal()) == Some(&claim.serial)
    }

    fn issue(&mut self, withdrawal: Withdrawal, serial: u64) -> Claim {
        self.claims.insert(withdrawal.clone(), serial);
        Claim { withdrawal, serial }
    }
}

// Even after dropping and reopening a store, an outstanding old claim must not match a new one.
fn next_serial() -> Result<u64, Error> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .map_err(|_| Error::Unavailable)
}

const CREATE_TABLE: &str = "CREATE TABLE IF NOT EXISTS spending_withdrawals (
    key BLOB PRIMARY KEY NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('prepared', 'ready'))
) STRICT, WITHOUT ROWID;";

impl LateResultsStore {
    async fn spending_job<T: Send + 'static>(
        self: &Arc<Self>,
        job: JobKind,
        work: impl FnOnce(&Self, &mut Connection, &mut Bookkeeping) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let store = Arc::clone(self);
        broca_diagnostics::spawn_blocking(job, move || {
            let mut connection = store.connection.lock().map_err(|_| Error::Unavailable)?;
            let mut memory = store.spending.lock().map_err(|_| Error::Unavailable)?;
            work(&store, &mut connection, &mut memory)
        })
        .await
        .map_err(|_| Error::Unavailable)?
    }

    /// Durably prepare an obligation or report that it was already Ready.
    ///
    /// The caller must ensure one live owner per identity from prepare until confirm or forget.
    /// Another owner may take over only when the earlier write is known to have finished or can no
    /// longer commit. An owner may forget only when it knows the end did not commit. A claim keeps
    /// old recovery results from forgetting later preparations; it does not arbitrate live writers.
    /// Dropping the future does not cancel a write that has started.
    pub async fn prepare(
        self: &Arc<Self>,
        withdrawal: Withdrawal,
    ) -> Result<PrepareOutcome, Error> {
        self.spending_job(JobKind::StoreWrite, move |store, connection, memory| {
            // A copy may predate the first spending withdrawal even if it already has a tool
            // registration. Do not share the flag that guards the first registration's renewal.
            if !memory.renewed {
                CopyNumber::of(store.path())
                    .renew(connection)
                    .map_err(|_| Error::Unavailable)?;
                memory.renewed = true;
            }
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(CREATE_TABLE)?;
            let key = withdrawal.key();
            match read_state(&tx, &key)? {
                Some(State::Ready) => {
                    tx.commit()?;
                    Ok(PrepareOutcome::AlreadyReady)
                }
                state => {
                    if state.is_none() {
                        change_one(tx.execute(
                            "INSERT INTO spending_withdrawals (key, state) VALUES (?1, 'prepared')",
                            [key],
                        )?)?;
                    }
                    let serial = next_serial()?;
                    tx.commit()?;
                    Ok(PrepareOutcome::Prepared(memory.issue(withdrawal, serial)))
                }
            }
        })
        .await
    }

    /// Record positive evidence of the exact end, or accept an already Ready row. A claim is
    /// unnecessary: the evidence still applies if a preparation of the same identity repeated.
    pub async fn confirm(
        self: &Arc<Self>,
        withdrawal: Withdrawal,
    ) -> Result<ConfirmedWithdrawal, Error> {
        self.spending_job(JobKind::StoreWrite, move |_, connection, memory| {
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let key = withdrawal.key();
            match existing_state(&tx, &key)? {
                Some(State::Prepared) => change_one(tx.execute(
                    "UPDATE spending_withdrawals SET state='ready' WHERE key=?1",
                    [key],
                )?)?,
                Some(State::Ready) => (),
                None => return Err(Error::Missing),
            }
            tx.commit()?;
            memory.claims.remove(&withdrawal);
            Ok(ConfirmedWithdrawal(withdrawal))
        })
        .await
    }

    /// Forget a Prepared row only if the caller knows the end did not commit and still owns the
    /// current preparation. The claim check and deletion use the same connection lock.
    pub async fn forget_uncommitted(
        self: &Arc<Self>,
        claim: Claim,
    ) -> Result<ForgetOutcome, Error> {
        self.spending_job(JobKind::StoreWrite, move |_, connection, memory| {
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let key = claim.withdrawal.key();
            let outcome = match existing_state(&tx, &key)? {
                None => ForgetOutcome::Absent,
                Some(State::Ready) => ForgetOutcome::AlreadyReady,
                Some(State::Prepared) if !memory.is_current(&claim) => ForgetOutcome::Superseded,
                Some(State::Prepared) => {
                    change_one(
                        tx.execute("DELETE FROM spending_withdrawals WHERE key=?1", [key])?,
                    )?;
                    ForgetOutcome::Forgotten
                }
            };
            tx.commit()?;
            if outcome == ForgetOutcome::Forgotten {
                memory.claims.remove(claim.withdrawal());
            }
            Ok(outcome)
        })
        .await
    }

    /// Record delivery by deleting only a Ready row. An absent row is already acknowledged.
    pub async fn acknowledge(
        self: &Arc<Self>,
        confirmed: ConfirmedWithdrawal,
    ) -> Result<AcknowledgeOutcome, Error> {
        self.spending_job(JobKind::StoreWrite, move |_, connection, memory| {
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let key = confirmed.withdrawal().key();
            let outcome = match existing_state(&tx, &key)? {
                None => AcknowledgeOutcome::Acknowledged,
                Some(State::Prepared) => AcknowledgeOutcome::RefusedPrepared,
                Some(State::Ready) => {
                    change_one(
                        tx.execute("DELETE FROM spending_withdrawals WHERE key=?1", [key])?,
                    )?;
                    AcknowledgeOutcome::Acknowledged
                }
            };
            tx.commit()?;
            if outcome == AcknowledgeOutcome::Acknowledged {
                memory.claims.remove(confirmed.withdrawal());
            }
            Ok(outcome)
        })
        .await
    }

    /// Inspect at most `limit` raw keys in order, not `limit` matches. Invalid rows are reported
    /// for either requested state. Resume with `next` even if `rows` is empty.
    pub async fn list(
        self: &Arc<Self>,
        state: State,
        after: Option<Cursor>,
        limit: NonZeroU32,
    ) -> Result<Page, Error> {
        self.spending_job(JobKind::StoreRead, move |_, connection, _| {
            read_page(connection, state, after, i64::from(limit.get()))
        })
        .await
    }

    /// Capture startup Prepared rows before any live owner can prepare. A failed read publishes
    /// no claims and permits another attempt, but success or driver start closes this barrier.
    pub async fn capture_prepared(self: &Arc<Self>) -> Result<PreparedSnapshot, Error> {
        self.spending_job(JobKind::StoreRead, |_, connection, memory| {
            if memory.driver_started {
                return Err(Error::DriverStarted);
            }
            if memory.captured {
                return Err(Error::AlreadyCaptured);
            }
            let page = read_page(connection, State::Prepared, None, -1)?;
            let mut pending = Vec::new();
            let mut invalid_rows = 0;
            for row in page.rows {
                match row {
                    ListedWithdrawal::Prepared(withdrawal) => {
                        pending.push((withdrawal, next_serial()?));
                    }
                    ListedWithdrawal::Invalid => invalid_rows += 1,
                    ListedWithdrawal::Ready(_) => unreachable!("page requested Prepared only"),
                }
            }
            memory.captured = true;
            let claims = pending
                .into_iter()
                .map(|(withdrawal, serial)| memory.issue(withdrawal, serial))
                .collect();
            Ok(PreparedSnapshot {
                claims,
                invalid_rows,
            })
        })
        .await
    }

    /// Report whether the given claim still owns its preparation in this store.
    pub async fn claim_is_current(self: &Arc<Self>, claim: Claim) -> Result<bool, Error> {
        self.spending_job(JobKind::StoreRead, move |_, _, memory| {
            Ok(memory.is_current(&claim))
        })
        .await
    }

    /// Reserve driver ownership once per store, whether or not a startup capture ran.
    pub async fn start_driver(self: &Arc<Self>) -> Result<(), Error> {
        self.spending_job(JobKind::StoreRead, |_, _, memory| {
            if memory.driver_started {
                return Err(Error::DriverStarted);
            }
            memory.driver_started = true;
            Ok(())
        })
        .await
    }
}

fn table_exists(connection: &Connection) -> Result<bool, Error> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='spending_withdrawals')",
        [],
        |row| row.get(0),
    )?)
}

fn existing_state(connection: &Connection, key: &[u8]) -> Result<Option<State>, Error> {
    if table_exists(connection)? {
        read_state(connection, key)
    } else {
        Ok(None)
    }
}

fn read_state(connection: &Connection, key: &[u8]) -> Result<Option<State>, Error> {
    connection
        .query_row(
            "SELECT state FROM spending_withdrawals WHERE key=?1",
            [key],
            |row| Ok(State::read(row.get_ref(0)?)),
        )
        .optional()?
        .transpose()
}

fn change_one(changed: usize) -> Result<(), Error> {
    if changed == 1 {
        Ok(())
    } else {
        Err(Error::Unavailable)
    }
}

fn read_page(
    connection: &Connection,
    state: State,
    after: Option<Cursor>,
    limit: i64,
) -> Result<Page, Error> {
    let mut page = Page {
        rows: Vec::new(),
        next: None,
    };
    if !table_exists(connection)? {
        return Ok(page);
    }
    let mut stmt = connection.prepare(if after.is_some() {
        "SELECT key, state FROM spending_withdrawals WHERE key > ?2 ORDER BY key LIMIT ?1"
    } else {
        "SELECT key, state FROM spending_withdrawals ORDER BY key LIMIT ?1"
    })?;
    let mut rows = match after {
        Some(cursor) => stmt.query(params![limit, cursor.0])?,
        None => stmt.query([limit])?,
    };
    let mut inspected = 0;
    while let Some(row) = rows.next()? {
        let key: Vec<u8> = row.get(0)?;
        let stored_state = State::read(row.get_ref(1)?);
        if let (Ok(stored_state), Some(withdrawal)) = (stored_state, Withdrawal::from_key(&key)) {
            if stored_state == state {
                page.rows.push(match state {
                    State::Prepared => ListedWithdrawal::Prepared(withdrawal),
                    State::Ready => ListedWithdrawal::Ready(ConfirmedWithdrawal(withdrawal)),
                });
            }
        } else {
            page.rows.push(ListedWithdrawal::Invalid);
        }
        inspected += 1;
        if inspected == limit {
            page.next = Some(Cursor(key));
        }
    }
    Ok(page)
}

#[cfg(test)]
pub(crate) fn read_rows_for_test(path: &std::path::Path, state: State) -> Vec<ListedWithdrawal> {
    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .expect("open an independent outbox reader");
    connection
        .busy_timeout(std::time::Duration::from_secs(1))
        .expect("wait for the outbox writer's lock");
    read_page(&connection, state, None, 16)
        .expect("read spending withdrawals")
        .rows
}

#[cfg(test)]
mod tests;
