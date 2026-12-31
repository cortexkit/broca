//! Sessions whose chat runs in another session now (`broca_records::move_fence::left`), and the
//! names that keep the parts such sessions hold.

use super::*;
use broca_records::move_fence::left::{self, Left};
use broca_records::part_names;
use broca_session_store::codec::hex;
use broca_session_store::head::{self, Residence};

/// Why a session frozen for a move to another harness isn't done yet, or `None` when it is. A
/// queued send that only waits for a run to ride on starts none, so it stays behind with the
/// session.
pub(crate) fn unfinished(
    operations: &broca_session_store::fold::operations::Operations,
) -> Option<&'static str> {
    if operations
        .run
        .as_ref()
        .is_some_and(|run| run.finished.is_none())
    {
        return Some(broca_wire::agent_data::busy::reason_codes::RUN_ACTIVE);
    }
    operations
        .queue
        .iter()
        .any(starts_a_run)
        .then_some("send_queued")
}

/// Whether the queued send `pending` starts a run of its own on an idle session. One that doesn't
/// only rides along with a run that something else starts.
pub(crate) use broca_session_loop::inert::starts_a_run;

/// The name this store has in a part's reference.
pub const PART_STORE: &str = "broca";

/// What reading the sessions' heads for the parts they need came to.
#[derive(Default)]
struct PartNamesRead {
    /// The sessions whose head can't be read, and why.
    unread: Vec<(SessionAddr, String)>,
    /// How many sessions' heads wait for a deployment key to load.
    waiting: usize,
}

/// Why a session can't be copied to another computer or into an archive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotCarried {
    /// Older messages of the chat are in parts that the copy would leave behind.
    Parts,
    /// The chat went on in another session. This one travels as a part, under that name.
    Left,
    /// Whether one of these is so couldn't be told.
    Unknown(String),
}

/// The ref that names `part` in a cut, or `None` for a part in a store that this build knows no
/// kind for.
pub fn ref_of_part(
    part: &broca_session_store::head::EarlierPart,
) -> Option<broca_wire::agent_data::refs::Ref> {
    use cortexkit_role_llm_runner::sealed::part_ref_kinds;
    let kind = match part.store.as_str() {
        PART_STORE => part_ref_kinds::BROCA,
        "thalamus-harness" => part_ref_kinds::THALAMUS,
        _ => return None,
    };
    let locator = &part.part.locator;
    Some(broca_wire::agent_data::refs::Ref::new(kind, locator))
}

/// What an open of a session would do with it, as [`StoreRuntime::check_move_for`] decides it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MoveAccess {
    Write,
    Read,
    /// Answer what became of a message sent to the session, or of a run in it. A session that
    /// was left still answers that, under its own name: whoever moved the chat asks about the
    /// messages sent just before.
    Fate,
}

impl StoreRuntime {
    /// The mark that the session at `addr` was left, or `None` when it wasn't.
    ///
    /// Only the head's own history can close it. When a head is unreadable, a possible mark
    /// must still keep the session closed.
    pub(crate) fn left_mark(&self, addr: &SessionAddr) -> Result<Option<Left>, OpenError> {
        #[cfg(all(test, feature = "test-clock"))]
        self.closed_payer_test
            .probe(super::closed_payer::Probe::LeftMark);
        self.check_left_mark(addr, false).map_err(|error| {
            tracing::warn!(session = %addr.0, %error, "read the mark that a session was left");
            OpenError::Open(
                "broca could not check whether this session's chat went on elsewhere.".into(),
            )
        })
    }

    /// Whether the session at `addr` was left, for a caller that gives up what the session waits
    /// for if it was. Unlike [`Self::left_mark`], this errs also when only the session's head
    /// can't be read: the mark may be about an earlier session at the address.
    pub(crate) fn was_left(&self, addr: &SessionAddr) -> Result<bool, String> {
        self.check_left_mark(addr, true).map(|mark| mark.is_some())
    }

    fn check_left_mark(
        &self,
        addr: &SessionAddr,
        require_head: bool,
    ) -> Result<Option<Left>, String> {
        let history = self.stored_head_bytes(addr).and_then(|bytes| {
            bytes
                .map(|bytes| head::stored_history(&bytes).map_err(|error| format!("{error:?}")))
                .transpose()
        });
        let read_error = |error: std::io::Error| error.to_string();
        match history {
            Ok(Some((incarnation, history))) => left::matching(
                &self.state_root,
                &addr.0,
                &hex(&incarnation.0),
                history.map(|id| hex(&id.0)).as_deref(),
            )
            .map_err(read_error),
            Ok(None) => {
                // Preserve the refusal for an unreadable legacy mark even without a head.
                left::read_left(&self.state_root, &addr.0).map_err(read_error)?;
                Ok(None)
            }
            Err(error) => {
                let legacy = left::read_left(&self.state_root, &addr.0).map_err(read_error)?;
                if legacy.is_some() && !require_head {
                    return Ok(legacy);
                }
                if legacy.is_some()
                    || left::left_addresses(&self.state_root)
                        .map_err(read_error)?
                        .contains(&addr.0)
                {
                    return Err(error);
                }
                // With no possible mark, leave the original head error to the open.
                Ok(None)
            }
        }
    }

    /// Whether the session `key` is a part of a chat here: it was left, and holds messages that
    /// the chat still names.
    pub fn is_part(&self, key: &BindIdentity) -> Result<bool, OpenError> {
        let mark = self.left_mark(&SessionAddr(broca_core::session_addr(key)))?;
        Ok(mark.is_some_and(|mark| mark.own_part) && self.holds(key)?)
    }

    /// The move that holds the part in the session at `addr`, if there is one. Until it ends,
    /// nothing deletes the part.
    pub(crate) fn part_held_by(&self, addr: &SessionAddr) -> std::io::Result<Option<String>> {
        let hold = broca_records::move_fence::hold::read_hold(&self.state_root, &addr.0)?;
        Ok(hold.map(|hold| hold.cut_id))
    }

    /// Whether broca keeps off the session at `addr` in what it does by itself: the session was
    /// left, or that can't be told.
    pub(crate) fn keeps_off(&self, addr: &SessionAddr) -> bool {
        !matches!(self.left_mark(addr), Ok(None))
    }

    /// Refuses a session that was left.
    pub fn refuse_left(&self, addr: &SessionAddr) -> Result<(), OpenError> {
        match self.left_mark(addr)? {
            Some(_) => Err(OpenError::SessionLeft),
            None => Ok(()),
        }
    }

    /// Refuses to write the session `key` while a move is putting it in place here, as a chat that
    /// goes on or as a part of one, whether or not anything of it is here yet. A move that stopped
    /// before the session's head was in place is finished later: a session that began here
    /// meanwhile would be replaced then, and one that was left would run before the mark says so.
    pub(crate) fn check_arrives(&self, key: &BindIdentity) -> Result<(), OpenError> {
        for reference in names_in_moves(key) {
            let cut = broca_records::move_fence::cut_fence(&self.state_root, &reference)
                .map_err(|error| arrival_unread(key, &error))?;
            if let Some(cut_id) = cut {
                return Err(OpenError::SessionMoving { cut_id });
            }
        }
        Ok(())
    }

    /// Refuses to write the session `key` while a move that brings it here waits for its
    /// activation, which would replace what was written or refuse to go on because of it.
    pub(crate) fn check_waits(&self, key: &BindIdentity) -> Result<(), OpenError> {
        let names = names_in_moves(key);
        let names = names.each_ref().map(String::as_str);
        let cuts = broca_records::move_fence::waiting_imports(&self.state_root, &names)
            .map_err(|error| arrival_unread(key, &error))?;
        match cuts.into_iter().next() {
            Some(cut_id) => Err(OpenError::SessionMoving { cut_id }),
            None => Ok(()),
        }
    }

    /// The incarnation of the session at `addr` in lowercase hex, or `None` when no root holds
    /// its head.
    pub(crate) fn stored_incarnation(&self, addr: &SessionAddr) -> Result<Option<String>, String> {
        let Some(stored) = self.stored_head_bytes(addr)? else {
            return Ok(None);
        };
        let incarnation = broca_session_store::head::stored_incarnation(&stored)
            .map_err(|error| format!("{error:?}"))?;
        Ok(Some(broca_session_store::codec::hex(&incarnation.0)))
    }

    pub(super) fn stored_head_bytes(&self, addr: &SessionAddr) -> Result<Option<Vec<u8>>, String> {
        let Some(class) =
            broca_records::session_storage::session_storage_class(&self.state_root, &addr.0)
                .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        Ok(self
            .backend(class)
            .read_stored_head(addr)
            .map_err(|error| format!("{error:?}"))?
            .map(|(stored, _)| stored))
    }

    /// The head of the session at `addr`, or `None` when no root holds one.
    pub(crate) fn stored_head_at(
        &self,
        addr: &SessionAddr,
    ) -> Result<Option<broca_session_store::head::Head>, String> {
        let Some(stored) = self.stored_head_bytes(addr)? else {
            return Ok(None);
        };
        broca_session_store::head::open(&stored, self.deployment())
            .map(|(head, _)| Some(head))
            .map_err(|error| format!("{error:?}"))
    }

    /// Records that the session at `naming` needs each of `parts` that this store holds, before
    /// that session exists or starts to need them. The names are durable when this returns.
    ///
    /// No part is deleted while the returned guard lives. A session that doesn't exist yet can't
    /// be told from one that is gone, so whoever creates it keeps the guard until its head is
    /// published; from then on the name protects the part by itself.
    pub async fn name_parts(
        &self,
        parts: &[broca_session_store::head::EarlierPart],
        naming: &SessionAddr,
    ) -> Result<PartsNamed, String> {
        self.name_parts_of([(parts, naming)]).await
    }

    /// [`Self::name_parts`] for several sessions at once: each with the parts it needs. One guard
    /// covers them all, because asking for a second one while holding the first can wait for ever.
    pub(crate) async fn name_parts_of<'a>(
        &self,
        sessions: impl IntoIterator<
            Item = (
                &'a [broca_session_store::head::EarlierPart],
                &'a SessionAddr,
            ),
        >,
    ) -> Result<PartsNamed, String> {
        let guard = Arc::clone(&self.part_names).read_owned().await;
        for (parts, naming) in sessions {
            self.name_all(parts, naming)?;
        }
        Ok(PartsNamed { _names: guard })
    }

    /// The cut that is bringing the part in the session of `triple` at `addr` here and isn't
    /// finished, if there is one. Until it is, the part's files, its mark and the names of whoever
    /// needs it may be there in part, so nothing is concluded from what is missing.
    pub(crate) fn part_arrives_with(
        &self,
        addr: &SessionAddr,
        triple: &broca_session_store::head::SessionTriple,
    ) -> std::io::Result<Option<String>> {
        let locator = broca_session_store::session::PartSession::locator(addr, triple);
        broca_records::move_fence::cut_fence(&self.state_root, &locator)
    }

    /// Reads which parts the sessions here need when the index is incomplete, including after
    /// an exchange. Until that is done no part is released.
    ///
    /// Only durable sessions are read. A name is written before the session that needs it, so
    /// names are missing only where a backup brought sessions back, and it brings back no
    /// others.
    ///
    /// A session whose head can't be read may need any part, so then the names stay incomplete.
    pub(crate) async fn complete_part_names(
        self: &Arc<Self>,
        stopping: &tokio_util::sync::CancellationToken,
    ) -> Result<(), String> {
        let complete = || part_names::complete(&self.state_root).map_err(|error| error.to_string());
        if complete()? {
            return Ok(());
        }
        let (runtime, reading) = (Arc::clone(self), stopping.clone());
        let read = tokio::task::spawn_blocking(move || runtime.name_stored_parts(&reading))
            .await
            .map_err(|error| error.to_string())??;
        for (addr, error) in &read.unread {
            tracing::warn!(target: "lifecycle", session = %addr.0, %error,
                "could not read which other sessions' messages a session needs; no part of a chat is released until it can be read");
        }
        if read.waiting > 0 {
            tracing::info!(target: "lifecycle", waiting = read.waiting,
                "the sessions that need other sessions' messages are read once their deployment key loads");
        }
        if !read.unread.is_empty() || read.waiting > 0 || stopping.is_cancelled() {
            return Ok(());
        }
        // Whoever is writing a name now has chosen the folder it goes to.
        let _names = self.part_names_exclusively().await;
        if !complete()? {
            part_names::finish(&self.state_root).map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    /// Writes a name for every part of this store that a durable session's head lists, and
    /// answers which heads couldn't be read. Stops early once `stopping` is set.
    fn name_stored_parts(
        &self,
        stopping: &tokio_util::sync::CancellationToken,
    ) -> Result<PartNamesRead, String> {
        use broca_session_store::head::HeadError;
        let backend = self.backend(StorageClass::Durable);
        let mut read = PartNamesRead::default();
        // Every folder, not only those that seem to have a head: a head that can't be looked at
        // would be passed over as missing.
        for addr in backend
            .session_folders()
            .map_err(|error| format!("{error:?}"))?
        {
            if stopping.is_cancelled() {
                break;
            }
            match backend.restore_key_absent(&addr) {
                // This copy never serves and does not keep parts alive for its own use.
                Ok(true) => continue,
                Err(error) => {
                    read.unread.push((addr, error.to_string()));
                    continue;
                }
                Ok(false) => {}
            }
            let earlier = match backend.read_stored_head(&addr) {
                Ok(None) => continue,
                Ok(Some((stored, _))) => {
                    match broca_session_store::head::open(&stored, self.deployment()) {
                        Ok((head, _)) => self.name_all(head.earlier(), &addr),
                        // The keys load after the store opens, and this runs again then.
                        Err(HeadError::NotLoaded) => {
                            read.waiting += 1;
                            continue;
                        }
                        Err(HeadError::NoKey) if self.deployment().has_pending_keys() => {
                            read.waiting += 1;
                            continue;
                        }
                        Err(error) => Err(format!("{error:?}")),
                    }
                }
                Err(error) => Err(format!("{error:?}")),
            };
            if let Err(error) = earlier {
                read.unread.push((addr, error));
            }
        }
        Ok(read)
    }

    fn name_all(
        &self,
        parts: &[broca_session_store::head::EarlierPart],
        naming: &SessionAddr,
    ) -> Result<(), String> {
        for earlier in parts.iter().filter(|earlier| earlier.store == PART_STORE) {
            broca_session_store::session::moves::activation_step(&self.state_root)
                .map_err(|error| error.to_string())?;
            let part = broca_session_store::session::PartSession::of(
                &earlier.part.locator,
                &earlier.part.incarnation,
            )
            .map_err(|error| format!("an earlier part's reference can't be read: {error}"))?;
            part_names::add(&self.state_root, &part.addr().0, &naming.0)
                .map_err(|error| format!("a part's name couldn't be recorded: {error}"))?;
        }
        Ok(())
    }

    /// Whether a session names the part in the session at `part`. Names of sessions that are
    /// gone are removed on the way, and so are those of sessions that never came to need the
    /// part: a move that names it first and then fails leaves its session empty. A session that
    /// moved to another computer or into an archive doesn't need the part here any more, although
    /// the head it left behind still lists it; when it comes back, it names the part again. A
    /// session whose head can't be read still names the part, and while the names aren't complete
    /// any part may be named.
    ///
    /// The caller holds [`Self::part_names_exclusively`], so that no session begins to name the
    /// part after this looked.
    pub(crate) fn part_is_named(&self, part: &SessionAddr) -> std::io::Result<bool> {
        let Some(names) = part_names::list(&self.state_root, &part.0)? else {
            return Ok(true);
        };
        let mut named = false;
        for name in names {
            let needs = |stored: Result<Option<(Vec<u8>, _)>, _>| match stored {
                Ok(None) => false,
                Ok(Some((stored, _))) => broca_session_store::head::open(
                    &stored,
                    self.deployment(),
                )
                .map_or(true, |(head, _)| {
                    !matches!(head.residence, Residence::Moved(_) | Residence::Archived(_))
                        && lists(&head, part)
                }),
                Err(_) => true,
            };
            let naming = SessionAddr(name.clone());
            let needed = StorageClass::ALL.into_iter().any(|class| {
                let backend = self.backend(class);
                match backend.restore_key_absent(&naming) {
                    Ok(true) => false,
                    Ok(false) => needs(backend.read_stored_head(&naming)),
                    Err(_) => true,
                }
            });
            if !needed {
                part_names::remove(&self.state_root, &part.0, &name)?;
            } else {
                named = true;
            }
        }
        Ok(named)
    }

    /// The head of the session `key` as `view` holds it, before what the registry adds.
    pub(crate) async fn head_of(
        &self,
        key: &BindIdentity,
        view: &crate::store_read::StoredView<LocalBackend>,
    ) -> Result<crate::store_head::StoreHead, OpenError> {
        use crate::store_reads::query::{self, Query as _};
        let class = self
            .class_of(key)?
            .ok_or_else(|| view_error(key, SessionError::Missing))?;
        let request = query::Head.into_request();
        let reply = self.read_stored(key, class, view, None, &request, 0).await;
        query::Head::check_reply(reply)
            .map_err(crate::store_reads::open_error)?
            .map(|head| *head)
            .map_err(crate::store_reads::open_error)
    }

    /// Refuses the session `key` for a copy of the chat on another computer or in an archive, when
    /// `head`, the state that would be copied, lists a part that the copy doesn't hold as `holds`
    /// tells, or when the chat went on in another session.
    pub fn check_carried(
        &self,
        key: &BindIdentity,
        head: &broca_session_store::head::Head,
        holds: impl Fn(&broca_wire::agent_data::refs::Ref) -> bool,
    ) -> Result<(), NotCarried> {
        let mut earlier = head.earlier().iter();
        if let Some(missing) =
            earlier.find(|part| !ref_of_part(part).is_some_and(|part| holds(&part)))
        {
            tracing::info!(session = %broca_core::session_addr(key), store = %missing.store,
                part = %missing.part.locator, "a move doesn't carry a part that the chat needs");
            return Err(NotCarried::Parts);
        }
        self.check_not_left(key)
    }

    /// Refuses the session `key` when its chat went on in another one.
    pub fn check_not_left(&self, key: &BindIdentity) -> Result<(), NotCarried> {
        match self.refuse_left(&SessionAddr(broca_core::session_addr(key))) {
            Ok(()) => Ok(()),
            Err(OpenError::SessionLeft) => Err(NotCarried::Left),
            Err(error) => Err(NotCarried::Unknown(error.to_string())),
        }
    }

    /// Keeps sessions from starting to name parts until the guard is dropped.
    pub(crate) async fn part_names_exclusively(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
        self.part_names.write().await
    }

    /// Retention already holds a session lease; it must not wait on a move holding the names.
    pub(crate) fn try_part_names_exclusively(
        &self,
    ) -> Option<tokio::sync::RwLockWriteGuard<'_, ()>> {
        self.part_names.try_write().ok()
    }
}

/// The names under which a move can bring the session `key` here.
pub fn names_in_moves(key: &BindIdentity) -> [String; 3] {
    let root = key.project_root.to_string_lossy();
    let addr = SessionAddr(broca_core::session_addr(key));
    [
        broca_wire::agent_data::session_ref(&key.harness, &root, &key.session),
        // A mover that registered the session long ago names it by its old ref.
        broca_core::session_refs::legacy_session_ref(&key.harness, &root, &key.session),
        broca_session_store::session::PartSession::locator(&addr, &triple(key)),
    ]
}

/// The refusal while the moves that may bring the session `key` here can't be read.
fn arrival_unread(key: &BindIdentity, error: &std::io::Error) -> OpenError {
    let session = broca_core::session_addr(key);
    tracing::warn!(%session, %error, "look for a move that brings a session here");
    OpenError::Open("broca could not check whether this session has moved. Try again.".into())
}

/// Whether `head` lists the part in this store's session at `part`. A reference that can't be read
/// may name any.
fn lists(head: &broca_session_store::head::Head, part: &SessionAddr) -> bool {
    let mut earlier = head.earlier().iter();
    earlier.any(|earlier| {
        earlier.store == PART_STORE
            && broca_session_store::session::PartSession::of(
                &earlier.part.locator,
                &earlier.part.incarnation,
            )
            .map_or(true, |named| named.addr() == part)
    })
}

/// Parts that a session about to be created names, kept until this is dropped
/// ([`StoreRuntime::name_parts`]).
#[must_use = "the names protect the parts only once the naming session exists"]
pub struct PartsNamed {
    _names: tokio::sync::OwnedRwLockReadGuard<()>,
}
