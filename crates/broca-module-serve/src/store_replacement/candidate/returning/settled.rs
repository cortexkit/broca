use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use broca_module::store_open::replacement::{prepare_undo, HistoryExchange, Outcome, Prepared};
use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};
use broca_records::move_fence::left;
use broca_session_store::backend::LocalBackend;
use broca_session_store::codec::hex;
use broca_session_store::head::{self, Residence};

use super::super::super::checks::{read_current_head, IncomingHeads};
use super::super::super::evidence::return_record::exact_name;
use super::super::super::evidence::{digest_tree, TreeKind};
use super::super::super::referenced_setup;
use super::super::super::{paths, tree};
use super::super::outgoing::{head_open_refusal, session_refusal, view_chat};
use super::super::PREPARING_MARKER;
use super::super::{prepare_error, setup_error, write_preparing_marker, PREPARING_BODY};
use super::workspace::Workspace;
use super::{local_damage, CheckResult, PreparationKeys, DAMAGED, STOPPED};

pub(super) const CONSUMED_MARKER: &str = "preparing-replacement.used";

pub(super) struct Settled {
    work: Workspace,
    prepared: Prepared,
    baseline: Baseline,
}

pub(super) struct ReturnHistory<'a> {
    pub exchange: HistoryExchange<'a>,
    pub state_root: &'a Path,
}

impl Settled {
    pub(super) async fn build(
        work: Workspace,
        expected_digest: &str,
        heads: &IncomingHeads,
        keys: &PreparationKeys,
        at_ms: u64,
        history: Option<ReturnHistory<'_>>,
        mut count: impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<Self> {
        work.check_before_settlement()?;
        if digest_tree(work.class(), TreeKind::Class, &mut count)
            .map_err(local_damage)?
            .sha256
            != expected_digest
        {
            return Err(STOPPED);
        }
        write_preparing_marker(work.root(), &mut count)?;
        check_ledgers(&work, heads, keys, &mut count).await?;
        let addresses: Vec<_> = heads
            .published
            .iter()
            .map(|chat| chat.addr.clone())
            .collect();
        let mut prepared = prepare_undo(
            work.root(),
            &addresses,
            Arc::clone(&keys.deployment),
            at_ms,
            |_| count(1),
        )
        .await
        .map_err(|error| local_damage(prepare_error(error, keys.status)))?;
        // Settlement runs inline. Tests need a cancellation point after its handles are closed
        // but while this future still owns the workspace.
        #[cfg(test)]
        if super::PAUSE_AFTER_PREPARE
            .try_with(|entered| entered.notify_one())
            .is_ok()
        {
            std::future::pending::<()>().await;
        }
        if !prepared.chats.keys().eq(&addresses)
            || !prepared.unverified_parts.is_empty()
            || prepared
                .chats
                .values()
                .any(|chat| !matches!(chat.outcome, Outcome::Kept { .. } | Outcome::Fenced))
        {
            return Err(DAMAGED);
        }
        // Fenced Moved and Archived copies can lack usable setup; collecting references
        // checks the setup we need without changing or importing it.
        referenced_setup::collect_with_view_error(
            work.root(),
            &prepared,
            Arc::clone(&keys.deployment),
            &mut count,
            |error| referenced_setup::SetupError::Check(session_refusal(error, keys.status)),
        )
        .await
        .map_err(|error| local_damage(setup_error(error, keys.status)))?;
        if let Some(history) = history {
            prepared
                .renew_histories(
                    work.root(),
                    &keys.deployment,
                    history.exchange,
                    |addr, incarnation, previous, installed| {
                        #[cfg(test)]
                        super::super::super::transaction_tests::at("before return leave mark")?;
                        left::carry_history(
                            history.state_root,
                            &addr.0,
                            &hex(&incarnation.0),
                            previous.map(|id| hex(&id.0)).as_deref(),
                            &hex(&installed.0),
                        )?;
                        broca_records::move_fence::carry_moved(
                            history.state_root,
                            &addr.0,
                            &hex(&incarnation.0),
                            previous.map(|id| hex(&id.0)).as_deref(),
                            &hex(&installed.0),
                        )?;
                        #[cfg(test)]
                        super::super::super::transaction_tests::at("return leave mark carried")?;
                        #[cfg(test)]
                        super::super::super::transaction_tests::at("settle installed history")?;
                        count(1)
                    },
                )
                .await
                .map_err(|error| local_damage(prepare_error(error, keys.status)))?;
        }
        let baseline = Baseline::read(&work, &mut count)?;
        Ok(Self {
            work,
            prepared,
            baseline,
        })
    }

    pub(super) fn path(&self) -> &Path {
        self.work.class()
    }

    pub(super) fn workspace(&self) -> &Path {
        self.work.root()
    }

    pub(super) fn retain(&mut self) {
        self.work.retain();
    }

    pub(super) fn prepared(&self) -> &Prepared {
        &self.prepared
    }

    pub(super) fn digest(&self) -> &str {
        &self.baseline.digest
    }

    pub(super) fn recheck(&self) -> CheckResult<()> {
        if Baseline::read(&self.work, &mut |_| Ok(())).map_err(|_| STOPPED)? != self.baseline {
            return Err(STOPPED);
        }
        Ok(())
    }
}

async fn check_ledgers(
    work: &Workspace,
    heads: &IncomingHeads,
    keys: &PreparationKeys,
    count: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<()> {
    for chat in &heads.published {
        let backend = LocalBackend::for_state_root(work.class(), work.root());
        let bytes = read_current_head(&backend, &chat.addr, DAMAGED)?;
        let (head, _) = head::open(&bytes, &keys.deployment)
            .map_err(|error| head_open_refusal(error, keys.status))?;
        if matches!(head.residence, Residence::Local(()) | Residence::Moving(_)) {
            // Verify the ledger separately from the transcript. The writer on the private
            // copy can cut an unsynced tail, but missing complete history is not repairable here.
            let view = view_chat(backend, chat, keys).await?;
            view.visit_complete_ledger(|_| {})
                .await
                .map_err(|error| session_refusal(error, keys.status))?;
            count(1)?;
        }
    }
    Ok(())
}

#[derive(PartialEq, Eq)]
struct Baseline {
    digest: String,
    consumed: Vec<u8>,
    feature_floor: Option<Vec<u8>>,
    format_floor: Option<Vec<u8>>,
}

impl Baseline {
    fn read(work: &Workspace, count: &mut impl FnMut(u64) -> CheckResult<()>) -> CheckResult<Self> {
        work.check_identity()?;
        let root = work.root();
        let consumed = read_optional(root, CONSUMED_MARKER)?.ok_or(STOPPED)?;
        if consumed != PREPARING_BODY || paths::metadata(&root.join(PREPARING_MARKER))?.is_some() {
            return Err(STOPPED);
        }
        Ok(Self {
            digest: digest_tree(work.class(), TreeKind::Class, count)?.sha256,
            consumed,
            feature_floor: read_optional(root, FEATURE_FLOOR_FILENAME)?,
            format_floor: read_optional(root, FORMAT_FLOOR_FILENAME)?,
        })
    }
}

fn read_optional(root: &Path, name: &str) -> CheckResult<Option<Vec<u8>>> {
    let path = root.join(name);
    if paths::metadata(&path)?.is_none() {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    let mut file = tree::open_regular(&path, TreeKind::Class)?;
    exact_name(&path)?;
    file.read_to_end(&mut bytes)?;
    Ok(Some(bytes))
}
