use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

use broca_module::store_status::outgoing::Fingerprints;
use broca_protocol::BindPrincipal;
use broca_session_store::record::RunEnd;
use cortexkit_restore::answer::{read_lines, Answer, ProgressStatus};
use cortexkit_restore::call::Call;
use cortexkit_restore::run::{Phase, RestoreRunReply};

use super::super::rig::{decode, RUN};
use super::super::{
    observe, Boundary, ScopedObserver, CONFIRM_RESTORE_STEP, REQUEST_PREPARATION_KEYS, STOP,
};
use super::{deployment, snapshot, turn, Attempt, Chat, Rig, AT, INDEX};
use crate::store_replacement::command::UndoOutcome;
use crate::store_replacement::evidence::return_record::RETURN_PREVIOUS;
use crate::store_replacement::evidence::{read_staged_return, ReturnDirection};
use crate::store_replacement::paths::identity;
use crate::store_replacement::transaction_tests::{receive_reply, receive_undo};
use crate::store_replacement::{checks, CheckError};

use super::{fs, json, Arc, Cipher, DeploymentKey, KeyStatus, LocalBackend};
use super::{PreparationKeys, Record, RunFinishReason, Session, SqliteStore};

mod preparation;
mod startup;

const CIPHERS: [Cipher; 2] = [Cipher::None, Cipher::XChaCha20Poly1305];
const PROTECTED: Timing = (true, false, true, false);
type Timing = (bool, bool, bool, bool);
type Files = BTreeMap<String, Vec<u8>>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Activity {
    confirmations: usize,
    keys: usize,
    projections: usize,
}

fn observe_activity() -> (Rc<Cell<Activity>>, ScopedObserver) {
    let activity = Rc::new(Cell::new(Activity::default()));
    let counts = activity.clone();
    let observer = observe(move |at, _| {
        let mut next = counts.get();
        match at {
            Boundary::Step(CONFIRM_RESTORE_STEP) => next.confirmations += 1,
            Boundary::Step(REQUEST_PREPARATION_KEYS) => next.keys += 1,
            Boundary::Step("reconcile restore projections") => next.projections += 1,
            _ => (),
        }
        counts.set(next);
        Ok(())
    });
    (activity, observer)
}

fn sender(module_id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module_id.into(),
    }
}

pub(in super::super) fn delivered(id: &str) -> [Record; 3] {
    let [Record::RunStart(mut start), Record::Input(mut input), _] = turn(vec![]) else {
        unreachable!()
    };
    start.run_id = id.into();
    start.send_id = Some(id.into());
    start.principal = Some(json!(sender("fixture-sender")));
    input.run_id = id.into();
    [
        Record::RunStart(start),
        Record::Input(input),
        Record::RunEnd(RunEnd {
            run_id: id.into(),
            reason: RunFinishReason::Completed,
            usage: None,
            retries_used: 0,
            ts_ms: None,
            interrupt_reason: None,
            error: None,
        }),
    ]
}

struct EditedStore {
    rig: Rig,
    key: DeploymentKey,
    incoming: Chat,
    local: Chat,
    later: Chat,
    original: Option<Files>,
    edited: Files,
}

impl EditedStore {
    async fn new(cipher: Cipher, with_original: bool) -> Self {
        let rig = Rig::new(with_original);
        let key = deployment(cipher);
        let local = if with_original {
            Chat::create(&rig.live(), "local", &key, &delivered("before")).await
        } else {
            assert!(!rig.live().exists());
            Chat::create(&rig.entry(), "local", &key, &delivered("before")).await
        };
        let original = with_original.then(|| snapshot(&rig.live()));
        let incoming = Chat::create(&rig.entry(), "incoming", &key, &[]).await;
        rig.seal();
        fs::create_dir_all(&rig.state).unwrap();
        drop(SqliteStore::open(rig.state.join(INDEX)).unwrap());
        rig.place().await.unwrap();
        let (activity, observer) = observe_activity();
        rig.start(&Attempt {
            keys: Some(&|| {
                Ok(PreparationKeys {
                    deployment: Arc::new(deployment(cipher)),
                    status: KeyStatus::Settled,
                    absent: Default::default(),
                })
            }),
            ..Attempt::default()
        })
        .await
        .unwrap();
        assert_eq!(activity.get().keys, 1);
        assert_eq!(activity.get().projections, 1);
        drop(observer);
        rig.acknowledged();
        let addresses = rig.receipt().binding.addresses;
        assert!(addresses.contains(&incoming.addr));
        assert_eq!(addresses.contains(&local.addr), !with_original);

        let mut writer = Session::load(
            LocalBackend::for_state_root(rig.live(), &rig.state),
            local.addr.clone(),
            &local.triple,
            &key,
        )
        .await
        .unwrap();
        writer.append(&delivered("sealed"), true).await.unwrap();
        writer.append(&delivered("open"), true).await.unwrap();
        let last = writer.conversation.placed;
        let sealed = writer
            .seal_at_entry(last, &Default::default(), AT)
            .await
            .unwrap()
            .expect("seal the messages before the last input");
        assert!(sealed.transcript_records > 0);
        writer.close().await.unwrap();
        let later = Chat::create(&rig.live(), "new-chat", &key, &delivered("new")).await;
        let edited = snapshot(&rig.live());
        assert_ne!(original.as_ref(), Some(&edited));

        let view = local.view(&rig.live(), &key).await;
        let open: Vec<_> = view
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| match record {
                Record::Input(input) => Some(input.run_id),
                _ => None,
            })
            .collect();
        assert_eq!(open, ["open"]);
        let local_messages = Fingerprints::collect(&view).await.unwrap();
        let later_messages = Fingerprints::collect(&later.view(&rig.live(), &key).await)
            .await
            .unwrap();
        assert_eq!(local_messages.entries().len(), 3);
        for id in ["before", "sealed", "open"] {
            assert!(local_messages
                .contains(&sender("fixture-sender"), id)
                .unwrap());
        }
        assert_eq!(later_messages.entries().len(), 1);
        assert!(later_messages
            .contains(&sender("fixture-sender"), "new")
            .unwrap());

        Self {
            rig,
            key,
            incoming,
            local,
            later,
            original,
            edited,
        }
    }

    fn call(&self) -> Call {
        Call::parse([
            "--undo",
            self.rig.undo.to_str().unwrap(),
            "--run",
            RUN,
            "--json",
        ])
        .unwrap()
    }

    fn answer(&self) -> RestoreRunReply {
        decode(self.rig.reply(Phase::Undo))
    }

    fn timing(&self) -> Timing {
        let live = snapshot(&self.rig.live());
        (
            live == self.edited,
            Some(&live) == self.original.as_ref(),
            self.rig.sentinel().is_file(),
            snapshot(&self.rig.taken_back()) == self.edited,
        )
    }
}

fn assert_reply(call: &Call, answer: Answer, pending: bool) {
    let mut bytes = Vec::new();
    let status = answer.write_to(&mut bytes).unwrap();
    assert_eq!(status, 0);
    assert_eq!(bytes.last(), Some(&b'\n'));
    let fixture = include_str!("return_replies.jsonl")
        .lines()
        .nth(usize::from(pending))
        .unwrap();
    assert_eq!(bytes.len(), if pending { 136 } else { 78 });
    assert_eq!(bytes.as_slice(), format!("{fixture}\n").as_bytes());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
        serde_json::from_str::<serde_json::Value>(fixture).unwrap()
    );
    let parsed = read_lines(bytes.as_slice(), call, status).unwrap().answer;
    assert_eq!(parsed, answer);
}

#[tokio::test]
async fn stopped_undo_keeps_encrypted_history_until_registered_start() {
    staged_return(Cipher::XChaCha20Poly1305, true).await;
}

#[tokio::test]
async fn stopped_undo_keeps_plain_history_until_registered_start() {
    staged_return(Cipher::None, true).await;
}

#[tokio::test]
async fn stopped_undo_keeps_real_chats_when_no_original_exists() {
    for cipher in CIPHERS {
        staged_return(cipher, false).await;
    }
}

async fn staged_return(cipher: Cipher, with_original: bool) {
    let store = EditedStore::new(cipher, with_original).await;
    let rig = &store.rig;
    let call = store.call();
    let live_id = identity(&rig.live()).unwrap();
    let previous_id = with_original.then(|| identity(&rig.previous()).unwrap());
    let index = fs::read(rig.state.join(INDEX)).unwrap();
    let previous = rig.private().join(RETURN_PREVIOUS);
    let before = (snapshot(&rig.state), snapshot(&rig.undo));
    assert_eq!(
        receive_undo(&call, &mut |_| Ok(()), async || Err(STOP)).await,
        Err(STOP)
    );
    assert_eq!((snapshot(&rig.state), snapshot(&rig.undo)), before);

    let (activity, _observer) = observe_activity();
    let mut stopped = Vec::new();
    let mut confirmations = 0;
    for attempt in 1..=2 {
        let mut progress = Vec::new();
        // Only the service reply is injected; the staged command uses the real
        // confirmation checks, progress hook and production projection callback.
        let reply = receive_reply(
            &call,
            AT,
            &mut |status: &ProgressStatus| {
                progress.push(status.done);
                Ok(())
            },
            async || {
                confirmations += 1;
                Ok(store.answer())
            },
        )
        .await
        .unwrap();
        assert_reply(&call, reply, true);
        assert!(progress.first().is_some_and(|done| *done > 0));
        assert!(progress.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(store.timing(), PROTECTED, "stopped attempt {attempt}");
        assert_eq!(identity(&rig.live()).unwrap(), live_id);
        assert_eq!(fs::read(rig.state.join(INDEX)).unwrap(), index);
        assert!(!rig.progress().exists());
        assert!(!rig.previous().exists());
        assert!(!rig.taken_back().exists());
        if let Some(original) = &store.original {
            assert_eq!(snapshot(&previous), *original);
            assert_eq!(Some(identity(&previous).unwrap()), previous_id);
        } else {
            assert!(!previous.exists());
        }
        stopped.push((snapshot(&rig.state), snapshot(&rig.undo)));
    }
    assert_eq!(confirmations, 2);
    assert_eq!(
        stopped[0], stopped[1],
        "a replay must not restage the return"
    );
    let expected_activity = Activity {
        confirmations: 2,
        keys: 0,
        projections: 0,
    };
    assert_eq!(activity.get(), expected_activity);

    // The service may retire its Undo folder before the registered runner starts.
    let retired = rig.base.join("retired-service-folder");
    fs::rename(&rig.undo, &retired).unwrap();
    {
        let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
        let staged = read_staged_return(&lock).unwrap().unwrap();
        assert_eq!(staged.binding().run, RUN);
        assert_eq!(staged.live().0, rig.live());
        if with_original {
            assert_eq!(staged.direction(), ReturnDirection::TakeBackAndReturn);
            assert_eq!(staged.original().unwrap().0, previous);
        } else {
            assert_eq!(staged.direction(), ReturnDirection::TakeBack);
            assert!(staged.original().is_none());
        }
    }
    assert_eq!(activity.get(), expected_activity);
    assert!(!rig.undo.exists());
    assert_eq!(
        checks::check_here(&rig.state),
        Err(CheckError::Refused("here_unreadable"))
    );
    assert_eq!((snapshot(&rig.state), snapshot(&retired)), stopped[1]);
    let start = Attempt {
        keys: Some(&|| Ok(startup::keys(&store.key))),
        ..Attempt::default()
    };
    rig.start_return(&start, AT + 1).await.unwrap();
    assert_eq!(start.counts(), (0, 1, 1));
    rig.acknowledged();
    let kept = startup::folder(rig, &startup::pointer(rig));
    assert_eq!(snapshot(&kept.join("displaced")), store.edited);
    fs::rename(retired, &rig.undo).unwrap();
    let after_start = (snapshot(&rig.state), snapshot(&rig.undo));
    for _ in 0..2 {
        let reply = receive_reply(
            &call,
            AT + 2,
            &mut |_| panic!("completed Undo must not report progress"),
            async || Ok(store.answer()),
        )
        .await
        .unwrap();
        assert_reply(&call, reply, false);
        assert_eq!((snapshot(&rig.state), snapshot(&rig.undo)), after_start);
    }
}

#[tokio::test]
async fn undo_outgoing_receipts_include_local_only_chats_and_later_chats() {
    let principal = sender("fixture-sender");
    let other = sender("other-sender");
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let EditedStore {
            rig,
            key,
            local,
            later,
            original,
            edited,
            ..
        } = store;
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        let run = Attempt {
            keys: Some(&|| Ok(startup::keys(&key))),
            ..Attempt::default()
        };
        rig.start_return(&run, AT + 1).await.unwrap();
        let kept = startup::folder(&rig, &startup::pointer(&rig));
        let displaced = kept.join("displaced");
        for _ in 0..2 {
            assert_eq!(
                rig.undo(&Attempt::default()).await,
                Ok(UndoOutcome::Completed)
            );
            let live = Fingerprints::collect(&local.view(&rig.live(), &key).await)
                .await
                .unwrap();
            let out = Fingerprints::collect(&local.view(&displaced, &key).await)
                .await
                .unwrap();
            let added = Fingerprints::collect(&later.view(&displaced, &key).await)
                .await
                .unwrap();
            assert_eq!(
                (
                    live.entries().len(),
                    out.entries().len(),
                    added.entries().len()
                ),
                (1, 3, 1)
            );
            assert!(live.contains(&principal, "before").unwrap());
            for id in ["open", "sealed"] {
                assert!(!live.contains(&principal, id).unwrap());
                assert!(out.contains(&principal, id).unwrap());
                assert!(!out.contains(&other, id).unwrap());
            }
            assert!(added.contains(&principal, "new").unwrap());
            assert!(!out.contains(&principal, "fresh").unwrap());
            assert_eq!(Some(snapshot(&kept.join("original"))), original);
            assert_eq!(snapshot(&displaced), edited);
        }
        assert_eq!(run.counts(), (0, 1, 1));
    }
}
