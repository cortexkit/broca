//! A chat whose older messages are in earlier parts that another runner wrote.

use super::*;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::{EarlierPart, SessionBeginning, SessionStart, SessionTriple};

fn part(first: u64, tag_before: u64, through: u64, tag_checkpoint: u64) -> EarlierPart {
    EarlierPart {
        store: "thalamus-harness".into(),
        part: PartRef {
            locator: format!("p1.fedcba9876543210.{}", "c".repeat(64)),
            incarnation: "d".repeat(32),
            position: format!("s1.{through}"),
            first,
            tag_before,
            through: PartThrough {
                ordinal: through,
                mid: format!("old-{through}"),
                tag_checkpoint,
            },
        },
    }
}

/// A module whose chat goes on after message 1,400, with nothing said in it yet.
async fn continuing(steps: Vec<Vec<NormalizedEvent>>) -> (Module, Arc<LoopExecutor>) {
    let earlier = vec![part(1, 0, 900, 40), part(901, 40, 1_400, 9_311)];
    continuing_after(earlier, steps).await
}

/// A module whose chat goes on after the `earlier` parts, with nothing said in it yet.
async fn continuing_after(
    earlier: Vec<EarlierPart>,
    steps: Vec<Vec<NormalizedEvent>>,
) -> (Module, Arc<LoopExecutor>) {
    let mut executor = claude(steps);
    executor.planes.compaction = Some(Arc::new(in_place::Compactor));
    let (module, executor) = module_with_executor(executor, true, true).await;
    let runtime = module.registry.store_runtime().unwrap();
    let deployment = runtime.deployment_shared();
    let triple = SessionTriple {
        project_root: module.key.project_root.display().to_string(),
        harness: module.key.harness.clone(),
        session: module.key.session.clone(),
    };
    let empty = MemoryBackend::default();
    let addr = SessionAddr(broca_core::session_addr(&module.key));
    let empty = Session::create(&empty, addr, triple, &deployment, false)
        .await
        .unwrap();
    let border = earlier.last().unwrap().part.through.clone();
    let beginning = SessionBeginning {
        start: SessionStart {
            first_ordinal: border.ordinal + 1,
            tag_before: border.tag_checkpoint,
        },
        earlier,
    };
    let staged = empty
        .stage_replacement(runtime.backend(StorageClass::Ordinary), 7, Some(beginning))
        .await
        .unwrap();
    staged.close().await.unwrap();
    (module, executor)
}

async fn with_two_turns() -> Module {
    let (module, _) = continuing(two_replies()).await;
    say_two_turns(&module).await;
    module
}

fn two_replies() -> Vec<Vec<NormalizedEvent>> {
    vec![
        confirmed(text_step("a1", "first reply")),
        confirmed(text_step("a2", "second reply")),
    ]
}

async fn say_two_turns(module: &Module) {
    let plan = in_place::compacted("before", &["read"], "plan-1");
    in_place::send_limited(module, "r1", Some(&plan)).await;
    in_place::send_limited(module, "r2", None).await;
}

/// A move that ignored the earlier parts would lose the older messages, so it is refused before
/// anything is written. With them, they come first and unchanged, and the session's own part goes
/// on where they end.
#[tokio::test]
async fn earlier_parts_come_first_and_must_be_asked_for() {
    let module = with_two_turns().await;
    let session = module.load().await;
    let view = cut_after(&session, 1_402, 1).await;
    drop(session);
    let chat = Serving::open(&module, Vec::new()).await;
    let refused = try_freeze(&chat.commands, plain("one")).await;
    assert_eq!(refused, Err(MoveRefusal::SealedHistoryRequired));

    let only_earlier = freeze(&chat.commands, sealed("one", None)).await;
    let [first, second] = parts(&only_earlier) else {
        panic!("the session sealed nothing itself: {only_earlier:?}")
    };
    assert_eq!((first.first, first.through.ordinal), (1, 900));
    assert_eq!((second.first, second.through.ordinal), (901, 1_400));
    assert_eq!(second.store, "thalamus-harness");
    assert_eq!(second.through.mid, "old-1400");
    assert_eq!(only_earlier.through.as_ref().unwrap().source_entry, 1_404);
    try_abort(&chat.commands, "one").await.unwrap();

    accept_view(&chat.commands, &view).await;
    let answer = freeze(&chat.commands, sealed("two", None)).await;
    let [_, _, own] = parts(&answer) else {
        panic!("the session's own part follows: {answer:?}")
    };
    assert_eq!(parts(&answer)[..2], parts(&only_earlier)[..]);
    assert_eq!((own.store.as_str(), own.first), ("broca", 1_401));
    assert_eq!((own.tag_before, own.through.ordinal), (9_311, 1_402));
    holds_what_it_names(&module, own).await;
    cortexkit_role_llm_runner::sealed::check_successor(parts(&only_earlier), parts(&answer))
        .unwrap();
    drop(chat.close().await);
}

/// The chat came in with as many parts as an answer may name, and closed messages of its own since.
/// They don't fit in any more. An answer without parts would say that this session holds the whole
/// chat, and the older messages would stay behind.
#[tokio::test]
async fn older_messages_are_never_left_out_when_the_chats_own_cant_be_named() {
    let earlier = (1..=256).map(|n| part(n, n - 1, n, n)).collect();
    let (module, _) = continuing_after(earlier, two_replies()).await;
    say_two_turns(&module).await;
    let view = cut_after(&module.load().await, 258, 1).await;
    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &view).await;
    assert_eq!(
        try_freeze(&chat.commands, sealed("one", None)).await,
        Err(MoveRefusal::SealedHistoryUnavailable {
            reason: "incomplete"
        })
    );
    drop(chat.close().await);
}

/// The chat came in and nothing was said since. Its newest message is then the last one of its
/// earlier parts, and the parts are all there is to name.
#[tokio::test]
async fn a_chat_with_nothing_of_its_own_ends_at_its_border() {
    let (module, executor) = continuing(Vec::new()).await;
    // Only an import gives such a chat an owner, so the test asks the actor itself.
    let mut actor = with_executor(&module, module.load().await, executor);
    let answer = actor.freeze_for_move(sealed("one", Some(1))).await.unwrap();
    assert!(answer.idle);
    let through = answer.through.as_ref().unwrap();
    assert_eq!(
        (through.mid.as_str(), through.source_entry),
        ("old-1400", 1_400)
    );
    assert_eq!(parts(&answer).len(), 2);
    assert!(
        !answer.sealed.as_ref().unwrap().fits,
        "no request was sent yet"
    );
}
