use super::{Verdict::*, *};
use crate::record::{CallFacts, RestoreBoundary, ResultAppend, RideNotice, TurnFacts, Unanswered};

cipher_tests!(
    transcript_position_is_not_the_log_sequence,
    transcript_compares_the_bytes_that_survive_a_cut,
    transcript_counts_every_stored_reply_and_its_order,
    transcript_facts_can_only_extend_notices,
    transcript_requires_the_same_history_domain,
    transcript_starts_at_the_archives_ordinal_and_requires_its_earlier_links,
);

fn transcript_position_is_not_the_log_sequence(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let message = input("run", "initial");
        let records = [started("run"), message.clone(), ended("run")];
        let restored = fixture.extend(&seed, &records).await;
        fixture
            .check(
                "equal old message without facts",
                &restored,
                &restored,
                Preserved,
            )
            .await;
        let shifted = fixture
            .extend(
                &seed,
                &[Record::RestoreBoundary(RestoreBoundary { at_ms: 10 })],
            )
            .await;
        let shifted = fixture.extend(&shifted, &records).await;
        fixture
            .check(
                "ledger-only settlement shifts the records",
                &shifted,
                &restored,
                Preserved,
            )
            .await;
        let later = fixture
            .extend(
                &shifted,
                &[
                    started("later"),
                    input("later", "extension"),
                    ended("later"),
                ],
            )
            .await;
        fixture
            .check("extension", &later, &restored, Preserved)
            .await;
        fixture
            .check("missing restored record", &restored, &later, Different)
            .await;

        let with_facts = fixture
            .extend(
                &seed,
                &[
                    started("run"),
                    message.clone(),
                    entry(facts(&message, 1, "mid")),
                    ended("run"),
                ],
            )
            .await;
        fixture
            .check("same facts", &with_facts, &with_facts, Preserved)
            .await;
        fixture
            .check(
                "facts absent on the arriving copy",
                &restored,
                &with_facts,
                Different,
            )
            .await;
        fixture
            .check(
                "facts absent on the restored copy",
                &with_facts,
                &restored,
                Different,
            )
            .await;
        for (label, altered) in [
            ("equal length different text", input("run", "changed")),
            ("changed receipt", {
                let Record::Input(mut placed) = message.clone() else {
                    unreachable!()
                };
                placed.receipt_seq = Some(2);
                Record::Input(placed)
            }),
        ] {
            let incoming = fixture
                .extend(&seed, &[started("run"), altered, ended("run")])
                .await;
            fixture.check(label, &incoming, &restored, Different).await;
        }
        let another_mid = fixture
            .extend(
                &seed,
                &[
                    started("run"),
                    message.clone(),
                    entry(facts(&message, 1, "new-mid")),
                    ended("run"),
                ],
            )
            .await;
        fixture
            .check("changed message id", &another_mid, &with_facts, Different)
            .await;
    });
}

fn signed(signature: &str) -> Record {
    assistant(
        "run",
        vec![ContentBlock::Reasoning {
            text: "synthetic reasoning".into(),
            signature: Some(signature.into()),
        }],
    )
}

fn transcript_compares_the_bytes_that_survive_a_cut(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let history = |signature| {
            [
                started("run"),
                input("run", "question"),
                signed(signature),
                ended("run"),
            ]
        };
        let restored = fixture.extend(&seed, &history("synthetic signature")).await;
        let changed = fixture.extend(&seed, &history("different signature")).await;
        fixture
            .check(
                "different provider signature",
                &changed,
                &restored,
                Different,
            )
            .await;
        let root = Root::new();
        let store = fixture.install(&restored, &root).await;
        let mut session = fixture.open(&store).await;
        let first = session
            .append(
                &[
                    started("next"),
                    input("next", "after the cut"),
                    ended("next"),
                ],
                true,
            )
            .await
            .unwrap();
        session.seal(Some(first + 1), 200).await.unwrap();
        assert!(session
            .records_from(0)
            .await
            .unwrap()
            .iter()
            .any(|(_, record)| {
                matches!(record, Record::Assistant(reply) if !reply.pruned.is_empty())
            }));
        session.close().await.unwrap();
        let cut = fixture.export(&store).await;
        fixture
            .check(
                "extension behind a seal and pruned signature",
                &cut,
                &restored,
                Preserved,
            )
            .await;
        fixture
            .check(
                "pruning doesn't hide a different signature",
                &cut,
                &changed,
                Different,
            )
            .await;
    });
}

fn transcript_counts_every_stored_reply_and_its_order(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let first = input("run", "fixture input");
        let answer = tool_turn("run", &["one", "two"]);
        let one = reply("run", "one", "unknown result");
        let two = reply("run", "two", "fixture response");
        let settlement = input("settlement", "restored status");
        let records = |one, two, settled_mid: Option<&str>| {
            let mut records = vec![
                started("run"),
                first.clone(),
                answer.clone(),
                one,
                two,
                ended("run"),
            ];
            if let Some(mid) = settled_mid {
                records.push(settlement.clone());
                records.push(entry(facts(&settlement, 4, mid)));
            }
            records.push(Record::RestoreBoundary(RestoreBoundary { at_ms: 5 }));
            records
        };
        let restored = fixture
            .extend(&seed, &records(one.clone(), two.clone(), Some("settled")))
            .await;
        fixture
            .check(
                "shared settlement messages",
                &restored,
                &restored,
                Preserved,
            )
            .await;
        for (label, records) in [
            (
                "reordered tool replies",
                records(two.clone(), one.clone(), Some("settled")),
            ),
            (
                "different result under the same call id",
                records(
                    reply("run", "one", "actual result"),
                    two.clone(),
                    Some("settled"),
                ),
            ),
            (
                "independently written settlement id",
                records(one.clone(), two.clone(), Some("newly-settled")),
            ),
            ("missing settlement message", records(one, two, None)),
        ] {
            let changed = fixture.extend(&seed, &records).await;
            fixture.check(label, &changed, &restored, Different).await;
        }
    });
}

fn notice(text: &str) -> RideNotice {
    RideNotice {
        part: 0,
        send_id: "notice-send".into(),
        sender: "fixture-sender".into(),
        call_key: "fixture-call".into(),
        text: text.into(),
        speaks_for: None,
        named_speaker: None,
    }
}

fn turn_facts(reason: Unanswered) -> Record {
    Record::TurnFacts(Arc::new(TurnFacts {
        ordinal: 2,
        calls: vec![CallFacts {
            tool_call_id: broca_protocol::ids::ToolCallId("call".into()),
            call_key: "fixture-call".into(),
            schema_pin: None,
            carrier: None,
            dispatched_to: None,
            dispatched_at_ms: None,
            finished_at_ms: None,
            unanswered: Some(reason),
            tool_route: None,
            display_fact: None,
        }],
    }))
}

fn transcript_facts_can_only_extend_notices(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let initial = input("run", "fixture input");
        let response = reply("run", "call", "fixture response");
        let mut base_facts = facts(&response, 3, "result");
        base_facts.notices.push(notice("first"));
        let base_turn = turn_facts(Unanswered::Interrupted);
        let restored = fixture
            .extend(
                &fixture.empty().await,
                &[
                    started("run"),
                    initial,
                    tool_turn("run", &["call"]),
                    response,
                    base_turn.clone(),
                    entry(base_facts.clone()),
                    ended("run"),
                ],
            )
            .await;

        let mut more = base_facts.clone();
        more.notices.push(notice("second"));
        let mut most = more.clone();
        most.notices.push(notice("third"));
        let appended = Record::ResultAppend(ResultAppend {
            run_id: "run".into(),
            tool_call_id: broca_protocol::ids::ToolCallId("call".into()),
            text: "append".into(),
            notice: None,
            written_at_ms: None,
            send_id: None,
            ride: None,
        });
        let good = fixture
            .extend(
                &restored,
                &[
                    base_turn.clone(),
                    entry(base_facts.clone()),
                    appended,
                    entry(more.clone()),
                    entry(most),
                ],
            )
            .await;
        fixture
            .check(
                "identical facts, result append and two notice extensions",
                &good,
                &restored,
                Preserved,
            )
            .await;

        let mut replaced = base_facts.clone();
        replaced.notices[0] = notice("changed");
        let mut removed = base_facts.clone();
        removed.notices.clear();
        let mut changed_mid = base_facts.clone();
        changed_mid.mid = "new-mid".into();
        for (label, records) in [
            (
                "changed turn facts",
                vec![turn_facts(Unanswered::Cancelled)],
            ),
            (
                "changed turn facts then restored",
                vec![turn_facts(Unanswered::Cancelled), base_turn],
            ),
            ("replaced prior notice", vec![entry(replaced)]),
            ("removed prior notice", vec![entry(removed)]),
            (
                "changed facts then restored",
                vec![entry(changed_mid), entry(base_facts.clone())],
            ),
            (
                "new notice subsequently dropped",
                vec![entry(more), entry(base_facts)],
            ),
        ] {
            let changed = fixture.extend(&restored, &records).await;
            fixture.check(label, &changed, &restored, Different).await;
        }
    });
}

fn transcript_requires_the_same_history_domain(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let restored = fixture
            .extend(&fixture.empty().await, &[input("run", "fixture input")])
            .await;
        fixture
            .check("same binding", &restored, &restored, Preserved)
            .await;
        let mut another_class = fixture.copy(&restored);
        another_class.header.class = "durable".into();
        fixture
            .check(
                "readable class difference",
                &another_class,
                &restored,
                Different,
            )
            .await;

        for (label, edit) in [
            (
                "different bind triple",
                (|head: &mut Head| head.triple.harness = "another-harness".into()) as fn(&mut Head),
            ),
            ("different stored incarnation", |head: &mut Head| {
                head.incarnation = random_id()
            }),
        ] {
            let changed = edit_head(&fixture, &restored, edit).await;
            fixture
                .check("valid authenticated head", &changed, &changed, Preserved)
                .await;
            fixture.check(label, &changed, &restored, Different).await;
        }

        let root = Root::new();
        let store = fixture.install(&restored, &root).await;
        crate::session::tests::history_identity::install(
            &store,
            &fixture.addr,
            &fixture.deployment,
            true,
        )
        .await;
        let replaced = fixture.export(&store).await;
        fixture
            .check(
                "replacement changes only the served identity",
                &replaced,
                &restored,
                Preserved,
            )
            .await;

        let other_root = Root::new();
        let other = LocalBackend::new(&other_root.0);
        let mut session = fixture.create(&other).await;
        session
            .append(&[input("run", "fixture input")], true)
            .await
            .unwrap();
        session.close().await.unwrap();
        let other = fixture.export(&other).await;
        fixture
            .check(
                "same address and contents, independently created",
                &other,
                &restored,
                Different,
            )
            .await;
    });
}

async fn edit_head(fixture: &Fixture, original: &Export, edit: impl FnOnce(&mut Head)) -> Export {
    let root = Root::new();
    let store = fixture.install(original, &root).await;
    let (mut head, key, version) = original
        .open_head(&fixture.addr, &fixture.deployment)
        .unwrap();
    edit(&mut head);
    store
        .write_head(
            &fixture.addr,
            &head::seal(&head, &key),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
    fixture.export(&store).await
}

fn transcript_starts_at_the_archives_ordinal_and_requires_its_earlier_links(cipher: Cipher) {
    use crate::{
        head::{EarlierPart, EarlierParts},
        session::{PartRef, PartThrough},
    };

    block_on(async {
        let fixture = Fixture::new(cipher);
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create_at_ordinal(
            &store,
            fixture.addr.clone(),
            fixture.triple.clone(),
            &fixture.deployment,
            false,
            9,
            20,
        )
        .await
        .unwrap();
        let message = input("run", "first message of this part");
        let mut placed = facts(&message, 9, "first-in-part");
        placed.tag_base = 20;
        session
            .append(
                &[started("run"), message, entry(placed), ended("run")],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();
        let archive = fixture.export(&store).await;
        let links = EarlierParts {
            parts: vec![EarlierPart {
                store: "broca".into(),
                part: PartRef {
                    locator: format!("p1.0123456789abcdef.{}", "a".repeat(64)),
                    incarnation: "b".repeat(32),
                    position: "s1.77".into(),
                    first: 1,
                    tag_before: 0,
                    through: PartThrough {
                        ordinal: 8,
                        tag_checkpoint: 20,
                        mid: "last-in-earlier-part".into(),
                    },
                },
            }],
        };
        let linked = edit_head(&fixture, &archive, |head| {
            head.earlier = Some(links.clone())
        })
        .await;
        fixture
            .check(
                "same beginning and external link",
                &linked,
                &linked,
                Preserved,
            )
            .await;
        fixture
            .check("missing earlier reference", &archive, &linked, Different)
            .await;
        let changed = edit_head(&fixture, &linked, |head| {
            head.earlier.as_mut().unwrap().parts[0].part.position = "s1.78".into();
        })
        .await;
        fixture
            .check(
                "same archive messages, changed earlier reference",
                &changed,
                &linked,
                Different,
            )
            .await;
        let changed = edit_head(&fixture, &archive, |head| {
            head.start.as_mut().unwrap().tag_before = 19
        })
        .await;
        fixture
            .check(
                "same archive messages, changed tag boundary",
                &changed,
                &archive,
                Different,
            )
            .await;
    });
}
