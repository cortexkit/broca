//! Generated chats: long tool turns, signed reasoning, pictures, delivered texts and chats that
//! enrolled, under views whose cut goes back, stays, disappears and goes forward again.

use broca_session_store::record::{PlanNote, PlanNoteKind, PlanNotes};

use super::*;

/// A sequence of choices drawn from a seed.
pub(super) struct Picks(pub(super) u64);

impl Picks {
    pub(super) fn below(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) as usize % bound.max(1)
    }
}

/// What the generated chats went through, so a test can check that it compared the
/// intended cases.
#[derive(Debug, Default)]
struct Happened {
    requests: usize,
    /// Notices with a token count that covers the plan notes.
    counted: usize,
    rebuilt: usize,
    back: usize,
    gone: usize,
    stayed: usize,
    forward: usize,
    /// Requests that sent sealed messages again, with a tool's results, a picture, a delivered
    /// text, a repetition warning, or a message a seal removed something from among them.
    again: usize,
    results: usize,
    pictures: usize,
    delivered: usize,
    warnings: usize,
    pruned: usize,
    /// Requests that sent a plan note anchored at a sealed message.
    notes: usize,
    /// Requests that sent part of a sealed run again whose earlier steps stayed cut.
    split: usize,
    moved_cutoffs: usize,
    enrolled: usize,
    refused: usize,
}

fn picture(name: usize) -> Value {
    json!({"type": "media", "kind": "image", "mime": "image/png", "byte_size": 10 + name,
        "sha256": format!("{name:064}"), "width": 8, "height": 8})
}

/// A text delivered with the result of `call`.
fn ride(run: &str, call: &str) -> Record {
    Record::ResultAppend(ResultAppend {
        run_id: run.into(),
        tool_call_id: ToolCallId(call.into()),
        text: format!("a note with {call}"),
        notice: Some(Notice {
            sender: "reminders".into(),
            template: None,
            answer_check: None,
        }),
        written_at_ms: Some(1_000),
        send_id: Some(format!("note-{call}")),
        ride: Some(RideEnvelope {
            named_speaker: None,
            call_key: format!("key-{call}"),
            sender: "reminders".into(),
            forms: vec!["tool_result".into()],
            form: RideForm::Append,
            speaks_for: None,
        }),
    })
}

pub(super) fn plan_note(generation: u64, anchor: u64) -> Record {
    Record::PlanNotes(PlanNotes {
        generation,
        anchor,
        blocks: Some(true),
        moved_tools: Vec::new(),
        model_key: "stub:m".into(),
        refused_tools: Vec::new(),
        notes: vec![PlanNote {
            kind: PlanNoteKind::System,
            text: format!("The plan changed at {generation}."),
            form: "system_message".into(),
            tool: None,
            tool_dispatch: None,
        }],
    })
}

/// The steps of run `run`: mostly a few tool calls, sometimes the same one many times over, each
/// after signed thinking when the model `signs`. A run sometimes ends with its last tool's result.
fn steps(run: &str, signs: bool, picks: &mut Picks) -> Steps {
    let count = [0, 1, 2, 3, 7][picks.below(5)];
    let same = picks.below(4) > 0;
    let answers = count == 0 || picks.below(3) > 0;
    (0..count + usize::from(answers))
        .map(|step| {
            let name = format!("{run}-{step}");
            let mut content = Vec::new();
            if picks.below(3) > 0 {
                content.push(thinking(&name, signs));
            }
            if signs && picks.below(5) == 0 {
                content.push(ContentBlock::RedactedReasoning {
                    data: format!("hidden-{name}").into(),
                    provider_format: None,
                });
            }
            if step == count {
                content.push(text(format!("done {name}")));
            } else {
                let path = if same {
                    "src/same.rs".into()
                } else {
                    name.clone()
                };
                content.push(call(&name, &path));
                if picks.below(4) == 0 {
                    content.push(call(&format!("{name}-b"), "src/other.rs"));
                }
            }
            Step(content)
        })
        .collect()
}

/// The edits of the next view: a cut somewhere around the one before it, or none, and a few
/// messages dropped, trimmed or introduced after it. With `sealed_through`, a cut after that
/// message falls before a run's first message. The repetition counters that a cut inside a run
/// keeps leave out a call made only once before it, so under the rules that also warn of cycles
/// such a chat warns one call later than one that never sealed.
fn next_view(
    entries: &[Entry],
    last_cut: Option<u64>,
    sealed_through: Option<u64>,
    picks: &mut Picks,
    happened: &mut Happened,
) -> Vec<Does> {
    let newest = entries.last().unwrap().ordinal;
    let cuttable: Vec<u64> = (1..newest)
        .filter(|ordinal| {
            // Behind a whole turn, or in front of a run's first message.
            let next = &entries[*ordinal as usize];
            let starts_run = next.role == cortexkit_role_compaction::read::Role::User;
            let sealed = sealed_through.is_none_or(|through| *ordinal <= through);
            !next.parts.is_empty() && (sealed || starts_run)
        })
        .collect();
    let before = last_cut.unwrap_or(0);
    let (earlier, later): (Vec<u64>, Vec<u64>) = cuttable
        .iter()
        .copied()
        .filter(|cut| *cut != before)
        .partition(|cut| *cut < before);
    let cut = match picks.below(6) {
        0 | 1 if !earlier.is_empty() => {
            happened.back += 1;
            Some(earlier[picks.below(earlier.len())])
        }
        2 => {
            happened.stayed += 1;
            last_cut
        }
        3 if last_cut.is_some() => {
            happened.gone += 1;
            None
        }
        _ if !later.is_empty() => {
            happened.forward += 1;
            // Rarely the newest messages, so that there is something to bring back.
            Some(later[picks.below(later.len())])
        }
        _ => last_cut,
    };
    let mut does: Vec<Does> = cut.into_iter().map(Does::Cut).collect();
    let kept: Vec<&Entry> = entries
        .iter()
        .filter(|entry| entry.ordinal > cut.unwrap_or(0) && !entry.parts.is_empty())
        .collect();
    let mut touched = Vec::new();
    for _ in 0..picks.below(3) {
        let entry = kept[picks.below(kept.len())];
        if touched.contains(&entry.ordinal) || entry.ordinal + 2 >= newest {
            continue;
        }
        touched.push(entry.ordinal);
        let calls = entry.parts.iter().any(|part| {
            matches!(
                part.body,
                cortexkit_role_compaction::part::PartBody::Tool(_)
            )
        });
        does.push(match picks.below(3) {
            0 if calls => Does::Trim(entry.ordinal),
            1 => Does::InsertBefore(entry.ordinal),
            _ => Does::Drop(entry.ordinal),
        });
    }
    does
}

/// Where the cutoff of signed reasoning has to stand: it moves when a view in force brings back a
/// message that lost something above it, then to the newest reply written so far.
fn due(
    binds: bool,
    floor: Option<u64>,
    cut: Option<u64>,
    pruned: &[u64],
    entries: &[Entry],
) -> Option<u64> {
    let above = floor.unwrap_or(0).max(cut.unwrap_or(0));
    if !binds || !pruned.iter().any(|ordinal| *ordinal > above) {
        return floor;
    }
    entries
        .iter()
        .rev()
        .find(|entry| {
            entry.role == cortexkit_role_compaction::read::Role::Assistant
                && !entry.parts.is_empty()
        })
        .map(|entry| entry.ordinal)
}

async fn compare(seed: u64, binds: bool, happened: &mut Happened) {
    let mut picks = Picks(seed);
    let mut config = anthropic(binds);
    let enrolls = seed.is_multiple_of(3);
    // Half of the chats warn of repeated calls by the first rules.
    let cycles = seed.is_multiple_of(2);
    if !cycles {
        crate::repetition::remove_warning_rules(&mut config);
    }
    let mut chats = [
        Chat::new(true, &config, enrolls).await,
        Chat::new(false, &config, enrolls).await,
    ];
    let mut floor = None;
    let mut cut = None;
    let mut earlier: Vec<(Does, u64)> = Vec::new();
    let mut version = 0;
    for round in 0..14 {
        let run = format!("r{round}");
        let contract = !enrolls || round >= 2;
        let mut input = Vec::new();
        if !contract {
            input.push(
                json!({"role": "system", "content": [{"type": "text", "text": "Old rules."}]}),
            );
            happened.enrolled += 1;
        }
        let mut content = vec![json!({"type": "text", "text": format!("task {run}")})];
        if picks.below(3) == 0 {
            content.push(picture(round));
        }
        input.push(json!({"role": "user", "content": content}));
        if contract && round > 2 && picks.below(3) > 0 {
            let entries = chats[1].entries().await;
            let through = cycles.then(|| chats[0].window_start() - 1);
            let mut does = next_view(&entries, cut, through, &mut picks, happened);
            version += 1;
            if binds {
                with_signed_dropped(&chats, floor, &mut does, version, &earlier).await;
            }
            let was = chats[0].applied().await;
            for chat in &mut chats {
                let view = chat.view(version, &does, &earlier).await;
                chat.accept(view).await;
            }
            let steps = steps(&run, true, &mut picks);
            let next = does.iter().find_map(|does| match does {
                Does::Cut(ordinal) => Some(*ordinal),
                _ => None,
            });
            sent(
                seed, binds, &mut chats, &run, input, steps, next, &mut floor, happened,
            )
            .await;
            if chats[0].applied().await == Some(version) {
                cut = next;
                let since = |does: &Does| {
                    let kept = earlier.iter().find(|(earlier, _)| earlier == does);
                    kept.map_or(version, |(_, since)| *since)
                };
                earlier = does
                    .iter()
                    .map(|does| (does.clone(), since(does)))
                    .collect();
            } else {
                assert_eq!(chats[0].applied().await, was);
                happened.refused += 1;
            }
        } else {
            let steps = steps(&run, contract, &mut picks);
            if contract {
                sent(
                    seed, binds, &mut chats, &run, input, steps, cut, &mut floor, happened,
                )
                .await;
            } else {
                for chat in &mut chats {
                    chat.run_as(&run, input.clone(), steps.clone(), "m", false)
                        .await;
                }
            }
        }
        // A note about a change of the plan, delivered after the run's input. Not for a model that
        // binds signatures: a view that shows such a note again is refused over a reply after it
        // that still holds its signature, which only the chat that never sealed does.
        if contract && !binds && picks.below(4) == 0 {
            let anchor = chats[1].session.conversation.episodes.last().unwrap().start;
            for chat in &mut chats {
                chat.append(plan_note(round as u64, anchor)).await;
            }
        }
        // A text delivered with one of the calls the chat ends with.
        let entries = chats[1].entries().await;
        let calls: Vec<String> = entries
            .iter()
            .rev()
            .nth(1)
            .filter(|_| entries.last().is_some_and(|entry| entry.parts.is_empty()))
            .into_iter()
            .flat_map(|entry| &entry.parts)
            .filter_map(|part| match &part.body {
                cortexkit_role_compaction::part::PartBody::Tool(tool) => Some(tool.call_id.clone()),
                _ => None,
            })
            .collect();
        if contract && !calls.is_empty() {
            let call = &calls[picks.below(calls.len())];
            for chat in &mut chats {
                chat.append(ride(&run, call)).await;
            }
        }
    }
}

/// Runs `run` in both chats and compares each request, its preview and its rebuild.
#[allow(clippy::too_many_arguments)]
async fn sent(
    seed: u64,
    binds: bool,
    chats: &mut [Chat; 2],
    run: &str,
    input: Vec<Value>,
    steps: Steps,
    cut: Option<u64>,
    floor: &mut Option<u64>,
    happened: &mut Happened,
) {
    let context = format!("seed {seed}, binds {binds}, {run}");
    let entries = chats[1].entries().await;
    let accepted = chats[0].operations_view();
    let inputs = input.len();
    let mut previews = Vec::new();
    if chats[0].session.operations.on_contract() {
        for chat in chats.iter() {
            let (opts, _, _) =
                crate::run::next_history_request(&chat.session, &chat.parts, &bind(), None, None)
                    .await
                    .unwrap();
            previews.push(opts);
        }
    }
    let config = chats[0].config.clone();
    let before = chats[0].applied().await;
    let mut requests = Vec::new();
    for chat in chats.iter_mut() {
        requests.push(chat.run(run, input.clone(), steps.clone()).await);
    }
    let applied = chats[0].applied().await;
    assert_eq!(
        applied,
        chats[1].applied().await,
        "{context}: the view applied"
    );
    let cut = if applied == accepted || applied != before {
        cut
    } else {
        chats[1].cut().await
    };
    let pruned = chats[0].pruned().await;
    let window = chats[0].window_start();
    let moved = due(binds, *floor, cut, &pruned, &entries);
    happened.moved_cutoffs += usize::from(moved != *floor);
    *floor = moved;
    // What the provider is told about the size of the next request.
    let mut told = [0, 1].map(|chat: usize| {
        let notices = std::mem::take(&mut *chats[chat].plane.notices.lock().unwrap());
        notices
            .into_iter()
            .filter_map(|notice| {
                let mut conditions = notice.get("conditions")?.clone();
                conditions.as_object_mut()?.remove("signed_floor");
                Some(conditions)
            })
            .collect::<Vec<_>>()
    });
    // The chat that never seals lets go of what a cut hides in its window, and gives no count for
    // a notice sent before that is read back.
    let [sealed, whole] = &mut told;
    for (sealed, whole) in sealed.iter_mut().zip(whole.iter()) {
        if whole.get("system_tokens").is_none() {
            sealed.as_object_mut().unwrap().remove("system_tokens");
        } else {
            happened.counted += 1;
        }
    }
    assert_eq!(sealed, whole, "{context}: notices");
    let [got, want] = &requests[..] else {
        unreachable!()
    };
    assert_eq!(got.len(), want.len(), "{context}");
    let context = format!("{context}, cut {cut:?}, window {window}, pruned {pruned:?}");
    for (step, (got, want)) in got.iter().zip(want).enumerate() {
        let versions = [got, want].map(|opts| opts.applied_view_version);
        let context = format!("{context}, step {} under {versions:?}", step + 1);
        same_request(&context, &config, got, want, &pruned, *floor);
        happened.count(got, want, window, &pruned, &entries);
    }
    if let [got_preview, want_preview] = &previews[..] {
        let context = format!("{context}, preview");
        same_request(
            &context,
            &config,
            got_preview,
            want_preview,
            &pruned,
            *floor,
        );
        let sent = got[0].prompt.len() - inputs;
        same_messages(&context, &got_preview.prompt, &got[0].prompt[..sent]);
    }
    for (step, got) in got.iter().enumerate() {
        let context = format!("{context}, step {} rebuilt", step + 1);
        let Some(rebuilt) = chats[0].rebuilt(run, step as u64 + 1).await else {
            continue;
        };
        happened.rebuilt += 1;
        same_messages(&context, &rebuilt.prompt, &got.prompt);
        let floors = [&rebuilt, got].map(|opts| opts.render_episodes.signed_floor);
        assert_eq!(floors[0], floors[1], "{context}");
        assert_eq!(body(&config, &rebuilt), body(&config, got), "{context}");
    }
}

impl Chat {
    fn operations_view(&self) -> Option<u64> {
        let accepted = self.session.operations.view_accepted.as_ref();
        accepted.map(|view| view.version)
    }

    /// Where the applied view cuts.
    async fn cut(&self) -> Option<u64> {
        let state = self.views.state.lock().await;
        let through = views::cut_through(state.applied()?)?.to_owned();
        drop(state);
        self.session.find_message(&through).await.unwrap()
    }

    /// The request of `step` of `run`, rebuilt from the log the step ran in, as the store actor
    /// rebuilds it. `None` for a step in the chat's first log, where nothing was sealed yet: a
    /// rebuild there doesn't know the repetition counters of a run the step's own view cut.
    pub(super) async fn rebuilt(&self, run: &str, step: u64) -> Option<CallOptions> {
        let stored = self.session.stored_records(self.backend);
        let last = self.session.next_seq() - 1;
        let records = stored.records_between(1, last).await.unwrap();
        let (started, _) = records
            .iter()
            .rfind(|(_, record)| {
                matches!(record, Record::StepStart(start)
                    if start.run_id == run && start.step_id == step)
            })
            .unwrap();
        let log = stored.from_log_holding(*started, last).await.unwrap();
        if log.checkpoint.covers_through == 0 {
            return None;
        }
        let rebuilt = crate::recorded_request::rebuild_at(
            &self.session,
            &log.records,
            &self.parts,
            &bind(),
            run,
            Some(step),
            Through::Request,
            Some(Box::new(log.checkpoint)),
        )
        .await
        .unwrap();
        Some(rebuilt.opts)
    }
}

impl Happened {
    fn count(
        &mut self,
        got: &CallOptions,
        want: &CallOptions,
        window: u64,
        pruned: &[u64],
        entries: &[Entry],
    ) {
        self.requests += 1;
        let again: Vec<&Message> = got
            .prompt
            .iter()
            .filter(|message| {
                message
                    .ordinal
                    .is_some_and(|position| position + 1 < window)
            })
            .collect();
        if again.is_empty() {
            return;
        }
        let _ = (want, entries);
        self.again += 1;
        let blocks = || again.iter().flat_map(|message| &message.content);
        let shown = again
            .iter()
            .map(|message| serde_json::to_string(&message.content).unwrap())
            .collect::<String>();
        self.results +=
            usize::from(blocks().any(|block| matches!(block, ContentBlock::ToolResult(_))));
        self.pictures += usize::from(blocks().any(|block| matches!(block, ContentBlock::Media(_))));
        self.delivered += usize::from(shown.contains("a note with"));
        // A note has no position of its own and follows the message it was delivered after.
        let sealed_note = got.prompt.windows(2).any(|pair| {
            pair[0]
                .ordinal
                .is_some_and(|position| position + 1 < window)
                && serde_json::to_string(&pair[1].content)
                    .unwrap()
                    .contains("The plan changed")
        });
        self.notes += usize::from(sealed_note);
        self.warnings += usize::from(shown.contains("Tool repetition guidance"));
        self.pruned += usize::from(
            again
                .iter()
                .any(|message| pruned.contains(&(message.ordinal.unwrap() + 1))),
        );
        self.split += usize::from(again[0].role == Role::Assistant);
    }
}

async fn compared(binds: bool) {
    let mut happened = Happened::default();
    for seed in 0..10 {
        Box::pin(compare(seed, binds, &mut happened)).await;
    }
    let least = [
        happened.back,
        happened.gone,
        happened.stayed,
        happened.forward,
        happened.results,
        happened.pictures,
        happened.delivered,
        happened.warnings,
        happened.pruned,
        happened.split,
        happened.enrolled,
        happened.counted,
        happened.rebuilt,
    ];
    assert!(least.iter().all(|count| *count >= 3), "{happened:?}");
    assert_eq!(happened.notes > 3, !binds, "{happened:?}");
    assert_eq!(happened.moved_cutoffs > 3, binds, "{happened:?}");
}

/// A model that keeps every signature whatever came before it.
#[tokio::test]
async fn sealed_and_never_sealed_chats_send_the_same_requests() {
    Box::pin(compared(false)).await;
}

/// A model that binds each signature to the history before it.
#[tokio::test]
async fn sealed_and_never_sealed_chats_send_the_same_requests_to_a_binding_model() {
    Box::pin(compared(true)).await;
}
