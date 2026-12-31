//! Placement cases shared by ordinary steps and answer-check queue preview.

use super::*;
use cortexkit_role_llm_runner::delivery_order::TemplateUse;

#[derive(Debug, PartialEq)]
enum StepAction<'a> {
    Expired(&'a str),
    Steer(&'a str),
    TurnSystem(&'a str, Vec<Message>),
}

fn choose<'a>(
    waiting: Vec<(&'a str, &OrderedSend)>,
    now: u64,
    system_possible: impl Fn(Option<&Message>, bool) -> bool,
) -> impl Iterator<Item = StepAction<'a>> {
    let mut operations = Operations::default();
    let conversation = Conversation::new(false);
    let mut ordered = BoundarySends::default();
    for (id, send) in &waiting {
        operations
            .apply(&Record::DeliveryOrdered(DeliveryOrdered {
                submission_id: (*id).into(),
                sent_by: None,
                order: json!(send.order),
            }))
            .unwrap();
        operations.apply(&queued(id)).unwrap();
        ordered
            .sends
            .insert((*id).into(), Arc::new((*send).clone()));
    }
    let (_, actions) = step_deliveries(
        &operations,
        &conversation,
        &ordered,
        "run",
        now,
        system_possible,
    );
    let id_of = |id: &str| {
        waiting
            .iter()
            .find(|(candidate, _)| *candidate == id)
            .unwrap()
            .0
    };
    actions
        .into_iter()
        .map(|action| match action {
            StepSend::End(end) => StepAction::Expired(id_of(&end.submission_id)),
            StepSend::Deliver(delivery) => {
                let id = id_of(&delivery.pending.submission_id);
                match delivery.mode {
                    DeliveryMode::Steer => StepAction::Steer(id),
                    DeliveryMode::TurnSystem => StepAction::TurnSystem(id, delivery.input),
                    other => panic!("unexpected delivery mode: {other:?}"),
                }
            }
        })
        .collect::<Vec<_>>()
        .into_iter()
}

fn send(modes: Vec<DeliveryMode>) -> OrderedSend {
    let template = modes
        .contains(&DeliveryMode::TurnSystem)
        .then(|| TemplateUse::new("note", "synthetic", Default::default()));
    OrderedSend {
        order: DeliveryOrder {
            modes,
            template,
            expires_at_ms: None,
            dedupe_key: None,
        },
        promoted: false,
        bound: false,
        tier_matches: true,
        input: vec![Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "note".into(),
            }],
        )],
        written_at_ms: None,
        send_id: "send".into(),
        ride_sender: "source".into(),
        notice: Notice {
            sender: "source".into(),
            template: None,
            answer_check: None,
        },
        media: Default::default(),
    }
}

#[test]
fn only_a_live_same_tier_steer_can_follow_a_system_template() {
    use DeliveryMode::{Steer, TurnSystem};
    let system = send(vec![TurnSystem]);
    let mut later = send(vec![Steer]);
    let last_only = |_: Option<&Message>, followed: bool| !followed;
    later.order.expires_at_ms = Some(10);
    let queue = || vec![("note", &system), ("later", &later)];
    assert!(matches!(
        choose(queue(), 9, last_only).collect::<Vec<_>>().as_slice(),
        [StepAction::Steer("later")]
    ));
    assert!(matches!(
        choose(queue(), 10, last_only)
            .collect::<Vec<_>>()
            .as_slice(),
        [
            StepAction::TurnSystem("note", _),
            StepAction::Expired("later")
        ]
    ));
    later.tier_matches = false;
    assert!(matches!(
        choose(vec![("note", &system), ("later", &later)], 9, last_only)
            .collect::<Vec<_>>()
            .as_slice(),
        [StepAction::TurnSystem("note", _)]
    ));
}

#[test]
fn placement_uses_the_previous_delivery_and_ignores_sends_that_cannot_join() {
    use DeliveryMode::{IdleStart, Steer, ToolResult, TurnSystem};
    let after_user = |previous: Option<&Message>, _: bool| {
        previous.is_some_and(|message| message.role == Role::User)
    };
    let steer = send(vec![Steer]);
    let system = send(vec![TurnSystem]);
    let waiting = send(vec![ToolResult, IdleStart]);
    let promoted = OrderedSend {
        order: broca_core::delivery_order::promoted_order(),
        ..send(vec![IdleStart])
    };
    let queue = vec![("waiting", &waiting), ("note", &system)];
    assert!(choose(queue, 10, after_user).next().is_none());
    let queue = vec![
        ("first", &steer),
        ("waiting", &waiting),
        ("note", &system),
        ("blocked", &system),
        ("promoted", &promoted),
    ];
    let actions = choose(queue, 10, after_user).collect::<Vec<_>>();
    let [StepAction::Steer("first"), StepAction::TurnSystem("note", input), StepAction::Steer("promoted")] =
        actions.as_slice()
    else {
        panic!("a turn-scoped template must follow a user message on this route");
    };
    assert_eq!(input.len(), 1);
    assert!(input[0].turn_system);
    assert_eq!(input[0].role, Role::System);
    assert_eq!(system.input[0].role, Role::User);
}
