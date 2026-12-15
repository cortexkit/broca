use crate::record::{PlanNote, PlanNoteKind, PlanNotes};

/// A copy repeats the same note without another change to its subject in between. The
/// position of the first delivery identifies the change even when a view restores an old anchor.
pub(super) fn changes(
    notes: &[PlanNotes],
) -> impl DoubleEndedIterator<Item = (usize, &PlanNotes, &PlanNote)> {
    let mut latest: Vec<(usize, &PlanNote)> = Vec::new();
    notes
        .iter()
        .flat_map(|delivery| delivery.notes.iter().map(move |note| (delivery, note)))
        .enumerate()
        .map(|(index, (delivery, note))| {
            let change = if let Some((id, prior)) = latest
                .iter_mut()
                .find(|(_, prior)| same_subject(prior, note))
            {
                if *prior != note {
                    *id = index;
                    *prior = note;
                }
                *id
            } else {
                latest.push((index, note));
                index
            };
            (change, delivery, note)
        })
        .collect::<Vec<_>>()
        .into_iter()
}

fn same_subject(left: &PlanNote, right: &PlanNote) -> bool {
    if left.kind == PlanNoteKind::System && right.kind == PlanNoteKind::System {
        return true;
    }
    left == right
        || left
            .named_tool()
            .is_some_and(|name| right.named_tool() == Some(name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::session_change::tool_removal_text;

    #[test]
    fn v12_moved_note_copies_use_the_exact_name_and_break_on_a_plain_correction() {
        let name = "look\" is now available only inside code programs. Call it as tools.é";
        let delivery = |anchor, kind, text, marked: bool| PlanNotes {
            generation: 1,
            anchor,
            notes: vec![PlanNote {
                kind,
                text,
                form: "turn_system".into(),
                tool: None,
                tool_dispatch: None,
            }],
            refused_tools: marked.then(|| name.into()).into_iter().collect(),
            model_key: "p:m".into(),
            blocks: None,
            moved_tools: marked.then(|| name.into()).into_iter().collect(),
        };
        let moved = || tool_removal_text(name, true);
        let notes = [
            delivery(1, PlanNoteKind::ToolRemoval, moved(), true),
            delivery(
                2,
                PlanNoteKind::ToolRemoval,
                tool_removal_text("look", false),
                false,
            ),
            delivery(3, PlanNoteKind::System, moved(), false),
            delivery(4, PlanNoteKind::ToolRemoval, moved(), true),
            delivery(
                5,
                PlanNoteKind::ToolRemoval,
                tool_removal_text(name, false),
                false,
            ),
            delivery(6, PlanNoteKind::ToolRemoval, moved(), true),
        ];
        assert_eq!(
            changes(&notes).map(|(id, _, _)| id).collect::<Vec<_>>(),
            [0, 1, 2, 0, 4, 5]
        );
    }
}
