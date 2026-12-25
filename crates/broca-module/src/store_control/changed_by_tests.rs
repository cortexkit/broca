//! The live events of a message that modules changed name them, as its stored entry does.

use super::*;
use broca_session_store::synthetic::{Runs, Shape};

#[test]
fn both_events_of_a_changed_message_name_who_changed_it() {
    let events = |changed_by: &[&str]| {
        let mut runs = Runs::new(&Shape::production(0), 0);
        let mut records: Vec<Record> = runs.start("r1").concat();
        records.extend(runs.finish("r1", 1).concat());
        let first = records.iter_mut().find_map(|record| match record {
            Record::EntryFacts(facts) => Some(Arc::make_mut(facts)),
            _ => None,
        });
        first.unwrap().changed_by = changed_by.iter().map(|id| id.to_string()).collect();
        let mut control = StoreControl::default();
        let units = records.iter().enumerate().flat_map(|(at, record)| {
            let units = control.project(at as u64 + 1, record, records.get(at + 1));
            units.unwrap()
        });
        let events = units.filter_map(|unit| unit.event);
        let events = events.filter_map(|event| match event {
            LiveEvent::MessageStarted(event) => Some(("started", event)),
            LiveEvent::MessageFinished(event) => Some(("finished", event)),
            _ => None,
        });
        events.collect::<Vec<_>>()
    };
    for modules in [&["hide-phones"][..], &["hide-phones", "translate"], &[]] {
        let events = events(modules);
        // The person's message comes first, and the reply after it was changed by nobody.
        assert_eq!((events[0].0, events[1].0), ("started", "finished"));
        assert_eq!(events[0].1.mid, events[1].1.mid);
        assert_eq!(events[0].1.changed_by, modules);
        assert_eq!(events[1].1.changed_by, modules);
        assert!(events.len() > 2);
        assert!(events[2..]
            .iter()
            .all(|(_, event)| event.changed_by.is_empty()));
    }
}
