use std::cell::RefCell;

use super::Write;

type Hook = (Write, Box<dyn FnOnce()>);

thread_local! {
    static BEFORE_SQL: RefCell<Option<Hook>> = const { RefCell::new(None) };
}

pub(crate) fn before_next_write(write: Write, hook: impl FnOnce() + 'static) {
    BEFORE_SQL.with(|slot| {
        assert!(slot.replace(Some((write, Box::new(hook)))).is_none());
    });
}

pub(super) fn before_sql(write: Write) {
    let hook = BEFORE_SQL.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.as_ref().is_some_and(|(point, _)| *point == write) {
            slot.take()
        } else {
            None
        }
    });
    if let Some((_, hook)) = hook {
        hook();
    }
}
