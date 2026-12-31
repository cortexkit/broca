use std::cell::RefCell;

use super::layout::Rename;
use super::*;

mod cuts;
mod dispositions;
mod refusal;
mod rig;
mod staged_command;
mod staged_exclusion;
mod staged_retry;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Cut {
    Undoing,
    BeforeRename(Rename),
    AfterRename(Rename),
    MarkerRemoved,
    Undone,
}

type Observer = Box<dyn FnMut(Cut, Option<&Path>) -> CheckResult<()>>;
thread_local! {
    static OBSERVER: RefCell<Option<Observer>> = const { RefCell::new(None) };
}

struct Clear;
impl Drop for Clear {
    fn drop(&mut self) {
        OBSERVER.take();
    }
}

fn observe(observer: impl FnMut(Cut, Option<&Path>) -> CheckResult<()> + 'static) -> Clear {
    assert!(OBSERVER.replace(Some(Box::new(observer))).is_none());
    Clear
}

pub(super) fn at(cut: Cut) -> CheckResult<()> {
    use Rename::*;
    super::super::transaction_tests::at(match cut {
        Cut::Undoing => "after undoing receipt",
        Cut::BeforeRename(TakeBack) => "before taking back",
        Cut::AfterRename(TakeBack) => "after taking back",
        Cut::BeforeRename(ReturnPrevious) => "before returning original",
        Cut::AfterRename(ReturnPrevious) => "after returning original",
        Cut::MarkerRemoved => "after undo marker removal",
        Cut::Undone => "after undone receipt",
    })?;
    OBSERVER.with_borrow_mut(|observer| observer.as_mut().map_or(Ok(()), |call| call(cut, None)))
}

pub(super) fn before_rename(rename: Rename, source: &Path) -> CheckResult<()> {
    super::super::transaction_tests::at(match rename {
        Rename::TakeBack => "before taking back",
        Rename::ReturnPrevious => "before returning original",
    })?;
    OBSERVER.with_borrow_mut(|observer| {
        observer
            .as_mut()
            .map_or(Ok(()), |call| call(Cut::BeforeRename(rename), Some(source)))
    })
}
