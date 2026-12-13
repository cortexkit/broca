//! What a subscriber's stream carries of block order (llm-runner's `block_order`).
//!
//! A subscriber that didn't opt in reads the plain display lane, which carries no announcement:
//! its frames are what they were before announcements existed, and a `tool_started` the control
//! projection ordered goes out without its `order`. A subscriber that opted in reads the ordered
//! display lane: the announcements, and each delta of an announced block with that block's
//! `order` (its `part`, the block's stored position). A `tool_started` keeps the order the control
//! projection gave it.

use std::collections::{BTreeSet, VecDeque};

use broca_module::fanout::Delivery;
use broca_protocol::display::DisplayEvent;
use cortexkit_role_llm_runner::live::LiveEvent;

/// How many of the latest announced messages a stream remembers. A display reset withdraws every
/// announcement, and a step streams one message, so a stream only ever needs its last few.
const REMEMBERED: usize = 64;

/// One subscriber's block-order state: the blocks announced on its stream since its last display
/// reset, by message.
pub(super) struct BlockOrders {
    opted_in: bool,
    announced: VecDeque<(String, BTreeSet<u32>)>,
}

/// What to do with one delivery.
pub(super) enum Admit {
    /// Leave it out of the stream: an announcement for a subscriber that didn't opt in.
    Skip,
    /// Send it, a display delta with `order` when it is given.
    Send { order: Option<u32> },
}

impl BlockOrders {
    pub(super) fn new(opted_in: bool) -> Self {
        Self {
            opted_in,
            announced: VecDeque::new(),
        }
    }

    /// Notes what `delivery` says of block order, leaves a `tool_started`'s `order` out for a
    /// subscriber that didn't opt in, and says how to send the delivery.
    pub(super) fn admit(&mut self, delivery: &mut Delivery) -> Admit {
        match delivery {
            Delivery::Display(event) => match event.as_ref() {
                DisplayEvent::BlockStarted { .. } if !self.opted_in => Admit::Skip,
                DisplayEvent::BlockStarted {
                    mid: Some(mid),
                    order,
                    ..
                } => {
                    let order = *order;
                    self.blocks(mid).insert(order);
                    Admit::Send { order: None }
                }
                DisplayEvent::DisplayReset => {
                    self.announced.clear();
                    Admit::Send { order: None }
                }
                // A delta carries its block's order only once the block was announced on this
                // stream: an unordered message's deltas carry none.
                event if self.opted_in && event.delta().is_some() => Admit::Send {
                    order: event.mid().zip(event.part()).and_then(|(mid, part)| {
                        let part = u32::try_from(part).ok()?;
                        self.announced
                            .iter()
                            .any(|(announced, blocks)| announced == mid && blocks.contains(&part))
                            .then_some(part)
                    }),
                },
                _ => Admit::Send { order: None },
            },
            Delivery::Control(frame) if !self.opted_in => {
                if matches!(&frame.2, Some(LiveEvent::ToolStarted(started)) if started.order.is_some())
                {
                    if let Some(LiveEvent::ToolStarted(started)) =
                        &mut std::sync::Arc::make_mut(frame).2
                    {
                        started.order = None;
                    }
                }
                Admit::Send { order: None }
            }
            _ => Admit::Send { order: None },
        }
    }

    fn blocks(&mut self, mid: &str) -> &mut BTreeSet<u32> {
        match self
            .announced
            .iter()
            .position(|(announced, _)| announced == mid)
        {
            Some(index) => &mut self.announced[index].1,
            None => {
                if self.announced.len() == REMEMBERED {
                    self.announced.pop_front();
                }
                self.announced.push_back((mid.to_owned(), BTreeSet::new()));
                &mut self.announced.back_mut().expect("just pushed").1
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn start(order: u32) -> Delivery {
        Delivery::Display(Arc::new(DisplayEvent::BlockStarted {
            mid: Some("m1".into()),
            order,
            kind: "text".into(),
            tool_call_id: None,
            name: None,
        }))
    }

    fn text(part: u64) -> Delivery {
        Delivery::Display(Arc::new(DisplayEvent::TextDelta {
            mid: Some("m1".into()),
            part: Some(part),
            message_id: broca_protocol::MessageId("m".into()),
            tool_call_id: None,
            delta: "x".into(),
        }))
    }

    fn order(orders: &mut BlockOrders, mut delivery: Delivery) -> Option<u32> {
        match orders.admit(&mut delivery) {
            Admit::Send { order } => order,
            Admit::Skip => panic!("a delta is always sent"),
        }
    }

    /// A delta carries its block's order only when that block was announced on this stream
    /// since its last reset: another block of the message being announced isn't enough, and a
    /// reset withdraws every announcement.
    #[test]
    fn a_delta_is_ordered_only_after_its_own_announcement() {
        let mut orders = BlockOrders::new(true);
        orders.admit(&mut start(0));
        assert_eq!(order(&mut orders, text(0)), Some(0));
        assert_eq!(order(&mut orders, text(1)), None);
        orders.admit(&mut Delivery::Display(Arc::new(DisplayEvent::DisplayReset)));
        assert_eq!(order(&mut orders, text(0)), None);
    }

    /// A subscriber that didn't opt in gets no announcement and no order.
    #[test]
    fn a_plain_subscriber_gets_no_announcement_and_no_order() {
        let mut orders = BlockOrders::new(false);
        assert!(matches!(orders.admit(&mut start(0)), Admit::Skip));
        assert_eq!(order(&mut orders, text(0)), None);
    }
}
