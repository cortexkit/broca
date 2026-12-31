use super::{AccountNames, LazyPublisher, Link, NatsConnector};
use async_nats::{Event, Message, ServerError};
use cortexkit_bus_nats::NatsConnectionEvent;
use futures::{Stream, StreamExt};
use serde::Deserialize;
use std::{
    collections::VecDeque,
    pin::Pin,
    sync::{Arc, Weak},
};
use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;

pub(super) type LiveMessages = Pin<Box<dyn Stream<Item = Message> + Send>>;

pub(super) fn subject(account: &AccountNames) -> Result<String, cortexkit_bus_naming::NamingError> {
    account.live_subject("striatum", "preferences_changed", 1)
}

pub(super) fn subscription_denied(event: &NatsConnectionEvent<'_>, subject: &str) -> bool {
    // Core NATS reports a denied subscription asynchronously, not from Client::subscribe.
    // Keep this optional grant out of the publisher's diagnostic log, which prints subjects.
    let NatsConnectionEvent::Event(Event::ServerError(ServerError::Other(reason))) = event else {
        return false;
    };
    reason
        .strip_prefix("Permissions Violation for Subscription to \"")
        .and_then(|reason| reason.strip_suffix('"'))
        == Some(subject)
}

impl NatsConnector {
    /// Run the live routing hint reader on the links opened by the shared bus publisher.
    pub fn spawn_routing_hints(
        self: &Arc<Self>,
        stop: CancellationToken,
        hint: impl Fn() + Send + Sync + 'static,
    ) -> JoinHandle<()> {
        let connector = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.cancelled() => (),
                _ = connector.follow_routing_hints(hint) => (),
            }
        })
    }

    async fn follow_routing_hints(&self, hint: impl Fn() + Send + Sync) {
        let mut publishers = self.publisher_changed.subscribe();
        let mut recent = RecentRevisions::default();
        loop {
            let publisher = {
                let shared = self.publisher.lock().await;
                // The publisher and its change notification are updated under the same lock.
                drop(publishers.borrow_and_update());
                shared.clone()
            };
            let changed = if let Some(publisher) = publisher {
                tokio::select! {
                    biased;
                    changed = publishers.changed() => changed,
                    () = read_publisher(&publisher, &mut recent, &hint) => publishers.changed().await,
                }
            } else {
                publishers.changed().await
            };
            if changed.is_err() {
                return;
            }
        }
    }
}

async fn read_publisher(publisher: &LazyPublisher, recent: &mut RecentRevisions, hint: &impl Fn()) {
    let Ok(subject) = subject(&publisher.account) else {
        return;
    };
    let mut links = publisher.live_link.subscribe();
    loop {
        let link = links
            .borrow_and_update()
            .as_ref()
            .and_then(|link| link.upgrade());
        let changed = if let Some(link) = link.filter(|link| !link.closed()) {
            read_link(link, &subject, &mut links, recent, hint).await
        } else {
            links.changed().await
        };
        if changed.is_err() {
            return;
        }
    }
}

async fn read_link(
    link: Arc<dyn Link>,
    subject: &str,
    links: &mut watch::Receiver<Option<Weak<dyn Link>>>,
    recent: &mut RecentRevisions,
    hint: &impl Fn(),
) -> Result<(), watch::error::RecvError> {
    let replaced = links.changed();
    tokio::pin!(replaced);
    let attachment = tokio::select! {
        biased;
        changed = &mut replaced => return changed,
        attachment = link.attach_live(subject) => attachment,
    };
    drop(link);
    if let Ok(mut messages) = attachment {
        while let Some(message) = tokio::select! {
            biased;
            changed = &mut replaced => return changed,
            message = messages.next() => message,
        } {
            if message.subject.as_str() == subject
                && revision(&message.payload).is_some_and(|revision| recent.insert(revision))
            {
                hint();
            }
        }
    }
    // A refusal or an ended stream costs hints, not another attachment on this link.
    replaced.await
}

type Revision = [u8; 32];

fn revision(payload: &[u8]) -> Option<Revision> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Body {
        revision: String,
    }

    // Serde also accepts positional arrays for structs; only a JSON object is a hint.
    if payload.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return None;
    }
    let body: Body = serde_json::from_slice(payload).ok()?;
    let revision: Revision = body.revision.into_bytes().try_into().ok()?;
    revision
        .iter()
        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        .then_some(revision)
}

const RECENT_REVISIONS: usize = 64;

#[derive(Default)]
struct RecentRevisions(VecDeque<Revision>);

impl RecentRevisions {
    fn insert(&mut self, revision: Revision) -> bool {
        // The small FIFO is a set of first-seen revisions, not a cursor or a replay log.
        if self.0.contains(&revision) {
            return false;
        }
        if self.0.len() == RECENT_REVISIONS {
            self.0.pop_front();
        }
        self.0.push_back(revision);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_hints_have_a_live_grant_but_no_history() {
        use cortexkit_bus_naming::{live_hint_subscriptions, may_fetch_event_body};
        let account = AccountNames::derive("box_test").unwrap();
        let grants = live_hint_subscriptions(&account, "broca").unwrap();
        assert!(grants.contains(&subject(&account).unwrap()));
        assert!(!may_fetch_event_body(
            "broca",
            "event.striatum.preferences_changed.v1"
        ));
    }

    #[test]
    fn deduplication_evicts_the_oldest_revision_at_capacity() {
        let mut recent = RecentRevisions::default();
        let oldest = [b'0'; 32];
        assert!(recent.insert(oldest));
        for i in 1..=RECENT_REVISIONS {
            let revision = revision(format!("{{\"revision\":\"{i:032x}\"}}").as_bytes()).unwrap();
            assert!(recent.insert(revision));
            assert!(!recent.insert(revision));
        }
        assert!(recent.insert(oldest));
        assert_eq!(recent.0.len(), RECENT_REVISIONS);
    }

    #[test]
    fn only_permission_denial_for_the_hint_subscription_is_silent() {
        let subject = "ck.box_test.live.striatum.preferences_changed.v1";
        for (error, silent) in [
            (
                format!(r#"Permissions Violation for Subscription to "{subject}""#),
                true,
            ),
            (
                format!(r#"Permissions Violation for Publish to "{subject}""#),
                false,
            ),
            (
                format!(r#"Permissions Violation for Subscription to "{subject}.extra""#),
                false,
            ),
        ] {
            let event = Event::ServerError(ServerError::Other(error));
            assert_eq!(
                subscription_denied(&NatsConnectionEvent::Event(&event), subject),
                silent
            );
        }
    }
}
