use broca_protocol::RichUiStamp;

type ReleaseFrames = Box<dyn FnOnce(Option<Option<RichUiStamp>>) + Send>;

/// A pending step's live frames cannot pass its plan decision. Abandoning the step releases
/// them without announcing a new stamp; a committed apply can announce one explicitly.
pub struct StepFrameHold(Option<ReleaseFrames>);

impl StepFrameHold {
    /// `release` runs synchronously, including on an error path's drop. It must not await,
    /// perform I/O or panic.
    pub fn new(release: impl FnOnce(Option<Option<RichUiStamp>>) + Send + 'static) -> Self {
        Self(Some(Box::new(release)))
    }

    /// A recovered step already has a durable stamp, even if its resend does not reach the
    /// provider. Announce it whenever this hold releases the recovered step's frames.
    pub fn with_durable_stamp(self, stamp: Option<Option<RichUiStamp>>) -> Self {
        if stamp.is_some() {
            Self::new(move |changed| self.release(changed.or(stamp)))
        } else {
            self
        }
    }

    /// Release with a replacement stamp, an explicit clear, or no change.
    pub fn release(mut self, changed: Option<Option<RichUiStamp>>) {
        self.finish(changed);
    }

    fn finish(&mut self, changed: Option<Option<RichUiStamp>>) {
        if let Some(release) = self.0.take() {
            release(changed);
        }
    }
}

impl Drop for StepFrameHold {
    fn drop(&mut self) {
        self.finish(None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn a_writer_without_a_live_frame_hold_cannot_silently_skip_it() {
        use crate::writer::Writer;
        use broca_session_store::{
            backend::{MemoryBackend, SessionAddr},
            head::SessionTriple,
            keys::DeploymentKey,
            session::Session,
        };
        let writer = Session::create(
            MemoryBackend::default(),
            SessionAddr("0123456789abcdef".into()),
            SessionTriple {
                project_root: "/project".into(),
                harness: "test".into(),
                session: "s".into(),
            },
            &DeploymentKey::new(1, &[7; 32]),
            true,
        )
        .await
        .unwrap();
        assert!(matches!(
            writer.hold_step_frames("run", 2, None).await,
            Err(broca_session_store::session::SessionError::StepFramesUnavailable(_))
        ));
    }

    #[test]
    fn explicit_release_and_drop_release_once() {
        let releases = Arc::new(Mutex::new(Vec::new()));
        let hold = || {
            let releases = Arc::clone(&releases);
            StepFrameHold::new(move |stamp| releases.lock().unwrap().push(stamp))
        };
        hold().release(Some(None));
        drop(hold());
        assert_eq!(*releases.lock().unwrap(), [Some(None), None]);
    }

    #[test]
    fn an_error_propagated_out_of_a_held_step_releases_its_frames() {
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let early_return = || -> Result<(), &'static str> {
            let released = Arc::clone(&released);
            let _held = StepFrameHold::new(move |stamp| {
                assert!(stamp.is_none());
                released.store(true, std::sync::atomic::Ordering::Relaxed);
            });
            Err("injected step preparation failure")?;
            Ok(())
        };
        assert!(early_return().is_err());
        assert!(released.load(std::sync::atomic::Ordering::Relaxed));
    }
}
