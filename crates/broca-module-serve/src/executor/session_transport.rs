use super::{BindIdentity, LiveLoopExecutor};

impl LiveLoopExecutor {
    /// Retire the session's tool and role routes on their shared consumer connections.
    pub(super) async fn close_session_routes(&self, session: &BindIdentity) {
        self.plane.close_session_routes(session).await;
        if let Some(hooks) = &self.hooks {
            hooks.close_session_routes(session).await;
        }
        if let Some(plane) = &self.compaction_plane {
            plane.close_session_routes(session).await;
        }
    }
}
