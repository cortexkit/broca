//! What a tool call asks the daemon before anything of it is sent outlasts a lost connection.

use super::*;

impl SubcToolPlane {
    /// `read`, a question to the daemon itself, asked again on the next connection when the one it
    /// went out on is lost. It is for what a batch or call asks before anything of it is sent; a
    /// tool call is never repeated this way.
    ///
    /// The first loss sets `gives_up`: all reads of one batch or call, and the route open that
    /// follows them, share one [`TOOL_DISPATCH_PATIENCE`] from then on. The wait also ends at
    /// `deadline` and when the session closes or the run is cancelled or stopped, with what the
    /// last read answered.
    pub(super) async fn read_on_next_connection<T, E, Fut>(
        &self,
        lifecycle: &CancellationToken,
        guard: &ToolOpenGuard,
        deadline: Option<Instant>,
        gives_up: &mut Option<Instant>,
        read: impl Fn() -> Fut,
    ) -> Result<T, E>
    where
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        let any_error = |_: &E| true;
        self.ask_on_next_connection(lifecycle, guard, deadline, gives_up, any_error, |_| read())
            .await
    }

    /// The same for the route open that follows the reads. `open` is told when the time that it
    /// shares with them ends, once that is set. What the daemon refused isn't asked again. An open
    /// carries no tool call, and the route that a lost connection may have got is gone with it.
    pub(super) async fn open_on_next_connection<T, Fut>(
        &self,
        lifecycle: &CancellationToken,
        guard: &ToolOpenGuard,
        deadline: Option<Instant>,
        gives_up: &mut Option<Instant>,
        open: impl Fn(Option<Instant>) -> Fut,
    ) -> Result<T, RouteEnsureError>
    where
        Fut: std::future::Future<Output = Result<T, RouteEnsureError>>,
    {
        self.ask_on_next_connection(lifecycle, guard, deadline, gives_up, may_be_lost, open)
            .await
    }

    async fn ask_on_next_connection<T, E, Fut>(
        &self,
        lifecycle: &CancellationToken,
        guard: &ToolOpenGuard,
        deadline: Option<Instant>,
        gives_up: &mut Option<Instant>,
        may_be_lost: impl Fn(&E) -> bool,
        ask: impl Fn(Option<Instant>) -> Fut,
    ) -> Result<T, E>
    where
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        loop {
            let socket = self.conn.current_socket();
            let result = ask(*gives_up).await;
            let same_connection = socket.is_some() && self.conn.current_socket() == socket;
            if same_connection || !result.as_ref().is_err_and(&may_be_lost) {
                return result;
            }
            let patience =
                *gives_up.get_or_insert_with(|| Instant::now() + TOOL_DISPATCH_PATIENCE.deadline);
            let until = deadline.map_or(patience, |deadline| deadline.min(patience));
            let stopped = WaitCancel::link(lifecycle, guard);
            let connected = tokio::select! {
                biased;
                () = stopped.token().cancelled() => false,
                connected = self.conn.wait_for_socket(until) => connected,
            };
            if !connected {
                return result;
            }
        }
    }
}

/// Whether a route open can have failed because its connection was lost. A scoped open first asks
/// the daemon whether it admits scoped routes. When no answer comes, it reports a scope that it
/// couldn't confirm.
fn may_be_lost(error: &RouteEnsureError) -> bool {
    match error {
        RouteEnsureError::Connection(error) => matches!(error, ConnError::Transport(_)),
        RouteEnsureError::Plane(ToolPlaneError::ScopeRefused { code, .. }) => {
            code == SCOPE_UNVERIFIABLE
        }
        RouteEnsureError::Plane(_) => false,
    }
}

/// The earlier of two ends, either of which may not exist.
pub(super) fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}
