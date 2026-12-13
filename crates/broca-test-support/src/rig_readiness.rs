use std::{fmt, future::Future, io, path::Path, process::ExitStatus, time::Duration};
use tokio::process::Child;

/// Wait for the rig's own daemon to accept an authenticated connection. Pass its
/// `XDG_DATA_HOME` and the directory that holds its captured stdout and stderr.
/// Provider registration happens after daemon startup and needs a separate wait.
pub async fn wait_for_daemon_ready<'a, T, E, F>(
    child: &mut Child,
    connection_file: &'a Path,
    rig_dir: &Path,
    data_home: &Path,
    mut connect: impl FnMut(&'a Path) -> F,
) -> T
where
    F: Future<Output = Result<T, E>>,
    E: fmt::Display,
{
    let pid = child.id();
    match await_daemon(child.wait(), || connect(connection_file)).await {
        Ok(conn) => conn,
        Err(reason) => {
            let mut logs = crate::rig_process_logs(rig_dir, "daemon");
            // ck-subc's bootstrap diagnostics go to the dated files, not its stdio.
            crate::rig_logs::append_daemon_log_tails(
                &mut logs,
                &data_home.join("cortexkit/run/logs"),
            );
            panic!(
                "daemon (pid {pid:?}, discovery {}) {reason}\n{logs}",
                connection_file.display()
            );
        }
    }
}

async fn await_daemon<T, E, F>(
    exited: impl Future<Output = io::Result<ExitStatus>>,
    mut connect: impl FnMut() -> F,
) -> Result<T, String>
where
    F: Future<Output = Result<T, E>>,
    E: fmt::Display,
{
    let guard = crate::EVENT_HANG_GUARD;
    let mut last_error = None;
    // Race the whole handshake (not just discovery polling) against the child exit
    // and the hang guard. Poll the child first if both the exit and socket are ready.
    let reason = tokio::select! {
        biased;
        status = exited => match status {
            Ok(status) => format!("exited before readiness: {status}"),
            Err(error) => format!("could not observe daemon exit: {error}"),
        },
        ready = tokio::time::timeout(guard, async {
            loop {
                match connect().await {
                    Ok(conn) => break conn,
                    Err(error) => last_error = Some(error.to_string()),
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }) => match ready {
            Ok(conn) => return Ok(conn),
            Err(_) => format!("was still running but not ready after {guard:?}"),
        }
    };
    let last = last_error
        .as_deref()
        .unwrap_or("no connection attempt finished");
    Err(format!("{reason}; last probe: {last}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{pending, ready};
    use tokio::time::Instant;

    #[tokio::test(start_paused = true)]
    async fn daemon_readiness_accepts_a_late_connection() {
        let started = Instant::now();
        let bind_at = Duration::from_secs(12);
        let conn = await_daemon(pending(), || {
            ready(if started.elapsed() >= bind_at {
                Ok("authenticated")
            } else {
                Err("discovery published but listener refuses connections")
            })
        })
        .await
        .unwrap();
        assert_eq!(conn, "authenticated");
        assert!(started.elapsed() >= bind_at);
    }

    #[tokio::test]
    async fn daemon_readiness_reports_exit_and_its_dated_log() {
        let dir = crate::scratch_root().join("exiting-readiness-stand-in");
        let data = dir.join("data");
        let logs = data.join("cortexkit/run/logs");
        std::fs::create_dir_all(&logs).unwrap();
        std::fs::write(logs.join("subc.2026-01-01.log"), "last daemon log line\n").unwrap();
        // A libtest listing exits successfully without ever serving a connection.
        let mut child = crate::tokio_rig_command(std::env::current_exe().unwrap(), &dir, "daemon")
            .unwrap()
            .arg("--list")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let error = tokio::spawn(async move {
            let file = dir.join("subc-connection.json");
            wait_for_daemon_ready(&mut child, &file, &dir, &data, |_| {
                pending::<Result<(), &str>>()
            })
            .await;
        });
        let panic = tokio::time::timeout(crate::EVENT_HANG_GUARD, error)
            .await
            .expect("a pending connection attempt must not hide a child exit")
            .unwrap_err()
            .into_panic();
        let message = panic.downcast_ref::<String>().unwrap();
        let diagnosis = message.lines().next().unwrap();
        assert!(diagnosis.contains("exited before readiness:"), "{message}");
        assert!(
            diagnosis.contains("status: 0") || diagnosis.contains("code: 0"),
            "{message}"
        );
        assert!(message.contains("last daemon log line"), "{message}");
    }

    #[tokio::test(start_paused = true)]
    async fn daemon_readiness_bounds_a_hung_probe_and_keeps_the_last_error() {
        let started = Instant::now();
        let mut first = true;
        let error = await_daemon(pending(), || {
            let fail = std::mem::take(&mut first);
            async move {
                if fail {
                    Err("authentication refused")
                } else {
                    pending::<Result<(), &str>>().await
                }
            }
        })
        .await
        .unwrap_err();
        assert_eq!(started.elapsed(), crate::EVENT_HANG_GUARD);
        assert!(error.contains("still running"), "{error}");
        assert!(error.contains("authentication refused"), "{error}");
    }
}
