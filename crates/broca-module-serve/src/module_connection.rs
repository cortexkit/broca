//! broca's module connection between registering and serving, and the claims minted over it.
//!
//! When broca registers over its registration channel (`broca_subc::registration`), every other
//! connection it opens to the daemon first asks for a claim with `claim.mint`, sent on this
//! connection. broca opens most of those connections while it builds itself, before the serve
//! loop reads this connection. So until the loop takes over ([`ModuleConnection::hand_over`]), a
//! task of its own ([`read_startup`]) reads the connection and sends the requests for claims
//! and restore confirmation. It matches answers and keeps unrelated frames (a settings change, a route
//! bind) for the loop to read first. From the hand-over on, mints go out through the serve loop,
//! which hands their answers back.
//!
//! Health probes are the one kind of frame it answers itself. The daemon restarts a module that
//! leaves a few of them unanswered, and a start can take longer than that: a schema step over a
//! large database, or a slow disk. Such a start would be killed, begin again and be killed again.

use std::io::Cursor;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use broca_subc::registration::{ClaimMinter, DaemonStream, MintAnswer};
use subc_protocol::claim::ClaimMintRequest;
use subc_protocol::session::ModuleControlCommand;
use subc_protocol::{decode_header, Frame, FrameType, HEADER_LEN, MAX_FRAME_BODY_LEN};
use subc_transport::{read_frame, write_frame, FrameIoError};
use tokio::io::{AsyncReadExt, AsyncWriteExt, Chain, ReadHalf, WriteHalf};
use tokio::sync::{mpsc, oneshot, watch};

use crate::settings::gate::{answer_while_building, Gate, Reply};

/// The reader the serve loop gets: the frames start-up kept, then the connection.
pub type ServeReader = Chain<Cursor<Vec<u8>>, ReadHalf<Box<dyn DaemonStream>>>;

/// broca's registered module connection, read by [`read_startup`] until the serve loop takes it.
pub struct ModuleConnection {
    gate: Arc<Gate>,
    state: tokio::sync::Mutex<State>,
    startup_upgrade: AtomicBool,
}

fn is_upgrade_notice(frame: &Frame) -> bool {
    cfg!(any(target_os = "linux", target_os = "macos"))
        && frame.header.channel == 0
        && frame.header.ty == FrameType::Push
        && matches!(
            serde_json::from_slice::<ModuleControlCommand>(&frame.body),
            Ok(ModuleControlCommand::Upgrading { .. })
        )
}

// The serving generation can keep session state alive. Cold start does not own a serving
// generation yet; closing its startup wire lets the supervisor start it against the new daemon.
pub(crate) fn cold_start_upgrade(frame: &Frame) -> Option<&'static str> {
    is_upgrade_notice(frame).then(interrupted_by_upgrade)
}

fn interrupted_by_upgrade() -> &'static str {
    tracing::warn!(target: "lifecycle", "daemon upgrade arrived during broca startup; the supervisor will restart broca");
    "daemon upgrade interrupted module startup"
}

enum State {
    /// Before the serve loop: [`read_startup`] owns the connection.
    Startup(Startup),
    /// The serve loop reads and writes the connection.
    Serving,
}

/// Channels for requests before hand-over. Dropping them stops [`read_startup`]
/// and closes the connection.
struct Startup {
    /// Channel-zero requests to write.
    requests: mpsc::Sender<Frame>,
    /// Why no further answer will arrive, once that is so.
    ended: watch::Receiver<Option<Ended>>,
    /// Asks the task to stop and return the connection.
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Wire>,
}

/// The connection as [`read_startup`] leaves it.
struct Wire {
    reader: ReadHalf<Box<dyn DaemonStream>>,
    writer: WriteHalf<Box<dyn DaemonStream>>,
    /// What it read and did not answer, encoded, for the serve loop to read first. The last frame
    /// can be incomplete; the connection has the rest of it.
    kept: Vec<u8>,
}

#[derive(Clone)]
enum Ended {
    /// The daemon said that it is being replaced.
    Upgrade,
    /// The connection closed or carried something unreadable.
    Failed(String),
}

impl ModuleConnection {
    /// Takes the registered connection and starts answering the daemon's health probes on it, in
    /// a task on the current tokio runtime.
    pub fn new(stream: Box<dyn DaemonStream>, gate: Arc<Gate>) -> Self {
        let (reader, writer) = tokio::io::split(stream);
        let (requests, asked) = mpsc::channel(1);
        let (ended_tx, ended) = watch::channel(None);
        let (stop, stopped) = oneshot::channel();
        let wire = Wire {
            reader,
            writer,
            kept: Vec::new(),
        };
        let task = tokio::spawn(read_startup(wire, gate.clone(), asked, ended_tx, stopped));
        Self {
            gate,
            startup_upgrade: AtomicBool::new(false),
            state: tokio::sync::Mutex::new(State::Startup(Startup {
                requests,
                ended,
                stop,
                task,
            })),
        }
    }

    pub(crate) fn startup_interrupted(&self) -> bool {
        self.startup_upgrade.load(Ordering::Acquire)
    }

    /// Gives the connection to the serve loop: a reader that yields what start-up read and did
    /// not answer before the connection's own bytes, and the writer. A mint still waiting for its
    /// answer finishes first. Panics if called twice: there is one serve loop per connection.
    pub async fn hand_over(&self) -> (ServeReader, WriteHalf<Box<dyn DaemonStream>>) {
        let mut state = self.state.lock().await;
        match std::mem::replace(&mut *state, State::Serving) {
            State::Startup(startup) => {
                let _ = startup.stop.send(());
                let wire = match startup.task.await {
                    Ok(wire) => wire,
                    Err(error) => match error.try_into_panic() {
                        Ok(panic) => std::panic::resume_unwind(panic),
                        Err(error) => panic!("the start-up reader was cancelled: {error}"),
                    },
                };
                (Cursor::new(wire.kept).chain(wire.reader), wire.writer)
            }
            State::Serving => panic!("the module connection was handed over twice"),
        }
    }

    /// The registered runner must use the service that started it, not look for
    /// another connection file while the restore is in progress.
    pub(crate) async fn restore_run(
        &self,
        request: &cortexkit_restore::run::RestoreRunRequest,
    ) -> Result<Reply, String> {
        let mut state = self.state.lock().await;
        let State::Startup(startup) = &mut *state else {
            return Err("the runner is already serving".into());
        };
        if self.startup_interrupted() {
            return Err("daemon upgrade interrupted module startup".into());
        }
        self.startup_call(startup, "restore.run", request).await
    }

    /// Give one request to [`read_startup`] and wait for its answer.
    async fn startup_call(
        &self,
        startup: &mut Startup,
        operation: &'static str,
        request: &impl serde::Serialize,
    ) -> Result<Reply, String> {
        let (frame, answer) = self
            .gate
            .begin_request(request)
            .map_err(|error| error.to_string())?;
        // Fails only when the task is gone, which the wait below reports.
        let _ = startup.requests.send(frame).await;
        let ended = tokio::select! {
            biased;
            Ok(reply) = answer => return Ok(reply),
            ended = startup.ended.wait_for(Option::is_some) => {
                ended.ok().and_then(|ended| ended.clone())
            }
        };
        match ended {
            Some(Ended::Upgrade) => {
                self.startup_upgrade.store(true, Ordering::Release);
                Err(interrupted_by_upgrade().into())
            }
            Some(Ended::Failed(error)) => Err(format!("{operation}: {error}")),
            None => Err(format!(
                "{operation}: broca's connection to the daemon is gone"
            )),
        }
    }
}

/// Reads the module connection from registration until the serve loop takes it: answers health
/// probes, gives the gate the answers to its requests, and keeps everything else in `wire.kept`.
/// Once the connection fails or the daemon announces its replacement, it says so in `ended` and
/// only waits for `stop`.
async fn read_startup(
    mut wire: Wire,
    gate: Arc<Gate>,
    mut requests: mpsc::Receiver<Frame>,
    ended: watch::Sender<Option<Ended>>,
    mut stop: oneshot::Receiver<()>,
) -> Wire {
    // Bytes of a frame whose rest has not arrived. Reading into a buffer instead of a frame at a
    // time is what lets the hand-over come in the middle of one.
    let mut unread = Vec::new();
    let why = loop {
        if let Err(why) = take_frames(&mut unread, &mut wire, &gate).await {
            break why;
        }
        tokio::select! {
            biased;
            _ = &mut stop => {
                wire.kept.append(&mut unread);
                return wire;
            }
            Some(request) = requests.recv() => {
                if let Err(why) = send(&mut wire.writer, &request).await {
                    break why;
                }
            }
            read = wire.reader.read_buf(&mut unread) => match read {
                Ok(0) => break Ended::Failed("the daemon closed broca's connection".into()),
                Ok(_) => {}
                Err(error) => break Ended::Failed(error.to_string()),
            },
        }
    };
    ended.send_replace(Some(why));
    let _ = stop.await;
    // The serve loop reads the same fault again from these bytes or the connection.
    wire.kept.append(&mut unread);
    wire
}

/// Answers or keeps each whole frame in `unread`.
async fn take_frames(unread: &mut Vec<u8>, wire: &mut Wire, gate: &Gate) -> Result<(), Ended> {
    while let Some(frame) = next_frame(unread).await? {
        if gate.on_frame(&frame) {
            continue;
        }
        if let Some(answer) = answer_while_building(&frame) {
            let answer = answer.map_err(|error| Ended::Failed(error.to_string()))?;
            send(&mut wire.writer, &answer).await?;
            continue;
        }
        write_frame(&mut wire.kept, &frame)
            .await
            .map_err(|error| Ended::Failed(format!("keeping a frame: {error}")))?;
        if is_upgrade_notice(&frame) {
            return Err(Ended::Upgrade);
        }
    }
    Ok(())
}

/// Takes the first whole frame out of `unread`, or `None` until the rest of it arrives.
async fn next_frame(unread: &mut Vec<u8>) -> Result<Option<Frame>, Ended> {
    let fault = |error: FrameIoError| Ended::Failed(error.to_string());
    let Some(header) = unread.get(..HEADER_LEN) else {
        return Ok(None);
    };
    let header = decode_header(header).map_err(|error| fault(FrameIoError::DecodeHeader(error)))?;
    let whole = HEADER_LEN + header.len as usize;
    if header.len <= MAX_FRAME_BODY_LEN && unread.len() < whole {
        return Ok(None);
    }
    let frame = read_frame(&mut unread.as_slice()).await.map_err(fault)?;
    unread.drain(..whole);
    Ok(frame)
}

async fn send(writer: &mut WriteHalf<Box<dyn DaemonStream>>, frame: &Frame) -> Result<(), Ended> {
    let fault = |error: FrameIoError| Ended::Failed(error.to_string());
    write_frame(writer, frame).await.map_err(fault)?;
    writer
        .flush()
        .await
        .map_err(|error| fault(FrameIoError::Io(error)))
}

#[async_trait]
impl ClaimMinter for ModuleConnection {
    async fn call(&self, request: &ClaimMintRequest) -> Result<MintAnswer, String> {
        if self.startup_interrupted() {
            return Err("daemon upgrade interrupted module startup".into());
        }
        let reply = {
            let mut state = self.state.lock().await;
            match &mut *state {
                State::Startup(startup) => {
                    Some(self.startup_call(startup, "claim.mint", request).await?)
                }
                State::Serving => None,
            }
        };
        let reply = match reply {
            Some(reply) => reply,
            None => self
                .gate
                .request(request)
                .await
                .map_err(|error| error.to_string())?,
        };
        Ok(match reply {
            Reply::Done(body) => MintAnswer::Done(body),
            Reply::Refused(error) => MintAnswer::Refused(error),
        })
    }
}

#[cfg(test)]
#[path = "module_connection_tests.rs"]
mod tests;
