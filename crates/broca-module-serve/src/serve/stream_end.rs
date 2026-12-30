//! The clean end of a subscribe stream.

use broca_diagnostics::Sender as EgressSender;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use tokio_util::sync::CancellationToken;

use super::claim_terminal;

#[derive(serde::Serialize)]
struct SubscribeEndMetadata {
    seq: u64,
    event: cortexkit_role_llm_runner::live::LiveEvent,
}

/// End a subscribe stream that stopped without an error. The daemon counts the stream as open
/// until this frame arrives and allows only so many on one route, so it is sent however full
/// the writer's queue is while the route is open. Once the route or its connection is closed,
/// nobody waits for the end: it goes out only if the writer takes it at once, so a writer that
/// no longer drains can't hold the task. Sends nothing when the request is answered already,
/// as a CANCEL does.
pub(super) async fn send_stream_end(
    writer: &EgressSender<Frame>,
    (ver, channel, epoch, corr): (u8, u16, u32, u64),
    seq: u64,
    route_closed: &CancellationToken,
) {
    if !claim_terminal() {
        return;
    }
    let Ok(end) = Frame::build_with_version(
        ver,
        FrameType::StreamEnd,
        Flags::new(false, Priority::Interactive, true),
        channel,
        epoch,
        corr,
        serde_json::to_vec(&SubscribeEndMetadata {
            seq,
            event: cortexkit_role_llm_runner::live::LiveEvent::DisplayReset,
        })
        .expect("subscription end metadata serializes"),
    ) else {
        return;
    };
    tokio::select! {
        biased;
        _ = writer.send(end) => {}
        _ = route_closed.cancelled() => {}
    }
}
