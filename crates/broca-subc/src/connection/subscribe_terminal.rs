//! Reading a held subscription whose provider may also answer it with a terminal `RESPONSE`.
//!
//! [`SubscribeStream::next`] treats a `RESPONSE` on a subscription as a protocol error, which is
//! right for streams that only ever end with `STREAM_END`. A provider whose refusal of a held
//! request is a `RESPONSE` body (the vault's `auth.watch_scoped`, for one) needs that body, and
//! it needs a closed connection told apart from a clean `STREAM_END`, because the first means
//! the route is gone and the second means the provider ended the watch.

use super::*;

/// One event of a held subscription, as [`SubscribeStream::next_event`] reads it.
#[derive(Debug)]
pub enum SubscribeEvent {
    /// A `STREAM_DATA` frame's body.
    Data(Vec<u8>),
    /// A terminal `RESPONSE` frame's body: the provider answered the request instead of
    /// holding it, or ended it with a reply.
    Response(Vec<u8>),
    /// A terminal `ERROR` frame: the request was refused on the transport's error lane.
    Error(RejectedMessage),
    /// A terminal `STREAM_END`: the provider ended the stream.
    End,
}

impl SubscribeStream {
    /// The next event, keeping a terminal `RESPONSE` body and the `ERROR` code. A route-gone
    /// `GOODBYE`, a closed connection and a full local queue are errors, so a caller can tell a
    /// lost route from an ending the provider chose. After a terminal event or an error, the
    /// stream is finished and every later call is a `Transport` error.
    pub async fn next_event(&mut self) -> ConnResult<SubscribeEvent> {
        if self.done {
            return Err(ConnError::Transport(
                "subscribe stream already ended".into(),
            ));
        }
        loop {
            if self.lagged.load(Ordering::Acquire) {
                return Err(self.finish_lagged());
            }
            let received = self
                .rx
                .as_mut()
                .expect("an unfinished subscribe stream retains its receiver")
                .recv()
                .await;
            if self.lagged.load(Ordering::Acquire) {
                return Err(self.finish_lagged());
            }
            let Some(frame) = received else {
                self.finish();
                return Err(ConnError::Transport(
                    "the connection closed under the subscribe stream".into(),
                ));
            };
            let event = match frame.header.ty {
                FrameType::StreamData => return Ok(SubscribeEvent::Data(frame.body)),
                FrameType::Push => continue,
                FrameType::Response => SubscribeEvent::Response(frame.body),
                FrameType::Error => SubscribeEvent::Error(decode_error_body(&frame.body)),
                FrameType::StreamEnd => SubscribeEvent::End,
                FrameType::Goodbye => {
                    self.finish();
                    return Err(ConnError::Transport(ROUTE_GONE_MESSAGE.into()));
                }
                ty => {
                    self.finish();
                    return Err(ConnError::Protocol(format!(
                        "unexpected subscribe-stream frame {ty:?}"
                    )));
                }
            };
            self.finish();
            return Ok(event);
        }
    }

    /// Whether the stream has ended. An ended stream's request is over, but its route stays
    /// open on the daemon until the caller closes it; dropping an unfinished stream closes it.
    pub fn is_finished(&self) -> bool {
        self.done
    }

    fn finish(&mut self) {
        self.done = true;
        let _ = self.registration.take();
    }
}
