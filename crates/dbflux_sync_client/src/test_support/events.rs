//! The stream of head events, as the double serves it. It is counted apart
//! from the other requests, which tests count.

use std::{
    sync::{
        Arc, Mutex,
        mpsc::{Sender, channel},
    },
    thread,
    time::{Duration, Instant},
};

use dbflux_sync_verify::LoginSigner;

use super::{Reply, Request, State, World, honest::Honest};

pub(super) const PATH: &str = "/v1/events";
/// What the server sends when a head moved.
pub const PULL: &str = "event: pull\ndata:\n\n";

/// How the route answers. At first as a server that does not have it.
#[derive(Default)]
pub(crate) struct Events {
    asked: usize,
    answer: Option<Reply>,
    streams: bool,
    open: Vec<Sender<Vec<u8>>>,
}

impl Events {
    fn answer(&mut self) -> Reply {
        if let Some(answer) = &self.answer {
            return answer.clone();
        }
        if !self.streams {
            return Reply::error(404, "not_found");
        }

        let (sender, body) = channel();
        self.open.push(sender);

        Reply {
            stream: Some(Arc::new(Mutex::new(body))),
            ..events("")
        }
    }
}

fn events(body: &str) -> Reply {
    Reply::new(200, body).header("Content-Type", "text/event-stream")
}

impl State {
    fn refuses_stream(&self, request: &Request) -> Option<Reply> {
        let token = request.bearer.as_deref().unwrap_or_default();
        let signer = self
            .sessions
            .get(token)
            .and_then(|signer| signer.now(&self.identity));

        match signer {
            Some(LoginSigner::ActiveDevice(_)) => None,
            Some(_) => Some(Reply::error(403, "not_allowed")),
            None => Some(Reply::error(401, "session_required")),
        }
    }
}

impl Honest {
    pub(super) fn answer_events(&self, request: &Request) -> Reply {
        let refused = self.state.lock().unwrap().refuses_stream(request);
        let mut events = self.events.lock().unwrap();
        events.asked += 1;

        refused.unwrap_or_else(|| events.answer())
    }
}

impl World {
    /// Serves streams that stay open until [`World::announce`] or
    /// [`World::end_streams`].
    pub fn serve_streams(&self) {
        let mut events = self.honest.events.lock().unwrap();
        events.streams = true;
        events.answer = None;
    }

    /// Answers every stream with `body` at once and ends it.
    pub fn answer_streams(&self, body: &str) {
        self.honest.events.lock().unwrap().answer = Some(events(body));
    }

    pub fn refuse_streams(&self, reply: Reply) {
        self.honest.events.lock().unwrap().answer = Some(reply);
    }

    /// Tells every open stream that a head moved.
    pub fn announce(&self) {
        for stream in self.honest.events.lock().unwrap().open.drain(..) {
            // The client may be gone.
            stream.send(PULL.into()).ok();
        }
    }

    /// Ends every open stream with nothing told.
    pub fn end_streams(&self) {
        self.honest.events.lock().unwrap().open.clear();
    }

    /// The times a stream was asked for.
    pub fn streams(&self) -> usize {
        self.honest.events.lock().unwrap().asked
    }

    /// Returns once a stream was asked for `times` times.
    pub fn until_streams(&self, times: usize) {
        let bound = Instant::now() + Duration::from_secs(20);
        while self.streams() < times {
            assert!(Instant::now() < bound, "{} streams", self.streams());
            thread::sleep(Duration::from_millis(2));
        }
    }
}
