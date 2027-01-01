//! When the worker does what, by the instants it is given. No thread and no
//! clock of its own.

use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

const PERIOD: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_secs(1);
const AFTER_A_WRITE: Duration = Duration::from_secs(2);
const AT_MOST_AFTER_THE_FIRST_WRITE: Duration = Duration::from_secs(10);
const LOCKED_OUT: Duration = Duration::from_secs(10);
const LOOK: Duration = Duration::from_secs(10);
const FIRST_WAIT: Duration = Duration::from_secs(5);
const LONGEST_WAIT: Duration = Duration::from_secs(300);
/// From one stream of events to the next, so that no server keeps this device
/// going round.
const BETWEEN_STREAMS: Duration = Duration::from_secs(2);
/// A stream with nothing to tell that ends sooner did not work.
const QUIET_STREAM: Duration = Duration::from_secs(10);
/// Rounds run at once, one after another, while nothing moves.
const AT_ONCE: u32 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Wake {
    /// Take the lock, finish what was cut, and run a round.
    Run,
    /// Look whether the database has a local change.
    Poll,
    /// Look whether another process wrote, while sync is off here.
    Look,
    /// Ask whether the other device answered the join.
    Join,
    /// Open the stream of events.
    Listen,
}

/// How a stream of events ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StreamEnd {
    /// It said that a head moved.
    Told,
    Quiet,
    /// It was refused or broke, perhaps with how long to wait.
    Failed(Option<Duration>),
}

/// The one stream of events of this device.
#[derive(Debug, Clone, Copy)]
enum Stream {
    Due(Instant),
    /// Asked for at this instant, and not answered yet.
    Opening(Instant),
    /// Asked for at this instant.
    Open(Instant),
}

#[derive(Debug, Clone, Copy)]
struct Writes {
    first: Instant,
    due: Instant,
}

#[derive(Debug)]
pub(super) struct Schedule {
    run: Option<Instant>,
    /// `Some` only after a round that ended well: what else waits is not
    /// hurried by a write.
    poll: Option<Instant>,
    writes: Option<Writes>,
    look: Option<Instant>,
    /// The next poll of a join, which only its flow sets and clears.
    join: Option<Instant>,
    /// When a flow that waits is run again.
    again: Option<Instant>,
    waits: u32,
    failures: u32,
    stalled: u32,
    /// Opened only between rounds that end well, as what waits for a retry is
    /// not hurried by it. One that is open outlives a halt, so that there are
    /// never two.
    stream: Stream,
    stream_failures: u32,
}

impl Schedule {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            run: Some(now),
            poll: None,
            writes: None,
            look: None,
            join: None,
            again: None,
            waits: 0,
            failures: 0,
            stalled: 0,
            stream: Stream::Due(now),
            stream_failures: 0,
        }
    }

    /// What to do next and when. A round comes before a check due with it.
    pub(super) fn next(&self) -> Option<(Instant, Wake)> {
        let rounds = self.next_of_rounds();
        match (self.join, rounds) {
            (Some(join), Some((at, _))) if at < join => rounds,
            (Some(join), _) => Some((join, Wake::Join)),
            (None, _) => rounds,
        }
    }

    pub(super) fn poll_join(&mut self, at: Option<Instant>) {
        self.join = at;
    }

    /// The person waits: a poll that is due goes before rounds that are.
    pub(super) fn join_is_due(&self, now: Instant) -> bool {
        self.join.is_some_and(|join| join <= now)
    }

    /// Opening a stream takes no time here, so it goes before a round due with
    /// it.
    fn next_of_rounds(&self) -> Option<(Instant, Wake)> {
        let due = self.next_but_the_stream();

        match self.stream {
            Stream::Due(at) if self.poll.is_some() && due.is_none_or(|(due, _)| at <= due) => {
                Some((at, Wake::Listen))
            }
            _ => due,
        }
    }

    fn next_but_the_stream(&self) -> Option<(Instant, Wake)> {
        let written = self.writes.map(|writes| writes.due);
        // Only between rounds that end well: a failure has its own wait.
        let again = self.again.filter(|_| self.poll.is_some());
        let run = self.run.into_iter().chain(written).chain(again).min();

        match (run, self.poll) {
            (Some(run), Some(poll)) if poll < run => Some((poll, Wake::Poll)),
            (Some(run), _) => Some((run, Wake::Run)),
            (None, poll) => poll
                .map(|poll| (poll, Wake::Poll))
                .or_else(|| self.look.map(|look| (look, Wake::Look))),
        }
    }

    /// A round ended well. `left` as the round says it, and `progressed` if it
    /// moved anything.
    pub(super) fn ran(&mut self, now: Instant, left: bool, progressed: bool) {
        self.failures = 0;
        self.writes = None;
        self.look = None;
        self.stalled = match (left, progressed) {
            (true, false) => self.stalled.saturating_add(1),
            _ => 0,
        };
        let wait = match (left, self.stalled.checked_sub(AT_ONCE)) {
            (false, _) => PERIOD,
            (true, Some(over @ 1..)) => backoff(over),
            (true, _) => Duration::ZERO,
        };
        self.run = Some(now + wait);
        self.poll = Some(now + POLL);
    }

    /// Something failed that is tried again, after at least what the server
    /// `asked` for.
    pub(super) fn failed(&mut self, now: Instant, asked: Option<Duration>) {
        self.failures = self.failures.saturating_add(1);
        let wait = backoff(self.failures).max(asked.unwrap_or_default());
        self.wait_until(now + wait);
    }

    pub(super) fn locked_out(&mut self, now: Instant) {
        self.wait_until(now + LOCKED_OUT);
    }

    /// Nothing is due until the person asks.
    pub(super) fn halt(&mut self) {
        self.run = None;
        self.poll = None;
        self.writes = None;
        self.look = None;
        self.again = None;
        self.waits = 0;
    }

    /// Nothing is due but a look at the database, for what another process
    /// wrote.
    pub(super) fn watch(&mut self, now: Instant) {
        self.halt();
        self.look = Some(now + LOOK);
    }

    pub(super) fn looked(&mut self, now: Instant) {
        self.look = self.look.map(|_| now + LOOK);
    }

    /// Whether a flow that needs nobody is still `waiting` after it was run.
    pub(super) fn flows_wait(&mut self, now: Instant, waiting: bool) {
        self.waits = match waiting {
            true => self.waits.saturating_add(1),
            false => 0,
        };
        self.again = waiting.then(|| now + backoff(self.waits));
    }

    pub(super) fn flows_are_due(&self, now: Instant) -> bool {
        self.again.is_some_and(|again| again <= now)
    }

    pub(super) fn asked(&mut self, now: Instant) {
        self.failures = 0;
        self.stalled = 0;
        self.look = None;
        self.again = None;
        self.waits = 0;
        self.run = Some(now);
    }

    pub(super) fn wrote(&mut self, now: Instant) {
        if self.poll.is_none() {
            return;
        }
        let first = self.writes.map_or(now, |writes| writes.first);
        let due = (now + AFTER_A_WRITE).min(first + AT_MOST_AFTER_THE_FIRST_WRITE);
        self.writes = Some(Writes { first, due });
    }

    pub(super) fn polled(&mut self, now: Instant) {
        self.poll = self.poll.map(|_| now + POLL);
    }

    pub(super) fn stream_asked(&mut self, now: Instant) {
        self.stream = Stream::Opening(now);
    }

    /// Runs a round, for what was stored while no stream was open. Neither a
    /// failure nor what makes no progress is hurried by it.
    pub(super) fn stream_opened(&mut self, now: Instant) {
        if let Stream::Opening(asked) = self.stream {
            self.stream = Stream::Open(asked);
        }
        if self.poll.is_some() && self.stalled <= AT_ONCE {
            self.run = Some(self.run.map_or(now, |run| run.min(now)));
        }
    }

    pub(super) fn stream_ended(&mut self, now: Instant, end: StreamEnd) {
        let asked_at = match self.stream {
            Stream::Due(_) => now,
            Stream::Opening(at) | Stream::Open(at) => at,
        };
        let worked = match end {
            StreamEnd::Told => true,
            StreamEnd::Quiet => now.saturating_duration_since(asked_at) >= QUIET_STREAM,
            StreamEnd::Failed(_) => false,
        };

        self.stream = Stream::Due(if worked {
            self.stream_failures = 0;
            now.max(asked_at + BETWEEN_STREAMS)
        } else {
            self.stream_failures = self.stream_failures.saturating_add(1);
            let asked = match end {
                StreamEnd::Failed(asked) => asked.unwrap_or_default(),
                _ => Duration::ZERO,
            };
            now + backoff(self.stream_failures).max(asked)
        });
    }

    /// What the server of that account was waited for does not hold for the
    /// next one.
    pub(super) fn account_gone(&mut self, now: Instant) {
        self.stream_failures = 0;
        if let Stream::Due(_) = self.stream {
            self.stream = Stream::Due(now);
        }
    }

    #[cfg(test)]
    pub(super) fn stream_is_opening(&self) -> bool {
        matches!(self.stream, Stream::Opening(_))
    }

    fn wait_until(&mut self, at: Instant) {
        self.run = Some(at);
        self.poll = None;
        self.writes = None;
        self.look = None;
    }
}

/// 5 s, 10 s, 20 s and so on for the first, second and third time, at most
/// 5 min.
fn backoff(time: u32) -> Duration {
    let doubled = 1_u32
        .checked_shl(time.saturating_sub(1))
        .unwrap_or(u32::MAX);

    FIRST_WAIT.saturating_mul(doubled).min(LONGEST_WAIT)
}
