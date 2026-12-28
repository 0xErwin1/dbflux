//! A whole walk through the flows, and then a search for the words, the codes
//! and the invite in all that the worker told, saved in the audit log or wrote
//! to the log.

use std::{
    fmt::Write as _,
    sync::{Mutex, Once, PoisonError},
};

use dbflux_sync_client::{
    flow::join,
    test_support::{Machine, MemoryStore, Reply, World},
};
use dbflux_sync_protocol::{DeviceName, DeviceSystem};

use super::*;

static LINES: Mutex<String> = Mutex::new(String::new());

struct Lines;

impl log::Log for Lines {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        let mut lines = LINES.lock().unwrap_or_else(PoisonError::into_inner);
        writeln!(lines, "{} {}", record.target(), record.args()).expect("line");
    }

    fn flush(&self) {}
}

fn capture_the_log() {
    static SET: Once = Once::new();
    SET.call_once(|| {
        // Another logger of the test binary would keep the lines from here.
        log::set_logger(&Lines).expect("no other logger");
        log::set_max_level(log::LevelFilter::Trace);
    });
}

/// Everything told, as text.
#[derive(Default)]
struct Heard(String);

impl Heard {
    fn ask(&mut self, rig: &Rig, request: Request) -> Told {
        writeln!(self.0, "{request:?}").expect("write");
        let told = rig.ask(request);
        writeln!(self.0, "{:?}\n{:?}", told.events, rig.state()).expect("write");

        told
    }

    fn say(&mut self, rig: &Rig, flow: RequestId, step: Step) -> Told {
        self.ask(rig, Request::Step(flow, step))
    }
}

fn words_of(step: &FlowStep) -> Secret {
    match step {
        FlowStep::Words(words) => words.clone(),
        other => panic!("expected words: {other:?}"),
    }
}

fn positions_of(step: &FlowStep) -> [usize; 3] {
    match step {
        FlowStep::AskWords(positions) => *positions,
        other => panic!("expected positions: {other:?}"),
    }
}

/// An approval, with a failure in the middle.
fn approve_a_device(rig: &Rig, heard: &mut Heard, hidden: &mut Vec<String>) {
    let newcomer = Machine::default();
    let now = Instant::now();
    let mut request = join::start(
        newcomer.host(&rig.world),
        DeviceName::new("thinkpad").expect("name"),
        DeviceSystem::Linux,
        now,
        &MemoryStore::default(),
    )
    .expect("join");
    request.send(now).expect("send");
    let (code, check) = request.codes().expect("codes");
    hidden.extend([code.to_string(), check.to_string()]);
    let code = Secret::new(code.to_string());
    let flow = heard.ask(rig, Request::Approve { code }).id;
    rig.world.answer_instead(|request| {
        (request.method == "PUT" && request.path.ends_with("/reply")).then(Reply::dropped)
    });
    heard.say(rig, flow, Step::CodesMatch);
    rig.world.honest_again();
    let told = heard.say(rig, flow, Step::TryAgain);
    let FlowStep::Added { check, .. } = told.step(flow) else {
        panic!("expected the new code");
    };
    hidden.push(check.expose().to_owned());
    heard.ask(rig, Request::Cancel(flow));
}

#[test]
fn no_word_code_or_invite_is_in_anything_told_kept_or_logged() {
    capture_the_log();
    let mut rig = Rig::new(World::empty());
    rig.start();
    let mut heard = Heard::default();
    let mut hidden = vec![EMAIL.to_owned(), INVITE.to_owned()];

    // Creation, with a failure in the middle.
    let told = heard.ask(
        &rig,
        Request::Create {
            server: rig.server(),
            email: Secret::new(EMAIL),
            invite: Secret::new(INVITE),
            name: "mine".to_owned(),
        },
    );
    let flow = told.id;
    let words = words_of(&told.step(flow));
    let told = heard.say(&rig, flow, Step::WordsWritten);
    let answer = words_at(&words, positions_of(&told.step(flow)));
    rig.world
        .answer_instead(|request| (request.path == "/v1/accounts").then(Reply::dropped));
    heard.say(&rig, flow, Step::AskedWords(answer));
    rig.world.honest_again();
    heard.say(&rig, flow, Step::TryAgain);
    assert_eq!(rig.status(), Status::UpToDate);

    approve_a_device(&rig, &mut heard, &mut hidden);

    // A change of the words.
    let told = heard.ask(
        &rig,
        Request::ChangeWords {
            words: words.clone(),
            seen_by_others: true,
        },
    );
    let flow = told.id;
    let new = words_of(&told.step(flow));
    let told = heard.say(&rig, flow, Step::WordsWritten);
    let answer = words_at(&new, positions_of(&told.step(flow)));
    heard.say(&rig, flow, Step::AskedWords(answer));
    heard.ask(
        &rig,
        Request::TurnOff {
            delete_local: true,
            without_server: false,
        },
    );
    assert_eq!(rig.status(), Status::Off);

    // A join and a recovery, from the same database.
    let told = heard.ask(
        &rig,
        Request::Join {
            server: rig.server(),
            name: "desk".to_owned(),
        },
    );
    let flow = told.id;
    let FlowStep::JoinCode { code, check, .. } = told.step(flow) else {
        panic!("expected a code");
    };
    hidden.extend([code.expose().to_owned(), check.expose().to_owned()]);
    heard.ask(&rig, Request::Cancel(flow));
    heard.ask(
        &rig,
        Request::Recover {
            server: rig.server(),
            email: Secret::new(EMAIL),
            words: new.clone(),
            name: "mine".to_owned(),
        },
    );
    assert_eq!(rig.status(), Status::UpToDate);

    let mut all = heard.0;
    writeln!(all, "{:?}", rig.audit.rows()).expect("write");
    all.push_str(&LINES.lock().unwrap_or_else(PoisonError::into_inner));
    // Single words are common English: three in a row are a leak.
    for words in [&words, &new] {
        let words: Vec<&str> = words.expose().split_ascii_whitespace().collect();
        hidden.extend(words.windows(3).map(|three| three.join(" ")));
        hidden.extend(words.windows(3).map(|three| three.join("\", \"")));
    }
    assert!(all.contains("sync:"), "the log was not captured");
    for text in hidden {
        assert!(!all.contains(&text), "{text} is in what was told");
    }
}
