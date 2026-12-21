//! A fake Hrana server for the tests of this module and of the driver built
//! on it: scripted answers behind a TLS hop (a socket pair, no listener), and
//! a loopback HTTP server for the desktop's plain `http://` endpoints.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use dbflux_egress_http::testing::{Handler, Recorded, TlsHop, reply};
use serde_json::{Value as Json, json};

pub(crate) const HOST: &str = "db.example.test";

/// What the fake server answers: a status and a body.
pub(crate) struct Reply {
    status: u16,
    body: Vec<u8>,
}

impl Reply {
    pub(crate) fn status(status: u16, body: &str) -> Self {
        Self {
            status,
            body: body.as_bytes().to_vec(),
        }
    }

    pub(crate) fn json(body: &Json) -> Self {
        Self::status(200, &body.to_string())
    }
}

/// A server that answers each request with the next reply of the script, and
/// with a 500 once the script has run out.
pub(crate) fn scripted(replies: Vec<Reply>) -> Handler {
    let queue = Mutex::new(VecDeque::from(replies));
    Arc::new(
        move |_: &Recorded| match queue.lock().expect("script").pop_front() {
            Some(next) => reply(
                next.status,
                &[("content-type", "application/json")],
                &next.body,
            ),
            None => reply(500, &[], b"the script ran out"),
        },
    )
}

pub(crate) fn hop(replies: Vec<Reply>) -> TlsHop {
    TlsHop::trusted(&[HOST, "node2.example.test"], scripted(replies))
}

/// The answer to a pipeline of one batch and the autocommit probe.
pub(crate) fn answer(baton: Option<&str>, steps: &[Json], autocommit: bool) -> Reply {
    let step_results: Vec<Json> = steps
        .iter()
        .map(|step| step.get("ok").cloned().unwrap_or(Json::Null))
        .collect();
    let step_errors: Vec<Json> = steps
        .iter()
        .map(|step| step.get("error").cloned().unwrap_or(Json::Null))
        .collect();
    Reply::json(&json!({
        "baton": baton,
        "base_url": null,
        "results": [
            {"type": "ok", "response": {"type": "batch", "result": {
                "step_results": step_results,
                "step_errors": step_errors,
            }}},
            {"type": "ok", "response": {"type": "get_autocommit", "is_autocommit": autocommit}},
        ],
    }))
}

/// A step that succeeded with no rows and `affected` changed rows.
pub(crate) fn done(affected: u64) -> Json {
    json!({"ok": {"cols": [], "rows": [], "affected_row_count": affected,
        "last_insert_rowid": null}})
}

/// A step that returned one row with the integer 1, as `SELECT 1` does.
pub(crate) fn select_one_row() -> Json {
    json!({"ok": {"cols": [{"name": "1", "decltype": null}],
        "rows": [[{"type": "integer", "value": "1"}]],
        "affected_row_count": 0, "last_insert_rowid": null}})
}

/// A step the server could not run.
pub(crate) fn failed(code: &str, message: &str) -> Json {
    json!({"error": {"message": message, "code": code}})
}

/// A step that was skipped because the one before it failed.
pub(crate) fn skipped() -> Json {
    json!({})
}

pub(crate) fn body_of(request: &Recorded) -> Json {
    serde_json::from_slice(&request.body).expect("a JSON request body")
}

pub(crate) fn header_of<'a>(request: &'a Recorded, name: &str) -> Option<&'a str> {
    request
        .headers
        .iter()
        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

/// The body of a scripted reply, for a server that is not a `TlsHop`.
pub(crate) fn body_of_bytes(reply: &Reply) -> String {
    String::from_utf8(reply.body.clone()).expect("a UTF-8 body")
}

/// A loopback HTTP/1.1 server that answers each request with the next body
/// and keeps what it received.
pub(crate) fn serve_plain(bodies: Vec<String>) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    let received = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&received);
    std::thread::spawn(move || {
        let mut bodies = bodies.into_iter();
        for mut stream in listener.incoming().flatten() {
            let mut request = Vec::new();
            let mut buffer = [0_u8; 4096];
            let complete = loop {
                let read = stream.read(&mut buffer).unwrap_or(0);
                if read == 0 {
                    break false;
                }
                request.extend_from_slice(&buffer[..read]);
                if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..end]).to_lowercase();
                    let length = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length: "))
                        .and_then(|value| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        break true;
                    }
                }
            };
            if !complete {
                continue;
            }
            log.lock()
                .expect("log")
                .push(String::from_utf8_lossy(&request).into_owned());
            let body = bodies.next().unwrap_or_default();
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            if stream.write_all(head.as_bytes()).is_ok() {
                stream.write_all(body.as_bytes()).ok();
            }
        }
    });
    (url, received)
}
