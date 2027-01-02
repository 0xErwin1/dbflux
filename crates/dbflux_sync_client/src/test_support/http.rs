use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex, mpsc::Receiver},
    thread,
    time::Duration,
};

use dbflux_sync_protocol::Origin;

#[derive(Debug, Clone)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub(crate) query: String,
    pub(crate) bearer: Option<String>,
    pub(crate) body: Vec<u8>,
}

impl Request {
    pub(crate) fn segments(&self) -> Vec<&str> {
        self.path
            .split('/')
            .filter(|part| !part.is_empty())
            .collect()
    }

    pub(crate) fn after(&self) -> u64 {
        self.query
            .strip_prefix("after=")
            .map_or(0, |after| after.parse().unwrap())
    }

    pub(crate) fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap()
    }
}

#[derive(Debug, Clone)]
pub struct Reply {
    pub(crate) status: u16,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
    /// Closes the connection without a byte.
    pub(crate) dropped: bool,
    /// Waits this long before the last byte of the body.
    pub(crate) stall: Option<Duration>,
    /// Sends the head at once, and the body when it arrives here. The answer
    /// ends with the sender.
    pub(crate) stream: Option<Arc<Mutex<Receiver<Vec<u8>>>>>,
}

impl Reply {
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: body.into(),
            stall: None,
            stream: None,
            dropped: false,
        }
    }

    pub fn dropped() -> Self {
        Self {
            dropped: true,
            ..Self::new(200, "")
        }
    }

    pub fn json(value: serde_json::Value) -> Self {
        Self::new(200, serde_json::to_vec(&value).unwrap())
    }

    pub fn error(status: u16, code: &str) -> Self {
        Self::new(status, format!(r#"{{"error":"{code}"}}"#))
    }

    /// Asks to be left alone for `seconds`.
    pub fn busy(seconds: u64) -> Self {
        Self::error(503, "busy").header("Retry-After", &seconds.to_string())
    }

    pub(crate) fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }
}

type Handler = dyn Fn(&Request) -> Reply + Send + Sync;

pub(crate) struct TestServer {
    pub(crate) origin: Origin,
    seen: Arc<Mutex<Vec<Request>>>,
}

impl TestServer {
    pub(crate) fn start(handler: impl Fn(&Request) -> Reply + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let handler: Arc<Handler> = Arc::new(handler);
        let log = Arc::clone(&seen);

        thread::spawn(move || {
            for stream in listener.incoming() {
                let (handler, log) = (Arc::clone(&handler), Arc::clone(&log));
                thread::spawn(move || serve(stream.unwrap(), &*handler, &log));
            }
        });

        Self {
            origin: Origin::new(format!("http://127.0.0.1:{port}")).unwrap(),
            seen,
        }
    }

    pub(crate) fn seen(&self) -> Vec<Request> {
        self.seen.lock().unwrap().clone()
    }

    pub(crate) fn count(&self, method: &str, path: &str) -> usize {
        self.seen()
            .iter()
            .filter(|request| request.method == method && request.path == path)
            .count()
    }
}

fn serve(stream: TcpStream, handler: &Handler, log: &Mutex<Vec<Request>>) {
    let Some(request) = read_request(&stream) else {
        return;
    };
    log.lock().unwrap().push(request.clone());
    let reply = handler(&request);
    if reply.dropped {
        return;
    }

    // A client that gave up on an oversize or stalled answer breaks the pipe.
    if let Err(error) = write_reply(stream, &reply) {
        eprintln!("test server: {error}");
    }
}

fn read_request(stream: &TcpStream) -> Option<Request> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let (mut bearer, mut length) = (None, 0);

    loop {
        let mut header = String::new();
        reader.read_line(&mut header).ok()?;
        let Some((name, value)) = header.trim().split_once(':') else {
            break;
        };
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.trim().parse().ok()?,
            "authorization" => bearer = value.trim().strip_prefix("Bearer ").map(str::to_owned),
            _ => {}
        }
    }

    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;

    Some(Request {
        method,
        path: path.to_owned(),
        query: query.to_owned(),
        bearer,
        body,
    })
}

fn write_reply(mut stream: TcpStream, reply: &Reply) -> std::io::Result<()> {
    let mut head = format!("HTTP/1.1 {} X\r\nConnection: close\r\n", reply.status);
    if reply.stream.is_none() {
        head.push_str(&format!("Content-Length: {}\r\n", reply.body.len()));
    }
    for (name, value) in &reply.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes())?;
    if let Some(body) = &reply.stream {
        stream.flush()?;
        return match body.lock().unwrap().recv() {
            Ok(body) => stream.write_all(&body),
            Err(_) => Ok(()),
        };
    }

    match reply.stall {
        Some(stall) => {
            let held = reply.body.len().saturating_sub(1);
            stream.write_all(&reply.body[..held])?;
            stream.flush()?;
            thread::sleep(stall);
            stream.write_all(&reply.body[held..])
        }
        None => stream.write_all(&reply.body),
    }
}
