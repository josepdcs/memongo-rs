//! The few commands memongo runs on mongod (to initiate a replica set, create
//! the root user and load fixtures), sent as `OP_MSG` so that no driver is
//! needed. Before the root user exists, the localhost exception allows them.

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use bson::{Bson, Document};

const OP_MSG: i32 = 2013;
const HEADER_LEN: usize = 16;
/// Flag bits and the kind byte of the body section precede the document.
const BODY_OFFSET: usize = 5;
/// mongod's own message size limit.
const MAX_MESSAGE_LEN: usize = 48_000_000;

#[derive(Debug)]
pub(crate) enum CommandError {
    /// The deadline passed.
    Timeout,
    Io(io::Error),
    /// mongod rejected the command.
    Server {
        code: i32,
        message: String,
    },
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CommandError::Timeout => f.write_str("timed out"),
            CommandError::Io(e) => write!(f, "{e}"),
            CommandError::Server { code, message } => write!(f, "{message} (code {code})"),
        }
    }
}

impl From<io::Error> for CommandError {
    fn from(e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => CommandError::Timeout,
            _ => CommandError::Io(e),
        }
    }
}

/// A connection to the mongod on `localhost`; every operation on it fails
/// with [`CommandError::Timeout`] once `deadline` passes.
pub(crate) struct Connection {
    stream: TcpStream,
    deadline: Instant,
    request_id: i32,
}

impl Connection {
    /// Connects, retrying until `deadline`.
    pub(crate) fn open(port: u16, deadline: Instant) -> Result<Self, CommandError> {
        loop {
            let mut last = io::Error::from(io::ErrorKind::AddrNotAvailable);
            // What `localhost` stands for, without a lookup, which could
            // outlast the deadline.
            for ip in [
                IpAddr::from(Ipv4Addr::LOCALHOST),
                Ipv6Addr::LOCALHOST.into(),
            ] {
                match TcpStream::connect_timeout(&(ip, port).into(), remaining(deadline)?) {
                    Ok(stream) => {
                        return Ok(Connection {
                            stream,
                            deadline,
                            request_id: 0,
                        });
                    }
                    Err(e) => last = e,
                }
            }
            if remaining(deadline)? < Duration::from_millis(50) {
                return Err(last.into());
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    pub(crate) fn set_deadline(&mut self, deadline: Instant) {
        self.deadline = deadline;
    }

    /// Runs `command` on database `db` and returns mongod's reply.
    pub(crate) fn run(
        &mut self,
        db: &str,
        mut command: Document,
    ) -> Result<Document, CommandError> {
        command.insert("$db", db);
        self.request_id += 1;
        let message = encode(self.request_id, 0, &command)?;
        self.write(&message)?;

        let mut header = [0; HEADER_LEN];
        self.read(&mut header)?;
        let len = usize::try_from(i32_at(&header, 0)).unwrap_or(0);
        if !(HEADER_LEN + BODY_OFFSET..=MAX_MESSAGE_LEN).contains(&len)
            || i32_at(&header, 12) != OP_MSG
        {
            return Err(invalid("unexpected reply from mongod").into());
        }
        let mut body = vec![0; len - HEADER_LEN];
        self.read(&mut body)?;
        check(decode(&body)?)
    }

    /// `write_all` bounded by the deadline as a whole.
    fn write(&mut self, mut buf: &[u8]) -> Result<(), CommandError> {
        while !buf.is_empty() {
            self.stream
                .set_write_timeout(Some(remaining(self.deadline)?))?;
            match self.stream.write(buf) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
                Ok(n) => buf = &buf[n..],
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// `read_exact` bounded by the deadline as a whole.
    fn read(&mut self, mut buf: &mut [u8]) -> Result<(), CommandError> {
        while !buf.is_empty() {
            self.stream
                .set_read_timeout(Some(remaining(self.deadline)?))?;
            match self.stream.read(buf) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()),
                Ok(n) => buf = &mut buf[n..],
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

/// The time left until `deadline`, never zero.
fn remaining(deadline: Instant) -> Result<Duration, CommandError> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        Err(CommandError::Timeout)
    } else {
        Ok(left)
    }
}

pub(crate) fn invalid(message: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn i32_at(bytes: &[u8], at: usize) -> i32 {
    i32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"))
}

/// A whole `OP_MSG` message with `document` as its body.
fn encode(request_id: i32, response_to: i32, document: &Document) -> io::Result<Vec<u8>> {
    let mut body = Vec::new();
    document.to_writer(&mut body).map_err(invalid)?;
    let len = HEADER_LEN + BODY_OFFSET + body.len();
    let len = i32::try_from(len).map_err(invalid)?;
    let mut message = Vec::new();
    for field in [len, request_id, response_to, OP_MSG, 0] {
        message.extend(field.to_le_bytes());
    }
    message.push(0);
    message.extend(body);
    Ok(message)
}

/// The document of an `OP_MSG`, given everything after the header.
fn decode(body: &[u8]) -> io::Result<Document> {
    match body.get(BODY_OFFSET - 1) {
        Some(0) => Document::from_reader(&body[BODY_OFFSET..]).map_err(invalid),
        _ => Err(invalid("unexpected reply from mongod")),
    }
}

fn check(reply: Document) -> Result<Document, CommandError> {
    let number = |key| match reply.get(key) {
        Some(Bson::Double(n)) => Some(*n as i64),
        Some(Bson::Int32(n)) => Some(i64::from(*n)),
        Some(Bson::Int64(n)) => Some(*n),
        _ => None,
    };
    if number("ok") == Some(1) {
        return Ok(reply);
    }
    Err(CommandError::Server {
        code: number("code").and_then(|c| c.try_into().ok()).unwrap_or(0),
        message: reply
            .get_str("errmsg")
            .unwrap_or("command failed")
            .to_string(),
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use bson::doc;
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    /// A fake mongod answering one connection with `reply(command)`, or not
    /// at all if that is `None`. Returns its port and the commands received.
    pub(crate) fn fake_server(
        reply: impl Fn(&Document) -> Option<Document> + Send + 'static,
    ) -> (u16, Arc<Mutex<Vec<Document>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let received = Arc::new(Mutex::new(Vec::new()));
        let log = received.clone();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut header = [0; HEADER_LEN];
            while stream.read_exact(&mut header).is_ok() {
                let mut body = vec![0; i32_at(&header, 0) as usize - HEADER_LEN];
                stream.read_exact(&mut body).unwrap();
                let command = decode(&body).unwrap();
                log.lock().unwrap().push(command.clone());
                if let Some(r) = reply(&command) {
                    let message = encode(0, i32_at(&header, 4), &r).unwrap();
                    stream.write_all(&message).unwrap();
                }
            }
        });
        (port, received)
    }

    fn deadline(ms: u64) -> Instant {
        Instant::now() + Duration::from_millis(ms)
    }

    #[test]
    fn runs_commands_and_reports_server_errors() {
        let (port, received) = fake_server(|c| {
            Some(if c.contains_key("ping") {
                doc! { "ok": 1.0 }
            } else {
                doc! { "ok": 0.0, "code": 59, "errmsg": "no such command" }
            })
        });
        let mut c = Connection::open(port, deadline(5000)).unwrap();
        c.run("admin", doc! { "ping": 1 }).unwrap();
        let err = c.run("admin", doc! { "nope": 1 }).unwrap_err();
        assert!(
            matches!(err, CommandError::Server { code: 59, .. }),
            "{err}"
        );
        assert_eq!(err.to_string(), "no such command (code 59)");
        assert_eq!(
            received.lock().unwrap()[0],
            doc! { "ping": 1, "$db": "admin" }
        );
    }

    #[test]
    fn a_slow_reader_cannot_stretch_the_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut chunk = vec![0; 256 * 1024];
            while stream.read(&mut chunk).is_ok_and(|n| n > 0) {
                thread::sleep(Duration::from_millis(100));
            }
        });
        let mut c = Connection::open(port, deadline(500)).unwrap();
        let start = Instant::now();
        let big = "x".repeat(15_000_000);
        let err = c.run("admin", doc! { "ping": big }).unwrap_err();
        assert!(matches!(err, CommandError::Timeout), "{err}");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "{:?}",
            start.elapsed()
        );
    }

    #[test]
    fn a_silent_server_times_out() {
        let (port, _) = fake_server(|_| None);
        let mut c = Connection::open(port, deadline(300)).unwrap();
        let err = c.run("admin", doc! { "ping": 1 }).unwrap_err();
        assert!(matches!(err, CommandError::Timeout), "{err}");
    }
}
