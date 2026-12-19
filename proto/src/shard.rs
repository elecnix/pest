//! A shard: one thread, one epoll loop, and every session whose id falls to it. A session in flight costs a
//! `Flight`; a session that waits for its inbox costs nothing here.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::answer::{error_message, AnswerState, Buffers, Source};
use crate::http::{self, Decoder, EventSplitter};
use crate::tls;
use crate::journal::{put_short, Journal, Kind};
use crate::provider::{self, Api};
use crate::request::{self, Cursor, Piece};
use crate::scan::Seg;
use crate::session::{self, Meta, Store};
use crate::state::{Fold, Record, Step};
use crate::sys::{self, Bell, EpollEvent, Epoll, EPOLLERR, EPOLLHUP, EPOLLIN, EPOLLOUT};
use crate::tools;
use crate::units::{self, Done, Units};

pub enum Command {
    Advance(String),
    Bash(Done),
    /// A worker finished call `call` of turn `turn`.
    Worker { session: String, turn: u32, call: u16, outcome: Result<String, String> },
}

pub struct Mailbox {
    pub queue: Mutex<VecDeque<Command>>,
    pub bell: Bell,
}

impl Mailbox {
    pub fn new() -> io::Result<Mailbox> {
        Ok(Mailbox { queue: Mutex::new(VecDeque::new()), bell: Bell::new()? })
    }

    pub fn post(&self, command: Command) {
        self.queue.lock().unwrap().push_back(command);
        self.bell.ring();
    }
}

enum Phase {
    Connecting,
    /// The TLS handshake, which ends with the kernel holding the keys.
    Handshaking(Box<tls::Handshake>),
    /// The request's head, then its pieces. `sent` counts the bytes of the current one already sent.
    Sending { head: Vec<u8>, cursor: Cursor, piece: Option<Piece>, sent: u64 },
    Receiving,
}

/// A session waiting for the model. Its heap parts are its id and, while it sends, the request's head.
struct Flight {
    id: String,
    api: Api,
    stream: bool,
    turn: u32,
    socket: OwnedFd,
    /// The kernel holds TLS keys for the socket, so reads go through `tls::read`.
    secure: bool,
    phase: Phase,
    journal: Journal,
    prefix: File,
    spool: File,
    spool_len: u64,
    decoder: Decoder,
    events: EventSplitter,
    answer: AnswerState,
    attempt: u32,
}

enum Busy {
    Flight(usize),
    Bash,
    /// A worker thread runs one of its calls.
    Worker,
    /// Waiting to try a request again, for the `attempt`-th time.
    Retry { attempt: u32 },
}

pub struct Shard {
    pub index: usize,
    store: Arc<Store>,
    mailbox: Arc<Mailbox>,
    units: Arc<Units>,
    epoll: Epoll,
    flights: Vec<Option<Flight>>,
    free: Vec<usize>,
    busy: HashMap<String, Busy>,
    timers: BTreeSet<(Instant, String)>,
    /// Sessions whose journal this process has checked since it started. 8 bytes each, plus the id.
    checked: HashSet<String>,
    buffers: Buffers,
    addresses: HashMap<(String, u16), [u8; 4]>,
}

const BELL: u64 = u64::MAX;
const MAX_DELAY: Duration = Duration::from_secs(300);

#[derive(Debug)]
enum Failure {
    /// Try again later: the server or the network failed.
    Again(String),
    /// Record the failure and stop: the request or the answer is wrong.
    Stop(String),
}

impl Shard {
    pub fn new(index: usize, store: Arc<Store>, mailbox: Arc<Mailbox>, units: Arc<Units>) -> io::Result<Shard> {
        let epoll = Epoll::new()?;
        epoll.add(mailbox.bell.fd(), EPOLLIN, BELL)?;
        Ok(Shard { index, store, mailbox, units, epoll, flights: Vec::new(), free: Vec::new(), busy: HashMap::new(), timers: BTreeSet::new(), checked: HashSet::new(), buffers: Buffers::new(), addresses: HashMap::new() })
    }

    pub fn run(mut self) -> ! {
        let mut events = vec![EpollEvent { events: 0, data: 0 }; 256];
        loop {
            let timeout = match self.timers.first() {
                Some((at, _)) => at.saturating_duration_since(Instant::now()).as_millis().min(i32::MAX as u128) as i32,
                None => -1,
            };
            let n = self.epoll.wait(&mut events, timeout).expect("epoll_wait");
            for event in &events[..n] {
                let data = event.data;
                let mask = event.events;
                if data == BELL {
                    self.mailbox.bell.clear();
                    let commands: Vec<Command> = self.mailbox.queue.lock().unwrap().drain(..).collect();
                    for command in commands {
                        match command {
                            Command::Advance(id) => {
                                if !self.busy.contains_key(&id) {
                                    self.advance(&id);
                                }
                            }
                            Command::Bash(done) => self.bash_done(done),
                            Command::Worker { session, turn, call, outcome } => self.worker_done(&session, turn, call, outcome),
                        }
                    }
                } else {
                    self.on_ready(data as usize, mask);
                }
            }
            let now = Instant::now();
            while let Some((at, _)) = self.timers.first() {
                if *at > now {
                    break;
                }
                let (_, id) = self.timers.pop_first().unwrap();
                let attempt = match self.busy.remove(&id) {
                    Some(Busy::Retry { attempt }) => attempt,
                    other => {
                        if let Some(b) = other {
                            self.busy.insert(id.clone(), b);
                        }
                        continue;
                    }
                };
                self.advance_with(&id, attempt);
            }
        }
    }

    fn open_journal(&mut self, id: &str) -> io::Result<Journal> {
        let path = self.store.dir(id).join("journal");
        if self.checked.insert(id.to_string()) {
            Journal::open(&path)
        } else {
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            let end = file.metadata()?.len();
            Ok(Journal { file, end })
        }
    }

    fn fold(journal: &Journal) -> io::Result<Fold> {
        let mut fold = Fold::default();
        let mut head = [0u8; 6];
        journal.walk(|place| {
            let n = (place.length as usize).min(6);
            use std::os::unix::fs::FileExt;
            journal.file.read_exact_at(&mut head[..n], place.payload_offset())?;
            if let Some(record) = Record::read(place.kind, &head[..n]) {
                fold.add(record);
            }
            Ok(true)
        })?;
        Ok(fold)
    }

    fn advance(&mut self, id: &str) {
        self.advance_with(id, 0)
    }

    /// Takes the session as far as it can go without waiting.
    fn advance_with(&mut self, id: &str, attempt: u32) {
        if let Err(e) = self.try_advance(id, attempt) {
            eprintln!("rattle-agent: session {id}: {e}");
            // A session whose files fail is left alone until something wakes it again.
        }
    }

    fn try_advance(&mut self, id: &str, attempt: u32) -> io::Result<()> {
        let meta = Meta::read(&self.store.dir(id))?;
        if Meta::stopped(&self.store.dir(id)) {
            return Ok(());
        }
        let has_parent = !meta.parent.is_empty();
        loop {
            let mut journal = self.open_journal(id)?;
            let fold = Self::fold(&journal)?;
            if fold.may_read_inbox(has_parent) && self.read_inbox(&meta, &mut journal)? {
                continue;
            }
            match fold.step(has_parent) {
                Step::Idle => return Ok(()),
                Step::Ask { turn, again } => {
                    if !again {
                        journal.append(Kind::Asked, &turn.to_le_bytes())?;
                    }
                    return self.ask(&meta, journal, turn, attempt);
                }
                Step::Run { turn, call, again } => {
                    let found = tools::find_call(&journal, meta.api, call, &mut self.buffers);
                    let call_ref = match found {
                        Ok(c) => c,
                        Err(e) => {
                            eprintln!("rattle-agent: session {id}: call {call} of turn {turn}: {e}");
                            return Ok(());
                        }
                    };
                    if !again {
                        let mut payload = call.to_le_bytes().to_vec();
                        put_short(&mut payload, call_ref.id.as_bytes());
                        journal.append(Kind::Started, &payload)?;
                    }
                    if call_ref.name.as_str() == "bash" {
                        return self.bash(&meta, &journal, &call_ref, again);
                    }
                    match tools::job(&self.store, &meta, &journal, &call_ref, &mut self.buffers) {
                        Some(Ok(job)) => {
                            self.busy.insert(meta.id.clone(), Busy::Worker);
                            let mailbox = self.mailbox.clone();
                            let session = meta.id.clone();
                            let (turn, call) = (call_ref.turn, call_ref.call);
                            std::thread::spawn(move || {
                                let outcome = job.run();
                                mailbox.post(Command::Worker { session, turn, call, outcome });
                            });
                            return Ok(());
                        }
                        Some(Err(e)) => {
                            tools::write_result(&mut journal, meta.api, &call_ref, &Err(e), &mut self.buffers)?;
                            continue;
                        }
                        None => {}
                    }
                    tools::run_inline(&self.store, &meta, &mut journal, &call_ref, &mut self.buffers)?;
                }
                Step::Report { turn } => {
                    self.report(&meta, &journal, turn)?;
                    journal.append(Kind::Reported, &turn.to_le_bytes())?;
                }
            }
        }
    }

    /// Moves the inbox's new messages into the journal. Gives whether it moved any.
    fn read_inbox(&mut self, meta: &Meta, journal: &mut Journal) -> io::Result<bool> {
        let dir = self.store.dir(&meta.id);
        let mut moved = false;
        for name in session::inbox_files(&dir)? {
            let path = dir.join("inbox").join(&name);
            if session::has_input(journal, &name)? {
                fs::remove_file(&path)?;
                continue;
            }
            let file = match File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let size = file.metadata()?.len();
            // The body starts after the header line.
            let mut head = [0u8; 1024];
            use std::os::unix::fs::FileExt;
            let n = file.read_at(&mut head, 0)?;
            let start = head[..n].iter().position(|&b| b == b'\n').map(|i| i as u64 + 1).unwrap_or(0);
            let mut pending = journal.pending();
            let mut first = Vec::new();
            put_short(&mut first, name.as_bytes());
            first.extend_from_slice(provider::INPUT_START);
            journal.write_pending(&mut pending, &first)?;
            let mut at = start;
            while at < size {
                let n = file.read_at(&mut self.buffers.read, at)?;
                if n == 0 {
                    break;
                }
                self.buffers.escape.clear();
                crate::answer::escape_text(&mut self.buffers.escape, &self.buffers.read[..n]);
                journal.write_pending(&mut pending, &self.buffers.escape)?;
                at += n as u64;
            }
            journal.write_pending(&mut pending, provider::INPUT_END)?;
            journal.finish_pending(pending, Kind::Input, &mut self.buffers.scan)?;
            fs::remove_file(&path)?;
            moved = true;
        }
        Ok(moved)
    }

    fn report(&mut self, meta: &Meta, journal: &Journal, turn: u32) -> io::Result<()> {
        // A failed turn has a `Failed` record; its message is the report.
        let mut failure: Option<Vec<u8>> = None;
        journal.walk(|place| {
            if place.kind == Kind::Failed {
                let mut payload = vec![0u8; place.length as usize];
                use std::os::unix::fs::FileExt;
                journal.file.read_exact_at(&mut payload, place.payload_offset())?;
                if payload.len() >= 4 && u32::from_le_bytes(payload[..4].try_into().unwrap()) == turn {
                    failure = Some(payload[4..].to_vec());
                }
            }
            Ok(true)
        })?;
        let name = format!("r-{}-{}", meta.id, turn);
        let api = meta.api;
        let buffers = &mut self.buffers;
        self.store.deliver(&meta.parent, &name, &meta.id, "message", &mut |file| {
            match &failure {
                Some(why) => {
                    write!(file, "Agent {} ({}) failed: ", meta.name, meta.id)?;
                    file.write_all(why)
                }
                None => {
                    write!(file, "Agent {} ({}) answered:\n\n", meta.name, meta.id)?;
                    tools::answer_text(journal, api, buffers, &mut |p| file.write_all(p)).map_err(io::Error::other)
                }
            }
        })
    }

    fn bash(&mut self, meta: &Meta, journal: &Journal, call: &tools::CallRef, again: bool) -> io::Result<()> {
        let command = tools::argument_text(journal, meta.api, call, "command", 1 << 20, &mut self.buffers);
        let timeout = tools::argument_number(journal, meta.api, call, "timeout", &mut self.buffers).ok().flatten().unwrap_or(600).clamp(1, 86_400);
        let output = self.store.dir(&meta.id).join("out").join(format!("{}-{}", call.turn, call.call));
        match command {
            Ok(Some(command)) => {
                if !again {
                    File::create(&output)?;
                }
                self.busy.insert(meta.id.clone(), Busy::Bash);
                self.units.run(self.index, &meta.id, call.turn, call.call, command.into_bytes(), meta.cwd.clone(), output.to_string_lossy().into_owned(), timeout, again)
            }
            Ok(None) | Err(_) => {
                let why = match command {
                    Ok(None) => "command is required".to_string(),
                    Err(e) => e,
                    _ => unreachable!(),
                };
                let mut journal = self.open_journal(&meta.id)?;
                let mut writer = tools::ResultWriter::begin(&mut journal, meta.api, call)?;
                writer.text(b"error: ");
                writer.text(why.as_bytes());
                writer.finish(&mut self.buffers.scan)?;
                self.mailbox.post(Command::Advance(meta.id.clone()));
                Ok(())
            }
        }
    }

    fn bash_done(&mut self, done: Done) {
        self.busy.remove(&done.session);
        let result = (|| -> io::Result<()> {
            let meta = Meta::read(&self.store.dir(&done.session))?;
            let mut journal = self.open_journal(&done.session)?;
            let fold = Self::fold(&journal)?;
            // Only the call that the journal waits for takes the result.
            if fold.step(!meta.parent.is_empty()) != (Step::Run { turn: done.turn, call: done.call, again: true }) {
                return Ok(());
            }
            let call = tools::find_call(&journal, meta.api, done.call, &mut self.buffers).map_err(io::Error::other)?;
            let output = self.store.dir(&meta.id).join("out").join(format!("{}-{}", done.turn, done.call));
            tools::bash_result(&mut journal, meta.api, &call, &output, &done.status, &mut self.buffers)?;
            Ok(())
        })();
        if let Err(e) = result {
            eprintln!("rattle-agent: session {}: {e}", done.session);
        }
        self.units.collect(&done.unit);
        let _ = fs::remove_file(self.store.dir(&done.session).join("out").join(format!("{}-{}", done.turn, done.call)));
        self.advance(&done.session);
    }

    fn worker_done(&mut self, session: &str, turn: u32, call: u16, outcome: Result<String, String>) {
        self.busy.remove(session);
        let result = (|| -> io::Result<()> {
            let meta = Meta::read(&self.store.dir(session))?;
            let mut journal = self.open_journal(session)?;
            let fold = Self::fold(&journal)?;
            // Only the call that the journal waits for takes the result.
            if fold.step(!meta.parent.is_empty()) != (Step::Run { turn, call, again: true }) {
                return Ok(());
            }
            let call_ref = tools::find_call(&journal, meta.api, call, &mut self.buffers).map_err(io::Error::other)?;
            tools::write_result(&mut journal, meta.api, &call_ref, &outcome, &mut self.buffers)
        })();
        if let Err(e) = result {
            eprintln!("rattle-agent: session {session}: {e}");
        }
        self.advance(session);
    }

    fn address(&mut self, host: &str, port: u16) -> io::Result<[u8; 4]> {
        if let Some(a) = self.addresses.get(&(host.to_string(), port)) {
            return Ok(*a);
        }
        use std::net::ToSocketAddrs;
        let found = (host, port).to_socket_addrs()?.find_map(|a| match a.ip() {
            std::net::IpAddr::V4(v4) => Some(v4.octets()),
            _ => None,
        });
        let a = found.ok_or_else(|| io::Error::other(format!("{host} has no IPv4 address")))?;
        self.addresses.insert((host.to_string(), port), a);
        Ok(a)
    }

    fn ask(&mut self, meta: &Meta, journal: Journal, turn: u32, attempt: u32) -> io::Result<()> {
        let url = http::parse_url(&meta.base_url).map_err(io::Error::other)?;
        let dir = self.store.dir(&meta.id);
        let prefix = File::open(dir.join("prefix"))?;
        let spool = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(dir.join("spool").join(turn.to_string()))?;
        let address = self.address(&url.host, url.port)?;
        let socket = sys::connect_start(address, url.port)?;
        let answer = AnswerState::begin(&journal, meta.api, turn)?;
        let flight = Flight { id: meta.id.clone(), api: meta.api, stream: meta.stream, turn, socket, secure: false, phase: Phase::Connecting, journal, prefix, spool, spool_len: 0, decoder: Decoder::new(), events: EventSplitter::new(), answer, attempt };
        let slot = match self.free.pop() {
            Some(s) => s,
            None => {
                self.flights.push(None);
                self.flights.len() - 1
            }
        };
        self.epoll.add(flight.socket.as_raw_fd(), EPOLLOUT, slot as u64)?;
        self.busy.insert(meta.id.clone(), Busy::Flight(slot));
        self.flights[slot] = Some(flight);
        Ok(())
    }

    fn on_ready(&mut self, slot: usize, mask: u32) {
        let Some(mut flight) = self.flights.get_mut(slot).and_then(Option::take) else { return };
        let outcome = self.progress(&mut flight, mask);
        match outcome {
            Ok(false) => self.flights[slot] = Some(flight),
            Ok(true) => self.land(slot, flight, None),
            Err(failure) => self.land(slot, flight, Some(failure)),
        }
    }

    /// Moves the request on. Gives whether the whole answer is in.
    fn progress(&mut self, flight: &mut Flight, mask: u32) -> Result<bool, Failure> {
        let fd = flight.socket.as_raw_fd();
        if let Phase::Connecting = flight.phase {
            if let Err(e) = sys::connect_result(fd) {
                return Err(Failure::Again(format!("connecting: {e}")));
            }
            let url = http::parse_url(&self.meta_url(&flight.id)).map_err(Failure::Stop)?;
            if url.tls {
                let config = tls::config().map_err(|e| Failure::Stop(e.to_string()))?;
                let handshake = tls::Handshake::new(config, &url.host).map_err(|e| Failure::Stop(e.to_string()))?;
                flight.phase = Phase::Handshaking(Box::new(handshake));
            } else {
                flight.phase = self.sending(flight, &url)?;
            }
        }
        if let Phase::Handshaking(handshake) = &mut flight.phase {
            let slot = self.slot_of(&flight.id) as u64;
            match handshake.step(fd) {
                Ok(tls::Wait::Read) => {
                    let _ = self.epoll.modify(fd, EPOLLIN, slot);
                    return Ok(false);
                }
                Ok(tls::Wait::Write) => {
                    let _ = self.epoll.modify(fd, EPOLLOUT, slot);
                    return Ok(false);
                }
                Ok(tls::Wait::Done) => {}
                Err(e) if e.kind() == io::ErrorKind::InvalidData => return Err(Failure::Stop(format!("TLS: {e}"))),
                Err(e) => return Err(Failure::Again(format!("TLS: {e}"))),
            }
            let Phase::Handshaking(handshake) = std::mem::replace(&mut flight.phase, Phase::Connecting) else { unreachable!() };
            handshake.into_kernel(fd).map_err(|e| Failure::Stop(format!("kernel TLS: {e}")))?;
            flight.secure = true;
            let url = http::parse_url(&self.meta_url(&flight.id)).map_err(Failure::Stop)?;
            flight.phase = self.sending(flight, &url)?;
            let _ = self.epoll.modify(fd, EPOLLOUT, slot);
        }
        if let Phase::Sending { head, cursor, piece, sent } = &mut flight.phase {
            loop {
                if !head.is_empty() {
                    match sys::write_fd(fd, head) {
                        Ok(n) => {
                            head.drain(..n);
                            continue;
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                        Err(e) => return Err(Failure::Again(format!("sending: {e}"))),
                    }
                }
                if piece.is_none() {
                    *piece = cursor.next(&flight.journal).map_err(|e| Failure::Again(e.to_string()))?;
                    *sent = 0;
                    if piece.is_none() {
                        break;
                    }
                }
                let current = piece.unwrap();
                let left = current.length() - *sent;
                if left == 0 {
                    *piece = None;
                    continue;
                }
                let result = match current {
                    Piece::Fixed(bytes) => sys::write_fd(fd, &bytes[*sent as usize..]).map(|n| n as u64),
                    Piece::Prefix { .. } => http::send_range(fd, flight.prefix.as_raw_fd(), *sent, left),
                    Piece::Range { offset, .. } => http::send_range(fd, flight.journal.file.as_raw_fd(), offset + *sent, left),
                };
                match result {
                    Ok(0) => return Err(Failure::Again("a file ended early".into())),
                    Ok(n) => *sent += n,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                    Err(e) => return Err(Failure::Again(format!("sending: {e}"))),
                }
            }
            *head = Vec::new();
            flight.phase = Phase::Receiving;
            let _ = self.epoll.modify(fd, EPOLLIN, self.slot_of(&flight.id) as u64);
            return Ok(false);
        }
        if mask & (EPOLLIN | EPOLLHUP | EPOLLERR) == 0 {
            return Ok(false);
        }
        loop {
            let read = if flight.secure { tls::read(fd, &mut self.buffers.read) } else { sys::read_fd(fd, &mut self.buffers.read) };
            let n = match read {
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                Err(e) => return Err(Failure::Again(format!("receiving: {e}"))),
            };
            if n == 0 {
                flight.decoder.finish().map_err(|e| Failure::Again(e.to_string()))?;
                return self.complete(flight).map(|_| true);
            }
            let bytes = self.buffers.read[..n].to_vec();
            let mut ranges: Vec<(u64, u64)> = Vec::new();
            let spool = &mut flight.spool;
            let spool_len = &mut flight.spool_len;
            let events = &mut flight.events;
            flight
                .decoder
                .feed(&bytes, &mut |body| {
                    spool.write_all(body)?;
                    *spool_len += body.len() as u64;
                    events.feed(body, &mut |a, b| ranges.push((a, b)));
                    Ok(())
                })
                .map_err(Failure::Stop)?;
            // An error's body is plain JSON, so its events mean nothing.
            if flight.stream && flight.decoder.status == 200 {
                for (a, b) in ranges {
                    let source = Source { file: &flight.spool, start: a, end: b, sse: true, list: false };
                    flight.answer.event(&flight.journal, source, &mut self.buffers).map_err(Failure::Stop)?;
                }
            }
            if flight.decoder.is_done() {
                return self.complete(flight).map(|_| true);
            }
        }
    }

    fn slot_of(&self, id: &str) -> usize {
        match self.busy.get(id) {
            Some(Busy::Flight(slot)) => *slot,
            _ => usize::MAX,
        }
    }

    /// The phase that sends the request: its head, then its body from the files.
    fn sending(&self, flight: &Flight, url: &http::Url) -> Result<Phase, Failure> {
        let prefix_len = flight.prefix.metadata().map_err(|e| Failure::Again(e.to_string()))?.len();
        let length = request::body_length(&flight.journal, flight.api, prefix_len).map_err(|e| Failure::Again(e.to_string()))?;
        let mut headers = String::new();
        if flight.api == Api::Messages {
            headers.push_str("anthropic-version: 2023-06-01\r\n");
        }
        if flight.stream {
            headers.push_str("Accept: text/event-stream\r\n");
        }
        let meta = Meta::read(&self.store.dir(&flight.id)).map_err(|e| Failure::Again(e.to_string()))?;
        if let Some(key) = meta.key().map_err(|e| Failure::Again(e.to_string()))? {
            headers.push_str(&format!("Authorization: Bearer {key}\r\nx-api-key: {key}\r\n"));
        }
        let head = http::request_head(url, flight.api.path(), length, &headers);
        Ok(Phase::Sending { head, cursor: Cursor::new(flight.api, prefix_len), piece: None, sent: 0 })
    }

    fn meta_url(&self, id: &str) -> String {
        Meta::read(&self.store.dir(id)).map(|m| m.base_url).unwrap_or_default()
    }

    /// The whole answer is in the spool: read what is left of it.
    fn complete(&mut self, flight: &mut Flight) -> Result<(), Failure> {
        let whole = Source { file: &flight.spool, start: 0, end: flight.spool_len, sse: false, list: false };
        let status = flight.decoder.status;
        if status != 200 {
            let message = error_message(whole, &[Seg::Key("error"), Seg::Key("message")], &mut self.buffers);
            let text = format!("status {status}: {message}");
            return Err(if status == 429 || status >= 500 { Failure::Again(text) } else { Failure::Stop(text) });
        }
        if flight.stream {
            let mut ranges = Vec::new();
            flight.events.finish(&mut |a, b| ranges.push((a, b)));
            for (a, b) in ranges {
                let source = Source { file: &flight.spool, start: a, end: b, sse: true, list: false };
                flight.answer.event(&flight.journal, source, &mut self.buffers).map_err(Failure::Stop)?;
            }
            if !flight.answer.complete {
                return Err(Failure::Again("the answer stopped before its end".into()));
            }
        } else {
            flight.answer.whole(&flight.journal, whole, &mut self.buffers).map_err(Failure::Stop)?;
        }
        Ok(())
    }

    /// The request ended, well or not.
    fn land(&mut self, slot: usize, flight: Flight, failure: Option<Failure>) {
        self.epoll.remove(flight.socket.as_raw_fd());
        self.free.push(slot);
        self.busy.remove(&flight.id);
        let id = flight.id.clone();
        let spool_path = self.store.dir(&id).join("spool").join(flight.turn.to_string());
        let Flight { mut journal, answer, attempt, turn, .. } = flight;
        let outcome = match failure {
            None => answer.finish(&mut journal, &mut self.buffers).map_err(Failure::Stop),
            Some(f) => Err(f),
        };
        // A failed answer leaves bytes after the journal's end: cut them, so the journal is exactly its records.
        let _ = journal.file.set_len(journal.end);
        let _ = fs::remove_file(&spool_path);
        match outcome {
            Ok(()) => self.advance(&id),
            Err(Failure::Again(why)) => {
                let delay = Duration::from_secs(1u64 << attempt.min(8)).min(MAX_DELAY);
                eprintln!("rattle-agent: session {id}: turn {turn}: {why}; trying again in {}s", delay.as_secs());
                self.busy.insert(id.clone(), Busy::Retry { attempt: attempt + 1 });
                self.timers.insert((Instant::now() + delay, id));
            }
            Err(Failure::Stop(why)) => {
                eprintln!("rattle-agent: session {id}: turn {turn} failed: {why}");
                let mut payload = turn.to_le_bytes().to_vec();
                payload.extend_from_slice(why.as_bytes());
                if let Err(e) = journal.append(Kind::Failed, &payload) {
                    eprintln!("rattle-agent: session {id}: {e}");
                }
                self.advance(&id);
            }
        }
    }
}

pub fn shard_of(id: &str, shards: usize) -> usize {
    let hash = session::derived_id(&[id.as_bytes()]);
    (u64::from_str_radix(&hash, 16).unwrap_or(0) % shards as u64) as usize
}

pub fn unit_for(id: &str, turn: u32, call: u16) -> String {
    units::unit_name(id, turn, call)
}
