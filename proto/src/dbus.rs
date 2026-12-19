//! A D-Bus client for systemd's user manager: just enough of the wire format to start a transient unit, read
//! its state, follow its changes and remove it.

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;

pub struct Writer {
    pub bytes: Vec<u8>,
}

impl Writer {
    pub fn new() -> Writer {
        Writer { bytes: Vec::new() }
    }

    pub fn align(&mut self, n: usize) {
        while self.bytes.len() % n != 0 {
            self.bytes.push(0);
        }
    }

    pub fn u8(&mut self, v: u8) {
        self.bytes.push(v);
    }

    pub fn u32(&mut self, v: u32) {
        self.align(4);
        self.bytes.extend_from_slice(&v.to_le_bytes());
    }

    pub fn u64(&mut self, v: u64) {
        self.align(8);
        self.bytes.extend_from_slice(&v.to_le_bytes());
    }

    pub fn boolean(&mut self, v: bool) {
        self.u32(v as u32);
    }

    pub fn string(&mut self, v: &[u8]) {
        self.u32(v.len() as u32);
        self.bytes.extend_from_slice(v);
        self.bytes.push(0);
    }

    pub fn signature(&mut self, v: &str) {
        self.u8(v.len() as u8);
        self.bytes.extend_from_slice(v.as_bytes());
        self.bytes.push(0);
    }

    /// Starts an array whose elements align to `element`. Gives what `end_array` needs.
    pub fn begin_array(&mut self, element: usize) -> (usize, usize) {
        self.u32(0);
        let length_at = self.bytes.len() - 4;
        self.align(element);
        (length_at, self.bytes.len())
    }

    pub fn end_array(&mut self, (length_at, start): (usize, usize)) {
        let length = (self.bytes.len() - start) as u32;
        self.bytes[length_at..length_at + 4].copy_from_slice(&length.to_le_bytes());
    }
}

pub struct Message {
    pub kind: u8,
    pub serial: u32,
    pub reply_serial: u32,
    pub path: String,
    pub member: String,
    pub error: String,
    pub signature: String,
    pub body: Vec<u8>,
}

pub struct Reader<'a> {
    pub bytes: &'a [u8],
    pub at: usize,
}

impl<'a> Reader<'a> {
    fn align(&mut self, n: usize) {
        self.at = self.at.div_ceil(n) * n;
    }

    pub fn u8(&mut self) -> Option<u8> {
        let v = *self.bytes.get(self.at)?;
        self.at += 1;
        Some(v)
    }

    pub fn u32(&mut self) -> Option<u32> {
        self.align(4);
        let v = u32::from_le_bytes(self.bytes.get(self.at..self.at + 4)?.try_into().ok()?);
        self.at += 4;
        Some(v)
    }

    pub fn string(&mut self) -> Option<&'a [u8]> {
        let n = self.u32()? as usize;
        let v = self.bytes.get(self.at..self.at + n)?;
        self.at += n + 1;
        Some(v)
    }

    pub fn signature(&mut self) -> Option<&'a [u8]> {
        let n = self.u8()? as usize;
        let v = self.bytes.get(self.at..self.at + n)?;
        self.at += n + 1;
        Some(v)
    }

    /// Skips one value of a single complete type, and gives the rest of the signature.
    pub fn skip<'s>(&mut self, signature: &'s [u8]) -> Option<&'s [u8]> {
        let (&first, rest) = signature.split_first()?;
        match first {
            b'y' => {
                self.u8()?;
            }
            b'b' | b'i' | b'u' => {
                self.u32()?;
            }
            b'n' | b'q' => {
                self.align(2);
                self.at += 2;
            }
            b'x' | b't' | b'd' => {
                self.align(8);
                self.at += 8;
            }
            b's' | b'o' => {
                self.string()?;
            }
            b'g' => {
                self.signature()?;
            }
            b'v' => {
                let inner = self.signature()?;
                let inner = inner.to_vec();
                self.skip(&inner)?;
            }
            b'a' => {
                let n = self.u32()? as usize;
                let element_end = complete_type_end(rest)?;
                let element = &rest[..element_end];
                self.align(alignment(element[0]));
                let end = self.at + n;
                while self.at < end {
                    self.skip(element)?;
                }
                return Some(&rest[element_end..]);
            }
            b'(' | b'{' => {
                self.align(8);
                let close = if first == b'(' { b')' } else { b'}' };
                let mut inner = rest;
                while inner.first() != Some(&close) {
                    inner = self.skip(inner)?;
                }
                return Some(&inner[1..]);
            }
            _ => return None,
        }
        Some(rest)
    }
}

fn alignment(code: u8) -> usize {
    match code {
        b'y' | b'g' | b'v' => 1,
        b'n' | b'q' => 2,
        b'(' | b'{' | b'x' | b't' | b'd' => 8,
        _ => 4,
    }
}

/// The length of the first complete type in `signature`.
fn complete_type_end(signature: &[u8]) -> Option<usize> {
    match *signature.first()? {
        b'a' => Some(1 + complete_type_end(&signature[1..])?),
        open @ (b'(' | b'{') => {
            let close = if open == b'(' { b')' } else { b'}' };
            let mut at = 1;
            while *signature.get(at)? != close {
                at += complete_type_end(&signature[at..])?;
            }
            Some(at + 1)
        }
        _ => Some(1),
    }
}

pub struct Bus {
    stream: UnixStream,
    serial: u32,
    /// Bytes read but not yet a whole message.
    input: Vec<u8>,
}

/// The reading half of a bus connection, for a thread of its own.
pub struct BusReader {
    stream: UnixStream,
    input: Vec<u8>,
}

impl BusReader {
    pub fn next(&mut self) -> io::Result<Message> {
        loop {
            if let Some((message, used)) = parse_message(&self.input)? {
                self.input.drain(..used);
                return Ok(message);
            }
            let mut buffer = [0u8; 8192];
            let n = self.stream.read(&mut buffer)?;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the bus closed"));
            }
            self.input.extend_from_slice(&buffer[..n]);
        }
    }
}

pub struct Call<'a> {
    pub destination: &'a str,
    pub path: &'a str,
    pub interface: &'a str,
    pub member: &'a str,
    pub signature: &'a str,
    pub body: &'a [u8],
}

impl Bus {
    /// Connects to the session bus and authenticates as this user.
    pub fn session() -> io::Result<Bus> {
        let address = std::env::var("DBUS_SESSION_BUS_ADDRESS").unwrap_or_default();
        let path = address
            .split(';')
            .find_map(|a| a.strip_prefix("unix:path=").map(|p| p.split(',').next().unwrap_or("").to_string()))
            .unwrap_or_else(|| format!("/run/user/{}/bus", unsafe { getuid() }));
        let mut stream = UnixStream::connect(path)?;
        let uid = unsafe { getuid() }.to_string();
        let hex: String = uid.bytes().map(|b| format!("{b:02x}")).collect();
        stream.write_all(format!("\0AUTH EXTERNAL {hex}\r\n").as_bytes())?;
        let mut reply = [0u8; 256];
        let n = stream.read(&mut reply)?;
        if !reply[..n].starts_with(b"OK ") {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "the bus refused the authentication"));
        }
        stream.write_all(b"BEGIN\r\n")?;
        let mut bus = Bus { stream, serial: 0, input: Vec::new() };
        let hello = bus.call(&Call { destination: "org.freedesktop.DBus", path: "/org/freedesktop/DBus", interface: "org.freedesktop.DBus", member: "Hello", signature: "", body: &[] })?;
        bus.reply(hello)?;
        Ok(bus)
    }

    /// Splits off the reading half. Replies then arrive there, and this half only sends.
    pub fn reader(&mut self) -> io::Result<BusReader> {
        Ok(BusReader { stream: self.stream.try_clone()?, input: std::mem::take(&mut self.input) })
    }

    pub fn fd(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        self.stream.as_raw_fd()
    }

    /// Sends a method call and gives its serial.
    pub fn call(&mut self, call: &Call) -> io::Result<u32> {
        self.serial += 1;
        let mut w = Writer::new();
        w.u8(b'l');
        w.u8(1);
        w.u8(0);
        w.u8(1);
        w.u32(call.body.len() as u32);
        w.u32(self.serial);
        let fields = w.begin_array(8);
        let mut field = |w: &mut Writer, code: u8, sig: &str, value: &str| {
            w.align(8);
            w.u8(code);
            w.signature(sig);
            if sig == "g" {
                w.signature(value);
            } else {
                w.string(value.as_bytes());
            }
        };
        field(&mut w, 1, "o", call.path);
        field(&mut w, 2, "s", call.interface);
        field(&mut w, 3, "s", call.member);
        field(&mut w, 6, "s", call.destination);
        if !call.signature.is_empty() {
            field(&mut w, 8, "g", call.signature);
        }
        w.end_array(fields);
        w.align(8);
        w.bytes.extend_from_slice(call.body);
        self.stream.write_all(&w.bytes)?;
        Ok(self.serial)
    }

    /// Reads the next whole message.
    pub fn next(&mut self) -> io::Result<Message> {
        loop {
            if let Some((message, used)) = parse_message(&self.input)? {
                self.input.drain(..used);
                return Ok(message);
            }
            let mut buffer = [0u8; 8192];
            let n = self.stream.read(&mut buffer)?;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the bus closed"));
            }
            self.input.extend_from_slice(&buffer[..n]);
        }
    }

    /// Whether a whole message is already read.
    pub fn has_message(&self) -> bool {
        matches!(parse_message(&self.input), Ok(Some(_)))
    }

    /// Reads messages until the reply to `serial`, and keeps the signals among them.
    pub fn reply_keeping(&mut self, serial: u32, signals: &mut Vec<Message>) -> io::Result<Message> {
        loop {
            let message = self.next()?;
            if message.kind == 4 {
                signals.push(message);
                continue;
            }
            if message.reply_serial == serial {
                if message.kind == 3 {
                    return Err(io::Error::other(format!("{}: {}", message.error, first_string(&message).unwrap_or_default())));
                }
                return Ok(message);
            }
        }
    }

    pub fn reply(&mut self, serial: u32) -> io::Result<Message> {
        let mut ignored = Vec::new();
        self.reply_keeping(serial, &mut ignored)
    }
}

pub fn first_string(message: &Message) -> Option<String> {
    if !message.signature.starts_with('s') {
        return None;
    }
    let mut r = Reader { bytes: &message.body, at: 0 };
    r.string().map(|s| String::from_utf8_lossy(s).into_owned())
}

fn parse_message(input: &[u8]) -> io::Result<Option<(Message, usize)>> {
    if input.len() < 16 {
        return Ok(None);
    }
    if input[0] != b'l' {
        return Err(io::Error::other("the bus sent a big-endian message"));
    }
    let body_len = u32::from_le_bytes(input[4..8].try_into().unwrap()) as usize;
    let serial = u32::from_le_bytes(input[8..12].try_into().unwrap());
    let fields_len = u32::from_le_bytes(input[12..16].try_into().unwrap()) as usize;
    let header_end = (16 + fields_len).div_ceil(8) * 8;
    let total = header_end + body_len;
    if input.len() < total {
        return Ok(None);
    }
    let mut message = Message { kind: input[1], serial, reply_serial: 0, path: String::new(), member: String::new(), error: String::new(), signature: String::new(), body: input[header_end..total].to_vec() };
    let mut r = Reader { bytes: &input[..16 + fields_len], at: 16 };
    while r.at < 16 + fields_len {
        r.align(8);
        let bad = || io::Error::other("a bad header field");
        let code = r.u8().ok_or_else(bad)?;
        let sig = r.signature().ok_or_else(bad)?.to_vec();
        match (code, sig.as_slice()) {
            (1, b"o") => message.path = String::from_utf8_lossy(r.string().ok_or_else(bad)?).into_owned(),
            (3, b"s") => message.member = String::from_utf8_lossy(r.string().ok_or_else(bad)?).into_owned(),
            (4, b"s") => message.error = String::from_utf8_lossy(r.string().ok_or_else(bad)?).into_owned(),
            (5, b"u") => message.reply_serial = r.u32().ok_or_else(bad)?,
            (8, b"g") => message.signature = String::from_utf8_lossy(r.signature().ok_or_else(bad)?).into_owned(),
            _ => {
                r.skip(&sig).ok_or_else(bad)?;
            }
        }
    }
    Ok(Some((message, total)))
}

unsafe extern "C" {
    fn getuid() -> u32;
}

pub const SYSTEMD: &str = "org.freedesktop.systemd1";
pub const MANAGER_PATH: &str = "/org/freedesktop/systemd1";
pub const MANAGER: &str = "org.freedesktop.systemd1.Manager";

/// The object path of a unit: each byte that is not a letter or digit becomes `_` and two hex digits.
pub fn unit_path(name: &str) -> String {
    let mut path = String::from("/org/freedesktop/systemd1/unit/");
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() {
            path.push(b as char);
        } else {
            path.push_str(&format!("_{b:02x}"));
        }
    }
    path
}

pub struct Unit<'a> {
    pub name: &'a str,
    pub command: &'a [u8],
    pub directory: &'a str,
    pub output: &'a str,
    pub timeout_seconds: u64,
    pub environment: &'a [String],
}

pub fn start_transient(bus: &mut Bus, unit: &Unit) -> io::Result<u32> {
    let mut w = Writer::new();
    w.string(unit.name.as_bytes());
    w.string(b"fail");
    let properties = w.begin_array(8);
    let mut property = |w: &mut Writer, name: &str, sig: &str, value: &dyn Fn(&mut Writer)| {
        w.align(8);
        w.string(name.as_bytes());
        w.signature(sig);
        value(w);
    };
    property(&mut w, "Description", "s", &|w| w.string(b"rattle-agent bash call"));
    property(&mut w, "ExecStart", "a(sasb)", &|w| {
        let calls = w.begin_array(8);
        w.align(8);
        w.string(b"/bin/bash");
        let args = w.begin_array(4);
        w.string(b"bash");
        w.string(b"-c");
        w.string(unit.command);
        w.end_array(args);
        w.boolean(false);
        w.end_array(calls);
    });
    property(&mut w, "RemainAfterExit", "b", &|w| w.boolean(true));
    property(&mut w, "WorkingDirectory", "s", &|w| w.string(unit.directory.as_bytes()));
    property(&mut w, "StandardInput", "s", &|w| w.string(b"null"));
    property(&mut w, "StandardOutputFileToAppend", "s", &|w| w.string(unit.output.as_bytes()));
    property(&mut w, "StandardErrorFileToAppend", "s", &|w| w.string(unit.output.as_bytes()));
    property(&mut w, "RuntimeMaxUSec", "t", &|w| w.u64(unit.timeout_seconds.saturating_mul(1_000_000)));
    property(&mut w, "Environment", "as", &|w| {
        let all = w.begin_array(4);
        for e in unit.environment {
            w.string(e.as_bytes());
        }
        w.end_array(all);
    });
    w.end_array(properties);
    let aux = w.begin_array(8);
    w.end_array(aux);
    bus.call(&Call { destination: SYSTEMD, path: MANAGER_PATH, interface: MANAGER, member: "StartTransientUnit", signature: "ssa(sv)a(sa(sv))", body: &w.bytes })
}

pub fn simple_call(bus: &mut Bus, path: &str, interface: &str, member: &str, signature: &str, strings: &[&str]) -> io::Result<u32> {
    simple_call_to(bus, SYSTEMD, path, interface, member, signature, strings)
}

pub fn simple_call_to(bus: &mut Bus, destination: &str, path: &str, interface: &str, member: &str, signature: &str, strings: &[&str]) -> io::Result<u32> {
    let mut w = Writer::new();
    for s in strings {
        w.string(s.as_bytes());
    }
    bus.call(&Call { destination, path, interface, member, signature, body: &w.bytes })
}

/// Asks for every property of a unit's interface.
pub fn get_all(bus: &mut Bus, unit: &str, interface: &str) -> io::Result<u32> {
    let mut w = Writer::new();
    w.string(interface.as_bytes());
    bus.call(&Call { destination: SYSTEMD, path: &unit_path(unit), interface: "org.freedesktop.DBus.Properties", member: "GetAll", signature: "s", body: &w.bytes })
}

/// What the agent needs of a unit's state.
#[derive(Debug, Default, Clone)]
pub struct State {
    pub load: String,
    pub active: String,
    pub sub: String,
    pub result: String,
    pub exit_code: Option<i32>,
    /// 1 exited, 2 killed, 3 dumped core.
    pub code_kind: Option<i32>,
}

impl State {
    pub fn is_finished(&self) -> bool {
        self.active == "failed" || (self.active == "active" && self.sub == "exited")
    }
}

/// Reads an `a{sv}` and folds the fields it knows into `state`.
pub fn read_properties(r: &mut Reader, state: &mut State) -> Option<()> {
    let n = r.u32()? as usize;
    r.align(8);
    let end = r.at + n;
    while r.at < end {
        r.align(8);
        let name = r.string()?.to_vec();
        let sig = r.signature()?.to_vec();
        match (name.as_slice(), sig.as_slice()) {
            (b"LoadState", b"s") => state.load = String::from_utf8_lossy(r.string()?).into_owned(),
            (b"ActiveState", b"s") => state.active = String::from_utf8_lossy(r.string()?).into_owned(),
            (b"SubState", b"s") => state.sub = String::from_utf8_lossy(r.string()?).into_owned(),
            (b"Result", b"s") => state.result = String::from_utf8_lossy(r.string()?).into_owned(),
            (b"ExecMainStatus", b"i") => state.exit_code = Some(r.u32()? as i32),
            (b"ExecMainCode", b"i") => state.code_kind = Some(r.u32()? as i32),
            _ => {
                r.skip(&sig)?;
            }
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unit_paths_escape() {
        assert_eq!(unit_path("rattle-agent-ab.service"), "/org/freedesktop/systemd1/unit/rattle_2dagent_2dab_2eservice");
    }

    #[test]
    fn skips_nested_values() {
        let mut w = Writer::new();
        let a = w.begin_array(8);
        w.align(8);
        w.string(b"key");
        w.signature("as");
        let inner = w.begin_array(4);
        w.string(b"x");
        w.string(b"yz");
        w.end_array(inner);
        w.end_array(a);
        w.u32(7);
        let mut r = Reader { bytes: &w.bytes, at: 0 };
        let rest = r.skip(b"a{sv}u").unwrap();
        assert_eq!(rest, b"u");
        assert_eq!(r.u32(), Some(7));
    }
}
