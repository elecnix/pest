//! HTTP/1.1 framing with a fixed amount of state: no line buffer, no header buffer.
//!
//! The decoder reads the status code, `Content-Length` and `Transfer-Encoding`, removes the chunked framing,
//! and gives the body's bytes to its caller. The event splitter marks where each server-sent event ends, and the
//! data filter gives an event's data, which is what the JSON scanner reads.

use std::io;
use std::os::fd::RawFd;

unsafe extern "C" {
    fn sendfile(out_fd: i32, in_fd: i32, offset: *mut i64, count: usize) -> isize;
}

/// Sends up to `count` bytes of `file` from `offset`. Gives the number sent, which is 0 only at the file's end.
pub fn send_range(socket: RawFd, file: RawFd, offset: u64, count: u64) -> io::Result<u64> {
    let mut at = offset as i64;
    loop {
        let sent = unsafe { sendfile(socket, file, &mut at, count as usize) };
        if sent >= 0 {
            return Ok(sent as u64);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

pub struct Url {
    pub tls: bool,
    pub host: String,
    pub port: u16,
    pub path: String,
}

pub fn parse_url(url: &str) -> Result<Url, String> {
    let (tls, rest) = match (url.strip_prefix("https://"), url.strip_prefix("http://")) {
        (Some(rest), _) => (true, rest),
        (None, Some(rest)) => (false, rest),
        _ => return Err("only http:// and https:// URLs are supported".into()),
    };
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].trim_end_matches('/').to_string()),
        None => (rest, String::new()),
    };
    let (host, port) = match authority.rfind(':') {
        Some(i) => (&authority[..i], authority[i + 1..].parse().map_err(|_| "bad port")?),
        None => (authority, if tls { 443 } else { 80 }),
    };
    Ok(Url { tls, host: host.to_string(), port, path })
}

pub fn request_head(url: &Url, path: &str, length: u64, api_headers: &str) -> Vec<u8> {
    let default = if url.tls { 443 } else { 80 };
    let host = if url.port == default { url.host.clone() } else { format!("{}:{}", url.host, url.port) };
    format!(
        "POST {}{} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n",
        url.path, path, host, length, api_headers
    )
    .into_bytes()
}

const CONTENT_LENGTH: &[u8] = b"content-length";
const TRANSFER_ENCODING: &[u8] = b"transfer-encoding";
const CHUNKED: &[u8] = b"chunked";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Header {
    Length,
    Encoding,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// `HTTP/1.` and one digit, then a space.
    Version(u8),
    Code(u8),
    /// The rest of the status line.
    Reason,
    /// The start of a header line, or of the blank line that ends them.
    LineStart,
    /// The blank line's `\r` was read.
    BlankCr,
    /// A header's name. `at` bytes matched; the two flags say which known names still match.
    Name { at: u8, length: bool, encoding: bool },
    Value { header: Header, digits: bool, at: u8 },
    Sized,
    ChunkSize { digits: bool },
    ChunkExtension,
    ChunkData,
    ChunkCr,
    ChunkLf,
    TrailerStart,
    Trailer,
    UntilClose,
    Done,
}

/// The response decoder. It is about 40 bytes.
#[derive(Debug)]
pub struct Decoder {
    stage: Stage,
    pub status: u16,
    length: Option<u64>,
    chunked: bool,
    /// The bytes left in the body or in the current chunk.
    left: u64,
}

impl Decoder {
    pub fn new() -> Decoder {
        Decoder { stage: Stage::Version(0), status: 0, length: None, chunked: false, left: 0 }
    }

    pub fn is_done(&self) -> bool {
        self.stage == Stage::Done
    }

    /// The connection ended. That ends the body only if it had no length and no chunks.
    pub fn finish(&mut self) -> Result<(), &'static str> {
        match self.stage {
            Stage::UntilClose | Stage::Done => {
                self.stage = Stage::Done;
                Ok(())
            }
            _ => Err("the connection closed before the response ended"),
        }
    }

    /// Takes the next bytes, and gives the body's bytes among them to `body`, in order.
    pub fn feed(&mut self, bytes: &[u8], body: &mut dyn FnMut(&[u8]) -> io::Result<()>) -> Result<(), String> {
        let mut i = 0;
        while i < bytes.len() {
            match self.stage {
                Stage::Sized | Stage::ChunkData => {
                    let take = self.left.min((bytes.len() - i) as u64) as usize;
                    body(&bytes[i..i + take]).map_err(|e| e.to_string())?;
                    i += take;
                    self.left -= take as u64;
                    if self.left == 0 {
                        self.stage = if self.stage == Stage::Sized { Stage::Done } else { Stage::ChunkCr };
                    }
                }
                Stage::UntilClose => {
                    body(&bytes[i..]).map_err(|e| e.to_string())?;
                    return Ok(());
                }
                Stage::Done => return Ok(()),
                _ => {
                    self.step(bytes[i])?;
                    i += 1;
                }
            }
        }
        Ok(())
    }

    fn step(&mut self, byte: u8) -> Result<(), String> {
        let lower = byte.to_ascii_lowercase();
        self.stage = match self.stage {
            Stage::Version(at) => {
                const VERSION: &[u8] = b"HTTP/1.";
                if (at as usize) < VERSION.len() {
                    if byte != VERSION[at as usize] {
                        return Err("not an HTTP/1 response".into());
                    }
                    Stage::Version(at + 1)
                } else if at as usize == VERSION.len() {
                    if !byte.is_ascii_digit() {
                        return Err("not an HTTP/1 response".into());
                    }
                    Stage::Version(at + 1)
                } else if byte == b' ' {
                    Stage::Code(0)
                } else {
                    return Err("not an HTTP/1 response".into());
                }
            }
            Stage::Code(digits) if digits < 3 => {
                if !byte.is_ascii_digit() {
                    return Err("a bad status code".into());
                }
                self.status = self.status * 10 + (byte - b'0') as u16;
                Stage::Code(digits + 1)
            }
            Stage::Code(_) => match byte {
                b'\n' => Stage::LineStart,
                b' ' | b'\r' => Stage::Reason,
                _ => return Err("a bad status code".into()),
            },
            Stage::Reason => {
                if byte == b'\n' {
                    Stage::LineStart
                } else {
                    Stage::Reason
                }
            }
            Stage::LineStart => match byte {
                b'\r' => Stage::BlankCr,
                b'\n' => self.headers_end(),
                b':' => return Err("a header has no name".into()),
                _ => Stage::Name { at: 1, length: lower == CONTENT_LENGTH[0], encoding: lower == TRANSFER_ENCODING[0] },
            },
            Stage::BlankCr => {
                if byte != b'\n' {
                    return Err("a bad blank line".into());
                }
                self.headers_end()
            }
            Stage::Name { at, length, encoding } => {
                if byte == b':' {
                    let header = if length && at as usize == CONTENT_LENGTH.len() {
                        Header::Length
                    } else if encoding && at as usize == TRANSFER_ENCODING.len() {
                        Header::Encoding
                    } else {
                        Header::Other
                    };
                    if header == Header::Length {
                        self.length = Some(0);
                    }
                    Stage::Value { header, digits: false, at: 0 }
                } else if byte == b'\n' {
                    return Err("a header has no colon".into());
                } else {
                    let i = at as usize;
                    Stage::Name {
                        at: at.saturating_add(1),
                        length: length && CONTENT_LENGTH.get(i) == Some(&lower),
                        encoding: encoding && TRANSFER_ENCODING.get(i) == Some(&lower),
                    }
                }
            }
            Stage::Value { header, digits, at } => match (byte, header) {
                (b'\n', Header::Length) if !digits => return Err("an empty Content-Length".into()),
                (b'\n', _) => Stage::LineStart,
                (b' ' | b'\t' | b'\r', _) => Stage::Value { header, digits, at },
                (b'0'..=b'9', Header::Length) => {
                    let n = self.length.unwrap_or(0);
                    let n = n.checked_mul(10).and_then(|n| n.checked_add((byte - b'0') as u64)).ok_or("Content-Length is too large")?;
                    self.length = Some(n);
                    Stage::Value { header, digits: true, at }
                }
                (_, Header::Length) => return Err("a bad Content-Length".into()),
                (_, Header::Encoding) => {
                    // "chunked" has no prefix that is also its suffix, so a mismatch restarts the match.
                    let at = if lower == CHUNKED[at as usize % CHUNKED.len()] && (at as usize) < CHUNKED.len() {
                        at + 1
                    } else if lower == CHUNKED[0] {
                        1
                    } else if at as usize == CHUNKED.len() {
                        at
                    } else {
                        0
                    };
                    if at as usize == CHUNKED.len() {
                        self.chunked = true;
                    }
                    Stage::Value { header, digits, at }
                }
                (_, Header::Other) => Stage::Value { header, digits, at },
            },
            Stage::ChunkSize { digits } => match byte {
                b'0'..=b'9' | b'a'..=b'f' | b'A'..=b'F' => {
                    let digit = (byte as char).to_digit(16).unwrap() as u64;
                    self.left = self.left.checked_mul(16).and_then(|n| n.checked_add(digit)).ok_or("a chunk is too large")?;
                    Stage::ChunkSize { digits: true }
                }
                b';' | b' ' | b'\t' if digits => Stage::ChunkExtension,
                b'\r' if digits => Stage::ChunkExtension,
                b'\n' if digits => self.chunk_starts(),
                _ => return Err("a bad chunk size".into()),
            },
            Stage::ChunkExtension => {
                if byte == b'\n' {
                    self.chunk_starts()
                } else {
                    Stage::ChunkExtension
                }
            }
            Stage::ChunkCr => match byte {
                b'\r' => Stage::ChunkLf,
                b'\n' => Stage::ChunkSize { digits: false },
                _ => return Err("a chunk does not end with CRLF".into()),
            },
            Stage::ChunkLf => {
                if byte != b'\n' {
                    return Err("a chunk does not end with CRLF".into());
                }
                Stage::ChunkSize { digits: false }
            }
            Stage::TrailerStart => match byte {
                b'\r' => Stage::TrailerStart,
                b'\n' => Stage::Done,
                _ => Stage::Trailer,
            },
            Stage::Trailer => {
                if byte == b'\n' {
                    Stage::TrailerStart
                } else {
                    Stage::Trailer
                }
            }
            Stage::Sized | Stage::ChunkData | Stage::UntilClose | Stage::Done => unreachable!(),
        };
        Ok(())
    }

    fn headers_end(&mut self) -> Stage {
        if self.chunked {
            self.left = 0;
            Stage::ChunkSize { digits: false }
        } else {
            match self.length {
                Some(0) => Stage::Done,
                Some(n) => {
                    self.left = n;
                    Stage::Sized
                }
                None => Stage::UntilClose,
            }
        }
    }

    fn chunk_starts(&mut self) -> Stage {
        if self.left == 0 {
            Stage::TrailerStart
        } else {
            Stage::ChunkData
        }
    }
}

/// Finds where each server-sent event ends in the body, by its blank line. It keeps three numbers.
#[derive(Debug, Default)]
pub struct EventSplitter {
    /// The body offset where the current event started.
    start: u64,
    /// The offset of the next byte.
    at: u64,
    line_is_empty: bool,
    has_content: bool,
}

impl EventSplitter {
    pub fn new() -> EventSplitter {
        EventSplitter { start: 0, at: 0, line_is_empty: true, has_content: false }
    }

    /// Takes the next body bytes, and gives the range of each event that ends among them.
    pub fn feed(&mut self, bytes: &[u8], event: &mut dyn FnMut(u64, u64)) {
        for &byte in bytes {
            self.at += 1;
            match byte {
                b'\n' => {
                    if self.line_is_empty {
                        if self.has_content {
                            event(self.start, self.at);
                        }
                        self.start = self.at;
                        self.has_content = false;
                    }
                    self.line_is_empty = true;
                }
                b'\r' => {}
                _ => {
                    self.line_is_empty = false;
                    self.has_content = true;
                }
            }
        }
    }

    /// The body ended. An event without its blank line still counts.
    pub fn finish(&mut self, event: &mut dyn FnMut(u64, u64)) {
        if self.has_content {
            event(self.start, self.at);
        }
        self.has_content = false;
        self.start = self.at;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DataStage {
    /// `at` bytes of the line match `data`.
    Field(u8),
    /// After `data:`, before the optional space.
    Colon,
    Value,
    /// A line that is not a data line.
    Skip,
}

/// Gives the data of one event: the values of its `data` lines, joined by `\n`.
pub struct DataFilter {
    stage: DataStage,
    lines: u32,
}

impl DataFilter {
    pub fn new() -> DataFilter {
        DataFilter { stage: DataStage::Field(0), lines: 0 }
    }

    pub fn feed(&mut self, bytes: &[u8], out: &mut dyn FnMut(&[u8]) -> Result<(), String>) -> Result<(), String> {
        let mut i = 0;
        while i < bytes.len() {
            let byte = bytes[i];
            if self.stage == DataStage::Value {
                let start = i;
                while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                    i += 1;
                }
                if i > start {
                    out(&bytes[start..i])?;
                }
                if i < bytes.len() {
                    self.stage = if bytes[i] == b'\n' { DataStage::Field(0) } else { DataStage::Skip };
                    i += 1;
                }
                continue;
            }
            self.stage = match (self.stage, byte) {
                (_, b'\n') => DataStage::Field(0),
                (DataStage::Field(at), _) if at < 4 => {
                    if byte == b"data"[at as usize] {
                        DataStage::Field(at + 1)
                    } else {
                        DataStage::Skip
                    }
                }
                (DataStage::Field(_), b':') => {
                    if self.lines > 0 {
                        out(b"\n")?;
                    }
                    self.lines += 1;
                    DataStage::Colon
                }
                (DataStage::Field(_), _) => DataStage::Skip,
                (DataStage::Colon, b' ') => DataStage::Value,
                (DataStage::Colon, b'\r') => DataStage::Skip,
                (DataStage::Colon, _) => {
                    self.stage = DataStage::Value;
                    continue;
                }
                (DataStage::Skip, _) => DataStage::Skip,
                (DataStage::Value, _) => unreachable!(),
            };
            i += 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_in_pieces(raw: &[u8], piece: usize) -> Result<(u16, Vec<u8>), String> {
        let mut decoder = Decoder::new();
        let mut body = Vec::new();
        for chunk in raw.chunks(piece) {
            decoder.feed(chunk, &mut |b| {
                body.extend_from_slice(b);
                Ok(())
            })?;
        }
        decoder.finish()?;
        Ok((decoder.status, body))
    }

    #[test]
    fn urls() {
        let u = parse_url("https://ollama.com/v1").unwrap();
        assert_eq!((u.tls, u.host.as_str(), u.port, u.path.as_str()), (true, "ollama.com", 443, "/v1"));
        let u = parse_url("http://127.0.0.1:8080/").unwrap();
        assert_eq!((u.tls, u.host.as_str(), u.port, u.path.as_str()), (false, "127.0.0.1", 8080, ""));
        assert!(parse_url("ftp://x").is_err());
        let head = String::from_utf8(request_head(&parse_url("https://ollama.com/v1").unwrap(), "/responses", 3, "")).unwrap();
        assert!(head.starts_with("POST /v1/responses HTTP/1.1\r\nHost: ollama.com\r\n"));
        let head = String::from_utf8(request_head(&parse_url("http://localhost:9/v1").unwrap(), "/messages", 3, "")).unwrap();
        assert!(head.contains("Host: localhost:9\r\n"));
    }

    #[test]
    fn chunked_any_piece_size() {
        let raw = b"HTTP/1.1 200 OK\r\nX-Other: chun\r\nTransfer-Encoding: gzip, Chunked\r\n\r\n5\r\nhello\r\n7;x=1\r\n, world\r\n0\r\nTrailer: x\r\n\r\n";
        for piece in 1..raw.len() + 1 {
            assert_eq!(decode_in_pieces(raw, piece).unwrap(), (200, b"hello, world".to_vec()));
        }
    }

    #[test]
    fn sized_any_piece_size() {
        let raw = b"HTTP/1.1 429 Too Many\r\ncontent-length: 4\r\nContent-Lengthy: 9\r\n\r\nslow";
        for piece in 1..raw.len() + 1 {
            assert_eq!(decode_in_pieces(raw, piece).unwrap(), (429, b"slow".to_vec()));
        }
    }

    #[test]
    fn until_close() {
        assert_eq!(decode_in_pieces(b"HTTP/1.0 200 OK\r\n\r\nall of it", 3).unwrap(), (200, b"all of it".to_vec()));
    }

    #[test]
    fn cut_responses_are_errors() {
        for raw in [&b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhel"[..], b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nabc", b"HTTP/1.1 200 OK\r\nContent-"] {
            assert!(decode_in_pieces(raw, 2).is_err());
        }
        assert!(decode_in_pieces(b"SMTP 220", 1).is_err());
    }

    #[test]
    fn events_any_piece_size() {
        let body = b"event: a\ndata: {\"x\":1}\n\n: comment\n\ndata: one\r\ndata:two\r\n\r\ndata: tail";
        for piece in 1..body.len() + 1 {
            let mut splitter = EventSplitter::new();
            let mut ranges = Vec::new();
            for chunk in body.chunks(piece) {
                splitter.feed(chunk, &mut |a, b| ranges.push((a, b)));
            }
            splitter.finish(&mut |a, b| ranges.push((a, b)));
            let mut datas = Vec::new();
            for (a, b) in ranges {
                let mut filter = DataFilter::new();
                let mut data = Vec::new();
                for chunk in body[a as usize..b as usize].chunks(piece) {
                    filter
                        .feed(chunk, &mut |d| {
                            data.extend_from_slice(d);
                            Ok(())
                        })
                        .unwrap();
                }
                datas.push(data);
            }
            assert_eq!(datas, vec![b"{\"x\":1}".to_vec(), b"".to_vec(), b"one\ntwo".to_vec(), b"tail".to_vec()]);
        }
    }
}
