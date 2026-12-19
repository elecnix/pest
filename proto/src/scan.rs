//! A JSON scanner that takes its input in pieces of any size and keeps a fixed amount of state.
//!
//! It checks that the input is one JSON value, and reports the value at one path: a string's text, unescaped, in
//! pieces, or any value's raw bytes, in pieces. It never holds a value whole, so a 10 MB string costs nothing.

pub const MAX_DEPTH: usize = 32;
pub const MAX_KEY: usize = 64;

/// One step of a path: a key of an object, or an element of a list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seg<'a> {
    Key(&'a str),
    Index(u32),
    /// Any element of a list. The hit tells which.
    Any,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Hit<'b> {
    /// The value at the path starts. For `Any`, `index` is the element's index.
    Start { index: u32, kind: ValueKind },
    /// A piece of a string's text, unescaped, or of any value's raw bytes.
    Piece(&'b [u8]),
    End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueKind {
    Text,
    Other,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    /// Report a string's unescaped text, and nothing of other values but their start and end.
    Text,
    /// Report the raw bytes of the value, whatever its type.
    Raw,
}

#[derive(Clone, Copy)]
struct Frame {
    is_object: bool,
    index: u32,
    key: [u8; MAX_KEY],
    key_len: u8,
    /// The key was longer than `MAX_KEY`, so it matches no path.
    key_long: bool,
}

const EMPTY: Frame = Frame { is_object: false, index: 0, key: [0; MAX_KEY], key_len: 0, key_long: false };

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    /// Before a value: at the start, after `[`, `,` in a list, or `:`.
    Value,
    /// After `[`: a value or `]`.
    FirstElement,
    /// After `{`: a key or `}`.
    FirstKey,
    /// After `,` in an object.
    Key,
    Colon,
    /// After a value: `,`, the container's end, or the input's end.
    After,
    Text { is_key: bool },
    Escape { is_key: bool },
    Unicode { is_key: bool, digits: u8, code: u32 },
    /// A `\uD8xx` was read, and its low half should follow.
    LowBackslash { is_key: bool, high: u32 },
    LowU { is_key: bool, high: u32 },
    LowDigits { is_key: bool, high: u32, digits: u8, code: u32 },
    Number,
    Word { expected: &'static [u8], at: u8 },
    Done,
}

pub struct Scanner<'p> {
    path: &'p [Seg<'p>],
    mode: Mode,
    stack: [Frame; MAX_DEPTH],
    depth: usize,
    state: State,
    /// The depth at which the hit's value started, while it is being reported.
    hit_depth: Option<usize>,
    pub error: Option<&'static str>,
    pub offset: u64,
}

impl<'p> Scanner<'p> {
    pub fn new(path: &'p [Seg<'p>], mode: Mode) -> Scanner<'p> {
        Scanner { path, mode, stack: [EMPTY; MAX_DEPTH], depth: 0, state: State::Value, hit_depth: None, error: None, offset: 0 }
    }

    /// Whether the input so far is one whole value.
    pub fn is_complete(&self) -> bool {
        self.error.is_none() && (self.state == State::Done || (self.state == State::After && self.depth == 0))
    }

    /// The input ended. A number at the top level ends here too.
    pub fn finish(&mut self, hit: &mut dyn FnMut(Hit)) -> Result<(), &'static str> {
        if let Some(e) = self.error {
            return Err(e);
        }
        if self.state == State::Number && self.depth == 0 {
            self.value_ends(hit);
            self.state = State::Done;
        }
        if self.is_complete() {
            Ok(())
        } else {
            Err("the JSON ended early")
        }
    }

    fn fail(&mut self, why: &'static str) -> Result<(), &'static str> {
        self.error = Some(why);
        Err(why)
    }

    /// Whether the value that starts now is at the path.
    fn at_path(&self) -> Option<u32> {
        if self.depth != self.path.len() {
            return None;
        }
        let mut index = 0;
        for (frame, seg) in self.stack[..self.depth].iter().zip(self.path) {
            match (*seg, frame.is_object) {
                (Seg::Key(key), true) => {
                    if frame.key_long || &frame.key[..frame.key_len as usize] != key.as_bytes() {
                        return None;
                    }
                }
                (Seg::Index(i), false) => {
                    if frame.index != i {
                        return None;
                    }
                    index = i;
                }
                (Seg::Any, false) => index = frame.index,
                _ => return None,
            }
        }
        Some(index)
    }

    fn value_starts(&mut self, kind: ValueKind, hit: &mut dyn FnMut(Hit)) {
        if self.hit_depth.is_none() {
            if let Some(index) = self.at_path() {
                self.hit_depth = Some(self.depth);
                hit(Hit::Start { index, kind });
            }
        }
    }

    fn value_ends(&mut self, hit: &mut dyn FnMut(Hit)) {
        if self.hit_depth == Some(self.depth) {
            self.hit_depth = None;
            hit(Hit::End);
        }
    }

    fn raw(&self) -> bool {
        self.mode == Mode::Raw && self.hit_depth.is_some()
    }

    /// Whether the text of the string being read is reported.
    fn text(&self, is_key: bool) -> bool {
        !is_key && self.mode == Mode::Text && self.hit_depth == Some(self.depth)
    }

    fn key_byte(&mut self, byte: u8) {
        let frame = &mut self.stack[self.depth - 1];
        if (frame.key_len as usize) < MAX_KEY {
            frame.key[frame.key_len as usize] = byte;
            frame.key_len += 1;
        } else {
            frame.key_long = true;
        }
    }

    fn text_bytes(&mut self, is_key: bool, bytes: &[u8], hit: &mut dyn FnMut(Hit)) {
        if is_key {
            for &b in bytes {
                self.key_byte(b);
            }
        } else if self.text(false) {
            hit(Hit::Piece(bytes));
        }
    }

    fn code_point(&mut self, is_key: bool, code: u32, hit: &mut dyn FnMut(Hit)) {
        let ch = char::from_u32(code).unwrap_or('\u{fffd}');
        let mut buffer = [0u8; 4];
        let bytes = ch.encode_utf8(&mut buffer).as_bytes();
        let copy: [u8; 4] = {
            let mut c = [0u8; 4];
            c[..bytes.len()].copy_from_slice(bytes);
            c
        };
        self.text_bytes(is_key, &copy[..bytes.len()], hit);
    }

    fn open(&mut self, is_object: bool) -> Result<(), &'static str> {
        if self.depth == MAX_DEPTH {
            return self.fail("nested too deeply");
        }
        self.stack[self.depth] = Frame { is_object, ..EMPTY };
        self.depth += 1;
        Ok(())
    }

    fn close(&mut self, is_object: bool, hit: &mut dyn FnMut(Hit)) -> Result<(), &'static str> {
        if self.depth == 0 || self.stack[self.depth - 1].is_object != is_object {
            return self.fail("a bracket does not match");
        }
        self.depth -= 1;
        self.value_ends(hit);
        self.state = if self.depth == 0 { State::Done } else { State::After };
        Ok(())
    }

    pub fn feed(&mut self, bytes: &[u8], hit: &mut dyn FnMut(Hit)) -> Result<(), &'static str> {
        if let Some(e) = self.error {
            return Err(e);
        }
        let mut i = 0;
        while i < bytes.len() {
            let byte = bytes[i];
            // A run of plain text is reported as one piece.
            if let State::Text { is_key } = self.state {
                let start = i;
                while i < bytes.len() && bytes[i] != b'"' && bytes[i] != b'\\' && bytes[i] >= 0x20 {
                    i += 1;
                }
                if i > start {
                    self.text_bytes(is_key, &bytes[start..i], hit);
                    if self.raw() {
                        hit(Hit::Piece(&bytes[start..i]));
                    }
                    self.offset += (i - start) as u64;
                    continue;
                }
            }
            if self.state == State::Number && !matches!(byte, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E') {
                self.value_ends(hit);
                self.state = if self.depth == 0 { State::Done } else { State::After };
            }
            let raw_before = self.raw();
            self.step(byte, hit)?;
            // A byte belongs to the raw value if it was inside it before or after the step: this keeps the
            // first byte of a value and its last.
            if (raw_before || self.raw()) && !(self.is_space(byte) && !matches!(self.state, State::Text { .. })) {
                hit(Hit::Piece(&bytes[i..i + 1]));
            }
            self.offset += 1;
            i += 1;
        }
        Ok(())
    }

    fn is_space(&self, byte: u8) -> bool {
        matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
    }

    fn step(&mut self, byte: u8, hit: &mut dyn FnMut(Hit)) -> Result<(), &'static str> {
        match self.state {
            State::Value | State::FirstElement => {
                if self.is_space(byte) {
                    return Ok(());
                }
                if self.state == State::FirstElement && byte == b']' {
                    return self.close(false, hit);
                }
                self.begin_value(byte, hit)
            }
            State::FirstKey | State::Key => {
                if self.is_space(byte) {
                    return Ok(());
                }
                if self.state == State::FirstKey && byte == b'}' {
                    return self.close(true, hit);
                }
                if byte != b'"' {
                    return self.fail("expected a key");
                }
                let frame = &mut self.stack[self.depth - 1];
                frame.key_len = 0;
                frame.key_long = false;
                self.state = State::Text { is_key: true };
                Ok(())
            }
            State::Colon => {
                if self.is_space(byte) {
                    return Ok(());
                }
                if byte != b':' {
                    return self.fail("expected :");
                }
                self.state = State::Value;
                Ok(())
            }
            State::After => {
                if self.is_space(byte) {
                    return Ok(());
                }
                if self.depth == 0 {
                    return self.fail("text after the value");
                }
                let is_object = self.stack[self.depth - 1].is_object;
                match byte {
                    b',' => {
                        if is_object {
                            self.state = State::Key;
                        } else {
                            self.stack[self.depth - 1].index += 1;
                            self.state = State::Value;
                        }
                        Ok(())
                    }
                    b'}' if is_object => self.close(true, hit),
                    b']' if !is_object => self.close(false, hit),
                    _ => self.fail("expected , or the end of a container"),
                }
            }
            State::Text { is_key } => match byte {
                b'"' => {
                    if is_key {
                        self.state = State::Colon;
                    } else {
                        self.value_ends(hit);
                        self.state = if self.depth == 0 { State::Done } else { State::After };
                    }
                    Ok(())
                }
                b'\\' => {
                    self.state = State::Escape { is_key };
                    Ok(())
                }
                _ => self.fail("a control character in a string"),
            },
            State::Escape { is_key } => {
                let plain = match byte {
                    b'"' => b'"',
                    b'\\' => b'\\',
                    b'/' => b'/',
                    b'b' => 8,
                    b'f' => 12,
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'u' => {
                        self.state = State::Unicode { is_key, digits: 0, code: 0 };
                        return Ok(());
                    }
                    _ => return self.fail("a bad escape"),
                };
                self.text_bytes(is_key, &[plain], hit);
                self.state = State::Text { is_key };
                Ok(())
            }
            State::Unicode { is_key, digits, code } => {
                let Some(digit) = hex(byte) else { return self.fail("a bad \\u escape") };
                let code = code * 16 + digit;
                if digits < 3 {
                    self.state = State::Unicode { is_key, digits: digits + 1, code };
                } else if (0xd800..0xdc00).contains(&code) {
                    self.state = State::LowBackslash { is_key, high: code };
                } else {
                    // A lone low half is not a character either.
                    let code = if (0xdc00..0xe000).contains(&code) { 0xfffd } else { code };
                    self.code_point(is_key, code, hit);
                    self.state = State::Text { is_key };
                }
                Ok(())
            }
            State::LowBackslash { is_key, high: _ } if byte != b'\\' => {
                // A lone high half becomes U+FFFD, and the byte is read again as text.
                self.code_point(is_key, 0xfffd, hit);
                self.state = State::Text { is_key };
                self.step(byte, hit)
            }
            State::LowBackslash { is_key, high } => {
                self.state = State::LowU { is_key, high };
                Ok(())
            }
            State::LowU { is_key, high: _ } if byte != b'u' => {
                self.code_point(is_key, 0xfffd, hit);
                self.state = State::Escape { is_key };
                self.step(byte, hit)
            }
            State::LowU { is_key, high } => {
                self.state = State::LowDigits { is_key, high, digits: 0, code: 0 };
                Ok(())
            }
            State::LowDigits { is_key, high, digits, code } => {
                let Some(digit) = hex(byte) else { return self.fail("a bad \\u escape") };
                let code = code * 16 + digit;
                if digits < 3 {
                    self.state = State::LowDigits { is_key, high, digits: digits + 1, code };
                    return Ok(());
                }
                if (0xdc00..0xe000).contains(&code) {
                    self.code_point(is_key, 0x10000 + ((high - 0xd800) << 10) + (code - 0xdc00), hit);
                } else {
                    self.code_point(is_key, 0xfffd, hit);
                    if (0xd800..0xdc00).contains(&code) {
                        self.state = State::LowBackslash { is_key, high: code };
                        return Ok(());
                    }
                    let code = if (0xdc00..0xe000).contains(&code) { 0xfffd } else { code };
                    self.code_point(is_key, code, hit);
                }
                self.state = State::Text { is_key };
                Ok(())
            }
            State::Number => Ok(()),
            State::Word { expected, at } => {
                if byte != expected[at as usize] {
                    return self.fail("a bad word");
                }
                if at as usize + 1 == expected.len() {
                    self.value_ends(hit);
                    self.state = if self.depth == 0 { State::Done } else { State::After };
                } else {
                    self.state = State::Word { expected, at: at + 1 };
                }
                Ok(())
            }
            State::Done => {
                if self.is_space(byte) {
                    Ok(())
                } else {
                    self.fail("text after the value")
                }
            }
        }
    }

    fn begin_value(&mut self, byte: u8, hit: &mut dyn FnMut(Hit)) -> Result<(), &'static str> {
        match byte {
            b'"' => {
                self.value_starts(ValueKind::Text, hit);
                self.state = State::Text { is_key: false };
            }
            b'{' => {
                self.value_starts(ValueKind::Other, hit);
                self.open(true)?;
                self.state = State::FirstKey;
            }
            b'[' => {
                self.value_starts(ValueKind::Other, hit);
                self.open(false)?;
                self.state = State::FirstElement;
            }
            b'-' | b'0'..=b'9' => {
                self.value_starts(ValueKind::Other, hit);
                self.state = State::Number;
            }
            b't' => {
                self.value_starts(ValueKind::Other, hit);
                self.state = State::Word { expected: b"true", at: 1 };
            }
            b'f' => {
                self.value_starts(ValueKind::Other, hit);
                self.state = State::Word { expected: b"false", at: 1 };
            }
            b'n' => {
                self.value_starts(ValueKind::Other, hit);
                self.state = State::Word { expected: b"null", at: 1 };
            }
            _ => return self.fail("expected a value"),
        }
        Ok(())
    }
}

fn hex(byte: u8) -> Option<u32> {
    match byte {
        b'0'..=b'9' => Some((byte - b'0') as u32),
        b'a'..=b'f' => Some((byte - b'a' + 10) as u32),
        b'A'..=b'F' => Some((byte - b'A' + 10) as u32),
        _ => None,
    }
}

/// Feeds all of `bytes` and collects every hit, for tests and small inputs.
pub fn collect(path: &[Seg], mode: Mode, bytes: &[u8], piece: usize) -> Result<Vec<(u32, Vec<u8>)>, &'static str> {
    let mut scanner = Scanner::new(path, mode);
    let mut hits: Vec<(u32, Vec<u8>)> = Vec::new();
    for chunk in bytes.chunks(piece.max(1)) {
        scanner.feed(chunk, &mut |h| match h {
            Hit::Start { index, .. } => hits.push((index, Vec::new())),
            Hit::Piece(p) => hits.last_mut().unwrap().1.extend_from_slice(p),
            Hit::End => {}
        })?;
    }
    scanner.finish(&mut |h| if let Hit::End = h {})?;
    Ok(hits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json;

    const DOC: &[u8] = br#" {"type":"x","item":{"name":"bash","arguments":"{\"command\": \"ls\\n\u00e9\ud83e\udd80\"}","n":-12.5e1,"ok":true},
        "list":[{"t":"a"},{"t":"b","v":[1,2,{"z":null}]}],"type2":"y"} "#;

    #[test]
    fn text_at_path_any_piece_size() {
        for piece in 1..DOC.len() + 1 {
            let hits = collect(&[Seg::Key("item"), Seg::Key("arguments")], Mode::Text, DOC, piece).unwrap();
            assert_eq!(hits, vec![(0, "{\"command\": \"ls\\n\u{e9}\u{1f980}\"}".as_bytes().to_vec())]);
        }
    }

    #[test]
    fn any_index() {
        let hits = collect(&[Seg::Key("list"), Seg::Any, Seg::Key("t")], Mode::Text, DOC, 3).unwrap();
        assert_eq!(hits, vec![(0, b"a".to_vec()), (1, b"b".to_vec())]);
    }

    #[test]
    fn raw_values_parse_back() {
        for piece in 1..DOC.len() + 1 {
            for path in [
                &[Seg::Key("item")][..],
                &[Seg::Key("list"), Seg::Index(1)][..],
                &[Seg::Key("item"), Seg::Key("n")][..],
                &[Seg::Key("item"), Seg::Key("ok")][..],
            ] {
                let hits = collect(path, Mode::Raw, DOC, piece).unwrap();
                assert_eq!(hits.len(), 1, "{path:?}");
                let whole = json::parse(DOC).unwrap();
                let mut expect = &whole;
                for seg in path {
                    expect = match seg {
                        Seg::Key(k) => expect.get(k).unwrap(),
                        Seg::Index(i) => &expect.list()[*i as usize],
                        Seg::Any => unreachable!(),
                    };
                }
                assert_eq!(&json::parse(&hits[0].1).unwrap(), expect, "{path:?} piece {piece}");
            }
        }
    }

    #[test]
    fn rejects_bad_json() {
        for bad in [&b"{"[..], b"{\"a\" 1}", b"[1,]", b"[1 2]", b"\"\x01\"", b"{} {}", b"[}", b"tru"] {
            assert!(collect(&[], Mode::Text, bad, 1).is_err(), "{}", String::from_utf8_lossy(bad));
        }
    }

    #[test]
    fn agrees_with_the_tree_parser_on_strings() {
        let samples = ["plain", "a\"b", "line\nnext", "\u{1}\u{1f}", "é🦀", "\\"];
        for s in samples {
            let encoded = json::write(&json::text(s));
            let hits = collect(&[], Mode::Text, &encoded, 1).unwrap();
            assert_eq!(hits, vec![(0, s.as_bytes().to_vec())]);
        }
    }
}
