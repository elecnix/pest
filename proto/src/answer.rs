//! Turns a model's response, read back from the spool, into one `Answer` record, without holding any of it.

use std::fs::File;
use std::os::unix::fs::FileExt;

use crate::http::DataFilter;
use crate::journal::{Journal, Kind, Pending};
use crate::json;
use crate::provider::Api;
use crate::scan::{Hit, Mode, Scanner, Seg};

/// A range of a file to scan, and whether it is a server-sent event whose data is the JSON.
#[derive(Clone, Copy)]
pub struct Source<'a> {
    pub file: &'a File,
    pub start: u64,
    pub end: u64,
    pub sse: bool,
    /// The range holds a list's elements without its brackets, as an `Answer` record of Responses does.
    pub list: bool,
}

/// Scans the source for the value at `path`.
pub fn scan(source: Source, path: &[Seg], mode: Mode, buffer: &mut [u8], hit: &mut dyn FnMut(Hit) -> Result<(), String>) -> Result<(), String> {
    let mut scanner = Scanner::new(path, mode);
    let mut filter = DataFilter::new();
    let mut failure: Option<String> = None;
    let mut at = source.start;
    if source.list {
        scanner.feed(b"[", &mut |_| {}).map_err(str::to_string)?;
    }
    while at < source.end {
        let take = (buffer.len() as u64).min(source.end - at) as usize;
        source.file.read_exact_at(&mut buffer[..take], at).map_err(|e| e.to_string())?;
        at += take as u64;
        let mut on_hit = |h: Hit| {
            if failure.is_none() {
                if let Err(e) = hit(h) {
                    failure = Some(e);
                }
            }
        };
        if source.sse {
            filter.feed(&buffer[..take], &mut |data| scanner.feed(data, &mut on_hit).map_err(str::to_string))?;
        } else {
            scanner.feed(&buffer[..take], &mut on_hit).map_err(str::to_string)?;
        }
        if let Some(e) = failure.take() {
            return Err(e);
        }
    }
    if source.list {
        scanner.feed(b"]", &mut |_| {}).map_err(str::to_string)?;
    }
    scanner.finish(&mut |_| {}).map_err(str::to_string)?;
    Ok(())
}

/// A short string: an id, a name, a type, an error message.
#[derive(Clone, Copy)]
pub struct Short {
    bytes: [u8; 512],
    len: u16,
    pub long: bool,
}

impl Short {
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }

    pub fn as_str(&self) -> &str {
        std::str::from_utf8(self.as_bytes()).unwrap_or("")
    }
}

pub fn short(source: Source, path: &[Seg], buffer: &mut [u8]) -> Result<Option<Short>, String> {
    let mut found: Option<Short> = None;
    scan(source, path, Mode::Text, buffer, &mut |h| {
        match h {
            Hit::Start { .. } if found.is_none() => found = Some(Short { bytes: [0; 512], len: 0, long: false }),
            Hit::Piece(p) => {
                if let Some(s) = found.as_mut() {
                    let room = 512 - s.len as usize;
                    let take = room.min(p.len());
                    s.bytes[s.len as usize..s.len as usize + take].copy_from_slice(&p[..take]);
                    s.len += take as u16;
                    s.long |= take < p.len();
                }
            }
            _ => {}
        }
        Ok(())
    })?;
    Ok(found)
}

/// The kinds of the elements of the list at `path`, in order. A shard holds this only while it reads one answer.
pub fn kinds(source: Source, path: &[Seg], buffer: &mut [u8]) -> Result<Vec<Short>, String> {
    let mut list_path: Vec<Seg> = path.to_vec();
    list_path.push(Seg::Any);
    list_path.push(Seg::Key("type"));
    let mut all: Vec<(u32, Short)> = Vec::new();
    scan(source, &list_path, Mode::Text, buffer, &mut |h| {
        match h {
            Hit::Start { index, .. } => all.push((index, Short { bytes: [0; 512], len: 0, long: false })),
            Hit::Piece(p) => {
                let s = &mut all.last_mut().unwrap().1;
                let take = (512 - s.len as usize).min(p.len());
                s.bytes[s.len as usize..s.len as usize + take].copy_from_slice(&p[..take]);
                s.len += take as u16;
            }
            Hit::End => {}
        }
        Ok(())
    })?;
    // Elements without a type are skipped; the index says which element each kind belongs to.
    let count = all.iter().map(|(i, _)| *i + 1).max().unwrap_or(0);
    let mut out = vec![Short { bytes: [0; 512], len: 0, long: false }; count as usize];
    for (i, s) in all {
        out[i as usize] = s;
    }
    Ok(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Block {
    None,
    /// A text block, started at this mark of the payload.
    Text { mark: u64, bytes: u64 },
    Tool { mark: u64, input: u64 },
    Other,
}

/// The state of one answer being written. It is a few numbers.
pub struct AnswerState {
    pub api: Api,
    pub pending: Pending,
    /// Items (Responses) or content blocks (Messages) written so far.
    parts: u32,
    calls: u16,
    block: Block,
    items_done: bool,
    pub complete: bool,
}

const PAYLOAD_HEAD: u64 = 6;

/// Shard-owned buffers that a session borrows while its answer is read.
pub struct Buffers {
    pub read: Vec<u8>,
    pub scan: Vec<u8>,
    pub escape: Vec<u8>,
}

impl Buffers {
    pub fn new() -> Buffers {
        Buffers { read: vec![0; 64 << 10], scan: vec![0; 64 << 10], escape: Vec::with_capacity(128 << 10) }
    }
}

impl AnswerState {
    pub fn begin(journal: &Journal, api: Api, turn: u32) -> std::io::Result<AnswerState> {
        let mut pending = journal.pending();
        let mut head = [0u8; 6];
        head[..4].copy_from_slice(&turn.to_le_bytes());
        journal.write_pending(&mut pending, &head)?;
        Ok(AnswerState { api, pending, parts: 0, calls: 0, block: Block::None, items_done: false, complete: false })
    }

    fn put(&mut self, journal: &Journal, bytes: &[u8]) -> Result<(), String> {
        journal.write_pending(&mut self.pending, bytes).map_err(|e| e.to_string())
    }

    fn put_escaped(&mut self, journal: &Journal, text: &[u8]) -> Result<(), String> {
        let mut out = Vec::with_capacity(text.len() + 2);
        json::escape_into(&mut out, std::str::from_utf8(text).unwrap_or(""));
        self.put(journal, &out)
    }

    /// Copies the string at `path` into the payload, escaped, without its quotes. Gives the bytes of text.
    fn copy_text(&mut self, journal: &Journal, source: Source, path: &[Seg], buffers: &mut Buffers, raw: bool) -> Result<u64, String> {
        let mut total = 0u64;
        let mut pending = self.pending;
        let escape = &mut buffers.escape;
        scan(source, path, Mode::Text, &mut buffers.scan, &mut |h| {
            if let Hit::Piece(p) = h {
                escape.clear();
                if raw {
                    escape.extend_from_slice(p);
                } else {
                    escape_piece(escape, p);
                }
                journal.write_pending(&mut pending, escape).map_err(|e| e.to_string())?;
                total += p.len() as u64;
            }
            Ok(())
        })?;
        self.pending = pending;
        Ok(total)
    }

    /// Copies the raw value at `path`, whatever its type.
    fn copy_raw(&mut self, journal: &Journal, source: Source, path: &[Seg], buffers: &mut Buffers) -> Result<u64, String> {
        let mut total = 0u64;
        let mut pending = self.pending;
        scan(source, path, Mode::Raw, &mut buffers.scan, &mut |h| {
            if let Hit::Piece(p) = h {
                journal.write_pending(&mut pending, p).map_err(|e| e.to_string())?;
                total += p.len() as u64;
            }
            Ok(())
        })?;
        self.pending = pending;
        Ok(total)
    }

    fn separator(&mut self, journal: &Journal) -> Result<(), String> {
        if self.parts == 0 && self.api == Api::Messages {
            self.put(journal, b"{\"role\":\"assistant\",\"content\":[")?;
        } else if self.parts > 0 {
            self.put(journal, b",")?;
        }
        Ok(())
    }

    /// Writes one Responses item from the object at `base`.
    fn responses_item<'s>(&mut self, journal: &Journal, source: Source, base: &[Seg<'s>], buffers: &mut Buffers) -> Result<(), String> {
        let path = |rest: &[Seg<'s>]| -> Vec<Seg<'s>> {
            let mut p: Vec<Seg<'s>> = base.to_vec();
            p.extend_from_slice(rest);
            p
        };
        let kind = short(source, &path(&[Seg::Key("type")]), &mut buffers.scan)?;
        match kind.as_ref().map(Short::as_str) {
            Some("message") => {
                let mark = self.pending.written;
                let parts = self.parts;
                self.separator(journal)?;
                self.put(journal, b"{\"role\":\"assistant\",\"content\":\"")?;
                let bytes = self.copy_text(journal, source, &path(&[Seg::Key("content"), Seg::Any, Seg::Key("text")]), buffers, false)?;
                if bytes == 0 {
                    self.pending.rewind(mark);
                    self.parts = parts;
                } else {
                    self.put(journal, b"\"}")?;
                    self.parts += 1;
                }
            }
            Some("function_call") => {
                let id = short(source, &path(&[Seg::Key("call_id")]), &mut buffers.scan)?.ok_or("a call has no call_id")?;
                let name = short(source, &path(&[Seg::Key("name")]), &mut buffers.scan)?.ok_or("a call has no name")?;
                if id.long || name.long {
                    return Err("a call's id or name is too long".into());
                }
                self.separator(journal)?;
                self.put(journal, b"{\"type\":\"function_call\",\"call_id\":")?;
                self.put_escaped(journal, id.as_bytes())?;
                self.put(journal, b",\"name\":")?;
                self.put_escaped(journal, name.as_bytes())?;
                self.put(journal, b",\"arguments\":\"")?;
                self.copy_text(journal, source, &path(&[Seg::Key("arguments")]), buffers, false)?;
                self.put(journal, b"\"}")?;
                self.parts += 1;
                self.calls += 1;
            }
            _ => {}
        }
        Ok(())
    }

    fn responses_list(&mut self, journal: &Journal, source: Source, base: &[Seg], buffers: &mut Buffers) -> Result<(), String> {
        let kinds = kinds(source, base, &mut buffers.scan)?;
        for i in 0..kinds.len() as u32 {
            let mut path: Vec<Seg> = base.to_vec();
            path.push(Seg::Index(i));
            self.responses_item(journal, source, &path, buffers)?;
        }
        Ok(())
    }

    fn messages_text_block(&mut self, journal: &Journal, source: Source, path: &[Seg], buffers: &mut Buffers) -> Result<(), String> {
        let mark = self.pending.written;
        let parts = self.parts;
        self.separator(journal)?;
        self.put(journal, b"{\"type\":\"text\",\"text\":\"")?;
        let bytes = self.copy_text(journal, source, path, buffers, false)?;
        self.block = Block::Text { mark, bytes };
        self.parts = parts;
        Ok(())
    }

    fn end_block(&mut self, journal: &Journal, buffers: &mut Buffers) -> Result<(), String> {
        match std::mem::replace(&mut self.block, Block::None) {
            Block::Text { mark, bytes } => {
                if bytes == 0 {
                    self.pending.rewind(mark);
                } else {
                    self.put(journal, b"\"}")?;
                    self.parts += 1;
                }
            }
            Block::Tool { mark, input } => {
                // The input is JSON that the model streamed in pieces. Keep it only if it is one object.
                let start = self.pending.base + crate::journal::HEADER as u64 + input;
                let end = self.pending.base + crate::journal::HEADER as u64 + self.pending.written;
                let mut first = None;
                let valid = end > start
                    && scan(Source { file: &journal.file, start, end, sse: false, list: false }, &[], Mode::Raw, &mut buffers.scan, &mut |h| {
                        if let (Hit::Piece(p), None) = (h, first) {
                            first = p.first().copied();
                        }
                        Ok(())
                    })
                    .is_ok()
                    && first == Some(b'{');
                if !valid {
                    self.pending.rewind(input);
                    self.put(journal, b"{}")?;
                }
                let _ = mark;
                self.put(journal, b"}")?;
                self.parts += 1;
                self.calls += 1;
            }
            Block::None | Block::Other => {}
        }
        Ok(())
    }

    fn messages_tool_start(&mut self, journal: &Journal, id: &Short, name: &Short) -> Result<u64, String> {
        if id.long || name.long {
            return Err("a call's id or name is too long".into());
        }
        let mark = self.pending.written;
        self.separator(journal)?;
        self.put(journal, b"{\"type\":\"tool_use\",\"id\":")?;
        self.put_escaped(journal, id.as_bytes())?;
        self.put(journal, b",\"name\":")?;
        self.put_escaped(journal, name.as_bytes())?;
        self.put(journal, b",\"input\":")?;
        let input = self.pending.written;
        self.block = Block::Tool { mark, input };
        Ok(input)
    }

    /// Reads one server-sent event of a streaming answer.
    pub fn event(&mut self, journal: &Journal, source: Source, buffers: &mut Buffers) -> Result<(), String> {
        if source.end - source.start < 32 {
            let mut small = [0u8; 32];
            let n = (source.end - source.start) as usize;
            source.file.read_exact_at(&mut small[..n], source.start).map_err(|e| e.to_string())?;
            let mut data = Vec::new();
            DataFilter::new().feed(&small[..n], &mut |d| {
                data.extend_from_slice(d);
                Ok(())
            })?;
            if data.is_empty() || data == b"[DONE]" {
                return Ok(());
            }
        }
        let kind = short(source, &[Seg::Key("type")], &mut buffers.scan)?;
        let kind = kind.as_ref().map(Short::as_str).unwrap_or("");
        match (self.api, kind) {
            (Api::Responses, "response.output_item.done") => {
                self.responses_item(journal, source, &[Seg::Key("item")], buffers)?;
                self.items_done = true;
            }
            (Api::Responses, "response.completed" | "response.incomplete") => {
                if !self.items_done {
                    self.responses_list(journal, source, &[Seg::Key("response"), Seg::Key("output")], buffers)?;
                }
                self.complete = true;
            }
            (Api::Responses, "response.failed") => {
                return Err(error_message(source, &[Seg::Key("response"), Seg::Key("error"), Seg::Key("message")], buffers));
            }
            (_, "error") => return Err(error_message(source, &[Seg::Key("error"), Seg::Key("message")], buffers)),
            (Api::Messages, "content_block_start") => {
                self.end_block(journal, buffers)?;
                let block = short(source, &[Seg::Key("content_block"), Seg::Key("type")], &mut buffers.scan)?;
                match block.as_ref().map(Short::as_str) {
                    Some("text") => self.messages_text_block(journal, source, &[Seg::Key("content_block"), Seg::Key("text")], buffers)?,
                    Some("tool_use") => {
                        let id = short(source, &[Seg::Key("content_block"), Seg::Key("id")], &mut buffers.scan)?.ok_or("a call has no id")?;
                        let name = short(source, &[Seg::Key("content_block"), Seg::Key("name")], &mut buffers.scan)?.ok_or("a call has no name")?;
                        self.messages_tool_start(journal, &id, &name)?;
                    }
                    _ => self.block = Block::Other,
                }
            }
            (Api::Messages, "content_block_delta") => {
                let delta = short(source, &[Seg::Key("delta"), Seg::Key("type")], &mut buffers.scan)?;
                match (self.block, delta.as_ref().map(Short::as_str)) {
                    (Block::Text { mark, bytes }, Some("text_delta")) => {
                        let more = self.copy_text(journal, source, &[Seg::Key("delta"), Seg::Key("text")], buffers, false)?;
                        self.block = Block::Text { mark, bytes: bytes + more };
                    }
                    (Block::Tool { .. }, Some("input_json_delta")) => {
                        self.copy_text(journal, source, &[Seg::Key("delta"), Seg::Key("partial_json")], buffers, true)?;
                    }
                    _ => {}
                }
            }
            (Api::Messages, "content_block_stop") => self.end_block(journal, buffers)?,
            (Api::Messages, "message_stop") => {
                self.end_block(journal, buffers)?;
                self.complete = true;
            }
            _ => {}
        }
        Ok(())
    }

    /// Reads a whole answer, from a request that did not stream.
    pub fn whole(&mut self, journal: &Journal, source: Source, buffers: &mut Buffers) -> Result<(), String> {
        match self.api {
            Api::Responses => self.responses_list(journal, source, &[Seg::Key("output")], buffers)?,
            Api::Messages => {
                let kinds = kinds(source, &[Seg::Key("content")], &mut buffers.scan)?;
                for (i, kind) in kinds.iter().enumerate() {
                    let i = i as u32;
                    match kind.as_str() {
                        "text" => {
                            self.messages_text_block(journal, source, &[Seg::Key("content"), Seg::Index(i), Seg::Key("text")], buffers)?;
                            self.end_block(journal, buffers)?;
                        }
                        "tool_use" => {
                            let id = short(source, &[Seg::Key("content"), Seg::Index(i), Seg::Key("id")], &mut buffers.scan)?.ok_or("a call has no id")?;
                            let name = short(source, &[Seg::Key("content"), Seg::Index(i), Seg::Key("name")], &mut buffers.scan)?.ok_or("a call has no name")?;
                            self.messages_tool_start(journal, &id, &name)?;
                            self.copy_raw(journal, source, &[Seg::Key("content"), Seg::Index(i), Seg::Key("input")], buffers)?;
                            self.end_block(journal, buffers)?;
                        }
                        _ => {}
                    }
                }
            }
        }
        self.complete = true;
        Ok(())
    }

    /// Closes the payload, writes the count of calls and the header, and syncs.
    pub fn finish(mut self, journal: &mut Journal, buffers: &mut Buffers) -> Result<(), String> {
        self.end_block(journal, buffers)?;
        if self.api == Api::Messages {
            if self.parts == 0 {
                self.separator(journal)?;
                self.put(journal, b"{\"type\":\"text\",\"text\":\"(no answer)\"}")?;
            }
            self.put(journal, b"]}")?;
        }
        journal.patch_pending(&self.pending, 4, &self.calls.to_le_bytes()).map_err(|e| e.to_string())?;
        let _ = PAYLOAD_HEAD;
        journal.finish_pending(self.pending, Kind::Answer, &mut buffers.scan).map_err(|e| e.to_string())?;
        Ok(())
    }
}

fn escape_piece(out: &mut Vec<u8>, piece: &[u8]) {
    for &byte in piece {
        match byte {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0..=0x1f => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                out.extend_from_slice(b"\\u00");
                out.push(HEX[(byte >> 4) as usize]);
                out.push(HEX[(byte & 15) as usize]);
            }
            _ => out.push(byte),
        }
    }
}

pub fn escape_text(out: &mut Vec<u8>, piece: &[u8]) {
    escape_piece(out, piece)
}

/// The error message at `path`, or a generic one.
pub fn error_message(source: Source, path: &[Seg], buffers: &mut Buffers) -> String {
    match short(source, path, &mut buffers.scan) {
        Ok(Some(s)) => s.as_str().to_string(),
        _ => match short(source, &[Seg::Key("error")], &mut buffers.scan) {
            Ok(Some(s)) => s.as_str().to_string(),
            _ => match short(source, &[Seg::Key("message")], &mut buffers.scan) {
                Ok(Some(s)) => s.as_str().to_string(),
                _ => "the model server reported an error".to_string(),
            },
        },
    }
}
