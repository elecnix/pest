//! The tools. Each reads its arguments from the answer in the journal and writes its result as a `Result`
//! record, both by streaming, so a tool's input and output never sit whole in memory.

use std::fs::{self, File};
use std::io::{self, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::answer::{self, kinds, scan, short, Buffers, Short, Source};
use crate::journal::{put_short, Journal, Kind, Pending, Place};
use crate::peers;
use crate::provider::{self, Api};
use crate::scan::{Hit, Mode, Scanner, Seg};
use crate::session::{self, Meta, Store};

/// At most this much output goes into a result: the last part of a command's output, the first of a file's.
pub const MAX_OUTPUT: u64 = 50 << 10;
const MAX_LINES: u64 = 2000;

/// Where a call sits in its answer.
pub struct CallRef {
    pub answer: Place,
    pub turn: u32,
    pub call: u16,
    /// The item (Responses) or content block (Messages) of the call.
    pub element: u32,
    pub id: Short,
    pub name: Short,
}

pub fn answer_source<'j>(journal: &'j Journal, api: Api, place: &Place) -> Source<'j> {
    Source { file: &journal.file, start: place.payload_offset() + 6, end: place.payload_offset() + place.length as u64, sse: false, list: api == Api::Responses }
}

fn element_path<'a>(api: Api, element: u32, rest: &[Seg<'a>]) -> Vec<Seg<'a>> {
    let mut path = match api {
        Api::Responses => vec![Seg::Index(element)],
        Api::Messages => vec![Seg::Key("content"), Seg::Index(element)],
    };
    path.extend_from_slice(rest);
    path
}

/// Finds call `call` of the last answer.
pub fn find_call(journal: &Journal, api: Api, call: u16, buffers: &mut Buffers) -> Result<CallRef, String> {
    let mut last: Option<Place> = None;
    journal
        .walk(|p| {
            if p.kind == Kind::Answer {
                last = Some(p);
            }
            Ok(true)
        })
        .map_err(|e| e.to_string())?;
    let answer = last.ok_or("no answer")?;
    let mut turn = [0u8; 4];
    journal.file.read_exact_at(&mut turn, answer.payload_offset()).map_err(|e| e.to_string())?;
    let source = answer_source(journal, api, &answer);
    let (list, call_kind): (&[Seg], &str) = match api {
        Api::Responses => (&[], "function_call"),
        Api::Messages => (&[Seg::Key("content")], "tool_use"),
    };
    let all = kinds(source, list, &mut buffers.scan)?;
    let element = all.iter().enumerate().filter(|(_, k)| k.as_str() == call_kind).nth(call as usize).map(|(i, _)| i as u32).ok_or("the call is not in the answer")?;
    let id_key = if api == Api::Responses { "call_id" } else { "id" };
    let id = short(source, &element_path(api, element, &[Seg::Key(id_key)]), &mut buffers.scan)?.ok_or("a call has no id")?;
    let name = short(source, &element_path(api, element, &[Seg::Key("name")]), &mut buffers.scan)?.ok_or("a call has no name")?;
    Ok(CallRef { answer, turn: u32::from_le_bytes(turn), call, element, id, name })
}

/// Streams the text of one argument, or its raw JSON in `Mode::Raw`. Gives whether the argument is present.
/// The whole arguments object of a call, as JSON text, of at most `limit` bytes.
pub fn arguments_json(journal: &Journal, api: Api, call: &CallRef, limit: usize, buffers: &mut Buffers) -> Result<Vec<u8>, String> {
    let source = answer_source(journal, api, &call.answer);
    let (path, mode) = match api {
        Api::Messages => (element_path(api, call.element, &[Seg::Key("input")]), Mode::Raw),
        Api::Responses => (element_path(api, call.element, &[Seg::Key("arguments")]), Mode::Text),
    };
    let mut out = Vec::new();
    scan(source, &path, mode, &mut buffers.scan, &mut |h| {
        if let Hit::Piece(p) = h {
            if out.len() + p.len() > limit {
                return Err(format!("the arguments are longer than {limit} bytes"));
            }
            out.extend_from_slice(p);
        }
        Ok(())
    })?;
    Ok(out)
}

pub fn argument(journal: &Journal, api: Api, call: &CallRef, field: &str, mode: Mode, buffers: &mut Buffers, sink: &mut dyn FnMut(&[u8]) -> Result<(), String>) -> Result<bool, String> {
    let source = answer_source(journal, api, &call.answer);
    let inner_path = [Seg::Key(field)];
    let mut present = false;
    let mut failure: Option<String> = None;
    match api {
        Api::Messages => {
            let path = element_path(api, call.element, &[Seg::Key("input"), Seg::Key(field)]);
            scan(source, &path, mode, &mut buffers.scan, &mut |h| {
                match h {
                    Hit::Start { .. } => present = true,
                    Hit::Piece(p) => sink(p)?,
                    Hit::End => {}
                }
                Ok(())
            })?;
        }
        Api::Responses => {
            // The arguments are a JSON object inside a string: a second scanner reads the first one's text.
            let mut inner = Scanner::new(&inner_path, mode);
            let path = element_path(api, call.element, &[Seg::Key("arguments")]);
            scan(source, &path, Mode::Text, &mut buffers.scan, &mut |h| {
                if let Hit::Piece(p) = h {
                    inner
                        .feed(p, &mut |hit| match hit {
                            Hit::Start { .. } => present = true,
                            Hit::Piece(q) => {
                                if failure.is_none() {
                                    if let Err(e) = sink(q) {
                                        failure = Some(e);
                                    }
                                }
                            }
                            Hit::End => {}
                        })
                        .map_err(|e| format!("the arguments are not JSON: {e}"))?;
                }
                Ok(())
            })?;
            if let Some(e) = failure {
                return Err(e);
            }
            inner.finish(&mut |_| {}).map_err(|e| format!("the arguments are not JSON: {e}"))?;
        }
    }
    Ok(present)
}

pub fn argument_text(journal: &Journal, api: Api, call: &CallRef, field: &str, limit: usize, buffers: &mut Buffers) -> Result<Option<String>, String> {
    let mut bytes = Vec::new();
    let present = argument(journal, api, call, field, Mode::Text, buffers, &mut |p| {
        if bytes.len() + p.len() > limit {
            return Err(format!("the argument {field} is longer than {limit} bytes"));
        }
        bytes.extend_from_slice(p);
        Ok(())
    })?;
    Ok(if present { Some(String::from_utf8_lossy(&bytes).into_owned()) } else { None })
}

pub fn argument_number(journal: &Journal, api: Api, call: &CallRef, field: &str, buffers: &mut Buffers) -> Result<Option<u64>, String> {
    let mut bytes = Vec::new();
    let present = argument(journal, api, call, field, Mode::Raw, buffers, &mut |p| {
        if bytes.len() < 32 {
            bytes.extend_from_slice(p);
        }
        Ok(())
    })?;
    if !present {
        return Ok(None);
    }
    let text = String::from_utf8_lossy(&bytes);
    let text = text.trim_matches('"');
    text.parse::<f64>().map(|n| Some(n.max(0.0) as u64)).map_err(|_| format!("{field} is not a number"))
}

/// Writes a `Result` record: the call's place and id, then the result item with the text that `body` gives.
pub struct ResultWriter<'j> {
    journal: &'j mut Journal,
    pending: Pending,
    error: Option<io::Error>,
}

impl<'j> ResultWriter<'j> {
    pub fn begin(journal: &'j mut Journal, api: Api, call: &CallRef) -> io::Result<ResultWriter<'j>> {
        let mut head = Vec::new();
        head.extend_from_slice(&call.call.to_le_bytes());
        put_short(&mut head, call.id.as_bytes());
        head.extend_from_slice(&provider::result_start(api, call.id.as_str()));
        let mut pending = journal.pending();
        journal.write_pending(&mut pending, &head)?;
        Ok(ResultWriter { journal, pending, error: None })
    }

    pub fn text(&mut self, piece: &[u8]) {
        let mut out = Vec::with_capacity(piece.len() + 16);
        answer::escape_text(&mut out, piece);
        if let Err(e) = self.journal.write_pending(&mut self.pending, &out) {
            self.error.get_or_insert(e);
        }
    }

    /// Copies a file's bytes from `start` to `end`.
    pub fn file(&mut self, file: &File, start: u64, end: u64, buffer: &mut [u8]) -> io::Result<()> {
        let mut at = start;
        while at < end {
            let take = (buffer.len() as u64).min(end - at) as usize;
            let n = file.read_at(&mut buffer[..take], at)?;
            if n == 0 {
                break;
            }
            let piece = buffer[..n].to_vec();
            self.text(&piece);
            at += n as u64;
        }
        Ok(())
    }

    pub fn finish(mut self, buffer: &mut [u8]) -> io::Result<()> {
        if let Some(e) = self.error.take() {
            return Err(e);
        }
        self.journal.write_pending(&mut self.pending, provider::RESULT_END)?;
        self.journal.finish_pending(self.pending, Kind::Result, buffer)?;
        Ok(())
    }
}

pub fn resolve_path(meta: &Meta, path: &str) -> PathBuf {
    let p = Path::new(path);
    if p.is_absolute() { p.to_path_buf() } else { Path::new(&meta.cwd).join(p) }
}

/// Runs a tool that finishes at once, and writes its result.
pub fn run_inline(store: &Store, meta: &Meta, journal: &mut Journal, call: &CallRef, buffers: &mut Buffers) -> io::Result<()> {
    let api = meta.api;
    let name = call.name.as_str().to_string();
    let outcome: Result<Output, String> = match name.as_str() {
        "read" => read(meta, journal, call, buffers),
        "write" => write(meta, journal, call, buffers),
        "send" => send(store, meta, journal, call, buffers),
        "spawn" => spawn(store, meta, journal, call, buffers),
        other => Err(format!("there is no tool named {other}")),
    };
    let mut writer = ResultWriter::begin(journal, api, call)?;
    match outcome {
        Ok(Output::Text(text)) => writer.text(text.as_bytes()),
        Ok(Output::File { file, start, end, after }) => {
            writer.file(&file, start, end, &mut buffers.read)?;
            writer.text(after.as_bytes());
        }
        Err(e) => {
            writer.text(b"error: ");
            writer.text(e.as_bytes());
        }
    }
    writer.finish(&mut buffers.scan)
}

pub enum Output {
    Text(String),
    /// A range of a file, then a note.
    File { file: File, start: u64, end: u64, after: String },
}

fn required(journal: &Journal, api: Api, call: &CallRef, field: &str, buffers: &mut Buffers) -> Result<String, String> {
    argument_text(journal, api, call, field, 64 << 10, buffers)?.ok_or_else(|| format!("{field} is required"))
}

fn read(meta: &Meta, journal: &Journal, call: &CallRef, buffers: &mut Buffers) -> Result<Output, String> {
    let path = required(journal, meta.api, call, "path", buffers)?;
    let offset = argument_number(journal, meta.api, call, "offset", buffers)?.unwrap_or(1).max(1);
    let limit = argument_number(journal, meta.api, call, "limit", buffers)?.unwrap_or(MAX_LINES).clamp(1, MAX_LINES);
    let full = resolve_path(meta, &path);
    let file = File::open(&full).map_err(|e| format!("{}: {e}", full.display()))?;
    if file.metadata().map(|m| m.is_dir()).unwrap_or(false) {
        return Err(format!("{} is a folder", full.display()));
    }
    // Find the byte range of the lines asked for, reading through the shard's buffer.
    let mut line = 1u64;
    let mut start = if offset == 1 { Some(0u64) } else { None };
    let mut end: Option<u64> = None;
    let mut at = 0u64;
    let buffer = &mut buffers.read;
    loop {
        let n = file.read_at(buffer, at).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        for (i, &b) in buffer[..n].iter().enumerate() {
            if b == b'\n' {
                line += 1;
                if line == offset {
                    start = Some(at + i as u64 + 1);
                }
                if line == offset + limit {
                    end = Some(at + i as u64 + 1);
                    break;
                }
            }
        }
        at += n as u64;
        if end.is_some() {
            break;
        }
        if let Some(s) = start {
            if at - s > MAX_OUTPUT {
                break;
            }
        }
    }
    let Some(start) = start else { return Err(format!("the file has {} lines", line - 1)) };
    let mut end = end.unwrap_or(at);
    let mut after = String::new();
    if end - start > MAX_OUTPUT {
        end = start + MAX_OUTPUT;
        after = "\n[cut at 50 KB: read on with a larger offset]".into();
    } else if end < at || line > offset + limit - 1 && end != at {
        after = format!("\n[more lines follow: read on with offset {}]", offset + limit);
    }
    Ok(Output::File { file, start, end, after })
}

fn write(meta: &Meta, journal: &Journal, call: &CallRef, buffers: &mut Buffers) -> Result<Output, String> {
    let path = required(journal, meta.api, call, "path", buffers)?;
    let full = resolve_path(meta, &path);
    let parent = full.parent().ok_or("the path has no folder")?.to_path_buf();
    fs::create_dir_all(&parent).map_err(|e| format!("{}: {e}", parent.display()))?;
    let temporary = parent.join(format!(".{}.rattle-{}-{}", full.file_name().map(|n| n.to_string_lossy()).unwrap_or_default(), call.turn, call.call));
    let mut file = File::create(&temporary).map_err(|e| format!("{}: {e}", temporary.display()))?;
    let mut written = 0u64;
    let present = argument(journal, meta.api, call, "content", Mode::Text, buffers, &mut |p| {
        written += p.len() as u64;
        file.write_all(p).map_err(|e| e.to_string())
    })?;
    if !present {
        let _ = fs::remove_file(&temporary);
        return Err("content is required".into());
    }
    file.sync_data().map_err(|e| e.to_string())?;
    drop(file);
    fs::rename(&temporary, &full).map_err(|e| format!("{}: {e}", full.display()))?;
    session::sync_dir(&parent).map_err(|e| e.to_string())?;
    Ok(Output::Text(format!("wrote {written} bytes to {}", full.display())))
}

/// The lines of the pest sessions that match, and how many matched in all.
fn pest_peers(store: &Store, meta: &Meta, query: &str) -> Result<(Vec<String>, usize), String> {
    let mut lines = Vec::new();
    let mut matched = 0;
    for id in store.ids().map_err(|e| e.to_string())? {
        if id == meta.id {
            continue;
        }
        let Ok(peer) = Meta::read(&store.dir(&id)) else { continue };
        let hay = format!("{} {} {}", peer.id, peer.name, peer.description).to_lowercase();
        if query.is_empty() || hay.contains(query) {
            matched += 1;
            if lines.len() < PEER_LINES {
                let role = if peer.parent == meta.id {
                    " (you are its user)"
                } else if peer.id == meta.parent {
                    " (your user)"
                } else {
                    ""
                };
                lines.push(format!("{}\t{}\t{}{}", peer.id, peer.name, peer.description, role));
            }
        }
    }
    Ok((lines, matched))
}

/// At most this many agents in one answer of `peer_search`.
const PEER_LINES: usize = 100;

/// Work that waits on another process, which a worker thread does so that the shard never waits.
pub enum Job {
    Search { query: String, lines: Vec<String>, matched: usize, name: String, cwd: String },
    SendPi { to: String, id: String, text: String, name: String, cwd: String },
    SendClaude { to: String, id: String, text: String },
    /// A tool of one of the session's MCP servers.
    Mcp { session: PathBuf, cwd: PathBuf, server: crate::mcp::Server, tool: String, arguments: crate::json::Value },
}

impl Job {
    pub fn run(self) -> Result<String, String> {
        let places = peers::Places::from_env();
        match self {
            Job::Search { query, mut lines, mut matched, name, cwd } => {
                let mut others = Vec::new();
                let mut notes = Vec::new();
                match peers::pi_sessions(&places, &name, &cwd) {
                    Ok(found) => others.extend(found),
                    Err(e) => notes.push(format!("[pi sessions could not be listed: {e}]")),
                }
                others.extend(peers::claude_sessions(&places));
                for peer in others {
                    let hay = format!("{} {} {}", peer.address, peer.name, peer.cwd).to_lowercase();
                    if query.is_empty() || hay.contains(&query) {
                        matched += 1;
                        if lines.len() < PEER_LINES {
                            lines.push(format!("{}\t{}\tin {}{}", peer.address, peer.name, peer.cwd, if peer.status.is_empty() { String::new() } else { format!(" ({})", peer.status) }));
                        }
                    }
                }
                let mut text = if lines.is_empty() { "no agent matches".to_string() } else { lines.join("\n") };
                if matched > lines.len() {
                    text.push_str(&format!("\n[{} more match: narrow the query]", matched - lines.len()));
                }
                for note in notes {
                    text.push('\n');
                    text.push_str(&note);
                }
                Ok(text)
            }
            Job::SendPi { to, id, text, name, cwd } => {
                peers::pi_send(&places, &name, &cwd, &to, &id, &text).map_err(|e| e.to_string())?;
                Ok(format!("sent to pi:{to}"))
            }
            Job::SendClaude { to, id, text } => {
                peers::claude_send(&places, &to, &id, &text).map_err(|e| e.to_string())?;
                Ok(format!("sent to claude:{to}"))
            }
            Job::Mcp { session, cwd, server, tool, arguments } => crate::mcp::call(&session, &server, &cwd, &tool, arguments),
        }
    }
}

/// The job that a call needs, if it waits on another process. An error is the call's result.
pub fn job(store: &Store, meta: &Meta, journal: &Journal, call: &CallRef, buffers: &mut Buffers) -> Option<Result<Job, String>> {
    let name = format!("pest:{}", meta.name);
    match call.name.as_str() {
        name if name.starts_with("mcp__") => Some((|| {
            let dir = store.dir(&meta.id);
            let (servers, tools) = crate::mcp::read_setup(&dir)?.ok_or("this session has no MCP servers")?;
            let tool = tools.into_iter().find(|t| t.exposed() == name).ok_or_else(|| format!("there is no tool named {name}"))?;
            let server = servers.into_iter().find(|s| s.name == tool.server).ok_or_else(|| format!("there is no server named {}", tool.server))?;
            let raw = arguments_json(journal, meta.api, call, 900 << 10, buffers)?;
            let arguments = if raw.trim_ascii().is_empty() { crate::json::obj(vec![]) } else { crate::json::parse(&raw).map_err(|e| format!("the arguments are not JSON: {e}"))? };
            Ok(Job::Mcp { session: dir, cwd: PathBuf::from(&meta.cwd), server, tool: tool.name, arguments })
        })()),
        "peer_search" => Some((|| {
            let query = argument_text(journal, meta.api, call, "query", 1 << 10, buffers)?.unwrap_or_default().to_lowercase();
            let (lines, matched) = pest_peers(store, meta, &query)?;
            Ok(Job::Search { query, lines, matched, name, cwd: meta.cwd.clone() })
        })()),
        "send" => {
            let to = match required(journal, meta.api, call, "to", buffers) {
                Ok(to) => to,
                Err(e) => return Some(Err(e)),
            };
            let external = match peers::target(&to) {
                peers::Target::Pest(_) => return None,
                peers::Target::Pi(t) => (true, t.to_string()),
                peers::Target::Claude(t) => (false, t.to_string()),
            };
            Some((|| {
                let body = argument_text(journal, meta.api, call, "text", 900 << 10, buffers)?.ok_or("text is required")?;
                let state = fs::canonicalize(&store.root).unwrap_or_else(|_| store.root.clone());
                let text = format!(
                    "Message from pest agent {} ({}). Reply with: rattle-agent deliver --state {} --from ADDRESS {} 'TEXT', where ADDRESS is pi:YOUR_SESSION or claude:YOUR_SESSION.\n\n{body}",
                    meta.name,
                    meta.id,
                    state.display(),
                    meta.id
                );
                // The id is the same each time this call runs, so that the receiver can tell a repeat.
                let id = format!("pest-{}-{}-{}", meta.id, call.turn, call.call);
                Ok(match external {
                    (true, to) => Job::SendPi { to, id, text, name, cwd: meta.cwd.clone() },
                    (false, to) => Job::SendClaude { to, id, text },
                })
            })())
        }
        _ => None,
    }
}

/// Writes the result of a call that a worker did.
pub fn write_result(journal: &mut Journal, api: Api, call: &CallRef, outcome: &Result<String, String>, buffers: &mut Buffers) -> io::Result<()> {
    let mut writer = ResultWriter::begin(journal, api, call)?;
    match outcome {
        Ok(text) => writer.text(text.as_bytes()),
        Err(e) => {
            writer.text(b"error: ");
            writer.text(e.as_bytes());
        }
    }
    writer.finish(&mut buffers.scan)
}

fn send(store: &Store, meta: &Meta, journal: &Journal, call: &CallRef, buffers: &mut Buffers) -> Result<Output, String> {
    let to = required(journal, meta.api, call, "to", buffers)?;
    let target = store.resolve(&to)?;
    if target.id == meta.id {
        return Err("an agent can't send to itself".into());
    }
    // The spawner is its child's user, so its words arrive as the user's. Anyone else's arrive as a peer's.
    let intro = if target.parent == meta.id {
        String::new()
    } else {
        format!("Message from agent {} ({}). Reply with send to {}.\n\n", meta.name, meta.id, meta.id)
    };
    let name = format!("m-{}-{}-{}", meta.id, call.turn, call.call);
    let kind = if target.parent == meta.id { "prompt" } else { "message" };
    let mut failure: Option<String> = None;
    store
        .deliver(&target.id, &name, &meta.id, kind, &mut |file| {
            file.write_all(intro.as_bytes())?;
            let r = argument(journal, meta.api, call, "text", Mode::Text, buffers, &mut |p| file.write_all(p).map_err(|e| e.to_string()));
            match r {
                Ok(true) => Ok(()),
                Ok(false) => {
                    failure = Some("text is required".into());
                    Ok(())
                }
                Err(e) => {
                    failure = Some(e);
                    Ok(())
                }
            }
        })
        .map_err(|e| e.to_string())?;
    if let Some(e) = failure {
        let _ = fs::remove_file(store.dir(&target.id).join("inbox").join(&name));
        return Err(e);
    }
    Ok(Output::Text(format!("sent to {} ({})", target.name, target.id)))
}

fn spawn(store: &Store, meta: &Meta, journal: &Journal, call: &CallRef, buffers: &mut Buffers) -> Result<Output, String> {
    let name = required(journal, meta.api, call, "name", buffers)?;
    let description = argument_text(journal, meta.api, call, "description", 4 << 10, buffers)?.unwrap_or_default();
    let mut prompt = Vec::new();
    let present = argument(journal, meta.api, call, "prompt", Mode::Text, buffers, &mut |p| {
        prompt.extend_from_slice(p);
        Ok(())
    })?;
    if !present {
        return Err("prompt is required".into());
    }
    let id = session::derived_id(&[meta.id.as_bytes(), &call.turn.to_le_bytes(), &call.call.to_le_bytes()]);
    let child = Meta { id: id.clone(), name: name.clone(), description, parent: meta.id.clone(), ..meta.clone() };
    let created = store.create(&child, &prompt).map_err(|e| e.to_string())?;
    let _ = created;
    Ok(Output::Text(format!("started agent {name} ({id}). You are its user: send to {id} to add requests. Its answers come to you as messages.")))
}

/// The last `MAX_OUTPUT` bytes of a command's output, then its exit status.
pub fn bash_result(journal: &mut Journal, api: Api, call: &CallRef, output: &Path, status: &str, buffers: &mut Buffers) -> io::Result<()> {
    let mut writer = ResultWriter::begin(journal, api, call)?;
    if let Ok(mut file) = File::open(output) {
        let size = file.seek(SeekFrom::End(0))?;
        let start = size.saturating_sub(MAX_OUTPUT);
        if start > 0 {
            writer.text(format!("[the first {start} bytes are cut]\n").as_bytes());
        }
        writer.file(&file, start, size, &mut buffers.read)?;
    }
    writer.text(b"\n");
    writer.text(status.as_bytes());
    writer.finish(&mut buffers.scan)
}

/// The text of the last answer, for a report to the parent.
pub fn answer_text(journal: &Journal, api: Api, buffers: &mut Buffers, sink: &mut dyn FnMut(&[u8]) -> io::Result<()>) -> Result<(), String> {
    let mut last: Option<Place> = None;
    journal
        .walk(|p| {
            if p.kind == Kind::Answer {
                last = Some(p);
            }
            Ok(true)
        })
        .map_err(|e| e.to_string())?;
    let Some(answer) = last else { return Ok(()) };
    let source = answer_source(journal, api, &answer);
    let path: Vec<Seg> = match api {
        Api::Responses => vec![Seg::Any, Seg::Key("content")],
        Api::Messages => vec![Seg::Key("content"), Seg::Any, Seg::Key("text")],
    };
    scan(source, &path, Mode::Text, &mut buffers.scan, &mut |h| {
        if let Hit::Piece(p) = h {
            sink(p).map_err(|e| e.to_string())?;
        }
        Ok(())
    })
}
