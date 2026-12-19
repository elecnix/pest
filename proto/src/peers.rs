//! Agents of other harnesses on this machine: pi sessions, through the pi-intercom broker, and Claude Code
//! sessions, through their session registry and messaging sockets. Each call opens a connection, does one thing
//! and closes it, under a deadline, so a peer that hangs costs a worker thread a few seconds and nothing else.

use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::json::{self, obj, text, Value};

const DEADLINE: Duration = Duration::from_secs(5);
/// The largest frame the pi broker takes, and about the size that a Claude Code session takes.
const MAX_FRAME: usize = 1 << 20;

/// Where to find the other harnesses' sessions. `from_env` reads the variables that the harnesses read.
pub struct Places {
    pub pi_broker: PathBuf,
    pub claude_sessions: PathBuf,
}

impl Places {
    pub fn from_env() -> Places {
        let home = std::env::var_os("HOME").map(PathBuf::from).unwrap_or_default();
        let pi_dir = match std::env::var("PI_CODING_AGENT_DIR") {
            Ok(d) if !d.trim().is_empty() => PathBuf::from(d.trim()),
            _ => home.join(".pi/agent"),
        };
        let claude_dir = match std::env::var("CLAUDE_CONFIG_DIR") {
            Ok(d) if !d.trim().is_empty() => PathBuf::from(d.trim()),
            _ => home.join(".claude"),
        };
        Places { pi_broker: pi_dir.join("intercom/broker.sock"), claude_sessions: claude_dir.join("sessions") }
    }
}

/// An agent of another harness, as `peer_search` lists it.
#[derive(Debug, Clone, PartialEq)]
pub struct Peer {
    /// What `send` takes as `to`: `pi:ID` or `claude:ID`.
    pub address: String,
    pub name: String,
    pub cwd: String,
    pub status: String,
}

/// Where a `send` goes.
#[derive(Debug, PartialEq)]
pub enum Target<'a> {
    Pest(&'a str),
    Pi(&'a str),
    Claude(&'a str),
}

pub fn target(to: &str) -> Target<'_> {
    if let Some(rest) = to.strip_prefix("pi:") {
        Target::Pi(rest)
    } else if let Some(rest) = to.strip_prefix("claude:") {
        Target::Claude(rest)
    } else {
        Target::Pest(to)
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn number(n: u64) -> Value {
    Value::Number(n.to_string())
}

fn connect(path: &Path) -> io::Result<UnixStream> {
    let stream = UnixStream::connect(path)?;
    stream.set_read_timeout(Some(DEADLINE))?;
    stream.set_write_timeout(Some(DEADLINE))?;
    Ok(stream)
}

// The pi-intercom broker: frames of a 4-byte big-endian length and a JSON object.

fn write_frame(stream: &mut UnixStream, value: &Value) -> io::Result<()> {
    let body = json::write(value);
    if body.len() > MAX_FRAME {
        return Err(io::Error::other("the message is larger than the broker takes"));
    }
    let mut frame = (body.len() as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(&body);
    stream.write_all(&frame)
}

fn read_frame(stream: &mut UnixStream) -> io::Result<Value> {
    let mut head = [0u8; 4];
    stream.read_exact(&mut head)?;
    let length = u32::from_be_bytes(head) as usize;
    if length > MAX_FRAME {
        return Err(io::Error::other("the broker sent a frame that is too large"));
    }
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body)?;
    json::parse(&body).map_err(io::Error::other)
}

/// Reads frames until one of type `wanted`, and fails on an error frame.
fn await_frame(stream: &mut UnixStream, wanted: &[&str]) -> io::Result<Value> {
    loop {
        let frame = read_frame(stream)?;
        let kind = frame.text_at("type").unwrap_or("");
        if wanted.contains(&kind) {
            return Ok(frame);
        }
        if kind == "error" {
            return Err(io::Error::other(format!("the pi broker refused: {}", frame.text_at("error").unwrap_or("no reason"))));
        }
    }
}

/// Joins the broker as a short-lived session named after the pest session that acts.
fn pi_register(places: &Places, name: &str, cwd: &str) -> io::Result<UnixStream> {
    let mut stream = connect(&places.pi_broker)?;
    let at = now_ms();
    let session = obj(vec![
        ("cwd", text(cwd)),
        ("model", text("pest")),
        ("pid", number(std::process::id() as u64)),
        ("startedAt", number(at)),
        ("lastActivity", number(at)),
        ("name", text(name)),
    ]);
    write_frame(&mut stream, &obj(vec![("type", text("register")), ("session", session)]))?;
    await_frame(&mut stream, &["registered"])?;
    Ok(stream)
}

/// The pi sessions that the broker knows, but for the one this call registered.
pub fn pi_sessions(places: &Places, name: &str, cwd: &str) -> io::Result<Vec<Peer>> {
    if !places.pi_broker.exists() {
        return Ok(Vec::new());
    }
    let mut stream = pi_register(places, name, cwd)?;
    let me = std::process::id() as u64;
    write_frame(&mut stream, &obj(vec![("type", text("list")), ("requestId", text("pest-list"))]))?;
    let frame = await_frame(&mut stream, &["sessions"])?;
    let mut peers = Vec::new();
    for session in frame.get("sessions").map(|s| s.list()).unwrap_or(&[]) {
        if session.number_at("pid") == Some(me) {
            continue;
        }
        let Some(id) = session.text_at("id") else { continue };
        peers.push(Peer {
            address: format!("pi:{id}"),
            name: session.text_at("name").unwrap_or("").to_string(),
            cwd: session.text_at("cwd").unwrap_or("").to_string(),
            status: session.text_at("status").unwrap_or("").to_string(),
        });
    }
    Ok(peers)
}

/// Sends a message to a pi session, by its id or name. `id` is the message's id: the same id again lets the
/// broker refuse a repeat.
pub fn pi_send(places: &Places, name: &str, cwd: &str, to: &str, id: &str, message: &str) -> io::Result<()> {
    let mut stream = pi_register(places, name, cwd)?;
    let message = obj(vec![("id", text(id)), ("timestamp", number(now_ms())), ("content", obj(vec![("text", text(message))]))]);
    write_frame(&mut stream, &obj(vec![("type", text("send")), ("to", text(to)), ("message", message)]))?;
    loop {
        let frame = await_frame(&mut stream, &["delivered", "delivery_failed"])?;
        if frame.text_at("messageId") != Some(id) {
            continue;
        }
        if frame.text_at("type") == Some("delivered") {
            return Ok(());
        }
        return Err(io::Error::other(format!("pi did not deliver it: {}", frame.text_at("reason").unwrap_or("no reason"))));
    }
}

// Claude Code: a registry file per process, and a socket that takes one JSON line per message.

fn alive(pid: u64) -> bool {
    unsafe extern "C" {
        fn kill(pid: i32, signal: i32) -> i32;
    }
    pid > 0 && pid < i32::MAX as u64 && unsafe { kill(pid as i32, 0) } == 0
}

struct ClaudeSession {
    session_id: String,
    name: String,
    cwd: String,
    status: String,
    socket: PathBuf,
}

fn claude_registry(places: &Places) -> Vec<ClaudeSession> {
    let mut found = Vec::new();
    let Ok(entries) = fs::read_dir(&places.claude_sessions) else { return found };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(bytes) = fs::read(&path) else { continue };
        let Ok(value) = json::parse(&bytes) else { continue };
        let (Some(pid), Some(session_id), Some(socket)) = (value.number_at("pid"), value.text_at("sessionId"), value.text_at("messagingSocketPath")) else { continue };
        // A file can outlive its process, and a socket path can outlive its listener.
        if !alive(pid) || !Path::new(socket).exists() {
            continue;
        }
        found.push(ClaudeSession {
            session_id: session_id.to_string(),
            name: value.text_at("name").unwrap_or("").to_string(),
            cwd: value.text_at("cwd").unwrap_or("").to_string(),
            status: value.text_at("status").unwrap_or("").to_string(),
            socket: PathBuf::from(socket),
        });
    }
    found.sort_by(|a, b| a.name.cmp(&b.name).then(a.session_id.cmp(&b.session_id)));
    found
}

pub fn claude_sessions(places: &Places) -> Vec<Peer> {
    claude_registry(places)
        .into_iter()
        .map(|s| Peer { address: format!("claude:{}", s.session_id), name: s.name, cwd: s.cwd, status: s.status })
        .collect()
}

/// Sends a message to a Claude Code session, by its session id or a name that only one live session has. It
/// arrives as a user message. `id` names the message, so that a receipt or a repeat can be told apart.
pub fn claude_send(places: &Places, to: &str, id: &str, message: &str) -> io::Result<()> {
    let sessions = claude_registry(places);
    let by_id: Vec<&ClaudeSession> = sessions.iter().filter(|s| s.session_id == to).collect();
    let matches = if by_id.is_empty() { sessions.iter().filter(|s| s.name == to).collect() } else { by_id };
    let session = match matches.as_slice() {
        [one] => *one,
        [] => return Err(io::Error::other(format!("no live Claude Code session has the id or name {to}"))),
        many => {
            let ids: Vec<&str> = many.iter().map(|s| s.session_id.as_str()).collect();
            return Err(io::Error::other(format!("{} Claude Code sessions are named {to}: claude:{}", many.len(), ids.join(", claude:"))));
        }
    };
    let frame = obj(vec![
        ("msgV", number(1)),
        ("msg_id", text(id)),
        ("type", text("user")),
        ("message", obj(vec![("role", text("user")), ("content", text(message))])),
        ("priority", text("next")),
        // The registry names the session that owns the socket now; a socket reused by a later session refuses it.
        ("session_id", text(&session.session_id)),
    ]);
    let mut line = json::write(&frame);
    if line.len() > MAX_FRAME {
        return Err(io::Error::other("the message is larger than a Claude Code session takes"));
    }
    line.push(b'\n');
    let mut stream = connect(&session.socket)?;
    stream.write_all(&line)?;
    stream.shutdown(std::net::Shutdown::Write)?;
    // A receipt line may follow. Its absence says nothing, so only an explicit refusal is an error.
    let mut reader = BufReader::new(stream);
    let mut reply = String::new();
    if reader.read_line(&mut reply).is_ok() && !reply.trim().is_empty() {
        if let Ok(value) = json::parse(reply.trim().as_bytes()) {
            let kind = value.text_at("type").unwrap_or("");
            if kind.contains("refus") || kind.contains("error") || kind.contains("reject") {
                return Err(io::Error::other(format!("the Claude Code session refused it: {}", reply.trim())));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;
    use std::thread;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("pest-peers-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn places(dir: &Path) -> Places {
        Places { pi_broker: dir.join("broker.sock"), claude_sessions: dir.join("sessions") }
    }

    #[test]
    fn addresses() {
        assert_eq!(target("pi:abc"), Target::Pi("abc"));
        assert_eq!(target("claude:x-y"), Target::Claude("x-y"));
        assert_eq!(target("worker"), Target::Pest("worker"));
    }

    /// A broker that registers, lists one other session, and delivers what it is sent.
    fn fake_broker(dir: &Path, connections: usize) -> thread::JoinHandle<Vec<Value>> {
        let listener = UnixListener::bind(dir.join("broker.sock")).unwrap();
        thread::spawn(move || {
            let mut seen = Vec::new();
            for _ in 0..connections {
                let (mut stream, _) = listener.accept().unwrap();
                loop {
                    let Ok(frame) = read_frame(&mut stream) else { break };
                    seen.push(frame.clone());
                    let reply = match frame.text_at("type").unwrap() {
                        "register" => obj(vec![("type", text("registered")), ("sessionId", text("s-pest"))]),
                        "list" => obj(vec![
                            ("type", text("sessions")),
                            ("requestId", text(frame.text_at("requestId").unwrap())),
                            (
                                "sessions",
                                Value::List(vec![
                                    obj(vec![("id", text("s-pest")), ("pid", number(std::process::id() as u64)), ("name", text("pest:me")), ("cwd", text("/"))]),
                                    obj(vec![("id", text("s-pi")), ("pid", number(1)), ("name", text("reviewer")), ("cwd", text("/src")), ("status", text("idle"))]),
                                ]),
                            ),
                        ]),
                        "send" => obj(vec![("type", text("delivered")), ("messageId", text(frame.get("message").unwrap().text_at("id").unwrap()))]),
                        other => panic!("unexpected frame {other}"),
                    };
                    write_frame(&mut stream, &reply).unwrap();
                }
            }
            seen
        })
    }

    #[test]
    fn pi_lists_others_and_sends() {
        let dir = scratch("pi");
        let broker = fake_broker(&dir, 2);
        let p = places(&dir);
        let peers = pi_sessions(&p, "pest:me", "/").unwrap();
        assert_eq!(peers, vec![Peer { address: "pi:s-pi".into(), name: "reviewer".into(), cwd: "/src".into(), status: "idle".into() }]);
        pi_send(&p, "pest:me", "/", "reviewer", "pest-1-2-0", "hello").unwrap();
        drop(p);
        let seen = broker.join().unwrap();
        let send = seen.iter().find(|f| f.text_at("type") == Some("send")).unwrap();
        assert_eq!(send.text_at("to"), Some("reviewer"));
        assert_eq!(send.get("message").unwrap().get("content").unwrap().text_at("text"), Some("hello"));
        let register = &seen[0];
        assert_eq!(register.get("session").unwrap().text_at("name"), Some("pest:me"));
        assert!(register.get("session").unwrap().number_at("startedAt").is_some());
    }

    #[test]
    fn no_broker_means_no_pi_peers() {
        let dir = scratch("nobroker");
        assert_eq!(pi_sessions(&places(&dir), "pest:me", "/").unwrap(), Vec::new());
    }

    #[test]
    fn claude_lists_live_sessions_and_sends_a_line() {
        let dir = scratch("claude");
        let sessions = dir.join("sessions");
        fs::create_dir_all(&sessions).unwrap();
        let socket = dir.join("cc.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let me = std::process::id();
        let live = format!(r#"{{"pid":{me},"sessionId":"abc-123","name":"builder","cwd":"/w","status":"idle","messagingSocketPath":"{}"}}"#, socket.display());
        fs::write(sessions.join(format!("{me}.json")), live).unwrap();
        // A file whose process is gone, and one with no socket, are not peers.
        fs::write(sessions.join("999999999.json"), r#"{"pid":999999999,"sessionId":"gone","name":"old","messagingSocketPath":"/nowhere"}"#).unwrap();
        fs::write(sessions.join("1.json"), format!(r#"{{"pid":{me},"sessionId":"nosock","name":"x","messagingSocketPath":"{}"}}"#, dir.join("missing.sock").display())).unwrap();
        let p = places(&dir);
        let peers = claude_sessions(&p);
        assert_eq!(peers, vec![Peer { address: "claude:abc-123".into(), name: "builder".into(), cwd: "/w".into(), status: "idle".into() }]);
        let reader = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut line = String::new();
            BufReader::new(stream).read_line(&mut line).unwrap();
            line
        });
        claude_send(&p, "builder", "pest-7-1-0", "hi there").unwrap();
        let line = reader.join().unwrap();
        assert!(line.ends_with('\n'));
        let frame = json::parse(line.trim().as_bytes()).unwrap();
        assert_eq!(frame.text_at("type"), Some("user"));
        assert_eq!(frame.text_at("session_id"), Some("abc-123"));
        assert_eq!(frame.text_at("msg_id"), Some("pest-7-1-0"));
        assert_eq!(frame.get("message").unwrap().text_at("content"), Some("hi there"));
        assert!(claude_send(&p, "nobody", "m", "x").is_err());
    }
}
