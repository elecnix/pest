//! The client side of the Model Context Protocol, over a server's standard input and output.
//!
//! A session names its servers in `mcp.json`, in the `mcpServers` form that Claude Code's `--mcp-config` takes.
//! The agent lists their tools once, when it creates the session, and puts them in the request's prefix as
//! `mcp__SERVER__TOOL`. A call starts the server on a worker thread if it isn't running, and the pool stops a
//! server that has had no call for a minute, so an idle session keeps no process.

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::json::{self, obj, text, Value};

/// The newest protocol version that this client speaks.
const VERSION: &str = "2025-06-18";
/// How long a server may take to start and list its tools.
const START: Duration = Duration::from_secs(30);
/// How long one tool call may take.
const CALL: Duration = Duration::from_secs(600);
/// How long a server may stay without a call before the pool stops it.
const IDLE: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq)]
pub struct Server {
    pub name: String,
    pub command: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
}

/// A tool as the model sees it, and where it lives.
#[derive(Clone, Debug, PartialEq)]
pub struct Tool {
    pub server: String,
    pub name: String,
    pub description: String,
    pub schema: Value,
}

impl Tool {
    /// The name the model calls the tool by. A provider takes only letters, digits, `_` and `-`, at most 64.
    pub fn exposed(&self) -> String {
        let clean = |s: &str| s.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }).collect::<String>();
        let mut name = format!("mcp__{}__{}", clean(&self.server), clean(&self.name));
        name.truncate(64);
        name
    }
}

/// The tool's definition in a request of `api`.
pub fn definition(tool: &Tool, api: crate::provider::Api) -> Value {
    let schema = match &tool.schema {
        Value::Object(_) => tool.schema.clone(),
        _ => obj(vec![("type", text("object"))]),
    };
    match api {
        crate::provider::Api::Responses => obj(vec![("type", text("function")), ("name", text(&tool.exposed())), ("description", text(&tool.description)), ("parameters", schema)]),
        crate::provider::Api::Messages => obj(vec![("name", text(&tool.exposed())), ("description", text(&tool.description)), ("input_schema", schema)]),
    }
}

/// The servers of a configuration in the `{"mcpServers": {NAME: {command, args, env}}}` form.
pub fn servers(config: &Value) -> Result<Vec<Server>, String> {
    let Some(Value::Object(entries)) = config.get("mcpServers") else { return Err("the configuration has no mcpServers object".into()) };
    let mut out = Vec::new();
    for (name, entry) in entries {
        let command = entry.text_at("command").ok_or_else(|| format!("server {name} has no command"))?.to_string();
        let args = match entry.get("args") {
            Some(Value::List(items)) => items.iter().map(|a| a.text().map(str::to_string).ok_or_else(|| format!("server {name}: args must be strings"))).collect::<Result<_, _>>()?,
            None => Vec::new(),
            Some(_) => return Err(format!("server {name}: args must be a list")),
        };
        let env = match entry.get("env") {
            Some(Value::Object(pairs)) => pairs.iter().map(|(k, v)| v.text().map(|v| (k.clone(), v.to_string())).ok_or_else(|| format!("server {name}: env values must be strings"))).collect::<Result<_, _>>()?,
            None => Vec::new(),
            Some(_) => return Err(format!("server {name}: env must be an object")),
        };
        if entry.get("type").and_then(Value::text).is_some_and(|t| t != "stdio") {
            return Err(format!("server {name}: only stdio servers are supported"));
        }
        out.push(Server { name: name.clone(), command, args, env });
    }
    Ok(out)
}

/// One running server.
struct Connection {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<io::Result<Vec<u8>>>,
    next: u64,
}

impl Connection {
    fn start(server: &Server, cwd: &Path, log: &Path) -> Result<Connection, String> {
        let log = OpenOptions::new().create(true).append(true).open(log).map_err(|e| format!("{}: {e}", log.display()))?;
        let mut child = Command::new(&server.command)
            .args(&server.args)
            .envs(server.env.iter().map(|(k, v)| (k, v)))
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(log))
            .spawn()
            .map_err(|e| format!("server {} did not start: {e}", server.name))?;
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (send, lines) = mpsc::channel();
        std::thread::Builder::new()
            .name(format!("mcp-{}", server.name))
            .spawn(move || {
                let mut reader = BufReader::new(stdout);
                loop {
                    let mut line = Vec::new();
                    match reader.read_until(b'\n', &mut line) {
                        Ok(0) => return,
                        Ok(_) => {
                            if send.send(Ok(line)).is_err() {
                                return;
                            }
                        }
                        Err(e) => {
                            let _ = send.send(Err(e));
                            return;
                        }
                    }
                }
            })
            .map_err(|e| e.to_string())?;
        let mut connection = Connection { child, stdin, lines, next: 1 };
        let deadline = Instant::now() + START;
        let info = obj(vec![("name", text("pest")), ("version", text(env!("CARGO_PKG_VERSION")))]);
        let params = obj(vec![("protocolVersion", text(VERSION)), ("capabilities", obj(vec![])), ("clientInfo", info)]);
        connection.request("initialize", params, deadline)?;
        connection.send(&obj(vec![("jsonrpc", text("2.0")), ("method", text("notifications/initialized"))]))?;
        Ok(connection)
    }

    fn send(&mut self, message: &Value) -> Result<(), String> {
        let mut line = json::write(message);
        line.push(b'\n');
        self.stdin.write_all(&line).and_then(|_| self.stdin.flush()).map_err(|e| format!("the server stopped reading: {e}"))
    }

    /// Sends a request and waits for its response, answering the server's own requests meanwhile.
    fn request(&mut self, method: &str, params: Value, deadline: Instant) -> Result<Value, String> {
        let id = self.next;
        self.next += 1;
        self.send(&obj(vec![("jsonrpc", text("2.0")), ("id", Value::Number(id.to_string())), ("method", text(method)), ("params", params)]))?;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = match self.lines.recv_timeout(left) {
                Ok(Ok(line)) => line,
                Ok(Err(e)) => return Err(format!("reading the server: {e}")),
                Err(RecvTimeoutError::Timeout) => return Err(format!("the server did not answer {method} in time")),
                Err(RecvTimeoutError::Disconnected) => return Err(format!("the server exited during {method}")),
            };
            let trimmed = line.trim_ascii();
            if trimmed.is_empty() {
                continue;
            }
            let Ok(message) = json::parse(trimmed) else { continue };
            let has_method = message.get("method").is_some();
            match (message.get("id"), has_method) {
                // A request from the server: this client offers no capability, apart from answering a ping.
                (Some(their), true) => {
                    let reply = if message.text_at("method") == Some("ping") {
                        obj(vec![("jsonrpc", text("2.0")), ("id", their.clone()), ("result", obj(vec![]))])
                    } else {
                        let error = obj(vec![("code", Value::Number("-32601".into())), ("message", text("pest offers no such method"))]);
                        obj(vec![("jsonrpc", text("2.0")), ("id", their.clone()), ("error", error)])
                    };
                    self.send(&reply)?;
                }
                (Some(Value::Number(n)), false) if n.parse() == Ok(id) => {
                    if let Some(error) = message.get("error") {
                        return Err(error.text_at("message").unwrap_or("the server answered with an error").to_string());
                    }
                    return Ok(message.get("result").cloned().unwrap_or(Value::Null));
                }
                // A notification, or the answer to an earlier request that timed out.
                _ => {}
            }
        }
    }

    fn tools(&mut self, server: &str) -> Result<Vec<Tool>, String> {
        let deadline = Instant::now() + START;
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let params = match &cursor {
                Some(c) => obj(vec![("cursor", text(c))]),
                None => obj(vec![]),
            };
            let result = self.request("tools/list", params, deadline)?;
            if let Some(Value::List(tools)) = result.get("tools") {
                for tool in tools {
                    let Some(name) = tool.text_at("name") else { continue };
                    out.push(Tool {
                        server: server.to_string(),
                        name: name.to_string(),
                        description: tool.text_at("description").unwrap_or("").to_string(),
                        schema: tool.get("inputSchema").cloned().unwrap_or_else(|| obj(vec![("type", text("object"))])),
                    });
                }
            }
            match result.text_at("nextCursor") {
                Some(next) if !next.is_empty() => cursor = Some(next.to_string()),
                _ => return Ok(out),
            }
        }
    }

    fn call(&mut self, tool: &str, arguments: Value) -> Result<String, String> {
        let result = self.request("tools/call", obj(vec![("name", text(tool)), ("arguments", arguments)]), Instant::now() + CALL)?;
        let mut out = String::new();
        if let Some(Value::List(items)) = result.get("content") {
            for item in items {
                if !out.is_empty() {
                    out.push('\n');
                }
                match item.text_at("type") {
                    Some("text") => out.push_str(item.text_at("text").unwrap_or("")),
                    Some(other) => out.push_str(&format!("[{other} content]")),
                    None => {}
                }
            }
        }
        if result.get("isError") == Some(&Value::Bool(true)) {
            return Err(if out.is_empty() { "the tool failed".to_string() } else { out });
        }
        Ok(out)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Starts each server, lists its tools and stops it again.
pub fn list_tools(servers: &[Server], cwd: &Path, log: &Path) -> Result<Vec<Tool>, String> {
    let mut out = Vec::new();
    for server in servers {
        let mut connection = Connection::start(server, cwd, log)?;
        out.extend(connection.tools(&server.name)?);
    }
    Ok(out)
}

struct Pooled {
    connection: Arc<Mutex<Option<Connection>>>,
    used: Instant,
}

fn pool() -> &'static Mutex<HashMap<(PathBuf, String), Pooled>> {
    static POOL: OnceLock<Mutex<HashMap<(PathBuf, String), Pooled>>> = OnceLock::new();
    POOL.get_or_init(|| {
        std::thread::Builder::new()
            .name("mcp-reaper".into())
            .spawn(|| loop {
                std::thread::sleep(IDLE / 4);
                reap(IDLE);
            })
            .expect("mcp reaper");
        Mutex::new(HashMap::new())
    })
}

/// Stops the servers that have had no call for `idle`. A server in a call is in use, so it stays.
fn reap(idle: Duration) {
    let mut pool = pool().lock().unwrap();
    pool.retain(|_, p| p.used.elapsed() < idle || Arc::strong_count(&p.connection) > 1);
}

/// How many servers run now.
pub fn running() -> usize {
    pool().lock().unwrap().len()
}

/// Calls a tool of a session's server, starting the server if it isn't running. A server that stopped is
/// started again once.
pub fn call(session: &Path, server: &Server, cwd: &Path, tool: &str, arguments: Value) -> Result<String, String> {
    let key = (session.to_path_buf(), server.name.clone());
    for attempt in 0..2 {
        let slot = {
            let mut pool = pool().lock().unwrap();
            let entry = pool.entry(key.clone()).or_insert_with(|| Pooled { connection: Arc::new(Mutex::new(None)), used: Instant::now() });
            entry.used = Instant::now();
            entry.connection.clone()
        };
        let mut guard = slot.lock().unwrap();
        if guard.is_none() {
            *guard = Some(Connection::start(server, cwd, &session.join(format!("mcp-{}.log", server.name)))?);
        }
        let connection = guard.as_mut().unwrap();
        let alive = connection.child.try_wait().map(|s| s.is_none()).unwrap_or(false);
        let outcome = if alive { connection.call(tool, arguments.clone()) } else { Err("the server exited".to_string()) };
        let lost = matches!(&outcome, Err(e) if e.contains("the server exited") || e.contains("stopped reading"));
        if lost && attempt == 0 {
            *guard = None;
            continue;
        }
        drop(guard);
        if let Some(p) = pool().lock().unwrap().get_mut(&key) {
            p.used = Instant::now();
        }
        return outcome;
    }
    unreachable!()
}

/// What a session keeps about its servers: the configuration and the tools listed when it was created.
pub fn setup_json(config: &Value, tools: &[Tool]) -> Vec<u8> {
    let tools = tools
        .iter()
        .map(|t| obj(vec![("server", text(&t.server)), ("name", text(&t.name)), ("description", text(&t.description)), ("inputSchema", t.schema.clone())]))
        .collect();
    json::write(&obj(vec![("mcpServers", config.get("mcpServers").cloned().unwrap_or(obj(vec![]))), ("tools", Value::List(tools))]))
}

/// Reads a session's `mcp.json`, if it has one.
pub fn read_setup(session: &Path) -> Result<Option<(Vec<Server>, Vec<Tool>)>, String> {
    let bytes = match std::fs::read(session.join("mcp.json")) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    let value = json::parse(&bytes)?;
    let list = servers(&value)?;
    let mut tools = Vec::new();
    if let Some(Value::List(items)) = value.get("tools") {
        for item in items {
            tools.push(Tool {
                server: item.text_at("server").unwrap_or("").to_string(),
                name: item.text_at("name").unwrap_or("").to_string(),
                description: item.text_at("description").unwrap_or("").to_string(),
                schema: item.get("inputSchema").cloned().unwrap_or(Value::Null),
            });
        }
    }
    Ok(Some((list, tools)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A server that pages its tool list, asks the client a question in the middle of a call, and fails on
    /// request.
    const FAKE: &str = r#"
import json, sys
def out(v): sys.stdout.write(json.dumps(v) + "\n"); sys.stdout.flush()
for line in sys.stdin:
    m = json.loads(line)
    method, i = m.get("method"), m.get("id")
    if method == "initialize":
        assert m["params"]["protocolVersion"]
        out({"jsonrpc": "2.0", "id": i, "result": {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "fake"}}})
    elif method == "notifications/initialized":
        sys.stderr.write("initialized\n")
    elif method == "tools/list":
        if m["params"].get("cursor") != "2":
            out({"jsonrpc": "2.0", "id": i, "result": {"tools": [{"name": "echo", "description": "Echo", "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}}}], "nextCursor": "2"}})
        else:
            out({"jsonrpc": "2.0", "id": i, "result": {"tools": [{"name": "report.done", "description": "Report"}]}})
    elif method == "tools/call":
        out({"jsonrpc": "2.0", "method": "notifications/message", "params": {"level": "info", "data": "x"}})
        out({"jsonrpc": "2.0", "id": "s1", "method": "roots/list"})
        reply = json.loads(sys.stdin.readline())
        assert reply["id"] == "s1" and reply["error"]["code"] == -32601
        args = m["params"]["arguments"]
        if args.get("fail"):
            out({"jsonrpc": "2.0", "id": i, "result": {"content": [{"type": "text", "text": "it broke"}], "isError": True}})
        elif args.get("exit"):
            sys.exit(0)
        else:
            out({"jsonrpc": "2.0", "id": i, "result": {"content": [{"type": "text", "text": "echo " + args["text"] + " " + __import__("os").environ.get("FAKE_ENV", "")}]}})
"#;

    fn fixture() -> (PathBuf, Value) {
        let dir = std::env::temp_dir().join(format!("mcp-test-{}", crate::session::new_id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("fake.py"), FAKE).unwrap();
        let config = json::parse(
            format!(r#"{{"mcpServers": {{"fake": {{"command": "python3", "args": ["{}"], "env": {{"FAKE_ENV": "set"}}}}}}}}"#, dir.join("fake.py").display()).as_bytes(),
        )
        .unwrap();
        (dir, config)
    }

    #[test]
    fn lists_and_calls() {
        let (dir, config) = fixture();
        let list = servers(&config).unwrap();
        assert_eq!(list[0].env, vec![("FAKE_ENV".to_string(), "set".to_string())]);
        let tools = list_tools(&list, &dir, &dir.join("log")).unwrap();
        assert_eq!(tools.iter().map(Tool::exposed).collect::<Vec<_>>(), vec!["mcp__fake__echo", "mcp__fake__report_done"]);
        assert!(std::fs::read_to_string(dir.join("log")).unwrap().contains("initialized"));

        // What the session keeps reads back.
        std::fs::write(dir.join("mcp.json"), setup_json(&config, &tools)).unwrap();
        let (again, kept) = read_setup(&dir).unwrap().unwrap();
        assert_eq!((again, kept), (list.clone(), tools));

        let args = |s: &str| json::parse(s.as_bytes()).unwrap();
        assert_eq!(call(&dir, &list[0], &dir, "echo", args(r#"{"text": "hi"}"#)), Ok("echo hi set".to_string()));
        assert_eq!(call(&dir, &list[0], &dir, "echo", args(r#"{"fail": true}"#)), Err("it broke".to_string()));
        // A server that exits in a call is started again once, and the second one exits too.
        assert!(call(&dir, &list[0], &dir, "echo", args(r#"{"exit": true}"#)).unwrap_err().contains("exited"));
        assert_eq!(call(&dir, &list[0], &dir, "echo", args(r#"{"text": "back"}"#)), Ok("echo back set".to_string()));

        // An idle server stops.
        let before = running();
        assert!(before >= 1);
        reap(Duration::ZERO);
        assert!(running() < before);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn refuses_bad_configurations() {
        assert!(servers(&json::parse(br#"{}"#).unwrap()).is_err());
        assert!(servers(&json::parse(br#"{"mcpServers": {"a": {}}}"#).unwrap()).is_err());
        assert!(servers(&json::parse(br#"{"mcpServers": {"a": {"type": "http", "command": "x"}}}"#).unwrap()).is_err());
    }
}
