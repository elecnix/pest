//! The two dialects: how a request starts and ends, how each item is written, and how an answer is read.

use crate::json::{self, obj, text, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Api {
    /// The OpenAI Responses API.
    Responses,
    /// The Anthropic Messages API.
    Messages,
}

impl Api {
    pub fn parse(name: &str) -> Option<Api> {
        match name {
            "responses" => Some(Api::Responses),
            "messages" => Some(Api::Messages),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Api::Responses => "responses",
            Api::Messages => "messages",
        }
    }

    pub fn path(self) -> &'static str {
        match self {
            Api::Responses => "/responses",
            Api::Messages => "/messages",
        }
    }
}

pub const SYSTEM: &str = "You are a coding agent that runs without a person watching. Use the tools to read and change files and to run commands. Use peer_search to find other agents and send to message them. Use spawn to start a new agent for a part of the task: you are its user, it reads your messages to it as your requests, and its answers come back to you as messages. Answer with a short summary when the task is done.";

struct Tool {
    name: &'static str,
    description: &'static str,
    /// Each property: name, JSON type, description, required.
    properties: &'static [(&'static str, &'static str, &'static str, bool)],
}

const TOOLS: &[Tool] = &[
    Tool {
        name: "read",
        description: "Read a text file. Gives at most 2000 lines or 50 KB. Use offset and limit for a long file.",
        properties: &[
            ("path", "string", "The file, absolute or relative to the working directory.", true),
            ("offset", "integer", "The first line to read, counted from 1.", false),
            ("limit", "integer", "The most lines to read.", false),
        ],
    },
    Tool {
        name: "write",
        description: "Write a file, replacing it if it exists, and create its folders.",
        properties: &[
            ("path", "string", "The file, absolute or relative to the working directory.", true),
            ("content", "string", "The whole new content.", true),
        ],
    },
    Tool {
        name: "bash",
        description: "Run a command with bash -c in the working directory. Gives its output, at most the last 50 KB, and its exit code.",
        properties: &[
            ("command", "string", "The command.", true),
            ("timeout", "integer", "Seconds before the command is stopped. The default is 600.", false),
        ],
    },
    Tool {
        name: "send",
        description: "Send a message to another agent: a pest session by its id or name, a pi session as pi:ID or pi:NAME, or a Claude Code session as claude:ID or claude:NAME. It reads it on its next turn.",
        properties: &[
            ("to", "string", "The other agent, as peer_search lists it.", true),
            ("text", "string", "The message.", true),
        ],
    },
    Tool {
        name: "peer_search",
        description: "Find other agents on this machine: pest sessions, pi sessions and Claude Code sessions, whose name, description or folder contains the query. An empty query lists them all.",
        properties: &[("query", "string", "The text to look for.", true)],
    },
    Tool {
        name: "spawn",
        description: "Start a new agent with a task. You are its user: send to it to add requests, and each of its answers comes back to you as a message.",
        properties: &[
            ("name", "string", "A short name for the new agent.", true),
            ("prompt", "string", "Its task.", true),
            ("description", "string", "What it does, for peer_search.", false),
        ],
    },
];

fn schema(tool: &Tool) -> Value {
    let mut properties = Vec::new();
    let mut required = Vec::new();
    for (name, kind, description, needed) in tool.properties {
        properties.push((name.to_string(), obj(vec![("type", text(kind)), ("description", text(description))])));
        if *needed {
            required.push(text(name));
        }
    }
    obj(vec![("type", text("object")), ("properties", Value::Object(properties)), ("required", Value::List(required))])
}

fn tools(api: Api, extra: &[crate::mcp::Tool]) -> Value {
    let mut list: Vec<Value> = TOOLS
            .iter()
            .map(|tool| match api {
                Api::Responses => obj(vec![
                    ("type", text("function")),
                    ("name", text(tool.name)),
                    ("description", text(tool.description)),
                    ("parameters", schema(tool)),
                ]),
                Api::Messages => obj(vec![
                    ("name", text(tool.name)),
                    ("description", text(tool.description)),
                    ("input_schema", schema(tool)),
                ]),
            })
            .collect();
    list.extend(extra.iter().map(|tool| crate::mcp::definition(tool, api)));
    Value::List(list)
}

/// The request's bytes before the first item. They end in the `[` of the item list.
/// `extra` are the tools of the session's MCP servers.
pub fn prefix(api: Api, model: &str, stream: bool, extra: &[crate::mcp::Tool]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"{\"model\":");
    json::escape_into(&mut out, model);
    out.extend_from_slice(if stream { b",\"stream\":true" } else { b",\"stream\":false" });
    out.extend_from_slice(b",\"tools\":");
    json::write_into(&mut out, &tools(api, extra));
    match api {
        Api::Responses => {
            out.extend_from_slice(b",\"instructions\":");
            json::escape_into(&mut out, SYSTEM);
            out.extend_from_slice(b",\"input\":[");
        }
        Api::Messages => {
            out.extend_from_slice(b",\"max_tokens\":16384,\"system\":");
            json::escape_into(&mut out, SYSTEM);
            out.extend_from_slice(b",\"messages\":[");
        }
    }
    out
}

pub const SUFFIX: &[u8] = b"]}";

/// The bytes of a message's item before its text, which is escaped, and after it.
pub const INPUT_START: &[u8] = b"{\"role\":\"user\",\"content\":\"";
pub const INPUT_END: &[u8] = b"\"}";

/// The bytes of a tool result's item before its text. For Messages it is a content block, which the request
/// groups into one user message.
pub fn result_start(api: Api, call_id: &str) -> Vec<u8> {
    let mut out = Vec::new();
    match api {
        Api::Responses => out.extend_from_slice(b"{\"type\":\"function_call_output\",\"call_id\":"),
        Api::Messages => out.extend_from_slice(b"{\"type\":\"tool_result\",\"tool_use_id\":"),
    }
    json::escape_into(&mut out, call_id);
    match api {
        Api::Responses => out.extend_from_slice(b",\"output\":\""),
        Api::Messages => out.extend_from_slice(b",\"content\":\""),
    }
    out
}

pub const RESULT_END: &[u8] = b"\"}";

pub const GROUP_START: &[u8] = b"{\"role\":\"user\",\"content\":[";
pub const GROUP_END: &[u8] = b"]}";

