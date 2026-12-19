# Design of pest

pest is a headless coding agent: one program, `rattle-agent`, that serves many sessions from one process. Each session keeps its state on disk. The process keeps a few file descriptors and offsets for each session it is working on, and that is all it keeps. Killing the process at any instruction leaves every session in a state that the next start resumes from.

## Memory

The target is tens of thousands of sessions that may all be active at once, in less than 2 GB.

- **Shards, not threads per session.** The process runs one shard thread for each core. Each shard runs an `epoll` loop over the sockets of its own sessions. A session belongs to one shard, chosen by its id, so the shard doesn't need a lock for its state.
- **While it waits, a session costs about 1 KB.** A session waiting for the model keeps its socket, its spool's descriptor and the decoder's counters; a session waiting for its inbox exists only on disk, with no copy in the process.
- **Buffers belong to shards.** Each shard has one read buffer of 64 KiB and one scan buffer. It lends them to each session it serves, one after another.
- **Decoders do not keep text.** The HTTP decoder reads the status, `Content-Length` and `Transfer-Encoding` byte by byte, with a few counters and no line buffer, and writes the body to the spool. The event decoder only marks where each event starts and ends in the spool.
- **The program reads JSON back from the page cache.** When an event ends, a JSON scanner reads it from the spool, once to learn its type and short fields, and once more to stream long strings, such as a text delta or a tool's arguments, into the journal. The scanner keeps a stack of at most 32 levels and keys of at most 64 bytes, so the order of keys doesn't matter and the scanner never reads a whole value into memory.
- **One watch for every inbox.** A writer to `sessions/ID/inbox/` also creates `ring/ID`, and the process watches `ring/` with one `inotify` watch. One D-Bus connection follows every Bash unit.

## The state directory

```
STATE/
  sessions/ID/
    meta          name, provider, model, description: written once, then renamed into place
    journal       the session's records, appended by this session's thread alone
    inbox/        one file per message waiting to be read: prompts from the CLI, and peer messages
    spool/TURN    the raw bytes of model response TURN, as they arrived
    out/CALL      the output of Bash call CALL
```

## The journal

The journal is a sequence of records. Each record is a header of 12 bytes, then its payload:

| Field | Size | Meaning |
|---|---|---|
| length | 4 | payload bytes |
| kind | 4 | the kind of record, below |
| check | 4 | CRC-32C of kind and payload |

A record counts only when its whole length is on disk and its check matches. Recovery reads records from the start and stops at the first one that does not count. It then truncates the file there, so a torn write at the end disappears.

| Kind | Payload | Written when |
|---|---|---|
| `Input` | an inbox file's name, then the message as a provider-format JSON item | the agent takes a prompt or peer message from the inbox |
| `Asked` | the turn number | before the agent sends the request for that turn |
| `Answer` | the turn number, the number of tool calls, then the assistant's items as provider-format JSON | after the whole response arrived |
| `Started` | the call's place in its answer, and its id | before a tool call starts |
| `Result` | the call's place and id, then the tool result as a provider-format JSON item | after the tool call ended |
| `Failed` | the turn number, then the error | when a request fails in a way that a retry does not fix |
| `Reported` | the turn number | after a child session has told its parent how that turn ended |

The agent calls `fdatasync` on the journal after each record and before it acts on the record. Each payload that holds JSON is a complete item of the provider's input list, already escaped, so a request never has to parse or rebuild it.

## Requests come from disk

A request body is the provider's fixed prefix, the JSON items of the journal joined by commas, and a fixed suffix. For the Messages API, consecutive tool results also go inside one user message.

First, the shard walks the journal's headers to add up `Content-Length`. Then it writes the HTTP head. It walks the headers again with a cursor, which calls `sendfile` for each item, from the journal to the socket.

Because the cursor is two numbers, a request in flight costs no memory for its parts. The bytes move from the page cache to the socket and never pass through the program's memory. The prefix specifies the model, the tools, and `"stream": true` or `false`.

## TLS through the kernel

An `https://` base URL adds a TLS handshake after the connection opens. rustls makes it on the non-blocking socket, then hands the session's keys to the kernel (kTLS). From then on, the kernel encrypts what `write` and `sendfile` give the socket, so the body still goes from the page cache to the network.

Reads use `recvmsg`, which tells a session ticket or an alert apart from data. The shard drops rustls's buffers after the handshake, so a request in flight doesn't keep any TLS state in the program's memory. The kernel takes AES-GCM and ChaCha20-Poly1305, over TLS 1.2 and 1.3.

## Responses go to disk

Each response body goes to `spool/TURN` as it arrives, after the shard removes the chunked framing. A streaming answer makes each event a range of the spool, and a whole answer makes the body one range.

Each answer becomes one `Answer` record. The shard reserves its header at the end of the journal, then writes the payload behind it as the events arrive. That payload contains the assistant's items in the provider's format, already escaped. A later request copies them as they are. Once the events end, it writes the number of tool calls and the header with `pwrite`, and syncs. If the agent crashes before that sync, the record does not count.

Tool calls stay inside those items. To run one, the shard scans the record's items for the call's id, name and arguments, from the page cache. Large writes never sit in memory either, because the `write` tool streams their content from the journal into the new file.

Both the OpenAI Responses API and the Anthropic Messages API work, each streaming or not, for four protocols in all.

## Recovery

At start, the agent reads each session's journal to its last record that counts, and does what that record calls for.

| Last record | Next step |
|---|---|
| `Input` or `Result` | Write `Asked` for the next turn and send the request. |
| `Asked` with no `Answer` | Delete the turn's spool and send the same request again. The agent rebuilds the request from the same records, so its bytes are the same. |
| `Answer` with tool calls | Run each call that has no `Result`. |
| `Started` with no `Result` | Finish the call, by the rule of its tool below. |
| `Answer` with no tool calls | The session waits for its inbox. |

## Tools

| Tool | What it does | After a crash during the call |
|---|---|---|
| `read` | Reads a file, with an optional offset and limit, and gives at most 50 KiB. | Reading has no effect, so the agent runs it again. |
| `write` | Writes the content to a temporary file and syncs it. It then renames the file over the path and syncs the directory. | Running it again leaves the same file. |
| `bash` | Starts `bash -c COMMAND` as a transient systemd user unit named `rattle-agent-ID-CALL.service`, with its output in `out/CALL`. | Looks the unit up by name, then waits for it when it exists. A missing unit means it never started, so the agent starts it. |
| `send` | To a pest session, writes the message to `PEER/inbox/FROM-CALL` through a temporary file and a rename. To `pi:NAME`, hands it to the pi-intercom broker. To `claude:NAME`, writes it as one JSON line to that Claude Code session's messaging socket. The message tells the other agent how to answer with `rattle-agent deliver`. | A pest session gets the message again under the same name, which replaces it. A pi or Claude Code session gets it again with the same message id, so it can tell the copy apart, though it may still show both. |
| `peer_search` | Lists the pest sessions, the pi sessions that the pi-intercom broker knows and the live Claude Code sessions in their registry, whose name, description or folder contains the query. | Searching has no effect, so the agent repeats it. |
| `spawn` | Creates a child session with a name and a first prompt. The parent then speaks to the child as its user: what the parent sends arrives as a prompt, and the child's answers and failures come back to the parent's inbox. | The child's id comes from the parent's id, the turn and the call, and the agent renames the child's folder into place, so a second try finds the same child. |
| `mcp__SERVER__TOOL` | Calls a tool of one of the session's MCP servers, named at creation with `--mcp-config`. A worker starts the server if it isn't running, and the pool stops one that has had no call for a minute. | Calls it again, so a tool with an effect may run twice, as with `send` to another harness. |

Calls to another harness or to an MCP server go to a worker thread, since each one waits on another process. Once the worker posts the result back, the shard writes it. Such calls have a deadline of a few seconds.

Each unit stays after its command ends. That lets the agent read its exit status. Only after the `Result` record is on disk does the agent stop and remove the unit, and systemd refuses a second unit of the same name, so no Bash call runs twice.

The agent reads each message in an inbox once. It writes its `Input` record, which records the file's name, then deletes the file. If the agent stops between the two, recovery finds the name in the journal and deletes the file without reading it again.

## Claims the proofs make

The proofs are in `rattle/`, as two Rattle crates. `bazel build //recovery:recovery //framing:framing` checks every proof, and exits with 0 only if none is missing. They do not use any axiom, and the build does not skip any proof.

**Recovery** (`rattle/recovery`). The fold that recovery runs over a journal's records is Rattle code. Its contracts say that it computes the model's state and step, and the build proves that it does without overflow or panic. About that model, the crate proves:

- No two `Asked` records share a turn, so the journal starts each turn once. Recovery may still send a turn's request again, when the turn has no answer yet.
- Each turn has at most one outcome, an answer or a failure.
- Within an answer, the calls run in order. Each call starts at most once. It finishes at most once, and only after it starts.
- A call that runs is one of the calls that the answer names.

These hold for every journal that the agent can write, one record at a time, by the rules of what it may append after each step.

A crash leaves a prefix of such a journal, which is itself one of them.

**Framing** (`rattle/framing`). CRC-32C, the header's words and the check of the record at the front of a buffer are Rattle code, which the proofs show computes the framing model's reader. The proofs also show that the CRC's specification gives the standard check value of CRC-32C. About the model, with any checksum function, the crate proves:

- A whole record reads back as itself, and leaves what follows it.
- A journal cut at any byte reads back as the first records written, even after the agent stopped while writing a record.

## Parts not yet proved

The rest of the program is the Rust prototype in `proto/`, which the tests below run. The goals for its port to Rattle are:

1. **No undefined behavior and no panic** in the whole program. Running out of memory or stack remains possible, since Rattle does not rule it out.

2. **Decoders.** The HTTP, chunked, server-sent event and JSON decoders give the same result as a specification function over the whole input, whatever the size and boundaries of the buffers that the bytes arrive in.

3. **Escaping.** Decoding what the JSON escaper writes gives back the original text.

4. **The journal's file.** The loop that reads records from the file calls the proved check in order, so it reads what the framing model reads.

5. **Durability order.** In the program's log of system calls, each request for turn N comes after a successful `fdatasync` of the `Asked` record for turn N. Each tool's effect comes after the `fdatasync` of its `Started` record. Deleting an inbox file waits for the `fdatasync` of the `Input` record that names it.

The CRC alone catches a torn write, where the disk keeps only part of a record. That is a matter of chance, not of proof.

## Assumptions behind the proofs

- Linux and the processor behave as Rattle's model of them says.
- The file system keeps what `fdatasync` and a directory sync made durable, and a rename is atomic.
- systemd starts a unit at most once for each name, and keeps it until the agent removes it.
- rustls and the kernel's TLS code encrypt and check records correctly.
- The model server's answers are what they are. The proofs say nothing about their content, and they do not claim that a session ever finishes.
