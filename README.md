# Pest

pest is a headless coding agent. One process serves tens of thousands of sessions, and it stores each session on disk rather than in memory. A kill at any moment, even while a model request is in flight, does not stop pest from recovering. Its tools are `read`, `write`, `bash`, `send`, `peer_search` and `spawn`. It speaks the OpenAI Responses API and the Anthropic Messages API, each streaming or not.

Recovery depends on a core written in [Rattle](https://github.com/anthropics/rattle), and the proofs cover that core. [DESIGN.md](DESIGN.md) explains how the agent works, what the proofs claim, and which claims remain unproved.

## Layout

| Folder | What it holds |
|---|---|
| `proto/` | The agent in Rust: the reference that the Rattle port follows, and what the tests run today |
| `rattle/recovery/` | The recovery fold in Rattle, and the proofs of the protocol's invariants |
| `rattle/framing/` | The journal's record framing and CRC-32C in Rattle, and the proof that a cut journal reads back as a prefix |
| `mock/` | A scripted model server for both APIs, which can cut responses and hold them open |
| `tests/` | A crash test that kills the agent at random moments |

## Building

The Rust agent needs only Cargo:

```sh
cd proto && cargo build --release && cargo test --release
```

The proofs need Rattle's compiler, which takes hours to [build from source](https://github.com/anthropics/rattle#building-from-source). Link the folder of a built Rattle checkout that holds `rattle/` and `antt/` as `toolchain`, then build:

```sh
ln -s /path/to/rattle-checkout toolchain
cd rattle && bazel build //recovery:recovery //framing:framing
```

## Running

Start the server, create a session, and give it a prompt:

```sh
rattle-agent serve --state STATE &
rattle-agent new --state STATE --name demo --api responses --model MODEL --base-url URL
rattle-agent prompt --state STATE demo "list the files here"
rattle-agent wait --state STATE demo && rattle-agent show --state STATE demo
```

The agent sends the session's key as a bearer token and as `x-api-key`. `--key-file FILE` takes the key from the file's first line, `--key-env VAR` from a variable of the server's environment, and the default is `RATTLE_AGENT_API_KEY`.

The base URL may be `http://` or `https://`. For `https://`, the agent checks the server's certificate against the Mozilla roots, plus the PEM certificates that `RATTLE_AGENT_CA_FILE` names, if any.

TLS runs through the kernel's `tls` module, which the kernel loads on demand only for a process with `CAP_NET_ADMIN`. On a machine that hasn't loaded it, `serve` refuses to start and names the fix: `sudo modprobe tls` now, and `echo tls | sudo tee /etc/modules-load.d/tls.conf` for every boot.

With Ollama Cloud, the base URL is `https://ollama.com/v1`, and both APIs work. Bash commands run as transient systemd user units, so the agent needs a user session bus.

## Named models

With no `--api` and `--base-url`, `new` looks the model up in `$PEST_CONFIG`, or else `~/.config/pest/models.json`, and takes the configuration's default when `--model` is missing:

```json
{
  "providers": {
    "ollama-cloud": {"api": "messages", "base_url": "https://ollama.com/v1", "key_file": "~/.config/pest/ollama.key"}
  },
  "models": {"glm-5.3-flash": "ollama-cloud"},
  "default": "glm-5.3-flash"
}
```

A provider gives its key as `key_file` or `key_env`. The server reads the key for each request, so a new key works without a restart.

## Supervising sessions

Without `--state`, every command uses `$PEST_STATE`, or else `~/.local/state/pest`. A program that supervises sessions, such as Bellwether, uses these commands:

- `new --id ID --prompt-file FILE` starts a session on the brief in a file, under an id the caller chose. The same `--id` again finds that session rather than making a second one.
- `deliver --from ADDRESS --id NAME SESSION -` reads a message from standard input and prints its name. The same `--id` sent again replaces the message rather than adding a second one.
- `received SESSION NAME` exits with 0 once the session has read that message, and with 1 until then.
- `stop SESSION` stops the session, and no command restarts it. The server then skips the session, and `deliver` refuses it.
- `last SESSION` prints the newest answer, or the last turn's failure.
- `status [SESSION...]` prints one JSON line per session.

In each line of `status`, `state` is `working`, `idle` or `stopped`, and `served` says whether a server runs on the state folder. `failed` gives the last turn's failure, and `activity` is the time of the journal's last change, in milliseconds. The command reads the journals without the server.

## Tools that other programs serve

`rattle-agent new --mcp-config FILE` gives a session the tools of the stdio servers that `FILE` names, in the `mcpServers` form of Claude Code's `--mcp-config`. pest lists their tools when it creates the session, and the model sees them as `mcp__SERVER__TOOL`. A server runs only while its session calls it, and its standard error goes to `mcp-SERVER.log` in the session's folder.

## Other agents on the machine

`peer_search` finds pest sessions, pi sessions that the pi-intercom broker knows, and live Claude Code sessions. `send` reaches them as `pi:NAME` and `claude:NAME`. Each message tells its reader how to answer, with a command such as this one:

```sh
rattle-agent deliver --state STATE --from pi:reviewer SESSION "the parser looks fine"
```

pest looks for the broker under `PI_CODING_AGENT_DIR` and for the session registry under `CLAUDE_CONFIG_DIR`, like the harnesses themselves, and falls back to `~/.pi/agent` and `~/.claude`.

## Tests

`mock/mock_server.py` plays a model from a script in the prompt, such as `bash: echo hi`. `tests/chaos.py` drives many sessions through it and kills the agent with SIGKILL at random moments. It then checks that every command ran exactly once and that every session ends idle.

```sh
python3 mock/mock_server.py --port 18434 --cut-every 7 &
python3 tests/chaos.py --agent proto/target/release/rattle-agent --state "$(mktemp -d)" --work "$(mktemp -d)" --sessions 40 --steps 3 --kills 15
```
