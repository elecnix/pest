mod answer;
mod dbus;
mod http;
mod journal;
mod json;
mod mcp;
mod models;
mod peers;
mod tls;
mod provider;
mod request;
mod scan;
mod session;
mod shard;
mod state;
mod status;
mod sys;
mod tools;
mod units;

use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use journal::{Journal, Kind, Reader};
use provider::Api;
use session::{Meta, Store};
use shard::{Command, Mailbox, Shard};
use state::Step;

const USAGE: &str = "usage (--state defaults to $PEST_STATE, or else ~/.local/state/pest):
  rattle-agent serve  --state DIR [--shards N]
  rattle-agent new    --state DIR --name NAME [--id ID] [--model MODEL]
                      [--api responses|messages --base-url URL [--key-env VAR] [--key-file FILE]]
                      [--stream true|false] [--cwd DIR] [--description TEXT] [--count N]
                      [--mcp-config FILE] [--prompt-file FILE | PROMPT]
  rattle-agent prompt --state DIR SESSION TEXT
  rattle-agent deliver --state DIR --from ADDRESS [--id NAME] SESSION TEXT|-
  rattle-agent received --state DIR SESSION MESSAGE
  rattle-agent stop   --state DIR SESSION
  rattle-agent wait   --state DIR SESSION [--timeout SECONDS]
  rattle-agent show   --state DIR SESSION
  rattle-agent last   --state DIR SESSION
  rattle-agent list   --state DIR
  rattle-agent status --state DIR [SESSION...]";

struct Options {
    flags: Vec<(String, String)>,
    words: Vec<String>,
}

impl Options {
    fn parse(args: &[String]) -> Options {
        let mut flags = Vec::new();
        let mut words = Vec::new();
        let mut i = 0;
        while i < args.len() {
            if let Some(name) = args[i].strip_prefix("--") {
                flags.push((name.to_string(), args.get(i + 1).cloned().unwrap_or_default()));
                i += 2;
            } else {
                words.push(args[i].clone());
                i += 1;
            }
        }
        Options { flags, words }
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.flags.iter().rev().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }

    fn need(&self, name: &str) -> String {
        self.get(name).map(str::to_string).unwrap_or_else(|| fail(&format!("--{name} is required\n{USAGE}")))
    }
}

/// The state folder when `--state` is absent: `$PEST_STATE`, or else `~/.local/state/pest`.
fn default_state() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("PEST_STATE") {
        return Some(PathBuf::from(dir));
    }
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/state/pest"))
}

/// A session id that a caller chose: 1 to 64 lowercase letters, digits and `-`.
fn chosen_id(id: &str) -> bool {
    (1..=64).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn fail(message: &str) -> ! {
    eprintln!("rattle-agent: {message}");
    std::process::exit(2)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(command) = args.first() else { fail(USAGE) };
    if command != "serve" {
        // A reader that stops early, like `head`, ends a command quietly instead of making it panic. The server
        // keeps Rust's default, which ignores the signal, so a peer that closes its socket cannot stop it.
        sys::default_sigpipe();
    }
    let options = Options::parse(&args[1..]);
    let state = match options.get("state") {
        Some(dir) => PathBuf::from(dir),
        None => default_state().unwrap_or_else(|| fail(&format!("--state is required when neither PEST_STATE nor HOME is set\n{USAGE}"))),
    };
    let store = Store::new(&state).unwrap_or_else(|e| fail(&e.to_string()));
    let result = match command.as_str() {
        "serve" => serve(store, &options),
        "new" => new(&store, &options),
        "prompt" => prompt(&store, &options),
        "deliver" => deliver(&store, &options),
        "received" => received(&store, &options),
        "stop" => stop(&store, &options),
        "wait" => wait(&store, &options),
        "show" => show(&store, &options),
        "last" => last(&store, &options),
        "list" => list(&store),
        "status" => status_command(&store, &options),
        _ => fail(USAGE),
    };
    if let Err(e) = result {
        fail(&e.to_string());
    }
}

fn serve(store: Store, options: &Options) -> io::Result<()> {
    let lock = File::create(store.root.join("lock"))?;
    if lock.try_lock().is_err() {
        return Err(io::Error::other("another rattle-agent serves this state folder"));
    }
    // A server that cannot reach an https:// model fails every turn of every session that names one, so it
    // refuses to start, with the commands that fix it, rather than failing each turn.
    tls::kernel_ready()?;
    let limit = sys::raise_file_limit();
    let count: usize = options.get("shards").and_then(|s| s.parse().ok()).unwrap_or_else(|| std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4));
    let store = Arc::new(store);
    let mailboxes: Vec<Arc<Mailbox>> = (0..count).map(|_| Mailbox::new().map(Arc::new)).collect::<io::Result<_>>()?;
    let for_units = mailboxes.clone();
    let units = units::Units::start(Box::new(move |shard, done| for_units[shard].post(Command::Bash(done))))?;
    for (i, mailbox) in mailboxes.iter().enumerate() {
        let shard = Shard::new(i, store.clone(), mailbox.clone(), units.clone())?;
        std::thread::Builder::new().name(format!("shard-{i}")).stack_size(1 << 20).spawn(move || shard.run())?;
    }
    // Watch the ring before the first scan, so that no message falls between the two.
    let ring = store.root.join("ring");
    let watcher = sys::Inotify::new(true)?;
    watcher.watch(&ring, sys::IN_CREATE | sys::IN_ATTRIB | sys::IN_MOVED_TO | sys::IN_CLOSE_WRITE)?;
    for entry in fs::read_dir(&ring)? {
        let _ = fs::remove_file(entry?.path());
    }
    let ids = store.ids()?;
    eprintln!("rattle-agent: serving {} sessions with {count} shards, up to {limit} descriptors", ids.len());
    for id in ids {
        mailboxes[shard::shard_of(&id, count)].post(Command::Advance(id));
    }
    loop {
        let mut woken: Vec<String> = Vec::new();
        watcher.read_names(&mut |name| woken.push(String::from_utf8_lossy(name).into_owned()))?;
        for id in woken {
            let _ = fs::remove_file(ring.join(&id));
            if store.dir(&id).is_dir() {
                mailboxes[shard::shard_of(&id, count)].post(Command::Advance(id));
            }
        }
    }
}

fn new(store: &Store, options: &Options) -> io::Result<()> {
    // With --api and --base-url the command line says everything; otherwise the model configuration does.
    let resolved = match (options.get("api"), options.get("base-url")) {
        (Some(api), Some(base_url)) => models::Resolved {
            model: options.need("model"),
            api: Api::parse(api).unwrap_or_else(|| fail("--api is responses or messages")),
            base_url: base_url.to_string(),
            key_env: options.get("key-env").unwrap_or("").to_string(),
            key_file: options.get("key-file").map(models::expand).unwrap_or_default(),
        },
        (None, None) => models::load().and_then(|config| models::resolve(&config, options.get("model"))).unwrap_or_else(|e| fail(&e)),
        _ => fail("give both --api and --base-url, or neither"),
    };
    let prompt: Vec<u8> = match options.get("prompt-file") {
        Some(path) => fs::read(path)?,
        None => options.words.join(" ").into_bytes(),
    };
    let cwd = options.get("cwd").map(str::to_string).unwrap_or_else(|| std::env::current_dir().unwrap().to_string_lossy().into_owned());
    let count: usize = options.get("count").and_then(|c| c.parse().ok()).unwrap_or(1);
    let cwd_path = fs::canonicalize(&cwd)?;
    // The servers' tools, listed once for every session that this command creates.
    let mcp = match options.get("mcp-config") {
        Some(path) => {
            let config = json::parse(&fs::read(path)?).map_err(|e| io::Error::other(format!("{path}: {e}")))?;
            let servers = mcp::servers(&config).map_err(|e| io::Error::other(format!("{path}: {e}")))?;
            let tools = mcp::list_tools(&servers, &cwd_path, &store.root.join("mcp-setup.log")).map_err(io::Error::other)?;
            Some((mcp::setup_json(&config, &tools), tools))
        }
        None => None,
    };
    for i in 0..count {
    let name = if count == 1 { options.need("name") } else { format!("{}-{i}", options.need("name")) };
    let meta = Meta {
        id: match options.get("id") {
            Some(id) if count == 1 && chosen_id(id) => id.to_string(),
            Some(_) if count != 1 => fail("--id names one session, so it does not go with --count"),
            Some(id) => fail(&format!("--id {id}: an id is 1 to 64 lowercase letters, digits and -")),
            None => session::new_id(),
        },
        name,
        description: options.get("description").unwrap_or("").to_string(),
        api: resolved.api,
        model: resolved.model.clone(),
        base_url: resolved.base_url.clone(),
        stream: options.get("stream").map(|s| s == "true").unwrap_or(true),
        cwd: fs::canonicalize(&cwd)?.to_string_lossy().into_owned(),
        parent: String::new(),
        key_env: resolved.key_env.clone(),
        key_file: resolved.key_file.clone(),
    };
    let created = store.create_with(&meta, &prompt, mcp.as_ref().map(|(setup, tools)| (setup.as_slice(), tools.as_slice())))?;
    // The same --id again finds the session the first call made, so a caller can retry a creation.
    if !created {
        eprintln!("rattle-agent: session {} already exists, and keeps its first prompt", meta.id);
    }
    println!("{}", meta.id);
    }
    Ok(())
}

fn prompt(store: &Store, options: &Options) -> io::Result<()> {
    let [id, text] = options.words.as_slice() else { fail(USAGE) };
    let meta = store.resolve(id).map_err(io::Error::other)?;
    let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let name = format!("p-{stamp}-{}", session::new_id());
    store.deliver(&meta.id, &name, "", "prompt", &mut |f| f.write_all(text.as_bytes()))
}

/// Puts a message from an agent of another harness in a session's inbox, as a peer's message.
fn deliver(store: &Store, options: &Options) -> io::Result<()> {
    let (id, text) = match options.words.as_slice() {
        [id, dash] if dash == "-" => {
            let mut text = String::new();
            io::Read::read_to_string(&mut io::stdin(), &mut text)?;
            (id, text)
        }
        [id, text] => (id, text.clone()),
        _ => fail(USAGE),
    };
    let from = options.need("from");
    let meta = store.resolve(id).map_err(io::Error::other)?;
    if Meta::stopped(&store.dir(&meta.id)) {
        fail(&format!("session {} is stopped", meta.id));
    }
    // A caller that gives a name can send the same message again, and it replaces itself.
    let name = match options.get("id") {
        Some(given) if !given.is_empty() && given.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') => format!("d-{given}"),
        Some(_) => fail("--id takes letters, digits, - and _"),
        None => {
            let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
            format!("d-{stamp}-{}", session::new_id())
        }
    };
    let intro = format!("Message from agent {from}. Reply with send to {from}.\n\n");
    store.deliver(&meta.id, &name, &from, "message", &mut |f| {
        f.write_all(intro.as_bytes())?;
        f.write_all(text.as_bytes())
    })?;
    println!("{name}");
    Ok(())
}

/// Whether the session read the message that `deliver` named: exit 0 if it did, 1 if not yet.
fn received(store: &Store, options: &Options) -> io::Result<()> {
    let [id, name] = options.words.as_slice() else { fail(USAGE) };
    let meta = store.resolve(id).map_err(io::Error::other)?;
    let journal = read_journal(store, &meta.id)?;
    if session::has_input(&journal, name)? {
        println!("received");
        Ok(())
    } else {
        println!("waiting");
        std::process::exit(1)
    }
}

/// Stops a session for good: the server leaves it alone, and `deliver` refuses it. Its folder stays, so
/// `show` and `status` still read it.
fn stop(store: &Store, options: &Options) -> io::Result<()> {
    let [id] = options.words.as_slice() else { fail(USAGE) };
    let meta = store.resolve(id).map_err(io::Error::other)?;
    let dir = store.dir(&meta.id);
    let mark = File::create(dir.join("stopped"))?;
    mark.sync_all()?;
    File::open(&dir)?.sync_all()?;
    println!("stopped {}", meta.id);
    Ok(())
}

/// Reads a journal without changing it, as a reader beside the server must.
use status::{fold_of, read_journal};

fn wait(store: &Store, options: &Options) -> io::Result<()> {
    let [id] = options.words.as_slice() else { fail(USAGE) };
    let meta = store.resolve(id).map_err(io::Error::other)?;
    let timeout = Duration::from_secs(options.get("timeout").and_then(|t| t.parse().ok()).unwrap_or(600));
    let dir = store.dir(&meta.id);
    let watcher = sys::Inotify::new(false)?;
    watcher.watch(&dir, sys::IN_MODIFY | sys::IN_CLOSE_WRITE | sys::IN_MOVED_TO | sys::IN_CREATE | 0x200)?;
    watcher.watch(&dir.join("inbox"), sys::IN_MOVED_TO | sys::IN_CREATE | 0x200)?;
    let epoll = sys::Epoll::new()?;
    epoll.add(watcher.fd(), sys::EPOLLIN, 0)?;
    let start = Instant::now();
    let mut events = [sys::EpollEvent { events: 0, data: 0 }; 4];
    loop {
        while watcher.read_names(&mut |_| {})? {}
        let journal = read_journal(store, &meta.id)?;
        let idle = fold_of(&journal)?.step(!meta.parent.is_empty()) == Step::Idle;
        if idle && session::inbox_files(&dir)?.is_empty() {
            return show_last(store, &meta, &journal);
        }
        let left = timeout.checked_sub(start.elapsed()).ok_or_else(|| io::Error::other("timed out"))?;
        epoll.wait(&mut events, left.as_millis().min(i32::MAX as u128) as i32)?;
    }
}

fn show_last(_store: &Store, meta: &Meta, journal: &Journal) -> io::Result<()> {
    let mut buffers = answer::Buffers::new();
    let mut out = io::stdout();
    let failed = status::last_failure(journal)?;
    if let Some(why) = failed {
        return Err(io::Error::other(format!("the last turn failed: {why}")));
    }
    tools::answer_text(journal, meta.api, &mut buffers, &mut |p| out.write_all(p)).map_err(io::Error::other)?;
    writeln!(out)
}

/// The text of the session's newest answer, or its last turn's failure.
fn last(store: &Store, options: &Options) -> io::Result<()> {
    let [id] = options.words.as_slice() else { fail(USAGE) };
    let meta = store.resolve(id).map_err(io::Error::other)?;
    let journal = read_journal(store, &meta.id)?;
    show_last(store, &meta, &journal)
}

fn show(store: &Store, options: &Options) -> io::Result<()> {
    let [id] = options.words.as_slice() else { fail(USAGE) };
    let meta = store.resolve(id).map_err(io::Error::other)?;
    let journal = read_journal(store, &meta.id)?;
    println!("session {} ({}), {} {} at {}", meta.id, meta.name, meta.api.name(), meta.model, meta.base_url);
    journal.walk(|place| {
        let mut payload = vec![0u8; place.length as usize];
        journal.file.read_exact_at(&mut payload, place.payload_offset())?;
        let mut r = Reader::new(&payload);
        let items = |bytes: &[u8]| -> String {
            let wrapped = [b"[", bytes, b"]"].concat();
            match json::parse(&wrapped) {
                Ok(v) => String::from_utf8_lossy(&json::write(&v)).chars().take(2000).collect(),
                Err(_) => String::from_utf8_lossy(bytes).into_owned(),
            }
        };
        let line = match place.kind {
            Kind::Input => {
                let name = String::from_utf8_lossy(r.short().unwrap_or(b"")).into_owned();
                format!("input {name}: {}", items(r.rest()))
            }
            Kind::Asked => format!("asked turn {}", r.u32().unwrap_or(0)),
            Kind::Answer => {
                let turn = r.u32().unwrap_or(0);
                let calls = u16::from_le_bytes(payload.get(4..6).unwrap_or(&[0, 0]).try_into().unwrap());
                format!("answer turn {turn}, {calls} calls: {}", items(&payload[6.min(payload.len())..]))
            }
            Kind::Started => format!("started call {}", u16::from_le_bytes(payload[..2].try_into().unwrap())),
            Kind::Result => {
                let call = u16::from_le_bytes(payload[..2].try_into().unwrap());
                r.at = 2;
                let id = String::from_utf8_lossy(r.short().unwrap_or(b"")).into_owned();
                format!("result call {call} ({id}): {}", items(r.rest()))
            }
            Kind::Failed => format!("failed turn {}: {}", u32::from_le_bytes(payload[..4].try_into().unwrap()), String::from_utf8_lossy(&payload[4..])),
            Kind::Reported => format!("reported turn {}", u32::from_le_bytes(payload[..4].try_into().unwrap())),
        };
        println!("{line}");
        Ok(true)
    })?;
    let fold = fold_of(&journal)?;
    println!("next: {:?}", fold.step(!meta.parent.is_empty()));
    Ok(())
}

/// One JSON line for each session named, or for every session.
fn status_command(store: &Store, options: &Options) -> io::Result<()> {
    let served = status::served(store);
    let metas: Vec<Meta> = if options.words.is_empty() {
        store.ids()?.iter().filter_map(|id| Meta::read(&store.dir(id)).ok()).collect()
    } else {
        options.words.iter().map(|w| store.resolve(w).map_err(io::Error::other)).collect::<io::Result<_>>()?
    };
    let mut out = io::BufWriter::new(io::stdout().lock());
    for meta in metas {
        out.write_all(&json::write(&status::status(store, &meta, served)?))?;
        out.write_all(b"\n")?;
    }
    out.flush()
}

fn list(store: &Store) -> io::Result<()> {
    for id in store.ids()? {
        if let Ok(meta) = Meta::read(&store.dir(&id)) {
            let parent = if meta.parent.is_empty() { String::new() } else { format!(" (spawned by {})", meta.parent) };
            println!("{}\t{}\t{}{}", meta.id, meta.name, meta.description, parent);
        }
    }
    Ok(())
}
