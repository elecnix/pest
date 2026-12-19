mod answer;
mod dbus;
mod http;
mod journal;
mod json;
mod peers;
mod tls;
mod provider;
mod request;
mod scan;
mod session;
mod shard;
mod state;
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
use state::{Fold, Record, Step};

const USAGE: &str = "usage:
  rattle-agent serve  --state DIR [--shards N]
  rattle-agent new    --state DIR --name NAME --api responses|messages --model MODEL --base-url URL
                      [--stream true|false] [--cwd DIR] [--description TEXT] [--count N] [PROMPT]
  rattle-agent prompt --state DIR SESSION TEXT
  rattle-agent deliver --state DIR --from ADDRESS SESSION TEXT
  rattle-agent wait   --state DIR SESSION [--timeout SECONDS]
  rattle-agent show   --state DIR SESSION
  rattle-agent list   --state DIR";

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
    let store = Store::new(&PathBuf::from(options.need("state"))).unwrap_or_else(|e| fail(&e.to_string()));
    let result = match command.as_str() {
        "serve" => serve(store, &options),
        "new" => new(&store, &options),
        "prompt" => prompt(&store, &options),
        "deliver" => deliver(&store, &options),
        "wait" => wait(&store, &options),
        "show" => show(&store, &options),
        "list" => list(&store),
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
    let api = Api::parse(&options.need("api")).unwrap_or_else(|| fail("--api is responses or messages"));
    let cwd = options.get("cwd").map(str::to_string).unwrap_or_else(|| std::env::current_dir().unwrap().to_string_lossy().into_owned());
    let count: usize = options.get("count").and_then(|c| c.parse().ok()).unwrap_or(1);
    for i in 0..count {
    let name = if count == 1 { options.need("name") } else { format!("{}-{i}", options.need("name")) };
    let meta = Meta {
        id: session::new_id(),
        name,
        description: options.get("description").unwrap_or("").to_string(),
        api,
        model: options.need("model"),
        base_url: options.need("base-url"),
        stream: options.get("stream").map(|s| s == "true").unwrap_or(true),
        cwd: fs::canonicalize(&cwd)?.to_string_lossy().into_owned(),
        parent: String::new(),
    };
    store.create(&meta, options.words.join(" ").as_bytes())?;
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
    let [id, text] = options.words.as_slice() else { fail(USAGE) };
    let from = options.need("from");
    let meta = store.resolve(id).map_err(io::Error::other)?;
    let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let name = format!("d-{stamp}-{}", session::new_id());
    let intro = format!("Message from agent {from}. Reply with send to {from}.\n\n");
    store.deliver(&meta.id, &name, &from, "message", &mut |f| {
        f.write_all(intro.as_bytes())?;
        f.write_all(text.as_bytes())
    })
}

/// Reads a journal without changing it, as a reader beside the server must.
fn read_journal(store: &Store, id: &str) -> io::Result<Journal> {
    let file = File::open(store.dir(id).join("journal"))?;
    let end = file.metadata()?.len();
    let mut journal = Journal { file, end };
    // The last record may still be in writing: keep only those that count.
    let mut counted = 0;
    journal.scan(|p| counted = p.offset + journal::HEADER as u64 + p.length as u64)?;
    journal.end = counted;
    Ok(journal)
}

fn fold_of(journal: &Journal) -> io::Result<Fold> {
    let mut fold = Fold::default();
    journal.walk(|place| {
        let mut head = [0u8; 6];
        let n = (place.length as usize).min(6);
        journal.file.read_exact_at(&mut head[..n], place.payload_offset())?;
        if let Some(r) = Record::read(place.kind, &head[..n]) {
            fold.add(r);
        }
        Ok(true)
    })?;
    Ok(fold)
}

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
    let mut failed: Option<String> = None;
    journal.walk(|place| {
        if place.kind == Kind::Failed {
            let mut p = vec![0u8; place.length as usize];
            journal.file.read_exact_at(&mut p, place.payload_offset())?;
            failed = Some(String::from_utf8_lossy(&p[4..]).into_owned());
        } else if place.kind == Kind::Answer {
            failed = None;
        }
        Ok(true)
    })?;
    if let Some(why) = failed {
        return Err(io::Error::other(format!("the last turn failed: {why}")));
    }
    tools::answer_text(journal, meta.api, &mut buffers, &mut |p| out.write_all(p)).map_err(io::Error::other)?;
    writeln!(out)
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

fn list(store: &Store) -> io::Result<()> {
    for id in store.ids()? {
        if let Ok(meta) = Meta::read(&store.dir(&id)) {
            let parent = if meta.parent.is_empty() { String::new() } else { format!(" (spawned by {})", meta.parent) };
            println!("{}\t{}\t{}{}", meta.id, meta.name, meta.description, parent);
        }
    }
    Ok(())
}
