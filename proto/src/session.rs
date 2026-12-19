//! A session on disk: its folder, its description, its inbox, and how one is created.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use crate::journal::{Journal, Kind, Reader};
use crate::json::{self, obj, text, Value};
use crate::provider::{self, Api};

#[derive(Clone, Debug)]
pub struct Meta {
    pub id: String,
    pub name: String,
    pub description: String,
    pub api: Api,
    pub model: String,
    pub base_url: String,
    pub stream: bool,
    pub cwd: String,
    pub parent: String,
    /// The variable of the server's environment that holds the key, when no file does.
    pub key_env: String,
    /// The file whose first line is the key.
    pub key_file: String,
}

impl Meta {
    pub fn to_json(&self) -> Vec<u8> {
        json::write(&obj(vec![
            ("id", text(&self.id)),
            ("name", text(&self.name)),
            ("description", text(&self.description)),
            ("api", text(self.api.name())),
            ("model", text(&self.model)),
            ("base_url", text(&self.base_url)),
            ("stream", Value::Bool(self.stream)),
            ("cwd", text(&self.cwd)),
            ("parent", text(&self.parent)),
            ("key_env", text(&self.key_env)),
            ("key_file", text(&self.key_file)),
        ]))
    }

    pub fn read(dir: &Path) -> io::Result<Meta> {
        let mut bytes = Vec::new();
        File::open(dir.join("meta"))?.take(64 << 10).read_to_end(&mut bytes)?;
        let value = json::parse(&bytes).map_err(io::Error::other)?;
        let field = |k: &str| value.text_at(k).unwrap_or("").to_string();
        Ok(Meta {
            id: field("id"),
            name: field("name"),
            description: field("description"),
            api: Api::parse(&field("api")).ok_or_else(|| io::Error::other("a bad api in meta"))?,
            model: field("model"),
            base_url: field("base_url"),
            stream: value.get("stream") == Some(&Value::Bool(true)),
            cwd: field("cwd"),
            parent: field("parent"),
            key_env: field("key_env"),
            key_file: field("key_file"),
        })
    }

    /// The session's API key: the first line of its key file, else its variable, else `RATTLE_AGENT_API_KEY`.
    pub fn key(&self) -> io::Result<Option<String>> {
        if !self.key_file.is_empty() {
            let text = std::fs::read_to_string(&self.key_file).map_err(|e| io::Error::other(format!("{}: {e}", self.key_file)))?;
            let key = text.lines().next().unwrap_or("").trim().to_string();
            return Ok((!key.is_empty()).then_some(key));
        }
        let name = if self.key_env.is_empty() { "RATTLE_AGENT_API_KEY" } else { self.key_env.as_str() };
        Ok(std::env::var(name).ok().filter(|k| !k.is_empty()))
    }

    /// Whether `rattle-agent stop` stopped the session.
    pub fn stopped(dir: &Path) -> bool {
        dir.join("stopped").exists()
    }
}

pub struct Store {
    pub root: PathBuf,
}

impl Store {
    pub fn new(root: &Path) -> io::Result<Store> {
        fs::create_dir_all(root.join("sessions"))?;
        fs::create_dir_all(root.join("ring"))?;
        Ok(Store { root: root.to_path_buf() })
    }

    pub fn dir(&self, id: &str) -> PathBuf {
        self.root.join("sessions").join(id)
    }

    pub fn ring(&self, id: &str) -> io::Result<()> {
        OpenOptions::new().create(true).write(true).truncate(false).open(self.root.join("ring").join(id)).map(|_| ())
    }

    /// Every session's id, in no order.
    pub fn ids(&self) -> io::Result<Vec<String>> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(self.root.join("sessions"))? {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if !name.starts_with('.') {
                ids.push(name);
            }
        }
        Ok(ids)
    }

    /// Creates a session with its first prompt, all at once: the folder appears with one rename. Creating it
    /// again with the same id does nothing, which makes `spawn` safe to repeat.
    pub fn create(&self, meta: &Meta, prompt: &[u8]) -> io::Result<bool> {
        self.create_with(meta, prompt, None)
    }

    /// Like `create`, for a session with MCP servers: `mcp` is the setup that `mcp::setup_json` gives, and its
    /// tools go in the request's prefix.
    pub fn create_with(&self, meta: &Meta, prompt: &[u8], mcp: Option<(&[u8], &[crate::mcp::Tool])>) -> io::Result<bool> {
        let dir = self.dir(&meta.id);
        if dir.exists() {
            return Ok(false);
        }
        let temporary = self.root.join("sessions").join(format!(".new-{}", meta.id));
        let _ = fs::remove_dir_all(&temporary);
        fs::create_dir_all(temporary.join("inbox"))?;
        fs::create_dir_all(temporary.join("spool"))?;
        fs::create_dir_all(temporary.join("out"))?;
        write_synced(&temporary.join("meta"), &meta.to_json())?;
        let extra = mcp.map(|(_, tools)| tools).unwrap_or(&[]);
        write_synced(&temporary.join("prefix"), &provider::prefix(meta.api, &meta.model, meta.stream, extra))?;
        if let Some((setup, _)) = mcp {
            write_synced(&temporary.join("mcp.json"), setup)?;
        }
        if !prompt.is_empty() {
            let mut message = inbox_header("", "prompt");
            message.extend_from_slice(prompt);
            write_synced(&temporary.join("inbox").join("p-0-first"), &message)?;
        }
        File::create(temporary.join("journal"))?.sync_all()?;
        sync_dir(&temporary.join("inbox"))?;
        sync_dir(&temporary)?;
        match fs::rename(&temporary, &dir) {
            Ok(()) => {}
            Err(e) if dir.exists() => {
                let _ = fs::remove_dir_all(&temporary);
                let _ = e;
                return Ok(false);
            }
            Err(e) => return Err(e),
        }
        sync_dir(&self.root.join("sessions"))?;
        self.ring(&meta.id)?;
        Ok(true)
    }

    /// Puts a message in a session's inbox under `name`, all at once, and rings it. The same name again
    /// replaces the same message, which makes `send` safe to repeat.
    pub fn deliver(&self, to: &str, name: &str, from: &str, kind: &str, body: &mut dyn FnMut(&mut File) -> io::Result<()>) -> io::Result<()> {
        let inbox = self.dir(to).join("inbox");
        let temporary = inbox.join(format!(".{name}"));
        {
            let mut file = File::create(&temporary)?;
            file.write_all(&inbox_header(from, kind))?;
            body(&mut file)?;
            file.sync_data()?;
        }
        fs::rename(&temporary, inbox.join(name))?;
        sync_dir(&inbox)?;
        self.ring(to)
    }

    /// Finds a session by id, or by a name that only one session has.
    pub fn resolve(&self, key: &str) -> Result<Meta, String> {
        if let Ok(meta) = Meta::read(&self.dir(key)) {
            return Ok(meta);
        }
        let mut found: Vec<Meta> = Vec::new();
        for id in self.ids().map_err(|e| e.to_string())? {
            if let Ok(meta) = Meta::read(&self.dir(&id)) {
                if meta.name == key {
                    found.push(meta);
                }
            }
        }
        match found.len() {
            0 => Err(format!("no agent has the id or name {key}")),
            1 => Ok(found.pop().unwrap()),
            _ => Err(format!("{} agents are named {key}: {}", found.len(), found.iter().map(|m| m.id.as_str()).collect::<Vec<_>>().join(", "))),
        }
    }
}

pub fn inbox_header(from: &str, kind: &str) -> Vec<u8> {
    let mut line = json::write(&obj(vec![("from", text(from)), ("kind", text(kind))]));
    line.push(b'\n');
    line
}

pub fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = File::create(path)?;
    file.write_all(bytes)?;
    file.sync_data()
}

pub fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

/// A new random id: 16 hex digits.
pub fn new_id() -> String {
    let mut bytes = [0u8; 8];
    File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut bytes)).expect("reading /dev/urandom");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// An id that depends only on its parts, for a session that `spawn` creates.
pub fn derived_id(parts: &[&[u8]]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for part in parts {
        for &b in part.iter().chain(b"\0") {
            hash ^= b as u64;
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    }
    format!("{hash:016x}")
}

/// The inbox's files, oldest first. A name that starts with `.` is a message still being written.
pub fn inbox_files(dir: &Path) -> io::Result<Vec<String>> {
    let mut files: Vec<(std::time::SystemTime, String)> = Vec::new();
    for entry in fs::read_dir(dir.join("inbox"))? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let modified = entry.metadata()?.modified()?;
        files.push((modified, name));
    }
    files.sort();
    Ok(files.into_iter().map(|(_, n)| n).collect())
}

/// Whether the journal already holds an `Input` record for this inbox file.
pub fn has_input(journal: &Journal, name: &str) -> io::Result<bool> {
    use std::os::unix::fs::FileExt;
    let mut found = false;
    let mut head = vec![0u8; 2 + name.len()];
    journal.walk(|place| {
        if place.kind == Kind::Input && place.length as usize >= head.len() {
            journal.file.read_exact_at(&mut head, place.payload_offset())?;
            if Reader::new(&head).short() == Some(name.as_bytes()) {
                found = true;
                return Ok(false);
            }
        }
        Ok(true)
    })?;
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_sources() {
        let dir = std::env::temp_dir().join(format!("key-test-{}", new_id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("key");
        fs::write(&file, "from-the-file\nignored\n").unwrap();
        let mut meta = Meta {
            id: new_id(),
            name: "k".into(),
            description: String::new(),
            api: Api::Messages,
            model: "m".into(),
            base_url: "http://127.0.0.1:9/v1".into(),
            stream: false,
            cwd: "/".into(),
            parent: String::new(),
            key_env: "PEST_TEST_KEY_THAT_IS_NOT_SET".into(),
            key_file: file.to_string_lossy().into_owned(),
        };
        assert_eq!(meta.key().unwrap().as_deref(), Some("from-the-file"));
        meta.key_file = String::new();
        assert_eq!(meta.key().unwrap(), None);
        meta.key_file = dir.join("missing").to_string_lossy().into_owned();
        assert!(meta.key().is_err());
        // The fields read back from the meta file.
        fs::write(dir.join("meta"), meta.to_json()).unwrap();
        let again = Meta::read(&dir).unwrap();
        assert_eq!((again.key_env, again.key_file), (meta.key_env.clone(), meta.key_file.clone()));
        fs::remove_dir_all(&dir).unwrap();
    }
}
