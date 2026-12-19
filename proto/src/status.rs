//! A session's state, read from its journal and inbox without the server, for a program that supervises
//! sessions, such as Bellwether.

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;

use crate::journal::{self, Journal, Kind};
use crate::json::{obj, text, Value};
use crate::session::{self, Meta, Store};
use crate::state::{Fold, Record, Step};

/// The records that count: a record still in writing at the end is left out.
pub fn read_journal(store: &Store, id: &str) -> io::Result<Journal> {
    let file = File::open(store.dir(id).join("journal"))?;
    let end = file.metadata()?.len();
    let mut journal = Journal { file, end };
    let mut counted = 0;
    journal.scan(|p| counted = p.offset + journal::HEADER as u64 + p.length as u64)?;
    journal.end = counted;
    Ok(journal)
}

pub fn fold_of(journal: &Journal) -> io::Result<Fold> {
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

/// The message of the last turn's failure, unless a later answer came.
pub fn last_failure(journal: &Journal) -> io::Result<Option<String>> {
    let mut failed = None;
    journal.walk(|place| {
        if place.kind == Kind::Failed {
            let mut p = vec![0u8; place.length as usize];
            journal.file.read_exact_at(&mut p, place.payload_offset())?;
            failed = Some(String::from_utf8_lossy(p.get(4..).unwrap_or(&[])).into_owned());
        } else if place.kind == Kind::Answer {
            failed = None;
        }
        Ok(true)
    })?;
    Ok(failed)
}

/// Whether a `serve` process holds the state folder's lock.
pub fn served(store: &Store) -> bool {
    match File::open(store.root.join("lock")) {
        Ok(lock) => match lock.try_lock_shared() {
            Ok(()) => {
                let _ = lock.unlock();
                false
            }
            Err(_) => true,
        },
        Err(_) => false,
    }
}

/// One session's state as a JSON object.
///
/// `state` is `stopped` once `rattle-agent stop` ran, `working` while the session has a turn to ask, a call to run, a report to write or a message to
/// read, and `idle` otherwise. `failed` gives the last turn's failure. `activity` is the time, in milliseconds
/// since the epoch, of the journal's last change.
pub fn status(store: &Store, meta: &Meta, served: bool) -> io::Result<Value> {
    let dir = store.dir(&meta.id);
    let journal = read_journal(store, &meta.id)?;
    let fold = fold_of(&journal)?;
    let step = fold.step(!meta.parent.is_empty());
    let inbox = session::inbox_files(&dir)?.len();
    let (state, doing) = if Meta::stopped(&dir) { ("stopped", String::new()) } else { match step {
        Step::Idle if inbox > 0 => ("working", "reading its inbox".to_string()),
        Step::Idle => ("idle", String::new()),
        Step::Ask { turn, .. } => ("working", format!("asking the model for turn {turn}")),
        Step::Run { turn, call, .. } => ("working", format!("running call {call} of turn {turn}")),
        Step::Report { turn } => ("working", format!("reporting turn {turn} to its parent")),
    } };
    let activity = journal
        .file
        .metadata()?
        .modified()?
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let failed = match last_failure(&journal)? {
        Some(why) if step == Step::Idle => text(&why),
        _ => Value::Null,
    };
    Ok(obj(vec![
        ("id", text(&meta.id)),
        ("name", text(&meta.name)),
        ("parent", text(&meta.parent)),
        ("cwd", text(&meta.cwd)),
        ("model", text(&meta.model)),
        ("served", Value::Bool(served)),
        ("state", text(state)),
        ("doing", text(&doing)),
        ("turn", Value::Number(fold.last_turn().to_string())),
        ("inbox", Value::Number(inbox.to_string())),
        ("failed", failed),
        ("activity", Value::Number(activity.to_string())),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json;
    use crate::provider::Api;

    fn meta(name: &str) -> Meta {
        Meta {
            id: session::new_id(),
            name: name.to_string(),
            description: String::new(),
            api: Api::Responses,
            model: "mock".to_string(),
            base_url: "http://127.0.0.1:9/v1".to_string(),
            stream: false,
            cwd: "/".to_string(),
            parent: String::new(),
            key_env: String::new(),
            key_file: String::new(),
        }
    }

    #[test]
    fn states_and_server() {
        let root = std::env::temp_dir().join(format!("status-test-{}", session::new_id()));
        let store = Store::new(&root).unwrap();
        let busy = meta("busy");
        store.create(&busy, b"hello").unwrap();
        let quiet = meta("quiet");
        store.create(&quiet, b"").unwrap();

        let value = status(&store, &busy, served(&store)).unwrap();
        assert_eq!(value.text_at("state"), Some("working"));
        assert_eq!(value.text_at("name"), Some("busy"));
        assert_eq!(value.get("served"), Some(&Value::Bool(false)));
        assert_eq!(value.get("failed"), Some(&Value::Null));
        assert!(value.number_at("activity").unwrap() > 0);
        let value = status(&store, &quiet, false).unwrap();
        assert_eq!(value.text_at("state"), Some("idle"));
        assert_eq!(value.number_at("turn"), Some(0));

        // A server holds the lock while it runs.
        let lock = File::create(root.join("lock")).unwrap();
        lock.try_lock().unwrap();
        assert!(served(&store));
        drop(lock);
        assert!(!served(&store));
        // The line parses back.
        assert!(json::parse(&json::write(&status(&store, &busy, true).unwrap())).is_ok());
        std::fs::remove_dir_all(&root).unwrap();
    }
}
