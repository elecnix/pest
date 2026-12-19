//! Bash calls as transient systemd units. One bus connection serves the whole process: shards send on it,
//! and one thread reads every reply and signal, and tells a shard when its unit has finished.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};

use crate::dbus::{self, Bus, Message, Reader, State, Unit, MANAGER, MANAGER_PATH, SYSTEMD};

/// What a shard is told when a unit ends.
pub struct Done {
    pub session: String,
    pub turn: u32,
    pub call: u16,
    pub unit: String,
    pub status: String,
}

#[derive(Clone)]
struct Watch {
    shard: usize,
    session: String,
    turn: u32,
    call: u16,
    /// The unit was started by a call that hasn't answered yet: an "inactive" state is from before the start.
    starting: bool,
    /// Asked for in a later call, if the unit does not exist.
    start: Option<Arc<StartRequest>>,
}

struct StartRequest {
    command: Vec<u8>,
    directory: String,
    output: String,
    timeout_seconds: u64,
}

enum Expect {
    Start { unit: String },
    /// The Unit interface's properties, to see whether it ended.
    UnitState { unit: String },
    /// The Service interface's properties, for the exit code.
    ServiceState { unit: String, state: State },
    Ignore,
}

pub struct Units {
    bus: Mutex<Bus>,
    expect: Mutex<HashMap<u32, Expect>>,
    watches: Mutex<HashMap<String, Watch>>,
    deliver: Box<dyn Fn(usize, Done) + Send + Sync>,
    environment: Vec<String>,
}

pub fn unit_name(session: &str, turn: u32, call: u16) -> String {
    format!("rattle-agent-{session}-{turn}-{call}.service")
}

impl Units {
    pub fn start(deliver: Box<dyn Fn(usize, Done) + Send + Sync>) -> io::Result<Arc<Units>> {
        let mut bus = Bus::session()?;
        let mut reader = bus.reader()?;
        // Signals for units are sent only to subscribers that match them.
        let rule = "type='signal',sender='org.freedesktop.systemd1',interface='org.freedesktop.DBus.Properties',member='PropertiesChanged',path_namespace='/org/freedesktop/systemd1/unit'";
        dbus::simple_call_to(&mut bus, "org.freedesktop.DBus", "/org/freedesktop/DBus", "org.freedesktop.DBus", "AddMatch", "s", &[rule])?;
        dbus::simple_call(&mut bus, MANAGER_PATH, MANAGER, "Subscribe", "", &[])?;
        let environment = ["PATH", "HOME", "LANG", "USER", "TERM"]
            .iter()
            .filter_map(|k| std::env::var(k).ok().map(|v| format!("{k}={v}")))
            .collect();
        let units = Arc::new(Units { bus: Mutex::new(bus), expect: Mutex::new(HashMap::new()), watches: Mutex::new(HashMap::new()), deliver, environment });
        let reading = units.clone();
        std::thread::Builder::new()
            .name("units".into())
            .spawn(move || loop {
                match reader.next() {
                    Ok(message) => reading.on_message(message),
                    Err(e) => {
                        eprintln!("rattle-agent: the bus failed: {e}");
                        std::process::exit(70);
                    }
                }
            })?;
        Ok(units)
    }

    fn send(&self, expect: Expect, call: impl FnOnce(&mut Bus) -> io::Result<u32>) -> io::Result<()> {
        // The serial is recorded before the bus can answer, under the same lock order everywhere.
        let mut bus = self.bus.lock().unwrap();
        let mut table = self.expect.lock().unwrap();
        let serial = call(&mut bus)?;
        table.insert(serial, expect);
        Ok(())
    }

    fn ask_state(&self, unit: &str) -> io::Result<()> {
        self.send(Expect::UnitState { unit: unit.to_string() }, |bus| dbus::get_all(bus, unit, "org.freedesktop.systemd1.Unit"))
    }

    fn start_unit(&self, unit: &str, request: &StartRequest) -> io::Result<()> {
        let spec = Unit { name: unit, command: &request.command, directory: &request.directory, output: &request.output, timeout_seconds: request.timeout_seconds, environment: &self.environment };
        self.send(Expect::Start { unit: unit.to_string() }, |bus| dbus::start_transient(bus, &spec))
    }

    /// Runs a command for a call, or, if `resume`, finds the unit that an earlier process started for it, and
    /// starts it only if there is none. Either way, the shard hears when it ends.
    pub fn run(&self, shard: usize, session: &str, turn: u32, call: u16, command: Vec<u8>, directory: String, output: String, timeout_seconds: u64, resume: bool) -> io::Result<()> {
        let unit = unit_name(session, turn, call);
        let request = Arc::new(StartRequest { command, directory, output, timeout_seconds });
        let watch = Watch { shard, session: session.to_string(), turn, call, starting: !resume, start: if resume { Some(request.clone()) } else { None } };
        self.watches.lock().unwrap().insert(unit.clone(), watch);
        if resume {
            self.ask_state(&unit)
        } else {
            self.start_unit(&unit, &request)
        }
    }

    /// Removes a unit whose result is in the journal.
    pub fn collect(&self, unit: &str) {
        let _ = self.send(Expect::Ignore, |bus| dbus::simple_call(bus, MANAGER_PATH, MANAGER, "StopUnit", "ss", &[unit, "replace"]));
        let _ = self.send(Expect::Ignore, |bus| dbus::simple_call(bus, MANAGER_PATH, MANAGER, "ResetFailedUnit", "s", &[unit]));
    }

    fn on_message(&self, message: Message) {
        match message.kind {
            4 => {
                if message.member != "PropertiesChanged" {
                    return;
                }
                let unit = self.watches.lock().unwrap().keys().find(|u| dbus::unit_path(u) == message.path).cloned();
                if let Some(unit) = unit {
                    let _ = self.ask_state(&unit);
                }
            }
            2 | 3 => {
                let Some(expect) = self.expect.lock().unwrap().remove(&message.reply_serial) else { return };
                self.on_reply(expect, message);
            }
            _ => {}
        }
    }

    fn on_reply(&self, expect: Expect, message: Message) {
        let failed = message.kind == 3;
        match expect {
            Expect::Ignore => {}
            Expect::Start { unit } => {
                if failed && !message.error.ends_with("UnitExists") {
                    let why = dbus::first_string(&message).unwrap_or(message.error.clone());
                    self.finish(&unit, format!("[the command could not start: {why}]"));
                    return;
                }
                if let Some(w) = self.watches.lock().unwrap().get_mut(&unit) {
                    w.starting = false;
                }
                let _ = self.ask_state(&unit);
            }
            Expect::UnitState { unit } => {
                let mut state = State::default();
                if !failed {
                    let mut r = Reader { bytes: &message.body, at: 0 };
                    let _ = dbus::read_properties(&mut r, &mut state);
                }
                let loaded = !failed && state.load != "not-found" && state.load != "";
                let watch = self.watches.lock().unwrap().get(&unit).cloned();
                let Some(watch) = watch else { return };
                if !loaded {
                    // No unit by that name: the earlier process stopped before it started one.
                    if let Some(request) = watch.start.clone() {
                        if let Some(w) = self.watches.lock().unwrap().get_mut(&unit) {
                            w.start = None;
                            w.starting = true;
                        }
                        let _ = std::fs::write(&request.output, b"");
                        let _ = self.start_unit(&unit, &request);
                    }
                    return;
                }
                if state.is_finished() {
                    let _ = self.send(Expect::ServiceState { unit: unit.clone(), state }, |bus| dbus::get_all(bus, &unit, "org.freedesktop.systemd1.Service"));
                }
            }
            Expect::ServiceState { unit, mut state } => {
                if !failed {
                    let mut r = Reader { bytes: &message.body, at: 0 };
                    let _ = dbus::read_properties(&mut r, &mut state);
                }
                let status = match (state.result.as_str(), state.code_kind, state.exit_code) {
                    ("timeout", _, _) => "[stopped: the command ran past its timeout]".to_string(),
                    (_, Some(1), Some(code)) => format!("[exit code {code}]"),
                    (_, Some(2 | 3), Some(signal)) => format!("[killed by signal {signal}]"),
                    (result, _, _) => format!("[ended: {result}]"),
                };
                self.finish(&unit, status);
            }
        }
    }

    fn finish(&self, unit: &str, status: String) {
        let Some(watch) = self.watches.lock().unwrap().remove(unit) else { return };
        (self.deliver)(watch.shard, Done { session: watch.session, turn: watch.turn, call: watch.call, unit: unit.to_string(), status });
    }
}

#[allow(dead_code)]
fn _uses(_: &str) -> &str {
    SYSTEMD
}
