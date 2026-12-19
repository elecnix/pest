//! What a session does next, from its journal alone. This is the function that recovery runs, and the one
//! whose correctness the proofs state: it reads the records once, keeps a few numbers, and names one step.

use crate::journal::Kind;

/// What the fold needs of a record: its kind and its first numbers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Record {
    Input,
    Asked { turn: u32 },
    Answer { turn: u32, calls: u16 },
    Started { call: u16 },
    Result { call: u16 },
    Failed { turn: u32 },
    Reported { turn: u32 },
}

impl Record {
    /// Reads the record's numbers from the first bytes of its payload.
    pub fn read(kind: Kind, head: &[u8]) -> Option<Record> {
        let u32_at = |i: usize| head.get(i..i + 4).map(|b| u32::from_le_bytes(b.try_into().unwrap()));
        let u16_at = |i: usize| head.get(i..i + 2).map(|b| u16::from_le_bytes(b.try_into().unwrap()));
        Some(match kind {
            Kind::Input => Record::Input,
            Kind::Asked => Record::Asked { turn: u32_at(0)? },
            Kind::Answer => Record::Answer { turn: u32_at(0)?, calls: u16_at(4)? },
            Kind::Started => Record::Started { call: u16_at(0)? },
            Kind::Result => Record::Result { call: u16_at(0)? },
            Kind::Failed => Record::Failed { turn: u32_at(0)? },
            Kind::Reported => Record::Reported { turn: u32_at(0)? },
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Nothing to do until a message comes.
    Idle,
    /// Send the request for this turn. `again` says that its `Asked` record is already written.
    Ask { turn: u32, again: bool },
    /// Run this call of the last answer. `again` says that its `Started` record is already written.
    Run { turn: u32, call: u16, again: bool },
    /// Tell the parent session how this turn ended.
    Report { turn: u32 },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fold {
    asked: Option<u32>,
    answer: Option<(u32, u16)>,
    next_call: u16,
    started: Option<u16>,
    needs_answer: bool,
    last_turn: u32,
    unreported: Option<u32>,
}

impl Fold {
    pub fn add(&mut self, record: Record) {
        match record {
            Record::Input => self.needs_answer = true,
            Record::Asked { turn } => {
                self.asked = Some(turn);
                self.needs_answer = false;
                self.last_turn = self.last_turn.max(turn);
            }
            Record::Answer { turn, calls } => {
                self.asked = None;
                self.answer = Some((turn, calls));
                self.next_call = 0;
                self.started = None;
                self.last_turn = self.last_turn.max(turn);
                if calls == 0 {
                    self.unreported = Some(turn);
                }
            }
            Record::Started { call } => self.started = Some(call),
            Record::Result { call } => {
                self.next_call = call.saturating_add(1);
                self.started = None;
                if let Some((_, calls)) = self.answer {
                    if self.next_call >= calls {
                        self.needs_answer = true;
                    }
                }
            }
            Record::Failed { turn } => {
                self.asked = None;
                self.needs_answer = false;
                self.last_turn = self.last_turn.max(turn);
                self.unreported = Some(turn);
            }
            Record::Reported { turn } => {
                if self.unreported == Some(turn) {
                    self.unreported = None;
                }
            }
        }
    }

    /// The newest turn that the journal names.
    pub fn last_turn(&self) -> u32 {
        self.last_turn
    }

    pub fn step(&self, has_parent: bool) -> Step {
        if let Some(turn) = self.asked {
            return Step::Ask { turn, again: true };
        }
        if let Some((turn, calls)) = self.answer {
            if self.next_call < calls {
                return Step::Run { turn, call: self.next_call, again: self.started == Some(self.next_call) };
            }
        }
        if let (Some(turn), true) = (self.unreported, has_parent) {
            return Step::Report { turn };
        }
        if self.needs_answer {
            return Step::Ask { turn: self.last_turn + 1, again: false };
        }
        Step::Idle
    }

    /// Whether a new message may be read now: no request is waiting and no call is left.
    pub fn may_read_inbox(&self, has_parent: bool) -> bool {
        matches!(self.step(has_parent), Step::Idle | Step::Ask { again: false, .. })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fold(records: &[Record]) -> Step {
        let mut f = Fold::default();
        for r in records {
            f.add(*r);
        }
        f.step(true)
    }

    /// A model of one whole session, as the agent writes it. Every prefix of it is a crash point, and the step
    /// at each prefix must be the one that writes the next record.
    #[test]
    fn every_prefix_names_the_next_record() {
        use Record::*;
        let log = [
            Input,
            Asked { turn: 1 },
            Answer { turn: 1, calls: 2 },
            Started { call: 0 },
            Result { call: 0 },
            Started { call: 1 },
            Result { call: 1 },
            Asked { turn: 2 },
            Answer { turn: 2, calls: 0 },
            Reported { turn: 2 },
            Input,
            Asked { turn: 3 },
            Failed { turn: 3 },
            Reported { turn: 3 },
        ];
        let expected = [
            Step::Idle,
            Step::Ask { turn: 1, again: false },
            Step::Ask { turn: 1, again: true },
            Step::Run { turn: 1, call: 0, again: false },
            Step::Run { turn: 1, call: 0, again: true },
            Step::Run { turn: 1, call: 1, again: false },
            Step::Run { turn: 1, call: 1, again: true },
            Step::Ask { turn: 2, again: false },
            Step::Ask { turn: 2, again: true },
            Step::Report { turn: 2 },
            Step::Idle,
            Step::Ask { turn: 3, again: false },
            Step::Ask { turn: 3, again: true },
            Step::Report { turn: 3 },
            Step::Idle,
        ];
        for n in 0..=log.len() {
            assert_eq!(fold(&log[..n]), expected[n], "after {n} records");
        }
    }

    #[test]
    fn a_session_without_parent_never_reports() {
        let mut f = Fold::default();
        f.add(Record::Input);
        f.add(Record::Asked { turn: 1 });
        f.add(Record::Answer { turn: 1, calls: 0 });
        assert_eq!(f.step(false), Step::Idle);
    }

    #[test]
    fn messages_wait_for_calls() {
        let mut f = Fold::default();
        f.add(Record::Input);
        f.add(Record::Asked { turn: 1 });
        f.add(Record::Answer { turn: 1, calls: 1 });
        assert!(!f.may_read_inbox(false));
        f.add(Record::Started { call: 0 });
        assert!(!f.may_read_inbox(false));
        f.add(Record::Result { call: 0 });
        assert!(f.may_read_inbox(false));
    }
}
