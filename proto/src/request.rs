//! A request body as a walk over the journal. The cursor is a few numbers: it never lists the parts.

use std::io;
use std::os::unix::fs::FileExt;

use crate::journal::{Journal, Kind, Place, HEADER};
use crate::provider::{Api, GROUP_END, GROUP_START, SUFFIX};

/// One piece of the body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Piece {
    /// Bytes of the session's `prefix` file.
    Prefix { length: u64 },
    Fixed(&'static [u8]),
    /// Bytes of the journal.
    Range { offset: u64, length: u64 },
}

impl Piece {
    pub fn length(&self) -> u64 {
        match self {
            Piece::Prefix { length } => *length,
            Piece::Fixed(b) => b.len() as u64,
            Piece::Range { length, .. } => *length,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Cursor {
    api: Api,
    prefix: u64,
    started: bool,
    /// The next record to read.
    offset: u64,
    /// Whether an element of the top list was written, and whether one of the open group was.
    wrote_top: bool,
    in_group: bool,
    wrote_in_group: bool,
    /// Pieces decided but not yet given, at most three.
    queue: [Option<Piece>; 3],
    done: bool,
}

/// Where a record's items start in its payload, if it has any.
pub fn items_start(journal: &Journal, place: &Place) -> io::Result<Option<u64>> {
    let mut head = [0u8; 4];
    let read = |head: &mut [u8]| journal.file.read_exact_at(head, place.payload_offset());
    let start = match place.kind {
        Kind::Input => {
            read(&mut head[..2])?;
            2 + u16::from_le_bytes([head[0], head[1]]) as u64
        }
        Kind::Answer => 6,
        Kind::Result => {
            read(&mut head)?;
            4 + u16::from_le_bytes([head[2], head[3]]) as u64
        }
        _ => return Ok(None),
    };
    Ok(if start < place.length as u64 { Some(start) } else { None })
}

impl Cursor {
    pub fn new(api: Api, prefix: u64) -> Cursor {
        Cursor { api, prefix, started: false, offset: 0, wrote_top: false, in_group: false, wrote_in_group: false, queue: [None; 3], done: false }
    }

    fn push(&mut self, piece: Piece) {
        for slot in self.queue.iter_mut() {
            if slot.is_none() {
                *slot = Some(piece);
                return;
            }
        }
        unreachable!("the queue holds three pieces")
    }

    fn pop(&mut self) -> Option<Piece> {
        let first = self.queue[0].take();
        self.queue.rotate_left(1);
        first
    }

    /// The next piece, or `None` at the body's end.
    pub fn next(&mut self, journal: &Journal) -> io::Result<Option<Piece>> {
        loop {
            if let Some(piece) = self.pop() {
                return Ok(Some(piece));
            }
            if self.done {
                return Ok(None);
            }
            if !self.started {
                self.started = true;
                return Ok(Some(Piece::Prefix { length: self.prefix }));
            }
            let Some(place) = journal.place_at(self.offset)? else {
                if self.in_group {
                    self.push(Piece::Fixed(GROUP_END));
                    self.in_group = false;
                }
                self.push(Piece::Fixed(SUFFIX));
                self.done = true;
                continue;
            };
            self.offset += HEADER as u64 + place.length as u64;
            let Some(start) = items_start(journal, &place)? else { continue };
            let range = Piece::Range { offset: place.payload_offset() + start, length: place.length as u64 - start };
            let grouped = self.api == Api::Messages && place.kind == Kind::Result;
            if grouped {
                if !self.in_group {
                    if self.wrote_top {
                        self.push(Piece::Fixed(b","));
                    }
                    self.push(Piece::Fixed(GROUP_START));
                    self.in_group = true;
                    self.wrote_in_group = false;
                    self.wrote_top = true;
                } else if self.wrote_in_group {
                    self.push(Piece::Fixed(b","));
                }
                self.wrote_in_group = true;
            } else {
                if self.in_group {
                    self.push(Piece::Fixed(GROUP_END));
                    self.in_group = false;
                }
                if self.wrote_top {
                    self.push(Piece::Fixed(b","));
                }
                self.wrote_top = true;
            }
            self.push(range);
        }
    }
}

/// The body's length, from a walk of its own.
pub fn body_length(journal: &Journal, api: Api, prefix: u64) -> io::Result<u64> {
    let mut cursor = Cursor::new(api, prefix);
    let mut total = 0;
    while let Some(piece) = cursor.next(journal)? {
        total += piece.length();
    }
    Ok(total)
}
