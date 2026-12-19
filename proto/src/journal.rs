//! The journal: records with a length, a kind and a CRC-32C, appended and synced one at a time.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;

pub const HEADER: usize = 12;
/// A record may hold at most this many bytes, so that a corrupt length can't make recovery read forever.
pub const MAX_PAYLOAD: u32 = 64 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Kind {
    Input = 1,
    Asked = 2,
    Answer = 3,
    Started = 4,
    Result = 5,
    Failed = 6,
    Reported = 7,
}

impl Kind {
    pub fn from_u32(number: u32) -> Option<Kind> {
        match number {
            1 => Some(Kind::Input),
            2 => Some(Kind::Asked),
            3 => Some(Kind::Answer),
            4 => Some(Kind::Started),
            5 => Some(Kind::Result),
            6 => Some(Kind::Failed),
            7 => Some(Kind::Reported),
            _ => None,
        }
    }
}

pub fn crc32c(state: u32, bytes: &[u8]) -> u32 {
    let mut crc = !state;
    for &byte in bytes {
        crc ^= byte as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82f6_3b78 & mask);
        }
    }
    !crc
}

pub fn check(kind: u32, payload: &[u8]) -> u32 {
    crc32c(crc32c(0, &kind.to_le_bytes()), payload)
}

pub fn encode(kind: Kind, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&(kind as u32).to_le_bytes());
    out.extend_from_slice(&check(kind as u32, payload).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

/// Where a record sits in the file. The payload starts at `offset + HEADER`.
#[derive(Clone, Copy, Debug)]
pub struct Place {
    pub kind: Kind,
    pub offset: u64,
    pub length: u32,
}

impl Place {
    pub fn payload_offset(&self) -> u64 {
        self.offset + HEADER as u64
    }
}

pub struct Journal {
    pub file: File,
    /// The end of the last record that counts.
    pub end: u64,
}

impl Journal {
    /// Opens the journal and cuts off any record that doesn't count, from a write that a crash interrupted.
    pub fn open(path: &Path) -> io::Result<Journal> {
        let file = OpenOptions::new().read(true).write(true).create(true).open(path)?;
        let mut journal = Journal { file, end: 0 };
        let mut end = 0;
        journal.scan(|place| end = place.offset + HEADER as u64 + place.length as u64)?;
        let size = journal.file.metadata()?.len();
        if size != end {
            journal.file.set_len(end)?;
            journal.file.sync_data()?;
        }
        journal.end = end;
        Ok(journal)
    }

    /// Visits every record that counts, from the start. It reads each payload once, to check it.
    pub fn scan(&mut self, mut visit: impl FnMut(Place)) -> io::Result<()> {
        let size = self.file.metadata()?.len();
        let mut offset = 0u64;
        let mut header = [0u8; HEADER];
        let mut buffer = vec![0u8; 1 << 16];
        while offset + HEADER as u64 <= size {
            self.file.read_exact_at(&mut header, offset)?;
            let length = u32::from_le_bytes(header[0..4].try_into().unwrap());
            let kind_number = u32::from_le_bytes(header[4..8].try_into().unwrap());
            let stored = u32::from_le_bytes(header[8..12].try_into().unwrap());
            let Some(kind) = Kind::from_u32(kind_number) else { break };
            if length > MAX_PAYLOAD || offset + HEADER as u64 + length as u64 > size {
                break;
            }
            let mut crc = crc32c(0, &kind_number.to_le_bytes());
            let mut done = 0u64;
            while done < length as u64 {
                let take = buffer.len().min((length as u64 - done) as usize);
                self.file.read_exact_at(&mut buffer[..take], offset + HEADER as u64 + done)?;
                crc = crc32c(crc, &buffer[..take]);
                done += take as u64;
            }
            if crc != stored {
                break;
            }
            visit(Place { kind, offset, length });
            offset += HEADER as u64 + length as u64;
        }
        Ok(())
    }

    /// Visits the records up to `end` without checking them again: `open` checked them, and this process wrote
    /// the rest. It reads only headers.
    pub fn walk(&self, mut visit: impl FnMut(Place) -> io::Result<bool>) -> io::Result<()> {
        let mut offset = 0u64;
        let mut header = [0u8; HEADER];
        while offset + HEADER as u64 <= self.end {
            self.file.read_exact_at(&mut header, offset)?;
            let length = u32::from_le_bytes(header[0..4].try_into().unwrap());
            let Some(kind) = Kind::from_u32(u32::from_le_bytes(header[4..8].try_into().unwrap())) else { break };
            if !visit(Place { kind, offset, length })? {
                break;
            }
            offset += HEADER as u64 + length as u64;
        }
        Ok(())
    }

    /// The record that starts at `offset`, if one does before `end`.
    pub fn place_at(&self, offset: u64) -> io::Result<Option<Place>> {
        if offset + HEADER as u64 > self.end {
            return Ok(None);
        }
        let mut header = [0u8; HEADER];
        self.file.read_exact_at(&mut header, offset)?;
        let length = u32::from_le_bytes(header[0..4].try_into().unwrap());
        Ok(Kind::from_u32(u32::from_le_bytes(header[4..8].try_into().unwrap())).map(|kind| Place { kind, offset, length }))
    }

    pub fn places(&mut self) -> io::Result<Vec<Place>> {
        let mut all = Vec::new();
        self.scan(|place| all.push(place))?;
        Ok(all)
    }

    pub fn payload(&self, place: &Place) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0u8; place.length as usize];
        self.file.read_exact_at(&mut bytes, place.payload_offset())?;
        Ok(bytes)
    }

    /// Appends a record and makes it durable before it returns.
    pub fn append(&mut self, kind: Kind, payload: &[u8]) -> io::Result<Place> {
        let record = encode(kind, payload);
        self.file.write_all_at(&record, self.end)?;
        self.file.sync_data()?;
        let place = Place { kind, offset: self.end, length: payload.len() as u32 };
        self.end += record.len() as u64;
        Ok(place)
    }

    /// Starts a record whose payload is written in pieces. Its header stays zero until `finish_pending`, so a
    /// crash before then leaves a record that does not count.
    pub fn pending(&self) -> Pending {
        Pending { base: self.end, written: 0 }
    }

    pub fn write_pending(&self, pending: &mut Pending, bytes: &[u8]) -> io::Result<()> {
        self.file.write_all_at(bytes, pending.base + HEADER as u64 + pending.written)?;
        pending.written += bytes.len() as u64;
        Ok(())
    }

    /// Writes bytes at a place of the pending payload that was already written, such as a count.
    pub fn patch_pending(&self, pending: &Pending, at: u64, bytes: &[u8]) -> io::Result<()> {
        self.file.write_all_at(bytes, pending.base + HEADER as u64 + at)
    }

    /// Reads back the payload to check it, syncs it, writes the header, cuts the file at the record's end, and syncs.
    pub fn finish_pending(&mut self, pending: Pending, kind: Kind, buffer: &mut [u8]) -> io::Result<Place> {
        if pending.written > MAX_PAYLOAD as u64 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "the record is too large"));
        }
        let mut crc = crc32c(0, &(kind as u32).to_le_bytes());
        let mut done = 0u64;
        while done < pending.written {
            let take = (buffer.len() as u64).min(pending.written - done) as usize;
            self.file.read_exact_at(&mut buffer[..take], pending.base + HEADER as u64 + done)?;
            crc = crc32c(crc, &buffer[..take]);
            done += take as u64;
        }
        // The payload is durable before its header exists, so a crash never leaves a header over a payload that
        // did not reach the disk.
        self.file.sync_data()?;
        let mut header = [0u8; HEADER];
        header[0..4].copy_from_slice(&(pending.written as u32).to_le_bytes());
        header[4..8].copy_from_slice(&(kind as u32).to_le_bytes());
        header[8..12].copy_from_slice(&crc.to_le_bytes());
        self.file.write_all_at(&header, pending.base)?;
        let end = pending.base + HEADER as u64 + pending.written;
        self.file.set_len(end)?;
        self.file.sync_data()?;
        self.end = end;
        Ok(Place { kind, offset: pending.base, length: pending.written as u32 })
    }

    pub fn read_all(path: &Path) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(0))?;
        file.read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// A record being written at the journal's end.
#[derive(Clone, Copy, Debug)]
pub struct Pending {
    pub base: u64,
    pub written: u64,
}

impl Pending {
    /// Forgets what was written after `mark`.
    pub fn rewind(&mut self, mark: u64) {
        self.written = mark;
    }
}

/// Little helpers to lay out payloads: a u16 length before each short field.
pub fn put_short(out: &mut Vec<u8>, field: &[u8]) {
    out.extend_from_slice(&(field.len() as u16).to_le_bytes());
    out.extend_from_slice(field);
}

pub fn put_long(out: &mut Vec<u8>, field: &[u8]) {
    out.extend_from_slice(&(field.len() as u32).to_le_bytes());
    out.extend_from_slice(field);
}

pub struct Reader<'a> {
    pub bytes: &'a [u8],
    pub at: usize,
}

impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Reader { bytes, at: 0 }
    }

    pub fn u32(&mut self) -> Option<u32> {
        let field = self.bytes.get(self.at..self.at + 4)?;
        self.at += 4;
        Some(u32::from_le_bytes(field.try_into().ok()?))
    }

    pub fn short(&mut self) -> Option<&'a [u8]> {
        let size = u16::from_le_bytes(self.bytes.get(self.at..self.at + 2)?.try_into().ok()?) as usize;
        self.at += 2;
        let field = self.bytes.get(self.at..self.at + size)?;
        self.at += size;
        Some(field)
    }

    pub fn long(&mut self) -> Option<&'a [u8]> {
        let size = self.u32()? as usize;
        let field = self.bytes.get(self.at..self.at + size)?;
        self.at += size;
        Some(field)
    }

    pub fn rest(&self) -> &'a [u8] {
        &self.bytes[self.at.min(self.bytes.len())..]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_known_value() {
        // The check value of CRC-32C.
        assert_eq!(crc32c(0, b"123456789"), 0xe306_9283);
    }

    #[test]
    fn every_cut_reads_back_a_prefix() {
        let dir = std::env::temp_dir().join(format!("journal-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("j");
        let _ = std::fs::remove_file(&path);
        let payloads: Vec<Vec<u8>> = (0..5).map(|i| vec![i as u8; i * 7 + 1]).collect();
        {
            let mut journal = Journal::open(&path).unwrap();
            for p in &payloads {
                journal.append(Kind::Input, p).unwrap();
            }
        }
        let whole = std::fs::read(&path).unwrap();
        let mut ends = vec![0usize];
        for p in &payloads {
            ends.push(ends.last().unwrap() + HEADER + p.len());
        }
        for cut in 0..=whole.len() {
            std::fs::write(&path, &whole[..cut]).unwrap();
            let mut journal = Journal::open(&path).unwrap();
            let places = journal.places().unwrap();
            let expect = ends.iter().filter(|&&e| e > 0 && e <= cut).count();
            assert_eq!(places.len(), expect, "cut at {cut}");
            for (place, p) in places.iter().zip(&payloads) {
                assert_eq!(&journal.payload(place).unwrap(), p);
            }
            assert_eq!(journal.end as usize, ends[expect]);
        }
        // A flipped byte ends the journal at the record before it.
        let mut bad = whole.clone();
        bad[ends[2] + HEADER] ^= 1;
        std::fs::write(&path, &bad).unwrap();
        assert_eq!(Journal::open(&path).unwrap().places().unwrap().len(), 2);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
