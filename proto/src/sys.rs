//! The Linux calls that Rust's std doesn't offer: epoll, eventfd, inotify and a non-blocking connect.

use std::io;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};

#[repr(C, packed)]
#[derive(Clone, Copy)]
pub struct EpollEvent {
    pub events: u32,
    pub data: u64,
}

#[repr(C)]
struct SockaddrIn {
    family: u16,
    port: u16,
    addr: u32,
    zero: [u8; 8],
}

unsafe extern "C" {
    fn epoll_create1(flags: i32) -> i32;
    fn epoll_ctl(epfd: i32, op: i32, fd: i32, event: *mut EpollEvent) -> i32;
    fn epoll_wait(epfd: i32, events: *mut EpollEvent, max: i32, timeout: i32) -> i32;
    fn eventfd(initval: u32, flags: i32) -> i32;
    fn inotify_init1(flags: i32) -> i32;
    fn inotify_add_watch(fd: i32, path: *const u8, mask: u32) -> i32;
    fn socket(domain: i32, kind: i32, protocol: i32) -> i32;
    fn connect(fd: i32, addr: *const SockaddrIn, len: u32) -> i32;
    fn getsockopt(fd: i32, level: i32, name: i32, value: *mut i32, len: *mut u32) -> i32;
    fn read(fd: i32, buffer: *mut u8, count: usize) -> isize;
    fn write(fd: i32, buffer: *const u8, count: usize) -> isize;
    fn setrlimit(resource: i32, limit: *const [u64; 2]) -> i32;
    fn getrlimit(resource: i32, limit: *mut [u64; 2]) -> i32;
    fn signal(number: i32, handler: usize) -> usize;
}

/// Gives SIGPIPE its default action, which ends the process.
pub fn default_sigpipe() {
    const SIGPIPE: i32 = 13;
    const SIG_DFL: usize = 0;
    unsafe { signal(SIGPIPE, SIG_DFL) };
}

pub const EPOLLIN: u32 = 1;
pub const EPOLLOUT: u32 = 4;
pub const EPOLLERR: u32 = 8;
pub const EPOLLHUP: u32 = 16;
const EPOLL_CTL_ADD: i32 = 1;
const EPOLL_CTL_DEL: i32 = 2;
const EPOLL_CTL_MOD: i32 = 3;
const CLOEXEC: i32 = 0o2000000;
const NONBLOCK: i32 = 0o4000;

pub const IN_ATTRIB: u32 = 0x4;
pub const IN_CLOSE_WRITE: u32 = 0x8;
pub const IN_MOVED_TO: u32 = 0x80;
pub const IN_CREATE: u32 = 0x100;
pub const IN_MODIFY: u32 = 0x2;

fn check(result: i32) -> io::Result<i32> {
    if result < 0 { Err(io::Error::last_os_error()) } else { Ok(result) }
}

pub struct Epoll(OwnedFd);

impl Epoll {
    pub fn new() -> io::Result<Epoll> {
        let fd = check(unsafe { epoll_create1(CLOEXEC) })?;
        Ok(Epoll(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    fn ctl(&self, op: i32, fd: RawFd, events: u32, data: u64) -> io::Result<()> {
        let mut event = EpollEvent { events, data };
        check(unsafe { epoll_ctl(raw(&self.0), op, fd, &mut event) }).map(|_| ())
    }

    pub fn add(&self, fd: RawFd, events: u32, data: u64) -> io::Result<()> {
        self.ctl(EPOLL_CTL_ADD, fd, events, data)
    }

    pub fn modify(&self, fd: RawFd, events: u32, data: u64) -> io::Result<()> {
        self.ctl(EPOLL_CTL_MOD, fd, events, data)
    }

    pub fn remove(&self, fd: RawFd) {
        let _ = self.ctl(EPOLL_CTL_DEL, fd, 0, 0);
    }

    pub fn wait(&self, events: &mut [EpollEvent], timeout_ms: i32) -> io::Result<usize> {
        loop {
            let n = unsafe { epoll_wait(raw(&self.0), events.as_mut_ptr(), events.len() as i32, timeout_ms) };
            if n >= 0 {
                return Ok(n as usize);
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }
}

fn raw(fd: &OwnedFd) -> RawFd {
    use std::os::fd::AsRawFd;
    fd.as_raw_fd()
}

/// A counter that wakes an epoll loop.
pub struct Bell(OwnedFd);

impl Bell {
    pub fn new() -> io::Result<Bell> {
        let fd = check(unsafe { eventfd(0, CLOEXEC | NONBLOCK) })?;
        Ok(Bell(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    pub fn fd(&self) -> RawFd {
        raw(&self.0)
    }

    pub fn ring(&self) {
        let one = 1u64.to_ne_bytes();
        unsafe { write(self.fd(), one.as_ptr(), 8) };
    }

    pub fn clear(&self) {
        let mut buffer = [0u8; 8];
        unsafe { read(self.fd(), buffer.as_mut_ptr(), 8) };
    }
}

pub struct Inotify(OwnedFd);

impl Inotify {
    pub fn new(blocking: bool) -> io::Result<Inotify> {
        let flags = if blocking { CLOEXEC } else { CLOEXEC | NONBLOCK };
        let fd = check(unsafe { inotify_init1(flags) })?;
        Ok(Inotify(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    pub fn fd(&self) -> RawFd {
        raw(&self.0)
    }

    pub fn watch(&self, path: &std::path::Path, mask: u32) -> io::Result<()> {
        use std::os::unix::ffi::OsStrExt;
        let mut bytes = path.as_os_str().as_bytes().to_vec();
        bytes.push(0);
        check(unsafe { inotify_add_watch(self.fd(), bytes.as_ptr(), mask) }).map(|_| ())
    }

    /// Reads the waiting events, and gives the name in each.
    pub fn read_names(&self, names: &mut dyn FnMut(&[u8])) -> io::Result<bool> {
        let mut buffer = [0u8; 4096];
        let n = unsafe { read(self.fd(), buffer.as_mut_ptr(), buffer.len()) };
        if n < 0 {
            let error = io::Error::last_os_error();
            return if error.kind() == io::ErrorKind::WouldBlock { Ok(false) } else { Err(error) };
        }
        let mut at = 0usize;
        while at + 16 <= n as usize {
            let len = u32::from_ne_bytes(buffer[at + 12..at + 16].try_into().unwrap()) as usize;
            let name = &buffer[at + 16..at + 16 + len];
            let end = name.iter().position(|&b| b == 0).unwrap_or(len);
            names(&name[..end]);
            at += 16 + len;
        }
        Ok(true)
    }
}

/// Starts a TCP connection to an IPv4 address without waiting for it.
pub fn connect_start(addr: [u8; 4], port: u16) -> io::Result<OwnedFd> {
    const AF_INET: i32 = 2;
    const SOCK_STREAM: i32 = 1;
    let fd = check(unsafe { socket(AF_INET, SOCK_STREAM | CLOEXEC | NONBLOCK, 0) })?;
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    let address = SockaddrIn { family: AF_INET as u16, port: port.to_be(), addr: u32::from_ne_bytes(addr), zero: [0; 8] };
    let result = unsafe { connect(fd, &address, std::mem::size_of::<SockaddrIn>() as u32) };
    if result < 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(115) {
            return Err(error);
        }
    }
    Ok(owned)
}

/// The result of a connect that was waiting.
pub fn connect_result(fd: RawFd) -> io::Result<()> {
    const SOL_SOCKET: i32 = 1;
    const SO_ERROR: i32 = 4;
    let mut value = 0i32;
    let mut len = 4u32;
    check(unsafe { getsockopt(fd, SOL_SOCKET, SO_ERROR, &mut value, &mut len) })?;
    if value == 0 { Ok(()) } else { Err(io::Error::from_raw_os_error(value)) }
}

pub fn read_fd(fd: RawFd, buffer: &mut [u8]) -> io::Result<usize> {
    let n = unsafe { read(fd, buffer.as_mut_ptr(), buffer.len()) };
    if n < 0 { Err(io::Error::last_os_error()) } else { Ok(n as usize) }
}

pub fn write_fd(fd: RawFd, bytes: &[u8]) -> io::Result<usize> {
    let n = unsafe { write(fd, bytes.as_ptr(), bytes.len()) };
    if n < 0 { Err(io::Error::last_os_error()) } else { Ok(n as usize) }
}

/// Raises the limit on open descriptors to its hard limit, since each session in flight holds three.
pub fn raise_file_limit() -> u64 {
    const RLIMIT_NOFILE: i32 = 7;
    let mut limit = [0u64; 2];
    unsafe {
        getrlimit(RLIMIT_NOFILE, &mut limit);
        limit[0] = limit[1];
        setrlimit(RLIMIT_NOFILE, &limit);
    }
    limit[0]
}
