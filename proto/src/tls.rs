//! TLS for `https://` model servers. rustls makes the handshake on the non-blocking socket, then the kernel
//! takes over the session's keys (kTLS). From then on the socket encrypts what `write` and `sendfile` give it, so
//! a request's body still goes from the journal to the network without passing through the agent.

use std::io;
use std::os::fd::RawFd;
use std::sync::{Arc, OnceLock};

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, ConnectionTrafficSecrets, ProtocolVersion, RootCertStore};

use crate::sys;

const SOL_TCP: i32 = 6;
const TCP_ULP: i32 = 31;
const SOL_TLS: i32 = 282;
const TLS_TX: i32 = 1;
const TLS_RX: i32 = 2;
const TLS_GET_RECORD_TYPE: i32 = 2;
const AES_GCM_128: u16 = 51;
const AES_GCM_256: u16 = 52;
const CHACHA20_POLY1305: u16 = 54;
const APPLICATION_DATA: u8 = 23;
const ALERT: u8 = 21;
const HANDSHAKE: u8 = 22;

#[repr(C)]
struct Iovec {
    base: *mut u8,
    len: usize,
}

#[repr(C)]
struct Msghdr {
    name: *mut u8,
    name_len: u32,
    iov: *mut Iovec,
    iov_len: usize,
    control: *mut u8,
    control_len: usize,
    flags: i32,
}

unsafe extern "C" {
    fn setsockopt(fd: i32, level: i32, name: i32, value: *const u8, len: u32) -> i32;
    fn recvmsg(fd: i32, message: *mut Msghdr, flags: i32) -> isize;
    fn socket(domain: i32, kind: i32, protocol: i32) -> i32;
    fn close(fd: i32) -> i32;
}

const AF_INET: i32 = 2;
const SOCK_STREAM: i32 = 1;
const ENOENT: i32 = 2;

/// What the agent says when the kernel has no `tls` module loaded. The kernel loads a TCP upper layer on demand
/// only for a process that holds CAP_NET_ADMIN, so an agent that runs as its user finds the module only when the
/// machine loaded it already.
const KERNEL_TLS_MISSING: &str = "the kernel's tls module is not loaded, and the agent sends HTTPS through kernel TLS. Load it with `sudo modprobe tls`, and at every boot with `echo tls | sudo tee /etc/modules-load.d/tls.conf`";

/// The error of the `TCP_ULP` option: a missing module names the commands that load it.
fn ulp_error(error: io::Error) -> io::Error {
    if error.raw_os_error() == Some(ENOENT) { io::Error::other(KERNEL_TLS_MISSING) } else { error }
}

/// Whether the kernel can take a TLS session. It asks for the `tls` upper layer on a socket that has no
/// connection: a missing module answers ENOENT before the kernel looks at the socket's state, and a loaded one
/// answers that the socket is not connected.
pub fn kernel_ready() -> io::Result<()> {
    let fd = unsafe { socket(AF_INET, SOCK_STREAM, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let result = unsafe { setsockopt(fd, SOL_TCP, TCP_ULP, b"tls".as_ptr(), 3) };
    let error = io::Error::last_os_error();
    unsafe { close(fd) };
    if result < 0 && error.raw_os_error() == Some(ENOENT) { Err(ulp_error(error)) } else { Ok(()) }
}

/// The configuration that every connection shares: the Mozilla roots, and the certificates of
/// `RATTLE_AGENT_CA_FILE` when it names a PEM file.
pub fn config() -> io::Result<Arc<ClientConfig>> {
    static CONFIG: OnceLock<Result<Arc<ClientConfig>, String>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let mut roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            if let Some(path) = std::env::var_os("RATTLE_AGENT_CA_FILE") {
                use rustls::pki_types::pem::PemObject;
                let certificates = rustls::pki_types::CertificateDer::pem_file_iter(&path).map_err(|e| format!("{}: {e}", path.display()))?;
                for certificate in certificates {
                    roots.add(certificate.map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
                }
            }
            Ok(build(roots))
        })
        .clone()
        .map_err(io::Error::other)
}

/// A client configuration whose keys the kernel can take over.
pub fn build(roots: RootCertStore) -> Arc<ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("aws-lc-rs supports TLS 1.2 and 1.3")
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config.enable_secret_extraction = true;
    Arc::new(config)
}

/// What the handshake waits for.
#[derive(Debug, PartialEq, Eq)]
pub enum Wait {
    Read,
    Write,
    /// The handshake is over, and the kernel holds the keys.
    Done,
}

/// A handshake under way. It holds rustls's buffers, which it gives back when the kernel takes the keys.
pub struct Handshake {
    connection: ClientConnection,
}

struct Socket(RawFd);

impl io::Read for Socket {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        sys::read_fd(self.0, buffer)
    }
}

impl io::Write for Socket {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        sys::write_fd(self.0, bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Handshake {
    pub fn new(config: Arc<ClientConfig>, host: &str) -> io::Result<Handshake> {
        let name = ServerName::try_from(host.to_string()).map_err(|e| io::Error::other(format!("{host}: {e}")))?;
        let connection = ClientConnection::new(config, name).map_err(io::Error::other)?;
        Ok(Handshake { connection })
    }

    /// Moves the handshake on as far as the socket lets it.
    pub fn step(&mut self, fd: RawFd) -> io::Result<Wait> {
        let mut socket = Socket(fd);
        loop {
            if self.connection.wants_write() {
                match self.connection.write_tls(&mut socket) {
                    Ok(_) => continue,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(Wait::Write),
                    Err(e) => return Err(e),
                }
            }
            if !self.connection.is_handshaking() {
                return Ok(Wait::Done);
            }
            // The server sends nothing after its last handshake message until the client's Finished arrives,
            // so this never reads a record that the kernel should see instead.
            match self.connection.read_tls(&mut socket) {
                Ok(0) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the server closed the connection during the handshake")),
                Ok(_) => {
                    self.connection.process_new_packets().map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(Wait::Read),
                Err(e) => return Err(e),
            }
        }
    }

    /// Gives the session's keys to the kernel, once `step` said `Done`.
    pub fn into_kernel(self, fd: RawFd) -> io::Result<()> {
        let version = match self.connection.protocol_version() {
            Some(ProtocolVersion::TLSv1_3) => 0x0304u16,
            Some(ProtocolVersion::TLSv1_2) => 0x0303u16,
            other => return Err(io::Error::other(format!("the kernel cannot take TLS version {other:?}"))),
        };
        let secrets = self.connection.dangerous_extract_secrets().map_err(io::Error::other)?;
        check(unsafe { setsockopt(fd, SOL_TCP, TCP_ULP, b"tls".as_ptr(), 3) }).map_err(ulp_error)?;
        let tx = crypto_info(version, secrets.tx.0, &secrets.tx.1)?;
        check(unsafe { setsockopt(fd, SOL_TLS, TLS_TX, tx.as_ptr(), tx.len() as u32) })?;
        let rx = crypto_info(version, secrets.rx.0, &secrets.rx.1)?;
        check(unsafe { setsockopt(fd, SOL_TLS, TLS_RX, rx.as_ptr(), rx.len() as u32) })?;
        Ok(())
    }
}

fn check(result: i32) -> io::Result<()> {
    if result < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
}

/// The kernel's `tls12_crypto_info_*` structure for one direction.
fn crypto_info(version: u16, sequence: u64, secrets: &ConnectionTrafficSecrets) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(56);
    out.extend_from_slice(&version.to_ne_bytes());
    match secrets {
        ConnectionTrafficSecrets::Aes128Gcm { key, iv } | ConnectionTrafficSecrets::Aes256Gcm { key, iv } => {
            let kind = if key.as_ref().len() == 16 { AES_GCM_128 } else { AES_GCM_256 };
            out.extend_from_slice(&kind.to_ne_bytes());
            // The first 4 bytes of the nonce are the salt, and the other 8 are the IV.
            out.extend_from_slice(&iv.as_ref()[4..]);
            out.extend_from_slice(key.as_ref());
            out.extend_from_slice(&iv.as_ref()[..4]);
        }
        ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => {
            out.extend_from_slice(&CHACHA20_POLY1305.to_ne_bytes());
            out.extend_from_slice(iv.as_ref());
            out.extend_from_slice(key.as_ref());
        }
        _ => return Err(io::Error::other("the kernel cannot take this cipher")),
    }
    out.extend_from_slice(&sequence.to_be_bytes());
    Ok(out)
}

/// Reads application data from a socket whose keys the kernel holds. A session ticket is skipped, and the
/// server's close_notify reads as the end of the stream.
pub fn read(fd: RawFd, buffer: &mut [u8]) -> io::Result<usize> {
    loop {
        let mut control = [0u64; 8];
        let mut iov = Iovec { base: buffer.as_mut_ptr(), len: buffer.len() };
        let mut message = Msghdr {
            name: std::ptr::null_mut(),
            name_len: 0,
            iov: &mut iov,
            iov_len: 1,
            control: control.as_mut_ptr() as *mut u8,
            control_len: std::mem::size_of_val(&control),
            flags: 0,
        };
        let n = unsafe { recvmsg(fd, &mut message, 0) };
        if n < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        let n = n as usize;
        let kind = record_type(&control, message.control_len).unwrap_or(APPLICATION_DATA);
        match kind {
            APPLICATION_DATA => return Ok(n),
            HANDSHAKE => continue,
            ALERT if n >= 2 && buffer[1] == 0 => return Ok(0),
            ALERT => return Err(io::Error::new(io::ErrorKind::ConnectionAborted, format!("TLS alert {}", if n >= 2 { buffer[1] } else { 0 }))),
            other => return Err(io::Error::new(io::ErrorKind::InvalidData, format!("TLS record of type {other}"))),
        }
    }
}

/// The record type in the control message that the kernel attaches to a record other than application data.
fn record_type(control: &[u64; 8], length: usize) -> Option<u8> {
    let bytes: &[u8] = unsafe { std::slice::from_raw_parts(control.as_ptr() as *const u8, std::mem::size_of_val(control)) };
    let mut at = 0;
    while at + 16 <= length.min(bytes.len()) {
        let len = usize::from_ne_bytes(bytes[at..at + 8].try_into().unwrap());
        let level = i32::from_ne_bytes(bytes[at + 8..at + 12].try_into().unwrap());
        let kind = i32::from_ne_bytes(bytes[at + 12..at + 16].try_into().unwrap());
        if len < 16 {
            return None;
        }
        if level == SOL_TLS && kind == TLS_GET_RECORD_TYPE && at + 16 < bytes.len() {
            return Some(bytes[at + 16]);
        }
        at += (len + 7) & !7;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sys::{Epoll, EpollEvent, EPOLLIN, EPOLLOUT};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::os::fd::AsRawFd;

    #[test]
    fn a_missing_module_names_its_fix() {
        let said = ulp_error(io::Error::from_raw_os_error(2)).to_string();
        assert!(said.contains("sudo modprobe tls"), "{said}");
        assert!(said.contains("/etc/modules-load.d/tls.conf"), "{said}");
        // Any other refusal keeps its own words.
        assert_eq!(ulp_error(io::Error::from_raw_os_error(107)).raw_os_error(), Some(107));
    }

    #[test]
    fn the_probe_finds_the_module_this_machine_loaded() {
        // The kTLS tests below need the module too, so a machine that runs them has it.
        kernel_ready().unwrap();
    }

    fn server(version: &'static rustls::SupportedProtocolVersion) -> (u16, RootCertStore, std::thread::JoinHandle<Vec<u8>>) {
        let key = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(key.cert.der().clone()).unwrap();
        let chain = vec![key.cert.der().clone()];
        let private = rustls::pki_types::PrivateKeyDer::Pkcs8(key.key_pair.serialize_der().into());
        let config = rustls::ServerConfig::builder_with_protocol_versions(&[version]).with_no_client_auth().with_single_cert(chain, private).unwrap();
        let config = Arc::new(config);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || {
            let (tcp, _) = listener.accept().unwrap();
            let mut connection = rustls::ServerConnection::new(config).unwrap();
            let mut tcp = tcp;
            let mut stream = rustls::Stream::new(&mut connection, &mut tcp);
            let mut got = Vec::new();
            let mut buffer = [0u8; 4096];
            while !got.ends_with(b"END") {
                let n = stream.read(&mut buffer).unwrap();
                assert!(n > 0);
                got.extend_from_slice(&buffer[..n]);
            }
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok").unwrap();
            stream.conn.send_close_notify();
            stream.flush().unwrap();
            got
        });
        (port, roots, handle)
    }

    fn round_trip(version: &'static rustls::SupportedProtocolVersion) {
        let (port, roots, handle) = server(version);
        let fd = sys::connect_start([127, 0, 0, 1], port).unwrap();
        let epoll = Epoll::new().unwrap();
        epoll.add(fd.as_raw_fd(), EPOLLOUT, 0).unwrap();
        let mut events = vec![EpollEvent { events: 0, data: 0 }; 4];
        epoll.wait(&mut events, 5000).unwrap();
        sys::connect_result(fd.as_raw_fd()).unwrap();
        let mut handshake = Handshake::new(build(roots), "localhost").unwrap();
        loop {
            match handshake.step(fd.as_raw_fd()).unwrap() {
                Wait::Done => break,
                Wait::Read => epoll.modify(fd.as_raw_fd(), EPOLLIN, 0).unwrap(),
                Wait::Write => epoll.modify(fd.as_raw_fd(), EPOLLOUT, 0).unwrap(),
            }
            assert!(epoll.wait(&mut events, 5000).unwrap() > 0);
        }
        handshake.into_kernel(fd.as_raw_fd()).unwrap();

        // The body leaves the file through sendfile, and the kernel encrypts it.
        let dir = std::env::temp_dir().join(format!("tls-test-{}-{port}", std::process::id()));
        std::fs::write(&dir, b"body from the file END").unwrap();
        let file = std::fs::File::open(&dir).unwrap();
        let mut sent = 0u64;
        while sent < 22 {
            sent += crate::http::send_range(fd.as_raw_fd(), file.as_raw_fd(), sent, 22 - sent).unwrap();
        }
        std::fs::remove_file(&dir).unwrap();

        epoll.modify(fd.as_raw_fd(), EPOLLIN, 0).unwrap();
        let mut answer = Vec::new();
        let mut buffer = [0u8; 4096];
        loop {
            match read(fd.as_raw_fd(), &mut buffer) {
                Ok(0) => break,
                Ok(n) => answer.extend_from_slice(&buffer[..n]),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    assert!(epoll.wait(&mut events, 5000).unwrap() > 0);
                }
                Err(e) => panic!("read: {e}"),
            }
        }
        assert_eq!(handle.join().unwrap(), b"body from the file END");
        assert_eq!(answer, b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    }

    #[test]
    fn tls13_through_the_kernel() {
        round_trip(&rustls::version::TLS13);
    }

    #[test]
    fn tls12_through_the_kernel() {
        round_trip(&rustls::version::TLS12);
    }
}
