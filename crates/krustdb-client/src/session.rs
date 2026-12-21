use crate::{Error, LIMIT, Value};
use std::{
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    time::Duration,
};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => Error::Deadline,
            _ => Error::Transport,
        }
    }
}
static NEXT: AtomicU64 = AtomicU64::new(1);
pub struct Session {
    epoch: u64,
    timeout: Duration,
    socket: Option<Stream>,
    capability: u8,
}
impl Session {
    pub fn connect(addr: SocketAddr, timeout: Duration) -> Result<Self, Error> {
        Self::local(addr, timeout, b"krustdb")
    }
    pub fn local(addr: SocketAddr, timeout: Duration, identity: &[u8]) -> Result<Self, Error> {
        if !addr.ip().is_loopback() {
            return Err(Error::Configuration);
        }
        Self::negotiate(Stream::Local(dial(addr, timeout)?), timeout, identity)
    }
    #[cfg(feature = "tls")]
    pub fn secure(
        host: &str,
        port: u16,
        timeout: Duration,
        identity: &[u8],
    ) -> Result<Self, Error> {
        use rustls::{
            ClientConfig, ClientConnection, RootCertStore, StreamOwned, pki_types::ServerName,
        };
        use std::net::ToSocketAddrs;
        let name = ServerName::try_from(host.to_owned()).map_err(|_| Error::Configuration)?;
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        if roots.is_empty() {
            return Err(Error::Certificate);
        }
        let config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut conn =
            ClientConnection::new(config.into(), name).map_err(|_| Error::Certificate)?;
        let mut sock = (host, port)
            .to_socket_addrs()?
            .find_map(|addr| dial(addr, timeout).ok())
            .ok_or(Error::Transport)?;
        conn.complete_io(&mut sock)
            .map_err(|_| Error::Certificate)?;
        Self::negotiate(
            Stream::Secure(Box::new(StreamOwned::new(conn, sock))),
            timeout,
            identity,
        )
    }
    fn negotiate(mut socket: Stream, timeout: Duration, identity: &[u8]) -> Result<Self, Error> {
        if identity.len() > 1022 || identity.contains(&0) {
            return Err(Error::Configuration);
        }
        let mut hello = [0u8; 1024];
        hello[..identity.len()].copy_from_slice(identity);
        hello[identity.len()] = 6;
        socket.write_all(&hello[..identity.len() + 2])?;
        hello.fill(0);
        socket.flush()?;
        let mut hello = [0];
        if socket.read(&mut hello)? == 0 {
            return Err(Error::Admission);
        }
        if hello[0] > 6 {
            return Err(Error::Negotiation);
        }
        Ok(Self {
            socket: Some(socket),
            epoch: NEXT.fetch_add(1, Ordering::Relaxed),
            timeout,
            capability: hello[0],
        })
    }
    pub fn capability(&self) -> u8 {
        self.capability
    }
    pub fn is_closed(&self) -> bool {
        self.socket.is_none()
    }
    pub fn close(&mut self) -> Result<(), Error> {
        if let Some(s) = self.socket.take() {
            // The peer may have sent FIN immediately after acknowledging admission.
            if let Err(e) = s.tcp().shutdown(Shutdown::Both)
                && e.kind() != io::ErrorKind::NotConnected
            {
                return Err(e.into());
            }
        }
        Ok(())
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    /// Only the owner calls this between jobs. Peek never consumes an IPC frame.
    pub(crate) fn idle_eof(&self) -> bool {
        let Some(stream) = &self.socket else {
            return true;
        };
        let socket = stream.tcp();
        if socket
            .set_read_timeout(Some(Duration::from_millis(2)))
            .is_err()
        {
            return false;
        }
        let result = socket.peek(&mut [0]);
        let _ = socket.set_read_timeout(Some(self.timeout));
        match result {
            Ok(n) => n == 0,
            Err(e) => matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::NotConnected
            ),
        }
    }
    pub fn interrupt(&self) -> Result<TcpStream, Error> {
        Ok(self
            .socket
            .as_ref()
            .ok_or(Error::Closed)?
            .tcp()
            .try_clone()?)
    }
    pub fn execute(&mut self, q: &[u8]) -> Result<Value, Error> {
        let deadline = Instant::now()
            .checked_add(self.timeout)
            .ok_or(Error::Configuration)?;
        self.run(q, deadline, |_| Ok(())).map(|(value, _)| value)
    }
    /// On an interrupted exchange the server may have applied the request.
    /// Never replay it automatically.
    pub fn request(&mut self, value: &Value) -> Result<Value, Error> {
        let body = value.encode();
        Value::read(&body, true, self.capability)?;
        let deadline = Instant::now()
            .checked_add(self.timeout)
            .ok_or(Error::Configuration)?;
        self.exchange(&body, deadline, |_| Ok(())).map(|v| v.0)
    }
    pub(crate) fn run(
        &mut self,
        q: &[u8],
        deadline: Instant,
        emit: impl FnMut(Value) -> Result<(), Error>,
    ) -> Result<(Value, usize), Error> {
        if q.len() > LIMIT - 14 {
            return Err(Error::Limit);
        }
        let mut body = vec![10, 0];
        body.extend((q.len() as u32).to_le_bytes());
        body.extend(q);
        self.exchange(&body, deadline, emit)
    }
    fn exchange(
        &mut self,
        body: &[u8],
        deadline: Instant,
        mut emit: impl FnMut(Value) -> Result<(), Error>,
    ) -> Result<(Value, usize), Error> {
        if body.len() > LIMIT - 8 {
            return Err(Error::Limit);
        }
        let mut wire = Timed {
            received: 0,
            socket: self.socket.as_mut().ok_or(Error::Closed)?,
            deadline,
        };
        let result = (|| {
            let mut request = vec![1, 1, 0, 0];
            request.extend((body.len() as u32 + 8).to_le_bytes());
            request.extend(body);

            wire.send(&request)?;
            loop {
                let (kind, value) = crate::frame::receive(&mut wire, self.capability)?;
                match kind {
                    0 => emit(value?)?,
                    1 => wire.send(b"\x01\x02\0\0\x11\0\0\0\x80refused\0")?,
                    _ => return value.map(|v| (v, wire.received)),
                }
            }
        })();
        if !matches!(result, Ok(_) | Err(Error::Q(_))) {
            let _ = self.close();
        }
        result.map_err(|e| {
            if matches!(e, Error::Q(_)) {
                e
            } else {
                Error::Unknown
            }
        })
    }
}
struct Timed<'a> {
    received: usize,
    socket: &'a mut Stream,
    deadline: Instant,
}
impl Timed<'_> {
    fn remaining(&self) -> io::Result<Duration> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|t| !t.is_zero())
            .ok_or(io::ErrorKind::TimedOut.into())
    }
    fn send(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            self.socket
                .tcp()
                .set_write_timeout(Some(self.remaining()?))?;
            let n = self.socket.write(bytes)?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            bytes = &bytes[n..]
        }
        self.socket.flush()
    }
}
impl Read for Timed<'_> {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        self.socket
            .tcp()
            .set_read_timeout(Some(self.remaining()?))?;
        let n = self.socket.read(dst)?;
        self.received += n;
        Ok(n)
    }
}

fn dial(addr: SocketAddr, timeout: Duration) -> Result<TcpStream, Error> {
    if addr.port() == 0 || timeout.is_zero() {
        return Err(Error::Configuration);
    }
    let socket = TcpStream::connect_timeout(&addr, timeout)?;
    socket.set_read_timeout(Some(timeout))?;
    socket.set_write_timeout(Some(timeout))?;
    Ok(socket)
}
enum Stream {
    Local(TcpStream),
    #[cfg(feature = "tls")]
    Secure(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}
impl Stream {
    fn tcp(&self) -> &TcpStream {
        match self {
            Self::Local(s) => s,
            #[cfg(feature = "tls")]
            Self::Secure(s) => &s.sock,
        }
    }
}
impl Read for Stream {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Local(s) => s.read(out),
            #[cfg(feature = "tls")]
            Self::Secure(s) => s.read(out),
        }
    }
}
impl Write for Stream {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        match self {
            Self::Local(s) => s.write(data),
            #[cfg(feature = "tls")]
            Self::Secure(s) => s.write(data),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Local(s) => s.flush(),
            #[cfg(feature = "tls")]
            Self::Secure(s) => s.flush(),
        }
    }
}
