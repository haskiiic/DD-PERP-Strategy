use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::io;
use std::net::SocketAddr;
use std::time::Duration;
use thiserror::Error;
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{client_async, WebSocketStream};

pub mod binary;
pub mod fix;

pub use binary::{decode_sbe_header, BinaryTransport, SbeError, SbeMessageHeader};
pub use fix::{scan_fix_message, validate_fix_checksum, FixStreamDecoder, FixTransport};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TcpTuning {
    pub connect_timeout_ms: u64,
    pub tcp_nodelay: bool,
    pub recv_buffer_bytes: u32,
    pub send_buffer_bytes: u32,
    pub busy_poll_micros: Option<u32>,
}

impl Default for TcpTuning {
    fn default() -> Self {
        Self {
            connect_timeout_ms: 2_000,
            tcp_nodelay: true,
            recv_buffer_bytes: 4 * 1024 * 1024,
            send_buffer_bytes: 1024 * 1024,
            busy_poll_micros: None,
        }
    }
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("connect timed out after {0}ms")]
    ConnectTimeout(u64),
    #[error("unsupported transport endpoint: {0}")]
    UnsupportedEndpoint(String),
    #[error("websocket error: {0}")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("url error: {0}")]
    Url(#[from] url::ParseError),
    #[error("remote closed the transport")]
    RemoteClosed,
    #[error("incoming message does not fit caller-provided buffer")]
    FrameTooLarge,
}

/// Byte-oriented transport contract shared by market-data and execution.
/// Implementations must write into caller-provided buffers so the hot path can
/// reuse preallocated frame storage instead of allocating per message.
#[async_trait]
pub trait Transport: Send {
    async fn connect(&mut self) -> Result<(), TransportError>;
    async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError>;
    async fn recv(&mut self, buffer: &mut [u8]) -> Result<usize, TransportError>;
}

pub struct TcpTransport {
    remote_addr: SocketAddr,
    tuning: TcpTuning,
    stream: Option<TcpStream>,
}

impl TcpTransport {
    pub fn new(remote_addr: SocketAddr, tuning: TcpTuning) -> Self {
        Self {
            remote_addr,
            tuning,
            stream: None,
        }
    }

    pub fn stream(&self) -> Option<&TcpStream> {
        self.stream.as_ref()
    }
}

#[async_trait]
impl Transport for TcpTransport {
    async fn connect(&mut self) -> Result<(), TransportError> {
        self.stream = Some(connect_fast_tcp(self.remote_addr, self.tuning).await?);
        Ok(())
    }

    async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError> {
        use tokio::io::AsyncWriteExt;
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        stream.write_all(bytes).await?;
        Ok(bytes.len())
    }

    async fn recv(&mut self, buffer: &mut [u8]) -> Result<usize, TransportError> {
        use tokio::io::AsyncReadExt;
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        let read = stream.read(buffer).await?;
        if read == 0 {
            return Err(TransportError::RemoteClosed);
        }
        Ok(read)
    }
}

/// Connects with socket buffers configured before connect and TCP_NODELAY
/// enabled before any application bytes can be written. Linux SO_BUSY_POLL is
/// optional because it trades CPU for lower interrupt wakeup latency.
pub async fn connect_fast_tcp(
    remote_addr: SocketAddr,
    tuning: TcpTuning,
) -> Result<TcpStream, TransportError> {
    let socket = if remote_addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_recv_buffer_size(tuning.recv_buffer_bytes)?;
    socket.set_send_buffer_size(tuning.send_buffer_bytes)?;

    let connect = socket.connect(remote_addr);
    let stream = timeout(Duration::from_millis(tuning.connect_timeout_ms), connect)
        .await
        .map_err(|_| TransportError::ConnectTimeout(tuning.connect_timeout_ms))??;

    if tuning.tcp_nodelay {
        stream.set_nodelay(true)?;
    }
    if let Some(micros) = tuning.busy_poll_micros {
        set_so_busy_poll(&stream, micros)?;
    }
    Ok(stream)
}

#[cfg(target_os = "linux")]
fn set_so_busy_poll(stream: &TcpStream, micros: u32) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let value = micros as libc::c_int;
    let result = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_BUSY_POLL,
            &value as *const libc::c_int as *const libc::c_void,
            std::mem::size_of_val(&value) as libc::socklen_t,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn set_so_busy_poll(_stream: &TcpStream, _micros: u32) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "SO_BUSY_POLL is Linux-specific",
    ))
}

/// Plain `ws://` transport built on the fast TCP connector. `wss://` is
/// deliberately rejected here: production TLS termination should either use a
/// kernel/hardware accelerated TLS path or a venue-specific connector that can
/// tune the TCP stream before wrapping it in TLS.
pub struct WsTransport {
    endpoint: String,
    tuning: TcpTuning,
    stream: Option<WebSocketStream<TcpStream>>,
}

impl WsTransport {
    pub fn new(endpoint: impl Into<String>, tuning: TcpTuning) -> Self {
        Self {
            endpoint: endpoint.into(),
            tuning,
            stream: None,
        }
    }
}

#[async_trait]
impl Transport for WsTransport {
    async fn connect(&mut self) -> Result<(), TransportError> {
        let endpoint_url = url::Url::parse(&self.endpoint)?;
        if endpoint_url.scheme() != "ws" {
            return Err(TransportError::UnsupportedEndpoint(format!(
                "{} (only plain ws:// is implemented by this fast-path skeleton)",
                self.endpoint
            )));
        }
        let host = endpoint_url
            .host_str()
            .ok_or_else(|| TransportError::UnsupportedEndpoint(self.endpoint.clone()))?;
        let port = endpoint_url.port_or_known_default().unwrap_or(80);
        let mut resolved = tokio::net::lookup_host((host, port)).await?;
        let remote_addr = resolved.next().ok_or_else(|| {
            TransportError::UnsupportedEndpoint(format!("{} did not resolve", self.endpoint))
        })?;

        let tcp = connect_fast_tcp(remote_addr, self.tuning).await?;
        let request = self.endpoint.as_str().into_client_request()?;
        let (stream, _) = client_async(request, tcp).await?;
        self.stream = Some(stream);
        Ok(())
    }

    async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError> {
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        stream.send(Message::Binary(bytes.to_vec().into())).await?;
        Ok(bytes.len())
    }

    async fn recv(&mut self, buffer: &mut [u8]) -> Result<usize, TransportError> {
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        loop {
            let Some(message) = stream.next().await else {
                return Err(TransportError::RemoteClosed);
            };
            let message = message?;
            let payload = match message {
                Message::Binary(bytes) => bytes,
                Message::Text(text) => return copy_slice(buffer, text.as_bytes()),
                Message::Ping(_) | Message::Pong(_) => continue,
                Message::Close(_) => return Err(TransportError::RemoteClosed),
                Message::Frame(_) => continue,
            };
            return copy_slice(buffer, &payload);
        }
    }
}

fn copy_slice(buffer: &mut [u8], payload: &[u8]) -> Result<usize, TransportError> {
    if payload.len() > buffer.len() {
        return Err(TransportError::FrameTooLarge);
    }
    buffer[..payload.len()].copy_from_slice(payload);
    Ok(payload.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn fast_tcp_connector_sets_nodelay_and_exchanges_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4];
            socket.read_exact(&mut buf).await.unwrap();
            buf
        });

        let stream = connect_fast_tcp(addr, TcpTuning::default()).await.unwrap();
        let socket_ref = socket2::SockRef::from(&stream);
        assert!(socket_ref.tcp_nodelay().unwrap());

        let mut transport = TcpTransport {
            remote_addr: addr,
            tuning: TcpTuning::default(),
            stream: Some(stream),
        };
        let sent = transport.send(b"ping").await.unwrap();
        assert_eq!(sent, 4);
        assert_eq!(&accept.await.unwrap(), b"ping");
    }
}
