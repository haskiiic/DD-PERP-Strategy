use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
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
    #[error("transport protocol error: {0}")]
    Protocol(String),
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

async fn connect_resolved_fast_tcp(
    host: &str,
    port: u16,
    tuning: TcpTuning,
) -> Result<TcpStream, TransportError> {
    let resolved = tokio::net::lookup_host((host, port)).await?;
    let mut last_error = None;
    let mut attempted = false;
    for remote_addr in resolved {
        attempted = true;
        match connect_fast_tcp(remote_addr, tuning).await {
            Ok(stream) => return Ok(stream),
            Err(err) => last_error = Some(err),
        }
    }
    if attempted {
        Err(last_error.expect("at least one resolved address was attempted"))
    } else {
        Err(TransportError::UnsupportedEndpoint(format!(
            "{host}:{port} did not resolve"
        )))
    }
}

#[cfg(not(target_os = "linux"))]
fn set_so_busy_poll(_stream: &TcpStream, _micros: u32) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "SO_BUSY_POLL is Linux-specific",
    ))
}

/// Plain `ws://` transport built on the fast TCP connector. Use
/// [`WssTransport`] for production TLS endpoints.
pub struct WsTransport {
    endpoint: String,
    tuning: TcpTuning,
    stream: Option<WebSocketStream<TcpStream>>,
    pending_ping: Option<(u64, Instant)>,
    last_ping_rtt: Option<Duration>,
    last_pong_at: Option<Instant>,
}

impl WsTransport {
    pub fn new(endpoint: impl Into<String>, tuning: TcpTuning) -> Self {
        Self {
            endpoint: endpoint.into(),
            tuning,
            stream: None,
            pending_ping: None,
            last_ping_rtt: None,
            last_pong_at: None,
        }
    }

    pub async fn send_ping(&mut self, nonce: u64) -> Result<(), TransportError> {
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        stream
            .send(Message::Ping(nonce.to_be_bytes().to_vec().into()))
            .await?;
        self.pending_ping = Some((nonce, Instant::now()));
        Ok(())
    }

    pub fn last_ping_rtt(&self) -> Option<Duration> {
        self.last_ping_rtt
    }

    pub fn last_pong_at(&self) -> Option<Instant> {
        self.last_pong_at
    }
}

/// TLS `wss://` transport that still uses the tuned fast-TCP connect path
/// before wrapping the stream in rustls/aws-lc TLS. This is the production
/// public-internet venue path; kTLS/hardware TLS offload remains a later
/// colocation optimization.
pub struct WssTransport {
    endpoint: String,
    tuning: TcpTuning,
    stream: Option<WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>>,
    pending_ping: Option<(u64, Instant)>,
    last_ping_rtt: Option<Duration>,
    last_pong_at: Option<Instant>,
}

impl WssTransport {
    pub fn new(endpoint: impl Into<String>, tuning: TcpTuning) -> Self {
        Self {
            endpoint: endpoint.into(),
            tuning,
            stream: None,
            pending_ping: None,
            last_ping_rtt: None,
            last_pong_at: None,
        }
    }

    pub async fn send_ping(&mut self, nonce: u64) -> Result<(), TransportError> {
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        stream
            .send(Message::Ping(nonce.to_be_bytes().to_vec().into()))
            .await?;
        self.pending_ping = Some((nonce, Instant::now()));
        Ok(())
    }

    pub fn last_ping_rtt(&self) -> Option<Duration> {
        self.last_ping_rtt
    }

    pub fn last_pong_at(&self) -> Option<Instant> {
        self.last_pong_at
    }
}

#[async_trait]
impl Transport for WsTransport {
    async fn connect(&mut self) -> Result<(), TransportError> {
        let endpoint_url = url::Url::parse(&self.endpoint)?;
        if endpoint_url.scheme() != "ws" {
            return Err(TransportError::UnsupportedEndpoint(format!(
                "{} (use WssTransport for TLS endpoints)",
                self.endpoint
            )));
        }
        let host = endpoint_url
            .host_str()
            .ok_or_else(|| TransportError::UnsupportedEndpoint(self.endpoint.clone()))?;
        let port = endpoint_url.port_or_known_default().unwrap_or(80);
        let tcp = connect_resolved_fast_tcp(host, port, self.tuning).await?;
        let request = self.endpoint.as_str().into_client_request()?;
        let (stream, _) = client_async(request, tcp).await?;
        self.stream = Some(stream);
        Ok(())
    }

    async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError> {
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        send_ws_bytes(stream, bytes).await
    }

    async fn recv(&mut self, buffer: &mut [u8]) -> Result<usize, TransportError> {
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        recv_ws_bytes(
            stream,
            buffer,
            &mut self.pending_ping,
            &mut self.last_ping_rtt,
            &mut self.last_pong_at,
        )
        .await
    }
}

#[async_trait]
impl Transport for WssTransport {
    async fn connect(&mut self) -> Result<(), TransportError> {
        let endpoint_url = url::Url::parse(&self.endpoint)?;
        if endpoint_url.scheme() != "wss" {
            return Err(TransportError::UnsupportedEndpoint(format!(
                "{} (WssTransport requires wss://)",
                self.endpoint
            )));
        }
        let host = endpoint_url
            .host_str()
            .ok_or_else(|| TransportError::UnsupportedEndpoint(self.endpoint.clone()))?
            .to_owned();
        let port = endpoint_url.port_or_known_default().unwrap_or(443);
        let tcp = connect_resolved_fast_tcp(&host, port, self.tuning).await?;
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let tls_config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?
        .with_root_certificates(roots)
        .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(tls_config));
        let server_name = rustls_pki_types::ServerName::try_from(host.as_str())
            .map_err(|_| TransportError::UnsupportedEndpoint(format!("invalid DNS name {host}")))?
            .to_owned();
        let tls = connector.connect(server_name, tcp).await?;
        let request = self.endpoint.as_str().into_client_request()?;
        let (stream, _) = client_async(request, tls).await?;
        self.stream = Some(stream);
        Ok(())
    }

    async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError> {
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        send_ws_bytes(stream, bytes).await
    }

    async fn recv(&mut self, buffer: &mut [u8]) -> Result<usize, TransportError> {
        let stream = self.stream.as_mut().ok_or(TransportError::RemoteClosed)?;
        recv_ws_bytes(
            stream,
            buffer,
            &mut self.pending_ping,
            &mut self.last_ping_rtt,
            &mut self.last_pong_at,
        )
        .await
    }
}

async fn send_ws_bytes<S>(
    stream: &mut WebSocketStream<S>,
    bytes: &[u8],
) -> Result<usize, TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Ok(text) = std::str::from_utf8(bytes) {
        stream.send(Message::Text(text.into())).await?;
    } else {
        stream.send(Message::Binary(bytes.to_vec().into())).await?;
    }
    Ok(bytes.len())
}

async fn recv_ws_bytes<S>(
    stream: &mut WebSocketStream<S>,
    buffer: &mut [u8],
    pending_ping: &mut Option<(u64, Instant)>,
    last_ping_rtt: &mut Option<Duration>,
    last_pong_at: &mut Option<Instant>,
) -> Result<usize, TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let Some(message) = stream.next().await else {
            return Err(TransportError::RemoteClosed);
        };
        let message = message?;
        match message {
            Message::Binary(bytes) => return copy_slice(buffer, &bytes),
            Message::Text(text) => return copy_slice(buffer, text.as_bytes()),
            Message::Ping(payload) => {
                stream.send(Message::Pong(payload)).await?;
            }
            Message::Pong(payload) => {
                if let Some((nonce, sent_at)) = *pending_ping {
                    if payload.as_ref() == nonce.to_be_bytes() {
                        *last_ping_rtt = Some(sent_at.elapsed());
                        *last_pong_at = Some(Instant::now());
                        *pending_ping = None;
                    }
                }
            }
            Message::Close(_) => return Err(TransportError::RemoteClosed),
            Message::Frame(_) => {}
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

    #[tokio::test]
    #[ignore = "requires external Binance network access"]
    async fn wss_transport_receives_binance_depth_frame() {
        let mut transport = WssTransport::new(
            "wss://fstream.binance.com/public/ws/btcusdt@depth@100ms",
            TcpTuning::default(),
        );
        transport.connect().await.unwrap();
        let mut buffer = vec![0u8; 64 * 1024];
        let read = tokio::time::timeout(Duration::from_secs(5), transport.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        let frame = std::str::from_utf8(&buffer[..read]).unwrap();
        assert!(frame.contains("depthUpdate"));
    }

    #[tokio::test]
    async fn ws_transport_tracks_protocol_ping_pong_rtt() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            use futures_util::StreamExt;
            while let Some(message) = websocket.next().await {
                if matches!(message, Ok(Message::Ping(_))) {
                    // tungstenite queues the protocol-level pong internally.
                    continue;
                }
                break;
            }
        });

        let mut client = WsTransport::new(format!("ws://{addr}/"), TcpTuning::default());
        client.connect().await.unwrap();
        client.send_ping(42).await.unwrap();
        let mut buffer = [0u8; 128];
        let _ = tokio::time::timeout(Duration::from_millis(250), client.recv(&mut buffer)).await;
        assert!(client.last_ping_rtt().is_some());
        server.abort();
    }
}
