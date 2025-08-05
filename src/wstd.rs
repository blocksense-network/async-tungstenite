//! `wstd` integration.
//! This module provides WebSocket functionality for WASI targets using wstd.

use tungstenite::client::IntoClientRequest;
use tungstenite::handshake::client::{Request, Response};
use tungstenite::protocol::WebSocketConfig;
use tungstenite::Error;

use super::WebSocketStream;

use futures_core::Future;
use futures_io::{AsyncRead, AsyncWrite};

// Re-export the main types for convenience
pub use super::{WebSocketReceiver, WebSocketSender};

#[cfg(all(feature = "wstd-runtime", feature = "wstd", feature = "wasi"))]
/// A TCP stream implementation for WASI using wstd.
/// This wraps wstd's AsyncInputStream and AsyncOutputStream to provide
/// AsyncRead and AsyncWrite traits for use with async-tungstenite.
pub struct WasiTcpStream {
    input: wstd::io::AsyncInputStream,
    output: wstd::io::AsyncOutputStream,
}

#[cfg(all(feature = "wstd-runtime", feature = "wstd", feature = "wasi"))]
impl WasiTcpStream {
    /// Creates a new WasiTcpStream from WASI InputStream and OutputStream.
    pub fn new(
        input: wasi::io::streams::InputStream,
        output: wasi::io::streams::OutputStream,
    ) -> Self {
        Self {
            input: wstd::io::AsyncInputStream::new(input),
            output: wstd::io::AsyncOutputStream::new(output),
        }
    }

    /// Creates a WasiTcpStream by connecting to a remote address.
    /// This is a convenience function that handles the WASI socket connection.
    pub async fn connect(addr: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // Parse the address
        let addr: std::net::SocketAddr = addr.parse()?;

        // Create TCP socket
        let socket = wasi::sockets::tcp_create_socket::create_tcp_socket(
            wasi::sockets::network::IpAddressFamily::Ipv4,
        )
        .map_err(|e| format!("Failed to create TCP socket: {:?}", e))?;

        // Get network
        let network = unsafe { wasi::sockets::network::Network::from_handle(0) };

        // Parse remote address
        let remote_address = match addr {
            std::net::SocketAddr::V4(addr) => {
                let ip = addr.ip().octets();
                let address = (ip[0], ip[1], ip[2], ip[3]);
                let port = addr.port();
                wasi::sockets::network::IpSocketAddress::Ipv4(
                    wasi::sockets::network::Ipv4SocketAddress { port, address },
                )
            }
            std::net::SocketAddr::V6(_) => {
                return Err("IPv6 not yet supported".into());
            }
        };

        // Start connection
        socket
            .start_connect(&network, remote_address)
            .map_err(|e| format!("Failed to start connection: {:?}", e))?;

        // Wait for connection to complete
        let pollable = wstd::runtime::AsyncPollable::new(socket.subscribe());
        pollable.wait_for().await;

        // Finish connection and get streams
        let (input, output) = socket
            .finish_connect()
            .map_err(|e| format!("Failed to finish connection: {:?}", e))?;

        Ok(Self::new(input, output))
    }
}

#[cfg(all(feature = "wstd-runtime", feature = "wstd", feature = "wasi"))]
impl AsyncRead for WasiTcpStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut [u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        // Create a future for reading
        let read_future = self.input.read(buf);

        // Pin the future and poll it
        let pinned_future = std::pin::pin!(read_future);
        pinned_future.poll(cx)
    }
}

#[cfg(all(feature = "wstd-runtime", feature = "wstd", feature = "wasi"))]
impl AsyncWrite for WasiTcpStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        // Create a future for writing
        let write_future = self.output.write(buf);

        // Pin the future and poll it
        let pinned_future = std::pin::pin!(write_future);
        pinned_future.poll(cx)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        // Create a future for flushing
        let flush_future = self.output.flush();

        // Pin the future and poll it
        let pinned_future = std::pin::pin!(flush_future);
        pinned_future.poll(cx)
    }

    fn poll_close(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        // For now, just return success since wstd doesn't have a shutdown method
        std::task::Poll::Ready(Ok(()))
    }
}

// Helper functions for domain and port extraction
fn domain(request: &tungstenite::handshake::client::Request) -> Result<String, tungstenite::Error> {
    let uri = request.uri();
    let host = uri
        .host()
        .ok_or_else(|| tungstenite::Error::Url(tungstenite::error::UrlError::EmptyHostName))?;

    let host_str = host.to_string();
    if host_str.starts_with('[') && host_str.ends_with(']') {
        // IPv6 address, remove brackets
        Ok(host_str[1..host_str.len() - 1].to_string())
    } else {
        Ok(host_str)
    }
}

fn port(request: &tungstenite::handshake::client::Request) -> Result<u16, tungstenite::Error> {
    let uri = request.uri();
    if let Some(port) = uri.port() {
        Ok(port.as_u16())
    } else {
        // Default ports based on scheme
        match uri.scheme_str() {
            Some("wss") | Some("https") => Ok(443),
            Some("ws") | Some("http") => Ok(80),
            _ => Ok(80), // Default to 80
        }
    }
}

/// A stream that might be protected with TLS.
/// For now, we only support plain streams since TLS libraries don't support WASI.
pub type MaybeTlsStream<S> = S;

/// Auto-detected stream type for wstd integration.
pub type AutoStream<S> = MaybeTlsStream<S>;

/// TLS connector type for wstd integration.
/// Currently unused since TLS is not supported in WASI.
pub type Connector = ();

async fn wrap_stream<S>(
    socket: S,
    _domain: String,
    _connector: Option<Connector>,
    _mode: tungstenite::stream::Mode,
) -> Result<AutoStream<S>, Error>
where
    S: 'static + AsyncRead + AsyncWrite + Unpin,
{
    // For now, we only support plain streams
    Ok(socket)
}

/// Creates a WebSocket handshake from a request and a stream,
/// upgrading the stream to TLS if required and using the given
/// connector and WebSocket configuration.
pub async fn client_async_tls_with_connector_and_config<R, S>(
    request: R,
    stream: S,
    connector: Option<Connector>,
    config: Option<WebSocketConfig>,
) -> Result<(WebSocketStream<AutoStream<S>>, Response), Error>
where
    R: IntoClientRequest + Unpin,
    S: 'static + AsyncRead + AsyncWrite + Unpin,
    AutoStream<S>: Unpin,
{
    let request: Request = request.into_client_request()?;

    let domain = domain(&request)?;

    // Make sure we check domain and mode first. URL must be valid.
    let mode = tungstenite::client::uri_mode(request.uri())?;

    let stream = wrap_stream(stream, domain, connector, mode).await?;
    super::client_async_with_config(request, stream, config).await
}

/// Client stream type for wstd integration.
pub type ClientStream<S> = AutoStream<S>;

/// Creates a WebSocket handshake from a request and a stream.
pub async fn client_async_tls<R, S>(
    request: R,
    stream: S,
) -> Result<(WebSocketStream<ClientStream<S>>, Response), Error>
where
    R: IntoClientRequest + Unpin,
    S: 'static + AsyncRead + AsyncWrite + Unpin,
    AutoStream<S>: Unpin,
{
    client_async_tls_with_config(request, stream, None).await
}

/// Creates a WebSocket handshake from a request and a stream,
/// using the given WebSocket configuration.
pub async fn client_async_tls_with_config<R, S>(
    request: R,
    stream: S,
    config: Option<WebSocketConfig>,
) -> Result<(WebSocketStream<ClientStream<S>>, Response), Error>
where
    R: IntoClientRequest + Unpin,
    S: 'static + AsyncRead + AsyncWrite + Unpin,
    AutoStream<S>: Unpin,
{
    client_async_tls_with_connector_and_config(request, stream, None, config).await
}

/// Creates a WebSocket handshake from a request and a stream,
/// using the given connector.
pub async fn client_async_tls_with_connector<R, S>(
    request: R,
    stream: S,
    connector: Option<Connector>,
) -> Result<(WebSocketStream<ClientStream<S>>, Response), Error>
where
    R: IntoClientRequest + Unpin,
    S: 'static + AsyncRead + AsyncWrite + Unpin,
    AutoStream<S>: Unpin,
{
    client_async_tls_with_connector_and_config(request, stream, connector, None).await
}

/// Connects to a WebSocket server.
/// This function requires a TCP stream that implements AsyncRead + AsyncWrite.
/// The actual TCP connection should be established by the caller using wstd.
pub async fn connect_async_with_stream<R, S>(
    request: R,
    stream: S,
) -> Result<(WebSocketStream<ClientStream<S>>, Response), Error>
where
    R: IntoClientRequest + Unpin,
    S: 'static + AsyncRead + AsyncWrite + Unpin,
    AutoStream<S>: Unpin,
{
    client_async_tls(request, stream).await
}

/// Connects to a WebSocket server with the given configuration.
/// This function requires a TCP stream that implements AsyncRead + AsyncWrite.
/// The actual TCP connection should be established by the caller using wstd.
pub async fn connect_async_with_stream_and_config<R, S>(
    request: R,
    stream: S,
    config: Option<WebSocketConfig>,
) -> Result<(WebSocketStream<ClientStream<S>>, Response), Error>
where
    R: IntoClientRequest + Unpin,
    S: 'static + AsyncRead + AsyncWrite + Unpin,
    AutoStream<S>: Unpin,
{
    client_async_tls_with_config(request, stream, config).await
}
