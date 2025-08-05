//! `wstd` integration.
//! This module provides WebSocket functionality for WASI targets using wstd.

use tungstenite::client::IntoClientRequest;
use tungstenite::handshake::client::{Request, Response};
use tungstenite::protocol::WebSocketConfig;
use tungstenite::Error;

use super::WebSocketStream;

use futures_io::{AsyncRead, AsyncWrite};

// Re-export the main types for convenience
pub use super::{WebSocketReceiver, WebSocketSender};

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
