//! The client half of a SOCKS5 CONNECT (RFC 1928), with username/password
//! authentication (RFC 1929).

use std::io::{Error, ErrorKind, Result};
use std::net::SocketAddr;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zeroize::Zeroizing;

use super::connection::ProxyCredentials;

const VERSION: u8 = 5;
const AUTH_VERSION: u8 = 1;
const CONNECT: u8 = 1;

const NO_AUTH: u8 = 0;
const USERNAME_PASSWORD: u8 = 2;
const NO_ACCEPTABLE_METHOD: u8 = 0xff;

const IPV4: u8 = 1;
const DOMAIN: u8 = 3;
const IPV6: u8 = 4;

/// Ask the proxy at the other end of `stream` to connect to `target`
/// (`host:port`). On success the stream carries the target's bytes and
/// nothing past the proxy's reply has been read.
///
/// A hostname is sent as it is, for the proxy to resolve.
pub(super) async fn connect<S>(
    stream: &mut S,
    target: &str,
    credentials: Option<&ProxyCredentials>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = connect_request(target)?;

    let greeting: &[u8] = match credentials {
        Some(_) => &[VERSION, 2, NO_AUTH, USERNAME_PASSWORD],
        None => &[VERSION, 1, NO_AUTH],
    };
    stream.write_all(greeting).await?;
    let [version, method] = read_array(stream).await?;
    check_version(version, VERSION)?;
    match (method, credentials) {
        (NO_AUTH, _) => {}
        (USERNAME_PASSWORD, Some(credentials)) => authenticate(stream, credentials).await?,
        (USERNAME_PASSWORD, None) => {
            return Err(Error::new(
                ErrorKind::PermissionDenied,
                "the proxy requires a username and password",
            ));
        }
        (NO_ACCEPTABLE_METHOD, _) => {
            return Err(Error::new(
                ErrorKind::PermissionDenied,
                "the proxy accepts none of the offered authentication methods",
            ));
        }
        (other, _) => {
            return Err(invalid_data(format!(
                "the proxy chose authentication method {other:#04x}, which was not offered"
            )));
        }
    }

    stream.write_all(&request).await?;
    let [version, reply, reserved, address_type] = read_array(stream).await?;
    check_version(version, VERSION)?;
    check_reply(reply)?;
    if reserved != 0 {
        return Err(invalid_data(format!(
            "reserved byte is {reserved:#04x} in the proxy's reply"
        )));
    }
    // The address the proxy bound is not needed, but its bytes precede the
    // target's.
    let address_len = match address_type {
        IPV4 => 4,
        IPV6 => 16,
        DOMAIN => {
            let [len] = read_array(stream).await?;
            usize::from(len)
        }
        other => {
            return Err(invalid_data(format!(
                "unknown address type {other:#04x} in the proxy's reply"
            )));
        }
    };
    // The longest address and the port.
    let mut bound = [0; u8::MAX as usize + 2];
    stream.read_exact(&mut bound[..address_len + 2]).await?;
    Ok(())
}

/// RFC 1929. The buffer holding the password is scrubbed when dropped.
async fn authenticate<S>(stream: &mut S, credentials: &ProxyCredentials) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let username = credentials.username();
    let password = credentials.password();
    // Sized up front: growing would leave an unscrubbed copy behind.
    let mut request = Zeroizing::new(Vec::with_capacity(3 + username.len() + password.len()));
    request.push(AUTH_VERSION);
    push_prefixed(&mut request, "proxy username", username)?;
    push_prefixed(&mut request, "proxy password", password)?;
    stream.write_all(&request).await?;

    let [version, status] = read_array(stream).await?;
    check_version(version, AUTH_VERSION)?;
    if status != 0 {
        return Err(Error::new(
            ErrorKind::PermissionDenied,
            "the proxy rejected the username or password",
        ));
    }
    Ok(())
}

fn connect_request(target: &str) -> Result<Vec<u8>> {
    let mut request = vec![VERSION, CONNECT, 0];
    let port = if let Ok(address) = target.parse::<SocketAddr>() {
        match address {
            SocketAddr::V4(v4) => {
                request.push(IPV4);
                request.extend_from_slice(&v4.ip().octets());
            }
            SocketAddr::V6(v6) => {
                request.push(IPV6);
                request.extend_from_slice(&v6.ip().octets());
            }
        }
        address.port()
    } else {
        let (host, port) = target
            .rsplit_once(':')
            .and_then(|(host, port)| Some((host, port.parse::<u16>().ok()?)))
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::InvalidInput,
                    format!("'{target}' is not a host:port address"),
                )
            })?;
        request.push(DOMAIN);
        push_prefixed(&mut request, "broker hostname", host)?;
        port
    };
    request.extend_from_slice(&port.to_be_bytes());
    Ok(request)
}

/// Append `value` behind its one-byte length. An error names `what`, never
/// the value.
fn push_prefixed(request: &mut Vec<u8>, what: &str, value: &str) -> Result<()> {
    match u8::try_from(value.len()) {
        Ok(len) if len > 0 => {
            request.push(len);
            request.extend_from_slice(value.as_bytes());
            Ok(())
        }
        _ => Err(Error::new(
            ErrorKind::InvalidInput,
            format!("{what} is {} bytes; SOCKS5 allows 1 to 255", value.len()),
        )),
    }
}

async fn read_array<const N: usize, S>(stream: &mut S) -> Result<[u8; N]>
where
    S: AsyncRead + Unpin,
{
    let mut buf = [0; N];
    stream.read_exact(&mut buf).await?;
    Ok(buf)
}

fn check_version(actual: u8, expected: u8) -> Result<()> {
    if actual == expected {
        return Ok(());
    }
    Err(invalid_data(format!(
        "the proxy answered with version {actual:#04x}, expected {expected:#04x}"
    )))
}

fn check_reply(reply: u8) -> Result<()> {
    let (kind, message) = match reply {
        0 => return Ok(()),
        1 => (ErrorKind::Other, "general SOCKS server failure"),
        2 => (
            ErrorKind::PermissionDenied,
            "connection not allowed by ruleset",
        ),
        3 => (ErrorKind::NetworkUnreachable, "network unreachable"),
        4 => (ErrorKind::HostUnreachable, "host unreachable"),
        5 => (ErrorKind::ConnectionRefused, "connection refused"),
        6 => (ErrorKind::TimedOut, "TTL expired"),
        7 => (ErrorKind::Unsupported, "command not supported"),
        8 => (ErrorKind::Unsupported, "address type not supported"),
        other => {
            return Err(invalid_data(format!("unknown reply code {other:#04x}")));
        }
    };
    Err(Error::new(kind, message))
}

fn invalid_data(message: String) -> Error {
    Error::new(ErrorKind::InvalidData, message)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::network::ProxyConfig;

    const GRANTED: &[u8] = &[5, 0, 0, 1, 10, 0, 0, 1, 0x23, 0x84];

    /// Run a handshake against a proxy that answers `replies`, whatever it is
    /// sent, then closes. Returns the outcome, what the client sent, and what
    /// it left unread.
    async fn handshake(
        target: &str,
        proxy: &ProxyConfig,
        replies: &[&[u8]],
    ) -> (Result<()>, Vec<u8>, Vec<u8>) {
        let (mut client, mut server) = tokio::io::duplex(4096);
        server.write_all(&replies.concat()).await.unwrap();
        server.shutdown().await.unwrap();
        let outcome = connect(&mut client, target, proxy.credentials.as_ref()).await;
        let mut unread = Vec::new();
        client.read_to_end(&mut unread).await.unwrap();
        drop(client);
        let mut sent = Vec::new();
        server.read_to_end(&mut sent).await.unwrap();
        (outcome, sent, unread)
    }

    fn open() -> ProxyConfig {
        ProxyConfig::new("proxy:1080")
    }

    fn with_password() -> ProxyConfig {
        ProxyConfig::with_credentials("proxy:1080", "bob", "hunter2")
    }

    #[tokio::test]
    async fn a_hostname_is_sent_unresolved() {
        let (outcome, sent, _) = handshake("kafka:9092", &open(), &[&[5, 0], GRANTED]).await;
        outcome.unwrap();
        assert_eq!(sent, b"\x05\x01\x00\x05\x01\x00\x03\x05kafka\x23\x84");
    }

    #[tokio::test]
    async fn an_ip_address_is_sent_in_binary() {
        let (outcome, sent, _) = handshake("10.1.2.3:9092", &open(), &[&[5, 0], GRANTED]).await;
        outcome.unwrap();
        assert_eq!(sent[3..], [5, 1, 0, 1, 10, 1, 2, 3, 0x23, 0x84]);

        let (outcome, sent, _) = handshake("[::1]:9092", &open(), &[&[5, 0], GRANTED]).await;
        outcome.unwrap();
        let mut expected = vec![5, 1, 0, 4];
        expected.extend([0; 15]);
        expected.extend([1, 0x23, 0x84]);
        assert_eq!(sent[3..], expected);
    }

    #[tokio::test]
    async fn the_password_is_sent_only_when_the_proxy_asks() {
        let (outcome, sent, _) =
            handshake("k:1", &with_password(), &[&[5, 2], &[1, 0], GRANTED]).await;
        outcome.unwrap();
        assert_eq!(
            sent,
            b"\x05\x02\x00\x02\x01\x03bob\x07hunter2\x05\x01\x00\x03\x01k\x00\x01"
        );

        let (outcome, sent, _) = handshake("k:1", &with_password(), &[&[5, 0], GRANTED]).await;
        outcome.unwrap();
        assert_eq!(sent, b"\x05\x02\x00\x02\x05\x01\x00\x03\x01k\x00\x01");
    }

    /// The bytes after the reply belong to the broker, for every form of the
    /// address in it.
    #[tokio::test]
    async fn the_brokers_first_bytes_stay_unread() {
        let mut ipv6 = vec![5, 0, 0, 4];
        ipv6.extend([7; 18]);
        let mut longest = vec![5, 0, 0, 3, 255];
        // Not UTF-8: the bound address is opaque.
        longest.extend([0xfe; 257]);
        let empty = vec![5, 0, 0, 3, 0, 0, 0];
        for reply in [GRANTED.to_vec(), ipv6, longest, empty] {
            let (outcome, _, unread) =
                handshake("k:1", &open(), &[&[5, 0], &reply, b"broker"]).await;
            outcome.unwrap();
            assert_eq!(unread, b"broker", "{reply:?}");
        }
    }

    #[tokio::test]
    async fn every_refusal_is_an_error_of_its_kind() {
        let refused = |code: u8| vec![5, 0, 5, code, 0, 1];
        let cases: Vec<(ProxyConfig, Vec<u8>, ErrorKind, &str)> = vec![
            (open(), vec![4, 0], ErrorKind::InvalidData, "version"),
            (open(), vec![5, 2], ErrorKind::PermissionDenied, "requires"),
            (open(), vec![5, 0xff], ErrorKind::PermissionDenied, "none"),
            (open(), vec![5, 1], ErrorKind::InvalidData, "not offered"),
            (
                with_password(),
                vec![5, 2, 1, 1],
                ErrorKind::PermissionDenied,
                "rejected",
            ),
            (
                with_password(),
                vec![5, 2, 5, 0],
                ErrorKind::InvalidData,
                "version",
            ),
            (open(), refused(1), ErrorKind::Other, "general"),
            (open(), refused(2), ErrorKind::PermissionDenied, "ruleset"),
            (open(), refused(3), ErrorKind::NetworkUnreachable, "network"),
            (open(), refused(4), ErrorKind::HostUnreachable, "host"),
            (open(), refused(5), ErrorKind::ConnectionRefused, "refused"),
            (open(), refused(6), ErrorKind::TimedOut, "TTL"),
            (open(), refused(7), ErrorKind::Unsupported, "command"),
            (open(), refused(8), ErrorKind::Unsupported, "address type"),
            (open(), refused(9), ErrorKind::InvalidData, "0x09"),
            (
                open(),
                vec![5, 0, 4, 0, 0, 1],
                ErrorKind::InvalidData,
                "version",
            ),
            (
                open(),
                vec![5, 0, 5, 0, 1, 1],
                ErrorKind::InvalidData,
                "reserved",
            ),
            (
                open(),
                vec![5, 0, 5, 0, 0, 2],
                ErrorKind::InvalidData,
                "address type",
            ),
        ];
        for (proxy, replies, kind, message) in cases {
            let (outcome, _, _) = handshake("k:1", &proxy, &[&replies]).await;
            let error = outcome.expect_err(message);
            assert_eq!(error.kind(), kind, "{replies:?}: {error}");
            assert!(error.to_string().contains(message), "{replies:?}: {error}");
            assert!(!error.to_string().contains("hunter2"), "{error}");
        }
    }

    /// A proxy that closes at any point of the exchange is an error, never a
    /// tunnel.
    #[tokio::test]
    async fn a_truncated_exchange_is_an_error() {
        let whole = [&[5, 2, 1, 0], GRANTED].concat();
        for len in 0..whole.len() {
            let (outcome, _, _) = handshake("k:1", &with_password(), &[&whole[..len]]).await;
            assert_eq!(
                outcome.unwrap_err().kind(),
                ErrorKind::UnexpectedEof,
                "{len}"
            );
        }
    }

    #[tokio::test]
    async fn an_unsendable_target_sends_nothing() {
        let longest = format!("{}:1", "a".repeat(255));
        handshake(&longest, &open(), &[&[5, 0], GRANTED])
            .await
            .0
            .unwrap();
        let overlong = format!("{}:1", "a".repeat(256));
        for target in ["kafka", "kafka:", "kafka:65536", ":9092", &overlong] {
            let (outcome, sent, _) = handshake(target, &open(), &[&[5, 0], GRANTED]).await;
            assert_eq!(
                outcome.unwrap_err().kind(),
                ErrorKind::InvalidInput,
                "{target}"
            );
            assert!(sent.is_empty(), "{target}");
        }
    }
}
