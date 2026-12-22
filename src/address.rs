//! The URL of a Redis, read once and kept apart from everything that can be shown (rules SEC-1 to SEC-3).
//!
//! The text of a URL is dropped as soon as it is read. What stays is an [`Address`]: the parts to connect with, and
//! the secrets, which no `Display` or `Debug` of this crate prints. Text that comes from the Redis library or from the
//! server is shown only through [`Address::safe`].

use std::{fmt, net::IpAddr};

use redis::{ConnectionAddr, ConnectionInfo, IntoConnectionInfo, ProtocolVersion};

/// The port of Redis, used when a URL has none.
const DEFAULT_PORT: u16 = 6379;

/// How many characters of a text from a peer or a library an error shows (rule SEC-3).
pub(crate) const SHOWN_ERROR_CHARS: usize = 1024;

/// How many characters of a text from a peer a log line shows (rule SEC-3).
pub(crate) const SHOWN_LOG_CHARS: usize = 256;

/// Why a URL cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AddressError {
    /// The URL cannot be read (rule TR-X1).
    Invalid,
}

/// A password or a user name. Its `Debug` shows nothing.
#[derive(Clone)]
struct Secret(String);

impl fmt::Debug for Secret {
    /// Writes a mask, never the secret.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("***")
    }
}

/// Where a Redis is and how to sign in, from a URL such as `redis://user:password@host:6379`.
#[derive(Clone, Debug)]
pub(crate) struct Address {
    tls: bool,
    host: String,
    port: u16,
    username: Option<Secret>,
    password: Option<Secret>,
    /// The user and password as they were written in the URL, which may differ from the decoded ones. An error text
    /// that holds either form is hidden.
    written: Vec<Secret>,
}

impl Address {
    /// Reads `redis://[user[:password]@]host[:port][/db]`, or the same with `rediss://`. A path with a database
    /// number is accepted and ignored, because Pub/Sub does not depend on it, and so are a query and a fragment.
    /// Fails with `Invalid` for anything else. The error says nothing about the text.
    pub(crate) fn parse(url: &str) -> Result<Self, AddressError> {
        let (scheme, rest) = url.split_once("://").ok_or(AddressError::Invalid)?;
        let tls = match scheme.to_ascii_lowercase().as_str() {
            "redis" => false,
            "rediss" => true,
            _ => return Err(AddressError::Invalid),
        };
        let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(end);
        check_database(tail)?;
        let (userinfo, hostport) = match authority.rsplit_once('@') {
            Some((userinfo, hostport)) => (Some(userinfo), hostport),
            None => (None, authority),
        };
        let (host, port) = split_host_port(hostport)?;
        let mut written = Vec::new();
        let (mut username, mut password) = (None, None);
        if let Some(userinfo) = userinfo {
            let (user, pass) = match userinfo.split_once(':') {
                Some((user, pass)) => (user, Some(pass)),
                None => (userinfo, None),
            };
            if !user.is_empty() {
                username = Some(Secret(decode(user)?));
                written.push(Secret(user.to_owned()));
            }
            if let Some(pass) = pass.filter(|pass| !pass.is_empty()) {
                password = Some(Secret(decode(pass)?));
                written.push(Secret(pass.to_owned()));
            }
        }
        Ok(Self {
            tls,
            host,
            port,
            username,
            password,
            written,
        })
    }

    /// Tells whether the connection is `rediss://`.
    pub(crate) fn is_tls(&self) -> bool {
        self.tls
    }

    /// Tells whether the host is `localhost`, an address of `127.0.0.0/8` or `::1` (rule SEC-1).
    fn is_loopback(&self) -> bool {
        if self.host.eq_ignore_ascii_case("localhost") {
            return true;
        }
        match self.host.parse::<IpAddr>() {
            Ok(IpAddr::V4(address)) => address.octets().first() == Some(&127),
            Ok(IpAddr::V6(address)) => address.is_loopback(),
            Err(_) => false,
        }
    }

    /// Logs the warning of rule SEC-1 when a password would cross a network without TLS. Logs it once for each call.
    pub(crate) fn warn_if_plain_password(&self) {
        if self.password.is_some() && !self.tls && !self.is_loopback() {
            tracing::warn!(
                "the password for {self} is sent unencrypted. Use `rediss://` unless the network is private"
            );
        }
    }

    /// Returns the settings the Redis library connects with: RESP3, the credentials, and keepalive on the socket.
    /// Fails with `Invalid` for a host that cannot be an address.
    pub(crate) fn connection_info(&self) -> Result<ConnectionInfo, AddressError> {
        let address = if self.tls {
            ConnectionAddr::TcpTls {
                host: self.host.clone(),
                port: self.port,
                insecure: false,
                tls_params: None,
            }
        } else {
            ConnectionAddr::Tcp(self.host.clone(), self.port)
        };
        let info = address
            .into_connection_info()
            .map_err(|_| AddressError::Invalid)?;
        let mut settings = info
            .redis_settings()
            .clone()
            .set_protocol(ProtocolVersion::RESP3);
        if let Some(Secret(user)) = &self.username {
            settings = settings.set_username(user);
        }
        if let Some(Secret(password)) = &self.password {
            settings = settings.set_password(password);
        }
        Ok(info
            .set_redis_settings(settings)
            .set_tcp_settings(crate::connection::tcp_settings()))
    }

    /// Prepares a text of the Redis library or the server for an error or a log line. A text that holds the user or
    /// the password in any form is not shown at all (rule SEC-2); any other is cut and escaped (rule SEC-3).
    pub(crate) fn safe(&self, text: &str) -> String {
        let secrets = self
            .username
            .iter()
            .chain(&self.password)
            .chain(&self.written);
        if secrets.into_iter().any(|secret| text.contains(&secret.0)) {
            return "(the text is hidden because it holds credentials)".to_owned();
        }
        shown(text, SHOWN_ERROR_CHARS)
    }
}

impl fmt::Display for Address {
    /// Writes the scheme, the host and the port, and nothing else (rule SEC-2).
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scheme = if self.tls { "rediss" } else { "redis" };
        if self.host.contains(':') {
            write!(formatter, "{scheme}://[{}]:{}", self.host, self.port)
        } else {
            write!(formatter, "{scheme}://{}:{}", self.host, self.port)
        }
    }
}

/// Accepts what may follow the authority: nothing, `/`, a database number, and a query or a fragment.
fn check_database(tail: &str) -> Result<(), AddressError> {
    let path_end = tail.find(['?', '#']).unwrap_or(tail.len());
    let path = tail.get(..path_end).unwrap_or("");
    let database = path.strip_prefix('/').unwrap_or(path);
    if database.chars().all(|character| character.is_ascii_digit()) {
        Ok(())
    } else {
        Err(AddressError::Invalid)
    }
}

/// Splits `host`, `host:port`, `[v6]` and `[v6]:port`. A host is not empty.
fn split_host_port(text: &str) -> Result<(String, u16), AddressError> {
    let (host, port) = match text.strip_prefix('[') {
        Some(bracketed) => {
            let (host, after) = bracketed.split_once(']').ok_or(AddressError::Invalid)?;
            let port = match after {
                "" => None,
                other => Some(other.strip_prefix(':').ok_or(AddressError::Invalid)?),
            };
            (host, port)
        }
        None => match text.rsplit_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (text, None),
        },
    };
    let port = match port {
        None => DEFAULT_PORT,
        Some(port) => port.parse().map_err(|_| AddressError::Invalid)?,
    };
    if host.is_empty()
        || host.contains(|character: char| character.is_whitespace() || character.is_control())
    {
        return Err(AddressError::Invalid);
    }
    Ok((host.to_owned(), port))
}

/// Decodes the `%XX` escapes of a part of the user information. Fails when an escape is cut or the result is not
/// UTF-8.
fn decode(text: &str) -> Result<String, AddressError> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.bytes();
    while let Some(byte) = rest.next() {
        if byte == b'%' {
            let high = rest
                .next()
                .and_then(hex_value)
                .ok_or(AddressError::Invalid)?;
            let low = rest
                .next()
                .and_then(hex_value)
                .ok_or(AddressError::Invalid)?;
            bytes.push(high.wrapping_mul(16).wrapping_add(low));
        } else {
            bytes.push(byte);
        }
    }
    String::from_utf8(bytes).map_err(|_| AddressError::Invalid)
}

/// Returns the value of a hexadecimal digit.
fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Prepares text that came from a peer for a log message or an error (rule SEC-3): it is cut after `limit`
/// characters, and control characters are escaped, so that it cannot forge a line of the log. Looks at no more than
/// `limit` characters.
pub(crate) fn shown(text: &str, limit: usize) -> String {
    let mut characters = text.chars();
    let mut out = String::new();
    for character in characters.by_ref().take(limit) {
        if character.is_control() {
            out.extend(character.escape_default());
        } else {
            out.push(character);
        }
    }
    if characters.next().is_some() {
        out.push_str("...");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reads a URL that is known to be valid.
    fn address(url: &str) -> Address {
        Address::parse(url).unwrap()
    }

    /// TR-X1, SEC-2: URLs of every shape are read, and an address shows scheme, host and port only.
    #[test]
    fn urls_are_read_and_shown_without_credentials() {
        assert_eq!(address("redis://cache").to_string(), "redis://cache:6379");
        assert_eq!(
            address("redis://user:s3cret@cache:7000/2?x=1#y").to_string(),
            "redis://cache:7000"
        );
        assert_eq!(
            address("rediss://:s3cret@[::1]:1").to_string(),
            "rediss://[::1]:1"
        );
        assert_eq!(address("REDIS://h").to_string(), "redis://h:6379");
        let debug = format!("{:?}", address("redis://b%6Fb:s3%63ret@h"));
        for hidden in ["s3cret", "s3%63ret", "bob", "b%6Fb"] {
            assert!(!debug.contains(hidden), "{debug}");
        }
    }

    /// TR-X1: what is not a Redis URL is refused.
    #[test]
    fn broken_urls_are_refused() {
        for url in [
            "",
            "cache:6379",
            "http://cache",
            "redis://",
            "redis://:6379",
            "redis://cache:port",
            "redis://cache:99999",
            "redis://[::1",
            "redis://[::1]x",
            "redis://cache/name",
            "redis://u:%zz@cache",
            "redis://u:%ff@cache",
            "redis://ca che",
        ] {
            assert_eq!(
                Address::parse(url).err(),
                Some(AddressError::Invalid),
                "{url}"
            );
        }
    }

    /// Credentials are decoded.
    #[test]
    fn credentials_are_decoded() {
        let address = address("redis://me%40x:p%3Ass@h");
        let info = address.connection_info().unwrap();
        assert_eq!(info.redis_settings().username(), Some("me@x"));
        assert_eq!(info.redis_settings().password(), Some("p:ss"));
        assert_eq!(info.redis_settings().protocol(), ProtocolVersion::RESP3);
    }

    /// SEC-1: only loopback hosts are private.
    #[test]
    fn loopback_hosts() {
        for (url, loopback) in [
            ("redis://localhost", true),
            ("redis://LOCALHOST", true),
            ("redis://127.0.0.1", true),
            ("redis://127.200.3.4", true),
            ("redis://[::1]", true),
            ("redis://128.0.0.1", false),
            ("redis://cache", false),
            ("redis://10.0.0.1", false),
        ] {
            assert_eq!(address(url).is_loopback(), loopback, "{url}");
        }
    }

    /// SEC-2: a text that holds the password, decoded or as written, or the user is hidden; another is cut.
    #[test]
    fn unsafe_text_is_hidden() {
        let address = address("redis://root:p%40ss@h");
        for text in ["bad p@ss here", "bad p%40ss here", "bad root here"] {
            assert!(
                address.safe(text).starts_with("(the text is hidden"),
                "{text}"
            );
        }
        assert_eq!(address.safe("plain"), "plain");
        let long = address.safe(&"x".repeat(2000));
        assert_eq!(long.chars().count(), SHOWN_ERROR_CHARS + 3);
        assert_eq!(address.safe("a\nb"), "a\\nb");
    }
}
