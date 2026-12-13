// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Keep the TLS session intact across the HTTP upgrade. The underlying socket
//! is used only for deadlines, nonblocking mode and shutdown.

use std::{
    io::{self, Read, Write},
    net::{IpAddr, TcpStream},
    time::{Duration, Instant},
};

use openssl::{
    ssl::{SslConnector, SslFiletype, SslMethod, SslMode, SslStream, SslVersion},
    x509::{X509Ref, store::X509StoreBuilder},
};
use security::SecurityConfig;

use super::split_host_port;

pub(super) enum Transport {
    Plain(TcpStream),
    Mtls(SslStream<TlsSocket>),
}

// A socket timeout alone restarts for every underlying SSL handshake read.
// Bound the entire handshake, including the HTTP response, by one deadline.
#[derive(Debug)]
pub(super) struct TlsSocket {
    socket: TcpStream,
    deadline: Option<Instant>,
}

impl TlsSocket {
    fn remaining(deadline: Instant) -> io::Result<Duration> {
        deadline
            .checked_duration_since(Instant::now())
            .filter(|rem| !rem.is_zero())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::TimedOut, "Fast Raft TLS handshake timeout")
            })
    }
}

impl Read for TlsSocket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if let Some(deadline) = self.deadline {
            self.socket
                .set_read_timeout(Some(Self::remaining(deadline)?))?;
        }
        self.socket.read(buf)
    }
}

impl Write for TlsSocket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(deadline) = self.deadline {
            self.socket
                .set_write_timeout(Some(Self::remaining(deadline)?))?;
        }
        self.socket.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}

impl Transport {
    pub(super) fn new(
        socket: TcpStream,
        status_addr: &str,
        security: &SecurityConfig,
        deadline: Instant,
    ) -> anyhow::Result<Self> {
        if security.ca_path.is_empty()
            && security.cert_path.is_empty()
            && security.key_path.is_empty()
        {
            return Ok(Self::Plain(socket));
        }
        let (host, _) = split_host_port(status_addr)
            .ok_or_else(|| anyhow::anyhow!("invalid Fast Raft address"))?;
        let mut connector = SslConnector::builder(SslMethod::tls_client())?;
        // SslConnector starts with system trust anchors. Only the cluster CA
        // may authenticate stores, even for a public DNS name.
        connector.set_cert_store(X509StoreBuilder::new()?.build());
        connector.set_ca_file(&security.ca_path)?;
        connector.set_min_proto_version(Some(SslVersion::TLS1_2))?;
        // FastTxInner copies unsent bytes from `wire_buf` into `pending` on
        // `WouldBlock` and retries from `pending` across multiple TLS records.
        connector.set_mode(SslMode::ENABLE_PARTIAL_WRITE | SslMode::ACCEPT_MOVING_WRITE_BUFFER);
        connector.set_certificate_chain_file(&security.cert_path)?;
        connector.set_private_key_file(&security.key_path, SslFiletype::PEM)?;
        connector.check_private_key()?;
        // SslConnector verifies both DNS names and literal IP addresses.
        let socket = TlsSocket {
            socket,
            deadline: Some(deadline),
        };
        let stream = connector
            .build()
            .connect(host, socket)
            .map_err(|err| anyhow::anyhow!("Fast Raft TLS handshake: {err}"))?;
        Ok(Self::Mtls(stream))
    }

    pub(super) fn socket(&self) -> &TcpStream {
        match self {
            Self::Plain(socket) => socket,
            Self::Mtls(stream) => &stream.get_ref().socket,
        }
    }

    pub(super) fn finish_handshake(&mut self) {
        if let Self::Mtls(stream) = self {
            stream.get_mut().deadline = None;
        }
    }

    pub(super) fn peek(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.peek(buf),
            Self::Mtls(stream) => stream
                .ssl_peek(buf)
                .map_err(|err| err.into_io_error().unwrap_or_else(io::Error::other)),
        }
    }
}

impl Read for Transport {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.read(buf),
            Self::Mtls(stream) => stream.read(buf),
        }
    }
}

impl Write for Transport {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.write(buf),
            Self::Mtls(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(socket) => socket.flush(),
            Self::Mtls(stream) => stream.flush(),
        }
    }
}

/// Bind the source store to its PD-advertised identity without a DNS lookup
/// or assumptions about the source IP seen through a Service or NAT.
pub(super) fn matches_store(cert: &X509Ref, addr: &str) -> bool {
    let Some((host, _)) = split_host_port(addr) else {
        return false;
    };
    let Some(sans) = cert.subject_alt_names() else {
        return false;
    };
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => sans
            .iter()
            .any(|san| san.ipaddress() == Some(&ip.octets()[..])),
        Ok(IpAddr::V6(ip)) => sans
            .iter()
            .any(|san| san.ipaddress() == Some(&ip.octets()[..])),
        Err(_) => sans.iter().any(|san| {
            san.dnsname().is_some_and(|dns| {
                let host = host.strip_suffix('.').unwrap_or(host);
                if let Some(suffix) = dns.strip_prefix("*.") {
                    return suffix.contains('.')
                        && host.split_once('.').is_some_and(|(first, rest)| {
                            !first.is_empty() && rest.eq_ignore_ascii_case(suffix)
                        });
                }
                host.eq_ignore_ascii_case(dns)
            })
        }),
    }
}

#[cfg(test)]
mod tests {
    use openssl::x509::{X509, extension::SubjectAlternativeName};

    use super::matches_store;

    #[test]
    fn test_store_identity_sans() {
        let mut builder = X509::builder().unwrap();
        let names = SubjectAlternativeName::new()
            .ip("2001:db8::1")
            .dns("*.nodes.example.org")
            .dns("192.0.2.5")
            .build(&builder.x509v3_context(None, None))
            .unwrap();
        builder.append_extension(names).unwrap();
        let cert = builder.build();

        assert!(matches_store(&cert, "[2001:db8::1]:20160"));
        assert!(matches_store(&cert, "store-1.NODES.example.org:20160"));
        assert!(!matches_store(&cert, "[2001:db8::2]:20160"));
        assert!(!matches_store(&cert, "store-1.a.nodes.example.org:20160"));
        assert!(!matches_store(&cert, "nodes.example.org:20160"));
        // A numeric DNS SAN cannot stand in for an IP SAN.
        assert!(!matches_store(&cert, "192.0.2.5:20160"));
    }
}
