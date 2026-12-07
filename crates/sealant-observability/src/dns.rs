//! Fallback IPv4-only UDP DNS resolver for [`ureq`].
//!
//! Docker Desktop, OrbStack, and rootless DinD's embedded DNS forwarders return `NXDOMAIN` (instead
//! of RFC 4074 `NOERROR` NODATA) for `AAAA` queries on A-only hostnames. Statically linked musl
//! binaries use `getaddrinfo(AF_UNSPEC)`, which follows RFC 8020 and treats `AAAA NXDOMAIN` as
//! authoritative non-existence for the entire domain, discarding the valid `A` answer.
//!
//! [`FallbackResolver`] tries [`ureq`]'s [`DefaultResolver`] first (zero overhead on healthy
//! resolvers, honours `/etc/hosts`, search domains, and dual-stack). Only when `DefaultResolver`
//! fails to look up a hostname does it issue a direct UDP `A` query to the nameservers in
//! `/etc/resolv.conf`.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};

use ureq::Error;
use ureq::config::{Config, IpFamily};
use ureq::http::Uri;
use ureq::unversioned::resolver::{DefaultResolver, ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::NextTimeout;

/// Bound on one nameserver's UDP lookup so fallback never outruns the caller's timeout.
const PER_SERVER_TIMEOUT: Duration = Duration::from_secs(2);
/// Cap nameserver attempts to the standard glibc/musl `MAXNS`.
const MAX_NAMESERVERS: usize = 3;
/// Standard DNS query flags: recursion desired (`RD = 1`).
const FLAGS_RD: u16 = 0x0100;
const CLASS_IN: u16 = 1;
const TYPE_A: u16 = 1;
const RCODE_MASK: u16 = 0x000f;
const QR_MASK: u16 = 0x8000;
const DNS_HEADER_LEN: usize = 12;
const MAX_LABEL_LEN: usize = 63;
const MAX_NAME_LEN: usize = 253;

static NEXT_TX_ID: AtomicU16 = AtomicU16::new(0x51a7);

/// [`DefaultResolver`] with an IPv4-only UDP DNS fallback for broken `AAAA NXDOMAIN` forwarders.
#[derive(Debug, Default)]
pub(crate) struct FallbackResolver {
    /// Override nameservers for tests; `None` reads `/etc/resolv.conf`.
    nameservers: Option<Vec<SocketAddr>>,
}

impl FallbackResolver {
    #[cfg(test)]
    pub(crate) fn with_nameservers(nameservers: Vec<SocketAddr>) -> Self {
        Self {
            nameservers: Some(nameservers),
        }
    }
}

impl Resolver for FallbackResolver {
    fn resolve(
        &self,
        uri: &Uri,
        config: &Config,
        timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, Error> {
        match DefaultResolver::default().resolve(uri, config, timeout) {
            Ok(addrs) => Ok(addrs),
            Err(err @ (Error::HostNotFound | Error::Io(_))) => {
                if config.ip_family() == IpFamily::Ipv6Only {
                    return Err(err);
                }
                let Some((host, port)) = fallback_host_and_port(uri) else {
                    return Err(err);
                };
                let budget = *timeout.after;
                if budget.is_zero() {
                    return Err(err);
                }
                let nameservers = match &self.nameservers {
                    Some(ns) => ns.clone(),
                    None => read_resolv_conf_nameservers(),
                };
                if nameservers.is_empty() {
                    return Err(err);
                }
                let deadline = Instant::now().checked_add(budget);
                let mut addrs = self.empty();
                for ns in nameservers.into_iter().take(MAX_NAMESERVERS) {
                    let per_attempt = match deadline {
                        Some(dl) => {
                            let rem = dl.saturating_duration_since(Instant::now());
                            if rem.is_zero() {
                                break;
                            }
                            rem.min(PER_SERVER_TIMEOUT)
                        }
                        None => PER_SERVER_TIMEOUT,
                    };
                    if let Some(ips) = query_a_udp(ns, host, per_attempt) {
                        for ip in ips {
                            if addrs.len() >= 16 {
                                break;
                            }
                            let sock = SocketAddr::new(IpAddr::V4(ip), port);
                            if !addrs.contains(&sock) {
                                addrs.push(sock);
                            }
                        }
                        if !addrs.is_empty() {
                            return Ok(addrs);
                        }
                    }
                }
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
}

fn fallback_host_and_port(uri: &Uri) -> Option<(&str, u16)> {
    let scheme = uri.scheme_str()?;
    let authority = uri.authority()?;
    let host = authority.host();
    if host.is_empty()
        || host.starts_with('[')
        || host.parse::<IpAddr>().is_ok()
        || host.eq_ignore_ascii_case("localhost")
        || host.to_ascii_lowercase().ends_with(".localhost")
    {
        return None;
    }
    let port = authority.port_u16().or(match scheme {
        "http" => Some(80),
        "https" => Some(443),
        _ => None,
    })?;
    Some((host, port))
}

fn read_resolv_conf_nameservers() -> Vec<SocketAddr> {
    let Ok(contents) = std::fs::read_to_string("/etc/resolv.conf") else {
        return Vec::new();
    };
    parse_resolv_conf(&contents)
}

fn parse_resolv_conf(contents: &str) -> Vec<SocketAddr> {
    let mut out = Vec::new();
    for raw in contents.lines() {
        let line = raw.split(['#', ';']).next().unwrap_or("").trim();
        let mut parts = line.split_whitespace();
        let Some(keyword) = parts.next() else {
            continue;
        };
        if keyword != "nameserver" {
            continue;
        }
        let Some(addr_str) = parts.next() else {
            continue;
        };
        if let Ok(ip) = addr_str.parse::<IpAddr>() {
            let sock = SocketAddr::new(ip, 53);
            if !out.contains(&sock) {
                out.push(sock);
            }
        }
    }
    out
}

fn encode_a_query(id: u16, host: &str) -> Option<Vec<u8>> {
    let trimmed = host.trim_end_matches('.');
    if trimmed.is_empty() || trimmed.len() > MAX_NAME_LEN {
        return None;
    }
    let mut pkt = Vec::with_capacity(DNS_HEADER_LEN + trimmed.len() + 6);
    pkt.extend_from_slice(&id.to_be_bytes());
    pkt.extend_from_slice(&FLAGS_RD.to_be_bytes());
    pkt.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT = 1
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ANCOUNT = 0
    pkt.extend_from_slice(&0u16.to_be_bytes()); // NSCOUNT = 0
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ARCOUNT = 0
    for label in trimmed.split('.') {
        let bytes = label.as_bytes();
        if bytes.is_empty() || bytes.len() > MAX_LABEL_LEN {
            return None;
        }
        let len = u8::try_from(bytes.len()).ok()?;
        pkt.push(len);
        pkt.extend_from_slice(bytes);
    }
    pkt.push(0);
    pkt.extend_from_slice(&TYPE_A.to_be_bytes());
    pkt.extend_from_slice(&CLASS_IN.to_be_bytes());
    Some(pkt)
}

fn query_a_udp(nameserver: SocketAddr, host: &str, timeout: Duration) -> Option<Vec<Ipv4Addr>> {
    let id = NEXT_TX_ID.fetch_add(1, Ordering::Relaxed);
    let query = encode_a_query(id, host)?;
    let bind_addr: SocketAddr = if nameserver.is_ipv4() {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
    } else {
        SocketAddr::new(IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED), 0)
    };
    let socket = UdpSocket::bind(bind_addr).ok()?;
    socket.connect(nameserver).ok()?;
    socket.send(&query).ok()?;

    let deadline = Instant::now() + timeout;
    let mut buf = [0u8; 4096];
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return None;
        }
        socket.set_read_timeout(Some(rem)).ok()?;
        let n = socket.recv(&mut buf).ok()?;
        let pkt = &buf[..n];
        if pkt.len() < DNS_HEADER_LEN {
            continue;
        }
        let resp_id = u16::from_be_bytes([pkt[0], pkt[1]]);
        let flags = u16::from_be_bytes([pkt[2], pkt[3]]);
        if resp_id != id || (flags & QR_MASK) == 0 {
            continue;
        }
        return parse_a_response(pkt, id);
    }
}

fn parse_a_response(pkt: &[u8], expected_id: u16) -> Option<Vec<Ipv4Addr>> {
    if pkt.len() < DNS_HEADER_LEN {
        return None;
    }
    let id = u16::from_be_bytes([pkt[0], pkt[1]]);
    let flags = u16::from_be_bytes([pkt[2], pkt[3]]);
    if id != expected_id || (flags & QR_MASK) == 0 || (flags & RCODE_MASK) != 0 {
        return None;
    }
    let qdcount = u16::from_be_bytes([pkt[4], pkt[5]]);
    let ancount = u16::from_be_bytes([pkt[6], pkt[7]]);

    let mut pos = DNS_HEADER_LEN;
    for _ in 0..qdcount {
        pos = skip_name(pkt, pos)?;
        pos = pos.checked_add(4)?; // QTYPE + QCLASS
        if pos > pkt.len() {
            return None;
        }
    }

    let mut ips = Vec::new();
    for _ in 0..ancount {
        pos = skip_name(pkt, pos)?;
        let header_end = pos.checked_add(10)?;
        if header_end > pkt.len() {
            return None;
        }
        let rtype = u16::from_be_bytes([pkt[pos], pkt[pos + 1]]);
        let rclass = u16::from_be_bytes([pkt[pos + 2], pkt[pos + 3]]);
        let rdlength = usize::from(u16::from_be_bytes([pkt[pos + 8], pkt[pos + 9]]));
        pos = header_end;
        let rdata_end = pos.checked_add(rdlength)?;
        if rdata_end > pkt.len() {
            return None;
        }
        if rtype == TYPE_A && rclass == CLASS_IN && rdlength == 4 {
            let ip = Ipv4Addr::new(pkt[pos], pkt[pos + 1], pkt[pos + 2], pkt[pos + 3]);
            if !ips.contains(&ip) {
                ips.push(ip);
            }
        }
        pos = rdata_end;
    }
    Some(ips)
}

/// Advance past a DNS wire name (labels ending in `0` or a 2-byte compression pointer).
fn skip_name(pkt: &[u8], mut pos: usize) -> Option<usize> {
    let mut labels = 0usize;
    loop {
        let len = *pkt.get(pos)?;
        if len == 0 {
            return pos.checked_add(1);
        }
        match len & 0xc0 {
            0xc0 => {
                // Compression pointer occupies two bytes and terminates the name.
                let end = pos.checked_add(2)?;
                return (end <= pkt.len()).then_some(end);
            }
            0x00 => {
                labels += 1;
                if labels > 128 {
                    return None;
                }
                pos = pos.checked_add(1 + usize::from(len))?;
                if pos > pkt.len() {
                    return None;
                }
            }
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ureq::unversioned::transport::time::Duration as UreqDuration;

    fn test_timeout(secs: u64) -> NextTimeout {
        NextTimeout {
            after: UreqDuration::from_secs(secs),
            reason: ureq::Timeout::Global,
        }
    }

    #[test]
    fn parses_resolv_conf_nameservers() {
        let conf = "
# comment
search local.lan
nameserver 127.0.0.11 # docker embedded dns
nameserver 1.1.1.1; trailing comment
nameserver 127.0.0.11
nameserver ::1
nameserver not-an-ip
";
        let ns = parse_resolv_conf(conf);
        assert_eq!(
            ns,
            vec![
                "127.0.0.11:53".parse::<SocketAddr>().unwrap(),
                "1.1.1.1:53".parse::<SocketAddr>().unwrap(),
                "[::1]:53".parse::<SocketAddr>().unwrap(),
            ]
        );
    }

    #[test]
    fn decodes_cname_chain_and_multiple_a_records() {
        let id = 0x1234;
        let query = encode_a_query(id, "sentry.mend.run").unwrap();
        let mut resp = Vec::new();
        resp.extend_from_slice(&id.to_be_bytes());
        resp.extend_from_slice(&0x8180u16.to_be_bytes()); // QR=1, RD=1, RA=1, NOERROR
        resp.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT=1
        resp.extend_from_slice(&3u16.to_be_bytes()); // ANCOUNT=3 (1 CNAME + 2 A)
        resp.extend_from_slice(&0u16.to_be_bytes());
        resp.extend_from_slice(&0u16.to_be_bytes());
        resp.extend_from_slice(&query[DNS_HEADER_LEN..]);

        // Answer 1: CNAME pointing to edge.mend.run
        resp.extend_from_slice(&[0xc0, 0x0c]); // pointer to question name
        resp.extend_from_slice(&5u16.to_be_bytes()); // TYPE_CNAME
        resp.extend_from_slice(&CLASS_IN.to_be_bytes());
        resp.extend_from_slice(&60u32.to_be_bytes());
        let cname = b"\x04edge\x04mend\x03run\x00";
        resp.extend_from_slice(&(cname.len() as u16).to_be_bytes());
        resp.extend_from_slice(cname);

        // Answer 2 & 3: two A records
        for ip in [[49, 12, 133, 97], [49, 12, 133, 98]] {
            resp.extend_from_slice(&[0xc0, 0x0c]);
            resp.extend_from_slice(&TYPE_A.to_be_bytes());
            resp.extend_from_slice(&CLASS_IN.to_be_bytes());
            resp.extend_from_slice(&60u32.to_be_bytes());
            resp.extend_from_slice(&4u16.to_be_bytes());
            resp.extend_from_slice(&ip);
        }

        let ips = parse_a_response(&resp, id).unwrap();
        assert_eq!(
            ips,
            vec![
                Ipv4Addr::new(49, 12, 133, 97),
                Ipv4Addr::new(49, 12, 133, 98)
            ]
        );
    }

    #[test]
    fn parse_a_response_rejects_truncated_and_invalid_packets() {
        assert!(parse_a_response(&[], 1).is_none());
        // Valid header claiming 1 question, but body missing
        let mut pkt = [0u8; 12];
        pkt[0..2].copy_from_slice(&1u16.to_be_bytes());
        pkt[2..4].copy_from_slice(&0x8180u16.to_be_bytes());
        pkt[4..6].copy_from_slice(&1u16.to_be_bytes());
        assert!(parse_a_response(&pkt, 1).is_none());

        // Truncated compression pointer (0xc0 with no second byte)
        let mut trunc_ptr = pkt.to_vec();
        trunc_ptr.push(0xc0);
        assert!(parse_a_response(&trunc_ptr, 1).is_none());
    }

    fn spawn_mock_dns(answer_ip: Option<Ipv4Addr>) -> SocketAddr {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        std::thread::spawn(move || {
            let mut buf = [0u8; 512];
            if let Ok((n, peer)) = server.recv_from(&mut buf)
                && n >= DNS_HEADER_LEN
            {
                let mut resp = Vec::new();
                resp.extend_from_slice(&buf[0..2]); // ID
                let (flags, ancount): (u16, u16) = match answer_ip {
                    Some(_) => (0x8180, 1),
                    None => (0x8183, 0), // NXDOMAIN
                };
                resp.extend_from_slice(&flags.to_be_bytes());
                resp.extend_from_slice(&1u16.to_be_bytes());
                resp.extend_from_slice(&ancount.to_be_bytes());
                resp.extend_from_slice(&0u16.to_be_bytes());
                resp.extend_from_slice(&0u16.to_be_bytes());
                resp.extend_from_slice(&buf[DNS_HEADER_LEN..n]);
                if let Some(ip) = answer_ip {
                    resp.extend_from_slice(&[0xc0, 0x0c]);
                    resp.extend_from_slice(&TYPE_A.to_be_bytes());
                    resp.extend_from_slice(&CLASS_IN.to_be_bytes());
                    resp.extend_from_slice(&60u32.to_be_bytes());
                    resp.extend_from_slice(&4u16.to_be_bytes());
                    resp.extend_from_slice(&ip.octets());
                }
                let _ = server.send_to(&resp, peer);
            }
        });
        addr
    }

    #[test]
    fn fallback_resolves_host_via_udp_a_query_when_default_fails() {
        let ns = spawn_mock_dns(Some(Ipv4Addr::new(49, 12, 133, 97)));
        let resolver = FallbackResolver::with_nameservers(vec![ns]);
        // RFC 2606 `.invalid` fails OS DefaultResolver, exercising the UDP A fallback.
        let uri: Uri = "https://a-only.invalid/api/10/integration/otlp/v1/traces"
            .parse()
            .unwrap();
        let addrs = resolver
            .resolve(&uri, &Config::default(), test_timeout(5))
            .expect("UDP A fallback resolves host");
        assert_eq!(
            addrs.iter().copied().collect::<Vec<_>>(),
            vec![SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(49, 12, 133, 97)),
                443
            )]
        );
    }

    #[test]
    fn fallback_preserves_error_when_nameserver_answers_nxdomain() {
        let ns = spawn_mock_dns(None);
        let resolver = FallbackResolver::with_nameservers(vec![ns]);
        let uri: Uri = "https://missing.invalid/api/10/envelope/".parse().unwrap();
        assert!(
            resolver
                .resolve(&uri, &Config::default(), test_timeout(5))
                .is_err()
        );
    }
}
