//! The names and the dates of a generated certificate (`tlscert.NewSelfSigned`); the key and the signature are made
//! behind the boundary.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// How long a generated certificate is valid, in seconds (`tlscert.Validity`).
const VALIDITY: i64 = 365 * 24 * 60 * 60;
/// How long before its end a generated certificate is replaced, in seconds (`tlscert.RenewBefore`).
const RENEW_BEFORE: i64 = 30 * 24 * 60 * 60;
/// Subtracted from the start of the validity, to absorb the clock skew of the clients (`backdate`).
const BACKDATE: i64 = 5 * 60;
const MAX_NAME_BYTES: usize = 253;
const MAX_LABEL_BYTES: usize = 63;

/// Whether a generated certificate that ends at `not_after` is due for renewal at `now`, both unix seconds.
#[must_use]
pub const fn renewal_due(not_after: i64, now: i64) -> bool {
    now >= not_after.saturating_sub(RENEW_BEFORE)
}

/// The start and the end of the validity of a certificate generated at `now`.
pub(crate) const fn validity(now: i64) -> (i64, i64) {
    (now.saturating_sub(BACKDATE), now.saturating_add(VALIDITY))
}

/// The names of a generated certificate besides `localhost` and the loopback addresses.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SelfSignedSpec {
    bind_host: String,
    hosts: Vec<String>,
    hostname: Option<String>,
}

impl SelfSignedSpec {
    /// The host of the bound address, `tls.selfSigned.hosts` and the host name of the machine when it could be read.
    #[must_use]
    pub fn new(bind_host: &str, hosts: Vec<String>, hostname: Option<String>) -> Self {
        Self {
            bind_host: bind_host.to_owned(),
            hosts,
            hostname,
        }
    }

    /// The DNS names and then the IP addresses, without duplicates and without an unspecified address.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        let mut dns = vec!["localhost".to_owned()];
        let mut ips = vec![
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ];
        // the host name and the bind address come from the machine and the file: a value that a certificate cannot hold
        // is left out, it must not stop the start
        let usable = |host: &&str| host.parse::<IpAddr>().is_ok() || is_dns_name(host);
        let machine = self.hostname.as_deref().map(str::trim).filter(usable);
        let bind = Some(self.bind_host.trim()).filter(usable);
        let given = self.hosts.iter().map(|host| host.trim());
        for host in machine.into_iter().chain(bind).chain(given) {
            if host.is_empty() {
                continue;
            }
            match host.parse::<IpAddr>() {
                Ok(ip) => {
                    if !ip.is_unspecified() && !ips.contains(&ip) {
                        ips.push(ip);
                    }
                }
                Err(_) => {
                    if !dns.iter().any(|known| known == host) {
                        dns.push(host.to_owned());
                    }
                }
            }
        }
        dns.extend(ips.iter().map(ToString::to_string));
        dns
    }
}

/// A DNS name of labels of at most 63 letters, digits and hyphens.
fn is_dns_name(host: &str) -> bool {
    host.len() <= MAX_NAME_BYTES
        && !host.is_empty()
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= MAX_LABEL_BYTES
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        })
}
