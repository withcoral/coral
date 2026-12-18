//! Web Push endpoint checks shared by registration and delivery (ADR 0048).
use super::{EndpointUrl, OutboundUrlPolicyError, UrlPolicy, check_shape};
use std::{cell::Cell, collections::BTreeSet, marker::PhantomData};
use url::{Host, Url};

/// A browser-supplied HTTPS endpoint. Use [`PushHosts::endpoint`] to check its host.
pub struct PushEndpoint;

impl UrlPolicy for PushEndpoint {
    const NAME: &'static str = "EndpointUrl<PushEndpoint>";

    fn transport_error() -> OutboundUrlPolicyError {
        OutboundUrlPolicyError::PushEndpointTransport
    }
}

/// A bounded refusal that never includes the subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushError {
    /// Invalid endpoint URL or transport.
    Endpoint,
    /// Invalid configured host or unapproved destination.
    Host,
}

/// Exact operator hosts in addition to the built-in vendor rules.
#[derive(Clone, Default)]
pub struct PushHosts(BTreeSet<String>);

fn valid_host(host: &Host<String>) -> bool {
    match host {
        Host::Domain(name) => {
            name.len() <= 253
                && name.split('.').all(|label| {
                    (1..=63).contains(&label.len())
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
        }
        Host::Ipv4(_) | Host::Ipv6(_) => true,
    }
}

impl PushHosts {
    /// Adds exact host names or IP literals.
    /// # Errors
    /// Rejects URLs, ports, wildcards and malformed host names.
    pub fn new(additional: &[String]) -> Result<Self, PushError> {
        let mut hosts = Self::default();
        for name in additional {
            let host = Host::parse(name).map_err(|_invalid| PushError::Host)?;
            if !valid_host(&host) {
                return Err(PushError::Host);
            }
            hosts.0.insert(host.to_string());
        }
        Ok(hosts)
    }

    /// Validates a browser URL without contacting the push service.
    /// # Errors
    /// Refuses malformed URLs, credentials, fragments, HTTP and other hosts.
    pub fn endpoint(&self, value: &str) -> Result<EndpointUrl<PushEndpoint>, PushError> {
        let endpoint = PushEndpoint::parse_https(value)?;
        let host = endpoint.as_url().host_str().ok_or(PushError::Endpoint)?;
        if !vendor(host) && !self.0.contains(host) {
            return Err(PushError::Host);
        }
        Ok(endpoint)
    }
}

impl PushEndpoint {
    /// Parses a browser endpoint for removal even if its host is no longer allowed.
    /// Registration and delivery must use [`PushHosts::endpoint`].
    /// # Errors
    /// Rejects malformed or non-HTTPS endpoints.
    pub fn parse_for_removal(value: &str) -> Result<EndpointUrl<Self>, PushError> {
        Self::parse_https(value)
    }

    fn parse_https(value: &str) -> Result<EndpointUrl<Self>, PushError> {
        let invalid = Cell::new(false);
        let url = Url::options()
            .syntax_violation_callback(Some(&|_| invalid.set(true)))
            .parse(value)
            .map_err(|_invalid| PushError::Endpoint)?;
        if invalid.get()
            || url.scheme() != "https"
            || url.port() == Some(0)
            || check_shape(&url).is_err()
        {
            return Err(PushError::Endpoint);
        }
        Ok(EndpointUrl(url, PhantomData))
    }
}

impl EndpointUrl<PushEndpoint> {
    /// Whether the endpoint's host is under the Windows push service's name.
    #[must_use]
    pub fn is_windows(&self) -> bool {
        self.as_url().host_str().is_some_and(windows)
    }
}

fn windows(host: &str) -> bool {
    host.ends_with(".notify.windows.com")
}

pub(super) fn vendor(host: &str) -> bool {
    matches!(
        host,
        "fcm.googleapis.com" | "updates.push.services.mozilla.com"
    ) || ((host.ends_with(".push.apple.com") || windows(host))
        && valid_host(&Host::Domain(host.to_owned())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_hosts_match_vendor_boundaries_and_exact_operator_hosts() {
        let hosts = PushHosts::new(&["Push.Example.com".into(), "127.0.0.1".into()])
            .expect("valid push host");
        for host in [
            "fcm.googleapis.com",
            "updates.push.services.mozilla.com",
            "web.push.apple.com",
            "a.b.notify.windows.com",
            "push.example.com",
            "127.0.0.1:8443",
        ] {
            let endpoint = hosts
                .endpoint(&format!("https://{host}/secret?token=secret"))
                .expect("valid push host");
            assert!(!format!("{endpoint:?}").contains("secret"));
        }
        for host in [
            "push.apple.com",
            "notify.windows.com",
            "evilpush.apple.com",
            "a.push.apple.com.evil",
            "a.fcm.googleapis.com",
            "push.services.mozilla.com",
            "a.push.example.com",
        ] {
            assert_eq!(
                hosts.endpoint(&format!("https://{host}/secret")),
                Err(PushError::Host)
            );
        }
        for invalid in [
            "http://127.0.0.1/x",
            "https://name@push.example.com/",
            "https://push.example.com/#frag",
            "https:push.example.com",
            "https://push.example.com/ a",
        ] {
            assert_eq!(hosts.endpoint(invalid), Err(PushError::Endpoint));
        }
        for invalid in [
            "*.example.com",
            "https://example.com",
            "example.com:443",
            "example.com/x",
            "",
        ] {
            assert_eq!(
                PushHosts::new(&[invalid.into()]).err(),
                Some(PushError::Host)
            );
        }
    }
}
