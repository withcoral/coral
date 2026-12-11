//! URL checks and DNS validation belong to the same HTTP client.

use std::sync::Arc;
use std::time::Duration;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use url::Url;

use crate::{
    ClientMetadata, DestinationPolicy, DestinationRejected, EndpointUrl, NetworkAccess,
    PushEndpoint,
};

/// The time a push service has to answer one send.
const PUSH_SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// HTTP client that checks every request and every DNS answer before connecting.
/// Redirects, retries, and proxies are disabled. Callers explicitly handle continuation.
#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    https: reqwest::Client,
    policy: DestinationPolicy,
}

impl Client {
    /// Builds a guarded client for an explicitly selected deployment policy.
    /// It keeps a connection for the next request to the same host.
    /// # Errors
    /// Returns a client initialization error.
    pub fn new(policy: DestinationPolicy, timeout: Duration) -> Result<Self, reqwest::Error> {
        Self::with_resolver(
            policy,
            timeout,
            Arc::new(SystemResolver),
            IdleConnections::Keep,
        )
    }

    /// Builds a guarded client that opens a connection for every request.
    ///
    /// A server closes an idle connection on its own schedule, and a request
    /// sent on one at that moment gets no answer. Use this client where one
    /// unanswered request fails what a person is doing, such as a sign-in,
    /// and the request must not be sent twice.
    /// # Errors
    /// Returns a client initialization error.
    pub fn with_connection_per_request(
        policy: DestinationPolicy,
        timeout: Duration,
    ) -> Result<Self, reqwest::Error> {
        Self::with_resolver(
            policy,
            timeout,
            Arc::new(SystemResolver),
            IdleConnections::Close,
        )
    }

    fn client_builder(
        policy: DestinationPolicy,
        timeout: Duration,
        resolver: Arc<dyn Resolve>,
        idle_connections: IdleConnections,
        https: bool,
    ) -> reqwest::ClientBuilder {
        let builder = reqwest::Client::builder()
            .user_agent("Coral")
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(timeout)
            .timeout(timeout)
            .https_only(https)
            .dns_resolver(GuardedResolver {
                policy,
                https,
                resolver,
            });
        match idle_connections {
            IdleConnections::Keep => builder,
            IdleConnections::Close => builder.pool_max_idle_per_host(0),
        }
    }

    fn with_resolver(
        policy: DestinationPolicy,
        timeout: Duration,
        resolver: Arc<dyn Resolve>,
        idle_connections: IdleConnections,
    ) -> Result<Self, reqwest::Error> {
        // Resolve has no scheme argument. Separate connector pools bind the
        // scheme to every lookup, including reconnects and mixed DNS answers.
        Ok(Self {
            http: Self::client_builder(
                policy,
                timeout,
                Arc::clone(&resolver),
                idle_connections,
                false,
            )
            .build()?,
            https: Self::client_builder(policy, timeout, resolver, idle_connections, true)
                .build()?,
            policy,
        })
    }

    /// Builds a guarded client that trusts only `roots`, so a test can reach
    /// its own loopback TLS server without altering process certificate state.
    #[cfg(test)]
    fn with_resolver_and_roots(
        policy: DestinationPolicy,
        timeout: Duration,
        resolver: Arc<dyn Resolve>,
        idle_connections: IdleConnections,
        roots: &[reqwest::Certificate],
    ) -> Result<Self, reqwest::Error> {
        let build = |https, resolver| {
            Self::client_builder(policy, timeout, resolver, idle_connections, https)
                .tls_certs_only(roots.iter().cloned())
                .build()
        };
        Ok(Self {
            http: build(false, Arc::clone(&resolver))?,
            https: build(true, resolver)?,
            policy,
        })
    }

    /// Starts a request after checking its URL, including literal IP addresses.
    /// # Errors
    /// Rejects invalid URLs, unsafe transports, and hosts outside the deployment policy.
    pub fn request(
        &self,
        method: reqwest::Method,
        address: impl AsRef<str>,
    ) -> Result<reqwest::RequestBuilder, DestinationRejected> {
        let url = Url::parse(address.as_ref()).map_err(|_error| DestinationRejected)?;
        self.policy.validate(&url)?;
        let client = if url.scheme() == "https" {
            &self.https
        } else {
            &self.http
        };
        Ok(client.request(method, url))
    }

    /// Starts a guarded GET request.
    /// # Errors
    /// Rejects a destination outside the deployment policy.
    pub fn get(
        &self,
        address: impl AsRef<str>,
    ) -> Result<reqwest::RequestBuilder, DestinationRejected> {
        self.request(reqwest::Method::GET, address)
    }

    /// Starts a guarded POST request.
    /// # Errors
    /// Rejects a destination outside the deployment policy.
    pub fn post(
        &self,
        address: impl AsRef<str>,
    ) -> Result<reqwest::RequestBuilder, DestinationRejected> {
        self.request(reqwest::Method::POST, address)
    }

    /// Starts a guarded DELETE request.
    /// # Errors
    /// Rejects a destination outside the deployment policy.
    pub fn delete(
        &self,
        address: impl AsRef<str>,
    ) -> Result<reqwest::RequestBuilder, DestinationRejected> {
        self.request(reqwest::Method::DELETE, address)
    }
}

/// HTTP client for OAuth client metadata documents.
///
/// The deployment's private-network setting is for Provider destinations
/// (ADR 0008) and does not apply here: every DNS answer for a metadata host
/// must be public.
///
/// The loopback setting stays as the operator set it. It serves the exact
/// operator-derived client ID that `EndpointUrl::<ClientMetadata>::parse`
/// admits, and [`get`](Self::get) takes no other kind of URL.
///
/// Every request opens its own connection, because a sign-in fails when this
/// fetch does. A server closes an idle connection on its own schedule, and a
/// request sent on one at that moment gets no answer.
#[derive(Clone)]
pub struct MetadataClient(Client);

impl MetadataClient {
    /// Builds the client from the deployment policy, keeping its loopback
    /// setting alone.
    /// # Errors
    /// Returns a client initialization error.
    pub fn new(policy: DestinationPolicy, timeout: Duration) -> Result<Self, reqwest::Error> {
        Self::with_resolver(policy, timeout, Arc::new(SystemResolver))
    }

    fn with_resolver(
        policy: DestinationPolicy,
        timeout: Duration,
        resolver: Arc<dyn Resolve>,
    ) -> Result<Self, reqwest::Error> {
        Client::with_resolver(
            policy.with_private_networks(NetworkAccess::Deny),
            timeout,
            resolver,
            IdleConnections::Close,
        )
        .map(Self)
    }

    /// Starts a guarded GET of a client's metadata document.
    /// # Errors
    /// Rejects a loopback client ID when the deployment denies loopback HTTP.
    pub fn get(
        &self,
        url: &EndpointUrl<ClientMetadata>,
    ) -> Result<reqwest::RequestBuilder, DestinationRejected> {
        self.0.get(url.as_url())
    }
}

/// HTTP client for Web Push sends, and the only way Coral sends to a push
/// endpoint.
///
/// It takes only an [`EndpointUrl<PushEndpoint>`], sends only `POST`, follows
/// no redirect, and gives each send ten seconds. A built-in vendor
/// push host is reached only at public addresses, whatever `[outbound]` says:
/// that setting is trust in Provider administrators (ADR 0008), and a push
/// endpoint comes from any User. A push host the operator added follows
/// `[outbound]`, because the operator wrote it (ADR 0048).
#[derive(Clone)]
pub struct PushClient {
    /// For the built-in vendor push hosts: public addresses only.
    vendor: Client,
    /// For the push hosts the operator added: the deployment policy.
    operator: Client,
}

impl PushClient {
    /// Builds the client from the deployment policy, which only a push host
    /// the operator added follows.
    /// # Errors
    /// Returns a client initialization error.
    pub fn new(policy: DestinationPolicy) -> Result<Self, reqwest::Error> {
        let resolver: Arc<dyn Resolve> = Arc::new(SystemResolver);
        let build = |policy, resolver| {
            Client::with_resolver(policy, PUSH_SEND_TIMEOUT, resolver, IdleConnections::Keep)
        };
        Ok(Self {
            vendor: build(DestinationPolicy::default(), Arc::clone(&resolver))?,
            operator: build(policy, resolver)?,
        })
    }

    #[cfg(test)]
    fn with_resolver_and_roots(
        policy: DestinationPolicy,
        resolver: Arc<dyn Resolve>,
        roots: &[reqwest::Certificate],
    ) -> Result<Self, reqwest::Error> {
        let build = |policy, resolver| {
            Client::with_resolver_and_roots(
                policy,
                PUSH_SEND_TIMEOUT,
                resolver,
                IdleConnections::Keep,
                roots,
            )
        };
        Ok(Self {
            vendor: build(DestinationPolicy::default(), Arc::clone(&resolver))?,
            operator: build(policy, resolver)?,
        })
    }

    /// Sends `body` with `headers` to a push endpoint as one `POST`.
    /// # Errors
    /// Returns a refused destination, a timeout, or a connection failure.
    /// Any answer from the push service, a redirect included, is a
    /// [`PushResponse`].
    pub async fn post(
        &self,
        endpoint: &EndpointUrl<PushEndpoint>,
        headers: reqwest::header::HeaderMap,
        body: Vec<u8>,
    ) -> Result<PushResponse, PushError> {
        let client = if endpoint.names_built_in_push_host() {
            &self.vendor
        } else {
            &self.operator
        };
        let response = client
            .post(endpoint.as_url())
            .map_err(|DestinationRejected| PushError::DestinationRejected)?
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(PushError::from)?;
        PushResponse::read(response).await
    }
}

/// A push service's answer to one send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushResponse {
    /// The HTTP status.
    pub status: reqwest::StatusCode,
    /// The wait that `Retry-After` asks for. A date counts from the
    /// answer's own `Date`, and reads as none without one.
    pub retry_after: Option<Duration>,
    /// A short reason from the body of an answer that is not a success.
    pub reason: Option<String>,
}

/// The most body bytes a reason is read from.
const REASON_BODY_LIMIT: usize = 1024;
/// The most characters a reason keeps.
const REASON_LIMIT: usize = 160;

impl PushResponse {
    async fn read(mut response: reqwest::Response) -> Result<Self, PushError> {
        let status = response.status();
        let retry_after = retry_after(response.headers());
        let reason = if status.is_success() {
            None
        } else {
            let mut body = Vec::new();
            // A body that breaks off keeps the part read before it, unless
            // the send's overall timeout elapsed.
            while body.len() < REASON_BODY_LIMIT {
                match response.chunk().await {
                    Ok(Some(chunk)) => body.extend_from_slice(&chunk),
                    Err(error) if error.is_timeout() => return Err(PushError::TimedOut),
                    Ok(None) | Err(_) => break,
                }
            }
            bounded_reason(&body)
        };
        Ok(Self {
            status,
            retry_after,
            reason,
        })
    }
}

/// Reads `Retry-After` as a wait. A date is read against the push service's
/// own `Date`, so Coral's clock plays no part, and without one it reads as
/// none.
fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let header = |name| headers.get(name)?.to_str().ok().map(str::trim);
    let value = header(reqwest::header::RETRY_AFTER)?;
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let until = httpdate::parse_http_date(value).ok()?;
    let now = httpdate::parse_http_date(header(reqwest::header::DATE)?).ok()?;
    Some(until.duration_since(now).unwrap_or_default())
}

/// Keeps the printable ASCII words of a body, one space apart and at most
/// [`REASON_LIMIT`] characters long, so that a push service's text cannot
/// forge a log line or fill a log.
fn bounded_reason(body: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(body);
    let mut reason = text
        .split(|character: char| !character.is_ascii_graphic())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    reason.truncate(REASON_LIMIT);
    (!reason.is_empty()).then_some(reason)
}

/// A send that got no answer from the push service.
#[derive(Debug)]
pub enum PushError {
    /// The destination rule refused the push host or an address it resolved
    /// to. Nothing was sent.
    DestinationRejected,
    /// The push service did not answer within ten seconds.
    TimedOut,
    /// The connection to the push service failed.
    Unreachable(reqwest::Error),
}

impl From<reqwest::Error> for PushError {
    fn from(error: reqwest::Error) -> Self {
        match FetchError::from(error) {
            FetchError::DestinationRejected => Self::DestinationRejected,
            FetchError::Http(error) if error.is_timeout() => Self::TimedOut,
            // The endpoint's path is the subscription's secret: keep it out of logs.
            FetchError::Http(error) => Self::Unreachable(error.without_url()),
        }
    }
}

impl std::fmt::Display for PushError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DestinationRejected => f.write_str("push destination is not permitted"),
            Self::TimedOut => f.write_str("push service did not answer in time"),
            Self::Unreachable(_) => f.write_str("push service could not be reached"),
        }
    }
}

impl std::error::Error for PushError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Unreachable(error) => Some(error),
            Self::DestinationRejected | Self::TimedOut => None,
        }
    }
}

/// What a client does with a connection once its response is complete.
#[derive(Clone, Copy)]
enum IdleConnections {
    /// Keep it for the next request to the same host.
    Keep,
    /// Close it, so that no request is sent on a connection the server may
    /// already be closing.
    Close,
}

/// Safe discrimination between blocked DNS destinations and ordinary transport errors.
#[derive(Debug)]
pub enum FetchError {
    /// The destination was rejected before connection.
    DestinationRejected,
    /// An ordinary HTTP failure.
    Http(reqwest::Error),
}

impl From<reqwest::Error> for FetchError {
    fn from(error: reqwest::Error) -> Self {
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&error);
        while let Some(cause) = source {
            if cause.is::<DestinationRejected>() {
                return Self::DestinationRejected;
            }
            source = cause.source();
        }
        Self::Http(error)
    }
}

struct SystemResolver;
impl Resolve for SystemResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addresses = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .collect::<Vec<_>>();
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

struct GuardedResolver {
    policy: DestinationPolicy,
    https: bool,
    resolver: Arc<dyn Resolve>,
}

impl Resolve for GuardedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let policy = self.policy;
        let https = self.https;
        let local = name
            .as_str()
            .trim_end_matches('.')
            .eq_ignore_ascii_case("localhost");
        let resolution = self.resolver.resolve(name);
        Box::pin(async move {
            let addresses = resolution.await?.collect::<Vec<_>>();
            if addresses.is_empty()
                || addresses.iter().any(|address| {
                    if local {
                        !policy.permits_loopback(https) || !crate::is_loopback_ip(address.ip())
                    } else {
                        !policy.permits_remote_address(crate::classify_address(address.ip()), https)
                    }
                })
            {
                return Err(
                    Box::new(DestinationRejected) as Box<dyn std::error::Error + Send + Sync>
                );
            }
            // These exact validated answers are passed to the connector; no second lookup.
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PushHost;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    struct Answers(Vec<SocketAddr>);
    impl Resolve for Answers {
        fn resolve(&self, _name: Name) -> Resolving {
            let answers = self.0.clone();
            Box::pin(async move { Ok(Box::new(answers.into_iter()) as Addrs) })
        }
    }

    #[tokio::test]
    async fn http_private_names_reject_public_mixed_special_and_rebound_answers() {
        use crate::NetworkAccess::{Deny, HttpAndHttps, Https};
        for access in [Deny, Https, HttpAndHttps] {
            for https in [false, true] {
                for (answers, allowed) in [
                    (
                        vec!["10.0.0.1:5000", "[fd00::1]:5000"],
                        access == HttpAndHttps || (https && access == Https),
                    ),
                    (vec!["8.8.8.8:5000"], https),
                    (
                        vec!["10.0.0.1:5000", "8.8.8.8:5000"],
                        https && access != Deny,
                    ),
                    (vec!["10.0.0.1:5000", "127.0.0.1:5000"], false),
                    (vec!["169.254.169.254:5000"], false),
                    // Special-purpose answers, including IPv6 spellings of a private IPv4.
                    (vec!["0.0.0.0:5000"], false),
                    (vec!["[::]:5000"], false),
                    (vec!["[::ffff:10.0.0.1]:5000"], false),
                    (vec!["[64:ff9b::a00:1]:5000"], false),
                    (vec![], false),
                ] {
                    let resolver = GuardedResolver {
                        policy: DestinationPolicy::new(HttpAndHttps, access),
                        https,
                        resolver: Arc::new(Answers(
                            answers.iter().map(|v| v.parse().unwrap()).collect(),
                        )),
                    };
                    assert_eq!(
                        resolver.resolve("sidecar".parse().unwrap()).await.is_ok(),
                        allowed,
                        "{access:?} {https} {answers:?}"
                    );
                }
            }
        }
        let resolver = GuardedResolver {
            policy: DestinationPolicy::new(HttpAndHttps, HttpAndHttps),
            https: false,
            resolver: Arc::new(super::rebinding_tests::ChangingAnswers(
                std::sync::Mutex::new(
                    [
                        vec!["10.0.0.1:5000".parse().unwrap()],
                        vec!["8.8.8.8:5000".parse().unwrap()],
                    ]
                    .into(),
                ),
            )),
        };
        let _answers = resolver.resolve("sidecar".parse().unwrap()).await.unwrap();
        assert!(resolver.resolve("sidecar".parse().unwrap()).await.is_err());
    }

    #[tokio::test]
    async fn private_and_mixed_dns_answers_cannot_reach_a_local_sink() {
        let sink = MockServer::start().await;
        for answers in [
            vec![*sink.address()],
            vec!["8.8.8.8:443".parse().unwrap(), *sink.address()],
        ] {
            let client = Client::with_resolver(
                DestinationPolicy::default(),
                Duration::from_secs(2),
                Arc::new(Answers(answers)),
                IdleConnections::Keep,
            )
            .unwrap();
            let error = client
                .get(format!(
                    "https://provider.test:{}/secret",
                    sink.address().port()
                ))
                .unwrap()
                .header("authorization", "Bearer canary")
                .send()
                .await
                .unwrap_err();
            assert!(matches!(
                FetchError::from(error),
                FetchError::DestinationRejected
            ));
        }
        assert!(sink.received_requests().await.unwrap().is_empty());
    }

    fn client_metadata_url(value: &str, issuer: &str) -> EndpointUrl<ClientMetadata> {
        let issuer = EndpointUrl::<crate::Configured>::parse(issuer).unwrap();
        EndpointUrl::<ClientMetadata>::parse(value, &issuer, &[value.to_owned()].into()).unwrap()
    }

    /// The private-network setting is for Provider destinations. A client
    /// metadata host resolves the same way under every value of it.
    #[tokio::test]
    async fn client_metadata_resolves_to_public_addresses_under_every_operator_policy() {
        use crate::NetworkAccess::{Deny, HttpAndHttps, Https};
        let sink = MockServer::start().await;
        let port = sink.address().port();
        let url = client_metadata_url(
            &format!("https://client.example.test:{port}/oauth/client.json"),
            "https://auth.example.test",
        );
        for loopback in [Deny, Https, HttpAndHttps] {
            for private_networks in [Deny, Https, HttpAndHttps] {
                for answers in [
                    vec![format!("10.0.0.1:{port}")],
                    vec![format!("[fd00::1]:{port}")],
                    vec![format!("8.8.8.8:{port}"), format!("192.168.1.1:{port}")],
                    vec![format!("169.254.169.254:{port}")],
                    vec![sink.address().to_string()],
                ] {
                    let client = MetadataClient::with_resolver(
                        DestinationPolicy::new(loopback, private_networks),
                        Duration::from_secs(2),
                        Arc::new(Answers(
                            answers.iter().map(|v| v.parse().unwrap()).collect(),
                        )),
                    )
                    .unwrap();
                    let error = client.get(&url).unwrap().send().await.unwrap_err();
                    // The resolver refuses before any connection is attempted.
                    assert!(
                        matches!(FetchError::from(error), FetchError::DestinationRejected),
                        "{loopback:?} {private_networks:?} {answers:?}"
                    );
                }
            }
        }
        assert!(sink.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn client_metadata_reaches_an_exact_loopback_client_id_when_the_operator_allows_loopback()
    {
        use crate::NetworkAccess::{Deny, HttpAndHttps, Https};
        let sink = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&sink)
            .await;
        let url = client_metadata_url(
            &format!("{}/.well-known/oauth-client", sink.uri()),
            "http://localhost:9080",
        );
        for private_networks in [Deny, Https, HttpAndHttps] {
            let client = |loopback| {
                MetadataClient::new(
                    DestinationPolicy::new(loopback, private_networks),
                    Duration::from_secs(2),
                )
                .unwrap()
            };
            let response = client(HttpAndHttps)
                .get(&url)
                .unwrap()
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200, "{private_networks:?}");
            // The operator's loopback setting still decides this one case.
            for loopback in [Deny, Https] {
                assert_eq!(
                    client(loopback).get(&url).map(drop),
                    Err(DestinationRejected),
                    "{loopback:?} {private_networks:?}"
                );
            }
        }
    }

    /// Sends two requests to a local server that answers every request, and
    /// returns how many of them arrived on a connection that had already
    /// carried one.
    async fn requests_on_a_used_connection(get: impl Fn(&str) -> reqwest::RequestBuilder) -> usize {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/.well-known/oauth-client",
            listener.local_addr().unwrap()
        );
        let reused = Arc::new(AtomicUsize::new(0));
        let server = tokio::spawn({
            let reused = Arc::clone(&reused);
            async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    let (mut stream, _peer) = listener.accept().await.unwrap();
                    let reused = Arc::clone(&reused);
                    connections.spawn(async move {
                        let mut used = false;
                        loop {
                            let mut request = Vec::new();
                            while !request.ends_with(b"\r\n\r\n") {
                                // The client closed the connection.
                                let Ok(byte) = stream.read_u8().await else {
                                    return;
                                };
                                request.push(byte);
                            }
                            if used {
                                reused.fetch_add(1, Ordering::Relaxed);
                            }
                            used = true;
                            stream
                                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                                .await
                                .unwrap();
                        }
                    });
                }
            }
        });
        for _ in 0..2 {
            let response = get(&url).send().await.unwrap();
            assert_eq!(response.status(), 200);
            assert!(response.bytes().await.unwrap().is_empty());
        }
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
        reused.load(Ordering::Relaxed)
    }

    /// A server closes an idle connection on its own schedule, and a request
    /// that arrives on one as it closes gets no answer. A sign-in fails when
    /// its metadata fetch does, so that client never sends on a used
    /// connection. Provider calls keep their connection.
    #[tokio::test]
    async fn only_the_metadata_client_opens_a_connection_for_every_request() {
        let policy = DestinationPolicy::default().with_loopback(crate::NetworkAccess::HttpAndHttps);
        let timeout = Duration::from_secs(2);

        let metadata = MetadataClient::new(policy, timeout).unwrap();
        let metadata_reuses = requests_on_a_used_connection(|url| {
            metadata
                .get(&client_metadata_url(url, "http://localhost:9080"))
                .unwrap()
        })
        .await;
        let provider = Client::new(policy, timeout).unwrap();
        let provider_reuses = requests_on_a_used_connection(|url| provider.get(url).unwrap()).await;

        assert_eq!((metadata_reuses, provider_reuses), (0, 1));
    }

    /// A push service on loopback. It serves TLS for `localhost` and
    /// `127.0.0.1` and gives every request the same raw HTTP/1.1 answer.
    struct PushService {
        address: SocketAddr,
        root: reqwest::Certificate,
        connections: Arc<AtomicUsize>,
        requests: Arc<std::sync::Mutex<Vec<String>>>,
        server: tokio::task::JoinHandle<()>,
    }

    impl PushService {
        async fn start(answer: &str) -> Self {
            Self::start_with(answer, false).await
        }

        async fn start_stalling(prefix: &str) -> Self {
            Self::start_with(prefix, true).await
        }

        async fn start_with(answer: &str, keep_open: bool) -> Self {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            use tokio_rustls::rustls;

            let certified = rcgen::generate_simple_self_signed(vec![
                "localhost".to_owned(),
                "127.0.0.1".to_owned(),
            ])
            .unwrap();
            let root = reqwest::Certificate::from_der(certified.cert.der()).unwrap();
            let key = rustls::pki_types::PrivateKeyDer::Pkcs8(
                certified.signing_key.serialize_der().into(),
            );
            let config = rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certified.cert.der().clone()], key)
            .unwrap();
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let connections = Arc::new(AtomicUsize::new(0));
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let answer = answer.as_bytes().to_vec();
            let server = tokio::spawn({
                let connections = Arc::clone(&connections);
                let requests = Arc::clone(&requests);
                async move {
                    let mut tasks = tokio::task::JoinSet::new();
                    loop {
                        let (stream, _peer) = listener.accept().await.unwrap();
                        connections.fetch_add(1, Ordering::Relaxed);
                        let (acceptor, requests, answer) =
                            (acceptor.clone(), Arc::clone(&requests), answer.clone());
                        tasks.spawn(async move {
                            let Ok(mut stream) = acceptor.accept(stream).await else {
                                return;
                            };
                            let mut head = Vec::new();
                            while !head.ends_with(b"\r\n\r\n") {
                                let Ok(byte) = stream.read_u8().await else {
                                    return;
                                };
                                head.push(byte);
                            }
                            let head = String::from_utf8(head).unwrap();
                            let length = head
                                .lines()
                                .filter_map(|line| line.split_once(':'))
                                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                                .map_or(0, |(_, value)| value.trim().parse().unwrap());
                            let mut body = vec![0; length];
                            stream.read_exact(&mut body).await.unwrap();
                            requests.lock().unwrap().push(head);
                            stream.write_all(&answer).await.unwrap();
                            if keep_open {
                                stream.flush().await.unwrap();
                                std::future::pending::<()>().await;
                            }
                            stream.shutdown().await.unwrap();
                        });
                    }
                }
            });
            Self {
                address,
                root,
                connections,
                requests,
                server,
            }
        }

        fn connections(&self) -> usize {
            self.connections.load(Ordering::Relaxed)
        }
    }

    impl Drop for PushService {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    const CREATED: &str = "HTTP/1.1 201 Created\r\ncontent-length: 0\r\n\r\n";

    fn push_endpoint(value: &str, operator_hosts: &[&str]) -> EndpointUrl<PushEndpoint> {
        let operator_hosts = operator_hosts
            .iter()
            .map(|host| PushHost::parse(host).unwrap())
            .collect::<Vec<_>>();
        EndpointUrl::<PushEndpoint>::parse(value, &operator_hosts).unwrap()
    }

    /// `[outbound]` is trust in Provider administrators, and a push endpoint
    /// comes from any User. A built-in push host is reached only at public
    /// addresses under every value of it, and an operator who lists the
    /// host again does not change that.
    #[tokio::test]
    async fn built_in_push_hosts_resolve_to_public_addresses_under_every_operator_policy() {
        use crate::NetworkAccess::{Deny, HttpAndHttps, Https};
        let service = PushService::start(CREATED).await;
        let port = service.address.port();
        let endpoints = [
            "fcm.googleapis.com",
            "updates.push.services.mozilla.com",
            "web.push.apple.com",
            "wns2-par02p.notify.windows.com",
        ]
        .map(|host| {
            push_endpoint(
                &format!("https://{host}:{port}/token"),
                &[host, "*.push.apple.com", "*.notify.windows.com"],
            )
        });
        for loopback in [Deny, Https, HttpAndHttps] {
            for private_networks in [Deny, Https, HttpAndHttps] {
                for answers in [
                    vec![service.address.to_string()],
                    vec![format!("10.0.0.1:{port}")],
                    vec![format!("[fd00::1]:{port}")],
                    vec![format!("8.8.8.8:{port}"), format!("192.168.1.1:{port}")],
                ] {
                    let client = PushClient::with_resolver_and_roots(
                        DestinationPolicy::new(loopback, private_networks),
                        Arc::new(Answers(
                            answers.iter().map(|v| v.parse().unwrap()).collect(),
                        )),
                        std::slice::from_ref(&service.root),
                    )
                    .unwrap();
                    for endpoint in &endpoints {
                        let error = client
                            .post(endpoint, reqwest::header::HeaderMap::new(), Vec::new())
                            .await
                            .unwrap_err();
                        assert!(
                            matches!(error, PushError::DestinationRejected),
                            "{endpoint:?} {loopback:?} {private_networks:?} {answers:?}: {error:?}"
                        );
                    }
                }
            }
        }
        assert_eq!(service.connections(), 0);
    }

    /// The operator wrote the push host, so `[outbound]` decides: a push
    /// service on loopback is reached exactly when the loopback setting admits
    /// HTTPS, whatever the private-network setting says.
    #[tokio::test]
    async fn an_operator_push_host_on_loopback_follows_the_operator_policy() {
        use crate::NetworkAccess::{Deny, HttpAndHttps, Https};
        for loopback in [Deny, Https, HttpAndHttps] {
            for private_networks in [Deny, Https, HttpAndHttps] {
                for host in ["localhost", "127.0.0.1"] {
                    let service = PushService::start(CREATED).await;
                    let endpoint = push_endpoint(
                        &format!("https://{host}:{}/push/token", service.address.port()),
                        &[host],
                    );
                    let client = PushClient::with_resolver_and_roots(
                        DestinationPolicy::new(loopback, private_networks),
                        Arc::new(Answers(vec![service.address])),
                        std::slice::from_ref(&service.root),
                    )
                    .unwrap();
                    let result = client
                        .post(
                            &endpoint,
                            reqwest::header::HeaderMap::new(),
                            b"payload".to_vec(),
                        )
                        .await;
                    let case = format!("{host} {loopback:?} {private_networks:?}");
                    if loopback == Deny {
                        assert!(
                            matches!(result, Err(PushError::DestinationRejected)),
                            "{case}: {result:?}"
                        );
                        assert_eq!(service.connections(), 0, "{case}");
                    } else {
                        assert_eq!(result.unwrap().status, 201, "{case}");
                        let requests = service.requests.lock().unwrap().clone();
                        let [request] = requests.as_slice() else {
                            panic!("{case}: {requests:?}");
                        };
                        assert!(
                            request.starts_with("POST /push/token HTTP/1.1\r\n"),
                            "{case}: {request}"
                        );
                    }
                }
            }
        }
    }

    /// A redirect could aim the send at any host, so it reaches the caller as
    /// an answer and the client goes nowhere else.
    #[tokio::test]
    async fn a_push_send_does_not_follow_a_redirect() {
        let target = PushService::start(CREATED).await;
        let service = PushService::start(&format!(
            "HTTP/1.1 307 Temporary Redirect\r\nlocation: https://127.0.0.1:{}/token\r\ncontent-length: 0\r\n\r\n",
            target.address.port()
        ))
        .await;
        let endpoint = push_endpoint(
            &format!("https://127.0.0.1:{}/token", service.address.port()),
            &["127.0.0.1"],
        );
        let client = PushClient::with_resolver_and_roots(
            DestinationPolicy::default().with_loopback(crate::NetworkAccess::Https),
            Arc::new(SystemResolver),
            &[service.root.clone(), target.root.clone()],
        )
        .unwrap();
        let response = client
            .post(&endpoint, reqwest::header::HeaderMap::new(), Vec::new())
            .await
            .unwrap();
        assert_eq!(response.status, 307);
        assert_eq!(service.connections(), 1);
        assert_eq!(target.connections(), 0);
    }

    /// A push service that takes no part in the exchange ends the send as a
    /// timeout after ten seconds. The clock is paused, so the test waits for
    /// none of them.
    #[tokio::test(start_paused = true)]
    async fn a_push_send_with_no_answer_times_out_after_ten_seconds() {
        // The listener accepts no connection, so nothing ever answers.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = push_endpoint(
            &format!(
                "https://127.0.0.1:{}/token",
                silent.local_addr().unwrap().port()
            ),
            &["127.0.0.1"],
        );
        let client = PushClient::new(
            DestinationPolicy::default().with_loopback(crate::NetworkAccess::Https),
        )
        .unwrap();
        let start = tokio::time::Instant::now();
        let result = client
            .post(&endpoint, reqwest::header::HeaderMap::new(), Vec::new())
            .await;
        assert!(matches!(result, Err(PushError::TimedOut)), "{result:?}");
        assert_eq!(start.elapsed(), Duration::from_secs(10));
    }

    /// A push service that sends error headers and then stalls mid-body still
    /// hits the ten-second send timeout instead of returning a partial answer.
    #[tokio::test(start_paused = true)]
    async fn a_push_send_stalling_mid_error_body_times_out_after_ten_seconds() {
        let service = PushService::start_stalling(
            "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 100\r\n\r\n",
        )
        .await;
        let endpoint = push_endpoint(
            &format!("https://127.0.0.1:{}/token", service.address.port()),
            &["127.0.0.1"],
        );
        let client = PushClient::with_resolver_and_roots(
            DestinationPolicy::default().with_loopback(crate::NetworkAccess::Https),
            Arc::new(SystemResolver),
            std::slice::from_ref(&service.root),
        )
        .unwrap();
        let start = tokio::time::Instant::now();
        let result = client
            .post(&endpoint, reqwest::header::HeaderMap::new(), Vec::new())
            .await;
        assert!(matches!(result, Err(PushError::TimedOut)), "{result:?}");
        assert_eq!(start.elapsed(), Duration::from_secs(10));
    }

    /// Sends one push to a push service on loopback that gives `answer`.
    async fn answer_of_push_service(answer: &str) -> PushResponse {
        let service = PushService::start(answer).await;
        let endpoint = push_endpoint(
            &format!("https://localhost:{}/token", service.address.port()),
            &["localhost"],
        );
        let client = PushClient::with_resolver_and_roots(
            DestinationPolicy::default().with_loopback(crate::NetworkAccess::Https),
            Arc::new(Answers(vec![service.address])),
            std::slice::from_ref(&service.root),
        )
        .unwrap();
        client
            .post(&endpoint, reqwest::header::HeaderMap::new(), Vec::new())
            .await
            .unwrap()
    }

    /// The caller gets the status, the wait that `Retry-After` asks for, and
    /// a short reason that is safe to log.
    #[tokio::test]
    async fn a_push_answer_gives_its_status_retry_after_and_a_bounded_reason() {
        let (long_body, cut_body) = ("x".repeat(4096), "x".repeat(REASON_LIMIT));
        for (head, body, status, retry_after, reason) in [
            ("201 Created\r\n", "", 201, None, None),
            ("201 Created\r\n", "{\"id\":\"1\"}", 201, None, None),
            (
                "429 Too Many Requests\r\nretry-after: 120\r\n",
                "Too many requests",
                429,
                Some(Duration::from_secs(120)),
                Some("Too many requests"),
            ),
            // A date is read against the push service's own `Date`, so
            // Coral's clock plays no part.
            (
                "503 Service Unavailable\r\ndate: Fri, 31 Dec 2027 23:58:59 GMT\r\nretry-after: Fri, 31 Dec 2027 23:59:59 GMT\r\n",
                "",
                503,
                Some(Duration::from_secs(60)),
                None,
            ),
            (
                "503 Service Unavailable\r\ndate: Fri, 31 Dec 2027 23:59:59 GMT\r\nretry-after: Fri, 31 Dec 2027 23:58:59 GMT\r\n",
                "",
                503,
                Some(Duration::ZERO),
                None,
            ),
            (
                "503 Service Unavailable\r\nretry-after: Fri, 31 Dec 2027 23:59:59 GMT\r\n",
                "",
                503,
                None,
                None,
            ),
            (
                "429 Too Many Requests\r\nretry-after: soon\r\n",
                "",
                429,
                None,
                None,
            ),
            (
                "410 Gone\r\n",
                "{\"code\": 410,\n  \"errno\": 106,\n  \"message\": \"Subscription expired\"}",
                410,
                None,
                Some("{\"code\": 410, \"errno\": 106, \"message\": \"Subscription expired\"}"),
            ),
            // Control characters cannot forge a log line.
            (
                "400 Bad Request\r\n",
                "bad\r\nlevel=ERROR forged \u{1b}[31mred\u{0} end",
                400,
                None,
                Some("bad level=ERROR forged [31mred end"),
            ),
            (
                "403 Forbidden\r\n",
                "\u{e9}t\u{e9}  \t ",
                403,
                None,
                Some("t"),
            ),
            (
                "413 Payload Too Large\r\n",
                &long_body,
                413,
                None,
                Some(cut_body.as_str()),
            ),
        ] {
            let answer = format!(
                "HTTP/1.1 {head}content-length: {}\r\n\r\n{body}",
                body.len()
            );
            assert_eq!(
                answer_of_push_service(&answer).await,
                PushResponse {
                    status: reqwest::StatusCode::from_u16(status).unwrap(),
                    retry_after,
                    reason: reason.map(str::to_owned),
                },
                "{answer}"
            );
        }
    }

    #[tokio::test]
    async fn literal_loopback_requires_permission_and_redirects_are_not_automatic() {
        let sink = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", "http://169.254.169.254/latest/meta-data"),
            )
            .expect(1)
            .mount(&sink)
            .await;
        let public = Client::new(DestinationPolicy::default(), Duration::from_secs(2)).unwrap();
        public
            .get(sink.uri())
            .expect_err("public policy rejects loopback");
        let local = Client::new(
            DestinationPolicy::default().with_loopback(crate::NetworkAccess::HttpAndHttps),
            Duration::from_secs(2),
        )
        .unwrap();
        assert_eq!(
            local
                .get(sink.uri())
                .unwrap()
                .send()
                .await
                .unwrap()
                .status(),
            302
        );
        sink.verify().await;
    }

    #[tokio::test]
    async fn private_network_dns_permission_preserves_other_rejections() {
        for enabled in [false, true] {
            for (policy, loopback) in [
                (DestinationPolicy::default(), false),
                (
                    DestinationPolicy::default().with_loopback(crate::NetworkAccess::HttpAndHttps),
                    true,
                ),
            ] {
                let policy = policy.with_private_networks(if enabled {
                    crate::NetworkAccess::Https
                } else {
                    crate::NetworkAccess::Deny
                });
                for (name, addresses, permitted) in [
                    (
                        "provider.test",
                        vec!["10.0.0.1:443", "[fd00::1]:443"],
                        enabled,
                    ),
                    (
                        "provider.test",
                        vec!["8.8.8.8:443", "192.168.1.1:443"],
                        enabled,
                    ),
                    (
                        "provider.test",
                        vec!["10.0.0.1:443", "169.254.169.254:443"],
                        false,
                    ),
                    (
                        "provider.test",
                        vec!["10.0.0.1:443", "127.0.0.1:443"],
                        false,
                    ),
                    (
                        "provider.test",
                        vec!["8.8.8.8:443", "[2606:4700:4700::1111]:443"],
                        true,
                    ),
                    ("provider.test", vec!["100.64.0.1:443"], false),
                    ("provider.test", vec!["[fe80::1]:443"], false),
                    ("provider.test", vec![], false),
                    ("localhost", vec!["10.0.0.1:443"], false),
                    ("localhost", vec!["127.0.0.1:443"], loopback),
                ] {
                    let answers: Vec<SocketAddr> = addresses
                        .into_iter()
                        .map(|value| value.parse().unwrap())
                        .collect();
                    let resolver = GuardedResolver {
                        https: true,
                        policy,
                        resolver: Arc::new(Answers(answers.clone())),
                    };
                    let result = resolver.resolve(name.parse().unwrap()).await;
                    if permitted {
                        assert_eq!(result.unwrap().collect::<Vec<_>>(), answers);
                    } else {
                        assert!(matches!(result, Err(error) if error.is::<DestinationRejected>()));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod rebinding_tests {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::Mutex;

    pub(super) struct ChangingAnswers(
        pub(super) Mutex<std::collections::VecDeque<Vec<SocketAddr>>>,
    );
    impl Resolve for ChangingAnswers {
        fn resolve(&self, _name: Name) -> Resolving {
            let answers = self.0.lock().unwrap().pop_front().unwrap();
            Box::pin(async move { Ok(Box::new(answers.into_iter()) as Addrs) })
        }
    }

    #[tokio::test]
    async fn every_new_connection_revalidates_dns_answers() {
        let resolver = GuardedResolver {
            https: true,
            policy: DestinationPolicy::default(),
            resolver: Arc::new(ChangingAnswers(Mutex::new(
                [
                    vec!["8.8.8.8:443".parse().unwrap()],
                    vec!["127.0.0.1:443".parse().unwrap()],
                    vec![
                        "8.8.8.8:443".parse().unwrap(),
                        "10.0.0.1:443".parse().unwrap(),
                    ],
                    vec![],
                ]
                .into(),
            ))),
        };
        assert_eq!(
            resolver
                .resolve("provider.test".parse().unwrap())
                .await
                .unwrap()
                .count(),
            1
        );
        for _ in 0..3 {
            let result = resolver.resolve("provider.test".parse().unwrap()).await;
            assert!(matches!(result, Err(error) if error.is::<DestinationRejected>()));
        }
    }

    #[tokio::test]
    async fn localhost_must_resolve_only_to_loopback() {
        let resolver = GuardedResolver {
            https: true,
            policy: DestinationPolicy::default().with_loopback(crate::NetworkAccess::HttpAndHttps),
            resolver: Arc::new(ChangingAnswers(Mutex::new(
                [
                    vec![
                        "127.0.0.1:443".parse().unwrap(),
                        "[::1]:443".parse().unwrap(),
                    ],
                    vec!["8.8.8.8:443".parse().unwrap()],
                ]
                .into(),
            ))),
        };
        assert_eq!(
            resolver
                .resolve("localhost".parse().unwrap())
                .await
                .unwrap()
                .count(),
            2
        );
        assert!(
            matches!(resolver.resolve("localhost".parse().unwrap()).await, Err(error) if error.is::<DestinationRejected>())
        );
    }
}
