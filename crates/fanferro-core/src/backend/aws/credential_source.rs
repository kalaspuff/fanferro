//! The AWS credential chain as a [`Source`] of credentials: the SDK's providers, what became of
//! their requests, and what a failure means.

use std::error::Error as StdError;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_config::meta::ProviderChainError;
use aws_config::retry::RetryConfig;
use aws_config::timeout::TimeoutConfig;
use aws_credential_types::Credentials;
use aws_credential_types::credential_feature::AwsCredentialFeature;
use aws_credential_types::provider::{ProvideCredentials, error::CredentialsError};
use aws_sdk_sts::operation::assume_role::AssumeRoleError;
use aws_sdk_sts::operation::assume_role_with_web_identity::AssumeRoleWithWebIdentityError;
use aws_smithy_http_client::proxy::ProxyConfig;
use aws_smithy_http_client::tls::{self, rustls_provider::CryptoMode};
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpClient, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use aws_types::app_name::AppName;
use aws_types::region::Region;
use parking_lot::Mutex;
use tokio::time::Instant;

use super::credentials::{LoadFailure, Source, error_chain};
use crate::error::is_time_refusal;

/// The limit of one request to STS or SSO, which the SDK sends up to three times: it has none of
/// its own for a service that accepts the connection and never answers. (The requests to the
/// container endpoint and the instance metadata service have the SDK's limits.)
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(6);

/// A service that a provider asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Service {
    InstanceMetadata,
    Container,
    Sts,
    Sso,
}

impl Service {
    /// The service that `request` is for: by its path and method, as the hosts can be configured.
    fn of(request: &HttpRequest) -> Self {
        let path = path_of(request.uri());
        if path.starts_with("/latest/") {
            Self::InstanceMetadata
        } else if path.starts_with("/federation/") || path == "/token" {
            Self::Sso
        } else if request.method() == "POST" {
            Self::Sts
        } else {
            Self::Container
        }
    }

    fn describe(self) -> &'static str {
        match self {
            Self::InstanceMetadata => "the EC2 instance metadata service",
            Self::Container => "the container credentials endpoint",
            Self::Sts => "AWS STS",
            Self::Sso => "AWS IAM Identity Center (SSO)",
        }
    }
}

/// The authority of a URL, without a user and password in it.
fn authority_of(uri: &str) -> &str {
    let rest = uri.split_once("://").map_or(uri, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    authority.rsplit_once('@').map_or(authority, |(_, host)| host)
}

fn path_of(uri: &str) -> &str {
    let rest = uri.split_once("://").map_or(uri, |(_, rest)| rest);
    rest.find('/').map_or("/", |at| rest[at..].split('?').next().unwrap_or_default())
}

/// Whether a request for `uri` never goes through a proxy: the addresses of the metadata services
/// (link-local, and EC2's and EKS's in IPv6) and this host's own, which mean another machine to a proxy.
fn is_local(uri: &str) -> bool {
    let authority = authority_of(uri);
    let host = match authority.strip_prefix('[') {
        Some(rest) => rest.split(']').next().unwrap_or_default(),
        None => authority.split(':').next().unwrap_or_default(),
    };
    match host.parse::<std::net::IpAddr>() {
        Ok(std::net::IpAddr::V4(address)) => address.is_loopback() || address.is_link_local(),
        Ok(std::net::IpAddr::V6(address)) => {
            address.is_loopback() || matches!(address.segments(), [0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x23 | 0x254])
        }
        Err(_) => host.eq_ignore_ascii_case("localhost"),
    }
}

#[derive(Clone, Debug)]
enum Answer {
    /// None yet, since then.
    Awaited(Instant),
    Status(u16),
    /// A refusal of STS or SSO that names no request, so that it may be of a proxy on the way.
    Unsigned(u16),
    /// None came in time.
    TimedOut,
    /// None came: what happened.
    Failed(String),
}

#[derive(Clone, Debug)]
struct Asked {
    service: Service,
    host: String,
    answer: Answer,
}

impl Asked {
    fn describe(&self) -> String {
        format!("{} at {}", self.service.describe(), self.host)
    }
}

/// The last request of a load, for its messages: which service was asked, and what became of it. Never
/// a path, a header or a body, which may hold secrets.
#[derive(Clone, Debug, Default)]
pub struct Exchange(Arc<Mutex<Option<Asked>>>);

impl Exchange {
    fn asked(&self) -> Option<Asked> {
        self.0.lock().clone()
    }

    fn set(&self, service: Service, host: &str, answer: Answer) {
        *self.0.lock() = Some(Asked { service, host: host.to_owned(), answer });
    }

    /// Says what a load was at as it panicked. Without the panic's text, which may hold a part of an answer.
    pub fn panicked(&self) -> String {
        match self.asked() {
            Some(asked @ Asked { answer: Answer::Status(_), .. }) => format!(
                "the AWS SDK could not read what {} answered, and panicked (see standard error): does something else \
                 answer there, such as a proxy?",
                asked.describe()
            ),
            // A relative AWS_CONTAINER_CREDENTIALS_FULL_URI does it, for one.
            _ => "the AWS SDK panicked as it loaded them (see standard error): is the configuration of their source \
                  complete, such as `http://` in AWS_CONTAINER_CREDENTIALS_FULL_URI?"
                .to_owned(),
        }
    }

    /// Says what the load is waiting for.
    pub fn awaited(&self) -> String {
        match &*self.0.lock() {
            Some(asked @ Asked { answer: Answer::Awaited(since), .. }) => {
                format!("{} has not answered for {:.1} seconds", asked.describe(), since.elapsed().as_secs_f64())
            }
            Some(Asked { answer: Answer::Status(200..=299), .. }) | None => {
                "the source of the credentials (a file, or a profile's credential_process) has not answered".to_owned()
            }
            Some(asked) => format!("{} is asked again after a failure", asked.describe()),
        }
    }
}

/// The HTTP client of the SDK's credential providers: tells an [`Exchange`] of every request, and
/// sends those for metadata services and this host past the proxy ([`is_local`]).
#[derive(Clone, Debug)]
pub struct ProviderHttp {
    proxied: SharedHttpClient,
    direct: SharedHttpClient,
    exchange: Exchange,
}

impl ProviderHttp {
    pub fn new() -> Self {
        Self {
            proxied: http_client(ProxyConfig::from_env),
            direct: http_client(ProxyConfig::disabled),
            exchange: Exchange::default(),
        }
    }
}

/// The SDK's default HTTPS client (hyper 1.x, rustls with aws-lc), with the given proxies. It is
/// built with its first request.
pub(super) fn http_client(proxy: fn() -> ProxyConfig) -> SharedHttpClient {
    aws_smithy_http_client::Builder::new().build_with_connector_fn(move |settings, components| {
        let mut connector =
            aws_smithy_http_client::Connector::builder().tls_provider(tls::Provider::Rustls(CryptoMode::AwsLc));
        connector.set_connector_settings(settings.cloned());
        if let Some(components) = components {
            connector.set_sleep_impl(components.sleep_impl());
        }
        connector.set_proxy_config(Some(proxy()));
        connector.build()
    })
}

/// What went wrong with a connection, in a few words: the innermost error of the chain
/// (`Connection refused (os error 111)`), and what it was doing.
fn cause(error: &(dyn StdError + 'static)) -> String {
    let innermost = error_chain(error).last().map(ToString::to_string).unwrap_or_default();
    let stage = error_chain(error).map(ToString::to_string).find_map(|text| match text.as_str() {
        "dns error" => Some("DNS lookup failed"),
        text if text.contains("tls") || text.contains("certificate") => Some("TLS handshake failed"),
        _ => None,
    });
    match stage {
        Some(stage) => format!("{stage}: {innermost}"),
        None => innermost,
    }
}

impl HttpClient for ProviderHttp {
    fn http_connector(&self, settings: &HttpConnectorSettings, components: &RuntimeComponents) -> SharedHttpConnector {
        SharedHttpConnector::new(ProviderConnector {
            http: self.clone(),
            settings: settings.clone(),
            components: components.clone(),
        })
    }
}

#[derive(Debug)]
struct ProviderConnector {
    http: ProviderHttp,
    settings: HttpConnectorSettings,
    components: RuntimeComponents,
}

impl HttpConnector for ProviderConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let service = Service::of(&request);
        let host = authority_of(request.uri()).to_owned();
        let client = if is_local(request.uri()) { &self.http.direct } else { &self.http.proxied };
        let connector = client.http_connector(&self.settings, &self.components);
        let exchange = self.http.exchange.clone();
        exchange.set(service, &host, Answer::Awaited(Instant::now()));
        HttpConnectorFuture::new(async move {
            let result = connector.call(request).await;
            let answer = match &result {
                Ok(response) => {
                    let status = response.status().as_u16();
                    let far = matches!(service, Service::Sts | Service::Sso);
                    let named = ["x-amzn-requestid", "x-amz-request-id", "x-amzn-errortype"]
                        .iter()
                        .any(|name| response.headers().contains_key(*name));
                    if far && !named && (400..500).contains(&status) {
                        Answer::Unsigned(status)
                    } else {
                        Answer::Status(status)
                    }
                }
                Err(error) if error.is_timeout() => Answer::TimedOut,
                Err(error) => Answer::Failed(format!("could not be reached: {}", cause(error))),
            };
            exchange.set(service, &host, answer);
            result
        })
    }
}

/// The SDK's default chain: environment, profile, web identity, container, instance metadata.
///
/// A client keeps the identity it started with: other credentials are those of the same profile, and
/// from the same link of the chain. The environment and the files may change meanwhile, for another client
/// of the process (`AWS_PROFILE`), or for a moment (a tool that writes the profile's file anew), and the chain
/// would go on to whatever comes next.
#[derive(Debug)]
pub struct Chain {
    region: Option<Region>,
    profile: String,
    app_name: AppName,
    http: ProviderHttp,
    used: OnceLock<Link>,
}

impl Chain {
    /// Of `profile`, or of the one that the environment names now.
    pub fn new(region: Option<Region>, profile: Option<String>, app_name: AppName, http: ProviderHttp) -> Self {
        let profile = profile.or_else(|| std::env::var("AWS_PROFILE").ok()).unwrap_or_else(|| "default".to_owned());
        Self { region, profile, app_name, http, used: OnceLock::new() }
    }

    /// Takes credentials only from the link that the first ones came from.
    fn same_link(&self, credentials: Credentials) -> Result<Credentials, LoadFailure> {
        let Some(link) = Link::of(&credentials) else { return Ok(credentials) };
        let used = *self.used.get_or_init(|| link);
        if link == used {
            return Ok(credentials);
        }
        Err(LoadFailure::passing(format!(
            "the client works with those of {}, which has none now, or {} came before it: those of the latter are not \
             used, since they may be another identity's (restart the application if they are meant)",
            used.describe(),
            link.describe()
        )))
    }
}

/// A link of the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    Environment,
    Profile,
    WebIdentity,
    Container,
    Instance,
}

impl Link {
    /// The one that `credentials` came from, by the marks that the SDK's providers leave for the user
    /// agent header.
    fn of(credentials: &Credentials) -> Option<Self> {
        let marks = credentials.get_property::<Vec<AwsCredentialFeature>>()?;
        // The profile's first: its credentials have the marks of the providers it uses, too.
        [
            (AwsCredentialFeature::CredentialsProfile, Self::Profile),
            (AwsCredentialFeature::CredentialsEnvVars, Self::Environment),
            (AwsCredentialFeature::CredentialsProfileStsWebIdToken, Self::WebIdentity),
            (AwsCredentialFeature::CredentialsHttp, Self::Container),
            (AwsCredentialFeature::CredentialsImds, Self::Instance),
        ]
        .into_iter()
        .find_map(|(mark, link)| marks.contains(&mark).then_some(link))
    }

    fn describe(self) -> &'static str {
        match self {
            Self::Environment => "the environment variables",
            Self::Profile => "the AWS profile",
            Self::WebIdentity => "the web identity token",
            Self::Container => "the container credentials endpoint",
            Self::Instance => "the EC2 instance metadata service",
        }
    }
}

#[async_trait]
impl Source for Chain {
    // Each load builds the chain anew, since the SDK's keeps what it read at first: the profile files
    // (keys that a tool renews in them were never seen), and, in aws-config 1.13, a failure to use
    // them. With a `profile=` that does not exist, its first load goes on to the next source, and
    // every later one fails with "initialization error already taken"
    // (`profile::cell::ErrorTakingOnceCell`), so a role's credentials were never renewed.
    async fn load(&self, exchange: &Exchange, worked: bool) -> Result<Credentials, LoadFailure> {
        let http = ProviderHttp { exchange: exchange.clone(), ..self.http.clone() };
        let mut loader = aws_config::defaults(BehaviorVersion::latest())
            .retry_config(RetryConfig::standard())
            .timeout_config(TimeoutConfig::builder().operation_attempt_timeout(ATTEMPT_TIMEOUT).build())
            .app_name(self.app_name.clone())
            .http_client(http)
            .profile_name(&self.profile);
        if let Some(region) = &self.region {
            loader = loader.region(region.clone());
        }
        let shared = loader.load().await;
        let Some(provider) = shared.credentials_provider() else {
            return Err(LoadFailure::lasting(NONE));
        };
        // A hanging `credential_process` is left running when the load is given up: the SDK does not
        // kill it (aws-config 1.13, `credential_process.rs`: no `kill_on_drop`), and does not tell
        // its process id.
        let loaded = provider.provide_credentials().await;
        self.same_link(loaded.map_err(|error| explain(&error, exchange.asked().as_ref(), worked))?)
    }
}

const NONE: &str = "no source provides any: neither the environment variables, nor a profile of the shared AWS \
                    files, nor a web identity, container or EC2 instance role (configure one, or pass credentials=...)";

/// Code and message of an error that STS answered with.
fn answered(error: &(dyn StdError + 'static)) -> Option<(String, String)> {
    fn details(error: &impl ProvideErrorMetadata) -> (String, String) {
        (error.code().unwrap_or_default().to_owned(), error.message().unwrap_or_default().to_owned())
    }
    error_chain(error).find_map(|error| {
        error
            .downcast_ref::<AssumeRoleError>()
            .map(details)
            .or_else(|| error.downcast_ref::<AssumeRoleWithWebIdentityError>().map(details))
    })
}

/// Whether the message of an STS error with this code may be shown: it names users, roles and
/// times. Others quote the request (a signature error the signed headers, with the session token).
fn is_quotable(code: &str) -> bool {
    ["AccessDenied", "ExpiredToken", "InvalidIdentityToken", "IDPRejectedClaim", "RegionDisabled"]
        .iter()
        .any(|known| code.starts_with(known))
}

/// What a failure of the chain means, in fanferro's words. `asked` is the last request of the load.
///
/// A source that did not answer, or failed (5xx, throttling), may answer the next load. One that
/// refused (another 4xx) or that is not configured will not. What cannot be told (a
/// `credential_process` that failed, a file that cannot be read) counts as transient once the
/// chain has `worked`.
fn explain(error: &CredentialsError, asked: Option<&Asked>, worked: bool) -> LoadFailure {
    let failure = |message: String, transient: bool| {
        if transient { LoadFailure::passing(message) } else { LoadFailure::lasting(message) }
    };
    let texts: Vec<String> = error_chain(error).map(ToString::to_string).collect();
    let says = |phrase: &str| texts.iter().find(|text| text.contains(phrase));

    if matches!(error, CredentialsError::CredentialsNotLoaded(_)) {
        let mut message = NONE.to_owned();
        let attempts =
            error_chain(error).find_map(|error| error.downcast_ref::<ProviderChainError<CredentialsError>>());
        let texts = attempts.map(ToString::to_string).unwrap_or_default();
        if let Some(problem) = texts.lines().find_map(|line| line.trim().strip_prefix("Profile: ")?.split_once(": "))
            && problem.1.contains("was not defined")
        {
            message = format!("{message}; {}", shortened(problem.1));
        }
        match asked.map(|asked| (&asked.answer, asked.describe())) {
            Some((Answer::Failed(what), service)) => message = format!("{message}; {service} {what}"),
            Some((Answer::TimedOut, service)) => message = format!("{message}; {service} did not answer in time"),
            _ => {}
        }
        return failure(message, worked);
    }
    let (code, text) = answered(error).unwrap_or_default();
    // Not when renewing the session's token failed because its service is away.
    let away = asked.is_some_and(|asked| match asked.answer {
        Answer::Status(status) => status >= 500 || matches!(status, 408 | 429),
        _ => true,
    });
    // Without an sso-session, a missing token is only a file that cannot be read, named by its path.
    if !away && (says("SSO token").is_some() || says(".aws/sso/cache").is_some()) {
        return failure(
            "the SSO session of the profile has expired, or there is none: run `aws sso login`".into(),
            false,
        );
    }
    if !away && says("cached Login token").is_some() {
        return failure(
            "the login session of the profile has expired, or there is none: run `aws login`".into(),
            false,
        );
    }
    if let Some(text) = says("ProfileFile provider could not be built: ") {
        let problem = text.rsplit("could not be built: ").next().unwrap_or_default();
        return failure(format!("the AWS profile cannot be used: {}", shortened(problem)), false);
    }
    if says("ECS provider").is_some() {
        return failure(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI (or _RELATIVE_URI) cannot be used: it must be an https:// URL, or an \
             http:// one of this host or of the ECS or EKS container endpoint"
                .into(),
            false,
        );
    }
    if says("auth token could not be used").is_some() {
        return failure(
            "the container authorization token (AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE or _TOKEN) is not a valid \
             header value: it may end in a line break"
                .into(),
            false,
        );
    }
    if let Some(text) = says("external process") {
        let status = text
            .split_once("exited with code ")
            .and_then(|(_, rest)| rest.split_once(". Stderr"))
            .map(|(status, _)| format!("it ended with {status}"));
        let what = status.unwrap_or_else(|| {
            if text.contains("could not parse") || text.contains("could not decode") {
                "it printed something else than credentials".to_owned()
            } else {
                "it could not be started".to_owned()
            }
        });
        return failure(
            format!(
                "the profile's credential_process failed: {what} (its output is left out here, as it may hold \
                 secrets: run the command to see it)"
            ),
            worked,
        );
    }
    if let Some(asked) = asked {
        let service = asked.describe();
        match &asked.answer {
            Answer::Awaited(_) => return LoadFailure::timed_out(format!("{service} did not answer in time")),
            Answer::TimedOut => return LoadFailure::timed_out(format!("{service} did not answer in time")),
            Answer::Failed(what) => return failure(format!("{service} {what}"), true),
            Answer::Unsigned(status) if code.is_empty() => {
                return failure(
                    format!(
                        "{service} answered {status} without an error of AWS's, perhaps from a proxy on the way to it"
                    ),
                    true,
                );
            }
            Answer::Status(status) | Answer::Unsigned(status) => {
                let mistimed = is_time_refusal(Some(&code), &text.to_ascii_lowercase());
                let transient = mistimed
                    || *status >= 500
                    || matches!(status, 408 | 429)
                    || code.contains("Throttl")
                    || code.contains("TooManyRequests")
                    || code == "IDPCommunicationError"
                    // The token (of a pod, or of the role this one is assumed with) is renewed by others.
                    || (worked && code.starts_with("ExpiredToken"));
                if *status >= 300 {
                    let mut message = format!("{service} answered {status}");
                    if !code.is_empty() {
                        message = format!("{message} {code}");
                    }
                    if (is_quotable(&code) || mistimed) && !text.is_empty() {
                        message = format!("{message}: {}", shortened(&text));
                    }
                    if asked.service == Service::Sso && !transient {
                        message.push_str(" (the SSO session may have ended: run `aws sso login`)");
                    }
                    return failure(message, transient);
                }
                if texts.iter().any(|text| text.contains("AssumeRoleUnauthorizedAccess")) {
                    return failure(
                        "the role of the EC2 instance profile cannot be assumed: does it trust ec2.amazonaws.com?"
                            .into(),
                        false,
                    );
                }
            }
        }
    }
    if let Some(problem) = error_chain(error).find_map(|error| error.downcast_ref::<std::io::Error>()) {
        return failure(
            format!(
                "a file with a token of the credential source cannot be read ({}): see AWS_WEB_IDENTITY_TOKEN_FILE, \
                 AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE, or web_identity_token_file of the profile",
                problem.kind()
            ),
            worked,
        );
    }
    match asked {
        Some(asked) => failure(format!("{} answered something else than credentials", asked.describe()), worked),
        None => failure("the source of the credentials is not configured properly".into(), worked),
    }
}

/// The first line of `text`, of at most 300 characters.
fn shortened(text: &str) -> String {
    text.lines().next().unwrap_or_default().chars().take(300).collect()
}
