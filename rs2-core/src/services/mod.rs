//! Prebuilt services (PRD §5.5): host-native Rust, trusted runtime
//! components running in-process. They consume the same capability traits
//! the sandbox host exposes, so swapping adapters affects prebuilt and
//! custom services identically.

pub mod apikeys;
pub mod auth;
pub mod catalogue;
pub mod code;
mod data;
mod file;
mod log_reader;
mod mcp;
mod message;
pub mod oauth;
mod pipeline_service;
mod proxy;
mod query;
pub mod query_template;
mod services_config;
pub mod spec_store;
#[cfg(feature = "js")]
mod template;
mod wrapper_service;

pub use apikeys::ApiKeysService;
pub use auth::AuthService;
pub use code::CodeService;
pub use data::DataService;
pub use file::FileService;
pub use log_reader::LogReaderService;
pub use mcp::{
    McpService, IDEMPOTENCY_META_KEY as MCP_IDEMPOTENCY_META_KEY, MCP_PROTOCOL_VERSIONS,
};
pub use message::MessageService;
pub use oauth::OAuthService;
pub use pipeline_service::{PipelineService, PIPELINE_PREFIX, PIPELINE_SUBTREE};
pub use proxy::ProxyService;
pub(crate) use proxy::PROXY_INJECTOR_KEY;
pub use query::{QueryService, QUERY_PREFIX, QUERY_SUBTREE};
pub use services_config::ServicesService;
#[cfg(feature = "js")]
pub use template::{TemplateService, TEMPLATE_PREFIX, TEMPLATE_SUBTREE};
pub use wrapper_service::WrapperService;

use std::sync::Arc;

use async_trait::async_trait;

use crate::capabilities::{
    ScopedDataStore, ScopedFileStore, ScopedMessageGateway, ScopedQueryStore, WritePrecondition,
};
use crate::contract::InvocationLimits;
use crate::error::RsError;
use crate::message::Message;
use crate::pipeline::Requester;
use crate::retry::RetryPolicy;

/// What a service instance was granted at mount time.
pub struct ServiceContext {
    pub config: serde_json::Value,
    pub files: Option<ScopedFileStore>,
    pub data: Option<ScopedDataStore>,
    pub query: Option<ScopedQueryStore>,
    /// Outbound messaging (email, SMS) via swappable provider adapters —
    /// granted only to a `message` mount (`None` elsewhere). Selected by the
    /// mount's `store.adapter` or per-channel `store.adapters`.
    pub messaging: Option<ScopedMessageGateway>,
    /// Outbound HTTP adapter; grants scope it per mount (PRD §9.2).
    pub http: Option<Arc<dyn crate::capabilities::HttpOut>>,
    /// Host-applied response caching policy, parsed once at tenant build.
    pub cache_policy: crate::wrapper::CachePolicy,
    pub cache_openly_readable: bool,
    pub limits: InvocationLimits,
    /// Internal dispatch capability (pipelines and composition).
    pub requester: Option<Arc<dyn Requester>>,
    /// Control-plane capability (`services` self-config only).
    pub control: Option<Arc<dyn crate::runtime::TenantControl>>,
    /// Tenant CORS policy (the auth service consults it for cookie
    /// attributes; enforcement is the host's).
    pub cors: Arc<crate::wrapper::CorsPolicy>,
    /// Tenant-level retry default (PRD §7.3 resolution chain).
    pub tenant_retry: Option<RetryPolicy>,
    /// Tenant operator roles (`operatorRoles`) — the principals permitted to
    /// change authorization config. Consulted where a service guards
    /// authority-defining writes (e.g. the `data` service gates `.schema.json`
    /// writes under `fieldLevelAuthz`). Empty/None ⇒ no API operator.
    pub operator_roles: Option<String>,
    /// Pipeline wall-clock budget (PRD §9.3: 120 s default).
    pub pipeline_wall_clock: std::time::Duration,
    /// Application-log emit handle (PRD §14), bound to this mount's
    /// tenant/mount/service. Always present (a no-op when the node sink is
    /// Null); not a grant — the host stamps identity, so a service can only
    /// write its own stamped lines.
    pub logger: crate::logging::ServiceLogger,
    /// Log read-back capability — granted only to `log` reader mounts
    /// (`None` elsewhere). Reading logs back is sensitive; writing is not.
    pub log_store: Option<Arc<dyn crate::logging::LogStore>>,
    /// External-catalogue fetch capability — granted only to the `services`
    /// self-config mount (`None` elsewhere). Bounded by the operator
    /// host-allowlist; `None` also when no allowlist is configured.
    pub catalogue: Option<Arc<dyn catalogue::CatalogueClient>>,
    /// Snapshot of the node's built-in adapter registry — granted only to the
    /// `services` mount, so it can list selectable built-in adapters.
    pub builtin_adapters: Option<crate::adapters::BuiltinRegistry>,
    /// Snapshot of the node's infra set — granted only to the `services` mount,
    /// so it can list the infras a tenant may consume (secrets redacted).
    pub infras: Option<Arc<crate::infra::InfraSet>>,
    /// Tenant secrets this mount is granted (resolved from the mount's `secrets`
    /// grant against the tenant `secrets` block; default-deny). Host-side only —
    /// never exposed to sandboxed guests. The `pipeline` service binds these as
    /// `$<name>` variables for inline `$hmacVerify`.
    pub secrets: Option<serde_json::Map<String, serde_json::Value>>,
    /// Resolved outbound credential injectors, keyed by capability (grant) name.
    /// Built host-side at tenant build from each `httpOut` grant's `inject` ref
    /// (operator `infra:` strategy, or an inline strategy drawing on granted
    /// `secret:` values). The secret material lives only here — never in
    /// `config` — and is applied to the request inside the grant target, before
    /// it leaves the host. Empty when no grant declares `inject`.
    pub outbound_injectors:
        std::collections::HashMap<String, Arc<crate::adapters::CredentialInjector>>,
}

/// A unit of behavior handling messages at a mount: Message → Message.
#[async_trait]
pub trait Service: Send + Sync {
    async fn handle(&self, msg: Message, ctx: &ServiceContext) -> Result<Message, RsError>;

    /// A service that authenticates requests returns itself here; the host
    /// then offers every external request to it ([`crate::authn`]).
    fn authenticator(&self) -> Option<&dyn crate::authn::Authenticator> {
        None
    }

    /// Names under the site-root `/.well-known/` (RFC 8615) this service
    /// answers, such as `oauth-authorization-server`. The host routes
    /// `GET /.well-known/<name>[/…]` to the mount with `service_path` set to
    /// the whole request path; `rs2` is the host's own and can't be claimed.
    fn well_known(&self) -> &'static [&'static str] {
        &[]
    }
}

/// Whether an `If-None-Match` header value matches the resource's ETag
/// (list-aware; weak validators compare by value; `*` matches anything).
pub(crate) fn if_none_match_hits(if_none_match: Option<&str>, etag: &str) -> bool {
    let Some(inm) = if_none_match else {
        return false;
    };
    inm.split(',')
        .map(str::trim)
        .any(|candidate| candidate == "*" || candidate.trim_start_matches("W/") == etag)
}

/// The bare version inside an entity tag: optional weak prefix, optional
/// quotes. Config `If-Match` names an opaque version, and an intermediary
/// that recompresses a response rewrites the strong `"v"` it was given to
/// `W/"v"` (Cloudflare does this whenever it compresses, so every
/// gzip-accepting client sees it); the client echoes back what it received
/// and still means that same version.
pub(crate) fn etag_version(raw: &str) -> &str {
    raw.trim().trim_start_matches("W/").trim_matches('"')
}

/// Parse a store write's conditional headers into a [`WritePrecondition`].
/// `If-None-Match: *` (create-only) takes precedence over `If-Match`.
pub(crate) fn write_precondition(msg: &Message) -> WritePrecondition {
    if let Some(inm) = msg.header("if-none-match") {
        if inm.split(',').map(str::trim).any(|c| c == "*") {
            return WritePrecondition::IfNoneMatchStar;
        }
    }
    match msg.header("if-match") {
        Some(im) => WritePrecondition::IfMatch(im.to_string()),
        None => WritePrecondition::None,
    }
}

/// Parse `$take`/`$skip` pagination query params with bounded defaults.
pub(crate) fn pagination(msg: &Message) -> (usize, usize) {
    let take = msg
        .url
        .query_param("$take")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(1000)
        .min(10_000);
    let skip = msg
        .url
        .query_param("$skip")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    (take, skip)
}
