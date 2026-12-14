//! rs2-server: the supported v1 packaging of `rs2-core` (PRD 5.1) —
//! a hyper HTTP listener + config loading + adapter wiring + ops endpoints.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use http::{Response, StatusCode};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use std::time::Duration;

use tokio::net::TcpListener;

use rs2_core::message::{Body, MediaType, Message, Provenance};
use rs2_core::router::Tenancy;
use rs2_core::runtime::ConfigLoader;
use rs2_core::tenant::{Adapters, TenantConfig};
use rs2_core::wrapper::LimitTable;
use rs2_core::{RsError, Runtime};

mod websocket;

/// Successor to Restspace's `serverConfig.json` (PRD 13), v1 subset.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ServerConfig {
    #[serde(default = "default_listen")]
    listen: String,
    tenancy: TenancyConfig,
    /// Root directory for the local-fs file store adapter.
    #[serde(default = "default_file_root")]
    file_root: String,
    /// Root directory for the file-backed `data` adapter (`builtin:file`),
    /// kept separate from `fileRoot` so records (which may hold secrets like
    /// password hashes) are never browsable through a `file` mount.
    #[serde(default = "default_data_root")]
    data_root: String,
    /// Directory holding `<tenant>.json` tenant configs.
    #[serde(default = "default_tenants_dir")]
    tenants_dir: String,
    /// Logging (PRD §14): where logs physically go is operator config.
    #[serde(default)]
    logging: LoggingConfig,
    /// Operator allowlist of catalogue/bundle hosts the host may fetch from
    /// (wildcard `*.suffix` patterns). Empty ⇒ external catalogues are off,
    /// regardless of what tenants register. Bounds SSRF.
    #[serde(default)]
    catalogue_hosts: Vec<String>,
    /// Optional admin seeded at startup so a locked-down `services` mount has
    /// an operator principal to manage it (single-tenant). The env vars
    /// `RS2_ADMIN_EMAIL`/`RS2_ADMIN_PASSWORD`/`RS2_ADMIN_ROLES` override these
    /// on-disk values.
    #[serde(default)]
    bootstrap_admin: Option<BootstrapAdmin>,
    /// Operator infras (PRD §9.1): named partial adapter configs (with baked-in
    /// secrets) tenants reference as `infra:<name>`. A missing file ⇒ no infras.
    #[serde(default = "default_infras_path")]
    infras_path: String,
    /// Token gating `POST /admin/reload-infras`. `RS2_ADMIN_TOKEN` overrides
    /// this; with neither set the admin endpoint is disabled (503).
    #[serde(default)]
    admin_token: Option<String>,
    /// Host limit ceilings (PRD §9.3). Absent fields keep their defaults; the
    /// resulting table is what `/.well-known/rs2/services` advertises.
    #[serde(default)]
    limits: LimitsConfig,
}

/// Operator overrides for the host limit table. Every field is optional and
/// named as discovery reports it, so what an operator writes here is what
/// clients read back. A deployment whose platform enforces a lower ceiling
/// than RS2's own sets the matching field, so RS2's limit is the one that
/// binds and the breach arrives as a `limit_exceeded` naming it (the
/// Cloudflare host's `outboundCalls` vs. the Workers plan's subrequest cap is
/// the case that prompted this — cloudflare.md decision 44).
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LimitsConfig {
    wall_clock_service_ms: Option<u64>,
    wall_clock_pipeline_ms: Option<u64>,
    memory_bytes: Option<u64>,
    materialized_body_bytes: Option<u64>,
    tenant_concurrency: Option<usize>,
    outbound_calls: Option<u32>,
    max_depth: Option<u16>,
    breaker_threshold: Option<u32>,
    breaker_window_ms: Option<u64>,
    breaker_cooldown_ms: Option<u64>,
    ws_message_bytes: Option<u64>,
    ws_messages_in_flight: Option<u32>,
    ws_messages_per_second: Option<u32>,
    ws_sockets_per_tenant: Option<usize>,
}

impl LimitsConfig {
    /// The default table with this config's overrides applied. A zero is
    /// rejected rather than silently taken: a limit of 0 admits nothing.
    fn table(&self) -> Result<LimitTable, String> {
        let mut t = LimitTable::default();
        fn positive<T: PartialEq + Default + std::fmt::Debug>(
            name: &str,
            v: Option<T>,
        ) -> Result<Option<T>, String> {
            match v {
                Some(x) if x == T::default() => {
                    Err(format!("serverConfig limits.{name} must be > 0"))
                }
                other => Ok(other),
            }
        }
        if let Some(ms) = positive("wallClockServiceMs", self.wall_clock_service_ms)? {
            t.wall_clock_service = Duration::from_millis(ms);
        }
        if let Some(ms) = positive("wallClockPipelineMs", self.wall_clock_pipeline_ms)? {
            t.wall_clock_pipeline = Duration::from_millis(ms);
        }
        if let Some(v) = positive("memoryBytes", self.memory_bytes)? {
            t.memory_bytes = v;
        }
        if let Some(v) = positive("materializedBodyBytes", self.materialized_body_bytes)? {
            t.materialized_body_bytes = v;
        }
        if let Some(v) = positive("tenantConcurrency", self.tenant_concurrency)? {
            t.tenant_concurrency = v;
        }
        if let Some(v) = positive("outboundCalls", self.outbound_calls)? {
            t.outbound_calls = v;
        }
        if let Some(v) = positive("maxDepth", self.max_depth)? {
            t.max_depth = v;
        }
        if let Some(v) = positive("breakerThreshold", self.breaker_threshold)? {
            t.breaker_threshold = v;
        }
        if let Some(ms) = positive("breakerWindowMs", self.breaker_window_ms)? {
            t.breaker_window = Duration::from_millis(ms);
        }
        if let Some(ms) = positive("breakerCooldownMs", self.breaker_cooldown_ms)? {
            t.breaker_cooldown = Duration::from_millis(ms);
        }
        if let Some(v) = positive("wsMessageBytes", self.ws_message_bytes)? {
            t.ws_message_bytes = v;
        }
        if let Some(v) = positive("wsMessagesInFlight", self.ws_messages_in_flight)? {
            t.ws_messages_in_flight = v;
        }
        if let Some(v) = positive("wsMessagesPerSecond", self.ws_messages_per_second)? {
            t.ws_messages_per_second = v;
        }
        if let Some(v) = positive("wsSocketsPerTenant", self.ws_sockets_per_tenant)? {
            t.ws_sockets_per_tenant = v;
        }
        Ok(t)
    }
}

/// Bootstrap admin (PRD §10.5). Env vars
/// `RS2_ADMIN_EMAIL`/`RS2_ADMIN_PASSWORD`/`RS2_ADMIN_ROLES` take precedence over
/// these; prefer env for the password so it never lands in the config file at
/// rest.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BootstrapAdmin {
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    password: Option<String>,
    /// Space-separated roles; absent or blank ⇒ `DEFAULT_ADMIN_ROLES`. A tenant
    /// with its own role names sets this, including one of its `operatorRoles`.
    #[serde(default)]
    roles: Option<String>,
}

/// The roles to seed: env over config over the built-in default, where a blank
/// value counts as unset.
fn bootstrap_roles(env: Option<String>, configured: Option<&str>) -> String {
    [env.as_deref(), configured]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|s| !s.is_empty())
        .unwrap_or(rs2_core::services::auth::DEFAULT_ADMIN_ROLES)
        .to_string()
}

/// Node logging configuration. Absent ⇒ file sink at `./logs`, Info floor.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoggingConfig {
    /// `"file"` (default) writes per-tenant NDJSON; `"none"` disables.
    #[serde(default = "default_log_sink")]
    sink: String,
    #[serde(default)]
    file: FileLogConfig,
    /// Boundary-log severity floor (`debug|info|warn|error`); 5xx always emit.
    #[serde(default = "default_log_level")]
    level: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileLogConfig {
    #[serde(default = "default_log_path")]
    path: String,
    #[serde(default = "default_log_max_bytes")]
    max_bytes: u64,
    #[serde(default = "default_log_backups")]
    backups: usize,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        LoggingConfig {
            sink: default_log_sink(),
            file: FileLogConfig::default(),
            level: default_log_level(),
        }
    }
}

impl Default for FileLogConfig {
    fn default() -> Self {
        FileLogConfig {
            path: default_log_path(),
            max_bytes: default_log_max_bytes(),
            backups: default_log_backups(),
        }
    }
}

fn default_listen() -> String {
    "127.0.0.1:3100".to_string()
}
fn default_file_root() -> String {
    "./data".to_string()
}
fn default_data_root() -> String {
    "./data-store".to_string()
}
fn default_tenants_dir() -> String {
    "./tenants".to_string()
}
fn default_infras_path() -> String {
    "./infras.json".to_string()
}
fn default_log_sink() -> String {
    "file".to_string()
}
fn default_log_level() -> String {
    "info".to_string()
}
fn default_log_path() -> String {
    "./logs".to_string()
}
fn default_log_max_bytes() -> u64 {
    8 * 1024 * 1024
}
fn default_log_backups() -> usize {
    5
}

#[derive(Debug, Deserialize)]
#[serde(tag = "mode")]
enum TenancyConfig {
    #[serde(rename = "single")]
    Single { tenant: String },
    // `rename_all` must sit on the variant: on the enum it renames variant
    // names only, silently ignoring `domainMap`/`mainDomain` (both optional) —
    // which made every multi-tenant host resolve to "no tenant".
    #[serde(rename = "multi", rename_all = "camelCase")]
    Multi {
        #[serde(default, alias = "domain_map")]
        domain_map: HashMap<String, String>,
        #[serde(alias = "main_domain")]
        main_domain: Option<String>,
    },
}

/// File-backed infra source: reads the operator's `infras.json` on demand
/// (so `POST /admin/reload-infras` always picks up edits). A missing file is
/// an empty set — infras are optional; only malformed JSON is an error.
struct FileInfraLoader {
    path: PathBuf,
}

impl rs2_core::infra::InfraLoader for FileInfraLoader {
    fn load(&self) -> Result<rs2_core::infra::InfraSet, RsError> {
        let text = match std::fs::read_to_string(&self.path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(rs2_core::infra::InfraSet::default())
            }
            Err(e) => {
                return Err(RsError::internal(format!(
                    "cannot read infras file '{}': {e}",
                    self.path.display()
                )))
            }
        };
        let value: serde_json::Value = serde_json::from_str(&text)
            .map_err(|e| RsError::bad_request(format!("invalid infras.json: {e}")))?;
        rs2_core::infra::InfraSet::from_json(value)
    }
}

/// File-backed tenant config store: `<tenants_dir>/<tenant>.json`.
struct FileConfigLoader {
    dir: PathBuf,
}

impl FileConfigLoader {
    fn tenant_path(&self, tenant: &str) -> Result<PathBuf, RsError> {
        if tenant.contains(['/', '\\', '.']) {
            return Err(RsError::bad_request("invalid tenant name"));
        }
        Ok(self.dir.join(format!("{tenant}.json")))
    }

    /// Config version for optimistic concurrency: content hash.
    fn version_of(text: &str) -> String {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        text.hash(&mut hasher);
        format!("{:016x}", hasher.finish())
    }
}

#[async_trait]
impl ConfigLoader for FileConfigLoader {
    async fn load_tenant(&self, tenant: &str) -> Result<TenantConfig, RsError> {
        let path = self.tenant_path(tenant)?;
        let text = tokio::fs::read_to_string(&path)
            .await
            .map_err(|_| RsError::not_found(format!("unknown tenant '{tenant}'")))?;
        serde_json::from_str(&text)
            .map_err(|e| RsError::internal(format!("tenant config for '{tenant}' is invalid: {e}")))
    }

    /// Enumerate `<dir>/<tenant>.json` files (skip write-then-rename temps) so
    /// the scheduler can discover all tenants of this node.
    async fn list_tenants(&self) -> Result<Vec<String>, RsError> {
        let mut out = Vec::new();
        let mut rd = match tokio::fs::read_dir(&self.dir).await {
            Ok(rd) => rd,
            Err(_) => return Ok(out),
        };
        while let Ok(Some(entry)) = rd.next_entry().await {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.ends_with(".json.tmp") {
                continue;
            }
            if let Some(stem) = name.strip_suffix(".json") {
                if !stem.is_empty() {
                    out.push(stem.to_string());
                }
            }
        }
        Ok(out)
    }

    async fn load_raw(&self, tenant: &str) -> Result<(serde_json::Value, String), RsError> {
        let path = self.tenant_path(tenant)?;
        let text = tokio::fs::read_to_string(&path)
            .await
            .map_err(|_| RsError::not_found(format!("unknown tenant '{tenant}'")))?;
        let value = serde_json::from_str(&text).map_err(|e| {
            RsError::internal(format!("tenant config for '{tenant}' is invalid: {e}"))
        })?;
        Ok((value, Self::version_of(&text)))
    }

    async fn save_raw(
        &self,
        tenant: &str,
        config: &serde_json::Value,
        expected_version: Option<&str>,
    ) -> Result<String, RsError> {
        let path = self.tenant_path(tenant)?;
        if let Some(expected) = expected_version {
            let current = tokio::fs::read_to_string(&path).await.unwrap_or_default();
            if Self::version_of(&current) != expected {
                return Err(RsError::conflict(
                    "config version mismatch (If-Match): reload and reapply",
                ));
            }
        }
        let text =
            serde_json::to_string_pretty(config).map_err(|e| RsError::internal(e.to_string()))?;
        // Write-then-rename so a crash never leaves a torn config.
        let tmp = self.dir.join(format!("{tenant}.json.tmp"));
        tokio::fs::write(&tmp, &text)
            .await
            .map_err(|e| RsError::internal(format!("config write failed: {e}")))?;
        if tokio::fs::rename(&tmp, &path).await.is_err() {
            // Windows rename-over-existing: remove target first.
            let _ = tokio::fs::remove_file(&path).await;
            tokio::fs::rename(&tmp, &path)
                .await
                .map_err(|e| RsError::internal(format!("config rename failed: {e}")))?;
        }
        Ok(Self::version_of(&text))
    }
}

fn hyper_request_to_message(req: hyper::Request<Incoming>, tenant: &str) -> Message {
    let (parts, body) = req.into_parts();
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());
    let mut msg = Message::request(parts.method, &path_and_query, tenant);
    let media_type = parts
        .headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(MediaType::parse)
        .unwrap_or_else(MediaType::octet_stream);
    let size = parts
        .headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    msg.headers = parts.headers;
    let has_body = size.map(|s| s > 0).unwrap_or(true);
    if has_body && msg.method != http::Method::GET && msg.method != http::Method::HEAD {
        let stream = http_body_util::BodyStream::new(body)
            .filter_map(|frame| async move {
                match frame {
                    Ok(f) => f.into_data().ok().map(Ok),
                    Err(e) => Some(Err(std::io::Error::other(e))),
                }
            })
            .boxed();
        // Ingress bodies are Ephemeral: no replayable source (PRD 6.3).
        msg.body = Some(Body::from_stream(
            stream,
            media_type,
            size,
            Provenance::Ephemeral,
        ));
    }
    msg
}

type OutBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

/// A response with no representation at all (a 101 handshake, `/healthz`).
fn empty_body() -> OutBody {
    http_body_util::Empty::new()
        .map_err(std::io::Error::other)
        .boxed_unsync()
}

fn message_to_hyper_response(msg: Message) -> Response<OutBody> {
    let status = msg.status.unwrap_or(StatusCode::OK);
    let mut builder = Response::builder().status(status);
    if let Some(headers) = builder.headers_mut() {
        *headers = msg.headers.clone();
    }
    match msg.body {
        None => builder
            .body(
                http_body_util::Empty::new()
                    .map_err(std::io::Error::other)
                    .boxed_unsync(),
            )
            .unwrap(),
        Some(body) => {
            let media_type = body.media_type.to_string();
            let size = body.size;
            let stream = body
                .into_stream()
                .map(|chunk| chunk.map(hyper::body::Frame::data));
            let mut resp = builder
                .body(BodyExt::boxed_unsync(StreamBody::new(stream)))
                .unwrap();
            resp.headers_mut().insert(
                http::header::CONTENT_TYPE,
                http::HeaderValue::from_str(&media_type)
                    .unwrap_or(http::HeaderValue::from_static("application/octet-stream")),
            );
            if let Some(s) = size {
                resp.headers_mut()
                    .insert(http::header::CONTENT_LENGTH, http::HeaderValue::from(s));
            }
            resp
        }
    }
}

/// A small fixed-body ops response (plain text / JSON), outside tenant routing.
fn ops_response(status: StatusCode, content_type: &'static str, body: String) -> Response<OutBody> {
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, content_type)
        .body(
            http_body_util::Full::new(Bytes::from(body))
                .map_err(std::io::Error::other)
                .boxed_unsync(),
        )
        .unwrap()
}

/// Constant-time equality (no `subtle` dep): compares every byte so timing
/// doesn't leak how much of the token matched. Unequal lengths fail fast — the
/// length isn't the secret.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// The bearer/token presented for a node admin request: `Authorization: Bearer
/// <t>` or `X-Admin-Token: <t>`.
fn presented_admin_token(req: &hyper::Request<Incoming>) -> Option<String> {
    if let Some(v) = req
        .headers()
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(tok) = v.strip_prefix("Bearer ") {
            return Some(tok.trim().to_string());
        }
    }
    req.headers()
        .get("x-admin-token")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}

/// The operator gate shared by every `/admin/*` endpoint: 503 when no token
/// is configured, 401 on a missing or wrong one. `None` means "carry on".
fn admin_gate(
    req: &hyper::Request<Incoming>,
    admin_token: Option<&str>,
) -> Option<Response<OutBody>> {
    let Some(expected) = admin_token else {
        return Some(ops_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "text/plain",
            "admin endpoint disabled: set RS2_ADMIN_TOKEN or serverConfig.adminToken\n".to_string(),
        ));
    };
    match presented_admin_token(req) {
        Some(t) if constant_time_eq(t.as_bytes(), expected.as_bytes()) => None,
        _ => Some(ops_response(
            StatusCode::UNAUTHORIZED,
            "text/plain",
            "missing or invalid admin token\n".to_string(),
        )),
    }
}

fn problem_response(err: RsError) -> Response<OutBody> {
    ops_response(
        StatusCode::from_u16(err.status).unwrap_or(StatusCode::BAD_REQUEST),
        "application/problem+json",
        err.to_problem_json("-", "-").to_string(),
    )
}

/// `GET /admin/domains[/<host>]` (cloudflare.md §B.5): the **read** half of
/// the domain-attachment contract, answered from the static tenancy map.
///
/// Attaching a domain is a write to the tenancy map plus a certificate, and
/// this host has neither a writable map (it is `serverConfig.tenancy`, loaded
/// at startup) nor inbound TLS of its own (a reverse proxy terminates it). So
/// the write half is a declared 501 `provider_unavailable` naming the file to
/// edit, rather than a half-working endpoint — while the read half answers in
/// exactly the shape the Worker host uses, so a client listing a tenant's
/// domains never has to know which host it is talking to.
fn domains_endpoint(
    runtime: &Arc<Runtime>,
    req: &hyper::Request<Incoming>,
    path: &str,
) -> Response<OutBody> {
    let rest = path.trim_start_matches("/admin/domains");
    let host = rest.trim_start_matches('/');
    if host.is_empty() {
        if req.method() != http::Method::GET {
            return ops_response(
                StatusCode::METHOD_NOT_ALLOWED,
                "text/plain",
                "GET only\n".to_string(),
            );
        }
        let domains: Vec<_> = runtime
            .mapped_domains()
            .into_iter()
            .map(|(host, tenant)| serde_json::json!({ "host": host, "tenant": tenant, "status": "active" }))
            .collect();
        return ops_response(
            StatusCode::OK,
            "application/json",
            serde_json::json!({ "domains": domains }).to_string(),
        );
    }
    // No percent-decoding: a valid host name has nothing to decode, so an
    // encoded one is simply not attached.
    let host = host.to_ascii_lowercase();
    match *req.method() {
        http::Method::GET => match runtime.mapped_domain(&host) {
            // Already routing, so `active` with nothing left to publish —
            // `liveAttachment()` on the Worker side.
            Some(tenant) => ops_response(
                StatusCode::OK,
                "application/json",
                serde_json::json!({
                    "host": host,
                    "tenant": tenant,
                    "status": "active",
                    "dnsRecords": [],
                    "nextStep": format!("nothing to do: {host} is live and serving tenant '{tenant}'"),
                    "provider": { "name": "static", "detail": null },
                })
                .to_string(),
            ),
            None => problem_response(RsError::not_found(format!("no domain '{host}'"))),
        },
        http::Method::PUT | http::Method::DELETE => problem_response(RsError::provider_unavailable(
            format!(
                "this host attaches domains through its configuration, not over HTTP: \
                 edit `serverConfig.tenancy.domainMap` (or `mainDomain`) and restart to \
                 attach '{host}'"
            ),
        )),
        _ => ops_response(
            StatusCode::METHOD_NOT_ALLOWED,
            "text/plain",
            "GET, PUT, DELETE only\n".to_string(),
        ),
    }
}

async fn serve_request(
    runtime: Arc<Runtime>,
    admin_token: Option<Arc<str>>,
    mut req: hyper::Request<Incoming>,
) -> Response<OutBody> {
    let path = req.uri().path();
    // Ops endpoints (PRD 14), outside tenant routing.
    if path == "/healthz" || path == "/readyz" {
        return Response::builder()
            .status(StatusCode::OK)
            .body(
                http_body_util::Full::new(Bytes::from_static(b"ok"))
                    .map_err(std::io::Error::other)
                    .boxed_unsync(),
            )
            .unwrap();
    }
    // Node admin: the domain read API (§B.5) and reloading infras without
    // restarting (PRD §9.1). Operator-gated by the admin token; disabled
    // (503) when no token is configured.
    if path == "/admin/domains" || path.starts_with("/admin/domains/") {
        if let Some(denied) = admin_gate(&req, admin_token.as_deref()) {
            return denied;
        }
        return domains_endpoint(&runtime, &req, path);
    }
    if path == "/admin/reload-infras" {
        if req.method() != http::Method::POST {
            return ops_response(
                StatusCode::METHOD_NOT_ALLOWED,
                "text/plain",
                "POST only\n".to_string(),
            );
        }
        if let Some(denied) = admin_gate(&req, admin_token.as_deref()) {
            return denied;
        }
        return match runtime.reload_infras().await {
            Ok(names) => ops_response(
                StatusCode::OK,
                "application/json",
                serde_json::json!({ "loaded": names.len(), "names": names }).to_string(),
            ),
            Err(e) => ops_response(
                StatusCode::from_u16(e.status).unwrap_or(StatusCode::BAD_REQUEST),
                "application/problem+json",
                e.to_problem_json("-", "-").to_string(),
            ),
        };
    }
    let host = req
        .headers()
        .get(http::header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some(tenant) = runtime.resolve_tenant(host) else {
        let problem = RsError::not_found(format!("no tenant for host '{host}'"))
            .to_problem_json("-", "-")
            .to_string();
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(http::header::CONTENT_TYPE, "application/problem+json")
            .body(
                http_body_util::Full::new(Bytes::from(problem))
                    .map_err(std::io::Error::other)
                    .boxed_unsync(),
            )
            .unwrap();
    };
    // Inbound WebSockets (`docs/agents/websocket.md`): the upgrade handle has
    // to be taken while we still own the request, before the conversion
    // consumes it — but nothing is upgraded until `dispatch` has authorized the
    // GET and answered a 101 marker. A mount without the flag (or a failed
    // authorization) simply answers as the ordinary HTTP request it is, and the
    // handle is dropped unused.
    let upgrade = websocket::is_upgrade(&req).then(|| {
        (
            websocket::Handshake::capture(req.headers()),
            hyper::upgrade::on(&mut req),
        )
    });
    let msg = hyper_request_to_message(req, &tenant);
    let trace_id = msg.trace.trace_id.clone();
    let out = runtime.handle(msg).await;
    let mut resp = match upgrade {
        Some((handshake, on_upgrade)) if out.socket_accept.is_some() => {
            match websocket::accept(&runtime, out, handshake, on_upgrade) {
                Ok(resp) => resp,
                Err(err) => problem_response(err),
            }
        }
        _ => message_to_hyper_response(out),
    };
    if let Ok(v) = http::HeaderValue::from_str(&trace_id) {
        resp.headers_mut().insert("x-trace-id", v);
    }
    resp
}

/// Seed a single bootstrap admin into the tenant's user dataset at startup
/// (PRD §10.5/§10.6), breaking the config-plane chicken-and-egg: a locked
/// `services` mount needs an `A`-role principal, which needs a user record,
/// which a locked `data` mount won't accept over the wire. We write it
/// straight through the data adapter instead.
///
/// Credentials resolve env-first (`RS2_ADMIN_EMAIL`/`RS2_ADMIN_PASSWORD`),
/// then the `bootstrapAdmin` config block; both absent ⇒ no-op (opt-in).
/// Written through the node's default data store — the same store `auth` reads
/// `userDataset` from — so with the file-backed default the admin (and any
/// runtime change to it) persists across restarts. Seeds only when the record
/// is absent, so a rotated password is never clobbered. Single-tenant only —
/// `run` doesn't enumerate tenants in multi-tenant mode, where each tenant's
/// admin is seeded out of band.
async fn seed_bootstrap_admin(
    tenancy: &Tenancy,
    bootstrap: Option<&BootstrapAdmin>,
    loader: &FileConfigLoader,
    data: &Arc<dyn rs2_core::capabilities::DataStore>,
) -> Result<(), Box<dyn std::error::Error>> {
    // Env wins over config; an empty value counts as unset.
    fn resolve(env: &str, configured: Option<&String>) -> Option<String> {
        std::env::var(env)
            .ok()
            .or_else(|| configured.cloned())
            .filter(|s| !s.is_empty())
    }
    let email = resolve("RS2_ADMIN_EMAIL", bootstrap.and_then(|b| b.email.as_ref()));
    let password = resolve(
        "RS2_ADMIN_PASSWORD",
        bootstrap.and_then(|b| b.password.as_ref()),
    );

    let (email, password) = match (email, password) {
        (None, None) => return Ok(()), // opted out
        (Some(email), Some(password)) => (email, password),
        _ => {
            return Err("bootstrap admin: set both an email and a password \
                        (RS2_ADMIN_EMAIL/RS2_ADMIN_PASSWORD or the bootstrapAdmin config block), \
                        or neither"
                .into())
        }
    };

    let roles = bootstrap_roles(
        std::env::var("RS2_ADMIN_ROLES").ok(),
        bootstrap.and_then(|b| b.roles.as_deref()),
    );

    let tenant = match tenancy {
        Tenancy::Single { tenant } => tenant.clone(),
        Tenancy::Multi { .. } => {
            eprintln!(
                "bootstrapAdmin is ignored in multi-tenant mode; seed each tenant's admin out of band"
            );
            return Ok(());
        }
    };

    // The auth service mints tokens from the user record's roles; with no
    // jwtSecret it can't, so seeding would be pointless. Fail loudly.
    let (raw, _) = loader
        .load_raw(&tenant)
        .await
        .map_err(|e| format!("bootstrap admin: cannot load tenant '{tenant}' config: {e}"))?;
    let auth = raw.get("auth");
    let jwt_present = auth
        .and_then(|a| a.get("jwtSecret"))
        .and_then(|v| v.as_str())
        .map(|s| !s.is_empty())
        .unwrap_or(false);
    if !jwt_present {
        return Err(format!(
            "bootstrap admin set but tenant '{tenant}' has no auth.jwtSecret — \
             login can't mint tokens; add one before seeding"
        )
        .into());
    }
    let dataset = auth
        .and_then(|a| a.get("userDataset"))
        .and_then(|v| v.as_str())
        .unwrap_or("users")
        .to_string();

    // Seed-if-absent: never overwrite an existing record.
    if data.get(&tenant, &dataset, &email).await.is_ok() {
        println!("bootstrap admin '{email}' already present in '{dataset}'; leaving as-is");
        return Ok(());
    }
    let record = serde_json::json!({
        "passwordHash": rs2_core::services::auth::hash_password(&password)?,
        "roles": roles,
        "kind": "user",
    });
    data.put(&tenant, &dataset, &email, record).await?;
    println!(
        "seeded bootstrap admin '{email}' (roles: {roles}) into dataset '{dataset}' of tenant '{tenant}'"
    );
    Ok(())
}

/// Resolve a config-relative path against `base` (the config file's directory),
/// so paths in `serverConfig.json` are interpreted relative to the config file
/// — never the process CWD, which a long-running `rs2 dev` can't control and
/// which silently pointed `tenantsDir` at the wrong place. Absolute paths pass
/// through unchanged.
fn resolve_against(base: &Path, path: &str) -> String {
    let p = Path::new(path);
    if p.is_absolute() {
        path.to_string()
    } else {
        base.join(p).to_string_lossy().into_owned()
    }
}

/// Run the server from a config file path. Also the `rs2 dev` entry point.
pub async fn run(config_path: &str) -> Result<(), Box<dyn std::error::Error>> {
    let config_text = std::fs::read_to_string(config_path)
        .map_err(|e| format!("cannot read server config '{config_path}': {e}"))?;
    let mut config: ServerConfig = serde_json::from_str(&config_text)
        .map_err(|e| format!("invalid server config '{config_path}': {e}"))?;

    // Anchor relative paths to the config file's directory, not the CWD. We
    // canonicalize the config path (it exists — we just read it) to get an
    // absolute base, then rewrite the path-bearing fields in place.
    let config_abs = std::fs::canonicalize(config_path)
        .map_err(|e| format!("cannot resolve server config path '{config_path}': {e}"))?;
    let base_dir = config_abs
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    config.tenants_dir = resolve_against(&base_dir, &config.tenants_dir);
    config.file_root = resolve_against(&base_dir, &config.file_root);
    config.data_root = resolve_against(&base_dir, &config.data_root);
    config.logging.file.path = resolve_against(&base_dir, &config.logging.file.path);
    config.infras_path = resolve_against(&base_dir, &config.infras_path);

    let tenancy = match config.tenancy {
        TenancyConfig::Single { tenant } => Tenancy::Single { tenant },
        TenancyConfig::Multi {
            domain_map,
            main_domain,
        } => Tenancy::Multi {
            domain_map,
            main_domain,
        },
    };
    // Log sink (PRD §14): file store (default) or a no-op. The severity floor
    // governs boundary-log volume; 5xx always emit.
    let log_level = rs2_core::logging::Severity::parse(&config.logging.level)
        .unwrap_or(rs2_core::logging::Severity::Info);
    let log_store: Arc<dyn rs2_core::logging::LogStore> = match config.logging.sink.as_str() {
        "none" => Arc::new(rs2_core::logging::NullLogStore),
        _ => Arc::new(rs2_core::adapters::FileLogStore::new(
            &config.logging.file.path,
            config.logging.file.max_bytes,
            config.logging.file.backups,
        )),
    };

    // The node's default data store is file-backed (durable) over `dataRoot`,
    // kept separate from the file store's `fileRoot` so records — which can
    // hold secrets like password hashes — are never browsable through a `file`
    // mount. Seeded users and runtime writes therefore survive restarts.
    // `builtin:file` selects the same backend explicitly; `builtin:mem` remains
    // available for ephemeral data.
    let data_fs: Arc<dyn rs2_core::capabilities::FileStore> =
        Arc::new(rs2_core::adapters::LocalFsFileStore::new(&config.data_root));
    let mut adapters = Adapters::new(
        Arc::new(rs2_core::adapters::LocalFsFileStore::new(&config.file_root)),
        Arc::new(rs2_core::adapters::FileDataStore::new(data_fs.clone())),
    )
    // Outbound HTTP: granted per mount via `httpOut` allowlists (PRD §9.2).
    .with_http(Arc::new(rs2_core::adapters::UreqHttpOut::new()))
    .with_logging(log_store, log_level)
    // External-catalogue fetching, bounded by the operator host allowlist.
    .with_catalogue(config.catalogue_hosts.clone())
    // This listener can carry WebSockets (`websocket.rs`), so the node gets a
    // socket registry: `webSocket` mounts upgrade and `/.sockets/` is served.
    // Without this, `dispatch` answers an upgrade as the plain GET.
    .with_sockets();
    {
        let data_fs = data_fs.clone();
        adapters.builtins.register_data(
            "file",
            // Roots the file-backed data store under `store.root` when given, so
            // each explicit `builtin:file` mount gets an isolated physical store.
            // The "explicit selection requires a root" rule is enforced at the
            // mount layer (`data_capability` in rs2-core); without a root this
            // returns the bare node-default data store.
            Arc::new(move |cfg| {
                let backed: Arc<dyn rs2_core::capabilities::FileStore> =
                    match rs2_core::capabilities::sanitized_store_root(cfg)? {
                        Some(root) => Arc::new(rs2_core::capabilities::PrefixedFileStore::new(
                            data_fs.clone(),
                            root,
                        )),
                        None => data_fs.clone(),
                    };
                Ok(Arc::new(rs2_core::adapters::FileDataStore::new(backed))
                    as Arc<dyn rs2_core::capabilities::DataStore>)
            }),
        );
    }
    // Infras (PRD §9.1): seed from `infras.json` and keep the loader so the
    // admin endpoint can hot-reload it. A malformed file fails startup.
    let infra_loader = Arc::new(FileInfraLoader {
        path: PathBuf::from(&config.infras_path),
    });
    let infras = rs2_core::infra::InfraLoader::load(infra_loader.as_ref())
        .map_err(|e| format!("loading infras '{}': {}", config.infras_path, e.detail))?;
    if !infras.is_empty() {
        println!(
            "loaded {} infra(s): {}",
            infras.len(),
            infras.names().join(", ")
        );
    }
    let adapters = adapters.with_infras(infras).with_infra_loader(infra_loader);

    let loader = Arc::new(FileConfigLoader {
        dir: PathBuf::from(&config.tenants_dir),
    });

    // Seed the bootstrap admin (single-tenant) before serving, so a locked
    // `services` mount always has an `A`-role principal to manage it.
    seed_bootstrap_admin(
        &tenancy,
        config.bootstrap_admin.as_ref(),
        &loader,
        &adapters.data,
    )
    .await?;

    let runtime = Runtime::new(tenancy, adapters, loader, config.limits.table()?);

    // Admin token for node ops endpoints (`POST /admin/reload-infras`): env
    // first (preferred — never at rest in the config file), then config. `None`
    // ⇒ the admin endpoint is disabled.
    let admin_token: Option<Arc<str>> = std::env::var("RS2_ADMIN_TOKEN")
        .ok()
        .filter(|t| !t.is_empty())
        .or_else(|| config.admin_token.clone())
        .map(|t| Arc::from(t.as_str()));

    // Host scheduler (G1): fires mounts that declare a `schedule`. No-op when
    // none do; single-node by default (swap a shared `ScheduleStore` for HA).
    runtime.spawn_scheduler();

    let addr: SocketAddr = config.listen.parse()?;
    let listener = TcpListener::bind(addr).await?;
    println!("rs2-server listening on http://{addr}");

    serve(runtime, listener, admin_token).await?;
    Ok(())
}

/// Accept loop for an already-built runtime on an already-bound listener: the
/// packaging-free half of [`run`], so an embedder (and the integration tests)
/// can serve a runtime it constructed itself without a config file on disk.
/// Runs until the listener fails.
pub async fn serve(
    runtime: Arc<Runtime>,
    listener: TcpListener,
    admin_token: Option<Arc<str>>,
) -> std::io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let runtime = runtime.clone();
        let admin_token = admin_token.clone();
        tokio::spawn(async move {
            let io = TokioIo::new(stream);
            let service = service_fn(move |req| {
                let runtime = runtime.clone();
                let admin_token = admin_token.clone();
                async move {
                    Ok::<_, std::convert::Infallible>(
                        serve_request(runtime, admin_token, req).await,
                    )
                }
            });
            // `with_upgrades` is what makes `hyper::upgrade::on` resolve: a 101
            // hands the connection's IO to the socket task (websocket.rs).
            if let Err(e) = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .with_upgrades()
                .await
            {
                eprintln!("connection error: {e}");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rs2_core::wrapper::LimitTable;

    use super::{bootstrap_roles, constant_time_eq, ServerConfig, TenancyConfig};

    /// The documented multi-tenant config shape (manual 10.2, deploy runbook)
    /// uses camelCase `domainMap`/`mainDomain`. Both fields are optional, so a
    /// key-name regression doesn't fail parsing — it silently yields a node
    /// where no host resolves. Parse the exact documented JSON and check the
    /// fields actually land.
    #[test]
    fn multi_tenancy_parses_documented_camel_case_keys() {
        let config: ServerConfig = serde_json::from_str(
            r#"{
                "tenancy": {
                    "mode": "multi",
                    "mainDomain": "rs2.example.com",
                    "domainMap": { "api.acme.com": "acme" }
                }
            }"#,
        )
        .unwrap();
        match config.tenancy {
            TenancyConfig::Multi {
                domain_map,
                main_domain,
            } => {
                assert_eq!(main_domain.as_deref(), Some("rs2.example.com"));
                assert_eq!(
                    domain_map.get("api.acme.com").map(String::as_str),
                    Some("acme")
                );
            }
            other => panic!("expected multi tenancy, got {other:?}"),
        }
    }

    /// `limits` is the operator's ceiling knob: absent fields keep the PRD
    /// defaults, present ones land, a typo is a startup error (rather than a
    /// silently ignored key that leaves the default in force), and a zero is
    /// refused because a limit of 0 admits nothing.
    #[test]
    fn limits_override_defaults_and_reject_nonsense() {
        let config: ServerConfig = serde_json::from_str(
            r#"{ "tenancy": { "mode": "single", "tenant": "main" },
                 "limits": { "outboundCalls": 45, "wallClockServiceMs": 10000 } }"#,
        )
        .unwrap();
        let table = config.limits.table().unwrap();
        assert_eq!(table.outbound_calls, 45);
        assert_eq!(table.wall_clock_service, Duration::from_millis(10_000));
        // Untouched fields keep their defaults.
        assert_eq!(table.max_depth, LimitTable::default().max_depth);
        assert_eq!(
            table.materialized_body_bytes,
            LimitTable::default().materialized_body_bytes
        );

        let empty: ServerConfig =
            serde_json::from_str(r#"{ "tenancy": { "mode": "single", "tenant": "main" } }"#)
                .unwrap();
        let defaults = empty.limits.table().unwrap();
        assert_eq!(
            defaults.outbound_calls,
            LimitTable::default().outbound_calls
        );

        let zero: ServerConfig = serde_json::from_str(
            r#"{ "tenancy": { "mode": "single", "tenant": "main" }, "limits": { "outboundCalls": 0 } }"#,
        )
        .unwrap();
        assert!(zero.limits.table().unwrap_err().contains("outboundCalls"));

        let typo = serde_json::from_str::<ServerConfig>(
            r#"{ "tenancy": { "mode": "single", "tenant": "main" }, "limits": { "outboundCallz": 45 } }"#,
        );
        assert!(typo.is_err(), "an unknown limit name must fail startup");
    }

    #[test]
    fn bootstrap_admin_roles_resolve_env_then_config_then_default() {
        let config: ServerConfig = serde_json::from_str(
            r#"{ "tenancy": { "mode": "single", "tenant": "main" },
                 "bootstrapAdmin": { "email": "a@b.c", "roles": "owner staff" } }"#,
        )
        .unwrap();
        let admin = config.bootstrap_admin.unwrap();
        let configured = admin.roles.as_deref();

        assert_eq!(bootstrap_roles(None, None), "A E U");
        assert_eq!(bootstrap_roles(None, configured), "owner staff");
        assert_eq!(bootstrap_roles(Some("root".into()), configured), "root");
        // Blank is unset: a role-less admin could never manage the tenant.
        assert_eq!(bootstrap_roles(None, Some("  ")), "A E U");
        assert_eq!(bootstrap_roles(Some("".into()), configured), "owner staff");
    }

    #[test]
    fn constant_time_eq_matches_only_equal_bytes() {
        assert!(constant_time_eq(b"s3cr3t", b"s3cr3t"));
        assert!(!constant_time_eq(b"s3cr3t", b"s3cr3T"));
        assert!(!constant_time_eq(b"s3cr3t", b"s3cr3")); // length differs
        assert!(!constant_time_eq(b"", b"x"));
        assert!(constant_time_eq(b"", b""));
    }
}
