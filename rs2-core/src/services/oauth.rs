//! `oauth`: an OAuth 2.1 authorization server, so an MCP client (or any app
//! that can open a browser) gets a lasting, revocable credential without the
//! user pasting a token. Mounting it is what turns OAuth on.
//!
//! What a client sees (the MCP authorization spec, 2025-11-25):
//! - a 401 from a mount in `resources` carries
//!   `WWW-Authenticate: Bearer resource_metadata="…"` (this is an
//!   [`Authenticator::challenge`]);
//! - `/.well-known/oauth-protected-resource/<resource>` (RFC 9728) names this
//!   mount as its authorization server, and
//!   `/.well-known/oauth-authorization-server/<mount>` (RFC 8414) lists the
//!   endpoints (both answered through [`Service::well_known`]);
//! - `POST <mount>/register` (RFC 7591) registers a public client;
//! - `GET <mount>/authorize` is a login + consent page; approving sends a
//!   one-time code to the client's redirect URI (PKCE S256 required);
//! - `POST <mount>/token` swaps the code for an access token and a refresh
//!   token, and a refresh token for a new pair (rotated on every use);
//! - `POST <mount>/revoke` (RFC 7009) and `GET|DELETE <mount>/grants[/<id>]`
//!   end a grant.
//!
//! Credentials, each a format only this authenticator claims:
//! - access token `rs2at_<payload>.<sig>`: signed, short-lived, bound to the
//!   `resources` it was granted for (a token minted for `/mcp` is refused
//!   anywhere else), and checked against its grant on every request, so
//!   revoking a grant ends its access tokens at once;
//! - refresh token `rs2rt_<grant>_<secret>`; presenting a rotated one again
//!   revokes the grant (OAuth 2.1's reuse detection);
//! - code `rs2c_<id>_<secret>`: single use, 60 seconds.
//!
//! The service never reads password hashes: the login form is checked by an
//! internal `POST <loginMount>/login`, so lockout and hashing stay in `auth`.
//! Client, code and grant records are sealed like `apikeys` records (an HMAC
//! keyed by `auth.jwtSecret`), so one written through a `data` mount on the
//! same store grants nothing.

use async_trait::async_trait;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use http::{Method, StatusCode};
use rand::RngCore;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::authn::{AuthOutcome, Authenticator, ChallengeRequest};
use crate::crypto::canonical_json;
use crate::error::RsError;
use crate::message::{Body, MediaType, Message, Principal, Source};

use super::{Service, ServiceContext};

type HmacSha256 = Hmac<Sha256>;

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::URL_SAFE_NO_PAD;

pub const ACCESS_TOKEN_PREFIX: &str = "rs2at_";
pub const REFRESH_TOKEN_PREFIX: &str = "rs2rt_";
pub const CODE_PREFIX: &str = "rs2c_";
pub const CLIENT_ID_PREFIX: &str = "rs2cl_";
/// The principal `kind` of a request authenticated by an OAuth access token.
pub const OAUTH_KIND: &str = "oauth";

const DAY_SECS: u64 = 24 * 60 * 60;
const CODE_SECS: u64 = 60;
/// How long the consent page stays valid between GET and POST.
const TX_SECS: u64 = 600;
const MAX_REDIRECT_URIS: usize = 10;
const MAX_URI_CHARS: usize = 2000;
const MAX_NAME_CHARS: usize = 100;

const WK_AS: &str = "oauth-authorization-server";
const WK_PRM: &str = "oauth-protected-resource";

/// Who may register clients through `POST <mount>/register`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Registration {
    /// Anyone (RFC 7591 dynamic registration). A client can do nothing until
    /// a signed-in user approves it, and its self-chosen name is shown as
    /// unverified.
    Open,
    /// Only the clients listed in `clients`.
    Closed,
}

/// A client registered in config: its name is shown as verified.
#[derive(Debug, Clone, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ClientSettings {
    pub client_id: String,
    pub client_name: Option<String>,
    pub redirect_uris: Vec<String>,
}

/// `oauth` service config (beyond the base envelope).
#[derive(Debug, Clone, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", default)]
pub struct OAuthSettings {
    /// The `auth` mount the login form is checked against (default `/auth`).
    pub login_mount: String,
    /// A same-site page of your own to sign in on instead of the built-in
    /// form. A signed-out user is sent to `<loginPage>?return=<authorize
    /// URL>`; it should set the `rs-auth` cookie and go back there.
    pub login_page: Option<String>,
    /// The mounts an access token may be used on (default `["/mcp"]`). Their
    /// 401s point clients here.
    pub resources: Vec<String>,
    /// Access-token lifetime in minutes (default 60).
    pub access_minutes: u64,
    /// A refresh token lapses after this many days unused (default 30).
    pub refresh_days: u64,
    /// No grant outlives this many days from consent (default 90), so one
    /// whose owner lost a role lapses within this time.
    pub max_days: u64,
    /// `open` (default) or `closed`.
    pub registration: Registration,
    /// Clients registered in config.
    pub clients: Vec<ClientSettings>,
    /// The only roles a grant may carry (space-separated). Unset: any of the
    /// user's roles.
    pub allowed_roles: Option<String>,
    /// Prefix of the datasets holding clients, codes and grants (default
    /// `oauth`: `oauth-clients`, `oauth-codes`, `oauth-grants`).
    pub dataset: String,
}

impl Default for OAuthSettings {
    fn default() -> Self {
        OAuthSettings {
            login_mount: "/auth".into(),
            login_page: None,
            resources: vec!["/mcp".into()],
            access_minutes: 60,
            refresh_days: 30,
            max_days: 90,
            registration: Registration::Open,
            clients: vec![],
            allowed_roles: None,
            dataset: "oauth".into(),
        }
    }
}

pub struct OAuthService {
    /// The mount's base path: the issuer is the request origin plus this.
    base: String,
    settings: OAuthSettings,
    /// The tenant's `auth.jwtSecret`: signs access tokens, seals records.
    secret: String,
    resources: Vec<String>,
    allowed_roles: Option<Vec<String>>,
    /// Serialises redeeming codes and rotating refresh tokens on this node
    /// (each is a read then a write).
    redeem: tokio::sync::Mutex<()>,
}

/// A client, from config or registration.
struct Client {
    id: String,
    name: String,
    redirect_uris: Vec<String>,
    verified: bool,
}

/// An authorization request, validated. It rides the consent form sealed
/// (`tx`), so the POST can't change the client, redirect or challenge.
#[derive(Clone)]
struct AuthzRequest {
    client_id: String,
    redirect_uri: String,
    state: Option<String>,
    challenge: String,
    aud: Vec<String>,
    scope: Option<String>,
}

/// Why an authorization request stops: before the redirect URI is trusted
/// it can only be a page; after, the error goes back to the client.
enum AuthzFail {
    Page(String),
    Redirect(String),
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn random_hex(n: usize) -> String {
    let mut bytes = vec![0u8; n];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    crate::crypto::to_hex(&bytes)
}

fn random_b64(n: usize) -> String {
    let mut bytes = vec![0u8; n];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    B64.encode(bytes)
}

fn roles_of(v: &Value) -> Vec<String> {
    match v {
        Value::String(s) => s.split_whitespace().map(String::from).collect(),
        Value::Array(a) => a
            .iter()
            .filter_map(|r| r.as_str())
            .flat_map(|s| s.split_whitespace())
            .map(String::from)
            .collect(),
        _ => vec![],
    }
}

/// `application/x-www-form-urlencoded` pairs (`+` is a space, then
/// percent-decoding), in order, duplicates kept.
fn form_pairs(s: &str) -> Vec<(String, String)> {
    let decode = |part: &str| {
        percent_encoding::percent_decode_str(&part.replace('+', " "))
            .decode_utf8_lossy()
            .into_owned()
    };
    s.split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (decode(k), decode(v))
        })
        .collect()
}

/// Request parameters, by name. OAuth forbids repeating one (RFC 6749
/// §3.1), except `resource` (RFC 8707).
struct Params(Vec<(String, String)>);

impl Params {
    fn one(&self, name: &str) -> Result<Option<&str>, String> {
        let mut found = self.0.iter().filter(|(k, _)| k == name);
        let first = found.next().map(|(_, v)| v.as_str());
        if found.next().is_some() {
            return Err(format!("'{name}' is given more than once"));
        }
        Ok(first.filter(|v| !v.is_empty()))
    }

    fn all(&self, name: &str) -> Vec<&str> {
        self.0
            .iter()
            .filter(|(k, v)| k == name && !v.is_empty())
            .map(|(_, v)| v.as_str())
            .collect()
    }
}

/// A form or JSON body as parameters (the token endpoint is a form by
/// spec; JSON is accepted too).
async fn body_params(msg: &mut Message, ctx: &ServiceContext) -> Result<Params, RsError> {
    let Some(body) = msg.body.as_mut() else {
        return Ok(Params(vec![]));
    };
    if body.media_type.is_json() {
        let v = body.as_json(ctx.limits.materialized_body_bytes).await?;
        let pairs = v
            .as_object()
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| match v {
                        Value::String(s) => Some((k.clone(), s.clone())),
                        Value::Number(n) => Some((k.clone(), n.to_string())),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        return Ok(Params(pairs));
    }
    let bytes = body.materialize(ctx.limits.materialized_body_bytes).await?;
    let text = std::str::from_utf8(bytes)
        .map_err(|_| RsError::bad_request("the form body is not UTF-8"))?;
    Ok(Params(form_pairs(text)))
}

/// Percent-encode a query value.
fn pct(s: &str) -> String {
    const SET: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~');
    percent_encoding::utf8_percent_encode(s, SET).to_string()
}

fn html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn is_loopback_host(host: &str) -> bool {
    matches!(host, "localhost" | "127.0.0.1" | "[::1]")
}

/// `host` without its port.
fn host_name(authority: &str) -> &str {
    if authority.starts_with('[') {
        return authority
            .split_once(']')
            .map_or(authority, |(h, _)| &authority[..h.len() + 1]);
    }
    authority.split(':').next().unwrap_or(authority)
}

/// The site origin a request arrived at: `https://<host>`, or `http://` for
/// a loopback host (local development). Both hosts derive it this way.
fn origin_of(host: Option<&str>) -> Option<String> {
    let host = host?.trim().to_ascii_lowercase();
    if host.is_empty() || host.contains('/') {
        return None;
    }
    let scheme = if is_loopback_host(host_name(&host)) {
        "http"
    } else {
        "https"
    };
    Some(format!("{scheme}://{host}"))
}

/// `(host, path-and-query)` of an `http://` loopback redirect URI.
fn loopback_parts(uri: &str) -> Option<(&str, &str)> {
    let rest = uri.strip_prefix("http://")?;
    let split = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(split);
    let host = host_name(authority);
    is_loopback_host(host).then_some((host, tail))
}

/// Exact match, except that a loopback redirect may use any port (RFC 8252
/// §7.3: a native app gets an ephemeral one).
fn redirect_matches(registered: &str, given: &str) -> bool {
    if registered == given {
        return true;
    }
    match (loopback_parts(registered), loopback_parts(given)) {
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

/// A redirect URI a client may register: `https`, `http` on a loopback
/// host, or an app's own scheme (`cursor://…`); never a fragment.
fn check_redirect_uri(uri: &str) -> Result<(), String> {
    if uri.len() > MAX_URI_CHARS {
        return Err(format!(
            "a redirect URI is at most {MAX_URI_CHARS} characters"
        ));
    }
    if uri.contains('#') {
        return Err("a redirect URI can't have a fragment".into());
    }
    let (scheme, rest) = uri
        .split_once(':')
        .ok_or_else(|| format!("'{uri}' is not an absolute URI"))?;
    let scheme = scheme.to_ascii_lowercase();
    let scheme_ok = scheme
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase())
        && scheme
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "+-.".contains(c));
    if !scheme_ok {
        return Err(format!("'{uri}' is not an absolute URI"));
    }
    match scheme.as_str() {
        "https" => {
            let host = rest
                .strip_prefix("//")
                .map(|r| r.split(['/', '?']).next().unwrap_or(""));
            if host.is_none_or(str::is_empty) {
                return Err(format!("'{uri}' has no host"));
            }
            Ok(())
        }
        "http" if loopback_parts(uri).is_some() => Ok(()),
        "http" => Err(
            "an http redirect URI must be a loopback address (127.0.0.1, [::1] or localhost)"
                .into(),
        ),
        "javascript" | "data" | "file" | "blob" | "vbscript" | "about" | "ws" | "wss" | "ftp" => {
            Err(format!("redirect URIs can't use the '{scheme}' scheme"))
        }
        _ => Ok(()),
    }
}

/// Where a redirect URI sends the browser, as the consent page names it.
fn redirect_target(uri: &str) -> String {
    match uri.split_once("://") {
        Some((scheme, rest)) if scheme == "https" || scheme == "http" => {
            let authority = rest.split(['/', '?']).next().unwrap_or(rest);
            host_name(authority).to_string()
        }
        _ => uri.split(':').next().unwrap_or(uri).to_string() + ":",
    }
}

fn with_query(uri: &str, pairs: &[(&str, &str)]) -> String {
    let q: Vec<String> = pairs
        .iter()
        .map(|(k, v)| format!("{k}={}", pct(v)))
        .collect();
    let sep = if uri.contains('?') { '&' } else { '?' };
    format!("{uri}{sep}{}", q.join("&"))
}

/// Whether `path` is `resource` or below it.
fn under(path: &str, resource: &str) -> bool {
    resource.is_empty() || path == resource || path.starts_with(&format!("{resource}/"))
}

/// An `invalid_grant` answer from the token endpoint.
macro_rules! bad {
    ($msg:expr, $d:expr) => {
        return Ok(oauth_error(&*$msg, 400, "invalid_grant", $d))
    };
}

/// A JSON OAuth error (RFC 6749 §5.2), not problem+json: clients parse it.
fn oauth_error(msg: &Message, status: u16, code: &str, description: &str) -> Message {
    let mut resp = msg.ok_json(&json!({ "error": code, "error_description": description }));
    resp.status = Some(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST));
    resp
}

fn redirect_to(msg: &Message, status: StatusCode, location: &str) -> Message {
    let mut resp = msg.response(status, None);
    resp.set_header("location", location);
    resp
}

/// A principal that may approve a grant: a signed-in person, not a key or
/// another grant's token.
fn can_consent(p: &Principal) -> bool {
    p.kind != OAUTH_KIND && p.kind != super::apikeys::API_KEY_KIND
}

impl OAuthService {
    pub fn from_config(
        base_path: &str,
        mount_config: &Value,
        tenant_auth: Option<&Value>,
    ) -> Result<Self, RsError> {
        let mut settings = mount_config.clone();
        if let Some(m) = settings.as_object_mut() {
            m.remove("access");
        }
        let settings: OAuthSettings = serde_json::from_value(settings)
            .map_err(|e| RsError::bad_request(format!("invalid oauth config: {e}")))?;
        let secret = tenant_auth
            .and_then(|a| a.get("jwtSecret"))
            .and_then(|s| s.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                RsError::bad_request(
                    "oauth requires a 'jwtSecret' in the tenant config's auth settings \
                     (it signs access tokens and seals records)",
                )
            })?
            .to_string();
        if settings.access_minutes == 0 || settings.refresh_days == 0 || settings.max_days == 0 {
            return Err(RsError::bad_request(
                "oauth 'accessMinutes', 'refreshDays' and 'maxDays' must each be at least 1",
            ));
        }
        if settings.resources.is_empty() {
            return Err(RsError::bad_request(
                "oauth 'resources' must name at least one mount (such as \"/mcp\")",
            ));
        }
        let resources: Vec<String> = settings
            .resources
            .iter()
            .map(|r| crate::router::normalize_base_path(r))
            .collect();
        for c in &settings.clients {
            if c.client_id.is_empty() || c.redirect_uris.is_empty() {
                return Err(RsError::bad_request(
                    "each oauth client needs a 'clientId' and at least one 'redirectUris' entry",
                ));
            }
            for uri in &c.redirect_uris {
                check_redirect_uri(uri).map_err(|e| {
                    RsError::bad_request(format!("oauth client '{}': {e}", c.client_id))
                })?;
            }
        }
        let allowed_roles = settings
            .allowed_roles
            .as_deref()
            .map(|r| r.split_whitespace().map(String::from).collect());
        Ok(OAuthService {
            base: crate::router::normalize_base_path(base_path),
            settings,
            secret,
            resources,
            allowed_roles,
            redeem: tokio::sync::Mutex::new(()),
        })
    }

    fn dataset(&self, kind: &str) -> String {
        format!("{}-{kind}", self.settings.dataset)
    }

    fn issuer(&self, origin: &str) -> String {
        format!("{origin}{}", self.base)
    }

    fn mac(&self, input: &str) -> Vec<u8> {
        let mut mac = HmacSha256::new_from_slice(self.secret.as_bytes())
            .expect("HMAC accepts any key length");
        mac.update(input.as_bytes());
        mac.finalize().into_bytes().to_vec()
    }

    fn mac_matches(&self, input: &str, sig_b64: &str) -> bool {
        let Ok(sig) = B64.decode(sig_b64) else {
            return false;
        };
        let mut mac = HmacSha256::new_from_slice(self.secret.as_bytes())
            .expect("HMAC accepts any key length");
        mac.update(input.as_bytes());
        mac.verify_slice(&sig).is_ok()
    }

    /// A record's seal: every field but the seal itself, with its id and
    /// secret, under a per-kind tag.
    fn seal_input(tag: &str, id: &str, secret: &str, record: &Value) -> String {
        let mut fields = record.clone();
        if let Some(m) = fields.as_object_mut() {
            m.remove("seal");
        }
        canonical_json(&json!([tag, id, secret, fields]))
    }

    fn seal(&self, tag: &str, id: &str, secret: &str, record: &mut Value) {
        let sig = B64.encode(self.mac(&Self::seal_input(tag, id, secret, record)));
        record["seal"] = json!(sig);
    }

    fn sealed(&self, tag: &str, id: &str, secret: &str, record: &Value) -> bool {
        record
            .get("seal")
            .and_then(|s| s.as_str())
            .is_some_and(|sig| self.mac_matches(&Self::seal_input(tag, id, secret, record), sig))
    }

    /// A signed, expiring blob (the consent form's `tx`, access tokens).
    fn sign_blob(&self, tag: &str, payload: &Value) -> String {
        let body = B64.encode(canonical_json(payload));
        let sig = B64.encode(self.mac(&format!("{tag}.{body}")));
        format!("{body}.{sig}")
    }

    fn open_blob(&self, tag: &str, blob: &str) -> Option<Value> {
        let (body, sig) = blob.split_once('.')?;
        if !self.mac_matches(&format!("{tag}.{body}"), sig) {
            return None;
        }
        serde_json::from_slice(&B64.decode(body).ok()?).ok()
    }

    // ---- clients -----------------------------------------------------------

    async fn client(&self, ctx: &ServiceContext, id: &str) -> Result<Option<Client>, RsError> {
        if let Some(c) = self.settings.clients.iter().find(|c| c.client_id == id) {
            return Ok(Some(Client {
                id: c.client_id.clone(),
                name: c.client_name.clone().unwrap_or_else(|| c.client_id.clone()),
                redirect_uris: c.redirect_uris.clone(),
                verified: true,
            }));
        }
        if self.settings.registration != Registration::Open || !id.starts_with(CLIENT_ID_PREFIX) {
            return Ok(None);
        }
        let data = data_of(ctx)?;
        let record = match data.get(&self.dataset("clients"), id).await {
            Ok(r) => r,
            Err(e) if e.status == 404 || e.status == 400 => return Ok(None),
            Err(e) => return Err(e),
        };
        if !self.sealed("rs2-oauth-client-v1", id, "", &record) {
            return Ok(None);
        }
        Ok(Some(Client {
            id: id.to_string(),
            name: record
                .get("name")
                .and_then(|n| n.as_str())
                .unwrap_or("Unnamed app")
                .to_string(),
            redirect_uris: record
                .get("redirectUris")
                .and_then(|r| r.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|u| u.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default(),
            verified: false,
        }))
    }

    async fn register(&self, mut msg: Message, ctx: &ServiceContext) -> Result<Message, RsError> {
        if self.settings.registration != Registration::Open {
            return Ok(oauth_error(
                &msg,
                403,
                "access_denied",
                "this server does not accept client registration",
            ));
        }
        let body = match msg.body.as_mut() {
            Some(b) => match b.as_json(ctx.limits.materialized_body_bytes).await {
                Ok(v) => v,
                Err(e) => return Ok(oauth_error(&msg, 400, "invalid_client_metadata", &e.detail)),
            },
            None => json!({}),
        };
        let uris: Vec<String> = match body.get("redirect_uris") {
            Some(Value::Array(a)) if !a.is_empty() && a.iter().all(Value::is_string) => a
                .iter()
                .filter_map(|u| u.as_str().map(String::from))
                .collect(),
            _ => {
                return Ok(oauth_error(
                    &msg,
                    400,
                    "invalid_redirect_uri",
                    "'redirect_uris' must be a non-empty array of URIs",
                ))
            }
        };
        if uris.len() > MAX_REDIRECT_URIS {
            return Ok(oauth_error(
                &msg,
                400,
                "invalid_redirect_uri",
                &format!("at most {MAX_REDIRECT_URIS} redirect URIs"),
            ));
        }
        for uri in &uris {
            if let Err(e) = check_redirect_uri(uri) {
                return Ok(oauth_error(&msg, 400, "invalid_redirect_uri", &e));
            }
        }
        let name = match body.get("client_name") {
            None | Some(Value::Null) => "Unnamed app".to_string(),
            Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
            _ => {
                return Ok(oauth_error(
                    &msg,
                    400,
                    "invalid_client_metadata",
                    "'client_name' must be a non-empty string",
                ))
            }
        };
        if name.chars().count() > MAX_NAME_CHARS {
            return Ok(oauth_error(
                &msg,
                400,
                "invalid_client_metadata",
                &format!("'client_name' is at most {MAX_NAME_CHARS} characters"),
            ));
        }
        let id = format!("{CLIENT_ID_PREFIX}{}", random_hex(16));
        let created = now_secs();
        let mut record = json!({ "name": name, "redirectUris": uris, "created": created });
        self.seal("rs2-oauth-client-v1", &id, "", &mut record);
        data_of(ctx)?
            .put(&self.dataset("clients"), &id, record)
            .await?;
        // Every client is public: it proves itself with PKCE, never a secret.
        let mut resp = msg.ok_json(&json!({
            "client_id": id,
            "client_id_issued_at": created,
            "client_name": name,
            "redirect_uris": uris,
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none",
        }));
        resp.status = Some(StatusCode::CREATED);
        Ok(resp)
    }

    // ---- authorize ---------------------------------------------------------

    /// Validate an authorization request (RFC 6749 §4.1.2.1): an unknown
    /// client or redirect is shown, never redirected to.
    async fn parse_authorize(
        &self,
        ctx: &ServiceContext,
        params: &Params,
        origin: &str,
    ) -> Result<Result<(AuthzRequest, Client), AuthzFail>, RsError> {
        let page = |s: &str| Ok(Err(AuthzFail::Page(s.to_string())));
        let client_id = match params.one("client_id") {
            Ok(Some(c)) => c,
            Ok(None) => return page("The app didn't say who it is (no client_id)."),
            Err(e) => return page(&e),
        };
        let Some(client) = self.client(ctx, client_id).await? else {
            return page("This app isn't registered here. Remove it and add it again.");
        };
        let redirect_uri = match params.one("redirect_uri") {
            Err(e) => return page(&e),
            Ok(Some(given)) => match client
                .redirect_uris
                .iter()
                .find(|r| redirect_matches(r, given))
            {
                Some(_) => given.to_string(),
                None => return page("The app asked to return to an address it didn't register."),
            },
            Ok(None) if client.redirect_uris.len() == 1 => client.redirect_uris[0].clone(),
            Ok(None) => return page("The app didn't say where to return to (no redirect_uri)."),
        };
        let state = params.one("state").ok().flatten().map(String::from);
        let fail = |code: &str, description: &str| {
            let mut pairs = vec![("error", code), ("error_description", description)];
            if let Some(s) = &state {
                pairs.push(("state", s));
            }
            let iss = self.issuer(origin);
            pairs.push(("iss", &iss));
            Ok(Err(AuthzFail::Redirect(with_query(&redirect_uri, &pairs))))
        };
        let one = |name: &str| params.one(name);
        let (response_type, challenge, method, scope) = match (
            one("response_type"),
            one("code_challenge"),
            one("code_challenge_method"),
            one("scope"),
        ) {
            (Ok(a), Ok(b), Ok(c), Ok(d)) => (a, b, c, d),
            (Err(e), ..) | (_, Err(e), ..) | (_, _, Err(e), _) | (.., Err(e)) => {
                return fail("invalid_request", &e)
            }
        };
        if response_type != Some("code") {
            return fail(
                "unsupported_response_type",
                "only response_type=code is supported",
            );
        }
        let Some(challenge) = challenge else {
            return fail("invalid_request", "PKCE is required: send a code_challenge");
        };
        if method != Some("S256") {
            return fail("invalid_request", "code_challenge_method must be S256");
        }
        if challenge.len() != 43
            || !challenge
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return fail(
                "invalid_request",
                "code_challenge is not a base64url SHA-256",
            );
        }
        let mut aud = vec![];
        for r in params.all("resource") {
            match self.resource_of(origin, r) {
                Some(res) if !aud.contains(&res) => aud.push(res),
                Some(_) => {}
                None => {
                    return fail(
                        "invalid_target",
                        &format!("'{r}' is not a resource this server grants access to"),
                    )
                }
            }
        }
        if aud.is_empty() {
            aud = self.resources.clone();
        }
        Ok(Ok((
            AuthzRequest {
                client_id: client.id.clone(),
                redirect_uri,
                state,
                challenge: challenge.to_string(),
                aud,
                scope: scope.map(String::from),
            },
            client,
        )))
    }

    /// The configured resource an RFC 8707 `resource` URI names.
    fn resource_of(&self, origin: &str, uri: &str) -> Option<String> {
        if uri.contains(['?', '#']) {
            return None;
        }
        let (scheme, rest) = uri.split_once("://")?;
        let split = rest.find('/').unwrap_or(rest.len());
        let (authority, path) = rest.split_at(split);
        let given = format!(
            "{}://{}",
            scheme.to_ascii_lowercase(),
            authority.to_ascii_lowercase()
        );
        if given != origin {
            return None;
        }
        let path = crate::router::normalize_base_path(path);
        self.resources.iter().find(|r| under(&path, r)).cloned()
    }

    fn tx_of(&self, req: &AuthzRequest) -> String {
        self.sign_blob(
            "rs2-oauth-tx-v1",
            &json!({
                "cid": req.client_id, "redirectUri": req.redirect_uri, "state": req.state,
                "challenge": req.challenge, "aud": req.aud, "scope": req.scope,
                "exp": now_secs() + TX_SECS,
            }),
        )
    }

    fn open_tx(&self, tx: &str) -> Option<AuthzRequest> {
        let v = self.open_blob("rs2-oauth-tx-v1", tx)?;
        if v.get("exp").and_then(|e| e.as_u64()).unwrap_or(0) < now_secs() {
            return None;
        }
        let s = |k: &str| v.get(k).and_then(|x| x.as_str()).map(String::from);
        Some(AuthzRequest {
            client_id: s("cid")?,
            redirect_uri: s("redirectUri")?,
            state: s("state"),
            challenge: s("challenge")?,
            aud: v
                .get("aud")
                .and_then(|a| a.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|x| x.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default(),
            scope: s("scope"),
        })
    }

    /// The roles a grant gets: the user's, narrowed by `allowedRoles` and by
    /// any requested `scope` (role names). Roles the user lacks are dropped.
    fn grant_roles(&self, user_roles: &[String], scope: Option<&str>) -> Vec<String> {
        user_roles
            .iter()
            .filter(|r| self.allowed_roles.as_ref().is_none_or(|a| a.contains(r)))
            .filter(|r| scope.is_none_or(|s| s.split_whitespace().any(|w| w == r.as_str())))
            .cloned()
            .collect()
    }

    fn page(&self, msg: &Message, status: StatusCode, title: &str, inner: &str) -> Message {
        let doc = format!(
            "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
             <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
             <title>{title}</title><style>{STYLE}</style></head>\
             <body><main>{inner}</main></body></html>",
            title = html(title),
        );
        let mut resp = msg.response(
            status,
            Some(Body::from_string(
                doc,
                MediaType::new("text/html; charset=utf-8"),
            )),
        );
        // No framing (clickjacking a consent button), no scripts, no leaks.
        resp.set_header(
            "content-security-policy",
            "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'",
        );
        resp.set_header("x-frame-options", "DENY");
        resp.set_header("referrer-policy", "no-referrer");
        resp
    }

    fn error_page(&self, msg: &Message, text: &str) -> Message {
        self.page(
            msg,
            StatusCode::BAD_REQUEST,
            "Can't connect this app",
            &format!("<h1>Can't connect this app</h1><p>{}</p>", html(text)),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn consent_page(
        &self,
        msg: &Message,
        host: &str,
        client: &Client,
        req: &AuthzRequest,
        user: Option<&Principal>,
        error: Option<&str>,
    ) -> Message {
        let mut inner = format!(
            "<h1>Allow <b>{}</b> to use your account?</h1>",
            html(&client.name)
        );
        if !client.verified {
            inner.push_str(
                "<p class=\"warn\">Unverified app: this name was chosen by the app itself. \
                 Continue only if you just asked to connect it.</p>",
            );
        }
        let roles = match user {
            Some(u) => {
                let r = self.grant_roles(&u.roles, req.scope.as_deref());
                if r.is_empty() {
                    "none".to_string()
                } else {
                    r.join(" ")
                }
            }
            None => "the roles you have".to_string(),
        };
        let places: Vec<String> = req
            .aud
            .iter()
            .map(|a| format!("{host}{}", if a.is_empty() { "/" } else { a }))
            .collect();
        inner.push_str(&format!(
            "<p>It will act as you on <b>{}</b>, with roles: <b>{}</b>.</p>\
             <p>Afterwards you'll be sent to <b>{}</b>.</p>",
            html(&places.join(", ")),
            html(&roles),
            html(&redirect_target(&req.redirect_uri)),
        ));
        if let Some(e) = error {
            inner.push_str(&format!("<p class=\"error\">{}</p>", html(e)));
        }
        inner.push_str(&format!(
            "<form method=\"post\" action=\"{}/authorize\"><input type=\"hidden\" name=\"tx\" value=\"{}\">",
            html(&self.base),
            html(&self.tx_of(req)),
        ));
        match user {
            Some(u) => inner.push_str(&format!("<p>Signed in as <b>{}</b>.</p>", html(&u.id))),
            None => inner.push_str(
                "<label>Email<input name=\"email\" type=\"email\" autocomplete=\"username\" required></label>\
                 <label>Password<input name=\"password\" type=\"password\" autocomplete=\"current-password\" required></label>",
            ),
        }
        inner.push_str(
            "<div class=\"actions\"><button name=\"action\" value=\"approve\">Allow</button>\
             <button name=\"action\" value=\"deny\" formnovalidate class=\"secondary\">Cancel</button></div></form>",
        );
        self.page(msg, StatusCode::OK, "Connect an app", &inner)
    }

    async fn authorize_get(&self, msg: Message, ctx: &ServiceContext) -> Result<Message, RsError> {
        let host = msg.header("host").unwrap_or_default().to_string();
        let Some(origin) = origin_of(Some(&host)) else {
            return Ok(self.error_page(&msg, "The request has no Host."));
        };
        let params = Params(form_pairs(&msg.url.query));
        let (req, client) = match self.parse_authorize(ctx, &params, &origin).await? {
            Ok(ok) => ok,
            Err(AuthzFail::Page(text)) => return Ok(self.error_page(&msg, &text)),
            Err(AuthzFail::Redirect(to)) => return Ok(redirect_to(&msg, StatusCode::FOUND, &to)),
        };
        let user = msg.principal.as_ref().filter(|p| can_consent(p));
        if user.is_none() {
            if let Some(login) = &self.settings.login_page {
                let back = format!("{}/authorize?{}", self.base, msg.url.query);
                return Ok(redirect_to(
                    &msg,
                    StatusCode::FOUND,
                    &with_query(login, &[("return", &back)]),
                ));
            }
        }
        Ok(self.consent_page(&msg, &host, &client, &req, user, None))
    }

    async fn authorize_post(
        &self,
        mut msg: Message,
        ctx: &ServiceContext,
    ) -> Result<Message, RsError> {
        if msg.header("sec-fetch-site") == Some("cross-site") {
            return Err(RsError::forbidden(
                "the consent form must be submitted from its own page",
            ));
        }
        let host = msg.header("host").unwrap_or_default().to_string();
        let Some(origin) = origin_of(Some(&host)) else {
            return Ok(self.error_page(&msg, "The request has no Host."));
        };
        let params = body_params(&mut msg, ctx).await?;
        let expired = "This sign-in request has expired. Start again from the app.";
        let Some(req) = params
            .one("tx")
            .ok()
            .flatten()
            .and_then(|t| self.open_tx(t))
        else {
            return Ok(self.error_page(&msg, expired));
        };
        let Some(client) = self.client(ctx, &req.client_id).await? else {
            return Ok(self.error_page(&msg, "This app isn't registered here any more."));
        };
        let iss = self.issuer(&origin);
        let back = |pairs: &mut Vec<(&str, String)>| {
            if let Some(s) = &req.state {
                pairs.push(("state", s.clone()));
            }
            pairs.push(("iss", iss.clone()));
            let pairs: Vec<(&str, &str)> = pairs.iter().map(|(k, v)| (*k, v.as_str())).collect();
            with_query(&req.redirect_uri, &pairs)
        };
        if params.one("action").ok().flatten() != Some("approve") {
            let to = back(&mut vec![
                ("error", "access_denied".to_string()),
                ("error_description", "the user declined".to_string()),
            ]);
            return Ok(redirect_to(&msg, StatusCode::SEE_OTHER, &to));
        }
        let email = params.one("email").ok().flatten().map(String::from);
        let password = params.one("password").ok().flatten().map(String::from);
        let user = match (email, password) {
            (Some(email), Some(password)) => {
                let caller = (msg.tenant.clone(), msg.trace.clone(), msg.depth);
                match self.login(ctx, caller, &email, &password).await {
                    Ok(p) => p,
                    Err(detail) => {
                        return Ok(self.consent_page(
                            &msg,
                            &host,
                            &client,
                            &req,
                            None,
                            Some(&detail),
                        ))
                    }
                }
            }
            _ => match msg.principal.clone().filter(can_consent) {
                Some(p) => p,
                None => {
                    return Ok(self.consent_page(
                        &msg,
                        &host,
                        &client,
                        &req,
                        None,
                        Some("Sign in to continue."),
                    ))
                }
            },
        };
        let roles = self.grant_roles(&user.roles, req.scope.as_deref());
        let code = self.create_code(ctx, &req, &user, &roles).await?;
        let to = back(&mut vec![("code", code)]);
        Ok(redirect_to(&msg, StatusCode::SEE_OTHER, &to))
    }

    /// Check a login with the `auth` mount (`POST <loginMount>/login`) and
    /// read the principal from the token it issues. `Err` is the text to
    /// show the user.
    async fn login(
        &self,
        ctx: &ServiceContext,
        caller: (String, crate::message::TraceContext, u16),
        email: &str,
        password: &str,
    ) -> Result<Principal, String> {
        let (tenant, trace, depth) = caller;
        let requester = ctx
            .requester
            .as_ref()
            .ok_or_else(|| "Signing in isn't available here.".to_string())?;
        let path = format!(
            "{}/login",
            crate::router::normalize_base_path(&self.settings.login_mount)
        );
        let mut req = Message::request(Method::POST, &path, &tenant)
            .with_json(&json!({ "email": email, "password": password }));
        req.source = Source::Internal;
        req.trace = trace.child();
        req.depth = depth.saturating_add(1);
        let mut resp = requester.request(req).await;
        if !resp.is_ok() {
            return Err(match resp.status.map(|s| s.as_u16()) {
                Some(401) => "Wrong email or password.".to_string(),
                Some(429) => "Too many attempts. Wait a few minutes and try again.".to_string(),
                _ => "Signing in failed. Try again.".to_string(),
            });
        }
        let token = match resp.body.as_mut() {
            Some(b) => b
                .as_json(ctx.limits.materialized_body_bytes)
                .await
                .ok()
                .and_then(|v| v.get("token").and_then(|t| t.as_str()).map(String::from)),
            None => None,
        }
        .ok_or_else(|| "Signing in failed. Try again.".to_string())?;
        let claims = super::auth::verify(&token, &self.secret)
            .map_err(|_| "Signing in failed. Try again.".to_string())?;
        Ok(Principal {
            id: claims.sub,
            roles: claims.roles.split_whitespace().map(String::from).collect(),
            kind: claims.kind,
            extra: claims.extra,
        })
    }

    async fn create_code(
        &self,
        ctx: &ServiceContext,
        req: &AuthzRequest,
        user: &Principal,
        roles: &[String],
    ) -> Result<String, RsError> {
        let id = random_hex(8);
        let secret = random_b64(32);
        let now = now_secs();
        let mut record = json!({
            "cid": req.client_id, "redirectUri": req.redirect_uri, "challenge": req.challenge,
            "aud": req.aud, "sub": user.id, "roles": roles.join(" "), "extra": user.extra,
            "created": now, "expires": now + CODE_SECS,
        });
        self.seal("rs2-oauth-code-v1", &id, &secret, &mut record);
        data_of(ctx)?
            .put(&self.dataset("codes"), &id, record)
            .await?;
        Ok(format!("{CODE_PREFIX}{id}_{secret}"))
    }

    // ---- token -------------------------------------------------------------

    async fn token(&self, mut msg: Message, ctx: &ServiceContext) -> Result<Message, RsError> {
        let params = match body_params(&mut msg, ctx).await {
            Ok(p) => p,
            Err(e) => return Ok(oauth_error(&msg, 400, "invalid_request", &e.detail)),
        };
        let get = |name: &str| params.one(name);
        let grant_type = match get("grant_type") {
            Ok(g) => g,
            Err(e) => return Ok(oauth_error(&msg, 400, "invalid_request", &e)),
        };
        match grant_type {
            Some("authorization_code") => self.redeem_code(&mut msg, ctx, &params).await,
            Some("refresh_token") => self.refresh(&mut msg, ctx, &params).await,
            Some(other) => Ok(oauth_error(
                &msg,
                400,
                "unsupported_grant_type",
                &format!("grant_type '{other}' is not supported"),
            )),
            None => Ok(oauth_error(
                &msg,
                400,
                "invalid_request",
                "grant_type is required",
            )),
        }
    }

    async fn redeem_code(
        &self,
        msg: &mut Message,
        ctx: &ServiceContext,
        params: &Params,
    ) -> Result<Message, RsError> {
        let (code, verifier, client_id, redirect_uri) = match (
            params.one("code"),
            params.one("code_verifier"),
            params.one("client_id"),
            params.one("redirect_uri"),
        ) {
            (Ok(Some(c)), Ok(Some(v)), Ok(Some(id)), Ok(r)) => (c, v, id, r),
            (Err(e), ..) | (_, Err(e), ..) | (_, _, Err(e), _) | (.., Err(e)) => {
                return Ok(oauth_error(&*msg, 400, "invalid_request", &e))
            }
            _ => {
                return Ok(oauth_error(
                    msg,
                    400,
                    "invalid_request",
                    "code, code_verifier and client_id are required",
                ))
            }
        };
        let Some((id, secret)) = split_token(code, CODE_PREFIX) else {
            bad!(msg, "malformed code");
        };
        let data = data_of(ctx)?;
        let dataset = self.dataset("codes");
        // Single use: the record is gone before it is checked.
        let record = {
            let _held = self.redeem.lock().await;
            match data.get(&dataset, id).await {
                Ok(r) => {
                    data.delete(&dataset, id).await?;
                    r
                }
                Err(e) if e.status == 404 || e.status == 400 => {
                    bad!(msg, "unknown, used or expired code")
                }
                Err(e) => return Err(e),
            }
        };
        if !self.sealed("rs2-oauth-code-v1", id, secret, &record) {
            bad!(msg, "unknown, used or expired code");
        }
        let field = |k: &str| record.get(k).and_then(|v| v.as_str()).unwrap_or_default();
        if record.get("expires").and_then(|e| e.as_u64()).unwrap_or(0) < now_secs() {
            bad!(msg, "unknown, used or expired code");
        }
        if field("cid") != client_id {
            bad!(msg, "the code was issued to another client");
        }
        if redirect_uri.is_some_and(|r| r != field("redirectUri")) {
            bad!(msg, "redirect_uri does not match the authorization request");
        }
        let computed = B64.encode(Sha256::digest(verifier.as_bytes()));
        if verifier.len() < 43 || verifier.len() > 128 || computed != field("challenge") {
            bad!(msg, "code_verifier does not match the code_challenge");
        }
        let Some(client) = self.client(ctx, client_id).await? else {
            return Ok(oauth_error(&*msg, 401, "invalid_client", "unknown client"));
        };
        let now = now_secs();
        let gid = random_hex(8);
        let secret = random_b64(32);
        let max_expires = now + self.settings.max_days * DAY_SECS;
        let mut grant = json!({
            "cid": client.id, "clientName": client.name,
            "sub": record.get("sub"), "roles": record.get("roles"), "extra": record.get("extra"),
            "aud": record.get("aud"), "created": now, "maxExpires": max_expires,
            "expires": (now + self.settings.refresh_days * DAY_SECS).min(max_expires),
            "lastUsed": now,
        });
        self.seal("rs2-oauth-grant-v1", &gid, &secret, &mut grant);
        data.put(&self.dataset("grants"), &gid, grant.clone())
            .await?;
        Ok(self.token_response(&*msg, &gid, &secret, &grant))
    }

    async fn refresh(
        &self,
        msg: &mut Message,
        ctx: &ServiceContext,
        params: &Params,
    ) -> Result<Message, RsError> {
        let (token, client_id) = match (params.one("refresh_token"), params.one("client_id")) {
            (Ok(Some(t)), Ok(c)) => (t, c),
            (Err(e), _) | (_, Err(e)) => return Ok(oauth_error(&*msg, 400, "invalid_request", &e)),
            _ => {
                return Ok(oauth_error(
                    &*msg,
                    400,
                    "invalid_request",
                    "refresh_token is required",
                ))
            }
        };
        let Some((gid, secret)) = split_token(token, REFRESH_TOKEN_PREFIX) else {
            bad!(msg, "malformed refresh token");
        };
        let data = data_of(ctx)?;
        let dataset = self.dataset("grants");
        let _held = self.redeem.lock().await;
        let mut grant = match data.get(&dataset, gid).await {
            Ok(g) => g,
            Err(e) if e.status == 404 || e.status == 400 => bad!(msg, "unknown or revoked grant"),
            Err(e) => return Err(e),
        };
        if !self.sealed("rs2-oauth-grant-v1", gid, secret, &grant) {
            // A rotated token presented again: someone else may hold the
            // current one, so the grant ends (OAuth 2.1 §4.3.1).
            data.delete(&dataset, gid).await?;
            bad!(
                msg,
                "this refresh token was already used; the grant is revoked"
            );
        }
        let now = now_secs();
        if grant.get("expires").and_then(|e| e.as_u64()).unwrap_or(0) < now {
            data.delete(&dataset, gid).await?;
            bad!(msg, "the grant has expired; authorize again");
        }
        if client_id.is_some_and(|c| Some(c) != grant.get("cid").and_then(|v| v.as_str())) {
            bad!(msg, "the refresh token was issued to another client");
        }
        let max_expires = grant
            .get("maxExpires")
            .and_then(|e| e.as_u64())
            .unwrap_or(now);
        grant["expires"] = json!((now + self.settings.refresh_days * DAY_SECS).min(max_expires));
        grant["lastUsed"] = json!(now);
        let secret = random_b64(32);
        self.seal("rs2-oauth-grant-v1", gid, &secret, &mut grant);
        data.put(&dataset, gid, grant.clone()).await?;
        Ok(self.token_response(&*msg, gid, &secret, &grant))
    }

    fn access_token(&self, gid: &str, grant: &Value) -> (String, u64) {
        let now = now_secs();
        let grant_expires = grant.get("expires").and_then(|e| e.as_u64()).unwrap_or(now);
        let exp = (now + self.settings.access_minutes * 60).min(grant_expires);
        let payload = json!({
            "v": 1, "sub": grant.get("sub"), "roles": grant.get("roles"),
            "extra": grant.get("extra"), "aud": grant.get("aud"),
            "cid": grant.get("cid"), "gid": gid, "iat": now, "exp": exp,
        });
        (
            format!(
                "{ACCESS_TOKEN_PREFIX}{}",
                self.sign_blob("rs2-oauth-at-v1", &payload)
            ),
            exp.saturating_sub(now),
        )
    }

    fn token_response(&self, msg: &Message, gid: &str, secret: &str, grant: &Value) -> Message {
        let (access, expires_in) = self.access_token(gid, grant);
        let mut resp = msg.ok_json(&json!({
            "access_token": access,
            "token_type": "Bearer",
            "expires_in": expires_in,
            "refresh_token": format!("{REFRESH_TOKEN_PREFIX}{gid}_{secret}"),
            "scope": grant.get("roles").and_then(|r| r.as_str()).unwrap_or_default(),
        }));
        resp.set_header("pragma", "no-cache");
        resp
    }

    // ---- revoke and grants -------------------------------------------------

    /// RFC 7009: always 200, whether or not the token meant anything.
    async fn revoke(&self, mut msg: Message, ctx: &ServiceContext) -> Result<Message, RsError> {
        let params = body_params(&mut msg, ctx).await.unwrap_or(Params(vec![]));
        let token = params
            .one("token")
            .ok()
            .flatten()
            .unwrap_or_default()
            .to_string();
        let gid = if let Some((gid, secret)) = split_token(&token, REFRESH_TOKEN_PREFIX) {
            let data = data_of(ctx)?;
            match data.get(&self.dataset("grants"), gid).await {
                Ok(g) if self.sealed("rs2-oauth-grant-v1", gid, secret, &g) => {
                    Some(gid.to_string())
                }
                _ => None,
            }
        } else {
            self.decode_access(&token)
                .and_then(|p| p.get("gid").and_then(|g| g.as_str()).map(String::from))
        };
        if let Some(gid) = gid {
            match data_of(ctx)?.delete(&self.dataset("grants"), &gid).await {
                Ok(()) => {}
                Err(e) if e.status == 404 => {}
                Err(e) => return Err(e),
            }
        }
        Ok(msg.response(StatusCode::OK, None))
    }

    async fn list_grants(&self, msg: Message, ctx: &ServiceContext) -> Result<Message, RsError> {
        let caller = msg
            .principal
            .clone()
            .ok_or_else(|| RsError::unauthorized("listing your connected apps requires a login"))?;
        let data = data_of(ctx)?;
        let dataset = self.dataset("grants");
        let mut grants = vec![];
        let mut skip = 0;
        loop {
            let (ids, total) = match data.list_keys(&dataset, 500, skip).await {
                Ok(page) => page,
                Err(e) if e.status == 404 => break,
                Err(e) => return Err(e),
            };
            if ids.is_empty() {
                break;
            }
            skip += ids.len();
            for id in ids {
                let Ok(g) = data.get(&dataset, &id).await else {
                    continue;
                };
                if g.get("sub").and_then(|s| s.as_str()) == Some(&caller.id) {
                    grants.push(json!({
                        "id": id, "clientId": g.get("cid"), "clientName": g.get("clientName"),
                        "roles": g.get("roles"), "resources": g.get("aud"),
                        "created": g.get("created"), "lastUsed": g.get("lastUsed"),
                        "expires": g.get("expires"),
                    }));
                }
            }
            if skip as u64 >= total {
                break;
            }
        }
        Ok(msg.ok_json(&Value::Array(grants)))
    }

    async fn delete_grant(
        &self,
        msg: Message,
        id: &str,
        ctx: &ServiceContext,
    ) -> Result<Message, RsError> {
        let caller = msg
            .principal
            .clone()
            .ok_or_else(|| RsError::unauthorized("disconnecting an app requires a login"))?;
        let data = data_of(ctx)?;
        let not_found = || RsError::not_found(format!("no connected app '{id}'"));
        let grant = data
            .get(&self.dataset("grants"), id)
            .await
            .map_err(|_| not_found())?;
        if grant.get("sub").and_then(|s| s.as_str()) != Some(&caller.id) {
            return Err(not_found());
        }
        data.delete(&self.dataset("grants"), id).await?;
        Ok(msg.no_content())
    }

    // ---- metadata ----------------------------------------------------------

    fn metadata(&self, origin: &str) -> Value {
        let issuer = self.issuer(origin);
        let mut doc = json!({
            "issuer": issuer,
            "authorization_endpoint": format!("{issuer}/authorize"),
            "token_endpoint": format!("{issuer}/token"),
            "revocation_endpoint": format!("{issuer}/revoke"),
            "response_types_supported": ["code"],
            "response_modes_supported": ["query"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["none"],
            "revocation_endpoint_auth_methods_supported": ["none"],
            "authorization_response_iss_parameter_supported": true,
            "client_id_metadata_document_supported": false,
        });
        if self.settings.registration == Registration::Open {
            doc["registration_endpoint"] = json!(format!("{issuer}/register"));
        }
        doc
    }

    fn resource_metadata(&self, origin: &str, resource: &str) -> Value {
        json!({
            "resource": format!("{origin}{resource}"),
            "authorization_servers": [self.issuer(origin)],
            "bearer_methods_supported": ["header"],
        })
    }

    /// `/.well-known/<name>/<rest…>` (site root, or under the mount).
    fn well_known_doc(&self, msg: &Message, name: &str, rest: &[&str]) -> Result<Message, RsError> {
        let origin = origin_of(msg.header("host"))
            .ok_or_else(|| RsError::bad_request("the request has no Host"))?;
        let path = if rest.is_empty() {
            String::new()
        } else {
            format!("/{}", rest.join("/"))
        };
        match name {
            WK_AS if path.is_empty() || path == self.base => {
                Ok(msg.ok_json(&self.metadata(&origin)))
            }
            WK_PRM => {
                let resource = if path.is_empty() {
                    self.resources.first()
                } else {
                    self.resources.iter().find(|r| under(&path, r))
                };
                match resource {
                    Some(r) => Ok(msg.ok_json(&self.resource_metadata(&origin, r))),
                    None => Err(RsError::not_found(format!(
                        "'{path}' is not a resource this server grants access to"
                    ))),
                }
            }
            _ => Err(RsError::not_found(format!(
                "no /.well-known/{name} document for '{path}'"
            ))),
        }
    }

    fn decode_access(&self, token: &str) -> Option<Value> {
        self.open_blob("rs2-oauth-at-v1", token.strip_prefix(ACCESS_TOKEN_PREFIX)?)
    }
}

fn data_of(ctx: &ServiceContext) -> Result<&crate::capabilities::ScopedDataStore, RsError> {
    ctx.data
        .as_ref()
        .ok_or_else(|| RsError::internal("oauth has no data capability"))
}

/// `<prefix><hexid>_<secret>`.
fn split_token<'a>(token: &'a str, prefix: &str) -> Option<(&'a str, &'a str)> {
    let (id, secret) = token.strip_prefix(prefix)?.split_once('_')?;
    let id_ok = !id.is_empty() && id.bytes().all(|b| b.is_ascii_hexdigit());
    (id_ok && !secret.is_empty()).then_some((id, secret))
}

#[async_trait]
impl Service for OAuthService {
    async fn handle(&self, msg: Message, ctx: &ServiceContext) -> Result<Message, RsError> {
        let segments: Vec<String> = msg
            .url
            .service_segments()
            .iter()
            .map(|s| s.to_string())
            .collect();
        let segs: Vec<&str> = segments.iter().map(String::as_str).collect();
        match (&msg.method, segs.as_slice()) {
            (&Method::GET | &Method::HEAD, [".well-known", name, rest @ ..]) => {
                self.well_known_doc(&msg, name, rest)
            }
            (&Method::GET, ["authorize"]) => self.authorize_get(msg, ctx).await,
            (&Method::POST, ["authorize"]) => self.authorize_post(msg, ctx).await,
            (&Method::POST, ["token"]) => self.token(msg, ctx).await,
            (&Method::POST, ["register"]) => self.register(msg, ctx).await,
            (&Method::POST, ["revoke"]) => self.revoke(msg, ctx).await,
            (&Method::GET, ["grants"]) => self.list_grants(msg, ctx).await,
            (&Method::DELETE, ["grants", id]) => self.delete_grant(msg, id, ctx).await,
            _ => Err(RsError::not_found(format!(
                "oauth endpoint '{}' (have: GET|POST authorize, POST token/register/revoke, \
                 GET grants, DELETE grants/<id>)",
                msg.url.service_path
            ))),
        }
    }

    fn authenticator(&self) -> Option<&dyn Authenticator> {
        Some(self)
    }

    fn well_known(&self) -> &'static [&'static str] {
        &[WK_AS, WK_PRM]
    }
}

/// Access tokens come only in `Authorization: Bearer`, so they are never
/// ambient.
#[async_trait]
impl Authenticator for OAuthService {
    async fn try_authenticate(
        &self,
        msg: &mut Message,
        ctx: &ServiceContext,
    ) -> Result<AuthOutcome, RsError> {
        let Some(token) = msg
            .header("authorization")
            .and_then(|a| a.strip_prefix("Bearer "))
            .map(str::trim)
            .filter(|t| t.starts_with(ACCESS_TOKEN_PREFIX))
            .map(str::to_string)
        else {
            return Ok(AuthOutcome::Pass);
        };
        let claims = self
            .decode_access(&token)
            .ok_or_else(|| RsError::unauthorized("invalid access token"))?;
        let exp = claims.get("exp").and_then(|e| e.as_u64()).unwrap_or(0);
        if exp < now_secs() {
            return Err(RsError::unauthorized("access token expired"));
        }
        let aud: Vec<String> = claims
            .get("aud")
            .and_then(|a| a.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        if !aud.iter().any(|a| under(&msg.url.path, a)) {
            return Err(RsError::unauthorized(format!(
                "this access token is only for {}",
                aud.iter()
                    .map(|a| if a.is_empty() { "/" } else { a.as_str() })
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        let gid = claims
            .get("gid")
            .and_then(|g| g.as_str())
            .unwrap_or_default();
        match data_of(ctx)?.get(&self.dataset("grants"), gid).await {
            Ok(_) => {}
            Err(e) if e.status == 404 || e.status == 400 => {
                return Err(RsError::unauthorized("access token revoked"))
            }
            Err(e) => return Err(e),
        }
        let mut extra = match claims.get("extra") {
            Some(Value::Object(m)) => m.clone(),
            _ => Map::new(),
        };
        extra.insert(
            "clientId".into(),
            claims.get("cid").cloned().unwrap_or(Value::Null),
        );
        extra.insert("grantId".into(), json!(gid));
        msg.principal = Some(Principal {
            id: claims
                .get("sub")
                .and_then(|s| s.as_str())
                .unwrap_or_default()
                .to_string(),
            roles: roles_of(claims.get("roles").unwrap_or(&Value::Null)),
            kind: OAUTH_KIND.into(),
            extra,
        });
        Ok(AuthOutcome::Authenticated { expires: Some(exp) })
    }

    fn challenge(&self, req: &ChallengeRequest<'_>, _ctx: &ServiceContext) -> Option<String> {
        let resource = self.resources.iter().find(|r| under(req.path, r))?;
        let origin = origin_of(req.host)?;
        let mut c = format!("Bearer resource_metadata=\"{origin}/.well-known/{WK_PRM}{resource}\"");
        if req.had_authorization {
            c.push_str(", error=\"invalid_token\"");
        }
        Some(c)
    }
}

const STYLE: &str = "body{font:16px/1.5 system-ui,sans-serif;margin:0;background:#f6f6f4;color:#1d1d1b}\
main{max-width:28rem;margin:3rem auto;padding:1.5rem;background:#fff;border-radius:12px;\
box-shadow:0 1px 3px rgba(0,0,0,.12)}h1{font-size:1.3rem;margin-top:0}\
label{display:block;margin:.75rem 0}input{display:block;width:100%;box-sizing:border-box;\
padding:.5rem;margin-top:.25rem;font:inherit;border:1px solid #bbb;border-radius:6px}\
.actions{display:flex;gap:.5rem;margin-top:1rem}button{font:inherit;padding:.5rem 1rem;\
border-radius:6px;border:0;background:#1d4ed8;color:#fff;cursor:pointer}\
button.secondary{background:#e5e5e2;color:#1d1d1b}.warn{background:#fff4d6;padding:.5rem .75rem;\
border-radius:6px}.error{color:#b42318}\
@media (prefers-color-scheme:dark){body{background:#1b1b1a;color:#eee}main{background:#262624}\
input{background:#1b1b1a;color:#eee;border-color:#555}button.secondary{background:#3a3a37;color:#eee}\
.warn{background:#4a3b12}.error{color:#f97066}}";

#[cfg(test)]
mod tests {
    use super::*;

    fn svc() -> OAuthService {
        OAuthService::from_config("/oauth", &json!({}), Some(&json!({ "jwtSecret": "s" }))).unwrap()
    }

    #[test]
    fn form_pairs_decode_plus_before_percent() {
        assert_eq!(
            form_pairs("a=x+y&b=%2B1&c&d=%E2%9C%93"),
            vec![
                ("a".into(), "x y".into()),
                ("b".into(), "+1".into()),
                ("c".into(), "".into()),
                ("d".into(), "✓".into())
            ]
        );
    }

    #[test]
    fn redirect_uris_registrable_and_matched() {
        assert!(check_redirect_uri("https://claude.ai/api/mcp/auth_callback").is_ok());
        assert!(check_redirect_uri("http://localhost:3334/callback").is_ok());
        assert!(check_redirect_uri("http://127.0.0.1/cb").is_ok());
        assert!(check_redirect_uri("cursor://anysphere.cursor-mcp/oauth/callback").is_ok());
        assert!(check_redirect_uri("http://example.com/cb").is_err());
        assert!(check_redirect_uri("https://x.example/cb#frag").is_err());
        assert!(check_redirect_uri("javascript:alert(1)").is_err());
        assert!(check_redirect_uri("https:///nohost").is_err());
        assert!(check_redirect_uri("relative/path").is_err());

        assert!(redirect_matches(
            "http://127.0.0.1:1/cb",
            "http://127.0.0.1:5555/cb"
        ));
        assert!(!redirect_matches(
            "http://127.0.0.1/cb",
            "http://127.0.0.1:5555/other"
        ));
        assert!(!redirect_matches(
            "http://127.0.0.1/cb",
            "http://localhost/cb"
        ));
        assert!(!redirect_matches(
            "https://a.example/cb",
            "https://a.example:444/cb"
        ));
    }

    #[test]
    fn origins_and_resources() {
        assert_eq!(
            origin_of(Some("Example.com")).as_deref(),
            Some("https://example.com")
        );
        assert_eq!(
            origin_of(Some("localhost:3100")).as_deref(),
            Some("http://localhost:3100")
        );
        assert_eq!(
            origin_of(Some("[::1]:80")).as_deref(),
            Some("http://[::1]:80")
        );
        assert_eq!(origin_of(None), None);
        let s = svc();
        let o = "https://example.com";
        assert_eq!(
            s.resource_of(o, "https://example.com/mcp").as_deref(),
            Some("/mcp")
        );
        assert_eq!(
            s.resource_of(o, "https://EXAMPLE.com/mcp/").as_deref(),
            Some("/mcp")
        );
        assert_eq!(s.resource_of(o, "https://example.com/data"), None);
        assert_eq!(s.resource_of(o, "https://other.com/mcp"), None);
        assert_eq!(s.resource_of(o, "https://example.com/mcpx"), None);
    }

    #[test]
    fn grant_roles_narrow_but_never_add() {
        let s = OAuthService::from_config(
            "/oauth",
            &json!({ "allowedRoles": "U E" }),
            Some(&json!({ "jwtSecret": "s" })),
        )
        .unwrap();
        let user = vec!["U".to_string(), "A".to_string(), "E".to_string()];
        assert_eq!(s.grant_roles(&user, None), vec!["U", "E"]);
        assert_eq!(s.grant_roles(&user, Some("E A X")), vec!["E"]);
    }

    #[test]
    fn records_and_blobs_are_tamper_evident() {
        let s = svc();
        let mut rec = json!({ "sub": "ann", "roles": "U" });
        s.seal("t", "ab", "sec", &mut rec);
        assert!(s.sealed("t", "ab", "sec", &rec));
        assert!(!s.sealed("t", "ab", "other", &rec));
        assert!(!s.sealed("u", "ab", "sec", &rec));
        let mut escalated = rec.clone();
        escalated["roles"] = json!("U A");
        assert!(!s.sealed("t", "ab", "sec", &escalated));

        let blob = s.sign_blob("rs2-oauth-at-v1", &json!({ "sub": "ann" }));
        assert_eq!(
            s.open_blob("rs2-oauth-at-v1", &blob),
            Some(json!({ "sub": "ann" }))
        );
        assert_eq!(
            s.open_blob("rs2-oauth-tx-v1", &blob),
            None,
            "tags separate blob kinds"
        );
        let (body, sig) = blob.split_once('.').unwrap();
        let forged = format!("{}.{sig}", B64.encode(r#"{"sub":"root"}"#));
        assert_ne!(forged, format!("{body}.{sig}"));
        assert_eq!(s.open_blob("rs2-oauth-at-v1", &forged), None);
    }

    /// Pinned in `rs2-worker/test/oauth.test.ts` too: a token or record
    /// minted on one host verifies on the other.
    #[test]
    fn signatures_match_the_worker_host() {
        let s = OAuthService::from_config(
            "/oauth",
            &json!({}),
            Some(&json!({ "jwtSecret": "vector-secret" })),
        )
        .unwrap();
        let payload = json!({
            "v": 1, "sub": "ann@example.com", "roles": "U", "extra": { "tier": "é" },
            "aud": ["/mcp"], "cid": "rs2cl_00", "gid": "00ff", "iat": 1_700_000_000u64,
            "exp": 1_700_003_600u64,
        });
        assert_eq!(
            s.sign_blob("rs2-oauth-at-v1", &payload),
            "eyJhdWQiOlsiL21jcCJdLCJjaWQiOiJyczJjbF8wMCIsImV4cCI6MTcwMDAwMzYwMCwiZXh0cmEiOnsidGllciI6IsOpIn0sImdpZCI6IjAwZmYiLCJpYXQiOjE3MDAwMDAwMDAsInJvbGVzIjoiVSIsInN1YiI6ImFubkBleGFtcGxlLmNvbSIsInYiOjF9.zoE-DgjakOeIvXRQVig_gGkIjScIlND0NP3cO5k6UHQ"
        );
        let mut rec =
            json!({ "cid": "rs2cl_00", "sub": "ann@example.com", "roles": "U", "expires": 1 });
        s.seal("rs2-oauth-grant-v1", "00ff", "s3cret", &mut rec);
        assert_eq!(
            rec["seal"],
            json!("95-d1BFi9la1KIhaMo98oILEeTuuCiF9J7sUMiOt_as")
        );
    }
}
