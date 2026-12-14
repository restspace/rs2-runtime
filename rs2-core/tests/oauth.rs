//! The `oauth` service end to end, as an MCP client drives it: a 401 that
//! points at metadata, registration, the browser consent, the code swap,
//! calling the resource, refresh rotation with reuse detection, revocation.

use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine as _;
use http::{Method, StatusCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use rs2_core::adapters::{LocalFsFileStore, MemDataStore};
use rs2_core::capabilities::DataStore;
use rs2_core::message::{Body, MediaType, Message};
use rs2_core::router::Tenancy;
use rs2_core::runtime::ConfigLoader;
use rs2_core::tenant::{Adapters, TenantConfig};
use rs2_core::wrapper::LimitTable;
use rs2_core::{RsError, Runtime};

const HOST: &str = "example.com";
const ORIGIN: &str = "https://example.com";
const REDIRECT: &str = "http://127.0.0.1:4567/callback";
const VERIFIER: &str = "a-very-long-pkce-code-verifier-of-at-least-43-characters-xyz";

struct StaticLoader(Value);

#[async_trait]
impl ConfigLoader for StaticLoader {
    async fn load_tenant(&self, _tenant: &str) -> Result<TenantConfig, RsError> {
        serde_json::from_value(self.0.clone()).map_err(|e| RsError::internal(e.to_string()))
    }
}

fn config(oauth: Option<Value>) -> Value {
    let mut mounts = vec![
        json!({ "path": "/auth", "service": "auth", "config": { "access": "open" } }),
        json!({ "path": "/mcp", "service": "mcp",
                "config": { "access": { "read": "U", "invoke": "U" } } }),
        json!({ "path": "/data", "service": "data",
                "config": { "access": { "read": "U", "write": "U" } } }),
    ];
    if let Some(cfg) = oauth {
        mounts.push(json!({ "path": "/oauth", "service": "oauth", "config": cfg }));
    }
    json!({ "auth": { "jwtSecret": "oauth-test-secret" }, "mounts": mounts })
}

async fn runtime(config: Value) -> Arc<Runtime> {
    let dir = tempfile::tempdir().unwrap();
    let data = Arc::new(MemDataStore::new());
    data.put(
        "t",
        "users",
        "ann@example.com",
        json!({ "passwordHash": rs2_core::services::auth::hash_password("pw").unwrap(),
                "roles": "U A" }),
    )
    .await
    .unwrap();
    let adapters = Adapters::new(Arc::new(LocalFsFileStore::new(dir.keep())), data);
    Runtime::new(
        Tenancy::Single { tenant: "t".into() },
        adapters,
        Arc::new(StaticLoader(config)),
        LimitTable::default(),
    )
}

fn req(method: Method, path: &str) -> Message {
    let mut m = Message::request(method, path, "t");
    m.set_header("host", HOST);
    m
}

fn form(method: Method, path: &str, pairs: &[(&str, &str)]) -> Message {
    let enc = |s: &str| {
        percent_encoding::utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()
    };
    let body: Vec<String> = pairs
        .iter()
        .map(|(k, v)| format!("{k}={}", enc(v)))
        .collect();
    req(method, path).with_body(Body::from_string(
        body.join("&"),
        MediaType::new("application/x-www-form-urlencoded"),
    ))
}

async fn json_of(resp: &mut Message) -> Value {
    resp.body
        .as_mut()
        .expect("body")
        .as_json(1 << 20)
        .await
        .expect("json")
}

async fn text_of(resp: &mut Message) -> String {
    let b = resp.body.as_mut().expect("body");
    String::from_utf8(b.materialize(1 << 20).await.unwrap().to_vec()).unwrap()
}

fn query_param(url: &str, name: &str) -> Option<String> {
    let q = url.split_once('?')?.1;
    q.split('&').find_map(|p| {
        let (k, v) = p.split_once('=')?;
        (k == name).then(|| {
            percent_encoding::percent_decode_str(v)
                .decode_utf8_lossy()
                .into_owned()
        })
    })
}

fn challenge() -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(VERIFIER.as_bytes()))
}

fn authorize_url(client_id: &str) -> String {
    format!(
        "/oauth/authorize?response_type=code&client_id={client_id}&redirect_uri={}\
         &code_challenge={}&code_challenge_method=S256&state=st8&resource={}",
        percent_encoding::utf8_percent_encode(REDIRECT, percent_encoding::NON_ALPHANUMERIC),
        challenge(),
        percent_encoding::utf8_percent_encode(
            &format!("{ORIGIN}/mcp"),
            percent_encoding::NON_ALPHANUMERIC
        ),
    )
}

async fn register(rt: &Runtime) -> String {
    let mut resp = rt
        .handle(req(Method::POST, "/oauth/register").with_json(&json!({
            "client_name": "Test Agent", "redirect_uris": [REDIRECT],
            "token_endpoint_auth_method": "none"
        })))
        .await;
    assert_eq!(resp.status, Some(StatusCode::CREATED));
    let body = json_of(&mut resp).await;
    assert_eq!(body["token_endpoint_auth_method"], "none");
    body["client_id"].as_str().unwrap().to_string()
}

/// GET the consent page, then POST the login + approval: the code.
async fn consent(rt: &Runtime, client_id: &str) -> String {
    let mut page = rt.handle(req(Method::GET, &authorize_url(client_id))).await;
    assert_eq!(page.status, Some(StatusCode::OK));
    assert_eq!(page.header("x-frame-options"), Some("DENY"));
    let html = text_of(&mut page).await;
    assert!(
        html.contains("Test Agent") && html.contains("Unverified app"),
        "{html}"
    );
    let tx = html
        .split("name=\"tx\" value=\"")
        .nth(1)
        .and_then(|r| r.split('"').next())
        .expect("tx field")
        .to_string();

    let mut wrong = rt
        .handle(form(
            Method::POST,
            "/oauth/authorize",
            &[
                ("tx", &tx),
                ("email", "ann@example.com"),
                ("password", "nope"),
                ("action", "approve"),
            ],
        ))
        .await;
    assert_eq!(wrong.status, Some(StatusCode::OK));
    assert!(text_of(&mut wrong)
        .await
        .contains("Wrong email or password"));

    let ok = rt
        .handle(form(
            Method::POST,
            "/oauth/authorize",
            &[
                ("tx", &tx),
                ("email", "ann@example.com"),
                ("password", "pw"),
                ("action", "approve"),
            ],
        ))
        .await;
    assert_eq!(ok.status, Some(StatusCode::SEE_OTHER));
    let location = ok.header("location").unwrap().to_string();
    assert!(location.starts_with(REDIRECT), "{location}");
    assert_eq!(query_param(&location, "state").as_deref(), Some("st8"));
    assert_eq!(
        query_param(&location, "iss").as_deref(),
        Some("https://example.com/oauth")
    );
    query_param(&location, "code").expect("code")
}

async fn swap_code(rt: &Runtime, client_id: &str, code: &str) -> Message {
    rt.handle(form(
        Method::POST,
        "/oauth/token",
        &[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("code_verifier", VERIFIER),
            ("client_id", client_id),
            ("redirect_uri", REDIRECT),
        ],
    ))
    .await
}

async fn refresh(rt: &Runtime, token: &str) -> Message {
    rt.handle(form(
        Method::POST,
        "/oauth/token",
        &[("grant_type", "refresh_token"), ("refresh_token", token)],
    ))
    .await
}

fn mcp_call(bearer: Option<&str>) -> Message {
    let mut m = req(Method::POST, "/mcp").with_json(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}
    }));
    if let Some(b) = bearer {
        m.set_header("authorization", &format!("Bearer {b}"));
    }
    m
}

#[tokio::test]
async fn an_mcp_client_connects_end_to_end() {
    let rt = runtime(config(Some(json!({ "access": "open" })))).await;

    // 1. Anonymous: a 401 that says where the metadata is.
    let resp = rt.handle(mcp_call(None)).await;
    assert_eq!(resp.status, Some(StatusCode::UNAUTHORIZED));
    assert_eq!(
        resp.header("www-authenticate"),
        Some("Bearer resource_metadata=\"https://example.com/.well-known/oauth-protected-resource/mcp\"")
    );

    // 2. Discovery.
    let mut prm = rt
        .handle(req(
            Method::GET,
            "/.well-known/oauth-protected-resource/mcp",
        ))
        .await;
    assert_eq!(prm.status, Some(StatusCode::OK));
    let prm = json_of(&mut prm).await;
    assert_eq!(prm["resource"], "https://example.com/mcp");
    assert_eq!(
        prm["authorization_servers"],
        json!(["https://example.com/oauth"])
    );
    let mut asm = rt
        .handle(req(
            Method::GET,
            "/.well-known/oauth-authorization-server/oauth",
        ))
        .await;
    assert_eq!(asm.status, Some(StatusCode::OK));
    let asm = json_of(&mut asm).await;
    assert_eq!(asm["issuer"], "https://example.com/oauth");
    assert_eq!(asm["token_endpoint"], "https://example.com/oauth/token");
    assert_eq!(
        asm["registration_endpoint"],
        "https://example.com/oauth/register"
    );
    assert_eq!(asm["code_challenge_methods_supported"], json!(["S256"]));

    // 3. Register, consent, swap the code.
    let client_id = register(&rt).await;
    let code = consent(&rt, &client_id).await;
    let mut tokens = swap_code(&rt, &client_id, &code).await;
    assert_eq!(tokens.status, Some(StatusCode::OK));
    let tokens = json_of(&mut tokens).await;
    assert_eq!(tokens["token_type"], "Bearer");
    assert_eq!(tokens["scope"], "U A");
    let access = tokens["access_token"].as_str().unwrap().to_string();
    let refresh1 = tokens["refresh_token"].as_str().unwrap().to_string();
    assert!(access.starts_with("rs2at_") && refresh1.starts_with("rs2rt_"));

    // A code is single use.
    let mut again = swap_code(&rt, &client_id, &code).await;
    assert_eq!(again.status, Some(StatusCode::BAD_REQUEST));
    assert_eq!(json_of(&mut again).await["error"], "invalid_grant");

    // 4. The token works on its resource, and only there.
    let mut listed = rt.handle(mcp_call(Some(&access))).await;
    assert_eq!(listed.status, Some(StatusCode::OK));
    assert!(json_of(&mut listed).await["result"]["tools"].is_array());
    let mut elsewhere = req(Method::GET, "/data/x/1");
    elsewhere.set_header("authorization", &format!("Bearer {access}"));
    let elsewhere = rt.handle(elsewhere).await;
    assert_eq!(elsewhere.status, Some(StatusCode::UNAUTHORIZED));
    assert_eq!(
        elsewhere.header("www-authenticate"),
        None,
        "not a resource: no challenge"
    );

    // 5. Refresh rotates; presenting the old token again revokes the grant.
    let mut r2 = refresh(&rt, &refresh1).await;
    assert_eq!(r2.status, Some(StatusCode::OK));
    let r2 = json_of(&mut r2).await;
    let refresh2 = r2["refresh_token"].as_str().unwrap().to_string();
    assert_ne!(refresh2, refresh1);
    let access2 = r2["access_token"].as_str().unwrap().to_string();
    assert_eq!(
        rt.handle(mcp_call(Some(&access2))).await.status,
        Some(StatusCode::OK)
    );

    let mut reused = refresh(&rt, &refresh1).await;
    assert_eq!(reused.status, Some(StatusCode::BAD_REQUEST));
    assert!(json_of(&mut reused).await["error_description"]
        .as_str()
        .unwrap()
        .contains("revoked"));
    assert_eq!(
        refresh(&rt, &refresh2).await.status,
        Some(StatusCode::BAD_REQUEST),
        "the whole grant ended"
    );
    let dead = rt.handle(mcp_call(Some(&access2))).await;
    assert_eq!(dead.status, Some(StatusCode::UNAUTHORIZED));
    assert_eq!(
        dead.header("www-authenticate"),
        Some("Bearer resource_metadata=\"https://example.com/.well-known/oauth-protected-resource/mcp\", error=\"invalid_token\"")
    );
}

#[tokio::test]
async fn grants_are_listed_and_revoked_by_their_owner() {
    let rt = runtime(config(Some(json!({ "access": "open" })))).await;
    let client_id = register(&rt).await;
    let code = consent(&rt, &client_id).await;
    let tokens = json_of(&mut swap_code(&rt, &client_id, &code).await).await;
    let access = tokens["access_token"].as_str().unwrap().to_string();

    // Logged in through `auth`, the user sees the connected app.
    let mut login = rt
        .handle(
            req(Method::POST, "/auth/login")
                .with_json(&json!({ "email": "ann@example.com", "password": "pw" })),
        )
        .await;
    let jwt = json_of(&mut login).await["token"]
        .as_str()
        .unwrap()
        .to_string();
    let mut list = req(Method::GET, "/oauth/grants");
    list.set_header("authorization", &format!("Bearer {jwt}"));
    let mut list = rt.handle(list).await;
    assert_eq!(list.status, Some(StatusCode::OK));
    let grants = json_of(&mut list).await;
    assert_eq!(grants.as_array().unwrap().len(), 1);
    assert_eq!(grants[0]["clientName"], "Test Agent");
    let id = grants[0]["id"].as_str().unwrap();

    // The access token can't manage grants: /oauth is not its resource.
    let mut via_token = req(Method::DELETE, &format!("/oauth/grants/{id}"));
    via_token.set_header("authorization", &format!("Bearer {access}"));
    assert_eq!(
        rt.handle(via_token).await.status,
        Some(StatusCode::UNAUTHORIZED)
    );

    let mut del = req(Method::DELETE, &format!("/oauth/grants/{id}"));
    del.set_header("authorization", &format!("Bearer {jwt}"));
    assert_eq!(rt.handle(del).await.status, Some(StatusCode::NO_CONTENT));
    assert_eq!(
        rt.handle(mcp_call(Some(&access))).await.status,
        Some(StatusCode::UNAUTHORIZED),
        "revoking a grant ends its access tokens at once"
    );
}

#[tokio::test]
async fn bad_requests_never_redirect_to_an_unregistered_uri() {
    let rt = runtime(config(Some(json!({ "access": "open" })))).await;
    let client_id = register(&rt).await;

    // Unknown redirect: a page, not a redirect.
    let url = authorize_url(&client_id).replace("4567%2Fcallback", "4567%2Fevil");
    let page = rt.handle(req(Method::GET, &url)).await;
    assert_eq!(page.status, Some(StatusCode::BAD_REQUEST));
    assert_eq!(page.header("location"), None);

    // Registered redirect (any loopback port) but no PKCE: back to the app.
    let url = authorize_url(&client_id)
        .replace("4567", "9999")
        .replace("&code_challenge_method=S256", "");
    let resp = rt.handle(req(Method::GET, &url)).await;
    assert_eq!(resp.status, Some(StatusCode::FOUND));
    let loc = resp.header("location").unwrap();
    assert!(loc.starts_with("http://127.0.0.1:9999/callback?"), "{loc}");
    assert_eq!(
        query_param(loc, "error").as_deref(),
        Some("invalid_request")
    );

    // A tampered consent form is refused.
    let resp = rt
        .handle(form(
            Method::POST,
            "/oauth/authorize",
            &[
                ("tx", "eyJ4IjoxfQ.forged"),
                ("email", "ann@example.com"),
                ("password", "pw"),
                ("action", "approve"),
            ],
        ))
        .await;
    assert_eq!(resp.status, Some(StatusCode::BAD_REQUEST));
    assert_eq!(resp.header("location"), None);

    // Registration rejects a non-loopback http redirect.
    let mut bad = rt
        .handle(
            req(Method::POST, "/oauth/register")
                .with_json(&json!({ "redirect_uris": ["http://evil.example/cb"] })),
        )
        .await;
    assert_eq!(bad.status, Some(StatusCode::BAD_REQUEST));
    assert_eq!(json_of(&mut bad).await["error"], "invalid_redirect_uri");

    // The wrong verifier fails the swap.
    let code = consent(&rt, &client_id).await;
    let mut resp = rt
        .handle(form(
            Method::POST,
            "/oauth/token",
            &[
                ("grant_type", "authorization_code"),
                ("code", &code),
                ("code_verifier", "x".repeat(43).as_str()),
                ("client_id", &client_id),
            ],
        ))
        .await;
    assert_eq!(resp.status, Some(StatusCode::BAD_REQUEST));
    assert_eq!(json_of(&mut resp).await["error"], "invalid_grant");
}

#[tokio::test]
async fn closed_registration_and_config_clients() {
    let rt = runtime(config(Some(json!({
        "access": "open", "registration": "closed",
        "clients": [{ "clientId": "desk", "clientName": "Desk App", "redirectUris": [REDIRECT] }]
    }))))
    .await;
    let mut asm = rt
        .handle(req(
            Method::GET,
            "/.well-known/oauth-authorization-server/oauth",
        ))
        .await;
    assert!(json_of(&mut asm)
        .await
        .get("registration_endpoint")
        .is_none());
    let reg = rt
        .handle(
            req(Method::POST, "/oauth/register").with_json(&json!({ "redirect_uris": [REDIRECT] })),
        )
        .await;
    assert_eq!(reg.status, Some(StatusCode::FORBIDDEN));

    let mut page = rt.handle(req(Method::GET, &authorize_url("desk"))).await;
    assert_eq!(page.status, Some(StatusCode::OK));
    let html = text_of(&mut page).await;
    assert!(
        html.contains("Desk App") && !html.contains("Unverified"),
        "{html}"
    );
}

#[tokio::test]
async fn without_an_oauth_mount_nothing_changes() {
    let rt = runtime(config(None)).await;
    let resp = rt.handle(mcp_call(None)).await;
    assert_eq!(resp.status, Some(StatusCode::UNAUTHORIZED));
    assert_eq!(resp.header("www-authenticate"), None);
    let wk = rt
        .handle(req(
            Method::GET,
            "/.well-known/oauth-protected-resource/mcp",
        ))
        .await;
    assert_eq!(wk.status, Some(StatusCode::NOT_FOUND));
    let mut fake = mcp_call(Some("rs2at_e30.c2ln"));
    fake.set_header("host", HOST);
    assert_eq!(rt.handle(fake).await.status, Some(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn two_mounts_cannot_claim_one_well_known_name() {
    let mut cfg = config(Some(json!({ "access": "open" })));
    cfg["mounts"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "path": "/oauth2", "service": "oauth", "config": { "access": "open" } }));
    let rt = runtime(cfg).await;
    let resp = rt.handle(req(Method::GET, "/mcp")).await;
    assert_eq!(resp.status, Some(StatusCode::BAD_REQUEST));
}
