//! Code-module manifests end to end (`docs/agents/code-manifest.md`): deploy
//! identity, host-side enforcement in front of the guest, and what discovery
//! and MCP publish. The JS engine runs the guest, so most cases need `js`.

// Without it the shared helpers have no callers.
#![cfg_attr(not(feature = "js"), allow(dead_code))]

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use http::{Method, StatusCode};
use serde_json::{json, Value};

use rs2_core::adapters::{LocalFsFileStore, MemDataStore};
use rs2_core::message::{Body, MediaType, Message};
use rs2_core::router::Tenancy;
use rs2_core::runtime::ConfigLoader;
use rs2_core::tenant::{Adapters, TenantConfig};
use rs2_core::wrapper::LimitTable;
use rs2_core::{RsError, Runtime};

struct MutableLoader(Mutex<Value>);

#[async_trait]
impl ConfigLoader for MutableLoader {
    async fn load_tenant(&self, _tenant: &str) -> Result<TenantConfig, RsError> {
        serde_json::from_value(self.0.lock().unwrap().clone())
            .map_err(|e| RsError::internal(e.to_string()))
    }
    async fn load_raw(&self, _tenant: &str) -> Result<(Value, String), RsError> {
        Ok((self.0.lock().unwrap().clone(), "v".to_string()))
    }
    async fn save_raw(
        &self,
        _tenant: &str,
        config: &Value,
        _expected_version: Option<&str>,
    ) -> Result<String, RsError> {
        *self.0.lock().unwrap() = config.clone();
        Ok("v2".to_string())
    }
}

fn base_config() -> Value {
    json!({ "mounts": [
        { "path": "/services", "service": "services", "config": { "access": "open" } },
        { "path": "/data", "service": "data", "config": { "access": "open" } }
    ] })
}

fn runtime(root: &std::path::Path) -> Arc<Runtime> {
    let adapters = Adapters::new(
        Arc::new(LocalFsFileStore::new(root)),
        Arc::new(MemDataStore::new()),
    );
    Runtime::new(
        Tenancy::Single { tenant: "t".into() },
        adapters,
        Arc::new(MutableLoader(Mutex::new(base_config()))),
        LimitTable::default(),
    )
}

fn req(method: Method, path: &str) -> Message {
    Message::request(method, path, "t")
}

async fn body_json(msg: &mut Message) -> Value {
    msg.body
        .as_mut()
        .expect("body")
        .as_json(1 << 20)
        .await
        .expect("json body")
}

/// Echoes what the guest saw: method, path, the stamped route, and the body.
const ECHO: &str = r#"export default async (msg, ctx) => ({
  status: 200,
  body: { method: msg.method, url: msg.url, route: msg.headers["x-rs2-route"] ?? null, body: msg.body }
});"#;

fn orders_manifest() -> Value {
    json!({
        "name": "orders", "kind": "service", "engine": "js",
        "configSchema": { "type": "object", "properties": { "currency": { "type": "string" } } },
        "capabilities": {
            "ledger": { "type": "prefix" },
            "stripe": { "type": "httpOut", "optional": true }
        },
        "paths": {
            "/stats": { "GET": { "params": { "type": "object",
                "properties": { "since": { "type": "string" } } } } },
            "/orders/": { "pattern": "store", "schema": { "type": "object", "required": ["total"] } },
            "/orders/{id}/refund": { "POST": {
                "effect": "idempotent",
                "inputSchema": { "type": "object", "required": ["amount"],
                    "properties": { "amount": { "type": "number" } } } } },
            "/catalog/": { "pattern": "store-view", "containers": true, "schema": "dynamic" }
        }
    })
}

async fn deploy(rt: &Runtime, name: &str, bundle: &str, manifest: Option<&Value>) -> Message {
    let mut msg =
        req(Method::POST, &format!("/services/code/{name}/")).with_body(Body::from_bytes(
            bundle.as_bytes().to_vec(),
            MediaType::new("application/javascript"),
        ));
    if let Some(m) = manifest {
        msg.set_header("x-rs2-manifest", &m.to_string());
    }
    rt.handle(msg).await
}

// ---------------------------------------------------------------------------
// identity
// ---------------------------------------------------------------------------

#[cfg(feature = "js")]
#[tokio::test]
async fn the_version_covers_the_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime(dir.path());
    let manifest = orders_manifest();
    let mut resp = deploy(&rt, "orders", ECHO, Some(&manifest)).await;
    assert_eq!(resp.status, Some(StatusCode::CREATED), "{:?}", resp.body);
    let version = body_json(&mut resp).await["version"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        version,
        rs2_core::manifest::version_with(ECHO.as_bytes(), &manifest)
    );
    assert_ne!(
        version,
        rs2_core::services::code::version_of(ECHO.as_bytes())
    );

    // The same bytes without a manifest are a different version.
    let mut bare = deploy(&rt, "orders", ECHO, None).await;
    assert_eq!(
        body_json(&mut bare).await["version"],
        json!(rs2_core::services::code::version_of(ECHO.as_bytes()))
    );

    // PUT must name the combined hash: the bundle-only hash is a 409.
    let mut put = req(
        Method::PUT,
        &format!(
            "/services/code/orders/{}",
            rs2_core::services::code::version_of(ECHO.as_bytes())
        ),
    )
    .with_body(Body::from_bytes(
        ECHO.as_bytes().to_vec(),
        MediaType::new("application/javascript"),
    ));
    put.set_header("x-rs2-manifest", &manifest.to_string());
    assert_eq!(rt.handle(put).await.status, Some(StatusCode::CONFLICT));

    // …and the combined hash is accepted.
    let mut put =
        req(Method::PUT, &format!("/services/code/orders/{version}")).with_body(Body::from_bytes(
            ECHO.as_bytes().to_vec(),
            MediaType::new("application/javascript"),
        ));
    put.set_header("x-rs2-manifest", &manifest.to_string());
    let status = rt.handle(put).await.status;
    assert!(
        matches!(status, Some(StatusCode::OK) | Some(StatusCode::CREATED)),
        "{status:?}"
    );
}

#[cfg(feature = "js")]
#[tokio::test]
async fn deploy_refuses_a_bad_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime(dir.path());

    // Structurally invalid, and every problem reported.
    let bad = json!({ "name": "orders", "kind": "service", "engine": "js",
        "paths": { "/a/{x}": { "GET": {} }, "/a/{y}": { "GET": {} }, "/b/": { "GET": {} } } });
    let mut resp = deploy(&rt, "orders", ECHO, Some(&bad)).await;
    assert_eq!(resp.status, Some(StatusCode::BAD_REQUEST));
    let detail = body_json(&mut resp).await["detail"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(detail.contains("match exactly the same paths"), "{detail}");
    assert!(detail.contains("needs a 'pattern'"), "{detail}");

    // Named differently from the bundle.
    let mut other = orders_manifest();
    other["name"] = json!("billing");
    assert_eq!(
        deploy(&rt, "orders", ECHO, Some(&other)).await.status,
        Some(StatusCode::BAD_REQUEST)
    );

    // The wrong engine.
    let mut wasm = orders_manifest();
    wasm["engine"] = json!("wasm");
    assert_eq!(
        deploy(&rt, "orders", ECHO, Some(&wasm)).await.status,
        Some(StatusCode::BAD_REQUEST)
    );

    // Not JSON.
    let mut msg = req(Method::POST, "/services/code/orders/").with_body(Body::from_bytes(
        ECHO.as_bytes().to_vec(),
        MediaType::new("application/javascript"),
    ));
    msg.set_header("x-rs2-manifest", "{nope");
    assert_eq!(rt.handle(msg).await.status, Some(StatusCode::BAD_REQUEST));
}

// ---------------------------------------------------------------------------
// enforcement
// ---------------------------------------------------------------------------

/// Deploy `bundle` with `manifest` and mount it at `/m` with `mount_config`;
/// returns the `PUT /services/raw` response.
async fn mount(rt: &Runtime, manifest: &Value, bundle: &str, mount_config: Value) -> Message {
    let name = manifest["name"].as_str().unwrap();
    let mut resp = deploy(rt, name, bundle, Some(manifest)).await;
    assert_eq!(resp.status, Some(StatusCode::CREATED), "{:?}", resp.body);
    let code_ref = body_json(&mut resp).await["ref"]
        .as_str()
        .unwrap()
        .to_string();
    let mut config = base_config();
    config["mounts"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "path": "/m", "service": code_ref, "config": mount_config }));
    rt.handle(req(Method::PUT, "/services/raw").with_json(&config))
        .await
}

fn granted() -> Value {
    json!({ "access": "open", "currency": "GBP", "grants": { "ledger": { "prefix": "/data/ledger" } } })
}

#[cfg(feature = "js")]
#[tokio::test]
async fn the_host_enforces_the_manifest_before_the_guest() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime(dir.path());
    let resp = mount(&rt, &orders_manifest(), ECHO, granted()).await;
    assert_eq!(resp.status, Some(StatusCode::NO_CONTENT), "{:?}", resp.body);

    // A matched endpoint reaches the guest with its route stamped.
    let mut resp = rt
        .handle(req(Method::POST, "/m/orders/a%20b/refund").with_json(&json!({ "amount": 5 })))
        .await;
    assert_eq!(resp.status, Some(StatusCode::OK));
    let seen = body_json(&mut resp).await;
    let route: Value = serde_json::from_str(seen["route"].as_str().unwrap()).unwrap();
    assert_eq!(
        route,
        json!({ "template": "/orders/{id}/refund", "params": { "id": "a b" } })
    );

    // A body that fails inputSchema is a 422 the guest never sees.
    let mut resp = rt
        .handle(req(Method::POST, "/m/orders/o1/refund").with_json(&json!({ "amount": "lots" })))
        .await;
    assert_eq!(resp.status, Some(StatusCode::UNPROCESSABLE_ENTITY));
    let problem = body_json(&mut resp).await;
    assert_eq!(problem["errors"][0]["path"], "/amount", "{problem}");

    // An undeclared verb on an endpoint is a 405 naming the declared ones.
    let resp = rt.handle(req(Method::GET, "/m/orders/o1/refund")).await;
    assert_eq!(resp.status, Some(StatusCode::METHOD_NOT_ALLOWED));
    assert_eq!(resp.header("allow"), Some("POST, OPTIONS"));

    // A store node validates whole-record writes to a child…
    let resp = rt
        .handle(req(Method::PUT, "/m/orders/o1").with_json(&json!({ "note": "no total" })))
        .await;
    assert_eq!(resp.status, Some(StatusCode::UNPROCESSABLE_ENTITY));
    let resp = rt
        .handle(req(Method::PUT, "/m/orders/o1").with_json(&json!({ "total": 3 })))
        .await;
    assert_eq!(resp.status, Some(StatusCode::OK));
    // …but not partial updates, listings or the container itself.
    for (method, path) in [
        (Method::PATCH, "/m/orders/o1"),
        (Method::GET, "/m/orders/"),
        (Method::POST, "/m/orders/"),
    ] {
        let resp = rt
            .handle(req(method.clone(), path).with_json(&json!({ "note": "x" })))
            .await;
        assert_eq!(resp.status, Some(StatusCode::OK), "{method} {path}");
    }

    // A path no template matches passes through (the manifest is not strict).
    let mut resp = rt.handle(req(Method::GET, "/m/elsewhere")).await;
    assert_eq!(resp.status, Some(StatusCode::OK));
    assert_eq!(body_json(&mut resp).await["route"], Value::Null);
}

#[cfg(feature = "js")]
#[tokio::test]
async fn a_strict_manifest_404s_undescribed_paths() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime(dir.path());
    let mut manifest = orders_manifest();
    manifest["strict"] = json!(true);
    let resp = mount(&rt, &manifest, ECHO, granted()).await;
    assert_eq!(resp.status, Some(StatusCode::NO_CONTENT), "{:?}", resp.body);
    assert_eq!(
        rt.handle(req(Method::GET, "/m/elsewhere")).await.status,
        Some(StatusCode::NOT_FOUND)
    );
    assert_eq!(
        rt.handle(req(Method::GET, "/m/stats")).await.status,
        Some(StatusCode::OK)
    );
}

#[cfg(feature = "js")]
#[tokio::test]
async fn mount_config_is_checked_against_the_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime(dir.path());
    let manifest = orders_manifest();

    // The required grant is missing (the optional one may be).
    let mut resp = mount(&rt, &manifest, ECHO, json!({ "access": "open" })).await;
    assert_eq!(resp.status, Some(StatusCode::BAD_REQUEST));
    let detail = body_json(&mut resp).await["detail"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        detail.contains("needs a 'prefix' grant named 'ledger'"),
        "{detail}"
    );

    // The grant has the wrong type.
    let wrong = json!({ "access": "open", "grants": {
        "ledger": { "type": "httpOut", "hosts": ["x.example"] } } });
    let mut resp = mount(&rt, &manifest, ECHO, wrong).await;
    assert_eq!(resp.status, Some(StatusCode::BAD_REQUEST));
    let detail = body_json(&mut resp).await["detail"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(detail.contains("grant 'ledger' is 'httpOut'"), "{detail}");

    // The module's own config fails configSchema; host keys are not checked.
    let mut bad = granted();
    bad["currency"] = json!(5);
    let mut resp = mount(&rt, &manifest, ECHO, bad).await;
    assert_eq!(resp.status, Some(StatusCode::BAD_REQUEST));
    let detail = body_json(&mut resp).await["detail"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(detail.contains("config/currency"), "{detail}");
}
