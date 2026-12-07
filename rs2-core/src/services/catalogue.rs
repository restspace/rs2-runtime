//! External service/adapter catalogues (control plane).
//!
//! A [`CatalogueClient`] is a HOST capability — not a sandbox grant — handed
//! only to the `services` self-config mount. It fetches catalogue documents and
//! code bundles from operator-allowlisted hosts (an SSRF bound), reusing the
//! outbound [`HttpOut`] adapter. The registered catalogue list itself lives in
//! tenant config; this client only performs the bounded fetches.

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::capabilities::HttpOut;
use crate::error::RsError;
use crate::message::Message;

/// A catalogue document served at a registered URL: a list of installable items.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CatalogueDoc {
    #[serde(default)]
    pub items: Vec<CatalogueItem>,
}

/// One installable service or adapter advertised by a catalogue: a module
/// manifest (`crate::manifest`, `docs/agents/code-manifest.md`) plus the two
/// catalogue fields, `version` and `bundleUrl`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogueItem {
    pub name: String,
    /// `"js"` or `"wasm"`.
    pub engine: String,
    /// The version the fetched bundle and this item's manifest must hash to
    /// (`manifest::version_with`).
    pub version: String,
    /// Absolute URL serving the bundle bytes.
    pub bundle_url: String,
    /// Every other field: the rest of the manifest (`kind`, `paths`,
    /// `capabilities`, `configSchema`, …).
    #[serde(flatten)]
    pub rest: serde_json::Map<String, serde_json::Value>,
}

impl CatalogueItem {
    /// The module manifest this item describes: everything but `version`
    /// and `bundleUrl`.
    pub fn manifest(&self) -> serde_json::Value {
        let mut m = self.rest.clone();
        m.insert("name".into(), serde_json::json!(self.name));
        m.insert("engine".into(), serde_json::json!(self.engine));
        serde_json::Value::Object(m)
    }
}

/// Host-side catalogue fetch capability (operator-bounded). Injected only into
/// the `services` mount's context.
#[async_trait]
pub trait CatalogueClient: Send + Sync {
    /// Fetch and parse a catalogue document.
    async fn fetch_catalogue(&self, url: &str) -> Result<CatalogueDoc, RsError>;
    /// Fetch raw bundle bytes.
    async fn fetch_bundle(&self, url: &str) -> Result<bytes::Bytes, RsError>;
    /// Whether `url`'s host is on the operator allowlist (no I/O).
    fn host_allowed(&self, url: &str) -> bool;
}

/// The real client: a bounded outbound `GET` over [`HttpOut`], gated by the
/// operator host-allowlist (wildcard patterns, reusing `outbound::host_matches`)
/// before any I/O.
pub struct HttpCatalogueClient {
    http: Arc<dyn HttpOut>,
    hosts: Vec<String>,
}

impl HttpCatalogueClient {
    pub fn new(http: Arc<dyn HttpOut>, hosts: Vec<String>) -> Self {
        HttpCatalogueClient { http, hosts }
    }

    fn check_host(&self, url: &str) -> Result<(), RsError> {
        let host = crate::outbound::url_host(url)
            .ok_or_else(|| RsError::bad_request(format!("catalogue URL '{url}' has no host")))?;
        if self
            .hosts
            .iter()
            .any(|p| crate::outbound::host_matches(p, &host))
        {
            Ok(())
        } else {
            Err(RsError::capability_denied(&format!(
                "catalogue fetch to '{host}'"
            )))
        }
    }

    async fn get_bytes(&self, url: &str) -> Result<bytes::Bytes, RsError> {
        self.check_host(url)?;
        let req = Message::request(http::Method::GET, url, "-");
        let mut resp = self.http.request(req).await?;
        let status = resp.status.unwrap_or(http::StatusCode::BAD_GATEWAY);
        if !status.is_success() {
            return Err(RsError::new(
                502,
                crate::error::codes::CONTRACT_VIOLATION,
                "Catalogue Fetch Failed",
                format!("fetching '{url}' returned {}", status.as_u16()),
            ));
        }
        match &mut resp.body {
            Some(b) => Ok(b.materialize(64 * 1024 * 1024).await?.clone()),
            None => Ok(bytes::Bytes::new()),
        }
    }
}

#[async_trait]
impl CatalogueClient for HttpCatalogueClient {
    async fn fetch_catalogue(&self, url: &str) -> Result<CatalogueDoc, RsError> {
        let bytes = self.get_bytes(url).await?;
        serde_json::from_slice(&bytes).map_err(|e| {
            RsError::bad_request(format!(
                "catalogue '{url}' is not a valid catalogue document: {e}"
            ))
        })
    }

    async fn fetch_bundle(&self, url: &str) -> Result<bytes::Bytes, RsError> {
        self.get_bytes(url).await
    }

    fn host_allowed(&self, url: &str) -> bool {
        self.check_host(url).is_ok()
    }
}
