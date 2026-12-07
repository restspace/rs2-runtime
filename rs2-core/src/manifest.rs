//! Code-module manifest (`docs/agents/code-manifest.md`): the one description
//! of a `code:` module — what `rs2 new` scaffolds, what `rs2 deploy` sends as
//! `X-RS2-Manifest`, what a catalogue item carries, what the host enforces in
//! front of the guest, and what discovery and MCP publish.
//!
//! Structure is checked against [`manifest_schema`] (published in the services
//! catalogue, so `rs2 test`, the admin UI and the Worker read the same rules);
//! the semantic rules a schema cannot say — template syntax, store-node vs
//! endpoint keys, overlapping templates, schemas that must compile — are
//! checked here. The Worker's twin is `rs2-worker/src/runtime/manifest.ts`;
//! both are held to `tests/fixtures/manifest-vectors.json`.

use std::collections::{BTreeMap, HashSet};

use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

/// The verbs an endpoint may declare. HEAD follows GET; OPTIONS is the host's.
pub const METHODS: &[&str] = &["GET", "POST", "PUT", "PATCH", "DELETE"];
/// Effect classes, as everywhere else on the agent surface.
pub const EFFECTS: &[&str] = &["pure", "idempotent", "unsafe"];
/// Discovery patterns a store node may present (the wrapper's store set).
pub const STORE_PATTERNS: &[&str] = &["store", "store-transform", "store-view"];
/// Grant types a module may declare it needs (`code.rs` / `engines/js.rs`).
pub const CAPABILITY_TYPES: &[&str] = &["prefix", "httpOut", "store", "socket", "images"];

/// JSON Schema (draft-07) for a manifest document. Structure only — the
/// semantic rules live in [`Manifest::parse`].
pub fn manifest_schema() -> Value {
    let operation = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "effect": { "enum": EFFECTS },
            "description": { "type": "string" },
            "params": { "type": "object" },
            "inputSchema": { "type": ["object", "boolean"] },
            "outputSchema": { "type": ["object", "boolean"] },
            "requestMediaType": { "type": "string" },
            "responseMediaType": { "type": "string" }
        }
    });
    let mut endpoint_props = Map::new();
    for m in METHODS {
        endpoint_props.insert(
            (*m).to_string(),
            json!({ "$ref": "#/definitions/operation" }),
        );
    }
    endpoint_props.insert("description".into(), json!({ "type": "string" }));
    json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "RS2 code-module manifest",
        "type": "object",
        "required": ["name", "kind", "engine"],
        "additionalProperties": false,
        "properties": {
            "name": { "type": "string", "pattern": "^[A-Za-z0-9][A-Za-z0-9_-]*$" },
            "kind": { "enum": ["service", "adapter"] },
            "adapterKind": { "enum": ["data", "file", "query", "message"] },
            "engine": { "enum": ["js", "wasm"] },
            "description": { "type": "string" },
            "configSchema": { "type": "object" },
            "capabilities": {
                "type": "object",
                "additionalProperties": {
                    "type": "object",
                    "required": ["type"],
                    "additionalProperties": false,
                    "properties": {
                        "type": { "enum": CAPABILITY_TYPES },
                        "optional": { "type": "boolean" },
                        "description": { "type": "string" }
                    }
                }
            },
            "strict": { "type": "boolean" },
            "paths": {
                "type": "object",
                "additionalProperties": {
                    "anyOf": [
                        { "$ref": "#/definitions/storeNode" },
                        { "$ref": "#/definitions/endpoint" }
                    ]
                }
            }
        },
        "definitions": {
            "operation": operation,
            "storeNode": {
                "type": "object",
                "required": ["pattern"],
                "additionalProperties": false,
                "properties": {
                    "pattern": { "enum": STORE_PATTERNS },
                    "facets": { "type": "array", "items": { "type": "string" } },
                    "schema": { "anyOf": [ { "type": "object" }, { "const": "dynamic" } ] },
                    "containers": { "type": "boolean" },
                    "description": { "type": "string" }
                }
            },
            "endpoint": {
                "type": "object",
                "additionalProperties": false,
                "properties": endpoint_props
            }
        }
    })
}

/// A capability the module calls through `ctx.request(name, …)`.
#[derive(Debug, Clone)]
pub struct CapabilityDecl {
    pub name: String,
    pub kind: String,
    pub optional: bool,
}

/// One declared method on an endpoint template.
#[derive(Debug, Clone)]
pub struct Operation {
    pub method: String,
    pub effect: String,
    /// The operation object as declared (schemas, media types, description).
    pub doc: Value,
}

/// A store node's schema: none, a static JSON Schema the host enforces on
/// child writes, or `"dynamic"` (the guest serves `.schema.json`).
#[derive(Debug, Clone)]
pub enum NodeSchema {
    None,
    Static(Value),
    Dynamic,
}

#[derive(Debug, Clone)]
pub struct StoreNode {
    pub pattern: String,
    pub facets: Vec<String>,
    pub schema: NodeSchema,
    pub containers: bool,
    pub doc: Value,
}

#[derive(Debug, Clone)]
pub enum RouteItem {
    Endpoint(Vec<Operation>),
    Store(StoreNode),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Lit(String),
    Param(String),
}

/// One `paths` entry, compiled.
#[derive(Debug, Clone)]
pub struct Route {
    /// The key as declared (`/orders/{id}/refund`, `/orders/`).
    pub template: String,
    segments: Vec<Segment>,
    pub item: RouteItem,
}

impl Route {
    /// The template's `{name}` params, in path order.
    pub fn param_names(&self) -> Vec<&str> {
        self.segments
            .iter()
            .filter_map(|s| match s {
                Segment::Param(p) => Some(p.as_str()),
                Segment::Lit(_) => None,
            })
            .collect()
    }

    pub fn store(&self) -> Option<&StoreNode> {
        match &self.item {
            RouteItem::Store(n) => Some(n),
            RouteItem::Endpoint(_) => None,
        }
    }

    pub fn operations(&self) -> &[Operation] {
        match &self.item {
            RouteItem::Endpoint(ops) => ops,
            RouteItem::Store(_) => &[],
        }
    }

    pub fn operation(&self, method: &str) -> Option<&Operation> {
        self.operations().iter().find(|o| o.method == method)
    }

    /// The `Allow` set for an endpoint: its declared verbs, HEAD with GET,
    /// and OPTIONS. Store nodes answer `None` (the store contract decides).
    pub fn allowed_methods(&self) -> Option<Vec<String>> {
        let ops = match &self.item {
            RouteItem::Endpoint(ops) => ops,
            RouteItem::Store(_) => return None,
        };
        let mut out = Vec::new();
        for m in METHODS {
            if ops.iter().any(|o| o.method == *m) {
                out.push((*m).to_string());
                if *m == "GET" {
                    out.push("HEAD".to_string());
                }
            }
        }
        out.push("OPTIONS".to_string());
        Some(out)
    }

    /// Params renamed away: two templates with the same shape overlap exactly.
    fn shape(&self) -> String {
        let mut s = String::new();
        for seg in &self.segments {
            s.push('/');
            match seg {
                Segment::Lit(l) => s.push_str(l),
                Segment::Param(_) => s.push_str("{}"),
            }
        }
        if self.store().is_some() {
            s.push('/');
        }
        s
    }
}

/// A request path resolved against the manifest.
#[derive(Debug, Clone)]
pub struct RouteMatch<'m> {
    pub route: &'m Route,
    /// Template params, percent-decoded, in path order.
    pub params: Vec<(String, String)>,
}

impl RouteMatch<'_> {
    /// The `x-rs2-route` header value stamped on the request to the guest.
    pub fn header_value(&self) -> String {
        let mut params = Map::new();
        for (k, v) in &self.params {
            params.insert(k.clone(), Value::String(v.clone()));
        }
        json!({ "template": self.route.template, "params": params }).to_string()
    }
}

/// Request header carrying the matched route to the guest.
pub const ROUTE_HEADER: &str = "x-rs2-route";

/// A validated, compiled manifest.
#[derive(Debug, Clone)]
pub struct Manifest {
    /// The document as declared — what the sidecar stores and the hash covers.
    pub doc: Value,
    pub name: String,
    pub kind: String,
    pub engine: String,
    pub strict: bool,
    pub config_schema: Option<Value>,
    pub capabilities: Vec<CapabilityDecl>,
    pub routes: Vec<Route>,
}

impl Manifest {
    /// Validate and compile. On failure, every problem found, each prefixed
    /// with where it is (`paths./a/{x}.POST.inputSchema: …`).
    pub fn parse(doc: &Value) -> Result<Manifest, Vec<String>> {
        let schema = manifest_schema();
        let validator = jsonschema::validator_for(&schema).expect("manifest schema compiles");
        let structural: Vec<String> = validator
            .iter_errors(doc)
            .map(|e| {
                let at = e.instance_path.to_string();
                if at.is_empty() {
                    e.to_string()
                } else {
                    format!("{}: {e}", pointer_to_dots(&at))
                }
            })
            .collect();
        if !structural.is_empty() {
            return Err(structural);
        }

        let mut problems = Vec::new();
        let s = |k: &str| {
            doc.get(k)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string()
        };
        let kind = s("kind");

        let config_schema = doc.get("configSchema").cloned();
        if let Some(cs) = &config_schema {
            check_schema(cs, "configSchema", &mut problems);
        }

        let mut capabilities = Vec::new();
        if let Some(caps) = doc.get("capabilities").and_then(|c| c.as_object()) {
            for (name, decl) in caps {
                capabilities.push(CapabilityDecl {
                    name: name.clone(),
                    kind: decl["type"].as_str().unwrap_or("").to_string(),
                    optional: decl
                        .get("optional")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false),
                });
            }
        }

        let mut routes = Vec::new();
        if let Some(paths) = doc.get("paths").and_then(|p| p.as_object()) {
            if kind == "adapter" && !paths.is_empty() {
                problems.push(
                    "paths: an adapter is served through a stock service and declares no paths"
                        .to_string(),
                );
            }
            for (template, item) in paths {
                if let Some(route) = compile_route(template, item, &mut problems) {
                    routes.push(route);
                }
            }
        }

        // Equal shapes overlap on every path; any other overlap is settled by
        // the matching order, so this is the only conflict there is.
        let mut seen: BTreeMap<String, &str> = BTreeMap::new();
        for r in &routes {
            if let Some(prev) = seen.insert(r.shape(), &r.template) {
                problems.push(format!(
                    "paths: '{}' and '{prev}' match exactly the same paths",
                    r.template
                ));
            }
        }

        if !problems.is_empty() {
            return Err(problems);
        }
        Ok(Manifest {
            doc: doc.clone(),
            name: s("name"),
            kind,
            engine: s("engine"),
            strict: doc.get("strict").and_then(|v| v.as_bool()).unwrap_or(false),
            config_schema,
            capabilities,
            routes,
        })
    }

    /// Resolve a mount-relative service path (`/orders/abc/refund`; `/` is the
    /// mount root). Endpoints first — same segment count, and at the first
    /// segment where two candidates differ a literal beats a param; endpoints
    /// match only non-directory paths, except the root. Then the store node
    /// with the longest matching prefix.
    pub fn route(&self, service_path: &str) -> Option<RouteMatch<'_>> {
        let trimmed = service_path.trim_start_matches('/');
        let is_dir = trimmed.is_empty() || trimmed.ends_with('/');
        let segs: Vec<&str> = trimmed
            .trim_end_matches('/')
            .split('/')
            .filter(|s| !s.is_empty())
            .collect();

        let mut best: Option<&Route> = None;
        for r in self.routes.iter().filter(|r| r.store().is_none()) {
            if r.segments.len() != segs.len() || (is_dir && !segs.is_empty()) {
                continue;
            }
            if !segments_match(&r.segments, &segs) {
                continue;
            }
            best = match best {
                Some(b) if !more_specific(&r.segments, &b.segments) => Some(b),
                _ => Some(r),
            };
        }
        if best.is_none() {
            for r in self.routes.iter().filter(|r| r.store().is_some()) {
                if r.segments.len() > segs.len()
                    || !segments_match(&r.segments, &segs[..r.segments.len()])
                {
                    continue;
                }
                best = match best {
                    Some(b) if b.segments.len() >= r.segments.len() => Some(b),
                    _ => Some(r),
                };
            }
        }
        let route = best?;
        let params = route
            .segments
            .iter()
            .zip(segs.iter())
            .filter_map(|(seg, val)| match seg {
                Segment::Param(p) => Some((
                    p.clone(),
                    percent_encoding::percent_decode_str(val)
                        .decode_utf8_lossy()
                        .into_owned(),
                )),
                Segment::Lit(_) => None,
            })
            .collect();
        Some(RouteMatch { route, params })
    }

    pub fn capability(&self, name: &str) -> Option<&CapabilityDecl> {
        self.capabilities.iter().find(|c| c.name == name)
    }
}

fn segments_match(template: &[Segment], segs: &[&str]) -> bool {
    template.iter().zip(segs).all(|(t, s)| match t {
        Segment::Lit(l) => l == s,
        Segment::Param(_) => true,
    })
}

/// `a` beats `b` (equal length): at the first differing position, a literal.
fn more_specific(a: &[Segment], b: &[Segment]) -> bool {
    for (x, y) in a.iter().zip(b) {
        match (x, y) {
            (Segment::Lit(_), Segment::Param(_)) => return true,
            (Segment::Param(_), Segment::Lit(_)) => return false,
            _ => {}
        }
    }
    false
}

fn compile_route(template: &str, item: &Value, problems: &mut Vec<String>) -> Option<Route> {
    let at = format!("paths.{template}");
    let is_store = item.get("pattern").is_some();
    if !template.starts_with('/') {
        problems.push(format!("{at}: a path starts with '/'"));
        return None;
    }
    if is_store && !template.ends_with('/') {
        problems.push(format!(
            "{at}: a store node (it has a 'pattern') must end in '/'"
        ));
        return None;
    }
    if !is_store && template != "/" && template.ends_with('/') {
        problems.push(format!(
            "{at}: a path ending in '/' is a store node and needs a 'pattern'"
        ));
        return None;
    }
    let body = template.trim_start_matches('/').trim_end_matches('/');
    let mut segments = Vec::new();
    let mut names = HashSet::new();
    if !body.is_empty() {
        for seg in body.split('/') {
            if seg.is_empty() {
                problems.push(format!("{at}: empty path segment"));
                return None;
            }
            if let Some(name) = seg.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                let valid = name
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                    && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
                if !valid {
                    problems.push(format!(
                        "{at}: '{{{name}}}' is not a valid param name (letters, digits, '_')"
                    ));
                    return None;
                }
                if !names.insert(name.to_string()) {
                    problems.push(format!("{at}: param '{{{name}}}' appears twice"));
                    return None;
                }
                segments.push(Segment::Param(name.to_string()));
            } else if seg.contains('{') || seg.contains('}') {
                problems.push(format!(
                    "{at}: a param is a whole segment ('{{name}}'), not part of one"
                ));
                return None;
            } else {
                segments.push(Segment::Lit(seg.to_string()));
            }
        }
    }

    let item_obj = item.as_object().cloned().unwrap_or_default();
    let route_item = if is_store {
        let schema = match item_obj.get("schema") {
            None => NodeSchema::None,
            Some(Value::String(_)) => NodeSchema::Dynamic,
            Some(s) => {
                check_schema(s, &format!("{at}.schema"), problems);
                NodeSchema::Static(s.clone())
            }
        };
        let containers = item_obj
            .get("containers")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if containers && matches!(schema, NodeSchema::Static(_)) {
            problems.push(format!(
                "{at}: with 'containers' each container has its own schema; 'schema' must be \"dynamic\" or absent"
            ));
        }
        RouteItem::Store(StoreNode {
            pattern: item_obj["pattern"].as_str().unwrap_or("store").to_string(),
            facets: item_obj
                .get("facets")
                .and_then(|f| f.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default(),
            schema,
            containers,
            doc: item.clone(),
        })
    } else {
        let mut ops = Vec::new();
        for m in METHODS {
            let Some(op) = item_obj.get(*m) else { continue };
            for key in ["params", "inputSchema", "outputSchema"] {
                if let Some(s) = op.get(key) {
                    check_schema(s, &format!("{at}.{m}.{key}"), problems);
                }
            }
            if *m == "GET" && op.get("inputSchema").is_some() {
                problems.push(format!(
                    "{at}.GET: a GET takes 'params' (the query string), not 'inputSchema'"
                ));
            }
            if *m != "GET" && op.get("params").is_some() {
                problems.push(format!(
                    "{at}.{m}: 'params' describes a GET query string; use 'inputSchema' for a body"
                ));
            }
            let effect = op
                .get("effect")
                .and_then(|v| v.as_str())
                .unwrap_or(if *m == "GET" { "pure" } else { "unsafe" })
                .to_string();
            ops.push(Operation {
                method: (*m).to_string(),
                effect,
                doc: op.clone(),
            });
        }
        if ops.is_empty() {
            problems.push(format!(
                "{at}: declares no methods (one of {})",
                METHODS.join(", ")
            ));
        }
        RouteItem::Endpoint(ops)
    };
    Some(Route {
        template: template.to_string(),
        segments,
        item: route_item,
    })
}

fn check_schema(schema: &Value, at: &str, problems: &mut Vec<String>) {
    if let Err(e) = jsonschema::validator_for(schema) {
        problems.push(format!("{at}: not a valid JSON Schema: {e}"));
    }
}

/// `/paths/~1a~1{x}/POST` → `paths./a/{x}.POST` — the dotted form the
/// semantic checks use, so both kinds of problem read alike.
fn pointer_to_dots(pointer: &str) -> String {
    pointer
        .trim_start_matches('/')
        .split('/')
        .map(|p| p.replace("~1", "/").replace("~0", "~"))
        .collect::<Vec<_>>()
        .join(".")
}

/// Content-addressed version of a bundle deployed with a manifest:
/// `hex(sha256(sha256(bundle) ‖ sha256(canonical(manifest))))[0..16]`, so a
/// `code:<name>@<version>` ref pins the contract the host enforces as well as
/// the code. Without a manifest the version is `code::version_of(bundle)`.
pub fn version_with(bundle: &[u8], manifest: &Value) -> String {
    let mut outer = Sha256::new();
    outer.update(Sha256::digest(bundle));
    outer.update(Sha256::digest(canonical(manifest).as_bytes()));
    outer
        .finalize()
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// `crypto::canonical_json` with integral floats written as integers, so the
/// text matches the Worker's `JSON.stringify` (which has one number type) and
/// a manifest hashes the same on both hosts.
pub fn canonical(v: &Value) -> String {
    crate::crypto::canonical_json(&normalize_numbers(v))
}

fn normalize_numbers(v: &Value) -> Value {
    match v {
        Value::Number(n) if n.is_f64() => {
            let f = n.as_f64().unwrap_or(0.0);
            if f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0 {
                json!(f as i64)
            } else {
                v.clone()
            }
        }
        Value::Array(a) => Value::Array(a.iter().map(normalize_numbers).collect()),
        Value::Object(m) => Value::Object(
            m.iter()
                .map(|(k, v)| (k.clone(), normalize_numbers(v)))
                .collect(),
        ),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn orders() -> Manifest {
        Manifest::parse(&json!({
            "name": "orders-svc", "kind": "service", "engine": "js",
            "paths": {
                "/stats": { "GET": { "params": { "type": "object" } } },
                "/orders/": { "pattern": "store", "schema": { "type": "object" } },
                "/orders/{id}/refund": { "POST": { "inputSchema": { "type": "object" } } },
                "/orders/special/refund": { "POST": {} },
                "/{a}/x": { "GET": {} },
                "/": { "GET": {} }
            }
        }))
        .unwrap()
    }

    fn hit(m: &Manifest, p: &str) -> Option<String> {
        m.route(p).map(|r| r.route.template.clone())
    }

    #[test]
    fn literal_beats_param_and_endpoints_beat_stores() {
        let m = orders();
        assert_eq!(
            hit(&m, "/orders/abc/refund").as_deref(),
            Some("/orders/{id}/refund")
        );
        assert_eq!(
            hit(&m, "/orders/special/refund").as_deref(),
            Some("/orders/special/refund")
        );
        assert_eq!(hit(&m, "/orders/abc").as_deref(), Some("/orders/"));
        assert_eq!(hit(&m, "/orders/").as_deref(), Some("/orders/"));
        assert_eq!(hit(&m, "/orders").as_deref(), Some("/orders/"));
        assert_eq!(hit(&m, "/orders/a/b/c").as_deref(), Some("/orders/"));
        assert_eq!(hit(&m, "/stats").as_deref(), Some("/stats"));
        assert_eq!(hit(&m, "/stats/"), None);
        assert_eq!(hit(&m, "/").as_deref(), Some("/"));
        assert_eq!(hit(&m, "/nope"), None);
        let r = m.route("/orders/a%20b/refund").unwrap();
        assert_eq!(r.params, vec![("id".to_string(), "a b".to_string())]);
    }

    #[test]
    fn rejects_bad_templates_and_overlaps() {
        let bad = |paths: Value| {
            Manifest::parse(
                &json!({ "name": "x", "kind": "service", "engine": "js", "paths": paths }),
            )
            .unwrap_err()
        };
        assert!(
            bad(json!({ "/a/{x}": { "GET": {} }, "/a/{y}": { "POST": {} } }))[0]
                .contains("match exactly the same paths")
        );
        assert!(bad(json!({ "/a": { "pattern": "store" } }))[0].contains("must end in '/'"));
        assert!(bad(json!({ "/a/": { "GET": {} } }))[0].contains("needs a 'pattern'"));
        assert!(bad(json!({ "/a{x}": { "GET": {} } }))[0].contains("whole segment"));
        assert!(bad(json!({ "/a/{x}/{x}": { "GET": {} } }))[0].contains("appears twice"));
        assert!(bad(json!({ "/a": {} }))[0].contains("declares no methods"));
        assert!(bad(json!({ "/a": { "TRACE": {} } }))[0].starts_with("paths./a"));
        assert!(
            bad(json!({ "/c/": { "pattern": "store", "containers": true, "schema": {} } }))[0]
                .contains("containers")
        );
    }

    #[test]
    fn version_pins_manifest_and_ignores_key_order_and_float_form() {
        let a = version_with(b"code", &json!({ "name": "x", "n": 1.0, "k": "service" }));
        let b = version_with(b"code", &json!({ "k": "service", "n": 1, "name": "x" }));
        assert_eq!(a, b);
        assert_ne!(a, version_with(b"code", &json!({ "name": "y" })));
        assert_eq!(a.len(), 16);
    }
}
