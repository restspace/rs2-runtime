//! The shared code-manifest vectors (`conformance/manifest-vectors.json`):
//! routing, validation and version hashing that the Worker's
//! `test/manifest.test.ts` checks against the same file.

use rs2_core::manifest::{version_with, Manifest};
use serde_json::{json, Value};

fn vectors() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../conformance/manifest-vectors.json"
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn routes_match_the_shared_vectors() {
    let v = vectors();
    let m = Manifest::parse(&v["manifest"]).unwrap();
    for case in v["routes"].as_array().unwrap() {
        let path = case["path"].as_str().unwrap();
        let got = m.route(path);
        match case["template"].as_str() {
            None => assert!(got.is_none(), "{path}: expected no match"),
            Some(t) => {
                let got = got.unwrap_or_else(|| panic!("{path}: expected {t}"));
                assert_eq!(got.route.template, t, "{path}");
                let params: serde_json::Map<String, Value> = got
                    .params
                    .iter()
                    .map(|(k, v)| (k.clone(), json!(v)))
                    .collect();
                assert_eq!(Value::Object(params), case["params"], "{path}");
            }
        }
    }
    for case in v["allow"].as_array().unwrap() {
        let t = case["template"].as_str().unwrap();
        let route = m.routes.iter().find(|r| r.template == t).unwrap();
        assert_eq!(
            json!(route.allowed_methods().unwrap()),
            case["methods"],
            "{t}"
        );
    }
}

#[test]
fn invalid_manifests_are_rejected() {
    let v = vectors();
    for case in v["invalid"].as_array().unwrap() {
        let mut doc = json!({
            "name": "x",
            "kind": case.get("kind").cloned().unwrap_or(json!("service")),
            "engine": "js",
        });
        if let Some(p) = case.get("paths") {
            doc["paths"] = p.clone();
        }
        if let Some(extra) = case.get("extra").and_then(|e| e.as_object()) {
            for (k, val) in extra {
                doc[k] = val.clone();
            }
        }
        assert!(Manifest::parse(&doc).is_err(), "accepted: {}", case["why"]);
    }
}

#[test]
fn versions_match_the_shared_vectors() {
    let v = vectors();
    for case in v["versions"].as_array().unwrap() {
        let got = version_with(
            case["bundle"].as_str().unwrap().as_bytes(),
            &case["manifest"],
        );
        assert_eq!(got, case["version"].as_str().unwrap());
    }
}
