# Code-module manifest — design

The one description of a `code:` module (service or adapter): what a scaffold
writes, what `rs2 deploy` sends, what a catalogue item carries, what the host
enforces, and what discovery/MCP publish. Replaces the old split between the
scaffold's `manifest.json` (endpoints/capabilities/configSchema, read only by
`rs2 test`) and the deploy-time `X-RS2-Manifest` (one input/output schema for
the whole mount). No backward compatibility with either old shape.

Decided 2026-12-07. Status by phase is at the end.

## A. Shape

```jsonc
{ "name": "orders-svc",
  "kind": "service",                 // "service" | "adapter"
  "adapterKind": "data",             // adapters only: "data" | "file" | "query" | "message"
  "engine": "js",                    // "js" | "wasm"
  "description": "…",
  "configSchema": { … },             // JSON Schema for the mount's `config` (minus base keys)
  "capabilities": {                  // grants the code calls through ctx.request(name, …)
    "orders": { "type": "prefix", "description": "…" },
    "stripe": { "type": "httpOut", "optional": true } },
  "strict": false,                   // true: a path no template matches is 404
  "paths": {
    "/stats":              { "GET":  { "effect": "pure", "params": {…}, "outputSchema": {…} } },
    "/orders/":            { "pattern": "store", "facets": ["patch"], "schema": {…} },
    "/orders/{id}/refund": { "POST": { "effect": "unsafe", "inputSchema": {…} } },
    "/catalog/":           { "pattern": "store", "containers": true, "schema": "dynamic" } } }
```

Only `name`, `kind` and `engine` are required. Adapters carry no `paths` (they
are served through stock services, which describe themselves).

### A.1 Path items

A path item **with a `pattern` key is a store node**; any other is an
**endpoint map** (`METHOD → operation`).

- **Templates.** Start with `/`. Segments are literals or a whole-segment
  `{name}` (`[A-Za-z_][A-Za-z0-9_]*`, unique within the template). No regex,
  no wildcards, no partial-segment params.
- **Store node** — the key ends in `/`. `pattern` ∈ `store | store-transform |
  store-view` (the wrapper's set minus the non-store ones); optional `facets`
  (strings, as on a wrapper); `schema` is a JSON Schema object (static: the
  host validates child writes) or the string `"dynamic"` (the guest serves
  `<container>/.schema.json`); `containers: true` means children one level
  down are containers, each with its own schema (the `data`-service shape —
  then `schema` must be `"dynamic"` or absent). A store node covers its whole
  subtree, any depth.
- **Endpoint map** — the key does not end in `/`, except the mount root `/`.
  Methods: `GET POST PUT PATCH DELETE` (HEAD follows GET; OPTIONS is the
  host's). Operation fields: `effect` (`pure|idempotent|unsafe`; default `pure`
  for GET, `unsafe` otherwise), `description`, `params` (GET: query-string
  object schema), `inputSchema` (non-GET: body schema), `outputSchema`,
  `requestMediaType`, `responseMediaType` (default `application/json`).
- `description` is allowed on both kinds.

### A.2 Matching (one function, both hosts, shared vectors)

Input: the mount-relative service path (leading `/`, as `MsgUrl::service_path`).

1. Endpoint templates with the same segment count, each segment literal-equal
   or a param. If several match, compare left to right: at the first segment
   where they differ, a literal beats a param.
2. Otherwise store nodes whose segments prefix the path (`/orders` and
   `/orders/` both hit node `/orders/`); the longest prefix wins.
3. Otherwise no match.

An explicit endpoint therefore beats a store node's descendants
(`/orders/x/refund` is the endpoint). Validation rejects two endpoint templates
that are identical once params are renamed (`/a/{x}` vs `/a/{y}`) — every other
overlap is resolved by rule 1.

The match result is `{template, params, node}`; it is stamped on the request to
the guest as `x-rs2-route: {"template": "/orders/{id}/refund", "params": {"id": "abc"}}`.

## B. Identity and storage

- `version = hex(sha256(sha256(bundle) ‖ sha256(canonical_json(manifest))))[0..16]`
  when a manifest is present; `version_of(bundle)` (unchanged) when not.
  `canonical_json` is `crypto::canonical_json` (sorted keys at every level); a
  vector is pinned in both hosts' unit tests. So `code:x@v` pins the contract
  the host enforces, and a catalogue hash check covers both.
- Deploy: `POST /services/code/<name>/` (or `PUT …/<name>/<version>`, which
  must match) with the manifest in `X-RS2-Manifest`. Validated at upload (400
  listing every problem). Stored as the sidecar
  `.rs2-code/<name>/<version>.manifest.json`; `manifest.name` must equal
  `<name>`, `manifest.engine` the bundle's engine.
- The manifest is **optional**. A bundle without one runs as pure pass-through
  and appears on no agent surface (it stays in `/.well-known/rs2/services`).
- Catalogue item = manifest fields + `version` + `bundleUrl`. Install fetches
  the bundle, rebuilds the manifest from the item's manifest fields, verifies
  the combined hash equals `version`, and stores both.
  `/catalogue/available` shows `capabilities` so grants can be approved.
- `rs2 sync` already forwards the sidecar; the target recomputes the same
  version.

## C. Enforcement (host-side, before the guest runs)

`CodeService` loads the manifest with the bundle (cached together; compiled
validators and the route table are built once).

| Situation | Result |
|---|---|
| Endpoint matched, method not listed | **405**, `Allow` from the template's methods (+HEAD with GET, OPTIONS) |
| Endpoint matched, body fails `inputSchema` | **422** `errors: [{path, message}]` (wrapper's shape) |
| Store node with static `schema`, PUT/POST to a non-directory child | validated, **422** on failure; PATCH and `.schema.json` are not |
| No match, `strict: false` | passed through |
| No match, `strict: true` | **404** |
| Any match | `x-rs2-route` stamped |

At `PUT /services/raw` (the validate-before-go-live point), for each `code:`
mount whose bundle has a manifest: `config` minus the base keys
(`access`, `grants`, `limits`, `store`, `webSocket`, `description`, `x-*`, …)
is validated against `configSchema` (400), and every non-optional
`capabilities` entry must be granted with a matching `type` (400 naming the
missing grant). A grant's type is its `type` field, or `prefix` when it has
none (the code service's own rule); declared types are `prefix | httpOut |
store | socket | images`. Extra grants are allowed.

## D. Discovery and MCP

- **Agent surface** — a `code:` mount with a manifest yields: an **entity** per
  store node (`path` = mount base + node path without the trailing `/`,
  `pattern`, `facets`, `schema` when static, `schemaUrlPattern` when
  `containers`); a **query** per endpoint `GET` (`params`, `output`); an
  **action** per other method. Every query and action entry carries `method`
  and `pathParams` (the template's `{name}`s, in order); pipeline and wrapper
  actions gain `method: "POST"`, `pathParams: []`. Templated paths are emitted
  as templates (`/m/orders/{id}/refund`).
- **MCP** — path params become required string arguments, substituted (percent-
  encoded) into the path and removed from the body/query; actions are sent with
  their `method`. Entities are unchanged.
- **OpenAPI** — one path item per template (`{name}` params declared in-path);
  store nodes `$ref` `StoreContainer`/`StoreChild`; static schemas inlined;
  dynamic ones described by `describedby`.
- **OPTIONS** — new `Service::describe(&self, path) -> Option<Value>` hook
  (default `None`, like `well_known`). The host calls it on `OPTIONS`; `Some`
  is merged over `describe_mount` and supplies `Allow`. `CodeService` answers
  from the manifest: the matched node/endpoint, its schemas, its methods.
- **Dynamic schemas** are lazy only: discovery emits URL patterns and never
  invokes a guest.

## E. CLI

- `rs2 new <name>` scaffolds **JS** (`--wasm` for a Rust component), with a
  manifest in this shape.
- `rs2 test` validates via the same `rs2_core::manifest::validate`.
- `rs2 deploy` reads `manifest.json` beside the entry's project (or
  `--manifest`) and sends it; warns when there is none.

## F. Code map

| Concern | Rust | Worker |
|---|---|---|
| Model, validation, matcher, version | `rs2-core/src/manifest.rs` | `rs2-worker/src/runtime/manifest.ts` |
| `manifestSchema` | `config_schema::catalogue()` → fixture | `src/fixtures/catalogue.json` |
| Deploy / install / config checks | `services/services_config.rs` | `services/services-config.ts` |
| Enforcement, `x-rs2-route`, `describe` | `services/code.rs` | `services/code.ts` |
| Surface / OpenAPI / OPTIONS | `discovery.rs`, `runtime.rs` | `runtime/discovery.ts`, `runtime/dispatch.ts` |
| MCP | `services/mcp.rs` | `services/mcp.ts` |
| Shared vectors | `rs2-core/tests/fixtures/manifest-vectors.json` (read by both) | |
| Conformance | `conformance/http/code-manifest.test.ts` | |

## G. Status

1. Model + matcher + version + `manifestSchema` — done
2. Identity (deploy, install, sync) — pending
3. Enforcement + config checks — pending
4. Discovery + OPTIONS + MCP — pending
5. CLI — pending
6. Docs (skill, manual, cloudflare.md §D) + manifests for bundled guests — pending
