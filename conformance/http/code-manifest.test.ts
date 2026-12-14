// Code-module manifests over HTTP (`docs/agents/code-manifest.md`), on both
// hosts: deploy identity (the version covers the manifest) and refusals.
// Mirrors `rs2-core/tests/code_manifest.rs`. Later phases add enforcement
// in front of the guest and what discovery and MCP publish.

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { afterAll, beforeAll, describe, expect, test } from "vitest";

import { PACKAGE_ROOT, type Rs2Client, type Rs2Response } from "./src/client.ts";
import { baseConfig, Seed } from "./src/seed.ts";

function status(res: Rs2Response, want: number, msg: string): void {
  expect(res.status, `${msg}: ${res.describe()}`).toBe(want);
}

const vectors = JSON.parse(readFileSync(resolve(PACKAGE_ROOT, "..", "manifest-vectors.json"), "utf8"));
const sha = (b: string | Buffer): Buffer => createHash("sha256").update(b).digest();
function canonical(v: any): string {
  if (Array.isArray(v)) return `[${v.map(canonical).join(",")}]`;
  if (v && typeof v === "object") {
    return `{${Object.keys(v).sort().map((k) => `${JSON.stringify(k)}:${canonical(v[k])}`).join(",")}}`;
  }
  return JSON.stringify(v);
}
const versionWith = (bundle: string, manifest: unknown): string =>
  sha(Buffer.concat([sha(bundle), sha(canonical(manifest))])).toString("hex").slice(0, 16);
const versionOf = (bundle: string): string => sha(bundle).toString("hex").slice(0, 16);

/** Echoes what the guest saw: method, path, the stamped route, the body. */
const ECHO = `export default async (msg, ctx) => ({
  status: 200,
  body: { method: msg.method, url: msg.url, route: msg.headers["x-rs2-route"] ?? null, body: msg.body }
});`;

const ORDERS = {
  name: "orders",
  kind: "service",
  engine: "js",
  configSchema: { type: "object", properties: { currency: { type: "string" } } },
  capabilities: { ledger: { type: "prefix" }, stripe: { type: "httpOut", optional: true } },
  paths: {
    "/stats": { GET: { params: { type: "object", properties: { since: { type: "string" } } } } },
    "/orders/": { pattern: "store", schema: { type: "object", required: ["total"] } },
    "/orders/{id}/refund": {
      POST: {
        effect: "idempotent",
        inputSchema: { type: "object", required: ["amount"], properties: { amount: { type: "number" } } },
      },
    },
    "/catalog/": { pattern: "store-view", containers: true, schema: "dynamic" },
  },
};

describe("code manifest", () => {
  let seed: Seed;
  let admin: Rs2Client;

  function deploy(name: string, bundle: string, manifest?: unknown, raw?: string): Promise<Rs2Response> {
    const headers: Record<string, string> = {};
    if (raw !== undefined) headers["x-rs2-manifest"] = raw;
    else if (manifest !== undefined) headers["x-rs2-manifest"] = JSON.stringify(manifest);
    return admin.post(`/services/code/${name}/`, { body: bundle, contentType: "application/javascript", headers });
  }

  beforeAll(async () => {
    seed = await Seed.create();
    admin = seed.admin;
  });

  afterAll(async () => {
    await admin?.delete("/services/code/orders/?confirm=orders");
    await seed?.restore();
  });

  test("the shared version vectors are what this runner computes", () => {
    for (const c of vectors.versions) expect(versionWith(c.bundle, c.manifest)).toBe(c.version);
  });

  test("[identity] the version covers the manifest", async () => {
    let res = await deploy("orders", ECHO, ORDERS);
    status(res, 201, "deploy with a manifest");
    const version = res.json().version as string;
    expect(version).toBe(versionWith(ECHO, ORDERS));
    expect(version).not.toBe(versionOf(ECHO));

    res = await deploy("orders", ECHO);
    status(res, 201, "deploy without one");
    expect(res.json().version).toBe(versionOf(ECHO));

    const headers = { "x-rs2-manifest": JSON.stringify(ORDERS) };
    res = await admin.put(`/services/code/orders/${versionOf(ECHO)}`, {
      body: ECHO,
      contentType: "application/javascript",
      headers,
    });
    status(res, 409, "PUT at the bundle-only hash");
    res = await admin.put(`/services/code/orders/${version}`, { body: ECHO, contentType: "application/javascript", headers });
    expect([200, 201], res.describe()).toContain(res.status);

    // The sidecar is the manifest as deployed.
    res = await admin.get(`/services/code/orders/${version}.manifest.json`);
    status(res, 200, "read the sidecar");
    expect(res.json()).toEqual(ORDERS);
  });

  test("[identity] a bad manifest is refused with every problem", async () => {
    const bad = {
      name: "orders",
      kind: "service",
      engine: "js",
      paths: { "/a/{x}": { GET: {} }, "/a/{y}": { GET: {} }, "/b/": { GET: {} } },
    };
    let res = await deploy("orders", ECHO, bad);
    status(res, 400, "overlapping templates + a slash without a pattern");
    const detail = String(res.problem().detail);
    expect(detail).toContain("match exactly the same paths");
    expect(detail).toContain("needs a 'pattern'");

    res = await deploy("orders", ECHO, { ...ORDERS, name: "billing" });
    status(res, 400, "named differently from the bundle");
    res = await deploy("orders", ECHO, { ...ORDERS, engine: "wasm" });
    status(res, 400, "the wrong engine");
    res = await deploy("orders", ECHO, undefined, "{nope");
    status(res, 400, "not JSON");
  });

  /** Deploy with `manifest` and mount at `/m`; the `PUT /services/raw` response. */
  async function mount(manifest: any, mountConfig: unknown): Promise<Rs2Response> {
    const res = await deploy(manifest.name, ECHO, manifest);
    status(res, 201, "deploy");
    const config = baseConfig();
    config.mounts.push({ path: "/m", service: res.json().ref, config: mountConfig as any });
    return seed.tryPutConfig(config);
  }

  const granted = () => ({ access: "open", currency: "GBP", grants: { ledger: { prefix: "/data/ledger" } } });

  test("[enforce] the host checks the manifest before the guest", async () => {
    status(await mount(ORDERS, granted()), 204, "mount");
    try {
      const anon = seed.anon;
      let res = await anon.post("/m/orders/a%20b/refund", { json: { amount: 5 } });
      status(res, 200, "a matched endpoint reaches the guest");
      expect(JSON.parse(res.json().route)).toEqual({ template: "/orders/{id}/refund", params: { id: "a b" } });

      res = await anon.post("/m/orders/o1/refund", { json: { amount: "lots" } });
      status(res, 422, "inputSchema failure");
      // Hosts differ in how many ancestor errors they add; the leaf is common.
      expect(((res.problem() as any).errors as any[]).map((e) => e.path)).toContain("/amount");

      res = await anon.get("/m/orders/o1/refund");
      status(res, 405, "an undeclared verb");
      expect(res.headers.get("allow")).toBe("POST, OPTIONS");

      res = await anon.put("/m/orders/o1", { json: { note: "no total" } });
      status(res, 422, "a store child write without the required field");
      res = await anon.put("/m/orders/o1", { json: { total: 3 } });
      status(res, 200, "a valid store child write");
      for (const [method, path] of [["PATCH", "/m/orders/o1"], ["GET", "/m/orders/"], ["POST", "/m/orders/"]] as const) {
        res = await anon.request(method, path, method === "GET" ? {} : { json: { note: "x" } });
        status(res, 200, `${method} ${path} is not validated`);
      }

      res = await anon.get("/m/elsewhere");
      status(res, 200, "an undescribed path passes through");
      expect(res.json().route).toBeNull();
    } finally {
      await seed.putConfig(baseConfig());
    }
  });

  test("[enforce] a strict manifest 404s undescribed paths", async () => {
    status(await mount({ ...ORDERS, strict: true }, granted()), 204, "mount");
    try {
      status(await seed.anon.get("/m/elsewhere"), 404, "undescribed under strict");
      status(await seed.anon.get("/m/stats"), 200, "described");
    } finally {
      await seed.putConfig(baseConfig());
    }
  });

  test("[config] the mount config is checked against the manifest", async () => {
    let res = await mount(ORDERS, { access: "open" });
    status(res, 400, "missing required grant");
    expect(String(res.problem().detail)).toContain("needs a 'prefix' grant named 'ledger'");

    res = await mount(ORDERS, { access: "open", grants: { ledger: { type: "httpOut", hosts: ["x.example"] } } });
    status(res, 400, "grant of the wrong type");
    expect(String(res.problem().detail)).toContain("grant 'ledger' is 'httpOut'");

    res = await mount(ORDERS, { ...granted(), currency: 5 });
    status(res, 400, "configSchema failure");
    expect(String(res.problem().detail)).toContain("config/currency");
  });
});
