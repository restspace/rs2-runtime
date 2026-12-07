// Code-module manifests over HTTP (`docs/agents/code-manifest.md`), on both
// hosts: deploy identity (the version covers the manifest) and refusals.
// Mirrors `rs2-core/tests/code_manifest.rs`. Later phases add enforcement
// in front of the guest and what discovery and MCP publish.

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { afterAll, beforeAll, describe, expect, test } from "vitest";

import { PACKAGE_ROOT, type Rs2Client, type Rs2Response } from "./src/client.ts";
import { Seed } from "./src/seed.ts";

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
});
