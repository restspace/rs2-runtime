// The `oauth` service on the Worker host. Signatures and seals are shared
// with the Rust host (`rs2-core/src/services/oauth.rs`), so the vectors here
// are the ones pinned in its `signatures_match_the_worker_host`; the flow
// tests mirror `rs2-core/tests/oauth.rs`.

import { describe, expect, it } from "vitest";

import { seedBuiltins } from "../src/runtime/tenant-build";
import type { Adapters } from "../src/runtime/tenant-build";
import { Runtime } from "../src/runtime/dispatch";
import type { RuntimeHost } from "../src/runtime/dispatch";
import { Body } from "../src/runtime/body";
import { RsError } from "../src/runtime/error";
import type { Json, JsonObject } from "../src/runtime/error";
import { InfraSet } from "../src/runtime/infra";
import { NullLogStore, Severity } from "../src/runtime/logging";
import { MediaType } from "../src/runtime/media-type";
import { Message } from "../src/runtime/message";
import { defaultLimits } from "../src/runtime/wrapper";
import { base64UrlEncode, sha256 } from "../src/runtime/crypto";
import { hashPassword } from "../src/services/auth";
import {
  OAuthService,
  checkRedirectUri,
  formPairs,
  originOf,
  redirectMatches,
} from "../src/services/oauth";
import type { DataStore, FileStore } from "../src/capabilities/types";

const HOST = "example.com";
const ORIGIN = "https://example.com";
const REDIRECT = "http://127.0.0.1:4567/callback";
const VERIFIER = "a-very-long-pkce-code-verifier-of-at-least-43-characters-xyz";

const VECTOR_BLOB =
  "eyJhdWQiOlsiL21jcCJdLCJjaWQiOiJyczJjbF8wMCIsImV4cCI6MTcwMDAwMzYwMCwiZXh0cmEiOnsidGllciI6IsOpIn0sImdpZCI6IjAwZmYiLCJpYXQiOjE3MDAwMDAwMDAsInJvbGVzIjoiVSIsInN1YiI6ImFubkBleGFtcGxlLmNvbSIsInYiOjF9.zoE-DgjakOeIvXRQVig_gGkIjScIlND0NP3cO5k6UHQ";
const VECTOR_SEAL = "95-d1BFi9la1KIhaMo98oILEeTuuCiF9J7sUMiOt_as";

function svc(cfg: JsonObject = {}, secret = "s"): OAuthService {
  return OAuthService.fromConfig("/oauth", cfg, { jwtSecret: secret });
}

describe("oauth units", () => {
  it("form pairs decode + before percent", () => {
    expect(formPairs("a=x+y&b=%2B1&c&d=%E2%9C%93")).toEqual([
      ["a", "x y"],
      ["b", "+1"],
      ["c", ""],
      ["d", "✓"],
    ]);
  });

  it("registers and matches redirect URIs", () => {
    expect(checkRedirectUri("https://claude.ai/api/mcp/auth_callback")).toBeUndefined();
    expect(checkRedirectUri("http://localhost:3334/callback")).toBeUndefined();
    expect(checkRedirectUri("http://127.0.0.1/cb")).toBeUndefined();
    expect(checkRedirectUri("cursor://anysphere.cursor-mcp/oauth/callback")).toBeUndefined();
    expect(checkRedirectUri("http://example.com/cb")).toBeDefined();
    expect(checkRedirectUri("https://x.example/cb#frag")).toBeDefined();
    expect(checkRedirectUri("javascript:alert(1)")).toBeDefined();
    expect(checkRedirectUri("https:///nohost")).toBeDefined();
    expect(checkRedirectUri("relative/path")).toBeDefined();

    expect(redirectMatches("http://127.0.0.1:1/cb", "http://127.0.0.1:5555/cb")).toBe(true);
    expect(redirectMatches("http://127.0.0.1/cb", "http://127.0.0.1:5555/other")).toBe(false);
    expect(redirectMatches("http://127.0.0.1/cb", "http://localhost/cb")).toBe(false);
    expect(redirectMatches("https://a.example/cb", "https://a.example:444/cb")).toBe(false);
  });

  it("derives origins and resources", () => {
    expect(originOf("Example.com")).toBe("https://example.com");
    expect(originOf("localhost:3100")).toBe("http://localhost:3100");
    expect(originOf("[::1]:80")).toBe("http://[::1]:80");
    expect(originOf(undefined)).toBeUndefined();
    const s = svc();
    const o = "https://example.com";
    expect(s.resourceOf(o, "https://example.com/mcp")).toBe("/mcp");
    expect(s.resourceOf(o, "https://EXAMPLE.com/mcp/")).toBe("/mcp");
    expect(s.resourceOf(o, "https://example.com/data")).toBeUndefined();
    expect(s.resourceOf(o, "https://other.com/mcp")).toBeUndefined();
    expect(s.resourceOf(o, "https://example.com/mcpx")).toBeUndefined();
  });

  it("narrows grant roles but never adds", () => {
    const s = svc({ allowedRoles: "U E" });
    expect(s.grantRoles(["U", "A", "E"], undefined)).toEqual(["U", "E"]);
    expect(s.grantRoles(["U", "A", "E"], "E A X")).toEqual(["E"]);
  });

  it("makes records and blobs tamper-evident", async () => {
    const s = svc();
    const rec: JsonObject = { sub: "ann", roles: "U" };
    await s.seal("t", "ab", "sec", rec);
    expect(await s.sealed("t", "ab", "sec", rec)).toBe(true);
    expect(await s.sealed("t", "ab", "other", rec)).toBe(false);
    expect(await s.sealed("u", "ab", "sec", rec)).toBe(false);
    expect(await s.sealed("t", "ab", "sec", { ...rec, roles: "U A" })).toBe(false);

    const blob = await s.signBlob("rs2-oauth-at-v1", { sub: "ann" });
    expect(await s.openBlob("rs2-oauth-at-v1", blob)).toEqual({ sub: "ann" });
    expect(await s.openBlob("rs2-oauth-tx-v1", blob)).toBeUndefined();
    const sig = blob.split(".")[1]!;
    const forged = `${base64UrlEncode(new TextEncoder().encode('{"sub":"root"}'))}.${sig}`;
    expect(await s.openBlob("rs2-oauth-at-v1", forged)).toBeUndefined();
  });

  it("signs and seals the shared vectors exactly as the Rust host does", async () => {
    const s = svc({}, "vector-secret");
    const payload: JsonObject = {
      v: 1,
      sub: "ann@example.com",
      roles: "U",
      extra: { tier: "é" },
      aud: ["/mcp"],
      cid: "rs2cl_00",
      gid: "00ff",
      iat: 1_700_000_000,
      exp: 1_700_003_600,
    };
    expect(await s.signBlob("rs2-oauth-at-v1", payload)).toBe(VECTOR_BLOB);
    const rec: JsonObject = { cid: "rs2cl_00", sub: "ann@example.com", roles: "U", expires: 1 };
    await s.seal("rs2-oauth-grant-v1", "00ff", "s3cret", rec);
    expect(rec.seal).toBe(VECTOR_SEAL);
  });
});

// ---- end to end through the Worker dispatch ------------------------------

/// A Map-backed data store: enough for auth's users and oauth's records.
class MemData implements DataStore {
  readonly sets = new Map<string, Map<string, Json>>();
  private set(tenant: string, dataset: string): Map<string, Json> {
    const k = `${tenant}/${dataset}`;
    let s = this.sets.get(k);
    if (!s) this.sets.set(k, (s = new Map()));
    return s;
  }
  async get(tenant: string, dataset: string, key: string): Promise<Json> {
    const v = this.set(tenant, dataset).get(key);
    if (v === undefined) throw RsError.notFound(`no record '${key}'`);
    return structuredClone(v);
  }
  async put(tenant: string, dataset: string, key: string, value: Json): Promise<boolean> {
    const s = this.set(tenant, dataset);
    const created = !s.has(key);
    s.set(key, structuredClone(value));
    return created;
  }
  async delete(tenant: string, dataset: string, key: string): Promise<void> {
    if (!this.set(tenant, dataset).delete(key)) throw RsError.notFound(`no record '${key}'`);
  }
  async listKeys(tenant: string, dataset: string, take: number, skip: number): Promise<[string[], number]> {
    const keys = [...this.set(tenant, dataset).keys()].sort();
    return [keys.slice(skip, skip + take), keys.length];
  }
  async listDatasets(): Promise<[string[], number]> {
    return [[], 0];
  }
  async getSchema(): Promise<Json | undefined> {
    return undefined;
  }
  async putSchema(): Promise<void> {}
  async deleteDataset(): Promise<void> {}
  async scanMatching(): Promise<Array<[string, Json]>> {
    return [];
  }
  async listRecords(): Promise<[Array<[string, Json]>, number]> {
    return [[], 0];
  }
  listingPushdown(): boolean {
    return false;
  }
}

const noFiles = new Proxy({} as FileStore, {
  get: (_t, p) => (p === "conditionalWriteAtomic" ? () => false : () => Promise.reject(new Error("no files"))),
});

function config(oauth: JsonObject | undefined): JsonObject {
  const mounts: Json[] = [
    { path: "/auth", service: "auth", config: { access: "open" } },
    { path: "/mcp", service: "mcp", config: { access: { read: "U", invoke: "U" } } },
    { path: "/data", service: "data", config: { access: { read: "U", write: "U" } } },
  ];
  if (oauth) mounts.push({ path: "/oauth", service: "oauth", config: oauth });
  return { auth: { jwtSecret: "oauth-test-secret" }, mounts };
}

async function runtime(cfg: JsonObject): Promise<Runtime> {
  const data = new MemData();
  await data.put("t", "users", "ann@example.com", { passwordHash: await hashPassword("pw"), roles: "U A" });
  const adapters: Adapters = {
    files: noFiles,
    data,
    query: undefined,
    http: undefined,
    log: new NullLogStore(),
    logLevel: Severity.Error,
    builtins: seedBuiltins(noFiles, () => data, undefined),
    catalogue: undefined,
    infras: new InfraSet(),
    engine: undefined,
    images: undefined,
  };
  const host: RuntimeHost = {
    adapters,
    limits: defaultLimits(),
    idempotency: {
      async begin() {
        return { kind: "fresh" };
      },
      async complete() {},
      async abandon() {},
    },
    sockets: undefined,
    async loadRaw() {
      return [cfg, "v1"];
    },
    async saveRaw() {
      return "v2";
    },
  };
  return new Runtime(host);
}

function req(method: string, path: string): Message {
  const m = Message.request(method, path, "t");
  m.setHeader("host", HOST);
  return m;
}

function form(path: string, pairs: Array<[string, string]>): Message {
  const body = pairs.map(([k, v]) => `${k}=${encodeURIComponent(v)}`).join("&");
  return req("POST", path).withBody(Body.fromString(body, new MediaType("application/x-www-form-urlencoded")));
}

async function jsonOf(resp: Message): Promise<JsonObject> {
  const bytes = await resp.body!.materialize(1 << 20);
  return JSON.parse(new TextDecoder().decode(bytes)) as JsonObject;
}

async function textOf(resp: Message): Promise<string> {
  return new TextDecoder().decode(await resp.body!.materialize(1 << 20));
}

function queryParam(url: string, name: string): string | undefined {
  return new URL(url).searchParams.get(name) ?? undefined;
}

async function authorizeUrl(clientId: string): Promise<string> {
  const challenge = base64UrlEncode(await sha256(VERIFIER));
  return (
    `/oauth/authorize?response_type=code&client_id=${clientId}&redirect_uri=${encodeURIComponent(REDIRECT)}` +
    `&code_challenge=${challenge}&code_challenge_method=S256&state=st8&resource=${encodeURIComponent(`${ORIGIN}/mcp`)}`
  );
}

async function register(rt: Runtime): Promise<string> {
  const resp = await rt.handle(
    req("POST", "/oauth/register").withJson({
      client_name: "Test Agent",
      redirect_uris: [REDIRECT],
      token_endpoint_auth_method: "none",
    }),
  );
  expect(resp.status).toBe(201);
  const body = await jsonOf(resp);
  expect(body.token_endpoint_auth_method).toBe("none");
  return body.client_id as string;
}

async function consent(rt: Runtime, clientId: string): Promise<string> {
  const page = await rt.handle(req("GET", await authorizeUrl(clientId)));
  expect(page.status).toBe(200);
  expect(page.header("x-frame-options")).toBe("DENY");
  const html = await textOf(page);
  expect(html).toContain("Test Agent");
  expect(html).toContain("Unverified app");
  const tx = html.split('name="tx" value="')[1]!.split('"')[0]!;

  const wrong = await rt.handle(
    form("/oauth/authorize", [
      ["tx", tx],
      ["email", "ann@example.com"],
      ["password", "nope"],
      ["action", "approve"],
    ]),
  );
  expect(wrong.status).toBe(200);
  expect(await textOf(wrong)).toContain("Wrong email or password");

  const ok = await rt.handle(
    form("/oauth/authorize", [
      ["tx", tx],
      ["email", "ann@example.com"],
      ["password", "pw"],
      ["action", "approve"],
    ]),
  );
  expect(ok.status).toBe(303);
  const location = ok.header("location")!;
  expect(location.startsWith(REDIRECT)).toBe(true);
  expect(queryParam(location, "state")).toBe("st8");
  expect(queryParam(location, "iss")).toBe("https://example.com/oauth");
  return queryParam(location, "code")!;
}

function swapCode(rt: Runtime, clientId: string, code: string): Promise<Message> {
  return rt.handle(
    form("/oauth/token", [
      ["grant_type", "authorization_code"],
      ["code", code],
      ["code_verifier", VERIFIER],
      ["client_id", clientId],
      ["redirect_uri", REDIRECT],
    ]),
  );
}

function refresh(rt: Runtime, token: string): Promise<Message> {
  return rt.handle(
    form("/oauth/token", [
      ["grant_type", "refresh_token"],
      ["refresh_token", token],
    ]),
  );
}

function mcpCall(bearer?: string): Message {
  const m = req("POST", "/mcp").withJson({ jsonrpc: "2.0", id: 1, method: "tools/list", params: {} });
  if (bearer !== undefined) m.setHeader("authorization", `Bearer ${bearer}`);
  return m;
}

const PRM_CHALLENGE = 'Bearer resource_metadata="https://example.com/.well-known/oauth-protected-resource/mcp"';

describe("oauth end to end", () => {
  it("connects an MCP client", async () => {
    const rt = await runtime(config({ access: "open" }));

    const anon = await rt.handle(mcpCall());
    expect(anon.status).toBe(401);
    expect(anon.header("www-authenticate")).toBe(PRM_CHALLENGE);

    const prm = await rt.handle(req("GET", "/.well-known/oauth-protected-resource/mcp"));
    expect(prm.status).toBe(200);
    const prmDoc = await jsonOf(prm);
    expect(prmDoc.resource).toBe("https://example.com/mcp");
    expect(prmDoc.authorization_servers).toEqual(["https://example.com/oauth"]);
    const asm = await rt.handle(req("GET", "/.well-known/oauth-authorization-server/oauth"));
    expect(asm.status).toBe(200);
    const asmDoc = await jsonOf(asm);
    expect(asmDoc.issuer).toBe("https://example.com/oauth");
    expect(asmDoc.token_endpoint).toBe("https://example.com/oauth/token");
    expect(asmDoc.registration_endpoint).toBe("https://example.com/oauth/register");
    expect(asmDoc.code_challenge_methods_supported).toEqual(["S256"]);
    expect((await rt.handle(req("POST", "/.well-known/oauth-authorization-server/oauth"))).status).toBe(405);

    const clientId = await register(rt);
    const code = await consent(rt, clientId);
    const swapped = await swapCode(rt, clientId, code);
    expect(swapped.status).toBe(200);
    const tokens = await jsonOf(swapped);
    expect(tokens.token_type).toBe("Bearer");
    expect(tokens.scope).toBe("U A");
    const access = tokens.access_token as string;
    const refresh1 = tokens.refresh_token as string;
    expect(access.startsWith("rs2at_")).toBe(true);
    expect(refresh1.startsWith("rs2rt_")).toBe(true);

    const again = await swapCode(rt, clientId, code);
    expect(again.status).toBe(400);
    expect((await jsonOf(again)).error).toBe("invalid_grant");

    const listed = await rt.handle(mcpCall(access));
    expect(listed.status).toBe(200);
    expect(Array.isArray(((await jsonOf(listed)).result as JsonObject).tools)).toBe(true);
    const elsewhere = req("GET", "/data/x/1");
    elsewhere.setHeader("authorization", `Bearer ${access}`);
    const out = await rt.handle(elsewhere);
    expect(out.status).toBe(401);
    expect(out.header("www-authenticate")).toBeUndefined();

    const r2resp = await refresh(rt, refresh1);
    expect(r2resp.status).toBe(200);
    const r2 = await jsonOf(r2resp);
    const refresh2 = r2.refresh_token as string;
    expect(refresh2).not.toBe(refresh1);
    const access2 = r2.access_token as string;
    expect((await rt.handle(mcpCall(access2))).status).toBe(200);

    const reused = await refresh(rt, refresh1);
    expect(reused.status).toBe(400);
    expect((await jsonOf(reused)).error_description as string).toContain("revoked");
    expect((await refresh(rt, refresh2)).status).toBe(400);
    const dead = await rt.handle(mcpCall(access2));
    expect(dead.status).toBe(401);
    expect(dead.header("www-authenticate")).toBe(`${PRM_CHALLENGE}, error="invalid_token"`);
  });

  it("changes nothing without an oauth mount", async () => {
    const rt = await runtime(config(undefined));
    const resp = await rt.handle(mcpCall());
    expect(resp.status).toBe(401);
    expect(resp.header("www-authenticate")).toBeUndefined();
    expect((await rt.handle(req("GET", "/.well-known/oauth-protected-resource/mcp"))).status).toBe(404);
    expect((await rt.handle(mcpCall("rs2at_e30.c2ln"))).status).toBe(401);
  });

  it("refuses two mounts claiming one well-known name", async () => {
    const cfg = config({ access: "open" });
    (cfg.mounts as Json[]).push({ path: "/oauth2", service: "oauth", config: { access: "open" } });
    const rt = await runtime(cfg);
    expect((await rt.handle(req("GET", "/mcp"))).status).toBe(400);
  });
});
