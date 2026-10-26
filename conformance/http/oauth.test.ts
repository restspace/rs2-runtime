// The `oauth` service over HTTP (rs2-core/tests/oauth.rs): what an MCP
// client does to connect — a 401 pointing at metadata, discovery,
// registration, browser consent, the PKCE code swap, refresh rotation with
// reuse detection, and revocation.

import { createHash } from "node:crypto";

import { afterAll, beforeAll, describe, expect, test } from "vitest";

import type { Rs2Client } from "./src/client.ts";
import { Seed } from "./src/seed.ts";

const REDIRECT = "http://127.0.0.1:4567/callback";
const VERIFIER = "a-very-long-pkce-code-verifier-of-at-least-43-characters-xyz";
const CHALLENGE = createHash("sha256").update(VERIFIER).digest("base64url");

/** The origin the host derives from `Host`: https, or http on loopback. */
function originOf(host: string): string {
  const name = host.startsWith("[") ? host.slice(0, host.indexOf("]") + 1) : host.split(":")[0];
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(name.toLowerCase());
  return `${loopback ? "http" : "https"}://${host.toLowerCase()}`;
}

function form(pairs: Record<string, string>) {
  return { body: new URLSearchParams(pairs).toString(), contentType: "application/x-www-form-urlencoded" };
}

describe("oauth service (oauth.rs)", () => {
  let seed: Seed | undefined;
  let anon: Rs2Client;
  let origin: string;

  beforeAll(async () => {
    seed = await Seed.create();
    await seed.applyMounts([
      { path: "/omcp", service: "mcp", config: { access: { read: "U", invoke: "U" } } },
      { path: "/oauth", service: "oauth", config: { access: "open", resources: ["/omcp"] } },
    ]);
    await seed.createPrincipals([{ email: "oa@conf.test", password: "oa-pw", roles: "U" }]);
    for (const kind of ["clients", "codes", "grants"]) seed.trackDataset("/data", `oauth-${kind}`);
    anon = seed.anon;
    origin = originOf(anon.host);
  });

  afterAll(async () => {
    await seed?.restore();
  });

  async function register(name = "Conformance Agent"): Promise<string> {
    const res = await anon.post("/oauth/register", {
      json: { client_name: name, redirect_uris: [REDIRECT], token_endpoint_auth_method: "none" },
    });
    expect(res.status, res.describe()).toBe(201);
    const body = res.json<{ client_id: string; token_endpoint_auth_method: string }>();
    expect(body.token_endpoint_auth_method).toBe("none");
    return body.client_id;
  }

  function authorizeUrl(clientId: string, extra: Record<string, string> = {}): string {
    const q = new URLSearchParams({
      response_type: "code",
      client_id: clientId,
      redirect_uri: REDIRECT,
      code_challenge: CHALLENGE,
      code_challenge_method: "S256",
      state: "st8",
      resource: `${origin}/omcp`,
      ...extra,
    });
    return `/oauth/authorize?${q}`;
  }

  async function consent(clientId: string): Promise<string> {
    const page = await anon.get(authorizeUrl(clientId));
    expect(page.status, page.describe()).toBe(200);
    expect(page.contentType()).toBe("text/html");
    expect(page.header("x-frame-options")).toBe("DENY");
    const html = page.text();
    expect(html).toContain("Unverified app");
    const tx = /name="tx" value="([^"]+)"/.exec(html)?.[1];
    expect(tx).toBeDefined();

    const wrong = await anon.post("/oauth/authorize", {
      ...form({ tx: tx!, email: "oa@conf.test", password: "nope", action: "approve" }),
    });
    expect(wrong.status, wrong.describe()).toBe(200);
    expect(wrong.text()).toContain("Wrong email or password");

    const ok = await anon.post("/oauth/authorize", {
      ...form({ tx: tx!, email: "oa@conf.test", password: "oa-pw", action: "approve" }),
    });
    expect(ok.status, ok.describe()).toBe(303);
    const location = new URL(ok.header("location")!);
    expect(`${location.origin}${location.pathname}`).toBe(REDIRECT);
    expect(location.searchParams.get("state")).toBe("st8");
    expect(location.searchParams.get("iss")).toBe(`${origin}/oauth`);
    return location.searchParams.get("code")!;
  }

  function swap(clientId: string, code: string) {
    return anon.post("/oauth/token", {
      ...form({
        grant_type: "authorization_code",
        code,
        code_verifier: VERIFIER,
        client_id: clientId,
        redirect_uri: REDIRECT,
      }),
    });
  }

  function refresh(token: string) {
    return anon.post("/oauth/token", { ...form({ grant_type: "refresh_token", refresh_token: token }) });
  }

  function toolsList(token?: string) {
    return anon.post("/omcp", {
      json: { jsonrpc: "2.0", id: 1, method: "tools/list", params: {} },
      token,
    });
  }

  test("an anonymous call to a resource is a 401 that points at the metadata", async () => {
    const res = await toolsList();
    expect(res.status, res.describe()).toBe(401);
    expect(res.header("www-authenticate")).toBe(
      `Bearer resource_metadata="${origin}/.well-known/oauth-protected-resource/omcp"`,
    );
    const elsewhere = await anon.get("/services/raw");
    expect(elsewhere.header("www-authenticate")).toBeNull();
  });

  test("the metadata documents name each other", async () => {
    const prm = await anon.get("/.well-known/oauth-protected-resource/omcp");
    expect(prm.status, prm.describe()).toBe(200);
    expect(prm.json()).toEqual({
      resource: `${origin}/omcp`,
      authorization_servers: [`${origin}/oauth`],
      bearer_methods_supported: ["header"],
    });
    const as = await anon.get("/.well-known/oauth-authorization-server/oauth");
    expect(as.status, as.describe()).toBe(200);
    expect(as.json()).toMatchObject({
      issuer: `${origin}/oauth`,
      authorization_endpoint: `${origin}/oauth/authorize`,
      token_endpoint: `${origin}/oauth/token`,
      registration_endpoint: `${origin}/oauth/register`,
      revocation_endpoint: `${origin}/oauth/revoke`,
      code_challenge_methods_supported: ["S256"],
      token_endpoint_auth_methods_supported: ["none"],
    });
    const post = await anon.post("/.well-known/oauth-authorization-server/oauth", { json: {} });
    expect(post.status, post.describe()).toBe(405);
  });

  test("register, consent, swap: the token works on its resource and only there", async () => {
    const clientId = await register();
    const code = await consent(clientId);
    const res = await swap(clientId, code);
    expect(res.status, res.describe()).toBe(200);
    expect(res.header("cache-control")).toBe("no-store");
    const tokens = res.json<{ access_token: string; refresh_token: string; token_type: string; scope: string }>();
    expect(tokens.token_type).toBe("Bearer");
    expect(tokens.scope).toBe("U");
    expect(tokens.access_token.startsWith("rs2at_")).toBe(true);
    expect(tokens.refresh_token.startsWith("rs2rt_")).toBe(true);

    const again = await swap(clientId, code);
    expect(again.status, again.describe()).toBe(400);
    expect(again.json().error).toBe("invalid_grant");

    const listed = await toolsList(tokens.access_token);
    expect(listed.status, listed.describe()).toBe(200);
    expect(Array.isArray(listed.json().result.tools)).toBe(true);

    const me = await anon.get("/auth/user", { token: tokens.access_token });
    expect(me.status, me.describe()).toBe(401);
  });

  test("refresh rotates, and a rotated token presented again ends the grant", async () => {
    const clientId = await register();
    const first = (await swap(clientId, await consent(clientId))).json<{ refresh_token: string }>();
    const second = await refresh(first.refresh_token);
    expect(second.status, second.describe()).toBe(200);
    const next = second.json<{ refresh_token: string; access_token: string }>();
    expect(next.refresh_token).not.toBe(first.refresh_token);
    expect((await toolsList(next.access_token)).status).toBe(200);

    const reused = await refresh(first.refresh_token);
    expect(reused.status, reused.describe()).toBe(400);
    expect(reused.json().error).toBe("invalid_grant");
    expect((await refresh(next.refresh_token)).status).toBe(400);
    const dead = await toolsList(next.access_token);
    expect(dead.status, dead.describe()).toBe(401);
    expect(dead.header("www-authenticate")).toContain('error="invalid_token"');
  });

  test("revoking through the endpoint or the grants list ends access at once", async () => {
    const clientId = await register();
    const t1 = (await swap(clientId, await consent(clientId))).json<{ access_token: string; refresh_token: string }>();
    const rev = await anon.post("/oauth/revoke", { ...form({ token: t1.refresh_token }) });
    expect(rev.status, rev.describe()).toBe(200);
    expect((await toolsList(t1.access_token)).status).toBe(401);

    const t2 = (await swap(clientId, await consent(clientId))).json<{ access_token: string }>();
    const user = await seed!.clientAs({ email: "oa@conf.test", password: "oa-pw" });
    const list = await user.get("/oauth/grants");
    expect(list.status, list.describe()).toBe(200);
    const grants = list.json<{ id: string; clientName: string }[]>();
    expect(grants.map((g) => g.clientName)).toContain("Conformance Agent");
    for (const g of grants) {
      const del = await user.delete(`/oauth/grants/${g.id}`);
      expect(del.status, del.describe()).toBe(204);
    }
    expect((await toolsList(t2.access_token)).status).toBe(401);
  });

  test("a bad request never redirects to an unregistered address", async () => {
    const clientId = await register();
    const evil = await anon.get(authorizeUrl(clientId, { redirect_uri: "http://127.0.0.1:4567/evil" }));
    expect(evil.status, evil.describe()).toBe(400);
    expect(evil.header("location")).toBeNull();

    // Any loopback port matches; a missing PKCE method goes back to the app.
    const q = authorizeUrl(clientId, { redirect_uri: "http://127.0.0.1:9999/callback" }).replace(
      "&code_challenge_method=S256",
      "",
    );
    const nopkce = await anon.get(q);
    expect(nopkce.status, nopkce.describe()).toBe(302);
    const loc = new URL(nopkce.header("location")!);
    expect(loc.port).toBe("9999");
    expect(loc.searchParams.get("error")).toBe("invalid_request");

    const forged = await anon.post("/oauth/authorize", {
      ...form({ tx: "eyJ4IjoxfQ.forged", email: "oa@conf.test", password: "oa-pw", action: "approve" }),
    });
    expect(forged.status, forged.describe()).toBe(400);
    expect(forged.header("location")).toBeNull();

    const bad = await anon.post("/oauth/register", { json: { redirect_uris: ["http://evil.example/cb"] } });
    expect(bad.status, bad.describe()).toBe(400);
    expect(bad.json().error).toBe("invalid_redirect_uri");

    const code = await consent(clientId);
    const wrong = await anon.post("/oauth/token", {
      ...form({ grant_type: "authorization_code", code, code_verifier: "x".repeat(43), client_id: clientId }),
    });
    expect(wrong.status, wrong.describe()).toBe(400);
    expect(wrong.json().error).toBe("invalid_grant");
  });

  test("the mount advertises the oauth facet", async () => {
    const res = await anon.request("OPTIONS", "/oauth");
    expect(res.status, res.describe()).toBe(200);
    expect(res.json().pattern).toBe("api");
    expect(res.json().facets).toEqual(["oauth"]);
  });
});
