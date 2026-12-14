/// <reference types="@cloudflare/vitest-pool-workers/types" />
// `bootstrapAdmin.roles` on `PUT /admin/tenants/<name>` (cloudflare.md §B.5):
// the seeded admin's roles default to the built-in set, and a tenant with its
// own role names can replace them. The Rust twin is
// `bootstrap_admin_roles_resolve_env_then_config_then_default` in rs2-server.
import { SELF, env } from "cloudflare:test";
import { beforeAll, describe, expect, it } from "vitest";
import type { Env as WorkerEnv } from "../src/env";
import type { JsonObject } from "../src/runtime/error";

declare module "cloudflare:test" {
  interface ProvidedEnv extends WorkerEnv {}
}

const TOKEN = "test-admin-token";
const PASSWORD = "pw";

function putTenant(email: string, roles?: unknown): Promise<Response> {
  return SELF.fetch("http://ops.local/admin/tenants/main", {
    method: "PUT",
    headers: { authorization: `Bearer ${TOKEN}`, "content-type": "application/json" },
    body: JSON.stringify({
      config: {
        auth: { jwtSecret: "s3cret", userDataset: "users" },
        operatorRoles: "A",
        mounts: [{ path: "/auth", service: "auth", config: { access: "open" } }],
      },
      domains: [],
      bootstrapAdmin: { email, password: PASSWORD, roles },
    }),
  });
}

async function rolesOf(email: string): Promise<unknown> {
  const login = await SELF.fetch("http://main.local/auth/login", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ email, password: PASSWORD }),
  });
  expect(login.status).toBe(200);
  const { token } = (await login.json()) as JsonObject;
  const user = await SELF.fetch("http://main.local/auth/user", { headers: { authorization: `Bearer ${token}` } });
  return ((await user.json()) as JsonObject).roles;
}

describe("bootstrapAdmin roles", () => {
  beforeAll(() => {
    env.RS2_ADMIN_TOKEN = TOKEN;
    env.RS2_DEFAULT_TENANT = "main";
  });

  it.each([
    ["default@x.test", undefined, ["A", "E", "U"]],
    ["null@x.test", null, ["A", "E", "U"]],
    ["blank@x.test", "  ", ["A", "E", "U"]],
    ["custom@x.test", "owner staff", ["owner", "staff"]],
  ])("%s seeded with %j", async (email, roles, expected) => {
    const put = await putTenant(email, roles);
    expect([200, 201]).toContain(put.status);
    expect(await rolesOf(email)).toEqual(expected);
  });

  it("refuses roles that are not a string, before seeding anything", async () => {
    const put = await putTenant("array@x.test", ["A"]);
    expect(put.status).toBe(400);
    expect(((await put.json()) as JsonObject).detail).toBe("bootstrapAdmin 'roles' must be a space-separated string");
  });

  it("leaves an existing admin's roles alone", async () => {
    await putTenant("kept@x.test", "owner");
    await putTenant("kept@x.test", "A E U");
    expect(await rolesOf("kept@x.test")).toEqual(["owner"]);
  });
});
