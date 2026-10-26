// `oauth`: an OAuth 2.1 authorization server, so an MCP client (or any app
// that can open a browser) gets a lasting, revocable credential. Port of
// `rs2-core/src/services/oauth.rs`: the same endpoints, wire shapes, token
// formats, seals and signatures, so a token or record minted on one host
// verifies on the other.
//
// - a 401 from a mount in `resources` carries
//   `WWW-Authenticate: Bearer resource_metadata="…"` (`challenge`);
// - `/.well-known/oauth-protected-resource/<resource>` (RFC 9728) and
//   `/.well-known/oauth-authorization-server/<mount>` (RFC 8414), answered
//   through `wellKnown`;
// - `POST <mount>/register` (RFC 7591), `GET|POST <mount>/authorize` (login
//   + consent, PKCE S256), `POST <mount>/token`, `POST <mount>/revoke`
//   (RFC 7009), `GET|DELETE <mount>/grants[/<id>]`.
//
// Credentials: access token `rs2at_<payload>.<sig>` (signed, short-lived,
// bound to its resources, checked against its grant on every request),
// refresh token `rs2rt_<grant>_<secret>` (rotated; a rotated one presented
// again revokes the grant), code `rs2c_<id>_<secret>` (single use, 60 s).
// Client, code and grant records are sealed with an HMAC keyed by
// `auth.jwtSecret`, so one written through a `data` mount grants nothing.

import { base64UrlDecode, base64UrlEncode, constantTimeEqual, hmacSha256, sha256, toHex } from "../runtime/crypto";
import { Body } from "../runtime/body";
import { RsError } from "../runtime/error";
import type { Json, JsonObject } from "../runtime/error";
import { MediaType } from "../runtime/media-type";
import { Message } from "../runtime/message";
import type { Principal } from "../runtime/message";
import { normalizeBasePath } from "../runtime/router";
import type { AuthOutcome, Authenticator, ChallengeRequest } from "../runtime/authn";
import { API_KEY_KIND, canonical } from "./apikeys";
import { verify } from "./auth";
import type { Service, ServiceContext } from "./context";

export const ACCESS_TOKEN_PREFIX = "rs2at_";
export const REFRESH_TOKEN_PREFIX = "rs2rt_";
export const CODE_PREFIX = "rs2c_";
export const CLIENT_ID_PREFIX = "rs2cl_";
/// The principal `kind` of a request authenticated by an OAuth access token.
export const OAUTH_KIND = "oauth";

const DAY_SECS = 24 * 60 * 60;
const CODE_SECS = 60;
/// How long the consent page stays valid between GET and POST.
const TX_SECS = 600;
const MAX_REDIRECT_URIS = 10;
const MAX_URI_CHARS = 2000;
const MAX_NAME_CHARS = 100;

const WK_AS = "oauth-authorization-server";
const WK_PRM = "oauth-protected-resource";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export type Registration = "open" | "closed";

export interface ClientSettings {
  clientId: string;
  clientName: string | undefined;
  redirectUris: string[];
}

export interface OAuthSettings {
  loginMount: string;
  loginPage: string | undefined;
  resources: string[];
  accessMinutes: number;
  refreshDays: number;
  maxDays: number;
  registration: Registration;
  clients: ClientSettings[];
  allowedRoles: string | undefined;
  dataset: string;
}

interface Client {
  id: string;
  name: string;
  redirectUris: string[];
  verified: boolean;
}

/// An authorization request, validated. It rides the consent form sealed
/// (`tx`), so the POST can't change the client, redirect or challenge.
interface AuthzRequest {
  clientId: string;
  redirectUri: string;
  state: string | undefined;
  challenge: string;
  aud: string[];
  scope: string | undefined;
}

/// Why an authorization request stops: before the redirect URI is trusted it
/// can only be a page; after, the error goes back to the client.
type AuthzFail = { kind: "page"; text: string } | { kind: "redirect"; to: string };

function nowSecs(): number {
  return Math.floor(Date.now() / 1000);
}

function isObject(v: Json | undefined): v is JsonObject {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

function randomHex(n: number): string {
  return toHex(crypto.getRandomValues(new Uint8Array(n)));
}

function randomB64(n: number): string {
  return base64UrlEncode(crypto.getRandomValues(new Uint8Array(n)));
}

function rolesOf(v: Json | undefined): string[] {
  if (typeof v === "string") return v.split(/\s+/).filter((r) => r !== "");
  if (Array.isArray(v)) {
    return v.flatMap((r) => (typeof r === "string" ? r.split(/\s+/).filter((x) => x !== "") : []));
  }
  return [];
}

function str(v: Json | undefined): string | undefined {
  return typeof v === "string" ? v : undefined;
}

function num(v: Json | undefined): number | undefined {
  return typeof v === "number" && Number.isInteger(v) && v >= 0 ? v : undefined;
}

function strings(v: Json | undefined): string[] {
  return Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : [];
}

const HEX = /^[0-9a-fA-F]{2}$/;

/// Rust `percent_decode_str(..).decode_utf8_lossy()`: a `%` not followed by
/// two hex digits stays literal; bad UTF-8 becomes U+FFFD.
function percentDecode(s: string): string {
  const src = encoder.encode(s);
  const out: number[] = [];
  for (let i = 0; i < src.length; i++) {
    const b = src[i]!;
    if (b === 0x25 && i + 2 < src.length) {
      const hex = String.fromCharCode(src[i + 1]!, src[i + 2]!);
      if (HEX.test(hex)) {
        out.push(parseInt(hex, 16));
        i += 2;
        continue;
      }
    }
    out.push(b);
  }
  return decoder.decode(new Uint8Array(out));
}

/// `application/x-www-form-urlencoded` pairs (`+` is a space, then
/// percent-decoding), in order, duplicates kept.
export function formPairs(s: string): Array<[string, string]> {
  const decode = (part: string) => percentDecode(part.replace(/\+/g, " "));
  return s
    .split("&")
    .filter((p) => p !== "")
    .map((pair) => {
      const eq = pair.indexOf("=");
      const k = eq < 0 ? pair : pair.slice(0, eq);
      const v = eq < 0 ? "" : pair.slice(eq + 1);
      return [decode(k), decode(v)] as [string, string];
    });
}

/// Request parameters, by name. OAuth forbids repeating one (RFC 6749
/// §3.1), except `resource` (RFC 8707).
class Params {
  constructor(readonly pairs: Array<[string, string]>) {}

  /// `{ok}` or `{err}`, as the Rust host's `Result<Option<&str>, String>`.
  one(name: string): { ok: string | undefined } | { err: string } {
    const found = this.pairs.filter(([k]) => k === name);
    if (found.length > 1) return { err: `'${name}' is given more than once` };
    const v = found[0]?.[1];
    return { ok: v === undefined || v === "" ? undefined : v };
  }

  /// The value, or undefined on absence or a repeat.
  get(name: string): string | undefined {
    const r = this.one(name);
    return "ok" in r ? r.ok : undefined;
  }

  all(name: string): string[] {
    return this.pairs.filter(([k, v]) => k === name && v !== "").map(([, v]) => v);
  }
}

/// The first error among `names`, in order, or every value.
function many(params: Params, names: string[]): { err: string } | { ok: Array<string | undefined> } {
  const out: Array<string | undefined> = [];
  for (const n of names) {
    const r = params.one(n);
    if ("err" in r) return r;
    out.push(r.ok);
  }
  return { ok: out };
}

/// A form or JSON body as parameters (the token endpoint is a form by spec;
/// JSON is accepted too).
async function bodyParams(msg: Message, ctx: ServiceContext): Promise<Params> {
  const body = msg.body;
  if (!body) return new Params([]);
  if (body.mediaType.isJson()) {
    const v = await body.asJson(ctx.limits.materializedBodyBytes);
    const pairs: Array<[string, string]> = [];
    if (isObject(v)) {
      for (const [k, x] of Object.entries(v)) {
        if (typeof x === "string") pairs.push([k, x]);
        else if (typeof x === "number") pairs.push([k, String(x)]);
      }
    }
    return new Params(pairs);
  }
  const bytes = await body.materialize(ctx.limits.materializedBodyBytes);
  let text: string;
  try {
    text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    throw RsError.badRequest("the form body is not UTF-8");
  }
  return new Params(formPairs(text));
}

/// Percent-encode a query value (everything but `A-Za-z0-9-._~`).
export function pct(s: string): string {
  let out = "";
  for (const b of encoder.encode(s)) {
    const c = String.fromCharCode(b);
    out += /[A-Za-z0-9\-._~]/.test(c) ? c : `%${b.toString(16).toUpperCase().padStart(2, "0")}`;
  }
  return out;
}

function html(s: string): string {
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function isLoopbackHost(host: string): boolean {
  return host === "localhost" || host === "127.0.0.1" || host === "[::1]";
}

/// `host` without its port.
function hostName(authority: string): string {
  if (authority.startsWith("[")) {
    const end = authority.indexOf("]");
    return end < 0 ? authority : authority.slice(0, end + 1);
  }
  return authority.split(":")[0] ?? authority;
}

/// The site origin a request arrived at: `https://<host>`, or `http://` for a
/// loopback host (local development). Both hosts derive it this way.
export function originOf(host: string | undefined): string | undefined {
  if (host === undefined) return undefined;
  const h = host.trim().toLowerCase();
  if (h === "" || h.includes("/")) return undefined;
  const scheme = isLoopbackHost(hostName(h)) ? "http" : "https";
  return `${scheme}://${h}`;
}

function firstIndexOf(s: string, chars: string): number {
  for (let i = 0; i < s.length; i++) if (chars.includes(s[i]!)) return i;
  return -1;
}

/// `(host, path-and-query)` of an `http://` loopback redirect URI.
function loopbackParts(uri: string): [string, string] | undefined {
  if (!uri.startsWith("http://")) return undefined;
  const rest = uri.slice("http://".length);
  const i = firstIndexOf(rest, "/?");
  const split = i < 0 ? rest.length : i;
  const host = hostName(rest.slice(0, split));
  return isLoopbackHost(host) ? [host, rest.slice(split)] : undefined;
}

/// Exact match, except that a loopback redirect may use any port (RFC 8252
/// §7.3: a native app gets an ephemeral one).
export function redirectMatches(registered: string, given: string): boolean {
  if (registered === given) return true;
  const a = loopbackParts(registered);
  const b = loopbackParts(given);
  return a !== undefined && b !== undefined && a[0] === b[0] && a[1] === b[1];
}

/// A redirect URI a client may register: `https`, `http` on a loopback host,
/// or an app's own scheme (`cursor://…`); never a fragment. Returns the
/// problem, or undefined.
export function checkRedirectUri(uri: string): string | undefined {
  if (uri.length > MAX_URI_CHARS) return `a redirect URI is at most ${MAX_URI_CHARS} characters`;
  if (uri.includes("#")) return "a redirect URI can't have a fragment";
  const colon = uri.indexOf(":");
  if (colon < 0) return `'${uri}' is not an absolute URI`;
  const scheme = uri.slice(0, colon).toLowerCase();
  const rest = uri.slice(colon + 1);
  if (!/^[a-z][a-z0-9+.-]*$/.test(scheme)) return `'${uri}' is not an absolute URI`;
  switch (scheme) {
    case "https": {
      if (!rest.startsWith("//")) return `'${uri}' has no host`;
      const r = rest.slice(2);
      const i = firstIndexOf(r, "/?");
      if ((i < 0 ? r : r.slice(0, i)) === "") return `'${uri}' has no host`;
      return undefined;
    }
    case "http":
      return loopbackParts(uri) !== undefined
        ? undefined
        : "an http redirect URI must be a loopback address (127.0.0.1, [::1] or localhost)";
    case "javascript":
    case "data":
    case "file":
    case "blob":
    case "vbscript":
    case "about":
    case "ws":
    case "wss":
    case "ftp":
      return `redirect URIs can't use the '${scheme}' scheme`;
    default:
      return undefined;
  }
}

/// Where a redirect URI sends the browser, as the consent page names it.
function redirectTarget(uri: string): string {
  const sep = uri.indexOf("://");
  if (sep >= 0) {
    const scheme = uri.slice(0, sep);
    if (scheme === "https" || scheme === "http") {
      const rest = uri.slice(sep + 3);
      const i = firstIndexOf(rest, "/?");
      return hostName(i < 0 ? rest : rest.slice(0, i));
    }
  }
  return `${uri.split(":")[0] ?? uri}:`;
}

function withQuery(uri: string, pairs: Array<[string, string]>): string {
  const q = pairs.map(([k, v]) => `${k}=${pct(v)}`);
  return `${uri}${uri.includes("?") ? "&" : "?"}${q.join("&")}`;
}

/// Whether `path` is `resource` or below it.
function under(path: string, resource: string): boolean {
  return resource === "" || path === resource || path.startsWith(`${resource}/`);
}

/// A JSON OAuth error (RFC 6749 §5.2), not problem+json: clients parse it.
function oauthError(msg: Message, status: number, code: string, description: string): Message {
  const resp = msg.okJson({ error: code, error_description: description });
  resp.status = status;
  return resp;
}

function redirectTo(msg: Message, status: number, location: string): Message {
  const resp = msg.response(status, undefined);
  resp.setHeader("location", location);
  return resp;
}

/// A principal that may approve a grant: a signed-in person, not a key or
/// another grant's token.
function canConsent(p: Principal): boolean {
  return p.kind !== OAUTH_KIND && p.kind !== API_KEY_KIND;
}

/// `<prefix><hexid>_<secret>`.
function splitToken(token: string, prefix: string): [string, string] | undefined {
  if (!token.startsWith(prefix)) return undefined;
  const rest = token.slice(prefix.length);
  const sep = rest.indexOf("_");
  if (sep < 0) return undefined;
  const id = rest.slice(0, sep);
  const secret = rest.slice(sep + 1);
  if (id === "" || !/^[0-9a-fA-F]+$/.test(id) || secret === "") return undefined;
  return [id, secret];
}

/// A store miss (the Rust host's 404/400 from `data.get`).
function isMiss(e: unknown): boolean {
  return e instanceof RsError && (e.status === 404 || e.status === 400);
}

function parseSettings(cfg: JsonObject): OAuthSettings {
  const bad = (what: string) => RsError.badRequest(`invalid oauth config: ${what}`);
  const optStr = (k: string): string | undefined => {
    const v = cfg[k];
    if (v === undefined || v === null) return undefined;
    if (typeof v !== "string") throw bad(`'${k}' is a string`);
    return v;
  };
  const count = (k: string, dflt: number): number => {
    const v = cfg[k];
    if (v === undefined) return dflt;
    if (typeof v !== "number" || !Number.isInteger(v) || v < 0) throw bad(`'${k}' is a whole number`);
    return v;
  };
  let resources = ["/mcp"];
  if (cfg.resources !== undefined) {
    if (!Array.isArray(cfg.resources) || !cfg.resources.every((r) => typeof r === "string")) {
      throw bad("'resources' is an array of mount paths");
    }
    resources = cfg.resources as string[];
  }
  const registration = cfg.registration ?? "open";
  if (registration !== "open" && registration !== "closed") throw bad("'registration' is \"open\" or \"closed\"");
  let clients: ClientSettings[] = [];
  if (cfg.clients !== undefined) {
    if (!Array.isArray(cfg.clients)) throw bad("'clients' is an array");
    clients = cfg.clients.map((c) => {
      if (!isObject(c) || typeof c.clientId !== "string" || !Array.isArray(c.redirectUris)) {
        throw bad("each client has a 'clientId' and 'redirectUris'");
      }
      if (c.clientName !== undefined && c.clientName !== null && typeof c.clientName !== "string") {
        throw bad("a client's 'clientName' is a string");
      }
      if (!c.redirectUris.every((u) => typeof u === "string")) throw bad("'redirectUris' are strings");
      return {
        clientId: c.clientId,
        clientName: c.clientName ?? undefined,
        redirectUris: c.redirectUris as string[],
      };
    });
  }
  return {
    loginMount: optStr("loginMount") ?? "/auth",
    loginPage: optStr("loginPage"),
    resources,
    accessMinutes: count("accessMinutes", 60),
    refreshDays: count("refreshDays", 30),
    maxDays: count("maxDays", 90),
    registration,
    clients,
    allowedRoles: optStr("allowedRoles"),
    dataset: optStr("dataset") ?? "oauth",
  };
}

export class OAuthService implements Service, Authenticator {
  private constructor(
    /// The mount's base path: the issuer is the request origin plus this.
    private readonly base: string,
    private readonly settings: OAuthSettings,
    /// The tenant's `auth.jwtSecret`: signs access tokens, seals records.
    private readonly secret: string,
    private readonly resources: string[],
    private readonly allowedRoles: string[] | undefined,
  ) {}

  static fromConfig(basePath: string, mountConfig: JsonObject, tenantAuth: Json | undefined): OAuthService {
    const cfg: JsonObject = { ...mountConfig };
    delete cfg.access;
    const settings = parseSettings(cfg);
    const secret = isObject(tenantAuth) ? tenantAuth.jwtSecret : undefined;
    if (typeof secret !== "string" || secret === "") {
      throw RsError.badRequest(
        "oauth requires a 'jwtSecret' in the tenant config's auth settings (it signs access tokens and seals records)",
      );
    }
    if (settings.accessMinutes === 0 || settings.refreshDays === 0 || settings.maxDays === 0) {
      throw RsError.badRequest("oauth 'accessMinutes', 'refreshDays' and 'maxDays' must each be at least 1");
    }
    if (settings.resources.length === 0) {
      throw RsError.badRequest("oauth 'resources' must name at least one mount (such as \"/mcp\")");
    }
    const resources = settings.resources.map(normalizeBasePath);
    for (const c of settings.clients) {
      if (c.clientId === "" || c.redirectUris.length === 0) {
        throw RsError.badRequest("each oauth client needs a 'clientId' and at least one 'redirectUris' entry");
      }
      for (const uri of c.redirectUris) {
        const e = checkRedirectUri(uri);
        if (e !== undefined) throw RsError.badRequest(`oauth client '${c.clientId}': ${e}`);
      }
    }
    const allowedRoles = settings.allowedRoles?.split(/\s+/).filter((r) => r !== "");
    return new OAuthService(normalizeBasePath(basePath), settings, secret, resources, allowedRoles);
  }

  private dataset(kind: string): string {
    return `${this.settings.dataset}-${kind}`;
  }

  private issuer(origin: string): string {
    return `${origin}${this.base}`;
  }

  private data(ctx: ServiceContext) {
    if (!ctx.data) throw RsError.internal("oauth has no data capability");
    return ctx.data;
  }

  private async macMatches(input: string, sigB64: string): Promise<boolean> {
    const sig = base64UrlDecode(sigB64);
    if (!sig) return false;
    return constantTimeEqual(await hmacSha256(this.secret, input), sig);
  }

  /// A record's seal: every field but the seal itself, with its id and
  /// secret, under a per-kind tag.
  private static sealInput(tag: string, id: string, secret: string, record: JsonObject): string {
    const fields: JsonObject = { ...record };
    delete fields.seal;
    return canonical([tag, id, secret, fields]);
  }

  async seal(tag: string, id: string, secret: string, record: JsonObject): Promise<void> {
    record.seal = base64UrlEncode(await hmacSha256(this.secret, OAuthService.sealInput(tag, id, secret, record)));
  }

  async sealed(tag: string, id: string, secret: string, record: Json): Promise<boolean> {
    if (!isObject(record) || typeof record.seal !== "string") return false;
    return this.macMatches(OAuthService.sealInput(tag, id, secret, record), record.seal);
  }

  /// A signed, expiring blob (the consent form's `tx`, access tokens).
  async signBlob(tag: string, payload: Json): Promise<string> {
    const body = base64UrlEncode(encoder.encode(canonical(payload)));
    const sig = base64UrlEncode(await hmacSha256(this.secret, `${tag}.${body}`));
    return `${body}.${sig}`;
  }

  async openBlob(tag: string, blob: string): Promise<Json | undefined> {
    const dot = blob.indexOf(".");
    if (dot < 0) return undefined;
    const body = blob.slice(0, dot);
    const sig = blob.slice(dot + 1);
    if (!(await this.macMatches(`${tag}.${body}`, sig))) return undefined;
    const bytes = base64UrlDecode(body);
    if (!bytes) return undefined;
    try {
      return JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes)) as Json;
    } catch {
      return undefined;
    }
  }

  // ---- clients -------------------------------------------------------------

  private async client(ctx: ServiceContext, id: string): Promise<Client | undefined> {
    const c = this.settings.clients.find((x) => x.clientId === id);
    if (c) return { id: c.clientId, name: c.clientName ?? c.clientId, redirectUris: [...c.redirectUris], verified: true };
    if (this.settings.registration !== "open" || !id.startsWith(CLIENT_ID_PREFIX)) return undefined;
    let record: Json;
    try {
      record = await this.data(ctx).get(this.dataset("clients"), id);
    } catch (e) {
      if (isMiss(e)) return undefined;
      throw e;
    }
    if (!isObject(record) || !(await this.sealed("rs2-oauth-client-v1", id, "", record))) return undefined;
    return {
      id,
      name: str(record.name) ?? "Unnamed app",
      redirectUris: strings(record.redirectUris),
      verified: false,
    };
  }

  private async register(msg: Message, ctx: ServiceContext): Promise<Message> {
    if (this.settings.registration !== "open") {
      return oauthError(msg, 403, "access_denied", "this server does not accept client registration");
    }
    let body: Json = {};
    if (msg.body) {
      try {
        body = await msg.body.asJson(ctx.limits.materializedBodyBytes);
      } catch (e) {
        if (e instanceof RsError) return oauthError(msg, 400, "invalid_client_metadata", e.detail);
        throw e;
      }
    }
    const obj: JsonObject = isObject(body) ? body : {};
    const raw = obj.redirect_uris;
    if (!Array.isArray(raw) || raw.length === 0 || !raw.every((u) => typeof u === "string")) {
      return oauthError(msg, 400, "invalid_redirect_uri", "'redirect_uris' must be a non-empty array of URIs");
    }
    const uris = raw as string[];
    if (uris.length > MAX_REDIRECT_URIS) {
      return oauthError(msg, 400, "invalid_redirect_uri", `at most ${MAX_REDIRECT_URIS} redirect URIs`);
    }
    for (const uri of uris) {
      const e = checkRedirectUri(uri);
      if (e !== undefined) return oauthError(msg, 400, "invalid_redirect_uri", e);
    }
    let name: string;
    const n = obj.client_name;
    if (n === undefined || n === null) name = "Unnamed app";
    else if (typeof n === "string" && n.trim() !== "") name = n.trim();
    else return oauthError(msg, 400, "invalid_client_metadata", "'client_name' must be a non-empty string");
    if ([...name].length > MAX_NAME_CHARS) {
      return oauthError(msg, 400, "invalid_client_metadata", `'client_name' is at most ${MAX_NAME_CHARS} characters`);
    }
    const id = `${CLIENT_ID_PREFIX}${randomHex(16)}`;
    const created = nowSecs();
    const record: JsonObject = { name, redirectUris: uris, created };
    await this.seal("rs2-oauth-client-v1", id, "", record);
    await this.data(ctx).put(this.dataset("clients"), id, record);
    // Every client is public: it proves itself with PKCE, never a secret.
    const resp = msg.okJson({
      client_id: id,
      client_id_issued_at: created,
      client_name: name,
      redirect_uris: uris,
      grant_types: ["authorization_code", "refresh_token"],
      response_types: ["code"],
      token_endpoint_auth_method: "none",
    });
    resp.status = 201;
    return resp;
  }

  // ---- authorize -----------------------------------------------------------

  /// Validate an authorization request (RFC 6749 §4.1.2.1): an unknown
  /// client or redirect is shown, never redirected to.
  private async parseAuthorize(
    ctx: ServiceContext,
    params: Params,
    origin: string,
  ): Promise<{ ok: [AuthzRequest, Client] } | { fail: AuthzFail }> {
    const page = (text: string) => ({ fail: { kind: "page", text } as AuthzFail });
    const cid = params.one("client_id");
    if ("err" in cid) return page(cid.err);
    if (cid.ok === undefined) return page("The app didn't say who it is (no client_id).");
    const client = await this.client(ctx, cid.ok);
    if (!client) return page("This app isn't registered here. Remove it and add it again.");
    const ru = params.one("redirect_uri");
    let redirectUri: string;
    if ("err" in ru) return page(ru.err);
    if (ru.ok !== undefined) {
      const given = ru.ok;
      if (!client.redirectUris.some((r) => redirectMatches(r, given))) {
        return page("The app asked to return to an address it didn't register.");
      }
      redirectUri = given;
    } else if (client.redirectUris.length === 1) {
      redirectUri = client.redirectUris[0]!;
    } else {
      return page("The app didn't say where to return to (no redirect_uri).");
    }
    const state = params.get("state");
    const fail = (code: string, description: string) => {
      const pairs: Array<[string, string]> = [
        ["error", code],
        ["error_description", description],
      ];
      if (state !== undefined) pairs.push(["state", state]);
      pairs.push(["iss", this.issuer(origin)]);
      return { fail: { kind: "redirect", to: withQuery(redirectUri, pairs) } as AuthzFail };
    };
    const vals = many(params, ["response_type", "code_challenge", "code_challenge_method", "scope"]);
    if ("err" in vals) return fail("invalid_request", vals.err);
    const [responseType, challenge, method, scope] = vals.ok;
    if (responseType !== "code") return fail("unsupported_response_type", "only response_type=code is supported");
    if (challenge === undefined) return fail("invalid_request", "PKCE is required: send a code_challenge");
    if (method !== "S256") return fail("invalid_request", "code_challenge_method must be S256");
    if (challenge.length !== 43 || !/^[A-Za-z0-9_-]+$/.test(challenge)) {
      return fail("invalid_request", "code_challenge is not a base64url SHA-256");
    }
    let aud: string[] = [];
    for (const r of params.all("resource")) {
      const res = this.resourceOf(origin, r);
      if (res === undefined) return fail("invalid_target", `'${r}' is not a resource this server grants access to`);
      if (!aud.includes(res)) aud.push(res);
    }
    if (aud.length === 0) aud = [...this.resources];
    return { ok: [{ clientId: client.id, redirectUri, state, challenge, aud, scope }, client] };
  }

  /// The configured resource an RFC 8707 `resource` URI names.
  resourceOf(origin: string, uri: string): string | undefined {
    if (uri.includes("?") || uri.includes("#")) return undefined;
    const sep = uri.indexOf("://");
    if (sep < 0) return undefined;
    const scheme = uri.slice(0, sep);
    const rest = uri.slice(sep + 3);
    const slash = rest.indexOf("/");
    const split = slash < 0 ? rest.length : slash;
    const given = `${scheme.toLowerCase()}://${rest.slice(0, split).toLowerCase()}`;
    if (given !== origin) return undefined;
    const path = normalizeBasePath(rest.slice(split));
    return this.resources.find((r) => under(path, r));
  }

  private txOf(req: AuthzRequest): Promise<string> {
    return this.signBlob("rs2-oauth-tx-v1", {
      cid: req.clientId,
      redirectUri: req.redirectUri,
      state: req.state ?? null,
      challenge: req.challenge,
      aud: req.aud,
      scope: req.scope ?? null,
      exp: nowSecs() + TX_SECS,
    });
  }

  private async openTx(tx: string): Promise<AuthzRequest | undefined> {
    const v = await this.openBlob("rs2-oauth-tx-v1", tx);
    if (!isObject(v)) return undefined;
    if ((num(v.exp) ?? 0) < nowSecs()) return undefined;
    const clientId = str(v.cid);
    const redirectUri = str(v.redirectUri);
    const challenge = str(v.challenge);
    if (clientId === undefined || redirectUri === undefined || challenge === undefined) return undefined;
    return { clientId, redirectUri, state: str(v.state), challenge, aud: strings(v.aud), scope: str(v.scope) };
  }

  /// The roles a grant gets: the user's, narrowed by `allowedRoles` and by any
  /// requested `scope` (role names). Roles the user lacks are dropped.
  grantRoles(userRoles: string[], scope: string | undefined): string[] {
    return userRoles
      .filter((r) => this.allowedRoles === undefined || this.allowedRoles.includes(r))
      .filter((r) => scope === undefined || scope.split(/\s+/).some((w) => w === r));
  }

  private page(msg: Message, status: number, title: string, inner: string): Message {
    const doc =
      `<!doctype html><html lang="en"><head><meta charset="utf-8">` +
      `<meta name="viewport" content="width=device-width, initial-scale=1">` +
      `<title>${html(title)}</title><style>${STYLE}</style></head>` +
      `<body><main>${inner}</main></body></html>`;
    const resp = msg.response(status, Body.fromString(doc, new MediaType("text/html; charset=utf-8")));
    // No framing (clickjacking a consent button), no scripts, no leaks.
    resp.setHeader(
      "content-security-policy",
      "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'",
    );
    resp.setHeader("x-frame-options", "DENY");
    resp.setHeader("referrer-policy", "no-referrer");
    return resp;
  }

  private errorPage(msg: Message, text: string): Message {
    return this.page(msg, 400, "Can't connect this app", `<h1>Can't connect this app</h1><p>${html(text)}</p>`);
  }

  private async consentPage(
    msg: Message,
    host: string,
    client: Client,
    req: AuthzRequest,
    user: Principal | undefined,
    error: string | undefined,
  ): Promise<Message> {
    let inner = `<h1>Allow <b>${html(client.name)}</b> to use your account?</h1>`;
    if (!client.verified) {
      inner +=
        `<p class="warn">Unverified app: this name was chosen by the app itself. ` +
        `Continue only if you just asked to connect it.</p>`;
    }
    let roles: string;
    if (user) {
      const r = this.grantRoles(user.roles, req.scope);
      roles = r.length === 0 ? "none" : r.join(" ");
    } else {
      roles = "the roles you have";
    }
    const places = req.aud.map((a) => `${host}${a === "" ? "/" : a}`);
    inner +=
      `<p>It will act as you on <b>${html(places.join(", "))}</b>, with roles: <b>${html(roles)}</b>.</p>` +
      `<p>Afterwards you'll be sent to <b>${html(redirectTarget(req.redirectUri))}</b>.</p>`;
    if (error !== undefined) inner += `<p class="error">${html(error)}</p>`;
    inner +=
      `<form method="post" action="${html(this.base)}/authorize">` +
      `<input type="hidden" name="tx" value="${html(await this.txOf(req))}">`;
    if (user) {
      inner += `<p>Signed in as <b>${html(user.id)}</b>.</p>`;
    } else {
      inner +=
        `<label>Email<input name="email" type="email" autocomplete="username" required></label>` +
        `<label>Password<input name="password" type="password" autocomplete="current-password" required></label>`;
    }
    inner +=
      `<div class="actions"><button name="action" value="approve">Allow</button>` +
      `<button name="action" value="deny" formnovalidate class="secondary">Cancel</button></div></form>`;
    return this.page(msg, 200, "Connect an app", inner);
  }

  private async authorizeGet(msg: Message, ctx: ServiceContext): Promise<Message> {
    const host = msg.header("host") ?? "";
    const origin = originOf(host);
    if (origin === undefined) return this.errorPage(msg, "The request has no Host.");
    const parsed = await this.parseAuthorize(ctx, new Params(formPairs(msg.url.query)), origin);
    if ("fail" in parsed) {
      const f = parsed.fail;
      return f.kind === "page" ? this.errorPage(msg, f.text) : redirectTo(msg, 302, f.to);
    }
    const [req, client] = parsed.ok;
    const user = msg.principal && canConsent(msg.principal) ? msg.principal : undefined;
    if (!user && this.settings.loginPage !== undefined) {
      const back = `${this.base}/authorize?${msg.url.query}`;
      return redirectTo(msg, 302, withQuery(this.settings.loginPage, [["return", back]]));
    }
    return this.consentPage(msg, host, client, req, user, undefined);
  }

  private async authorizePost(msg: Message, ctx: ServiceContext): Promise<Message> {
    if (msg.header("sec-fetch-site") === "cross-site") {
      throw RsError.forbidden("the consent form must be submitted from its own page");
    }
    const host = msg.header("host") ?? "";
    const origin = originOf(host);
    if (origin === undefined) return this.errorPage(msg, "The request has no Host.");
    const params = await bodyParams(msg, ctx);
    const tx = params.get("tx");
    const req = tx === undefined ? undefined : await this.openTx(tx);
    if (!req) return this.errorPage(msg, "This sign-in request has expired. Start again from the app.");
    const client = await this.client(ctx, req.clientId);
    if (!client) return this.errorPage(msg, "This app isn't registered here any more.");
    const iss = this.issuer(origin);
    const back = (pairs: Array<[string, string]>) => {
      if (req.state !== undefined) pairs.push(["state", req.state]);
      pairs.push(["iss", iss]);
      return withQuery(req.redirectUri, pairs);
    };
    if (params.get("action") !== "approve") {
      return redirectTo(
        msg,
        303,
        back([
          ["error", "access_denied"],
          ["error_description", "the user declined"],
        ]),
      );
    }
    const email = params.get("email");
    const password = params.get("password");
    let user: Principal;
    if (email !== undefined && password !== undefined) {
      const r = await this.login(ctx, msg, email, password);
      if ("err" in r) return this.consentPage(msg, host, client, req, undefined, r.err);
      user = r.ok;
    } else if (msg.principal && canConsent(msg.principal)) {
      user = msg.principal;
    } else {
      return this.consentPage(msg, host, client, req, undefined, "Sign in to continue.");
    }
    const roles = this.grantRoles(user.roles, req.scope);
    const code = await this.createCode(ctx, req, user, roles);
    return redirectTo(msg, 303, back([["code", code]]));
  }

  /// Check a login with the `auth` mount (`POST <loginMount>/login`) and read
  /// the principal from the token it issues. `err` is the text to show.
  private async login(
    ctx: ServiceContext,
    caller: Message,
    email: string,
    password: string,
  ): Promise<{ ok: Principal } | { err: string }> {
    const requester = ctx.requester;
    if (!requester) return { err: "Signing in isn't available here." };
    const failed = { err: "Signing in failed. Try again." };
    const path = `${normalizeBasePath(this.settings.loginMount)}/login`;
    const req = Message.request("POST", path, caller.tenant).withJson({ email, password });
    req.source = "internal";
    req.trace = caller.trace.child();
    req.depth = caller.depth + 1;
    const resp = await requester.request(req);
    if (!resp.isOk()) {
      if (resp.status === 401) return { err: "Wrong email or password." };
      if (resp.status === 429) return { err: "Too many attempts. Wait a few minutes and try again." };
      return failed;
    }
    let token: string | undefined;
    try {
      const v = resp.body ? await resp.body.asJson(ctx.limits.materializedBodyBytes) : undefined;
      token = isObject(v) ? str(v.token) : undefined;
    } catch {
      token = undefined;
    }
    if (token === undefined) return failed;
    try {
      const claims = await verify(token, this.secret);
      return {
        ok: {
          id: claims.sub,
          roles: claims.roles.split(/\s+/).filter((r) => r !== ""),
          kind: claims.kind,
          extra: claims.extra,
        },
      };
    } catch {
      return failed;
    }
  }

  private async createCode(ctx: ServiceContext, req: AuthzRequest, user: Principal, roles: string[]): Promise<string> {
    const id = randomHex(8);
    const secret = randomB64(32);
    const now = nowSecs();
    const record: JsonObject = {
      cid: req.clientId,
      redirectUri: req.redirectUri,
      challenge: req.challenge,
      aud: req.aud,
      sub: user.id,
      roles: roles.join(" "),
      extra: { ...user.extra },
      created: now,
      expires: now + CODE_SECS,
    };
    await this.seal("rs2-oauth-code-v1", id, secret, record);
    await this.data(ctx).put(this.dataset("codes"), id, record);
    return `${CODE_PREFIX}${id}_${secret}`;
  }

  // ---- token ---------------------------------------------------------------

  private async token(msg: Message, ctx: ServiceContext): Promise<Message> {
    let params: Params;
    try {
      params = await bodyParams(msg, ctx);
    } catch (e) {
      if (e instanceof RsError) return oauthError(msg, 400, "invalid_request", e.detail);
      throw e;
    }
    const gt = params.one("grant_type");
    if ("err" in gt) return oauthError(msg, 400, "invalid_request", gt.err);
    switch (gt.ok) {
      case "authorization_code":
        return this.redeemCode(msg, ctx, params);
      case "refresh_token":
        return this.refresh(msg, ctx, params);
      case undefined:
        return oauthError(msg, 400, "invalid_request", "grant_type is required");
      default:
        return oauthError(msg, 400, "unsupported_grant_type", `grant_type '${gt.ok}' is not supported`);
    }
  }

  private async redeemCode(msg: Message, ctx: ServiceContext, params: Params): Promise<Message> {
    const vals = many(params, ["code", "code_verifier", "client_id", "redirect_uri"]);
    if ("err" in vals) return oauthError(msg, 400, "invalid_request", vals.err);
    const [code, verifier, clientId, redirectUri] = vals.ok;
    if (code === undefined || verifier === undefined || clientId === undefined) {
      return oauthError(msg, 400, "invalid_request", "code, code_verifier and client_id are required");
    }
    const bad = (d: string) => oauthError(msg, 400, "invalid_grant", d);
    const parts = splitToken(code, CODE_PREFIX);
    if (!parts) return bad("malformed code");
    const [id, secret] = parts;
    const data = this.data(ctx);
    const dataset = this.dataset("codes");
    // Single use: the record is gone before it is checked. The tenant runs in
    // one Durable Object, and nothing else is awaited between the read and
    // the delete, so two redeems of one code can't both see it.
    let record: Json;
    try {
      record = await data.get(dataset, id);
    } catch (e) {
      if (isMiss(e)) return bad("unknown, used or expired code");
      throw e;
    }
    await data.delete(dataset, id);
    if (!isObject(record) || !(await this.sealed("rs2-oauth-code-v1", id, secret, record))) {
      return bad("unknown, used or expired code");
    }
    const field = (k: string) => str(record[k]) ?? "";
    if ((num(record.expires) ?? 0) < nowSecs()) return bad("unknown, used or expired code");
    if (field("cid") !== clientId) return bad("the code was issued to another client");
    if (redirectUri !== undefined && redirectUri !== field("redirectUri")) {
      return bad("redirect_uri does not match the authorization request");
    }
    const computed = base64UrlEncode(await sha256(verifier));
    if (verifier.length < 43 || verifier.length > 128 || computed !== field("challenge")) {
      return bad("code_verifier does not match the code_challenge");
    }
    const client = await this.client(ctx, clientId);
    if (!client) return oauthError(msg, 401, "invalid_client", "unknown client");
    const now = nowSecs();
    const gid = randomHex(8);
    const rsecret = randomB64(32);
    const maxExpires = now + this.settings.maxDays * DAY_SECS;
    const grant: JsonObject = {
      cid: client.id,
      clientName: client.name,
      sub: record.sub ?? null,
      roles: record.roles ?? null,
      extra: record.extra ?? null,
      aud: record.aud ?? null,
      created: now,
      maxExpires,
      expires: Math.min(now + this.settings.refreshDays * DAY_SECS, maxExpires),
      lastUsed: now,
    };
    await this.seal("rs2-oauth-grant-v1", gid, rsecret, grant);
    await data.put(this.dataset("grants"), gid, grant);
    return this.tokenResponse(msg, gid, rsecret, grant);
  }

  private async refresh(msg: Message, ctx: ServiceContext, params: Params): Promise<Message> {
    const vals = many(params, ["refresh_token", "client_id"]);
    if ("err" in vals) return oauthError(msg, 400, "invalid_request", vals.err);
    const [token, clientId] = vals.ok;
    if (token === undefined) return oauthError(msg, 400, "invalid_request", "refresh_token is required");
    const bad = (d: string) => oauthError(msg, 400, "invalid_grant", d);
    const parts = splitToken(token, REFRESH_TOKEN_PREFIX);
    if (!parts) return bad("malformed refresh token");
    const [gid, secret] = parts;
    const data = this.data(ctx);
    const dataset = this.dataset("grants");
    // Rotation is a read then a write inside the tenant's one Durable Object;
    // only the seal check (no I/O) sits between them.
    let grant: Json;
    try {
      grant = await data.get(dataset, gid);
    } catch (e) {
      if (isMiss(e)) return bad("unknown or revoked grant");
      throw e;
    }
    if (!isObject(grant) || !(await this.sealed("rs2-oauth-grant-v1", gid, secret, grant))) {
      // A rotated token presented again: someone else may hold the current
      // one, so the grant ends (OAuth 2.1 §4.3.1).
      await data.delete(dataset, gid);
      return bad("this refresh token was already used; the grant is revoked");
    }
    const now = nowSecs();
    if ((num(grant.expires) ?? 0) < now) {
      await data.delete(dataset, gid);
      return bad("the grant has expired; authorize again");
    }
    if (clientId !== undefined && clientId !== str(grant.cid)) {
      return bad("the refresh token was issued to another client");
    }
    const maxExpires = num(grant.maxExpires) ?? now;
    grant.expires = Math.min(now + this.settings.refreshDays * DAY_SECS, maxExpires);
    grant.lastUsed = now;
    const rsecret = randomB64(32);
    await this.seal("rs2-oauth-grant-v1", gid, rsecret, grant);
    await data.put(dataset, gid, grant);
    return this.tokenResponse(msg, gid, rsecret, grant);
  }

  private async accessToken(gid: string, grant: JsonObject): Promise<[string, number]> {
    const now = nowSecs();
    const grantExpires = num(grant.expires) ?? now;
    const exp = Math.min(now + this.settings.accessMinutes * 60, grantExpires);
    const payload: JsonObject = {
      v: 1,
      sub: grant.sub ?? null,
      roles: grant.roles ?? null,
      extra: grant.extra ?? null,
      aud: grant.aud ?? null,
      cid: grant.cid ?? null,
      gid,
      iat: now,
      exp,
    };
    return [`${ACCESS_TOKEN_PREFIX}${await this.signBlob("rs2-oauth-at-v1", payload)}`, Math.max(0, exp - now)];
  }

  private async tokenResponse(msg: Message, gid: string, secret: string, grant: JsonObject): Promise<Message> {
    const [access, expiresIn] = await this.accessToken(gid, grant);
    const resp = msg.okJson({
      access_token: access,
      token_type: "Bearer",
      expires_in: expiresIn,
      refresh_token: `${REFRESH_TOKEN_PREFIX}${gid}_${secret}`,
      scope: str(grant.roles) ?? "",
    });
    resp.setHeader("pragma", "no-cache");
    return resp;
  }

  // ---- revoke and grants ---------------------------------------------------

  /// RFC 7009: always 200, whether or not the token meant anything.
  private async revoke(msg: Message, ctx: ServiceContext): Promise<Message> {
    let params: Params;
    try {
      params = await bodyParams(msg, ctx);
    } catch {
      params = new Params([]);
    }
    const token = params.get("token") ?? "";
    let gid: string | undefined;
    const parts = splitToken(token, REFRESH_TOKEN_PREFIX);
    if (parts) {
      const data = this.data(ctx);
      try {
        const g = await data.get(this.dataset("grants"), parts[0]);
        if (await this.sealed("rs2-oauth-grant-v1", parts[0], parts[1], g)) gid = parts[0];
      } catch {
        gid = undefined;
      }
    } else {
      const claims = await this.decodeAccess(token);
      gid = isObject(claims) ? str(claims.gid) : undefined;
    }
    if (gid !== undefined) {
      try {
        await this.data(ctx).delete(this.dataset("grants"), gid);
      } catch (e) {
        if (!(e instanceof RsError && e.status === 404)) throw e;
      }
    }
    return msg.response(200, undefined);
  }

  private async listGrants(msg: Message, ctx: ServiceContext): Promise<Message> {
    const caller = msg.principal;
    if (!caller) throw RsError.unauthorized("listing your connected apps requires a login");
    const data = this.data(ctx);
    const dataset = this.dataset("grants");
    const grants: Json[] = [];
    let skip = 0;
    for (;;) {
      let ids: string[];
      let total: number;
      try {
        [ids, total] = await data.listKeys(dataset, 500, skip);
      } catch (e) {
        if (e instanceof RsError && e.status === 404) break;
        throw e;
      }
      if (ids.length === 0) break;
      skip += ids.length;
      for (const id of ids) {
        let g: Json;
        try {
          g = await data.get(dataset, id);
        } catch {
          continue;
        }
        if (isObject(g) && g.sub === caller.id) {
          grants.push({
            id,
            clientId: g.cid ?? null,
            clientName: g.clientName ?? null,
            roles: g.roles ?? null,
            resources: g.aud ?? null,
            created: g.created ?? null,
            lastUsed: g.lastUsed ?? null,
            expires: g.expires ?? null,
          });
        }
      }
      if (skip >= total) break;
    }
    return msg.okJson(grants);
  }

  private async deleteGrant(msg: Message, id: string, ctx: ServiceContext): Promise<Message> {
    const caller = msg.principal;
    if (!caller) throw RsError.unauthorized("disconnecting an app requires a login");
    const data = this.data(ctx);
    const notFound = () => RsError.notFound(`no connected app '${id}'`);
    let grant: Json;
    try {
      grant = await data.get(this.dataset("grants"), id);
    } catch {
      throw notFound();
    }
    if (!isObject(grant) || grant.sub !== caller.id) throw notFound();
    await data.delete(this.dataset("grants"), id);
    return msg.noContent();
  }

  // ---- metadata ------------------------------------------------------------

  private metadata(origin: string): JsonObject {
    const issuer = this.issuer(origin);
    const doc: JsonObject = {
      issuer,
      authorization_endpoint: `${issuer}/authorize`,
      token_endpoint: `${issuer}/token`,
      revocation_endpoint: `${issuer}/revoke`,
      response_types_supported: ["code"],
      response_modes_supported: ["query"],
      grant_types_supported: ["authorization_code", "refresh_token"],
      code_challenge_methods_supported: ["S256"],
      token_endpoint_auth_methods_supported: ["none"],
      revocation_endpoint_auth_methods_supported: ["none"],
      authorization_response_iss_parameter_supported: true,
      client_id_metadata_document_supported: false,
    };
    if (this.settings.registration === "open") doc.registration_endpoint = `${issuer}/register`;
    return doc;
  }

  private resourceMetadata(origin: string, resource: string): JsonObject {
    return {
      resource: `${origin}${resource}`,
      authorization_servers: [this.issuer(origin)],
      bearer_methods_supported: ["header"],
    };
  }

  /// `/.well-known/<name>/<rest…>` (site root, or under the mount).
  private wellKnownDoc(msg: Message, name: string, rest: string[]): Message {
    const origin = originOf(msg.header("host"));
    if (origin === undefined) throw RsError.badRequest("the request has no Host");
    const path = rest.length === 0 ? "" : `/${rest.join("/")}`;
    if (name === WK_AS && (path === "" || path === this.base)) return msg.okJson(this.metadata(origin));
    if (name === WK_PRM) {
      const resource = path === "" ? this.resources[0] : this.resources.find((r) => under(path, r));
      if (resource === undefined) {
        throw RsError.notFound(`'${path}' is not a resource this server grants access to`);
      }
      return msg.okJson(this.resourceMetadata(origin, resource));
    }
    throw RsError.notFound(`no /.well-known/${name} document for '${path}'`);
  }

  async decodeAccess(token: string): Promise<Json | undefined> {
    if (!token.startsWith(ACCESS_TOKEN_PREFIX)) return undefined;
    return this.openBlob("rs2-oauth-at-v1", token.slice(ACCESS_TOKEN_PREFIX.length));
  }

  async handle(msg: Message, ctx: ServiceContext): Promise<Message> {
    const segs = msg.url.serviceSegments();
    const m = msg.method;
    const [a, b] = segs;
    if ((m === "GET" || m === "HEAD") && a === ".well-known" && b !== undefined) {
      return this.wellKnownDoc(msg, b, segs.slice(2));
    }
    if (segs.length === 1 && a === "authorize" && m === "GET") return this.authorizeGet(msg, ctx);
    if (segs.length === 1 && a === "authorize" && m === "POST") return this.authorizePost(msg, ctx);
    if (segs.length === 1 && m === "POST") {
      if (a === "token") return this.token(msg, ctx);
      if (a === "register") return this.register(msg, ctx);
      if (a === "revoke") return this.revoke(msg, ctx);
    }
    if (segs.length === 1 && a === "grants" && m === "GET") return this.listGrants(msg, ctx);
    if (segs.length === 2 && a === "grants" && m === "DELETE" && b !== undefined) return this.deleteGrant(msg, b, ctx);
    throw RsError.notFound(
      `oauth endpoint '${msg.url.servicePath}' (have: GET|POST authorize, POST token/register/revoke, ` +
        `GET grants, DELETE grants/<id>)`,
    );
  }

  authenticator(): Authenticator {
    return this;
  }

  wellKnown(): readonly string[] {
    return [WK_AS, WK_PRM];
  }

  /// Access tokens come only in `Authorization: Bearer`, so they are never
  /// ambient.
  ambientCredential(_msg: Message): boolean {
    return false;
  }

  async tryAuthenticate(msg: Message, ctx: ServiceContext): Promise<AuthOutcome> {
    const auth = msg.header("authorization");
    if (auth === undefined || !auth.startsWith("Bearer ")) return { kind: "pass" };
    const token = auth.slice("Bearer ".length).trim();
    if (!token.startsWith(ACCESS_TOKEN_PREFIX)) return { kind: "pass" };
    const claims = await this.decodeAccess(token);
    if (!isObject(claims)) throw RsError.unauthorized("invalid access token");
    const exp = num(claims.exp) ?? 0;
    if (exp < nowSecs()) throw RsError.unauthorized("access token expired");
    const aud = strings(claims.aud);
    if (!aud.some((x) => under(msg.url.path, x))) {
      throw RsError.unauthorized(`this access token is only for ${aud.map((x) => (x === "" ? "/" : x)).join(", ")}`);
    }
    const gid = str(claims.gid) ?? "";
    try {
      await this.data(ctx).get(this.dataset("grants"), gid);
    } catch (e) {
      if (isMiss(e)) throw RsError.unauthorized("access token revoked");
      throw e;
    }
    const extra: JsonObject = isObject(claims.extra) ? { ...claims.extra } : {};
    extra.clientId = claims.cid ?? null;
    extra.grantId = gid;
    msg.principal = { id: str(claims.sub) ?? "", roles: rolesOf(claims.roles), kind: OAUTH_KIND, extra };
    return { kind: "authenticated", expires: exp };
  }

  challenge(req: ChallengeRequest, _ctx: ServiceContext): string | undefined {
    const resource = this.resources.find((r) => under(req.path, r));
    if (resource === undefined) return undefined;
    const origin = originOf(req.host);
    if (origin === undefined) return undefined;
    let c = `Bearer resource_metadata="${origin}/.well-known/${WK_PRM}${resource}"`;
    if (req.hadAuthorization) c += `, error="invalid_token"`;
    return c;
  }
}

const STYLE =
  "body{font:16px/1.5 system-ui,sans-serif;margin:0;background:#f6f6f4;color:#1d1d1b}" +
  "main{max-width:28rem;margin:3rem auto;padding:1.5rem;background:#fff;border-radius:12px;" +
  "box-shadow:0 1px 3px rgba(0,0,0,.12)}h1{font-size:1.3rem;margin-top:0}" +
  "label{display:block;margin:.75rem 0}input{display:block;width:100%;box-sizing:border-box;" +
  "padding:.5rem;margin-top:.25rem;font:inherit;border:1px solid #bbb;border-radius:6px}" +
  ".actions{display:flex;gap:.5rem;margin-top:1rem}button{font:inherit;padding:.5rem 1rem;" +
  "border-radius:6px;border:0;background:#1d4ed8;color:#fff;cursor:pointer}" +
  "button.secondary{background:#e5e5e2;color:#1d1d1b}.warn{background:#fff4d6;padding:.5rem .75rem;" +
  "border-radius:6px}.error{color:#b42318}" +
  "@media (prefers-color-scheme:dark){body{background:#1b1b1a;color:#eee}main{background:#262624}" +
  "input{background:#1b1b1a;color:#eee;border-color:#555}button.secondary{background:#3a3a37;color:#eee}" +
  ".warn{background:#4a3b12}.error{color:#f97066}}";
