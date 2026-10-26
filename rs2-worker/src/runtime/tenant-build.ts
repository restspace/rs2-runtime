// Tenant (PRD §4, §9.1): an isolation domain — its own mounts, config,
// storage namespace, and resource quotas. Built atomically from a
// `TenantConfig`. Port of `rs2-core/src/tenant.rs`; the service-name
// `match` is the registry of services.

import { BuiltinRegistry } from "../capabilities/builtin-registry";
import { CredentialInjector } from "../capabilities/credential";
import {
  GuestDataStore,
  GuestFileStore,
  GuestQueryStore,
  GuestMessageGateway,
} from "../capabilities/guest-stores";
import type { GuestAdapterWiring } from "../capabilities/guest-stores";
import { PrefixedFileStore } from "../capabilities/prefixed";
import { ReferenceQueryStore } from "../capabilities/reference-query-store";
import { ScopedDataStore, ScopedFileStore, ScopedMessageGateway, ScopedQueryStore } from "../capabilities/scoped";
import { AwsSnsGateway } from "../capabilities/aws-sns";
import { CfEmailGateway } from "../capabilities/cf-email";
import { CHANNELS, RoutingGateway, parseChannel } from "../capabilities/message";
import type { Channel, MessageGateway } from "../capabilities/message";
import type { DataStore, FileStore, HttpOut, QueryStore } from "../capabilities/types";
import { requireStoreRoot, sanitizedStoreRoot } from "../capabilities/types";
import { ApiKeysService } from "../services/apikeys";
import { OAuthService } from "../services/oauth";
import { AuthService } from "../services/auth";
import type { CatalogueClient } from "../services/catalogue";
import { CodeService } from "../services/code";
import {
  PIPELINE_PREFIX,
  PIPELINE_SUBTREE,
  PROXY_INJECTOR_KEY,
  QUERY_PREFIX,
  QUERY_SUBTREE,
  TEMPLATE_PREFIX,
  TEMPLATE_SUBTREE,
} from "../services/context";
import type { Requester, Service, ServiceContext, TenantControl } from "../services/context";
import type { ImagesBackend } from "../capabilities/images";
import { DataService } from "../services/data";
import { FileService } from "../services/file";
import { LogReaderService } from "../services/log-reader";
import { ServicesService } from "../services/services-config";
import { SpecStore, storeRoot } from "../services/spec-store";
import type { SpecValidator } from "../services/spec-store";
import { PipelineService } from "../services/pipeline-service";
import { QueryService } from "../services/query";
import { ProxyService } from "../services/proxy";
import { McpService } from "../services/mcp";
import { MessageService } from "../services/message";
import { TemplateService } from "../services/template";
import { WrapperService } from "../services/wrapper-service";
import { cpuMsFromConfig } from "../engines/dynamic-worker";
import type { DynamicWorkerEngine } from "../engines/dynamic-worker";
import type { TenantConfig } from "./config-schema";
import { RsError } from "./error";
import type { Json, JsonObject } from "./error";
import { InfraSet, expandInfra } from "./infra";
import { ServiceLogger } from "./logging";
import { TraceContext } from "./message";
import type { Authenticator } from "./authn";
import type { LogStore, Severity } from "./logging";
import { urlHost } from "./outbound";
import { MountTable, normalizeBasePath } from "./router";
import type { Mount } from "./router";
import { scheduleFromConfig } from "./scheduler";
import { parseWebSocketConfig } from "./sockets";
import { CachePolicy, CorsPolicy, invocationLimits } from "./wrapper";
import type { InvocationLimits, LimitTable } from "./wrapper";

/// Shared adapter wiring handed to tenants (the DO builds one per instance).
export interface Adapters {
  files: FileStore;
  data: DataStore;
  query: QueryStore | undefined;
  http: HttpOut | undefined;
  log: LogStore;
  logLevel: Severity;
  builtins: BuiltinRegistry;
  catalogue: CatalogueClient | undefined;
  infras: InfraSet;
  /// The Dynamic Worker engine (§E); absent when the deployment has no
  /// `worker_loaders` binding — `code:`/`template` mounts then answer 501.
  engine: DynamicWorkerEngine | undefined;
  /// Cloudflare Images (the `images` grant on `code:` mounts); absent
  /// without an `images` binding — the grant then answers 501 at use.
  images: ImagesBackend | undefined;
}

/// Seed the built-in registry with the node's own built-ins: `mem`, `local`
/// (files), `file` (data), `reference` (query).
export function seedBuiltins(
  files: FileStore,
  dataFactory: (ns: string) => DataStore,
  queryFactory: ((data: DataStore) => QueryStore) | undefined,
): BuiltinRegistry {
  const builtins = new BuiltinRegistry();
  builtins.registerData("mem", () => dataFactory("mem"));
  builtins.registerData("file", (cfg) => dataFactory(sanitizedStoreRoot(cfg) ?? ""));
  builtins.registerFiles("local", (cfg) => {
    const root = sanitizedStoreRoot(cfg);
    return root !== undefined ? new PrefixedFileStore(files, root) : files;
  });
  // `reference` rebuilds the scanning query adapter over the default data store.
  const refQuery = queryFactory ?? ((data: DataStore) => new ReferenceQueryStore(data));
  builtins.registerQuery("reference", () => refQuery(dataFactory("")));
  // First-party provider adapters (the `message` capability).
  builtins.registerMessage("cf-email", (cfg, http) => CfEmailGateway.fromConfig(cfg, http));
  builtins.registerMessage("aws-sns", (cfg, http) => AwsSnsGateway.fromConfig(cfg, http));
  return builtins;
}

export class Tenant {
  constructor(
    readonly name: string,
    readonly mounts: MountTable,
    readonly cors: CorsPolicy,
    private readonly instances: Map<string, [Service, ServiceContext]>,
    /// Base paths of the mounts whose service is an authenticator, in
    /// config order: the chain `authenticate` runs.
    private readonly authenticatorPaths: string[],
    /// Site-root `/.well-known/<name>` → the base path of the mount whose
    /// service claims `<name>` (`Service.wellKnown`).
    private readonly wellKnownPaths: Map<string, string> = new Map(),
  ) {}

  /// The mount answering site-root `/.well-known/<name>[/…]`, if any.
  wellKnownMount(path: string): Mount | undefined {
    if (!path.startsWith("/.well-known/")) return undefined;
    const name = path.slice("/.well-known/".length).split("/")[0] ?? "";
    const base = this.wellKnownPaths.get(name);
    if (base === undefined) return undefined;
    return this.mounts.mounts().find((m) => m.basePath === base);
  }

  instance(basePath: string): [Service, ServiceContext] | undefined {
    return this.instances.get(basePath);
  }

  /// The tenant's authenticators with their mounts' contexts, in config order.
  authenticators(): [Authenticator, ServiceContext][] {
    const out: [Authenticator, ServiceContext][] = [];
    for (const base of this.authenticatorPaths) {
      const inst = this.instances.get(base);
      const auth = inst?.[0].authenticator?.();
      if (inst && auth) out.push([auth, inst[1]]);
    }
    return out;
  }
}

/// Discovery API patterns a `wrapper` mount may declare.
export const KNOWN_PATTERNS = ["store", "store-transform", "store-view", "view", "api"];

function mountLabel(mount: Mount): string {
  return mount.basePath === "" ? "/" : mount.basePath;
}

/// An `elevate` role must not be an operator role.
function checkElevateNotOperator(mount: Mount, operatorRoles: string | undefined): void {
  const elevate = mount.config.elevate;
  if (typeof elevate !== "string" || operatorRoles === undefined) return;
  if (operatorRoles.split(/\s+/).some((r) => r === elevate)) {
    throw RsError.badRequest(
      `mount '${mountLabel(mount)}' sets elevate role '${elevate}', which is an operator role; elevation must not confer operator authority`,
    );
  }
}

const NODE_DATA_BUILTIN = "file";
const NODE_FILE_BUILTIN = "local";

type StoreKind = { kind: "default" } | { kind: "builtin"; name: string } | { kind: "code"; ref: string };

function classifyStore(store: Json): StoreKind {
  const adapter = store && typeof store === "object" && !Array.isArray(store) ? store.adapter : undefined;
  if (typeof adapter !== "string") return { kind: "default" };
  if (adapter.startsWith("code:")) return { kind: "code", ref: adapter };
  if (adapter.startsWith("builtin:")) return { kind: "builtin", name: adapter.slice("builtin:".length) };
  throw RsError.badRequest(
    `store adapter '${adapter}' must be 'builtin:<name>', 'code:<name>@<version>', or 'infra:<name>'`,
  );
}

function expandStore(mount: Mount, kind: string, tenant: string, infras: InfraSet): [StoreKind, Json] {
  if (mount.service !== kind) return [{ kind: "default" }, {}];
  const raw = mount.config.store ?? {};
  const expanded = expandInfra(raw, infras, tenant);
  return [classifyStore(expanded), expanded];
}

function unknownBuiltin(kind: string, name: string, available: string[]): RsError {
  return RsError.badRequest(`${kind} store adapter 'builtin:${name}' is unknown (available: ${available.join(", ")})`);
}

/// A `code:` adapter on a deployment without the Dynamic Worker loader —
/// the same identity Rust raises without `--features js` (cloudflare.md §C.1).
function loadableUnavailable(kind: string, mount: Mount, adapterRef: string): RsError {
  return RsError.engineUnavailable(
    `${kind} mount '${mountLabel(mount)}' uses a loadable adapter ('${adapterRef}') but this build has no JS engine (rebuild with --features js)`,
  );
}

/// The per-mount wiring a guest (`code:`) store adapter needs, or the 501
/// when the deployment has no loader binding. The bundle loads from the
/// **built-in** tenant file store (no circularity), and the mount base is
/// part of the isolate id (`<tenant>:<base>:adapter:<ref>`).
function guestWiring(
  kind: string,
  mount: Mount,
  adapterRef: string,
  adapters: Adapters,
  tenant: string,
  limits: InvocationLimits,
): GuestAdapterWiring {
  const engine = adapters.engine;
  if (!engine) throw loadableUnavailable(kind, mount, adapterRef);
  return {
    engine,
    files: new ScopedFileStore(adapters.files, tenant),
    tenant,
    mountBase: mount.basePath,
    materializedBodyBytes: limits.materializedBodyBytes,
    wallClockMs: limits.wallClockMs,
    cpuMs: cpuMsFromConfig(mount.config),
  };
}

function buildFileBackend(
  kind: StoreKind,
  store: Json,
  adapters: Adapters,
  label: string,
  mount: Mount,
  tenant: string,
  limits: InvocationLimits,
): FileStore {
  switch (kind.kind) {
    case "default":
      return adapters.files;
    case "builtin": {
      const built = adapters.builtins.buildFiles(kind.name, store);
      if (!built) throw unknownBuiltin(label, kind.name, adapters.builtins.filesNames());
      return built;
    }
    case "code": {
      const storeObj = store && typeof store === "object" && !Array.isArray(store) ? store : {};
      return GuestFileStore.fromConfig(kind.ref, storeObj, guestWiring(label, mount, kind.ref, adapters, tenant, limits));
    }
  }
}

function resolveSpecBackend(
  mount: Mount,
  adapters: Adapters,
  tenant: string,
  infras: InfraSet,
  limits: InvocationLimits,
): FileStore {
  const raw = mount.config.specStore ?? {};
  const expanded = expandInfra(raw, infras, tenant);
  return buildFileBackend(classifyStore(expanded), expanded, adapters, "spec", mount, tenant, limits);
}

function resolveSecrets(mountConfig: JsonObject, tenantSecrets: Json | undefined): JsonObject | undefined {
  const names = mountConfig.secrets;
  if (!Array.isArray(names)) return undefined;
  const tenant = tenantSecrets && typeof tenantSecrets === "object" && !Array.isArray(tenantSecrets) ? tenantSecrets : undefined;
  const out: JsonObject = {};
  for (const n of names) {
    if (typeof n !== "string") continue;
    if (tenant && Object.prototype.hasOwnProperty.call(tenant, n)) out[n] = tenant[n]!;
  }
  return Object.keys(out).length ? out : undefined;
}

function substituteSecretRefs(value: Json, secrets: JsonObject | undefined): Json {
  if (value && typeof value === "object" && !Array.isArray(value)) {
    const out: JsonObject = {};
    for (const [k, v] of Object.entries(value)) out[k] = substituteSecretRefs(v, secrets);
    return out;
  }
  if (typeof value === "string" && value.startsWith("secret:")) {
    const name = value.slice("secret:".length);
    const v = secrets && Object.prototype.hasOwnProperty.call(secrets, name) ? secrets[name] : undefined;
    if (v === undefined) throw RsError.badRequest(`inject references secret '${name}' not granted to this mount`);
    if (typeof v !== "string") throw RsError.badRequest(`secret '${name}' must be a string to use in an inject strategy`);
    return v;
  }
  return value;
}

function resolveOneInjector(
  label: string,
  inject: Json,
  infras: InfraSet,
  tenant: string,
  secrets: JsonObject | undefined,
): CredentialInjector | undefined {
  if (typeof inject === "string") {
    if (inject.startsWith("infra:")) {
      const merged = expandInfra({ adapter: inject }, infras, tenant);
      return CredentialInjector.fromConfig(merged);
    }
    throw RsError.badRequest(
      `'${label}' inject string must be 'infra:<name>' (got '${inject}'); use an object to inject from tenant secrets`,
    );
  }
  if (inject && typeof inject === "object" && !Array.isArray(inject)) {
    return CredentialInjector.fromConfig(substituteSecretRefs(inject, secrets));
  }
  throw RsError.badRequest(`'${label}' inject must be 'infra:<name>' or an inline object`);
}

function resolveOutboundInjectors(
  mount: Mount,
  infras: InfraSet,
  tenant: string,
  secrets: JsonObject | undefined,
): Map<string, CredentialInjector> {
  const out = new Map<string, CredentialInjector>();
  const grants = mount.config.grants;
  if (grants && typeof grants === "object" && !Array.isArray(grants)) {
    for (const [capability, grant] of Object.entries(grants)) {
      if (!grant || typeof grant !== "object" || Array.isArray(grant)) continue;
      if (grant.inject === undefined) continue;
      const inj = resolveOneInjector(capability, grant.inject, infras, tenant, secrets);
      if (inj) out.set(capability, inj);
    }
  }
  if (mount.service === "proxy" && mount.config.inject !== undefined) {
    const inj = resolveOneInjector("proxy", mount.config.inject, infras, tenant, secrets);
    if (inj) out.set(PROXY_INJECTOR_KEY, inj);
  }
  return out;
}

function dataCapability(
  mount: Mount,
  adapters: Adapters,
  name: string,
  infras: InfraSet,
  limits: InvocationLimits,
): ScopedDataStore {
  const [kind, store] = expandStore(mount, "data", name, infras);
  switch (kind.kind) {
    case "default":
      return new ScopedDataStore(adapters.data, name);
    case "builtin": {
      if (kind.name === NODE_DATA_BUILTIN) requireStoreRoot(store);
      const inner = adapters.builtins.buildData(kind.name, store);
      if (!inner) throw unknownBuiltin("data", kind.name, adapters.builtins.dataNames());
      return new ScopedDataStore(inner, name);
    }
    case "code": {
      const storeObj = store && typeof store === "object" && !Array.isArray(store) ? store : {};
      const guest = GuestDataStore.fromConfig(kind.ref, storeObj, guestWiring("data", mount, kind.ref, adapters, name, limits));
      return new ScopedDataStore(guest, name);
    }
  }
}

function fileCapability(
  mount: Mount,
  adapters: Adapters,
  name: string,
  infras: InfraSet,
  limits: InvocationLimits,
): ScopedFileStore {
  const [kind, store] = expandStore(mount, "file", name, infras);
  if (kind.kind === "builtin" && kind.name === NODE_FILE_BUILTIN) requireStoreRoot(store);
  const inner = buildFileBackend(kind, store, adapters, "file", mount, name, limits);
  return new ScopedFileStore(inner, name);
}

function queryCapability(
  mount: Mount,
  adapters: Adapters,
  name: string,
  infras: InfraSet,
  limits: InvocationLimits,
): ScopedQueryStore | undefined {
  const [kind, store] = expandStore(mount, "query", name, infras);
  switch (kind.kind) {
    case "default":
      // The node default is the reference adapter over the default data
      // store (Rust `Adapters::new` seeds `adapters.query` the same way).
      return new ScopedQueryStore(adapters.query ?? new ReferenceQueryStore(adapters.data), name);
    case "builtin": {
      const inner = adapters.builtins.buildQuery(kind.name, store);
      if (!inner) throw unknownBuiltin("query", kind.name, adapters.builtins.queryNames());
      return new ScopedQueryStore(inner, name);
    }
    case "code": {
      const storeObj = store && typeof store === "object" && !Array.isArray(store) ? store : {};
      const guest = GuestQueryStore.fromConfig(kind.ref, storeObj, guestWiring("query", mount, kind.ref, adapters, name, limits));
      return new ScopedQueryStore(guest, name);
    }
  }
}

/// Resolve a `message` mount's gateway. Only the `message` service gets it
/// (every other mount sees `undefined`).
///
/// Two config shapes, because one mount often needs two providers:
///
/// - `store.adapter` — a single adapter serving whatever channels it declares.
/// - `store.adapters` — a `channel -> store block` map; each entry resolves
///   exactly like a single `store` (so `infra:` and `code:` work per channel)
///   and the results compose behind a `RoutingGateway`. A bare string is
///   shorthand for `{"adapter": "<string>"}`.
///
/// There is no node default provider: reaching one needs credentials nobody
/// can guess, so an adapterless mount is a config 400.
function messageCapability(
  mount: Mount,
  adapters: Adapters,
  name: string,
  infras: InfraSet,
  limits: InvocationLimits,
): ScopedMessageGateway | undefined {
  if (mount.service !== "message") return undefined;
  const raw = mount.config.store ?? {};
  const rawObj = raw && typeof raw === "object" && !Array.isArray(raw) ? raw : {};

  // The per-channel map wins when present; a mount that sets both is a config
  // error rather than a silent precedence rule.
  const map = rawObj.adapters;
  if (map !== undefined && map !== null) {
    if (rawObj.adapter !== undefined) {
      throw RsError.badRequest("a message mount sets either store.adapter or store.adapters, not both");
    }
    if (typeof map !== "object" || Array.isArray(map)) {
      throw RsError.badRequest("store.adapters must be an object of channel -> adapter");
    }
    const entries = Object.entries(map);
    if (entries.length === 0) {
      throw RsError.badRequest("store.adapters is empty — name at least one channel");
    }
    const routes: Array<[Channel, MessageGateway]> = [];
    for (const [channelName, entry] of entries) {
      const channel = parseChannel(channelName);
      if (!channel) {
        throw RsError.badRequest(
          `unknown channel '${channelName}' in store.adapters (one of: ${CHANNELS.join(", ")})`,
        );
      }
      // A bare string is shorthand for a one-key store block.
      const block: Json = typeof entry === "string" ? { adapter: entry } : entry;
      const expanded = expandInfra(block, infras, name);
      const gateway = buildMessageBackend(classifyStore(expanded), expanded, adapters, mount, name, limits);
      // An adapter routed for a channel it does not serve is a config error,
      // not a runtime 400 on the first send.
      if (!gateway.channels().includes(channel)) {
        throw RsError.badRequest(
          `adapter '${gateway.provider()}' is routed for the '${channel}' channel but serves: ${gateway
            .channels()
            .join(", ")}`,
        );
      }
      routes.push([channel, gateway]);
    }
    return new ScopedMessageGateway(new RoutingGateway(routes), name);
  }

  const expanded = expandInfra(raw, infras, name);
  const kind = classifyStore(expanded);
  if (kind.kind === "default") {
    throw RsError.badRequest(
      "message mount requires a store.adapter ('builtin:<name>', 'code:<name>@<version>' or 'infra:<name>') or a per-channel store.adapters map",
    );
  }
  return new ScopedMessageGateway(buildMessageBackend(kind, expanded, adapters, mount, name, limits), name);
}

/// Build one un-scoped provider adapter from an (already infra-expanded) store
/// block. Shared by the single-adapter and per-channel paths so both accept
/// exactly the same forms.
function buildMessageBackend(
  kind: StoreKind,
  store: Json,
  adapters: Adapters,
  mount: Mount,
  name: string,
  limits: InvocationLimits,
): MessageGateway {
  const storeObj = store && typeof store === "object" && !Array.isArray(store) ? store : {};
  switch (kind.kind) {
    case "default":
      throw RsError.badRequest("each store.adapters entry needs an 'adapter'");
    case "builtin": {
      // Provider adapters reach the network, so they are handed the node's
      // outbound HTTP capability rather than opening their own client — every
      // provider call crosses the one audited egress choke point.
      const built = adapters.builtins.buildMessage(kind.name, storeObj, adapters.http);
      if (!built) throw unknownBuiltin("message", kind.name, adapters.builtins.messageNames());
      return built;
    }
    case "code":
      return GuestMessageGateway.fromConfig(
        kind.ref,
        storeObj,
        guestWiring("message", mount, kind.ref, adapters, name, limits),
      );
  }
}

const identityValidator: SpecValidator = (doc) => doc;

function specStoreFor(
  mount: Mount,
  adapters: Adapters,
  name: string,
  limits: LimitTable,
  infras: InfraSet,
  prefix: string,
  subtree: string,
  operatorRoles: string | undefined,
  validator: SpecValidator = identityValidator,
): SpecStore {
  const root = storeRoot(prefix, mount.basePath, mount.config);
  const backend = resolveSpecBackend(mount, adapters, name, infras, invocationLimits(limits));
  return new SpecStore(backend, name, root, subtree, invocationLimits(limits), validator, operatorRoles);
}

/// Validate config and build all service instances. Fails as a whole on
/// any invalid mount — an invalid config never half-applies (PRD §10.6).
export function buildTenant(
  name: string,
  config: TenantConfig,
  adapters: Adapters,
  limits: LimitTable,
  requester: Requester | undefined,
  control: TenantControl | undefined,
): Tenant {
  for (const cat of config.catalogues) {
    if (urlHost(cat.url) === undefined || !(cat.url.startsWith("http://") || cat.url.startsWith("https://"))) {
      throw RsError.badRequest(`catalogue '${cat.name}' url '${cat.url}' must be an absolute http(s) URL`);
    }
  }
  for (const m of config.mounts) {
    if (m.config.schedule !== undefined) scheduleFromConfig(m.config.schedule);
    // Normalized on every dispatch; parsed here so a bad value is a 400 at
    // config PUT rather than a surprise on the first upgrade.
    parseWebSocketConfig(m.config.webSocket, m.service);
  }
  const mounts = new MountTable(config.mounts.map((m) => ({ basePath: m.path, service: m.service, config: m.config })));
  const infras = adapters.infras;
  const instances = new Map<string, [Service, ServiceContext]>();
  const cors = CorsPolicy.fromConfig(config.cors);

  for (const mount of mounts.mounts()) {
    let service: Service;
    switch (mount.service) {
      case "file":
        service = FileService.fromConfig(mount.config);
        break;
      case "data":
        service = DataService.fromConfig(mount.config);
        break;
      case "pipeline": {
        checkElevateNotOperator(mount, config.operatorRoles);
        const store = specStoreFor(
          mount,
          adapters,
          name,
          limits,
          infras,
          PIPELINE_PREFIX,
          PIPELINE_SUBTREE,
          config.operatorRoles,
          PipelineService.validator(),
        );
        service = PipelineService.fromConfig(mount.config, store);
        break;
      }
      case "query": {
        const store = specStoreFor(
          mount,
          adapters,
          name,
          limits,
          infras,
          QUERY_PREFIX,
          QUERY_SUBTREE,
          config.operatorRoles,
          QueryService.validator(),
        );
        service = QueryService.fromConfig(mount.config, store);
        break;
      }
      case "template": {
        const store = specStoreFor(
          mount,
          adapters,
          name,
          limits,
          infras,
          TEMPLATE_PREFIX,
          TEMPLATE_SUBTREE,
          config.operatorRoles,
          TemplateService.validator(),
        );
        service = TemplateService.fromConfig(mount.config, store, adapters.engine);
        break;
      }
      case "wrapper": {
        checkElevateNotOperator(mount, config.operatorRoles);
        const p = mount.config.pattern;
        if (typeof p === "string" && !KNOWN_PATTERNS.includes(p)) {
          throw RsError.badRequest(
            `wrapper mount '${mountLabel(mount)}' declares unknown pattern '${p}' (one of: ${KNOWN_PATTERNS.join(", ")})`,
          );
        }
        service = WrapperService.fromConfig(mount.config);
        break;
      }
      case "auth":
        service = AuthService.fromConfig(mount.config, config.auth);
        break;
      case "apikeys":
        service = ApiKeysService.fromConfig(mount.config, config.auth);
        break;
      case "services":
        service = new ServicesService(adapters.engine);
        break;
      case "log":
        service = new LogReaderService();
        break;
      case "message":
        service = new MessageService();
        break;
      case "proxy":
        service = new ProxyService();
        break;
      case "mcp":
        service = new McpService();
        break;
      case "oauth":
        service = OAuthService.fromConfig(mount.basePath, mount.config, config.auth);
        break;
      default:
        if (mount.service.startsWith("code:")) {
          service = CodeService.fromRef(mount.service, adapters.engine);
          break;
        }
        throw RsError.badRequest(
          `unknown service '${mount.service}' at mount '${mountLabel(mount)}' (custom \`code:\` services arrive with the self-config API)`,
        );
    }

    const invLimits = invocationLimits(limits);
    const files = fileCapability(mount, adapters, name, infras, invLimits);
    const data = dataCapability(mount, adapters, name, infras, invLimits);
    const query = queryCapability(mount, adapters, name, infras, invLimits);
    const messaging = messageCapability(mount, adapters, name, infras, invLimits);
    const mountSecrets = resolveSecrets(mount.config, config.secrets);
    const outboundInjectors = resolveOutboundInjectors(mount, infras, name, mountSecrets);

    const ctx: ServiceContext = {
      config: mount.config,
      files,
      data,
      query,
      messaging,
      http: adapters.http,
      cachePolicy: CachePolicy.fromConfig(mount.config.caching),
      cacheOpenlyReadable: CachePolicy.mountIsOpenlyReadable(mount.config),
      cors,
      limits: invocationLimits(limits),
      requester,
      control,
      tenantRetry: config.retry,
      operatorRoles: config.operatorRoles,
      pipelineWallClockMs: limits.wallClockPipelineMs,
      logger: new ServiceLogger(adapters.log, name, mount.basePath, mount.service),
      logStore: mount.service === "log" ? adapters.log : undefined,
      catalogue: mount.service === "services" ? adapters.catalogue : undefined,
      builtinAdapters: mount.service === "services" ? adapters.builtins : undefined,
      infras: mount.service === "services" ? infras : undefined,
      secrets: mountSecrets,
      outboundInjectors,
      images: mount.service.startsWith("code:") ? adapters.images : undefined,
    };
    instances.set(mount.basePath, [service, ctx]);
  }
  const authenticatorPaths = config.mounts
    .map((m) => normalizeBasePath(m.path))
    .filter((p) => instances.get(p)?.[0].authenticator?.() !== undefined);
  const wellKnownPaths = new Map<string, string>();
  for (const m of config.mounts) {
    const base = normalizeBasePath(m.path);
    const inst = instances.get(base);
    if (!inst) continue;
    for (const wk of inst[0].wellKnown?.() ?? []) {
      const other = wellKnownPaths.get(wk);
      if (other !== undefined) {
        const shown = (b: string) => (b === "" ? "/" : b);
        throw RsError.badRequest(
          `mounts '${shown(other)}' and '${shown(base)}' both answer /.well-known/${wk}; mount only one`,
        );
      }
      wellKnownPaths.set(wk, base);
    }
  }
  // Only an `auth` mount verifies tokens: tenant `auth` settings with no
  // authenticator mounted mean every token is ignored. Said once, on the
  // live build (a dry build at config PUT has no requester).
  if (authenticatorPaths.length === 0 && config.auth !== undefined && requester !== undefined) {
    new ServiceLogger(adapters.log, name, "", "tenant").warn(
      new TraceContext(),
      "tenant has auth settings but no authenticating mount (such as `auth`): tokens will not be accepted",
    );
  }
  return new Tenant(name, mounts, cors, instances, authenticatorPaths, wellKnownPaths);
}
