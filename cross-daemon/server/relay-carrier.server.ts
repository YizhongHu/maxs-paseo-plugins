import { randomBytes, randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { buildHostRelayWebSocketUrl, importHostPackage, parseHostConnectionOffer, resolveHostPackage } from "./host-runtime.server";
import {
  CROSS_DAEMON_PLUGIN_VERSION,
  evaluatePaseoVersion,
  hasCarrierProtocolOverlap,
  parseSemver,
  RELAY_CARRIER_HELLO_DEADLINE_MS,
  RELAY_CARRIER_HELLO_OPERATION,
  RELAY_CARRIER_MAX_REQUEST_BYTES,
  RELAY_CARRIER_MAX_RESPONSE_BYTES,
  RELAY_CARRIER_MAX_DEADLINE_MS,
  RELAY_CARRIER_PROTOCOL_RANGE,
  RELAY_CARRIER_PROTOCOL_VERSION,
  RELAY_CARRIER_OVERSIZE_HINT,
  RELAY_COMPATIBILITY,
  relayCarrierHelloReplySchema,
  relayCarrierReplySchema,
  relayCarrierRequestSchema,
  type RelayCarrierHelloReply,
  type RelayCarrierProtocolRange,
  type RelayCarrierReply,
  type RelayCarrierRequest,
  type RelayCompatibility,
} from "../shared/relay-carrier.shared";
import type { Peer } from "../shared/cross-daemon.shared";

export type RelayCarrierErrorCode =
  | "malformed"
  | "oversize"
  | "version-mismatch"
  | "unavailable"
  | "timeout"
  | "outcome-unknown"
  | "handler-error"
  | "manifest-drift"
  | "unknown-registration";

export class RelayCarrierError extends Error {
  constructor(
    readonly code: RelayCarrierErrorCode,
    message: string,
    readonly requestId?: string,
    readonly causeCode?: RelayCarrierErrorCode,
    readonly executionStarted?: boolean,
    readonly reason?: string,
  ) {
    super(message);
    this.name = "RelayCarrierError";
  }
}

export interface RelayCarrierServerInfo {
  version?: string | null;
  serverId?: string;
  features?: { plugins?: boolean; [key: string]: unknown } | null;
}

export type ConnectionStatusListener = (status: { status: string }) => void;

export interface RelayCarrierClient {
  connect(): Promise<void>;
  close(): Promise<void>;
  getLastServerInfoMessage(): RelayCarrierServerInfo | null;
  invokePluginRpc(pluginId: string, method: string, input: unknown): Promise<unknown>;
  readonly isConnected?: boolean;
  subscribeConnectionStatus?: (listener: ConnectionStatusListener) => () => void;
}

export interface HostDaemonClientAdapter extends RelayCarrierClient {
  readonly isConnected: boolean;
  subscribeConnectionStatus(listener: ConnectionStatusListener): () => void;
}

// The host's @getpaseo/client is loaded at runtime (see host-runtime.server.ts), so these are the
// structural subsets of its WebSocketFactory and DaemonClientConfig that cross-daemon passes in.
interface WebSocketLike {
  readyState: number;
  send(data: string | Uint8Array | ArrayBuffer): void;
  close(code?: number, reason?: string): void;
}

export type WebSocketFactory = (url: string, options?: { headers?: Record<string, string>; protocols?: string[] }) => WebSocketLike;

export interface DaemonClientConfig {
  url: string;
  clientId: string;
  clientType?: "mobile" | "browser" | "cli" | "mcp" | "hub";
  password?: string;
  connectTimeoutMs?: number;
  e2ee?: { enabled?: boolean; daemonPublicKeyB64?: string };
  reconnect?: { enabled?: boolean };
  webSocketFactory?: WebSocketFactory;
}

export interface RelayCarrierClientFactory {
  create(config: DaemonClientConfig): RelayCarrierClient;
}

type NodeWebSocket = new (url: string, protocols?: string | string[], options?: { headers?: Record<string, string> }) => WebSocketLike;
const nodeWebSocketFactory: WebSocketFactory = (url, options) => {
  const clientRequire = createRequire(resolveHostPackage("@getpaseo/client/internal/daemon-client"));
  const WebSocket = clientRequire("ws") as NodeWebSocket;
  return new WebSocket(url, options?.protocols, { headers: options?.headers });
};

interface DaemonClientModule {
  DaemonClient: new (config: DaemonClientConfig) => RelayCarrierClient;
}
type DaemonClientLoader = () => Promise<DaemonClientModule>;

const loadDaemonClient: DaemonClientLoader = async () => {
  const module = await importHostPackage("@getpaseo/client/internal/daemon-client", "DaemonClient");
  return module as unknown as DaemonClientModule;
};

type DaemonClientConfigSource = DaemonClientConfig | (() => Promise<DaemonClientConfig>);

export function createHostDaemonClient(config: DaemonClientConfigSource, load: DaemonClientLoader = loadDaemonClient): HostDaemonClientAdapter {
  let client: RelayCarrierClient | undefined;
  let closeRequested = false;
  let unsubscribeInner: (() => void) | undefined;
  let lastStatus: { status: string } = { status: "idle" };
  const listeners = new Set<ConnectionStatusListener>();

  const notifyListeners = (status: { status: string }) => {
    lastStatus = status;
    for (const listener of [...listeners]) {
      try {
        listener(status);
      } catch {
        // Listener failures must not disrupt connection lifecycle cleanup.
      }
    }
  };

  return {
    get isConnected() {
      if (closeRequested) return false;
      if (typeof client?.isConnected === "boolean") return client.isConnected;
      return lastStatus.status === "connected";
    },
    subscribeConnectionStatus(listener) {
      listeners.add(listener);
      listener(lastStatus);
      return () => {
        listeners.delete(listener);
      };
    },
    async connect() {
      // The host SDK is loaded here, per call. A missing host SDK must fail this
      // carrier call, not prevent the rest of cross-daemon from loading.
      const resolved = typeof config === "function" ? await config() : config;
      const { DaemonClient } = await load();
      const created = new DaemonClient({ ...resolved, webSocketFactory: nodeWebSocketFactory });
      client = created;
      if (typeof created.subscribeConnectionStatus === "function") {
        unsubscribeInner = created.subscribeConnectionStatus((status) => {
          notifyListeners(status);
        });
      }
      if (closeRequested) {
        unsubscribeInner?.();
        unsubscribeInner = undefined;
        await created.close();
        return;
      }
      await client.connect();
      if (closeRequested) {
        unsubscribeInner?.();
        unsubscribeInner = undefined;
        await client.close();
      }
    },
    async close() {
      closeRequested = true;
      unsubscribeInner?.();
      unsubscribeInner = undefined;
      await client?.close();
      notifyListeners({ status: "disposed" });
    },
    getLastServerInfoMessage() {
      return client?.getLastServerInfoMessage() ?? null;
    },
    async invokePluginRpc(pluginId, method, input) {
      if (!client) throw new Error("Paseo DaemonClient is not connected");
      return client.invokePluginRpc(pluginId, method, input);
    },
  };
}

// Test and local host integrations that already hold a pairing offer may use the same direct
// DaemonClient path as the host, without wrapping the call in the target relay carrier.
export function createPeerDaemonClient(peer: Peer): RelayCarrierClient {
  return createHostDaemonClient(async () => ({
    ...(await peerConnectionConfig(peer)),
    clientId: `cross-daemon-direct-${randomUUID()}`,
    clientType: "cli",
    reconnect: { enabled: false },
  }));
}

const defaultClientFactory: RelayCarrierClientFactory = {
  create: createHostDaemonClient,
};

export type RelayCarrierHostProbe = () => Promise<{ missingExport?: string }> | { missingExport?: string };

export interface RelayCompatibilityCache {
  getPass(key: string, now?: number): boolean;
  setPass(key: string, peerServerId: string, now?: number): void;
  getFail(key: string): string | null;
  setFail(key: string, peerServerId: string, reason: string): void;
  clearFail(key: string): void;
  hasWarned(sessionKey: string): boolean;
  markWarned(sessionKey: string, peerServerId: string): void;
  invalidatePeer(peerServerId: string): void;
  clear(): void;
}

export const DEFAULT_HELLO_CACHE_TTL_MS = 5 * 60_000;

export function createRelayCompatibilityCache(ttlMs = DEFAULT_HELLO_CACHE_TTL_MS): RelayCompatibilityCache {
  const passByKey = new Map<string, { peerServerId: string; expiresAt: number }>();
  const failByKey = new Map<string, { peerServerId: string; reason: string }>();
  const warnedBySession = new Map<string, string>();
  const effectiveTtlMs = Math.max(0, ttlMs);

  return {
    getPass(key, now = Date.now()) {
      const entry = passByKey.get(key);
      if (!entry) return false;
      if (now >= entry.expiresAt) {
        passByKey.delete(key);
        return false;
      }
      return true;
    },
    setPass(key, peerServerId, now = Date.now()) {
      if (effectiveTtlMs <= 0) return;
      passByKey.set(key, { peerServerId, expiresAt: now + effectiveTtlMs });
    },
    getFail(key) {
      return failByKey.get(key)?.reason ?? null;
    },
    setFail(key, peerServerId, reason) {
      failByKey.set(key, { peerServerId, reason });
    },
    clearFail(key) {
      failByKey.delete(key);
    },
    hasWarned(sessionKey) {
      return warnedBySession.has(sessionKey);
    },
    markWarned(sessionKey, peerServerId) {
      warnedBySession.set(sessionKey, peerServerId);
    },
    invalidatePeer(peerServerId) {
      for (const [key, entry] of passByKey) {
        if (entry.peerServerId === peerServerId) passByKey.delete(key);
      }
      for (const [key, entry] of failByKey) {
        if (entry.peerServerId === peerServerId) failByKey.delete(key);
      }
      for (const [sessionKey, ownerId] of warnedBySession) {
        if (ownerId === peerServerId) warnedBySession.delete(sessionKey);
      }
    },
    clear() {
      passByKey.clear();
      failByKey.clear();
      warnedBySession.clear();
    },
  };
}

export interface RelayCarrierOptions {
  clientFactory?: RelayCarrierClientFactory;
  daemonVersion?: string | null;
  resolveDaemonVersion?: () => Promise<string | null> | string | null;
  pluginVersion?: string;
  compatibility?: RelayCompatibility;
  verifiedPaseoVersions?: readonly string[];
  hostProbe?: RelayCarrierHostProbe;
  compatibilityCache?: RelayCompatibilityCache;
  helloCacheTtlMs?: number;
  now?: () => number;
  timeoutMs?: number;
  peerPluginId?: string;
  log?: (message: string) => void;
  warn?: (message: string) => void;
  onSelfTest?: (observation: SelfTestObservation) => void | Promise<void>;
}

export interface RelayCarrierCallOptions {
  requestId?: string;
  deadlineAt: number;
  mutating: boolean;
  signal?: AbortSignal;
  onServerInfo?: (info: RelayCarrierServerInfo | null) => void;
  onRemoteError?: (error: { code: RelayCarrierErrorCode; executionStarted: boolean }) => void;
}

export interface RelayCarrierHandler {
  (request: RelayCarrierRequest, context?: RelayCarrierHandlerContext): Promise<unknown> | unknown;
}

export interface RelayCarrierHandlerContext {
  deadlineAt: number;
  signal: AbortSignal;
  markExecutionStarted: () => void;
  resetExecutionStarted: () => void;
}

function wireBytes(value: unknown): number {
  let encoded: string;
  try {
    encoded = JSON.stringify(value) ?? "null";
  } catch {
    throw new RelayCarrierError("malformed", "payload is not JSON serializable");
  }
  return new TextEncoder().encode(encoded).byteLength;
}

function assertRequestSize(request: RelayCarrierRequest): void {
  if (wireBytes(request) > RELAY_CARRIER_MAX_REQUEST_BYTES) {
    throw new RelayCarrierError("oversize", "relay carrier request exceeds the size limit", request.requestId);
  }
}

function assertReplySize(reply: RelayCarrierReply): void {
  if (wireBytes(reply) > RELAY_CARRIER_MAX_RESPONSE_BYTES) {
    throw new RelayCarrierError("oversize", "relay carrier response exceeds the size limit");
  }
}

const SAFE_ERROR_MESSAGES: Record<RelayCarrierErrorCode, string> = {
  malformed: "relay carrier reply was unusable",
  oversize: RELAY_CARRIER_OVERSIZE_HINT,
  "version-mismatch": "relay carrier compatibility check failed",
  unavailable: "relay carrier is unavailable",
  timeout: "relay carrier deadline expired",
  "outcome-unknown": "mutation outcome is unknown; reconcile before retrying",
  "handler-error": "relay carrier handler failed",
  "manifest-drift": "target manifest changed; rediscover before calling",
  "unknown-registration": "target registration is unknown or disabled",
};

function safeMessage(code: RelayCarrierErrorCode, causeCode?: RelayCarrierErrorCode): string {
  if (causeCode === "oversize") return RELAY_CARRIER_OVERSIZE_HINT;
  return SAFE_ERROR_MESSAGES[code];
}

export function formatCallerCompatibilityError(reason: string): string {
  return `relay carrier compatibility check failed: ${reason}; see paseo plugin logs cross-daemon`;
}

function versionMismatchError(reason: string, requestId?: string): RelayCarrierError {
  return new RelayCarrierError(
    "version-mismatch",
    formatCallerCompatibilityError(reason),
    requestId,
    undefined,
    false,
    reason,
  );
}

export function relayCarrierErrorReply(
  requestId: string,
  code: RelayCarrierErrorCode,
  message: string,
  executionStarted = false,
  causeCode?: RelayCarrierErrorCode,
): RelayCarrierReply {
  return {
    status: "error",
    protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
    requestId,
    error: { code, message: safeMessage(code, causeCode), executionStarted },
  };
}

export async function handleRelayCarrierRequest(
  input: unknown,
  handler: RelayCarrierHandler | undefined,
  now = Date.now(),
): Promise<RelayCarrierReply> {
  const parsed = relayCarrierRequestSchema.safeParse(input);
  if (!parsed.success) {
    return relayCarrierErrorReply("00000000-0000-4000-8000-000000000000", "malformed", "invalid relay carrier envelope");
  }
  const request = parsed.data;
  if (request.protocolVersion !== RELAY_CARRIER_PROTOCOL_VERSION) {
    return relayCarrierErrorReply(request.requestId, "version-mismatch", "unsupported relay carrier protocol version");
  }
  try {
    assertRequestSize(request);
  } catch (error) {
    const failure = error instanceof RelayCarrierError ? error : new RelayCarrierError("oversize", "request is too large", request.requestId);
    return relayCarrierErrorReply(request.requestId, failure.code, failure.message);
  }
  if (request.deadlineMs <= 0) return relayCarrierErrorReply(request.requestId, "timeout", "relay carrier request deadline expired");
  if (!handler) return relayCarrierErrorReply(request.requestId, "unavailable", "relay carrier operation is unavailable");
  const handlerStartedAt = Date.now();
  const handlerBudget = Math.max(0, request.deadlineMs - Math.max(0, handlerStartedAt - now));
  if (handlerBudget <= 0) return relayCarrierErrorReply(request.requestId, "timeout", "relay carrier request deadline expired");
  const handlerController = new AbortController();
  let handlerExecutionStarted = true;
  const handlerContext: RelayCarrierHandlerContext = {
    deadlineAt: handlerStartedAt + handlerBudget,
    signal: handlerController.signal,
    markExecutionStarted: () => { handlerExecutionStarted = true; },
    resetExecutionStarted: () => { handlerExecutionStarted = false; },
  };
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const handlerPromise = Promise.resolve().then(() => handler(request, handlerContext));
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        handlerController.abort();
        reject(new RelayCarrierError("timeout", "relay carrier request deadline expired", request.requestId, undefined, handlerExecutionStarted));
      }, handlerBudget);
    });
    const payload = await Promise.race([handlerPromise, timeout]);
    const reply = { status: "ok", protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: request.requestId, payload } as const;
    const parsedReply = relayCarrierReplySchema.parse(reply);
    assertReplySize(parsedReply);
    if (Date.now() - now >= request.deadlineMs) {
      return relayCarrierErrorReply(request.requestId, "timeout", "relay carrier request deadline expired", handlerExecutionStarted);
    }
    return parsedReply;
  } catch (error) {
    if (error instanceof RelayCarrierError) return relayCarrierErrorReply(request.requestId, error.code, error.message, error.executionStarted ?? handlerExecutionStarted, error.causeCode);
    return relayCarrierErrorReply(request.requestId, "handler-error", "relay carrier handler failed", handlerExecutionStarted);
  } finally {
    if (timer) clearTimeout(timer);
    handlerController.abort();
  }
}

export function readLocalClientSdkVersion(): string | null {
  return readPackageVersion("@getpaseo/client/internal/daemon-client", "@getpaseo/client", 8);
}

export function readPackageVersionFromEntrypoint(
  entrypoint: string,
  packageName: string,
  maxDepth = 8,
  readManifest: (path: string) => string = (path) => readFileSync(path, "utf8"),
): string | null {
  let current = dirname(entrypoint);
  for (let depth = 0; depth < maxDepth; depth += 1) {
    try {
      const packageJson = JSON.parse(readManifest(join(current, "package.json"))) as { name?: string; version?: string };
      if (packageJson.name === packageName) return typeof packageJson.version === "string" ? packageJson.version : null;
    } catch {
      // A dist entrypoint commonly has no manifest; keep walking to the package root.
    }
    const parent = dirname(current);
    if (parent === current) break;
    current = parent;
  }
  return null;
}

function readPackageVersion(specifier: string, packageName: string, maxDepth: number): string | null {
  try {
    return readPackageVersionFromEntrypoint(resolveHostPackage(specifier), packageName, maxDepth);
  } catch {
    return null;
  }
}

export function readLocalDaemonVersion(): string | null {
  if (typeof process.env.PASEO_DAEMON_VERSION === "string" && process.env.PASEO_DAEMON_VERSION !== "") {
    return process.env.PASEO_DAEMON_VERSION;
  }
  for (const [specifier, packageName] of [
    ["@getpaseo/cli/package.json", "@getpaseo/cli"],
    ["@getpaseo/cli", "@getpaseo/cli"],
    ["@getpaseo/server/daemon-control", "@getpaseo/server"],
  ] as const) {
    const version = readPackageVersion(specifier, packageName, 8);
    if (version !== null) return version;
  }
  return null;
}

const REQUIRED_DAEMON_CLIENT_METHODS = [
  "connect",
  "close",
  "getLastServerInfoMessage",
  "invokePluginRpc",
] as const;

const defaultHostProbeCache = new Map<string, Promise<{ missingExport?: string }>>();

function isMissingModuleError(error: unknown): boolean {
  const code = typeof error === "object" && error !== null ? Reflect.get(error, "code") : undefined;
  return code === "MODULE_NOT_FOUND" || code === "ERR_MODULE_NOT_FOUND";
}

function hasAnyHostPackageInstalled(): boolean {
  for (const specifier of ["@getpaseo/client/package.json", "@getpaseo/server/daemon-control"]) {
    try {
      resolveHostPackage(specifier);
      return true;
    } catch {
      // keep trying
    }
  }
  return false;
}

async function runDefaultHostProbe(): Promise<{ missingExport?: string }> {
  let daemonClientPath: string;
  try {
    daemonClientPath = resolveHostPackage("@getpaseo/client/internal/daemon-client");
  } catch (error) {
    if (isMissingModuleError(error) && !hasAnyHostPackageInstalled()) throw error;
    return { missingExport: "DaemonClient" };
  }
  const clientModule: unknown = await import(pathToFileURL(daemonClientPath).href);
  const DaemonClientCtor = typeof clientModule === "object" && clientModule !== null
    ? Reflect.get(clientModule, "DaemonClient")
    : undefined;
  if (typeof DaemonClientCtor !== "function") return { missingExport: "DaemonClient" };
  const proto: unknown = DaemonClientCtor.prototype;
  for (const method of REQUIRED_DAEMON_CLIENT_METHODS) {
    if (typeof proto !== "object" || proto === null || typeof Reflect.get(proto, method) !== "function") {
      return { missingExport: method };
    }
  }

  let offerPath: string;
  try {
    offerPath = resolveHostPackage("@getpaseo/protocol/connection-offer");
  } catch (error) {
    if (isMissingModuleError(error) && !hasAnyHostPackageInstalled()) throw error;
    return { missingExport: "parseConnectionOfferFromUrl" };
  }
  const offerModule: unknown = await import(pathToFileURL(offerPath).href);
  if (typeof offerModule !== "object" || offerModule === null || typeof Reflect.get(offerModule, "parseConnectionOfferFromUrl") !== "function") {
    return { missingExport: "parseConnectionOfferFromUrl" };
  }

  let endpointPath: string;
  try {
    endpointPath = resolveHostPackage("@getpaseo/protocol/daemon-endpoints");
  } catch (error) {
    if (isMissingModuleError(error) && !hasAnyHostPackageInstalled()) throw error;
    return { missingExport: "buildRelayWebSocketUrl" };
  }
  const endpointModule: unknown = await import(pathToFileURL(endpointPath).href);
  if (typeof endpointModule !== "object" || endpointModule === null || typeof Reflect.get(endpointModule, "buildRelayWebSocketUrl") !== "function") {
    return { missingExport: "buildRelayWebSocketUrl" };
  }

  return {};
}

export function resetLocalHostProbeCache(): void {
  defaultHostProbeCache.clear();
}

async function probeHostApis(customProbe?: RelayCarrierHostProbe): Promise<{ missingExport?: string }> {
  if (customProbe) return customProbe();
  const cacheKey = `${process.argv[1] ?? ""}::${process.cwd()}`;
  let cached = defaultHostProbeCache.get(cacheKey);
  if (!cached) {
    cached = runDefaultHostProbe().catch((error: unknown) => {
      defaultHostProbeCache.delete(cacheKey);
      throw error;
    });
    defaultHostProbeCache.set(cacheKey, cached);
  }
  return cached;
}

export interface LocalCompatibilityResult {
  version: string;
  warnUnverified: boolean;
}

export async function assertLocalRelayCarrierCompatibility(
  options: Pick<RelayCarrierOptions, "daemonVersion" | "resolveDaemonVersion" | "compatibility" | "verifiedPaseoVersions" | "hostProbe"> = {},
  requestId?: string,
): Promise<LocalCompatibilityResult> {
  const compatibility = effectiveCompatibility(options);
  const resolvedDaemonVersion = options.daemonVersion !== undefined
    ? options.daemonVersion
    : options.resolveDaemonVersion
      ? await options.resolveDaemonVersion()
      : readLocalDaemonVersion();
  const evaluation = evaluatePaseoVersion(resolvedDaemonVersion, "this daemon", compatibility);
  const probe = await probeHostApis(options.hostProbe);
  if (probe.missingExport) {
    const versionLabel = typeof resolvedDaemonVersion === "string" && parseSemver(resolvedDaemonVersion) !== null
      ? resolvedDaemonVersion
      : "unknown";
    throw versionMismatchError(`this daemon's Paseo ${versionLabel} lacks ${probe.missingExport}`, requestId);
  }
  if (!evaluation.ok) {
    throw versionMismatchError(evaluation.reason, requestId);
  }
  return { version: evaluation.version, warnUnverified: evaluation.warnUnverified };
}

function effectiveCompatibility(options: Pick<RelayCarrierOptions, "compatibility" | "verifiedPaseoVersions">): RelayCompatibility {
  const base = options.compatibility ?? RELAY_COMPATIBILITY;
  if (!options.verifiedPaseoVersions) return base;
  return { ...base, verifiedPaseoVersions: [...options.verifiedPaseoVersions] };
}

function compatibilitySessionKeys(peer: Peer, peerVersion: string, localVersion: string, pluginVersion: string) {
  return {
    passKey: JSON.stringify([peer.serverId, peerVersion, localVersion, pluginVersion, peer.link]),
    failKey: JSON.stringify([peer.serverId, peerVersion, localVersion, pluginVersion]),
    sessionKey: JSON.stringify([peer.serverId, peerVersion, localVersion, peer.link]),
  };
}

interface HelloEvaluationInput {
  peer: Peer;
  peerVersion: string;
  serverInfo: RelayCarrierServerInfo | null;
  nonce: string;
  compatibility: RelayCompatibility;
  rawReply?: unknown;
  clientError?: unknown;
  remoteError?: { code: RelayCarrierErrorCode; executionStarted: boolean };
}

function evaluateHelloOutcome({
  peer,
  peerVersion,
  serverInfo,
  nonce,
  compatibility,
  rawReply,
  clientError,
  remoteError,
}: HelloEvaluationInput): SelfTestPeerResult {
  if (remoteError) {
    if (remoteError.code === "unavailable" && remoteError.executionStarted === false) {
      if (serverInfo?.serverId !== undefined && serverInfo.serverId !== peer.serverId) {
        return {
          result: "fail",
          paseo: peerVersion,
          protocol: null,
          reason: `relay self-test with ${peer.name} (Paseo ${peerVersion}) failed: reply came from ${serverInfo.serverId} instead of ${peer.serverId}`,
        };
      }
      if (compatibility.verifiedPaseoVersions.includes(peerVersion)) {
        return {
          result: "pass-legacy",
          paseo: peerVersion,
          protocol: null,
          reason: `peer ${peer.name} runs an older cross-daemon without ${RELAY_CARRIER_HELLO_OPERATION} on verified Paseo ${peerVersion}`,
        };
      }
      return {
        result: "fail",
        paseo: peerVersion,
        protocol: null,
        reason: `peer ${peer.name} runs an older cross-daemon without the self-test, and Paseo ${peerVersion} is not verified for it; update cross-daemon on ${peer.name}`,
      };
    }
    if (remoteError.code === "timeout" || remoteError.code === "unavailable") {
      const msg = clientError instanceof Error ? clientError.message : safeMessage(remoteError.code);
      return { result: "unreachable", paseo: peerVersion, protocol: null, reason: msg };
    }
    if (remoteError.code === "version-mismatch") {
      return {
        result: "fail",
        paseo: peerVersion,
        protocol: null,
        reason: `peer ${peer.name} (Paseo ${peerVersion}) failed compatibility check`,
      };
    }
    const msg = clientError instanceof Error ? clientError.message : safeMessage(remoteError.code);
    return { result: "fail", paseo: peerVersion, protocol: null, reason: msg };
  }

  if (clientError !== undefined) {
    if (clientError instanceof RelayCarrierError && (clientError.code === "version-mismatch" || clientError.code === "malformed" || clientError.code === "oversize")) {
      const reason = clientError.code === "oversize"
        ? `relay self-test with ${peer.name} (Paseo ${peerVersion}) failed: reply was not a valid hello`
        : clientError.reason ?? clientError.message;
      return { result: "fail", paseo: peerVersion, protocol: null, reason };
    }
    const msg = clientError instanceof Error ? clientError.message : String(clientError);
    return { result: "unreachable", paseo: peerVersion, protocol: null, reason: msg };
  }

  const parsed = relayCarrierHelloReplySchema.safeParse(rawReply);
  if (!parsed.success) {
    return {
      result: "fail",
      paseo: peerVersion,
      protocol: null,
      reason: `relay self-test with ${peer.name} (Paseo ${peerVersion}) failed: reply was not a valid hello`,
    };
  }
  const reply = parsed.data;
  const reportedPaseo = reply.paseo || peerVersion;
  if (reply.nonce !== nonce) {
    return {
      result: "fail",
      paseo: reportedPaseo,
      protocol: reply.protocol,
      reason: `relay self-test with ${peer.name} (Paseo ${reportedPaseo}) failed: nonce did not match`,
    };
  }
  if (reply.serverId !== peer.serverId || (serverInfo?.serverId !== undefined && reply.serverId !== serverInfo.serverId)) {
    const expectedId = serverInfo?.serverId !== undefined && serverInfo.serverId !== peer.serverId
      ? `${peer.serverId}/${serverInfo.serverId}`
      : peer.serverId;
    return {
      result: "fail",
      paseo: reportedPaseo,
      protocol: reply.protocol,
      reason: `relay self-test with ${peer.name} (Paseo ${reportedPaseo}) failed: reply came from ${reply.serverId} instead of ${expectedId}`,
    };
  }
  if (!hasCarrierProtocolOverlap(reply.protocol, compatibility.carrierProtocol)) {
    return {
      result: "fail",
      paseo: reportedPaseo,
      protocol: reply.protocol,
      reason: `relay self-test with ${peer.name} (Paseo ${reportedPaseo}) failed: no shared carrier protocol (peer ${reply.protocol.min}-${reply.protocol.max}, this daemon ${compatibility.carrierProtocol.min}-${compatibility.carrierProtocol.max})`,
    };
  }
  return {
    result: "pass",
    paseo: reportedPaseo,
    protocol: reply.protocol,
    reply,
  };
}

export function formatLocalUnverifiedWarning(version: string, verifiedPaseoVersions: readonly string[]): string {
  return `cross-daemon: Paseo ${version} on this daemon is not on the verified list (${verifiedPaseoVersions.join(", ")}); self-test passed, continuing`;
}

export function formatPeerUnverifiedWarning(peerName: string, version: string, verifiedPaseoVersions: readonly string[]): string {
  return `cross-daemon: Paseo ${version} on peer ${peerName} is not on the verified list (${verifiedPaseoVersions.join(", ")}); self-test passed, continuing`;
}

export function createRelayCarrier(options: RelayCarrierOptions = {}) {
  const clientFactory = options.clientFactory ?? defaultClientFactory;
  const timeoutMs = Math.min(Math.max(0, options.timeoutMs ?? 30_000), RELAY_CARRIER_MAX_DEADLINE_MS);
  const peerPluginId = options.peerPluginId ?? "cross-daemon";
  const pluginVersion = options.pluginVersion ?? CROSS_DAEMON_PLUGIN_VERSION;
  const compatibility = effectiveCompatibility(options);
  const cache = options.compatibilityCache ?? createRelayCompatibilityCache(options.helloCacheTtlMs);
  const now = options.now ?? (() => Date.now());
  const log = options.log ?? ((message) => {
    if (message.startsWith("cross-daemon: ")) console.warn(message);
    else console.error(`cross-daemon: ${message}`);
  });
  const warn = options.warn ?? ((message) => {
    if (options.log) options.log(message);
    else console.warn(message);
  });

  const notifySelfTest = async (observation: SelfTestObservation): Promise<void> => {
    if (!options.onSelfTest) return;
    await Promise.resolve().then(() => options.onSelfTest!(observation)).catch(() => {});
  };

  const localObservationFromCheck = (localCheck: LocalCompatibilityResult, compat: RelayCompatibility): SelfTestLocalObservation => ({
    version: localCheck.version,
    probe: "ok",
    ...(localCheck.warnUnverified
      ? { warnUnverified: true, warning: formatLocalUnverifiedWarning(localCheck.version, compat.verifiedPaseoVersions) }
      : {}),
  });

  const emitWarnOnce = (sessionKey: string, peerServerId: string, message: string) => {
    if (cache.hasWarned(sessionKey)) return;
    cache.markWarned(sessionKey, peerServerId);
    warn(message);
  };

  const emitSessionWarnings = (
    peer: Peer,
    peerVersion: string,
    peerWarnUnverified: boolean,
    localCheck: LocalCompatibilityResult,
    isLegacy: boolean,
    sessionKey: string,
  ) => {
    if (isLegacy) {
      emitWarnOnce(
        `legacy:${sessionKey}`,
        peer.serverId,
        `cross-daemon: peer ${peer.name} runs an older cross-daemon without ${RELAY_CARRIER_HELLO_OPERATION} on verified Paseo ${peerVersion}; continuing`,
      );
    }
    if (peerWarnUnverified) {
      emitWarnOnce(
        `peer:${sessionKey}`,
        peer.serverId,
        formatPeerUnverifiedWarning(peer.name, peerVersion, compatibility.verifiedPaseoVersions),
      );
    }
    if (localCheck.warnUnverified) {
      emitWarnOnce(
        `local:${localCheck.version}`,
        "",
        formatLocalUnverifiedWarning(localCheck.version, compatibility.verifiedPaseoVersions),
      );
    }
  };

  const checkPeerServerInfo = (
    peer: Peer,
    serverInfo: RelayCarrierServerInfo | null,
    requestId: string,
  ): { version: string; warnUnverified: boolean } => {
    const peerVersionCheck = evaluatePaseoVersion(serverInfo?.version ?? null, { peerName: peer.name }, compatibility);
    if (!peerVersionCheck.ok) {
      throw versionMismatchError(peerVersionCheck.reason, requestId);
    }
    if (serverInfo?.features?.plugins !== true) {
      throw versionMismatchError(`peer ${peer.name} does not offer plugin RPC (Paseo ${peerVersionCheck.version})`, requestId);
    }
    if (serverInfo?.serverId !== undefined && serverInfo.serverId !== peer.serverId) {
      throw versionMismatchError(
        `relay self-test with ${peer.name} (Paseo ${peerVersionCheck.version}) failed: reply came from ${serverInfo.serverId} instead of ${peer.serverId}`,
        requestId,
      );
    }
    return { version: peerVersionCheck.version, warnUnverified: peerVersionCheck.warnUnverified };
  };

  const call = async (peer: Peer, operation: string, payload: unknown, callOptions: RelayCarrierCallOptions): Promise<unknown> => {
    const requestId = callOptions.requestId ?? randomUUID();
    let client: RelayCarrierClient | undefined;
    let dispatched = false;
    let effectiveDeadlineAt = Math.min(callOptions.deadlineAt, now() + timeoutMs);
    const remaining = () => effectiveDeadlineAt - now();
    const expiredError = () => new RelayCarrierError(
      callOptions.mutating && dispatched ? "outcome-unknown" : "timeout",
      safeMessage(callOptions.mutating && dispatched ? "outcome-unknown" : "timeout"),
      requestId,
      callOptions.mutating && dispatched ? "timeout" : undefined,
      dispatched,
    );
    const cancelledError = () => new RelayCarrierError("unavailable", safeMessage("unavailable"), requestId, undefined, dispatched);
    const ensureNotAborted = (executionStarted: boolean) => {
      if (callOptions.signal?.aborted) throw new RelayCarrierError("unavailable", safeMessage("unavailable"), requestId, undefined, executionStarted);
    };
    const awaitWithinDeadline = async <T>(promise: Promise<T>, budget: number): Promise<T> => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      let onAbort: (() => void) | undefined;
      const timeout = new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(expiredError()), budget);
      });
      const cancelled = callOptions.signal
        ? new Promise<never>((_, reject) => {
            onAbort = () => reject(cancelledError());
            if (callOptions.signal!.aborted) onAbort();
            else callOptions.signal!.addEventListener("abort", onAbort, { once: true });
          })
        : undefined;
      try {
        return await Promise.race(cancelled ? [promise, timeout, cancelled] : [promise, timeout]);
      } finally {
        if (timer) clearTimeout(timer);
        if (onAbort) callOptions.signal?.removeEventListener("abort", onAbort);
      }
    };
    const dispatchRpc = async (
      connectedClient: RelayCarrierClient,
      rpcRequestId: string,
      rpcOperation: string,
      rpcMutating: boolean,
      rpcPayload: unknown,
    ): Promise<
      | { ok: true; payload: unknown }
      | { ok: false; error: RelayCarrierError; remoteError?: { code: RelayCarrierErrorCode; executionStarted: boolean } }
    > => {
      const dispatchBudget = remaining();
      if (dispatchBudget <= 0) return { ok: false, error: expiredError() };
      const envelope: RelayCarrierRequest = {
        protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
        requestId: rpcRequestId,
        operation: rpcOperation,
        deadlineMs: Math.min(dispatchBudget, RELAY_CARRIER_MAX_DEADLINE_MS),
        mutating: rpcMutating,
        payload: rpcPayload,
      };
      assertRequestSize(envelope);
      ensureNotAborted(false);
      if (remaining() <= 0) return { ok: false, error: expiredError() };
      if (rpcOperation === operation && rpcMutating === callOptions.mutating) dispatched = true;
      const replyPromise = connectedClient.invokePluginRpc(peerPluginId, "cross-daemon.relay", envelope);
      const responseBudget = remaining();
      if (responseBudget <= 0) return { ok: false, error: expiredError() };
      const raw = await awaitWithinDeadline(replyPromise, responseBudget);
      ensureNotAborted(dispatched);
      if (remaining() <= 0) return { ok: false, error: expiredError() };
      const reply = relayCarrierReplySchema.safeParse(raw);
      if (!reply.success || reply.data.requestId !== rpcRequestId) {
        return { ok: false, error: new RelayCarrierError("malformed", safeMessage("malformed"), rpcRequestId, undefined, dispatched) };
      }
      assertReplySize(reply.data);
      if (reply.data.status === "error") {
        const remoteError = {
          code: reply.data.error.code,
          executionStarted: reply.data.error.executionStarted,
        };
        if (rpcOperation === operation) callOptions.onRemoteError?.(remoteError);
        const oversizeOutcome = reply.data.error.code === "outcome-unknown" && reply.data.error.message === RELAY_CARRIER_OVERSIZE_HINT;
        return {
          ok: false,
          remoteError,
          error: new RelayCarrierError(
            reply.data.error.code,
            oversizeOutcome ? RELAY_CARRIER_OVERSIZE_HINT : safeMessage(reply.data.error.code),
            rpcRequestId,
            oversizeOutcome ? "oversize" : reply.data.error.executionStarted ? reply.data.error.code : undefined,
            reply.data.error.executionStarted,
          ),
        };
      }
      if (remaining() <= 0) return { ok: false, error: expiredError() };
      return { ok: true, payload: reply.data.payload };
    };

    try {
      ensureNotAborted(false);
      if (remaining() <= 0) throw new RelayCarrierError("timeout", safeMessage("timeout"), requestId);
      const localCheck = await assertLocalRelayCarrierCompatibility(options, requestId);
      // Anchor the per-call timeout after the one-time process host probe so cold module resolution
      // does not consume the first call's wire deadline.
      effectiveDeadlineAt = Math.min(callOptions.deadlineAt, now() + timeoutMs);
      if (remaining() <= 0) throw new RelayCarrierError("timeout", safeMessage("timeout"), requestId);
      ensureNotAborted(false);
      const connection = await peerConnectionConfig(peer);
      ensureNotAborted(false);
      const setupBudget = remaining();
      if (setupBudget <= 0) throw expiredError();
      client = clientFactory.create({
        ...connection,
        clientId: `cross-daemon-carrier-${randomUUID()}`,
        clientType: "cli",
        password: peer.password,
        connectTimeoutMs: setupBudget,
        reconnect: { enabled: false },
        // Paseo's Node daemon has a WebSocket implementation, but the plugin
        // test/runtime process does not necessarily install one globally.
        webSocketFactory: nodeWebSocketFactory,
      });
      await awaitWithinDeadline(client.connect(), setupBudget);
      ensureNotAborted(false);
      if (remaining() <= 0) throw expiredError();
      const serverInfo = client.getLastServerInfoMessage();
      callOptions.onServerInfo?.(serverInfo);
      let peerInfoCheck: { version: string; warnUnverified: boolean };
      try {
        peerInfoCheck = checkPeerServerInfo(peer, serverInfo, requestId);
      } catch (error) {
        if (operation !== RELAY_CARRIER_HELLO_OPERATION && error instanceof RelayCarrierError && error.code === "version-mismatch") {
          void notifySelfTest({
            peer,
            outcome: {
              result: "fail",
              paseo: serverInfo?.version ?? null,
              protocol: null,
              reason: error.reason ?? error.message,
            },
            local: localObservationFromCheck(localCheck, compatibility),
            checkedAt: new Date(now()).toISOString(),
          });
        }
        throw error;
      }

      if (operation !== RELAY_CARRIER_HELLO_OPERATION) {
        const { passKey, failKey, sessionKey } = compatibilitySessionKeys(peer, peerInfoCheck.version, localCheck.version, pluginVersion);
        const cachedFail = cache.getFail(failKey);
        if (cachedFail !== null) {
          throw versionMismatchError(cachedFail, requestId);
        }
        if (!cache.getPass(passKey, now())) {
          const helloNonce = randomBytes(16).toString("hex");
          const helloRequestId = randomUUID();
          let helloOutcome: SelfTestPeerResult;
          try {
            const helloRpc = await dispatchRpc(
              client,
              helloRequestId,
              RELAY_CARRIER_HELLO_OPERATION,
              false,
              { nonce: helloNonce, protocol: compatibility.carrierProtocol },
            );
            helloOutcome = helloRpc.ok
              ? evaluateHelloOutcome({
                  peer,
                  peerVersion: peerInfoCheck.version,
                  serverInfo,
                  nonce: helloNonce,
                  compatibility,
                  rawReply: helloRpc.payload,
                })
              : evaluateHelloOutcome({
                  peer,
                  peerVersion: peerInfoCheck.version,
                  serverInfo,
                  nonce: helloNonce,
                  compatibility,
                  clientError: helloRpc.error,
                  remoteError: helloRpc.remoteError,
                });
          } catch (helloError) {
            helloOutcome = evaluateHelloOutcome({
              peer,
              peerVersion: peerInfoCheck.version,
              serverInfo,
              nonce: helloNonce,
              compatibility,
              clientError: helloError,
            });
          }
          if (helloOutcome.result === "pass" && peerInfoCheck.warnUnverified) {
            helloOutcome = {
              ...helloOutcome,
              warnUnverified: true,
              warning: formatPeerUnverifiedWarning(peer.name, peerInfoCheck.version, compatibility.verifiedPaseoVersions),
            };
          }
          void notifySelfTest({
            peer,
            outcome: helloOutcome,
            local: localObservationFromCheck(localCheck, compatibility),
            checkedAt: new Date(now()).toISOString(),
          });
          if (helloOutcome.result === "fail") {
            const reason = helloOutcome.reason ?? "relay self-test failed";
            cache.setFail(failKey, peer.serverId, reason);
            throw versionMismatchError(reason, requestId);
          }
          if (helloOutcome.result === "unreachable") {
            cache.invalidatePeer(peer.serverId);
            throw new RelayCarrierError(
              helloOutcome.reason === safeMessage("timeout") ? "timeout" : "unavailable",
              helloOutcome.reason ?? safeMessage("unavailable"),
              requestId,
              undefined,
              false,
            );
          }
          cache.clearFail(failKey);
          cache.setPass(passKey, peer.serverId, now());
          emitSessionWarnings(
            peer,
            peerInfoCheck.version,
            peerInfoCheck.warnUnverified,
            localCheck,
            helloOutcome.result === "pass-legacy",
            sessionKey,
          );
        }
      }

      ensureNotAborted(false);
      const rpcResult = await dispatchRpc(client, requestId, operation, callOptions.mutating, payload);
      if (!rpcResult.ok) throw rpcResult.error;
      return rpcResult.payload;
    } catch (error) {
      const failure = error instanceof RelayCarrierError ? error : new RelayCarrierError("unavailable", safeMessage("unavailable"), requestId);
      const provenPreDispatch = failure.executionStarted === false;
      const causeCode = failure.causeCode ?? failure.code;
      if (failure.code === "unavailable" || failure.code === "timeout" || causeCode === "unavailable" || causeCode === "timeout") {
        cache.invalidatePeer(peer.serverId);
      }
      const isCallerCompatibility = failure.code === "version-mismatch" && provenPreDispatch && typeof failure.reason === "string";
      const finalFailure = callOptions.mutating && dispatched && !provenPreDispatch
        ? new RelayCarrierError("outcome-unknown", causeCode === "oversize" ? RELAY_CARRIER_OVERSIZE_HINT : safeMessage("outcome-unknown"), requestId, causeCode, true)
        : new RelayCarrierError(
            failure.code,
            isCallerCompatibility ? failure.message : safeMessage(failure.code),
            requestId,
            failure.causeCode,
            failure.executionStarted ?? dispatched,
            failure.reason,
          );
      log(isCallerCompatibility ? `${finalFailure.message} (request ${requestId})` : `${finalFailure.code} request ${requestId}`);
      throw finalFailure;
    } finally {
      await client?.close().catch(() => {});
    }
  };

  const selfTest = async (peer: Peer, selfTestOptions: SelfTestPeerOptions = {}): Promise<SelfTestPeerResult> => {
    const nonce = randomBytes(16).toString("hex");
    const deadlineMs = Math.min(Math.max(0, selfTestOptions.deadlineMs ?? compatibility.selfTest.deadlineMs), RELAY_CARRIER_MAX_DEADLINE_MS);
    const localCompatibility = selfTestOptions.verifiedPaseoVersions
      ? { ...compatibility, verifiedPaseoVersions: [...selfTestOptions.verifiedPaseoVersions] }
      : compatibility;
    const observation: {
      serverInfo: RelayCarrierServerInfo | null;
      remoteError?: { code: RelayCarrierErrorCode; executionStarted: boolean };
    } = { serverInfo: null };
    let localCheck: LocalCompatibilityResult | undefined;

    const recordOutcome = async (outcome: SelfTestPeerResult, local: SelfTestLocalObservation) => {
      if (selfTestOptions.skipStatusUpdate) return;
      await notifySelfTest({
        peer,
        outcome,
        local,
        checkedAt: new Date(now()).toISOString(),
      });
    };

    try {
      localCheck = await assertLocalRelayCarrierCompatibility({ ...options, ...selfTestOptions, compatibility: localCompatibility });
      const rawReply = await call(
        peer,
        RELAY_CARRIER_HELLO_OPERATION,
        { nonce, protocol: localCompatibility.carrierProtocol },
        {
          deadlineAt: now() + deadlineMs,
          mutating: false,
          signal: selfTestOptions.signal,
          onServerInfo: (info) => { observation.serverInfo = info; },
          onRemoteError: (err) => { observation.remoteError = err; },
        },
      );
      const { serverInfo } = observation;
      const peerVersion = serverInfo?.version ?? "unknown";
      let outcome = evaluateHelloOutcome({
        peer,
        peerVersion,
        serverInfo,
        nonce,
        compatibility: localCompatibility,
        rawReply,
      });
      if (outcome.result === "pass") {
        const peerEval = evaluatePaseoVersion(peerVersion, { peerName: peer.name }, localCompatibility);
        const peerWarnUnverified = peerEval.ok && peerEval.warnUnverified;
        if (peerWarnUnverified) {
          outcome = {
            ...outcome,
            warnUnverified: true,
            warning: formatPeerUnverifiedWarning(peer.name, peerVersion, localCompatibility.verifiedPaseoVersions),
          };
        }
        const { passKey, failKey, sessionKey } = compatibilitySessionKeys(peer, peerVersion, localCheck.version, pluginVersion);
        cache.clearFail(failKey);
        cache.setPass(passKey, peer.serverId, now());
        emitSessionWarnings(
          peer,
          peerVersion,
          peerWarnUnverified,
          localCheck,
          false,
          sessionKey,
        );
      } else if (outcome.result === "fail" && serverInfo?.version && parseSemver(serverInfo.version) !== null) {
        const { failKey } = compatibilitySessionKeys(peer, serverInfo.version, localCheck.version, pluginVersion);
        cache.setFail(failKey, peer.serverId, outcome.reason ?? "relay self-test failed");
      }
      await recordOutcome(outcome, localObservationFromCheck(localCheck, localCompatibility));
      return outcome;
    } catch (error) {
      const { serverInfo, remoteError } = observation;
      const peerPaseo = serverInfo?.version ?? null;
      const resolvedLocalVersion = localCheck?.version ?? (
        options.daemonVersion !== undefined
          ? options.daemonVersion
          : options.resolveDaemonVersion
            ? await Promise.resolve(options.resolveDaemonVersion()).catch(() => null)
            : readLocalDaemonVersion()
      );
      const localObservation: SelfTestLocalObservation = localCheck
        ? localObservationFromCheck(localCheck, localCompatibility)
        : {
            version: resolvedLocalVersion,
            probe: "fail",
            reason: error instanceof RelayCarrierError ? (error.reason ?? error.message) : (error instanceof Error ? error.message : String(error)),
          };
      if (remoteError) {
        const outcome = evaluateHelloOutcome({
          peer,
          peerVersion: peerPaseo ?? "unknown",
          serverInfo,
          nonce,
          compatibility: localCompatibility,
          clientError: error,
          remoteError,
        });
        if (outcome.result === "pass-legacy" && peerPaseo !== null) {
          const localVersion = resolvedLocalVersion ?? "unknown";
          if (parseSemver(localVersion) !== null) {
            const localEval = evaluatePaseoVersion(localVersion, "this daemon", localCompatibility);
            const { passKey, failKey, sessionKey } = compatibilitySessionKeys(peer, peerPaseo, localVersion, pluginVersion);
            cache.clearFail(failKey);
            cache.setPass(passKey, peer.serverId, now());
            if (localEval.ok) {
              emitSessionWarnings(peer, peerPaseo, false, { version: localEval.version, warnUnverified: localEval.warnUnverified }, true, sessionKey);
            }
          }
        } else if (outcome.result === "fail" && peerPaseo !== null && parseSemver(peerPaseo) !== null) {
          const localVersion = resolvedLocalVersion ?? "unknown";
          if (parseSemver(localVersion) !== null) {
            const { failKey } = compatibilitySessionKeys(peer, peerPaseo, localVersion, pluginVersion);
            cache.setFail(failKey, peer.serverId, outcome.reason ?? "relay self-test failed");
          }
        } else if (outcome.result === "unreachable") {
          cache.invalidatePeer(peer.serverId);
        }
        await recordOutcome(outcome, localObservation);
        return outcome;
      }
      if (error instanceof RelayCarrierError && (error.code === "version-mismatch" || error.code === "malformed" || error.code === "oversize")) {
        const reason = error.code === "oversize"
          ? `relay self-test with ${peer.name} (Paseo ${peerPaseo ?? "unknown"}) failed: reply was not a valid hello`
          : error.reason ?? error.message;
        if (localCheck && peerPaseo !== null && parseSemver(peerPaseo) !== null) {
          const { failKey } = compatibilitySessionKeys(peer, peerPaseo, localCheck.version, pluginVersion);
          cache.setFail(failKey, peer.serverId, reason);
        }
        const outcome: SelfTestPeerResult = { result: "fail", paseo: peerPaseo, protocol: null, reason };
        await recordOutcome(outcome, localObservation);
        return outcome;
      }
      cache.invalidatePeer(peer.serverId);
      const errorMessage = error instanceof Error ? error.message : String(error);
      const outcome: SelfTestPeerResult = { result: "unreachable", paseo: peerPaseo, protocol: null, reason: errorMessage };
      await recordOutcome(outcome, localObservation);
      return outcome;
    }
  };

  return {
    call,
    selfTest,
    invalidatePeer(peerServerId: string) {
      cache.invalidatePeer(peerServerId);
    },
    clearCache() {
      cache.clear();
    },
  };
}

async function peerConnectionConfig(peer: Peer): Promise<Pick<DaemonClientConfig, "url" | "e2ee">> {
  const offer = await parseHostConnectionOffer(peer.link);
  if (!offer) return { url: peer.link };
  return {
    url: await buildHostRelayWebSocketUrl({
      endpoint: offer.relay.endpoint,
      useTls: offer.relay.useTls !== false,
      serverId: offer.serverId,
      role: "client",
    }),
    e2ee: { enabled: true, daemonPublicKeyB64: offer.daemonPublicKeyB64 },
  };
}

export type SelfTestClassification = "pass" | "pass-legacy" | "fail" | "unreachable";

export interface SelfTestPeerResult {
  result: SelfTestClassification;
  paseo: string | null;
  protocol: RelayCarrierProtocolRange | null;
  reason?: string;
  reply?: RelayCarrierHelloReply;
  warnUnverified?: boolean;
  warning?: string;
}

export interface SelfTestLocalObservation {
  version: string | null;
  probe: "ok" | "fail";
  reason?: string;
  warnUnverified?: boolean;
  warning?: string;
}

export interface SelfTestObservation {
  peer: Peer;
  outcome: SelfTestPeerResult;
  local: SelfTestLocalObservation;
  checkedAt: string;
}

export interface SelfTestPeerOptions extends RelayCarrierOptions {
  deadlineMs?: number;
  signal?: AbortSignal;
  verifiedPaseoVersions?: readonly string[];
  skipStatusUpdate?: boolean;
}

export async function selfTestPeer(peer: Peer, options: SelfTestPeerOptions = {}): Promise<SelfTestPeerResult> {
  return createRelayCarrier({ ...options, timeoutMs: options.timeoutMs ?? options.deadlineMs }).selfTest(peer, options);
}

