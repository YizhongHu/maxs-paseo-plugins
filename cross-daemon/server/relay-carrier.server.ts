import { randomBytes, randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { buildHostRelayWebSocketUrl, importHostPackage, parseHostConnectionOffer, resolveHostPackage } from "./host-runtime.server";
import {
  hasCarrierProtocolOverlap,
  RELAY_CARRIER_CLIENT_VERSION,
  RELAY_CARRIER_DAEMON_VERSION,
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
  ) {
    super(message);
    this.name = "RelayCarrierError";
  }
}

export interface RelayCarrierClient {
  connect(): Promise<void>;
  close(): Promise<void>;
  getLastServerInfoMessage(): { version?: string | null; serverId?: string } | null;
  invokePluginRpc(pluginId: string, method: string, input: unknown): Promise<unknown>;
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

export function createHostDaemonClient(config: DaemonClientConfigSource, load: DaemonClientLoader = loadDaemonClient): RelayCarrierClient {
  let client: RelayCarrierClient | undefined;
  let closeRequested = false;
  return {
    async connect() {
      // The host SDK is loaded here, per call. A missing host SDK must fail this
      // carrier call, not prevent the rest of cross-daemon from loading.
      const resolved = typeof config === "function" ? await config() : config;
      const { DaemonClient } = await load();
      const created = new DaemonClient({ ...resolved, webSocketFactory: nodeWebSocketFactory });
      client = created;
      if (closeRequested) {
        await created.close();
        return;
      }
      await client.connect();
      if (closeRequested) await client.close();
    },
    async close() {
      closeRequested = true;
      await client?.close();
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

export interface RelayCarrierOptions {
  clientFactory?: RelayCarrierClientFactory;
  clientSdkVersion?: string | null;
  daemonVersion?: string | null;
  timeoutMs?: number;
  peerPluginId?: string;
  log?: (message: string) => void;
}

export interface RelayCarrierServerInfo {
  version?: string | null;
  serverId?: string;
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
  "version-mismatch": "relay carrier version preflight failed",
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
  for (const [specifier, packageName] of [["@getpaseo/cli", "@getpaseo/cli"], ["@getpaseo/server/daemon-control", "@getpaseo/server"]] as const) {
    const version = readPackageVersion(specifier, packageName, 8);
    if (version !== null) return version;
  }
  return null;
}

export function assertLocalRelayCarrierVersion(options: Pick<RelayCarrierOptions, "clientSdkVersion" | "daemonVersion"> = {}): void {
  const clientVersion = options.clientSdkVersion === undefined ? readLocalClientSdkVersion() : options.clientSdkVersion;
  const daemonVersion = options.daemonVersion === undefined ? readLocalDaemonVersion() : options.daemonVersion;
  if (clientVersion !== RELAY_CARRIER_CLIENT_VERSION) {
    throw new RelayCarrierError("version-mismatch", `relay carrier requires @getpaseo/client ${RELAY_CARRIER_CLIENT_VERSION}; found ${clientVersion ?? "unknown"}`);
  }
  if (daemonVersion !== RELAY_CARRIER_DAEMON_VERSION) {
    throw new RelayCarrierError("version-mismatch", `relay carrier requires Paseo daemon ${RELAY_CARRIER_DAEMON_VERSION}; found ${daemonVersion ?? "unknown"}`);
  }
}

export function createRelayCarrier(options: RelayCarrierOptions = {}) {
  const clientFactory = options.clientFactory ?? defaultClientFactory;
  const timeoutMs = Math.min(Math.max(0, options.timeoutMs ?? 30_000), RELAY_CARRIER_MAX_DEADLINE_MS);
  const peerPluginId = options.peerPluginId ?? "cross-daemon";
  const log = options.log ?? ((message) => console.error(`cross-daemon: ${message}`));

  return {
    async call(peer: Peer, operation: string, payload: unknown, callOptions: RelayCarrierCallOptions): Promise<unknown> {
      assertLocalRelayCarrierVersion(options);
      const requestId = callOptions.requestId ?? randomUUID();
      const effectiveDeadlineAt = Math.min(callOptions.deadlineAt, Date.now() + timeoutMs);
      const remaining = () => effectiveDeadlineAt - Date.now();
      const initialBudget = remaining();
      if (initialBudget <= 0) throw new RelayCarrierError("timeout", safeMessage("timeout"), requestId);
      let client: RelayCarrierClient | undefined;
      let dispatched = false;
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
      try {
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
        const beforeDispatch = remaining();
        if (beforeDispatch <= 0) throw expiredError();
        const serverInfo = client.getLastServerInfoMessage();
        callOptions.onServerInfo?.(serverInfo);
        const peerVersion = serverInfo?.version ?? null;
        if (peerVersion !== RELAY_CARRIER_DAEMON_VERSION) {
          throw new RelayCarrierError("version-mismatch", safeMessage("version-mismatch"), requestId);
        }
        ensureNotAborted(false);
        const dispatchBudget = remaining();
        if (dispatchBudget <= 0) throw expiredError();
        const request: RelayCarrierRequest = {
          protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
          requestId,
          operation,
          deadlineMs: Math.min(dispatchBudget, RELAY_CARRIER_MAX_DEADLINE_MS),
          mutating: callOptions.mutating,
          payload,
        };
        assertRequestSize(request);
        ensureNotAborted(false);
        if (remaining() <= 0) throw expiredError();
        dispatched = true;
        const replyPromise = client.invokePluginRpc(peerPluginId, "cross-daemon.relay", request);
        const responseBudget = remaining();
        if (responseBudget <= 0) throw expiredError();
        const raw = await awaitWithinDeadline(replyPromise, responseBudget);
        ensureNotAborted(true);
        if (remaining() <= 0) throw expiredError();
        const reply = relayCarrierReplySchema.safeParse(raw);
        if (!reply.success || reply.data.requestId !== requestId) throw new RelayCarrierError("malformed", safeMessage("malformed"), requestId);
        assertReplySize(reply.data);
        // Once a complete, valid reply is in hand, preserve that real result even if
        // cancellation is observed immediately afterwards. Before this point, a
        // dispatched mutation remains outcome-unknown.
        if (reply.data.status === "error") {
          callOptions.onRemoteError?.({
            code: reply.data.error.code,
            executionStarted: reply.data.error.executionStarted,
          });
          const oversizeOutcome = reply.data.error.code === "outcome-unknown" && reply.data.error.message === RELAY_CARRIER_OVERSIZE_HINT;
          throw new RelayCarrierError(
            reply.data.error.code,
            oversizeOutcome ? RELAY_CARRIER_OVERSIZE_HINT : safeMessage(reply.data.error.code),
            requestId,
            oversizeOutcome ? "oversize" : reply.data.error.executionStarted ? reply.data.error.code : undefined,
            reply.data.error.executionStarted,
          );
        }
        if (remaining() <= 0) throw expiredError();
        return reply.data.payload;
      } catch (error) {
        const failure = error instanceof RelayCarrierError ? error : new RelayCarrierError("unavailable", safeMessage("unavailable"), requestId);
        const provenPreDispatch = failure.executionStarted === false;
        const causeCode = failure.causeCode ?? failure.code;
        const finalFailure = callOptions.mutating && dispatched && !provenPreDispatch
          ? new RelayCarrierError("outcome-unknown", causeCode === "oversize" ? RELAY_CARRIER_OVERSIZE_HINT : safeMessage("outcome-unknown"), requestId, causeCode, true)
          : new RelayCarrierError(failure.code, safeMessage(failure.code), requestId, failure.causeCode, failure.executionStarted ?? dispatched);
        log(`${finalFailure.code} request ${requestId}`);
        throw finalFailure;
      } finally {
        await client?.close().catch(() => {});
      }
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
}

export interface SelfTestPeerOptions extends RelayCarrierOptions {
  deadlineMs?: number;
  signal?: AbortSignal;
  verifiedPaseoVersions?: readonly string[];
}

export async function selfTestPeer(peer: Peer, options: SelfTestPeerOptions = {}): Promise<SelfTestPeerResult> {
  const nonce = randomBytes(16).toString("hex");
  const deadlineMs = Math.min(Math.max(0, options.deadlineMs ?? RELAY_CARRIER_HELLO_DEADLINE_MS), RELAY_CARRIER_MAX_DEADLINE_MS);
  const verifiedVersions = options.verifiedPaseoVersions ?? RELAY_COMPATIBILITY.verifiedPaseoVersions;
  const carrier = createRelayCarrier({ ...options, timeoutMs: options.timeoutMs ?? deadlineMs });
  const observation: {
    serverInfo: RelayCarrierServerInfo | null;
    remoteError?: { code: RelayCarrierErrorCode; executionStarted: boolean };
  } = { serverInfo: null };

  try {
    const rawReply = await carrier.call(
      peer,
      RELAY_CARRIER_HELLO_OPERATION,
      { nonce, protocol: RELAY_CARRIER_PROTOCOL_RANGE },
      {
        deadlineAt: Date.now() + deadlineMs,
        mutating: false,
        signal: options.signal,
        onServerInfo: (info) => { observation.serverInfo = info; },
        onRemoteError: (err) => { observation.remoteError = err; },
      },
    );
    const { serverInfo } = observation;
    const parsed = relayCarrierHelloReplySchema.safeParse(rawReply);
    if (!parsed.success) {
      const peerPaseo = serverInfo?.version ?? null;
      return {
        result: "fail",
        paseo: peerPaseo,
        protocol: null,
        reason: `relay self-test with ${peer.name} (Paseo ${peerPaseo ?? "unknown"}) failed: reply was not a valid hello`,
      };
    }
    const reply = parsed.data;
    const peerPaseo = reply.paseo || serverInfo?.version || null;
    if (reply.nonce !== nonce) {
      return {
        result: "fail",
        paseo: peerPaseo,
        protocol: reply.protocol,
        reason: `relay self-test with ${peer.name} (Paseo ${peerPaseo ?? "unknown"}) failed: nonce did not match`,
      };
    }
    if (reply.serverId !== peer.serverId || (serverInfo?.serverId !== undefined && reply.serverId !== serverInfo.serverId)) {
      const expectedId = serverInfo?.serverId !== undefined && serverInfo.serverId !== peer.serverId
        ? `${peer.serverId}/${serverInfo.serverId}`
        : peer.serverId;
      return {
        result: "fail",
        paseo: peerPaseo,
        protocol: reply.protocol,
        reason: `relay self-test with ${peer.name} (Paseo ${peerPaseo ?? "unknown"}) failed: reply came from ${reply.serverId} instead of ${expectedId}`,
      };
    }
    if (!hasCarrierProtocolOverlap(reply.protocol, RELAY_CARRIER_PROTOCOL_RANGE)) {
      return {
        result: "fail",
        paseo: peerPaseo,
        protocol: reply.protocol,
        reason: `relay self-test with ${peer.name} (Paseo ${peerPaseo ?? "unknown"}) failed: no shared carrier protocol (peer ${reply.protocol.min}-${reply.protocol.max}, this daemon ${RELAY_CARRIER_PROTOCOL_RANGE.min}-${RELAY_CARRIER_PROTOCOL_RANGE.max})`,
      };
    }
    return {
      result: "pass",
      paseo: peerPaseo,
      protocol: reply.protocol,
      reply,
    };
  } catch (error) {
    const { serverInfo, remoteError } = observation;
    const peerPaseo = serverInfo?.version ?? null;
    const errorMessage = error instanceof Error ? error.message : String(error);
    if (remoteError) {
      if (remoteError.code === "unavailable" && remoteError.executionStarted === false) {
        if (serverInfo?.serverId !== undefined && serverInfo.serverId !== peer.serverId) {
          return {
            result: "fail",
            paseo: peerPaseo,
            protocol: null,
            reason: `relay self-test with ${peer.name} (Paseo ${peerPaseo ?? "unknown"}) failed: reply came from ${serverInfo.serverId} instead of ${peer.serverId}`,
          };
        }
        if (peerPaseo !== null && verifiedVersions.includes(peerPaseo)) {
          return {
            result: "pass-legacy",
            paseo: peerPaseo,
            protocol: null,
            reason: `peer ${peer.name} runs an older cross-daemon without ${RELAY_CARRIER_HELLO_OPERATION} on verified Paseo ${peerPaseo}`,
          };
        }
        return {
          result: "fail",
          paseo: peerPaseo,
          protocol: null,
          reason: `peer ${peer.name} runs an older cross-daemon without the self-test, and Paseo ${peerPaseo ?? "unknown"} is not verified for it; update cross-daemon on ${peer.name}`,
        };
      }
      if (remoteError.code === "timeout" || remoteError.code === "unavailable") {
        return { result: "unreachable", paseo: peerPaseo, protocol: null, reason: errorMessage };
      }
      return { result: "fail", paseo: peerPaseo, protocol: null, reason: errorMessage };
    }
    if (error instanceof RelayCarrierError && (error.code === "version-mismatch" || error.code === "malformed")) {
      return { result: "fail", paseo: peerPaseo, protocol: null, reason: error.message };
    }
    return { result: "unreachable", paseo: peerPaseo, protocol: null, reason: errorMessage };
  }
}

