import { createHash, randomUUID } from "node:crypto";
import {
  TARGET_REGISTRY_MAX_REQUEST_BYTES,
  TARGET_REGISTRY_MAX_RESPONSE_BYTES,
  TARGET_REGISTRY_OVERSIZE_HINT,
  targetCallRequestSchema,
  targetRegistrationSchema,
  targetRequestSchema,
  targetResponseSchema,
  type TargetRegistration,
  type TargetRequest,
  type TargetErrorCode,
} from "../shared/target-registry.shared";
import type { Peer } from "../shared/cross-daemon.shared";
import { RelayCarrierError, type RelayCarrierHandler, type RelayCarrierHandlerContext } from "./relay-carrier.server";

export const MCP_PROTOCOL_VERSION = "2025-06-18" as const;
const MAX_SSE_EVENTS = 1024;
const MAX_PAGINATED_TOOL_PAGES = 32;

export class TargetRegistryError extends Error {
  constructor(readonly code: TargetErrorCode, message: string, readonly executionStarted = false) {
    super(message);
    this.name = "TargetRegistryError";
  }
}

class TargetSessionExpiredError extends Error {
  name = "TargetSessionExpiredError";
}

export interface TargetExecutionContext {
  deadlineAt: number;
  signal: AbortSignal;
  markExecutionStarted?: () => void;
  beforeDispatch?: () => Promise<void> | void;
  switchDisabled?: () => boolean;
}

interface DispatchPhase {
  dispatched: boolean;
}

function bytes(value: unknown): number {
  try {
    return new TextEncoder().encode(JSON.stringify(value) ?? "null").byteLength;
  } catch {
    throw new TargetRegistryError("oversize", TARGET_REGISTRY_OVERSIZE_HINT);
  }
}

function isLoopbackHttpUrl(value: string): boolean {
  try {
    const url = new URL(value);
    return (url.protocol === "http:" || url.protocol === "https:")
      && ["localhost", "127.0.0.1", "[::1]", "::1"].includes(url.hostname);
  } catch {
    return false;
  }
}

function canonical(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonical);
  if (typeof value === "object" && value !== null) {
    return Object.fromEntries(Object.entries(value).sort(([a], [b]) => a.localeCompare(b)).map(([key, item]) => [key, canonical(item)]));
  }
  return value;
}

export function targetManifestVersion(tools: unknown): string {
  return createHash("sha256").update(JSON.stringify(canonical(tools))).digest("hex");
}

export interface TargetRegistry {
  register(input: TargetRegistration, options?: { discoveryAllowed?: boolean }): TargetRegistration;
  get(name: string): TargetRegistration | undefined;
  snapshot(name: string): { target: TargetRegistration; generation: number; discoveryAllowed: boolean } | undefined;
  isCurrent(name: string, generation: number): boolean;
  setBeforeDispatch(hook: (name: string) => Promise<void> | void): void;
  beforeDispatch(name: string): Promise<void> | void;
  list(): TargetRegistration[];
  remove(name: string): boolean;
}

export function createTargetRegistry(initial: readonly TargetRegistration[] = []): TargetRegistry {
  const targets = new Map<string, { target: TargetRegistration; generation: number; discoveryAllowed: boolean }>();
  const generations = new Map<string, number>();
  let beforeDispatch: (name: string) => Promise<void> | void = () => {};
  const register = (input: TargetRegistration, options: { discoveryAllowed?: boolean } = {}) => {
    const target = targetRegistrationSchema.parse(input);
    if (!isLoopbackHttpUrl(target.url)) throw new TargetRegistryError("unavailable", "target URL must be loopback HTTP");
    const generation = (generations.get(target.name) ?? 0) + 1;
    generations.set(target.name, generation);
    targets.set(target.name, { target: { ...target, headers: { ...target.headers } }, generation, discoveryAllowed: options.discoveryAllowed ?? true });
    return targets.get(target.name)!.target;
  };
  for (const target of initial) register(target);
  return {
    register,
    get: (name) => {
      const entry = targets.get(name);
      return entry ? { ...entry.target, headers: { ...entry.target.headers } } : undefined;
    },
    snapshot: (name) => {
      const entry = targets.get(name);
      return entry ? { target: { ...entry.target, headers: { ...entry.target.headers } }, generation: entry.generation, discoveryAllowed: entry.discoveryAllowed } : undefined;
    },
    isCurrent: (name, generation) => targets.get(name)?.generation === generation,
    setBeforeDispatch: (hook) => { beforeDispatch = hook; },
    beforeDispatch: (name: string) => beforeDispatch(name),
    list: () => [...targets.values()].map(({ target }) => ({ ...target, headers: { ...target.headers } })),
    remove: (name) => {
      const removed = targets.delete(name);
      if (removed) generations.set(name, (generations.get(name) ?? 0) + 1);
      return removed;
    },
  };
}

export interface TargetFetchResponse {
  arrayBuffer(): Promise<ArrayBuffer>;
  headers?: Headers;
  status?: number;
  body?: ReadableStream<Uint8Array> | null;
}

export type TargetFetch = (input: string, init: {
  method: "POST";
  headers: Record<string, string>;
  body: string;
  signal: AbortSignal;
  redirect: "error";
}) => Promise<TargetFetchResponse>;

function safeTargetError(code: TargetErrorCode, executionStarted = false): TargetRegistryError {
  return new TargetRegistryError(code, {
    unavailable: "target is unavailable",
    timeout: "target request timed out",
    "outcome-unknown": "target mutation outcome is unknown; reconcile before retrying",
    "manifest-drift": "target manifest changed; rediscover before calling",
    oversize: TARGET_REGISTRY_OVERSIZE_HINT,
    "unknown-registration": "target registration is unknown or disabled",
  }[code], executionStarted);
}

function definiteTargetError(): { isError: true; content: [{ type: "text"; text: string }] } {
  return { isError: true, content: [{ type: "text", text: "target returned an MCP error" }] };
}

function abortError(): Error {
  return Object.assign(new Error("target request aborted"), { name: "AbortError" });
}

function assertDeadline(context: TargetExecutionContext): void {
  if (context.signal.aborted || context.deadlineAt <= Date.now()) throw abortError();
}

function classifyFailure(error: unknown, phase: DispatchPhase, mutating: boolean, switchDisabled = false): TargetRegistryError {
  if (error instanceof TargetRegistryError && error.code === "outcome-unknown") return error;
  if (mutating && phase.dispatched) {
    if (error instanceof TargetRegistryError && error.code === "oversize") {
      return new TargetRegistryError("outcome-unknown", TARGET_REGISTRY_OVERSIZE_HINT, true);
    }
    return safeTargetError("outcome-unknown", true);
  }
  if (switchDisabled) return safeTargetError("unavailable");
  if (error instanceof TargetRegistryError) return error;
  if (error instanceof Error && error.name === "AbortError") return safeTargetError("timeout");
  return safeTargetError("unavailable");
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

interface ParsedReply {
  kind: "empty" | "reply";
  result?: unknown;
  definiteError?: boolean;
}

function parseRpcEnvelope(value: unknown, expectedId: string | undefined): ParsedReply | undefined {
  if (!isRecord(value) || value.jsonrpc !== "2.0") return undefined;
  if (expectedId !== undefined && value.id !== expectedId) return undefined;
  if (expectedId === undefined && value.id !== undefined) return undefined;
  const hasResult = Object.prototype.hasOwnProperty.call(value, "result");
  const hasError = Object.prototype.hasOwnProperty.call(value, "error");
  if (hasResult === hasError) return undefined;
  if (hasError) {
    if (!isRecord(value.error) || typeof value.error.code !== "number" || typeof value.error.message !== "string") return undefined;
    return { kind: "reply", result: definiteTargetError(), definiteError: true };
  }
  return { kind: "reply", result: value.result };
}

function parseSseEvent(frame: string): unknown | undefined {
  const data = frame.split(/\r?\n/)
    .filter((line) => line.startsWith("data:"))
    .map((line) => line.slice(5).replace(/^ /, ""))
    .join("\n");
  if (!data || data === "[DONE]") return undefined;
  try {
    return JSON.parse(data);
  } catch {
    return undefined;
  }
}

async function readTargetReply(
  response: TargetFetchResponse,
  contentType: string | undefined,
  expectedId: string | undefined,
  method: string,
  maxBytes: number,
  context: TargetExecutionContext,
): Promise<ParsedReply> {
  if (response.status === 202 && method === "notifications/initialized") {
    if (!response.body) {
      const raw = await response.arrayBuffer();
      if (raw.byteLength > maxBytes || raw.byteLength !== 0) throw safeTargetError("unavailable");
    } else {
      const reader = response.body.getReader();
      let totalBytes = 0;
      let done = false;
      try {
        while (true) {
          const next = await readChunk(reader, context);
          if (next.done) { done = true; break; }
          totalBytes += next.value.byteLength;
          if (totalBytes > maxBytes || totalBytes !== 0) throw safeTargetError("unavailable");
        }
      } finally {
        if (!done) await reader.cancel().catch(() => {});
      }
    }
    return { kind: "empty" };
  }
  const isSse = contentType?.toLowerCase().includes("text/event-stream") === true;
  if (!response.body) {
    const raw = await response.arrayBuffer();
    if (raw.byteLength > maxBytes) throw safeTargetError("oversize");
    const text = new TextDecoder().decode(raw);
    if (!text.trim()) throw safeTargetError("unavailable");
    let value: unknown;
    try { value = JSON.parse(text); } catch { throw safeTargetError("unavailable"); }
    const parsed = parseRpcEnvelope(value, expectedId);
    if (!parsed) throw safeTargetError("unavailable");
    return parsed;
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let totalBytes = 0;
  let text = "";
  let eventCount = 0;
  let done = false;
  try {
    while (true) {
      const next = await readChunk(reader, context);
      if (next.done) { done = true; break; }
      totalBytes += next.value.byteLength;
      if (totalBytes > maxBytes) throw safeTargetError("oversize");
      text += decoder.decode(next.value, { stream: true });
      if (!isSse) continue;
      while (true) {
        const separator = text.match(/\r?\n\r?\n/);
        if (!separator || separator.index === undefined) break;
        const frame = text.slice(0, separator.index);
        text = text.slice(separator.index + separator[0].length);
        eventCount += 1;
        if (eventCount > MAX_SSE_EVENTS) throw safeTargetError("oversize");
        const value = parseSseEvent(frame);
        if (value === undefined) continue;
        const parsed = parseRpcEnvelope(value, expectedId);
        if (parsed) return parsed;
      }
    }
    if (isSse) {
      if (text.trim()) {
        eventCount += 1;
        if (eventCount > MAX_SSE_EVENTS) throw safeTargetError("oversize");
        const value = parseSseEvent(text);
        const parsed = value === undefined ? undefined : parseRpcEnvelope(value, expectedId);
        if (parsed) return parsed;
      }
      throw safeTargetError("unavailable");
    }
    const parsed = parseRpcEnvelope(JSON.parse(text), expectedId);
    if (!parsed) throw safeTargetError("unavailable");
    return parsed;
  } catch (error) {
    if (error instanceof SyntaxError) throw safeTargetError("unavailable");
    throw error;
  } finally {
    if (!done) await reader.cancel().catch(() => {});
  }
}

async function readChunk(reader: ReadableStreamDefaultReader<Uint8Array>, context: TargetExecutionContext): Promise<ReadableStreamReadResult<Uint8Array>> {
  assertDeadline(context);
  let timer: ReturnType<typeof setTimeout> | undefined;
  let onAbort: (() => void) | undefined;
  try {
    const abort = new Promise<never>((_, reject) => {
      onAbort = () => reject(abortError());
      context.signal.addEventListener("abort", onAbort, { once: true });
      timer = setTimeout(() => reject(abortError()), Math.max(0, context.deadlineAt - Date.now()));
    });
    return await Promise.race([reader.read(), abort]);
  } finally {
    if (timer) clearTimeout(timer);
    if (onAbort) context.signal.removeEventListener("abort", onAbort);
  }
}

async function discardResponse(response: TargetFetchResponse): Promise<void> {
  try {
    if (!response.body) {
      await response.arrayBuffer();
      return;
    }
    const reader = response.body.getReader();
    try {
      await reader.cancel();
      await reader.read();
    } finally {
      reader.releaseLock();
    }
  } catch {
    // The request signal is already aborted; a transport that closes while it is
    // being discarded is clean enough and must not mask the typed target error.
  }
}

function validateInitializeResult(result: unknown): { protocolVersion: string; capabilities: Record<string, unknown> } {
  if (!isRecord(result) || typeof result.protocolVersion !== "string" || !isRecord(result.capabilities)) throw safeTargetError("unavailable");
  if (result.protocolVersion !== MCP_PROTOCOL_VERSION) throw safeTargetError("unavailable");
  return { protocolVersion: result.protocolVersion, capabilities: result.capabilities };
}

function validateToolsListResult(result: unknown): { tools: unknown[]; nextCursor?: string } {
  if (!isRecord(result) || !Array.isArray(result.tools)) throw safeTargetError("unavailable");
  if (result.nextCursor !== undefined && (typeof result.nextCursor !== "string" || result.nextCursor.length === 0)) throw safeTargetError("unavailable");
  return { tools: result.tools, ...(result.nextCursor ? { nextCursor: result.nextCursor } : {}) };
}

function validateCallResult(result: unknown): unknown {
  if (!isRecord(result) || !Array.isArray(result.content)) throw safeTargetError("unavailable");
  if (result.isError === true) return definiteTargetError();
  return result;
}

type Session = {
  generation: number;
  url: string;
  headersFingerprint: string;
  status: "initializing" | "ready";
  sessionId?: string;
  protocolVersion?: string;
  initializing?: Promise<void>;
};

export interface TargetExecutor {
  execute(request: TargetRequest, context?: TargetExecutionContext): Promise<{ manifest: string; result: unknown }>;
  discover(name: string, context?: TargetExecutionContext, options?: { allowDisabled?: boolean; verifyManifest?: boolean }): Promise<{ manifest: string; tools: unknown[] }>;
}

export function createTargetExecutor(options: { registry: TargetRegistry; fetch?: TargetFetch }): TargetExecutor {
  const fetchTarget = options.fetch ?? (globalThis.fetch as unknown as TargetFetch);
  const sessions = new Map<string, Session>();

  const createContext = (target: TargetRegistration, parent?: TargetExecutionContext): { context: TargetExecutionContext; cleanup: (failed?: boolean) => void } => {
    const controller = new AbortController();
    const deadlineAt = Math.min(parent?.deadlineAt ?? Number.POSITIVE_INFINITY, Date.now() + target.deadlineMs);
    const onParentAbort = () => controller.abort();
    if (parent) {
      if (parent.signal.aborted) controller.abort();
      else parent.signal.addEventListener("abort", onParentAbort, { once: true });
    }
    const timer = setTimeout(() => controller.abort(), Math.max(0, deadlineAt - Date.now()));
    return {
      context: { deadlineAt, signal: controller.signal, markExecutionStarted: parent?.markExecutionStarted, beforeDispatch: parent?.beforeDispatch, switchDisabled: parent?.switchDisabled },
      cleanup: (failed = false) => {
        clearTimeout(timer);
        if (parent) parent.signal.removeEventListener("abort", onParentAbort);
        if (failed) controller.abort();
      },
    };
  };

  const waitWithContext = async <T>(promise: Promise<T>, context: TargetExecutionContext): Promise<T> => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let onAbort: (() => void) | undefined;
    try {
      assertDeadline(context);
      const expired = new Promise<never>((_, reject) => {
        onAbort = () => reject(abortError());
        context.signal.addEventListener("abort", onAbort, { once: true });
        timer = setTimeout(() => reject(abortError()), Math.max(0, context.deadlineAt - Date.now()));
      });
      return await Promise.race([promise, expired]);
    } catch (error) {
      if (error instanceof Error && error.name === "AbortError") throw safeTargetError("timeout");
      throw error;
    } finally {
      if (timer) clearTimeout(timer);
      if (onAbort) context.signal.removeEventListener("abort", onAbort);
    }
  };

  type TargetSnapshot = NonNullable<ReturnType<TargetRegistry["snapshot"]>>;

  const getTarget = (name: string, allowDisabled = false): TargetSnapshot => {
    const snapshot = options.registry.snapshot(name);
    if (!snapshot || (!allowDisabled && !snapshot.target.enabled) || (allowDisabled && !snapshot.discoveryAllowed)) throw safeTargetError("unknown-registration");
    return snapshot;
  };

  const headersFingerprint = (headers: Record<string, string>): string => JSON.stringify(Object.entries(headers).sort(([a], [b]) => a.localeCompare(b)));
  const refreshCurrent = async (name: string, context: TargetExecutionContext): Promise<void> => {
    assertDeadline(context);
    await options.registry.beforeDispatch(name);
    assertDeadline(context);
  };

  const requestTarget = async (
    snapshot: TargetSnapshot,
    method: string,
    params: unknown,
    mutating: boolean,
    context: TargetExecutionContext,
    phase: DispatchPhase,
  ): Promise<unknown> => {
    const target = snapshot.target;
    const requestId = method.startsWith("notifications/") ? undefined : randomUUID();
    const body = JSON.stringify({ jsonrpc: "2.0", ...(requestId ? { id: requestId } : {}), method, params });
    if (new TextEncoder().encode(body).byteLength > Math.min(target.maxRequestBytes, TARGET_REGISTRY_MAX_REQUEST_BYTES)) throw safeTargetError("oversize");
    const session = sessions.get(target.name);
    const headers: Record<string, string> = {
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
      ...target.headers,
      ...(session?.sessionId ? { "mcp-session-id": session.sessionId } : {}),
      ...(session?.protocolVersion ? { "MCP-Protocol-Version": session.protocolVersion } : {}),
    };
    const requestController = new AbortController();
    const requestSignal = new AbortController();
    const forwardAbort = () => requestSignal.abort();
    if (context.signal.aborted) requestSignal.abort();
    else context.signal.addEventListener("abort", forwardAbort, { once: true });
    requestController.signal.addEventListener("abort", forwardAbort, { once: true });
    let response: TargetFetchResponse | undefined;
    try {
      await refreshCurrent(target.name, context);
      await context.beforeDispatch?.();
      assertDeadline(context);
      // This synchronous check is deliberately adjacent to fetch: a disable after the request is
      // sent cannot recall it, so a mutating result after that point is outcome-unknown.
      if (!options.registry.isCurrent(target.name, snapshot.generation)) throw safeTargetError("unknown-registration");
      if (mutating) context.markExecutionStarted?.();
      phase.dispatched = true;
      response = await fetchTarget(target.url, { method: "POST", headers, body, signal: requestSignal.signal, redirect: "error" });
      if (context.switchDisabled?.()) throw safeTargetError(mutating ? "outcome-unknown" : "unavailable", mutating);
      if (response.status === 404 && method !== "initialize") {
        requestController.abort();
        await discardResponse(response);
        if (sessions.get(target.name) === session) sessions.delete(target.name);
        throw new TargetSessionExpiredError("target session expired");
      }
      const contentType = response.headers?.get("content-type") ?? undefined;
      const parsed = await readTargetReply(response, contentType, requestId, method, Math.min(target.maxResponseBytes, TARGET_REGISTRY_MAX_RESPONSE_BYTES), context);
      if (response.status !== undefined && (response.status < 200 || response.status >= 300)) {
        if (parsed.definiteError) return parsed.result;
        throw safeTargetError("unavailable");
      }
      if (parsed.kind === "empty") return undefined;
      const responseSessionId = response.headers?.get("mcp-session-id") ?? undefined;
      if (responseSessionId && session && sessions.get(target.name) === session && options.registry.isCurrent(target.name, snapshot.generation)) session.sessionId = responseSessionId;
      return parsed.result;
    } catch (error) {
      requestController.abort();
      if (response) await discardResponse(response);
      if (error instanceof TargetSessionExpiredError) {
        if (mutating && phase.dispatched) throw safeTargetError("outcome-unknown", true);
        throw error;
      }
      throw classifyFailure(error, phase, mutating, context.switchDisabled?.() === true);
    } finally {
      context.signal.removeEventListener("abort", forwardAbort);
      requestController.signal.removeEventListener("abort", forwardAbort);
    }
  };

  const initialize = async (snapshot: TargetSnapshot, context: TargetExecutionContext): Promise<void> => {
    const target = snapshot.target;
    const fingerprint = headersFingerprint(target.headers);
    const existing = sessions.get(target.name);
    if (existing && (existing.generation !== snapshot.generation || existing.url !== target.url || existing.headersFingerprint !== fingerprint)) {
      sessions.delete(target.name);
    }
    const current = sessions.get(target.name);
    if (current?.initializing) return waitWithContext(current.initializing, context);
    if (current?.status === "ready") return;
    const session: Session = { generation: snapshot.generation, url: target.url, headersFingerprint: fingerprint, status: "initializing" };
    const initializing = (async () => {
      sessions.set(target.name, session);
      const initPhase: DispatchPhase = { dispatched: false };
      const result = await requestTarget(snapshot, "initialize", {
        protocolVersion: MCP_PROTOCOL_VERSION,
        capabilities: {},
        clientInfo: { name: "paseo-cross-daemon", version: "0.11.0" },
      }, false, context, initPhase);
      const negotiated = validateInitializeResult(result);
      session.protocolVersion = negotiated.protocolVersion;
      const notificationPhase: DispatchPhase = { dispatched: false };
      await requestTarget(snapshot, "notifications/initialized", {}, false, context, notificationPhase);
      session.status = "ready";
    })();
    session.initializing = initializing;
    sessions.set(target.name, session);
    try {
      await initializing;
    } catch (error) {
      if (sessions.get(target.name) === session) sessions.delete(target.name);
      throw error;
    } finally {
      if (session.initializing === initializing) delete session.initializing;
    }
  };

  const requestMcp = async (
    snapshot: TargetSnapshot,
    method: "tools/list" | "tools/call",
    params: unknown,
    mutating: boolean,
    context: TargetExecutionContext,
    phase: DispatchPhase = { dispatched: false },
  ): Promise<unknown> => {
    await initialize(snapshot, context);
    try {
      return await requestTarget(snapshot, method, params, mutating, context, phase);
    } catch (error) {
      if (!mutating && error instanceof TargetSessionExpiredError) {
        await initialize(snapshot, context);
        try {
          return await requestTarget(snapshot, method, params, false, context, phase);
        } catch (retryError) {
          if (retryError instanceof TargetSessionExpiredError) throw safeTargetError("unavailable");
          throw retryError;
        }
      }
      throw error;
    }
  };

  const discoverWithContext = async (name: string, context: TargetExecutionContext, allowDisabled: boolean, verifyManifest: boolean) => {
    const snapshot = getTarget(name, allowDisabled);
    const target = snapshot.target;
    const tools: unknown[] = [];
    const seenCursors = new Set<string>();
    let cursor: string | undefined;
    for (let page = 0; page < MAX_PAGINATED_TOOL_PAGES; page += 1) {
      const result = await requestMcp(snapshot, "tools/list", cursor ? { cursor } : {}, false, context);
      const pageResult = validateToolsListResult(result);
      tools.push(...pageResult.tools);
      if (!pageResult.nextCursor) break;
      if (seenCursors.has(pageResult.nextCursor)) throw safeTargetError("oversize");
      seenCursors.add(pageResult.nextCursor);
      cursor = pageResult.nextCursor;
      if (page === MAX_PAGINATED_TOOL_PAGES - 1) throw safeTargetError("oversize");
    }
    const manifest = targetManifestVersion(tools);
    if (verifyManifest && target.manifest.version !== manifest) throw safeTargetError("manifest-drift");
    return { manifest, tools };
  };

  return {
    async discover(name, parent, options = {}) {
      const snapshot = getTarget(name, options.allowDisabled === true);
      const { context, cleanup } = createContext(snapshot.target, parent);
      let failed = false;
      try {
        return await discoverWithContext(name, context, options.allowDisabled === true, options.verifyManifest !== false);
      } catch (error) {
        failed = true;
        throw error;
      } finally {
        cleanup(failed);
      }
    },
    async execute(input, parent) {
      const request = targetRequestSchema.parse(input);
      const snapshot = getTarget(request.request.target);
      const target = snapshot.target;
      const { context, cleanup } = createContext(target, parent);
      const phase: DispatchPhase = { dispatched: false };
      const callPhase: DispatchPhase = { dispatched: false };
      let failed = false;
      try {
        const discovered = await discoverWithContext(target.name, context, false, true);
        if (request.request.expectedManifest && request.request.expectedManifest !== discovered.manifest) throw safeTargetError("manifest-drift");
        if (request.kind === "tools/list") {
          const response = { manifest: discovered.manifest, result: { tools: discovered.tools } };
          if (bytes(response) > target.maxResponseBytes) throw safeTargetError("oversize");
          return response;
        }
        const call = targetCallRequestSchema.parse(request.request);
        const result = validateCallResult(await requestMcp(snapshot, "tools/call", { name: call.name, arguments: call.arguments }, true, context, callPhase));
        const response = targetResponseSchema.parse({ manifest: discovered.manifest, result });
        if (bytes(response) > target.maxResponseBytes) {
          throw new TargetRegistryError("outcome-unknown", TARGET_REGISTRY_OVERSIZE_HINT, true);
        }
        return response;
      } catch (error) {
        failed = true;
        throw classifyFailure(error, request.kind === "tools/call" ? callPhase : phase, request.kind === "tools/call");
      } finally {
        cleanup(failed);
      }
    },
  };
}

export interface RemoteTargetClient {
  listTools(peer: Peer, target: string, expectedManifest?: string, signal?: AbortSignal): Promise<unknown>;
  callTool(peer: Peer, target: string, name: string, args?: unknown, expectedManifest?: string, signal?: AbortSignal): Promise<unknown>;
}

export function createRemoteTargetClient(carrier: { call(peer: Peer, operation: string, payload: unknown, options: { deadlineAt: number; mutating: boolean; signal?: AbortSignal }): Promise<unknown> }, deadlineMs = 30_000): RemoteTargetClient {
  return {
    listTools: (peer, target, expectedManifest, signal) => carrier.call(peer, "mcp.tools/list", { kind: "tools/list", request: { target, ...(expectedManifest ? { expectedManifest } : {}) } }, { deadlineAt: Date.now() + deadlineMs, mutating: false, signal }),
    callTool: (peer, target, name, args = {}, expectedManifest, signal) => carrier.call(peer, "mcp.tools/call", { kind: "tools/call", request: { target, name, arguments: args, ...(expectedManifest ? { expectedManifest } : {}) } }, { deadlineAt: Date.now() + deadlineMs, mutating: true, signal }),
  };
}

function validateTargetRelayBinding(request: { operation: string; mutating: boolean; payload: unknown }): TargetRequest {
  const parsed = targetRequestSchema.safeParse(request.payload);
  if (!parsed.success) throw new RelayCarrierError("malformed", "relay target request is malformed", undefined, undefined, false);
  const expectedOperation = parsed.data.kind === "tools/call" ? "mcp.tools/call" : "mcp.tools/list";
  const expectedMutating = parsed.data.kind === "tools/call";
  if (request.operation !== expectedOperation || request.mutating !== expectedMutating) {
    throw new RelayCarrierError("malformed", "relay target operation does not match its payload", undefined, undefined, false);
  }
  return parsed.data;
}

export function targetRelayHandler(executor: TargetExecutor, beforeDispatch?: () => Promise<void> | void, switchSignal?: AbortSignal): RelayCarrierHandler {
  return async (request, context?: RelayCarrierHandlerContext) => {
    if (request.operation !== "mcp.tools/list" && request.operation !== "mcp.tools/call") throw new RelayCarrierError("unavailable", "relay operation is unavailable", undefined, undefined, false);
    const targetRequest = validateTargetRelayBinding(request);
    if (context) context.resetExecutionStarted();
    await beforeDispatch?.();
    try {
      if (!context || !switchSignal) {
        const targetContext = context && beforeDispatch ? { ...context, beforeDispatch } : context;
        return await executor.execute(targetRequest, targetContext);
      }
      const controller = new AbortController();
      const abort = () => controller.abort();
      context.signal.addEventListener("abort", abort, { once: true });
      switchSignal.addEventListener("abort", abort, { once: true });
      if (context.signal.aborted || switchSignal.aborted) controller.abort();
      try {
        return await executor.execute(targetRequest, { ...context, signal: controller.signal, beforeDispatch, switchDisabled: () => switchSignal.aborted });
      } finally {
        context.signal.removeEventListener("abort", abort);
        switchSignal.removeEventListener("abort", abort);
      }
    } catch (error) {
      if (error instanceof TargetRegistryError) {
        const code = error.executionStarted && error.code !== "outcome-unknown" ? "outcome-unknown" : error.code;
        const causeCode = error.code === "outcome-unknown" && error.message === TARGET_REGISTRY_OVERSIZE_HINT ? "oversize" : undefined;
        throw new RelayCarrierError(code, error.message, undefined, causeCode, error.executionStarted || code === "outcome-unknown");
      }
      throw error;
    }
  };
}

export function installTestTargetsFromEnvironment(registry: TargetRegistry): void {
  if (process.env.PASEO_CROSS_DAEMON_TEST_TARGETS !== "1") return;
  const raw = process.env.PASEO_CROSS_DAEMON_TEST_TARGET_CONFIG;
  if (!raw) throw new Error("test target hook requires PASEO_CROSS_DAEMON_TEST_CONFIG");
  const parsed = JSON.parse(raw) as unknown;
  if (typeof parsed !== "object" || parsed === null) throw new Error("invalid test target configuration");
  for (const name of ["test-alpha", "test-beta", "test-disabled"] as const) {
    const config = (parsed as Record<string, unknown>)[name];
    if (typeof config !== "object" || config === null) throw new Error(`missing fixed test target ${name}`);
    registry.register({ ...(config as TargetRegistration), name });
  }
}
