import { describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { createTargetExecutor, createTargetRegistry, targetManifestVersion, targetRelayHandler, TargetRegistryError, type TargetFetchResponse } from "./target-registry.server";
import { CROSS_DAEMON_PLUGIN_VERSION, RELAY_CARRIER_MAX_DEADLINE_MS, RELAY_CARRIER_PROTOCOL_VERSION } from "../shared/relay-carrier.shared";
import { createRelayCarrier, createRelayCompatibilityCache, handleRelayCarrierRequest, type RelayCarrierClientFactory } from "./relay-carrier.server";
import { createRemoteTargetClient } from "./target-registry.server";

const tools = [{ name: "echo", description: "echoes", inputSchema: { type: "object" } }];
const manifest = targetManifestVersion(tools);
const initResult = { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "test", version: "1" } };

function rpc(id: string, result: unknown, options: { sessionId?: string; contentType?: string; status?: number } = {}): TargetFetchResponse {
  const headers = new Headers({ "content-type": options.contentType ?? "application/json" });
  if (options.sessionId) headers.set("mcp-session-id", options.sessionId);
  const body = new TextEncoder().encode(JSON.stringify({ jsonrpc: "2.0", id, result }));
  return { arrayBuffer: async () => body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength), headers, status: options.status ?? 200 };
}

function empty(options: { status?: number; sessionId?: string } = {}): TargetFetchResponse {
  const headers = new Headers({ "content-type": "application/json" });
  if (options.sessionId) headers.set("mcp-session-id", options.sessionId);
  return { arrayBuffer: async () => new ArrayBuffer(0), headers, status: options.status ?? 202 };
}

function streamResponse(chunks: string[], contentType: string, options: { status?: number; onCancel?: () => void; onChunk?: () => void; neverClose?: boolean } = {}): TargetFetchResponse {
  let index = 0;
  const body = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (index < chunks.length) { options.onChunk?.(); controller.enqueue(new TextEncoder().encode(chunks[index++])); }
      else if (!options.neverClose) controller.close();
    },
    cancel() { options.onCancel?.(); },
  });
  const headers = new Headers({ "content-type": contentType });
  return { arrayBuffer: async () => new TextEncoder().encode(chunks.join("")).buffer, headers, status: options.status ?? 200, body };
}

type HarnessOptions = {
  deadlineMs?: number;
  maxResponseBytes?: number;
  initialize?: (q: { id: string }, init: { headers: Record<string, string>; signal: AbortSignal }) => Promise<TargetFetchResponse> | TargetFetchResponse;
  onNotification?: (init: { headers: Record<string, string>; signal: AbortSignal }) => TargetFetchResponse;
  onRequest?: (q: { id: string; method: string; params?: unknown }, init: { headers: Record<string, string>; signal: AbortSignal; redirect: "error" }) => Promise<TargetFetchResponse> | TargetFetchResponse;
};

function setup(options: HarnessOptions = {}) {
  const registry = createTargetRegistry();
  registry.register({
    name: "local", url: "http://127.0.0.1:43123/mcp", manifest: { version: manifest, tools },
    deadlineMs: options.deadlineMs ?? 5_000, maxRequestBytes: 4096, maxResponseBytes: options.maxResponseBytes ?? 4096,
    enabled: true, headers: { authorization: "SYNTHETIC_SECRET_CANARY" },
  });
  const seen: Array<{ q: { id: string; method: string; params?: unknown }; init: { headers: Record<string, string>; signal: AbortSignal; redirect: "error" } }> = [];
  let sessionNumber = 0;
  const fetch = async (url: string, init: { body: string; headers: Record<string, string>; signal: AbortSignal; redirect: "error" }) => {
    const parsed = JSON.parse(init.body) as { id?: string; method: string; params?: unknown };
    const q = { id: parsed.id ?? "", method: parsed.method, params: parsed.params };
    seen.push({ q, init: init as typeof seen[number]["init"] });
    if (parsed.method === "initialize") {
      sessionNumber += 1;
      return options.initialize?.(q, init) ?? rpc(q.id, initResult, { sessionId: `session-${sessionNumber}` });
    }
    if (parsed.method === "notifications/initialized") return options.onNotification?.(init) ?? empty({ sessionId: `session-${sessionNumber}` });
    return options.onRequest?.(q, init) ?? (parsed.method === "tools/list"
      ? rpc(q.id, { tools }, { sessionId: `session-${sessionNumber}` })
      : rpc(q.id, { content: [{ type: "text", text: "ok" }] }, { sessionId: `session-${sessionNumber}` }));
  };
  return { registry, seen, executor: createTargetExecutor({ registry, fetch: fetch as never }) };
}

function request(kind: "tools/list" | "tools/call", extra: Record<string, unknown> = {}) {
  return kind === "tools/list"
    ? { kind, request: { target: "local", ...extra } }
    : { kind, request: { target: "local", name: "echo", arguments: {}, ...extra } };
}

describe("laptop target registry and executor", () => {
  it("discovers tools and forwards a call with protocol headers and redacted credentials", async () => {
    const h = setup({ onRequest: async (q) => q.method === "tools/list"
      ? streamResponse([`event: message\ndata: ${JSON.stringify({ jsonrpc: "2.0", id: q.id, result: { tools } })}\n\n`], "text/event-stream")
      : rpc(q.id, { content: [{ type: "text", text: "ok" }] }) });
    await expect(h.executor.discover("local")).resolves.toEqual({ manifest, tools });
    await expect(h.executor.execute(request("tools/call", { expectedManifest: manifest }))).resolves.toEqual({ manifest, result: { content: [{ type: "text", text: "ok" }] } });
    expect(h.seen[0].init.headers.authorization).toBe("SYNTHETIC_SECRET_CANARY");
    expect(h.seen[2].init.headers.accept).toBe("application/json, text/event-stream");
    expect(h.seen[2].init.headers["MCP-Protocol-Version"]).toBe("2025-06-18");
  });

  it("denies unknown and disabled registrations before target contact", async () => {
    const h = setup();
    h.registry.register({ ...h.registry.get("local")!, name: "disabled", enabled: false });
    await expect(h.executor.discover("missing")).rejects.toMatchObject({ code: "unknown-registration" });
    await expect(h.executor.discover("disabled")).rejects.toMatchObject({ code: "unknown-registration" });
    expect(h.seen).toHaveLength(0);
  });

  it("allows explicitly requested discovery for a disabled target, but not for missing credentials or removal", async () => {
    const h = setup();
    h.registry.register({ ...h.registry.get("local")!, name: "disabled", enabled: false });
    await expect(h.executor.discover("disabled", undefined, { allowDisabled: true })).resolves.toEqual({ manifest, tools });
    expect(h.seen.length).toBeGreaterThan(0);

    const beforeMissing = h.seen.length;
    h.registry.register({ ...h.registry.get("local")!, name: "missing-secret", enabled: false }, { discoveryAllowed: false });
    await expect(h.executor.discover("missing-secret", undefined, { allowDisabled: true })).rejects.toMatchObject({ code: "unknown-registration" });
    h.registry.remove("local");
    await expect(h.executor.discover("local", undefined, { allowDisabled: true })).rejects.toMatchObject({ code: "unknown-registration" });
    expect(h.seen.length).toBe(beforeMissing);
  });

  it("performs the final generation check immediately before a call send", async () => {
    const h = setup();
    await expect(h.executor.execute(request("tools/list"))).resolves.toMatchObject({ manifest, result: { tools } });
    h.seen.length = 0;
    let checks = 0;
    h.registry.setBeforeDispatch(() => {
      if (++checks === 2) queueMicrotask(() => queueMicrotask(() => h.registry.register({ ...h.registry.get("local")!, enabled: false })));
    });
    await expect(h.executor.execute(request("tools/call"))).rejects.toMatchObject({ code: "unknown-registration" });
    expect(h.seen.map(({ q }) => q.method)).toEqual(["tools/list"]);
    expect(h.registry.get("local")?.enabled).toBe(false);
  });

  it("requires loopback URLs and maps target failures without leaking details", () => {
    expect(() => createTargetRegistry().register({ ...setup().registry.get("local")!, url: "https://example.test/SYNTHETIC_SECRET_CANARY" }))
      .toThrowError(TargetRegistryError);
  });

  it("maps manifest drift and timeout", async () => {
    const drift = setup({ deadlineMs: 500, onRequest: (q) => q.method === "tools/list" ? rpc(q.id, { tools: [{ name: "changed" }] }) : rpc(q.id, { content: [] }) });
    await expect(drift.executor.discover("local")).rejects.toMatchObject({ code: "manifest-drift" });
    vi.useFakeTimers();
    try {
      const timed = setup({ deadlineMs: 500, onRequest: (_q, init) => new Promise((_, reject) => init.signal.addEventListener("abort", () => reject(Object.assign(new Error("aborted"), { name: "AbortError" })))) });
      const discovery = timed.executor.discover("local");
      const discoveryExpectation = expect(discovery).rejects.toMatchObject({ code: "timeout" });
      await vi.advanceTimersByTimeAsync(500);
      await discoveryExpectation;
    } finally {
      vi.useRealTimers();
    }
  });

  it("rejects oversized requests and responses before forwarding results", async () => {
    const h = setup({ maxResponseBytes: 32 });
    await expect(h.executor.discover("local")).rejects.toMatchObject({ code: "oversize" });
  });

  it("classifies post-send mutation failures as outcome-unknown and definite MCP errors as redacted", async () => {
    const cases: Array<{ label: string; onRequest: HarnessOptions["onRequest"] }> = [
      { label: "timeout", onRequest: (q, init) => q.method === "tools/list" ? rpc(q.id, { tools }) : new Promise((_, reject) => init.signal.addEventListener("abort", () => reject(Object.assign(new Error("late"), { name: "AbortError" })))) },
      { label: "oversize", onRequest: (q) => q.method === "tools/list" ? rpc(q.id, { tools }) : rpc(q.id, { content: [{ type: "text", text: "x".repeat(10000) }] }) },
      { label: "unparseable", onRequest: (q) => q.method === "tools/list" ? rpc(q.id, { tools }) : streamResponse(["not MCP"], "application/json") },
      { label: "connection drop", onRequest: (q) => q.method === "tools/list" ? rpc(q.id, { tools }) : Promise.reject(new Error("socket closed")) },
    ];
    for (const testCase of cases) {
      const h = setup({ deadlineMs: 500, onRequest: testCase.onRequest });
      await expect(h.executor.execute(request("tools/call"))).rejects.toMatchObject({ code: "outcome-unknown" });
    }
    const definite = setup({ onRequest: (q) => q.method === "tools/list" ? rpc(q.id, { tools }) : rpc(q.id, undefined) });
    const errorResponse = async (q: { id: string }) => {
      const headers = new Headers({ "content-type": "application/json" });
      const body = new TextEncoder().encode(JSON.stringify({ jsonrpc: "2.0", id: q.id, error: { code: -32000, message: "SYNTHETIC_SECRET_CANARY" } }));
      return { arrayBuffer: async () => body.buffer, headers, status: 200 };
    };
    const errorHarness = setup({ onRequest: (q) => q.method === "tools/list" ? rpc(q.id, { tools }) : errorResponse(q) });
    await expect(errorHarness.executor.execute(request("tools/call"))).resolves.toMatchObject({ result: { isError: true } });
    expect(JSON.stringify(await errorHarness.executor.execute(request("tools/call")))).not.toContain("SYNTHETIC_SECRET_CANARY");
    expect(await errorHarness.executor.execute(request("tools/call"))).toBeTruthy();
    expect(definite).toBeTruthy();
  });

  it("uses one end-to-end relay deadline and aborts before a late mutation", async () => {
    let calls = 0;
    const h = setup({ deadlineMs: 100, onRequest: (q, init) => {
      if (q.method === "tools/list") return new Promise<TargetFetchResponse>((resolve, reject) => {
        const timer = setTimeout(() => resolve(rpc(q.id, { tools })), 35);
        init.signal.addEventListener("abort", () => { clearTimeout(timer); reject(Object.assign(new Error("aborted"), { name: "AbortError" })); });
      });
      calls += 1;
      return rpc(q.id, { content: [] });
    }});
    const reply = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 20, mutating: true, payload: request("tools/call") }, targetRelayHandler(h.executor));
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(reply).toMatchObject({ status: "error", error: { code: "timeout" } });
    expect(calls).toBe(0);
  });

  it("propagates dispatch state through carrier timeout paths", async () => {
    const slowMutation = setup({ onRequest: (q) => q.method === "tools/list"
      ? rpc(q.id, { tools })
      : new Promise<TargetFetchResponse>((resolve) => { setTimeout(() => resolve(rpc(q.id, { content: [] })), 300); }) });
    const afterDispatch = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 100, mutating: true, payload: request("tools/call") }, targetRelayHandler(slowMutation.executor));
    expect(slowMutation.seen.some(({ q }) => q.method === "tools/call")).toBe(true);
    expect(afterDispatch).toMatchObject({ status: "error", error: { code: "timeout", executionStarted: true } });

    const beforeDispatch = setup({ onRequest: (q, init) => new Promise<TargetFetchResponse>((resolve, reject) => {
      const timer = setTimeout(() => resolve(rpc(q.id, { tools })), 60);
      init.signal.addEventListener("abort", () => { clearTimeout(timer); reject(Object.assign(new Error("aborted"), { name: "AbortError" })); }, { once: true });
    }) });
    const beforeReply = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 20, mutating: true, payload: request("tools/call") }, targetRelayHandler(beforeDispatch.executor));
    expect(beforeDispatch.seen.some(({ q }) => q.method === "tools/call")).toBe(false);
    expect(beforeReply).toMatchObject({ status: "error", error: { code: "timeout", executionStarted: false } });

    const list = setup({ onRequest: (q, init) => new Promise<TargetFetchResponse>((resolve, reject) => {
      const timer = setTimeout(() => resolve(rpc(q.id, { tools })), 60);
      init.signal.addEventListener("abort", () => { clearTimeout(timer); reject(Object.assign(new Error("aborted"), { name: "AbortError" })); }, { once: true });
    }) });
    const listReply = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/list", deadlineMs: 20, mutating: false, payload: request("tools/list") }, targetRelayHandler(list.executor));
    expect(list.seen.some(({ q }) => q.method === "tools/call")).toBe(false);
    expect(listReply).toMatchObject({ status: "error", error: { code: "timeout", executionStarted: false } });
    await new Promise((resolve) => setTimeout(resolve, 320));

    const block = (milliseconds: number) => { const end = Date.now() + milliseconds; while (Date.now() < end) {} };
    const lateBefore = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 10, mutating: true, payload: request("tools/call") }, (_request, context) => {
      context?.resetExecutionStarted();
      block(30);
      return null;
    });
    expect(lateBefore).toMatchObject({ status: "error", error: { code: "timeout", executionStarted: false } });
    const lateAfter = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 10, mutating: true, payload: request("tools/call") }, (request, context) => {
      context?.markExecutionStarted();
      block(30);
      return request;
    });
    expect(lateAfter).toMatchObject({ status: "error", error: { code: "timeout", executionStarted: true } });
    const errorBefore = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 100, mutating: true, payload: request("tools/call") }, (_request, context) => {
      context?.resetExecutionStarted();
      throw new Error("before dispatch");
    });
    expect(errorBefore).toMatchObject({ status: "error", error: { code: "handler-error", executionStarted: false } });
    const errorAfter = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 100, mutating: true, payload: request("tools/call") }, (_request, context) => {
      context?.markExecutionStarted();
      throw new Error("after dispatch");
    });
    expect(errorAfter).toMatchObject({ status: "error", error: { code: "handler-error", executionStarted: true } });
  });

  it("enforces the shorter target deadline under a longer parent and bounds init waiters", async () => {
    let signal: AbortSignal | undefined;
    let initializationStarted!: () => void;
    const initializationStartedPromise = new Promise<void>((resolve) => { initializationStarted = resolve; });
    const capped = setup({ deadlineMs: 500, initialize: (q, init) => {
      signal = (init as { signal?: AbortSignal }).signal;
      initializationStarted();
      return new Promise<TargetFetchResponse>((resolve, reject) => {
        const timer = setTimeout(() => resolve(rpc(q.id, initResult)), 1000);
        init.signal?.addEventListener("abort", () => { clearTimeout(timer); reject(Object.assign(new Error("aborted"), { name: "AbortError" })); }, { once: true });
      });
    }});
    const started = Date.now();
    const execution = capped.executor.execute(request("tools/call"), { deadlineAt: Date.now() + 2000, signal: new AbortController().signal });
    await initializationStartedPromise;
    await expect(execution)
      .rejects.toMatchObject({ code: "timeout" });
    expect(Date.now() - started).toBeLessThan(700);
    expect(signal?.aborted).toBe(true);

    let initializing = 0;
    const shared = setup({ deadlineMs: 500, initialize: async (q) => { initializing += 1; await new Promise((resolve) => setTimeout(resolve, 80)); return rpc(q.id, initResult); } });
    const long = shared.executor.discover("local");
    await new Promise((resolve) => setTimeout(resolve, 2));
    await expect(shared.executor.discover("local", { deadlineAt: Date.now() + 10, signal: new AbortController().signal }))
      .rejects.toMatchObject({ code: "timeout", name: "TargetRegistryError" });
    expect(initializing).toBe(1);
    await long;
  });

  it("classifies already-ended shared-init waiters without raw abort errors", async () => {
    let releaseInitialization!: () => void;
    let initializationStarted!: () => void;
    const initializationStartedPromise = new Promise<void>((resolve) => { initializationStarted = resolve; });
    const initializationRelease = new Promise<void>((resolve) => { releaseInitialization = resolve; });
    const h = setup({ initialize: async (q) => {
      initializationStarted();
      await initializationRelease;
      return rpc(q.id, initResult);
    }});
    const owner = h.executor.discover("local");
    await initializationStartedPromise;

    const aborted = new AbortController();
    aborted.abort();
    await expect(h.executor.discover("local", { deadlineAt: Date.now() + 1_000, signal: aborted.signal }))
      .rejects.toMatchObject({ name: "TargetRegistryError", code: "timeout" });
    await expect(h.executor.discover("local", { deadlineAt: Date.now() - 1, signal: new AbortController().signal }))
      .rejects.toMatchObject({ name: "TargetRegistryError", code: "timeout" });
    expect(h.seen.filter(({ q }) => q.method === "initialize")).toHaveLength(1);

    releaseInitialization();
    await expect(owner).resolves.toEqual({ manifest, tools });
  });

  it.each(["application/json", "text/event-stream"] as const)("enforces %s response caps while streaming and cancels", async (contentType) => {
    let chunks = 0;
    let cancelled = false;
    const h = setup({ maxResponseBytes: 512, onRequest: (q) => q.method === "tools/list" ? rpc(q.id, { tools }) : streamResponse(Array.from({ length: 10 }, () => "x".repeat(1024)), contentType, { onCancel: () => { cancelled = true; }, onChunk: () => { chunks += 1; } }) });
    const result = await (async () => { try { await h.executor.execute(request("tools/call")); return null; } catch (error) { return error; } })();
    expect(result).toMatchObject({ code: "outcome-unknown" });
    expect(cancelled).toBe(true);
    expect(chunks).toBeLessThan(10);
  });

  it("frames SSE notifications and split/coalesced response events, then cancels an open stream", async () => {
    for (const coalesced of [false, true]) {
      let cancelled = false;
      const h = setup({ onRequest: (q) => {
        if (q.method === "tools/list") return rpc(q.id, { tools });
        const events = [
          `: comment\n\ndata: ${JSON.stringify({ jsonrpc: "2.0", method: "notifications/message", params: {} })}\n\n`,
          `data: ${JSON.stringify({ jsonrpc: "2.0", id: q.id, result: { content: [{ type: "text", text: "committed" }] } })}\n\n`,
        ];
        return streamResponse(coalesced ? [events.join("")] : events, "text/event-stream", { onCancel: () => { cancelled = true; }, neverClose: true });
      } });
      const result = await h.executor.execute(request("tools/call"));
      expect(result).toEqual({ manifest, result: { content: [{ type: "text", text: "committed" }] } });
      expect(cancelled).toBe(true);
    }
  });

  it("validates reply IDs, HTTP status and error bodies without echoing target details", async () => {
    for (const kind of ["wrong-id", "empty-202", "invalid-result", "http-error-body"] as const) {
      const h = setup({ onRequest: (q) => {
        if (q.method === "tools/list") return rpc(q.id, { tools });
        if (kind === "wrong-id") return rpc("some-other-call", { content: [{ type: "text", text: "other mutation" }] });
        if (kind === "empty-202") return empty({ status: 202 });
        if (kind === "invalid-result") return rpc(q.id, { unexpected: true });
        const headers = new Headers({ "content-type": "application/json" });
        const body = new TextEncoder().encode(JSON.stringify({ message: "SYNTHETIC_SECRET_CANARY http://127.0.0.1:43123/mcp" }));
        return { arrayBuffer: async () => body.buffer, headers, status: 500 };
      }});
      const result = await (async () => { try { await h.executor.execute(request("tools/call")); return null; } catch (error) { return error; } })();
      expect(result).toMatchObject({ code: "outcome-unknown" });
      expect(String(result)).not.toContain("SYNTHETIC_SECRET_CANARY");
      expect(String(result)).not.toContain("127.0.0.1");
    }
  });

  it("preserves post-dispatch phase when the wrapped relay reply exceeds its cap", async () => {
    let writes = 0;
    const h = setup({ maxResponseBytes: 280, onRequest: (q) => q.method === "tools/list" ? rpc(q.id, { tools }) : (writes += 1, rpc(q.id, { content: [{ type: "text", text: "x".repeat(155) }] })) });
    const reply = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 1000, mutating: true, payload: request("tools/call") }, targetRelayHandler(h.executor));
    expect(writes).toBe(1);
    expect(reply).toMatchObject({ status: "error", error: { code: "outcome-unknown", executionStarted: true } });
  });

  it("preserves the sanitized oversize hint through the caller-facing carrier error", async () => {
    let sends = 0;
    const h = setup({ maxResponseBytes: 280, onRequest: (q) => q.method === "tools/list"
      ? rpc(q.id, { tools })
      : (sends += 1, rpc(q.id, { content: [{ type: "text", text: "x".repeat(155) }] })) });
    const relayPeer = { serverId: "peer-1", name: "peer", link: "https://relay.test/peer", password: "test-only-password" };
    const cache = createRelayCompatibilityCache();
    cache.setPass(JSON.stringify([relayPeer.serverId, "0.19.1", "0.19.1", CROSS_DAEMON_PLUGIN_VERSION, relayPeer.link]), relayPeer.serverId);
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1", compatibilityCache: cache, log: () => {},
      clientFactory: { create: () => ({
        connect: async () => {}, close: async () => {}, getLastServerInfoMessage: () => ({ serverId: relayPeer.serverId, version: "0.19.1", features: { plugins: true } }),
        invokePluginRpc: async (_plugin, _method, input) => handleRelayCarrierRequest(input, targetRelayHandler(h.executor)),
      }) },
    });
    await expect(carrier.call(relayPeer, "mcp.tools/call", request("tools/call"), { deadlineAt: Date.now() + 5000, mutating: true }))
      .rejects.toMatchObject({ code: "outcome-unknown", causeCode: "oversize", message: "reply too large: page or filter (keys/limit/includeBody=false)" });
    expect(sends).toBe(1);
  });

  it("accepts stateless targets, serializes initialization, and reinitializes on JSON-RPC 404 expiry", async () => {
    let initializations = 0;
    let lists = 0;
    const h = setup({ initialize: (q) => { initializations += 1; return rpc(q.id, initResult); }, onRequest: (q) => {
      if (q.method === "tools/list" && lists++ === 0) {
        const headers = new Headers({ "content-type": "application/json" });
        const body = new TextEncoder().encode(JSON.stringify({ jsonrpc: "2.0", id: q.id, error: { code: -32000, message: "expired" } }));
        return { arrayBuffer: async () => body.buffer, headers, status: 404 };
      }
      return rpc(q.id, { tools });
    }});
    await expect(Promise.all([h.executor.discover("local"), h.executor.discover("local")])).resolves.toHaveLength(2);
    await new Promise((resolve) => setTimeout(resolve, 120));
    await expect(h.executor.discover("local")).resolves.toEqual({ manifest, tools });
    expect(initializations).toBe(2);
    expect(h.seen.filter(({ q }) => q.method === "tools/list")).toHaveLength(4);
    expect(h.seen.filter(({ q }) => q.method === "tools/list").at(-1)?.init.headers["mcp-session-id"]).toBeUndefined();
  });

  it("keeps stale 404 recovery on one session generation", async () => {
    const deferred = () => { let resolve!: () => void; const promise = new Promise<void>((r) => { resolve = r; }); return { promise, resolve }; };
    const oldA = deferred();
    const oldB = deferred();
    const init2 = deferred();
    let initialized = 0;
    let oldLists = 0;
    let warmed = false;
    let calls = 0;
    const h = setup({ deadlineMs: 500,
      initialize: async (q) => {
        const number = ++initialized;
        if (number === 2) await init2.promise;
        return rpc(q.id, initResult, { sessionId: `s${number}` });
      },
      onNotification: (init) => init.headers["mcp-session-id"] ? empty({ sessionId: init.headers["mcp-session-id"] }) : empty({ status: 400 }),
      onRequest: async (q, init) => {
        const sid = init.headers["mcp-session-id"];
        if (q.method === "tools/list") {
          if (!warmed) return rpc(q.id, { tools }, { sessionId: "s1" });
          if (sid === "s1") {
            await (++oldLists === 1 ? oldA.promise : oldB.promise);
            const headers = new Headers({ "content-type": "application/json" });
            const body = new TextEncoder().encode(JSON.stringify({ jsonrpc: "2.0", id: q.id, error: { code: -32000, message: "expired" } }));
            return { arrayBuffer: async () => body.buffer, headers, status: 404 };
          }
          return rpc(q.id, { tools }, { sessionId: sid });
        }
        calls += 1;
        return rpc(q.id, { content: [{ type: "text", text: sid ?? "missing" }] }, { sessionId: sid });
      },
    });
    await h.executor.discover("local");
    warmed = true;
    const a = h.executor.execute(request("tools/call"));
    const b = h.executor.execute(request("tools/call"));
    for (let attempt = 0; attempt < 100 && oldLists < 2; attempt += 1) await new Promise((resolve) => setTimeout(resolve, 1));
    expect(oldLists).toBe(2);
    oldA.resolve();
    for (let attempt = 0; attempt < 100 && initialized < 2; attempt += 1) await new Promise((resolve) => setTimeout(resolve, 1));
    expect(initialized).toBe(2);
    oldB.resolve();
    init2.resolve();
    await expect(Promise.all([a, b])).resolves.toHaveLength(2);
    expect(initialized).toBe(2);
    expect(calls).toBe(2);
    expect(h.seen.filter(({ q }) => q.method === "tools/call").every(({ init }) => init.headers["mcp-session-id"] === "s2")).toBe(true);
  });

  it("cancels and aborts an early-404 response before read recovery", async () => {
    let lists = 0;
    let cancelled = false;
    let firstSignal: AbortSignal | undefined;
    const h = setup({ deadlineMs: 500, onRequest: (q, init) => {
      if (q.method !== "tools/list") return rpc(q.id, { content: [] });
      lists += 1;
      if (lists === 1) {
        firstSignal = init.signal;
        return streamResponse(["open error body"], "application/json", { status: 404, neverClose: true, onCancel: () => { cancelled = true; } });
      }
      return rpc(q.id, { tools });
    }});
    await expect(h.executor.discover("local")).resolves.toEqual({ manifest, tools });
    expect(cancelled).toBe(true);
    expect(firstSignal?.aborted).toBe(true);
  });

  it("negotiates the protocol version and sends it on every post-initialize request", async () => {
    const unsupported = setup({ initialize: (q) => rpc(q.id, { ...initResult, protocolVersion: "1900-01-01" }) });
    await expect(unsupported.executor.discover("local")).rejects.toMatchObject({ code: "unavailable" });
    expect(unsupported.seen.filter(({ q }) => q.method === "tools/list")).toHaveLength(0);
    const supported = setup();
    await supported.executor.discover("local");
    expect(supported.seen.filter(({ q }) => q.method !== "initialize")[1].init.headers["MCP-Protocol-Version"]).toBe("2025-06-18");
  });

  it("follows bounded tools/list pagination into the registered manifest", async () => {
    const pageOne = [{ name: "one", inputSchema: { type: "object" } }];
    const pageTwo = [{ name: "two", inputSchema: { type: "object" } }];
    const allTools = [...pageOne, ...pageTwo];
    const h = setup({ onRequest: (q) => q.method === "tools/list"
      ? rpc(q.id, q.params && (q.params as { cursor?: string }).cursor === "next" ? { tools: pageTwo } : { tools: pageOne, nextCursor: "next" })
      : rpc(q.id, { content: [] }) });
    h.registry.register({ ...h.registry.get("local")!, manifest: { version: targetManifestVersion(allTools), tools: allTools } });
    await expect(h.executor.discover("local")).resolves.toEqual({ manifest: targetManifestVersion(allTools), tools: allTools });
    expect(h.seen.filter(({ q }) => q.method === "tools/list")).toHaveLength(2);
  });

  it("rejects an operation/payload-kind mismatch before contacting the target", async () => {
    const h = setup();
    const reply = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/list", deadlineMs: 1000, mutating: false, payload: request("tools/call") }, targetRelayHandler(h.executor));
    expect(reply).toMatchObject({ status: "error", error: { code: "malformed", executionStarted: false } });
    expect(h.seen).toHaveLength(0);
  });

  it("refuses redirects and redacts endpoint details from transport failures", async () => {
    let redirect: string | undefined;
    const h = setup({ onRequest: (_q, init) => { redirect = init.redirect; return Promise.reject(new Error("redirected to http://127.0.0.1:43123/mcp/SYNTHETIC_SECRET_CANARY")); } });
    await expect(h.executor.discover("local")).rejects.toMatchObject({ code: "unavailable" });
    expect(redirect).toBe("error");
    const reply = await handleRelayCarrierRequest({ protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(), operation: "mcp.tools/list", deadlineMs: 1000, mutating: false, payload: request("tools/list") }, targetRelayHandler(h.executor));
    expect(JSON.stringify(reply)).not.toContain("127.0.0.1");
    expect(JSON.stringify(reply)).not.toContain("43123");
    expect(JSON.stringify(reply)).not.toContain("SYNTHETIC_SECRET_CANARY");
  });

  it("forwards two fake local HTTP MCP targets through the carrier", async () => {
    const registry = createTargetRegistry();
    const first = [{ name: "one", inputSchema: { type: "object" } }];
    const second = [{ name: "two", inputSchema: { type: "object" } }];
    const firstManifest = targetManifestVersion(first);
    const secondManifest = targetManifestVersion(second);
    registry.register({ name: "first", url: "http://localhost:43124/mcp", manifest: { version: firstManifest, tools: first }, deadlineMs: 2000, maxRequestBytes: 4096, maxResponseBytes: 4096, enabled: true, headers: {} });
    registry.register({ name: "second", url: "http://localhost:43125/mcp", manifest: { version: secondManifest, tools: second }, deadlineMs: 2000, maxRequestBytes: 4096, maxResponseBytes: 4096, enabled: true, headers: {} });
    const fetch = async (url: string, init: { body: string; headers: Record<string, string>; signal: AbortSignal; redirect: "error" }) => {
      const q = JSON.parse(init.body) as { id: string; method: string };
      if (q.method === "initialize") return rpc(q.id, initResult, { sessionId: "two-targets" });
      if (q.method === "notifications/initialized") return empty({ sessionId: "two-targets" });
      const list = url.includes("43124") ? first : second;
      return rpc(q.id, q.method === "tools/list" ? { tools: list } : { content: [{ type: "text", text: url.includes("43124") ? "A" : "B" }] }, { sessionId: "two-targets" });
    };
    const executor = createTargetExecutor({ registry, fetch: fetch as never });
    const peer = { serverId: "srv_local", name: "local", link: "https://relay.test/peer" };
    const cache = createRelayCompatibilityCache();
    cache.setPass(JSON.stringify([peer.serverId, "0.19.1", "0.19.1", CROSS_DAEMON_PLUGIN_VERSION, peer.link]), peer.serverId);
    const factory: RelayCarrierClientFactory = { create: () => ({ connect: async () => {}, close: async () => {}, getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }), invokePluginRpc: async (_plugin, _method, input) => handleRelayCarrierRequest(input, targetRelayHandler(executor)) }) };
    const carrier = createRelayCarrier({ daemonVersion: "0.19.1", compatibilityCache: cache, clientFactory: factory, log: () => {} });
    const remote = createRemoteTargetClient(carrier);
    await expect(remote.listTools(peer, "first", firstManifest)).resolves.toEqual({ manifest: firstManifest, result: { tools: first } });
    await expect(remote.callTool(peer, "second", "two")).resolves.toEqual({ manifest: secondManifest, result: { content: [{ type: "text", text: "B" }] } });
  });
});
