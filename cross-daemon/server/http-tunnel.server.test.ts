import { chmodSync, mkdirSync, readdirSync, readFileSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { createConnection } from "node:net";
import { join } from "node:path";
import { randomBytes, randomUUID } from "node:crypto";
import type { PaseoApi } from "@getpaseo/client";
import type { PluginServerContext, PluginSettingsState } from "@getpaseo/plugin/server";
import { afterEach, describe, expect, it, vi } from "vitest";
import { crossDaemonSettings, type CrossDaemonSettings, type Peer } from "../shared/cross-daemon.shared";
import {
  HTTP_TUNNEL_PROTOCOL_VERSION,
  isLoopbackTargetBaseUrl,
  isValidTunnelRequestPath,
  localTunnelConfigSchema,
} from "../shared/http-tunnel.shared";
import {
  CROSS_DAEMON_PLUGIN_VERSION,
  RELAY_CARRIER_HELLO_OPERATION,
  RELAY_CARRIER_PROTOCOL_RANGE,
  relayCarrierHelloRequestSchema,
} from "../shared/relay-carrier.shared";
import { registerCrossDaemon } from "./cross-daemon.server";
import { readLocalTunnelConfig, resolveTunnelTargetUrl, TUNNEL_CONFIG_FILE } from "./http-tunnel-config.server";
import { createHttpTunnelForwarder } from "./http-tunnel-forwarder.server";
import { createHttpTunnelListenerManager } from "./http-tunnel-listener.server";
import { createHostDaemonClient, createRelayCompatibilityCache, handleRelayCarrierRequest, type RelayCarrierClientFactory } from "./relay-carrier.server";
import { makeTempDir } from "./temp-dir.test-support";

type State = PluginSettingsState<typeof crossDaemonSettings.schema>;
const ready = (values: Partial<CrossDaemonSettings>, revision = "r1"): Extract<State, { status: "ready" }> => ({
  status: "ready",
  revision,
  values: crossDaemonSettings.schema.parse(values),
});

const testDaemonKey = randomBytes(32);

const peerAIdentity = { name: "peer-a", serverId: "srv_peer_a", version: "0.22.4" };
const peerBIdentity = { name: "peer-b", serverId: "srv_peer_b", version: "0.21.5" };
const peerBOfferPayload = Buffer.from(
  JSON.stringify({
    v: 2,
    serverId: peerBIdentity.serverId,
    daemonPublicKeyB64: Buffer.alloc(32, 7).toString("base64"),
    relay: { endpoint: "relay.test:443", useTls: true },
  }),
).toString("base64url");
const peerB: Peer = {
  serverId: peerBIdentity.serverId,
  name: peerBIdentity.name,
  link: `https://app.paseo.sh/#offer=${peerBOfferPayload}`,
  password: "relay-secret-password",
};

const stops: (() => Promise<void>)[] = [];
afterEach(async () => {
  await Promise.all(stops.splice(0).map((stop) => stop().catch(() => {})));
  vi.restoreAllMocks();
});

async function reserveLoopbackPort(): Promise<number> {
  const srv = createServer();
  await new Promise<void>((resolve) => srv.listen(0, "127.0.0.1", () => resolve()));
  const address = srv.address();
  const port = typeof address === "object" && address !== null ? address.port : 0;
  await new Promise<void>((resolve) => srv.close(() => resolve()));
  return port;
}

async function startTestHttpTarget(
  handler: (req: IncomingMessage, res: ServerResponse, body: Buffer) => void | Promise<void>,
): Promise<{ url: string; port: number; close: () => Promise<void> }> {
  const sockets = new Set<import("node:net").Socket>();
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      void Promise.resolve(handler(req, res, Buffer.concat(chunks))).catch((err) => {
        if (!res.headersSent) {
          res.statusCode = 500;
          res.end(String(err));
        } else {
          res.destroy();
        }
      });
    });
  });
  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const address = server.address();
  const port = typeof address === "object" && address !== null ? address.port : 0;
  const close = async () => {
    for (const s of sockets) s.destroy();
    server.closeAllConnections?.();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  stops.push(close);
  return { url: `http://127.0.0.1:${port}`, port, close };
}

function startPluginInstance(opts: {
  identity: { name: string; serverId: string; version?: string };
  initialState: State;
  storedPeers?: Peer[];
  tunnelConfig?: unknown;
  tunnelConfigRaw?: string;
  tunnelConfigMode?: number;
  clientFactory?: RelayCarrierClientFactory;
  watchTunnelConfig?: boolean;
}) {
  const stateDir = join(makeTempDir("cd-tunnel-"), "cross-daemon");
  mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  writeFileSync(join(stateDir, "peers.json"), JSON.stringify(opts.storedPeers ?? []), { mode: 0o600 });
  if (opts.tunnelConfigRaw !== undefined) {
    writeFileSync(join(stateDir, TUNNEL_CONFIG_FILE), opts.tunnelConfigRaw, { mode: opts.tunnelConfigMode ?? 0o600 });
  } else if (opts.tunnelConfig !== undefined) {
    writeFileSync(join(stateDir, TUNNEL_CONFIG_FILE), JSON.stringify(opts.tunnelConfig), { mode: opts.tunnelConfigMode ?? 0o600 });
  }

  let state = opts.initialState;
  const listeners = new Set<(next: State) => void | Promise<void>>();
  const handlers = new Map<string, (input: unknown) => unknown>();
  const hooks = new Map<string, (input: { request: unknown }) => unknown>();
  const context = {
    paseo: { config: { get: async () => ({ config: { relay: { enabled: true }, providers: {} } }) } } as unknown as PaseoApi,
  };
  const server = {
    registerSettings: () => ({
      read: async () => state,
      subscribe: (listener: (next: State) => void | Promise<void>) => {
        listeners.add(listener);
        return () => listeners.delete(listener);
      },
    }),
    handle: (contract: { name: string }, handler: (input: unknown, ctx: unknown) => unknown) =>
      handlers.set(contract.name, (input) => handler(input, context)),
    registerProvider: () => {},
    on: () => () => {},
    before: (name: string, hook: (input: { request: unknown }) => unknown) => hooks.set(name, hook),
  } as unknown as PluginServerContext;

  const peerAOfferPayload = Buffer.from(
    JSON.stringify({
      v: 2,
      serverId: opts.identity.serverId,
      daemonPublicKeyB64: Buffer.alloc(32, 9).toString("base64"),
      relay: { endpoint: "relay.test:443", useTls: true },
    }),
  ).toString("base64url");

  const dispose = registerCrossDaemon(server, {
    readOwnPeer: async () => ({
      serverId: opts.identity.serverId,
      name: opts.identity.name,
      link: `https://app.paseo.sh/#offer=${peerAOfferPayload}`,
    }),
    stateDir: Promise.resolve(stateDir),
    daemonSecretKey: Promise.resolve(testDaemonKey),
    cli: {
      run: async () => "[]",
      runLocal: async () => "[]",
    },
    ownDaemon: async () => opts.identity,
    ...(opts.clientFactory ? { clientFactory: opts.clientFactory } : {}),
    hostProbe: () => ({}),
    watchTunnelConfig: opts.watchTunnelConfig ?? false,
  });
  stops.push(async () => {
    await dispose();
  });

  return {
    stateDir,
    handlers,
    call: async (name: string, input: unknown) => handlers.get(name)!(input),
    switchTo: async (next: State) => {
      state = next;
      await Promise.all([...listeners].map((listener) => listener(next)));
    },
    writeTunnelConfig: (config: unknown) => {
      writeFileSync(join(stateDir, TUNNEL_CONFIG_FILE), JSON.stringify(config), { mode: 0o600 });
      chmodSync(join(stateDir, TUNNEL_CONFIG_FILE), 0o600);
    },
    createAgent: async (config: object) => hooks.get("agent.create")!({ request: { config } }),
    callTool: async (name: string, args: object) => {
      const reply = await new Promise<string>((resolve, reject) => {
        let body = "";
        const socket = createConnection(join(stateDir, "tools.sock"));
        socket.setEncoding("utf8");
        socket.on("data", (chunk) => (body += chunk));
        socket.on("end", () => resolve(body));
        socket.on("error", reject);
        socket.end(JSON.stringify({ type: "call", name, arguments: args, callerAgentId: null }));
      });
      return JSON.parse(reply);
    },
    dispose,
  };
}

function createBridgeClientFactory(
  targetPlugin: ReturnType<typeof startPluginInstance>,
  options: {
    peerVersion?: string | null;
    peerServerId?: string;
    onConnect?: () => void;
    overrideInvoke?: (method: string, input: unknown, next: () => Promise<unknown>) => Promise<unknown>;
  } = {},
): RelayCarrierClientFactory {
  let connectCount = 0;
  let closed = false;
  let connected = false;
  const statusListeners = new Set<(status: { status: string }) => void>();
  const peerVersion = options.peerVersion === undefined ? peerBIdentity.version! : options.peerVersion;
  const peerServerId = options.peerServerId ?? peerBIdentity.serverId;

  const factory: RelayCarrierClientFactory & {
    connectCount: () => number;
    simulateDisconnect: () => void;
  } = {
    connectCount: () => connectCount,
    simulateDisconnect: () => {
      connected = false;
      for (const listener of statusListeners) listener({ status: "disconnected" });
    },
    create: () => {
      let localClosed = false;
      return {
        get isConnected() {
          return connected && !localClosed && !closed;
        },
        subscribeConnectionStatus(listener: (status: { status: string }) => void) {
          statusListeners.add(listener);
          return () => statusListeners.delete(listener);
        },
        async connect() {
          options.onConnect?.();
          connectCount += 1;
          connected = true;
          for (const listener of statusListeners) listener({ status: "connected" });
        },
        async close() {
          localClosed = true;
        },
        getLastServerInfoMessage: () => ({
          serverId: peerServerId,
          ...(peerVersion === null ? {} : { version: peerVersion }),
          features: { plugins: true },
        }),
        async invokePluginRpc(_pluginId, method, input) {
          const forward = async () => {
            if (
              method === "cross-daemon.relay" &&
              typeof input === "object" &&
              input !== null &&
              Reflect.get(input, "operation") === RELAY_CARRIER_HELLO_OPERATION
            ) {
              return handleRelayCarrierRequest(input, (req) => {
                const parsed = relayCarrierHelloRequestSchema.parse(req.payload);
                return {
                  nonce: parsed.nonce,
                  serverId: peerServerId,
                  protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                  plugin: CROSS_DAEMON_PLUGIN_VERSION,
                  paseo: peerVersion ?? "unknown",
                  operations: [RELAY_CARRIER_HELLO_OPERATION, "mcp.tools/list", "mcp.tools/call"],
                };
              });
            }
            return targetPlugin.call(method, input);
          };
          if (options.overrideInvoke) return options.overrideInvoke(method, input, forward);
          return forward();
        },
      };
    },
  };
  return factory;
}

async function waitForListener(port: number, host = "127.0.0.1"): Promise<void> {
  for (let i = 0; i < 40; i += 1) {
    const ok = await new Promise<boolean>((resolve) => {
      const sock = createConnection(port, host);
      sock.on("connect", () => {
        sock.destroy();
        resolve(true);
      });
      sock.on("error", () => resolve(false));
    });
    if (ok) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error(`listener on ${host}:${port} did not become ready`);
}

async function expectPortClosed(port: number, host = "127.0.0.1"): Promise<void> {
  await expect(
    new Promise<void>((resolve, reject) => {
      const sock = createConnection(port, host);
      sock.on("connect", () => {
        sock.destroy();
        resolve();
      });
      sock.on("error", reject);
    }),
  ).rejects.toThrow();
}

describe("http-tunnel config & security validation (criteria 1, 5, 6)", () => {
  it("rejects wildcard and non-loopback listen hosts, non-loopback target URLs, and path escapes", () => {
    for (const badHost of ["0.0.0.0", "::", "*", "192.168.1.10", "example.com"]) {
      expect(() =>
        localTunnelConfigSchema.parse({
          version: 1,
          enabled: true,
          listeners: [{ name: "svc", listenHost: badHost, listenPort: 43199, peer: peerBIdentity.serverId, target: "example-service" }],
        }),
      ).toThrow();
    }

    for (const badTarget of [
      "http://example.com:43101",
      "http://10.0.0.5:43101",
      "http://user:pass@127.0.0.1:43101",
      "http://127.0.0.1:43101/?query=1",
      "http://127.0.0.1:43101/#frag",
    ]) {
      expect(isLoopbackTargetBaseUrl(badTarget)).toBe(false);
    }

    for (const badPath of ["//evil.com/steal", "relative", "/bad\r\nHeader: x", "/bad\\path", "/\t/evil.com"]) {
      expect(isValidTunnelRequestPath(badPath)).toBe(false);
      expect(() => resolveTunnelTargetUrl("http://127.0.0.1:43101", badPath)).toThrow();
    }
    expect(() => resolveTunnelTargetUrl("http://127.0.0.1:43101/api", "/../admin")).toThrow();
    expect(resolveTunnelTargetUrl("http://127.0.0.1:43101", "/api/v1/items?id=1").href).toBe(
      "http://127.0.0.1:43101/api/v1/items?id=1",
    );
  });

  it("enforces owner-only 0600 permissions and rejects symlinks on tunnels.json", () => {
    const dir = makeTempDir("cd-tunnel-perm-");
    const file = join(dir, TUNNEL_CONFIG_FILE);
    writeFileSync(file, JSON.stringify({ version: 1, enabled: true, listeners: [], routes: [] }), { mode: 0o644 });
    chmodSync(file, 0o644);
    expect(() => readLocalTunnelConfig(dir)).toThrow(/permissions/);

    const linkDir = makeTempDir("cd-tunnel-sym-");
    const realFile = join(linkDir, "real.json");
    writeFileSync(realFile, JSON.stringify({ version: 1, enabled: true, listeners: [], routes: [] }), { mode: 0o600 });
    symlinkSync(realFile, join(linkDir, TUNNEL_CONFIG_FILE));
    expect(() => readLocalTunnelConfig(linkDir)).toThrow();
  });
});

describe("http-tunnel end-to-end forwarding, concurrency, SSE, failure, and recovery", () => {
  it("forwards HTTP API faithfully incl. Authorization, Mcp-Session-Id, query, status, and >= 4 MiB bodies (criteria 1, 2, 6)", async () => {
    const target = await startTestHttpTarget((req, res, body) => {
      if (req.url?.startsWith("/api/v1/echo")) {
        res.statusCode = 201;
        res.setHeader("content-type", "application/json");
        res.setHeader("mcp-session-id", req.headers["mcp-session-id"] ?? "");
        res.setHeader("x-echo-auth", req.headers.authorization ?? "");
        res.end(JSON.stringify({ method: req.method, url: req.url, bytes: body.byteLength, sample: body.subarray(0, 16).toString("utf8") }));
        return;
      }
      if (req.url === "/big-reply") {
        const payload = Buffer.alloc(4 * 1024 * 1024 + 16_384, 0x61);
        res.statusCode = 200;
        res.setHeader("content-type", "application/octet-stream");
        res.end(payload);
        return;
      }
      if (req.url === "/redirect") {
        res.statusCode = 302;
        res.setHeader("location", "http://127.0.0.1:9999/elsewhere");
        res.end();
        return;
      }
      res.statusCode = 404;
      res.end("not found");
    });

    const listenPort = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [
          {
            name: "example-service",
            enabled: true,
            targetUrl: target.url,
            allowedPeers: [peerAIdentity.serverId],
          },
        ],
      },
    });
    const bridge = createBridgeClientFactory(targetNode);
    startPluginInstance({
      identity: peerAIdentity,
      initialState: ready({ enabled: true }),
      storedPeers: [peerB],
      clientFactory: bridge,
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          {
            name: "local-service",
            enabled: true,
            listenHost: "127.0.0.1",
            listenPort,
            peer: peerBIdentity.serverId,
            target: "example-service",
          },
        ],
      },
    });
    await waitForListener(listenPort);

    // 4 MiB + 8 KiB request body with Authorization and Mcp-Session-Id.
    const bigReq = Buffer.concat([Buffer.from("HEADER_123456789"), Buffer.alloc(4 * 1024 * 1024 + 8192, 0x7a)]);
    const postRes = await fetch(`http://127.0.0.1:${listenPort}/api/v1/echo?filter=open`, {
      method: "POST",
      headers: {
        Authorization: "Bearer slot-007-token",
        "Mcp-Session-Id": "mcp-sess-abc",
        "content-type": "application/octet-stream",
      },
      body: bigReq,
    });
    expect(postRes.status).toBe(201);
    expect(postRes.headers.get("mcp-session-id")).toBe("mcp-sess-abc");
    expect(postRes.headers.get("x-echo-auth")).toBe("Bearer slot-007-token");
    expect(await postRes.json()).toEqual({
      method: "POST",
      url: "/api/v1/echo?filter=open",
      bytes: bigReq.byteLength,
      sample: "HEADER_123456789",
    });

    // >= 4 MiB response body passes intact.
    const bigReplyRes = await fetch(`http://127.0.0.1:${listenPort}/big-reply`);
    expect(bigReplyRes.status).toBe(200);
    const bigReplyBuf = Buffer.from(await bigReplyRes.arrayBuffer());
    expect(bigReplyBuf.byteLength).toBe(4 * 1024 * 1024 + 16_384);
    expect(bigReplyBuf[0]).toBe(0x61);
    expect(bigReplyBuf[bigReplyBuf.byteLength - 1]).toBe(0x61);

    // Redirects are passed through, not followed.
    const redirRes = await fetch(`http://127.0.0.1:${listenPort}/redirect`, { redirect: "manual" });
    expect(redirRes.status).toBe(302);
    expect(redirRes.headers.get("location")).toBe("http://127.0.0.1:9999/elsewhere");
  });

  it("streams SSE / Streamable HTTP responses live and aborts upstream on client disconnect (criterion 2)", async () => {
    let upstreamClosed = false;
    const target = await startTestHttpTarget((req, res) => {
      if (req.url === "/mcp-sse-long") {
        res.statusCode = 200;
        res.setHeader("content-type", "text/event-stream");
        res.setHeader("mcp-session-id", "sse-sess-1");
        res.flushHeaders();
        res.write("event: message\ndata: {\"n\":1}\n\n");
        const t1 = setTimeout(() => {
          if (!res.destroyed) res.write("event: message\ndata: {\"n\":2}\n\n");
        }, 70);
        const t2 = setTimeout(() => {
          if (!res.destroyed) res.end("event: message\ndata: {\"n\":3}\n\n");
        }, 140);
        res.on("close", () => {
          upstreamClosed = true;
          clearTimeout(t1);
          clearTimeout(t2);
        });
        return;
      }
      if (req.url === "/mcp-sse-infinite") {
        res.statusCode = 200;
        res.setHeader("content-type", "text/event-stream");
        res.flushHeaders();
        res.write("event: ping\ndata: 1\n\n");
        const interval = setInterval(() => {
          if (!res.destroyed) res.write("event: ping\ndata: 2\n\n");
        }, 50);
        res.on("close", () => {
          upstreamClosed = true;
          clearInterval(interval);
        });
        return;
      }
      res.statusCode = 404;
      res.end();
    });

    const listenPort = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId] }],
      },
    });
    startPluginInstance({
      identity: peerAIdentity,
      initialState: ready({ enabled: true }),
      storedPeers: [peerB],
      clientFactory: createBridgeClientFactory(targetNode),
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort, peer: peerBIdentity.serverId, target: "example-service" },
        ],
      },
    });
    await waitForListener(listenPort);

    const sseRes = await fetch(`http://127.0.0.1:${listenPort}/mcp-sse-long`, {
      headers: { Accept: "text/event-stream", Authorization: "Bearer slot-sse" },
    });
    expect(sseRes.status).toBe(200);
    expect(sseRes.headers.get("content-type")).toContain("text/event-stream");
    expect(sseRes.headers.get("mcp-session-id")).toBe("sse-sess-1");
    const sseText = await sseRes.text();
    expect(sseText).toContain('{"n":1}');
    expect(sseText).toContain('{"n":2}');
    expect(sseText).toContain('{"n":3}');

    // Client disconnect cancels upstream SSE stream promptly.
    upstreamClosed = false;
    const ac = new AbortController();
    const infRes = await fetch(`http://127.0.0.1:${listenPort}/mcp-sse-infinite`, { signal: ac.signal });
    const reader = infRes.body!.getReader();
    const first = await reader.read();
    expect(Buffer.from(first.value!).toString("utf8")).toContain("event: ping");
    ac.abort();
    await reader.cancel().catch(() => {});
    for (let i = 0; i < 40 && !upstreamClosed; i += 1) await new Promise((r) => setTimeout(r, 20));
    expect(upstreamClosed).toBe(true);
  });

  it("handles >= 40 concurrent clients with distinct tokens and zero cross-talk (criterion 3)", async () => {
    const target = await startTestHttpTarget(async (req, res, body) => {
      const jitterMs = Number(req.headers["x-delay-ms"] ?? "0");
      if (jitterMs > 0) await new Promise((r) => setTimeout(r, jitterMs));
      res.statusCode = 200;
      res.setHeader("content-type", "application/json");
      res.setHeader("mcp-session-id", String(req.headers["mcp-session-id"] ?? ""));
      res.end(
        JSON.stringify({
          auth: req.headers.authorization,
          session: req.headers["mcp-session-id"],
          body: JSON.parse(body.toString("utf8")),
        }),
      );
    });

    const listenPort = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId] }],
      },
    });
    const bridge = createBridgeClientFactory(targetNode) as ReturnType<typeof createBridgeClientFactory> & { connectCount: () => number };
    startPluginInstance({
      identity: peerAIdentity,
      initialState: ready({ enabled: true }),
      storedPeers: [peerB],
      clientFactory: bridge,
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort, peer: peerBIdentity.serverId, target: "example-service" },
        ],
      },
    });
    await waitForListener(listenPort);

    const clientCount = 45;
    const connectsBefore = bridge.connectCount();
    const results = await Promise.all(
      Array.from({ length: clientCount }, async (_, index) => {
        const token = `Bearer slot-${String(index + 1).padStart(3, "0")}-secret`;
        const session = `session-${index + 1}`;
        const delay = ((clientCount - index) % 7) * 3;
        const response = await fetch(`http://127.0.0.1:${listenPort}/api/v1/items`, {
          method: "POST",
          headers: {
            Authorization: token,
            "Mcp-Session-Id": session,
            "x-delay-ms": String(delay),
            "content-type": "application/json",
          },
          body: JSON.stringify({ client: index + 1 }),
        });
        expect(response.status).toBe(200);
        expect(response.headers.get("mcp-session-id")).toBe(session);
        const json = (await response.json()) as { auth: string; session: string; body: { client: number } };
        return { index: index + 1, token, session, json };
      }),
    );

    for (const item of results) {
      expect(item.json).toEqual({
        auth: item.token,
        session: item.session,
        body: { client: item.index },
      });
    }
    // Single-flight pool opens one shared connection for all 45 concurrent requests.
    expect(bridge.connectCount() - connectsBefore).toBe(1);
  });

  it("enforces allowlists on the forwarder (authorized peer only) and never acts as an open proxy (criterion 1)", async () => {
    const target = await startTestHttpTarget((_req, res) => {
      res.statusCode = 200;
      res.end("ok");
    });
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true, peerAccess: { srv_blocked: { inbound: false } } }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId, "srv_blocked"] }],
      },
    });

    // Unlisted peer is rejected 403.
    const unlisted = await targetNode.call("cross-daemon.tunnel-http", {
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: "srv_stranger",
      target: "example-service",
      method: "GET",
      path: "/api/v1/health",
      headers: [],
      bodyBase64: "",
      deadlineMs: 5000,
      maxResponseBytes: 1024,
    });
    expect(unlisted).toMatchObject({ kind: "error", status: 403, code: "forbidden" });

    // Inbound-blocked peer in cross-daemon settings is also rejected 403.
    const blocked = await targetNode.call("cross-daemon.tunnel-http", {
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: "srv_blocked",
      target: "example-service",
      method: "GET",
      path: "/api/v1/health",
      headers: [],
      bodyBase64: "",
      deadlineMs: 5000,
      maxResponseBytes: 1024,
    });
    expect(blocked).toMatchObject({ kind: "error", status: 403, code: "forbidden" });
  });

  it("bounds failure latency on relay outage/hang/EPIPE and self-recovers automatically (criterion 4)", async () => {
    const target = await startTestHttpTarget((_req, res) => {
      res.statusCode = 200;
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ ok: true }));
    });
    const listenPort = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId] }],
      },
    });

    let mode: "ok" | "down" | "hang" | "epipe" = "down";
    const bridge = createBridgeClientFactory(targetNode, {
      overrideInvoke: async (method, _input, next) => {
        if (method === "cross-daemon.tunnel-http") {
          if (mode === "hang") return new Promise(() => {});
          if (mode === "epipe") throw new Error("write EPIPE");
        }
        return next();
      },
      onConnect: () => {
        if (mode === "down") throw new Error("Cannot connect to daemon at relay://relay.paseo.sh:443: Data route unavailable");
      },
    });

    startPluginInstance({
      identity: peerAIdentity,
      initialState: ready({ enabled: true }),
      storedPeers: [peerB],
      clientFactory: bridge,
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          {
            name: "local-service",
            enabled: true,
            listenHost: "127.0.0.1",
            listenPort,
            peer: peerBIdentity.serverId,
            target: "example-service",
            deadlineMs: 250,
            connectTimeoutMs: 150,
          },
        ],
      },
    });
    await waitForListener(listenPort);

    // 1. Peer/relay down -> fast 502.
    const downRes = await fetch(`http://127.0.0.1:${listenPort}/api/v1/health`);
    expect(downRes.status).toBe(502);

    // 2. Relay recovers -> automatic self-recovery with no restart.
    mode = "ok";
    const ok1 = await fetch(`http://127.0.0.1:${listenPort}/api/v1/health`);
    expect(ok1.status).toBe(200);
    expect(await ok1.json()).toEqual({ ok: true });

    // 3. Silent hang -> bounded 504 within configured deadline (never hangs 45+ min).
    mode = "hang";
    const t0 = Date.now();
    const hangRes = await fetch(`http://127.0.0.1:${listenPort}/api/v1/health`);
    expect(hangRes.status).toBe(504);
    expect(Date.now() - t0).toBeLessThan(1000);

    // 4. EPIPE -> fast 502 and self-recovery again.
    mode = "epipe";
    const epipeRes = await fetch(`http://127.0.0.1:${listenPort}/api/v1/health`);
    expect(epipeRes.status).toBe(502);

    mode = "ok";
    const ok2 = await fetch(`http://127.0.0.1:${listenPort}/api/v1/health`);
    expect(ok2.status).toBe(200);
  });

  const secretCanary = "CANARY_BEARER_SECRET_TOKEN_987654";
  it("never leaks Authorization tokens or passwords to logs or plugin files (criterion 5)", async () => {
    const logMessages: string[] = [];
    vi.spyOn(console, "log").mockImplementation((...args) => logMessages.push(args.map(String).join(" ")));
    vi.spyOn(console, "info").mockImplementation((...args) => logMessages.push(args.map(String).join(" ")));
    vi.spyOn(console, "warn").mockImplementation((...args) => logMessages.push(args.map(String).join(" ")));
    vi.spyOn(console, "error").mockImplementation((...args) => logMessages.push(args.map(String).join(" ")));

    const canaryToken = secretCanary;
    const target = await startTestHttpTarget((req, res) => {
      if (req.url === "/fail") {
        res.statusCode = 401;
        res.end("unauthorized");
        return;
      }
      res.statusCode = 200;
      res.end("ok");
    });
    const listenPort = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId] }],
      },
    });
    const callerNode = startPluginInstance({
      identity: peerAIdentity,
      initialState: ready({ enabled: true }),
      storedPeers: [],
      clientFactory: createBridgeClientFactory(targetNode),
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          {
            name: "local-service",
            enabled: true,
            listenHost: "127.0.0.1",
            listenPort,
            peer: peerBIdentity.serverId,
            target: "example-service",
          },
        ],
      },
    });
    await callerNode.call("cross-daemon.set-peers", { peers: [peerB], answeredServerIds: [peerB.serverId] });
    await waitForListener(listenPort);

    await fetch(`http://127.0.0.1:${listenPort}/ok`, { headers: { Authorization: `Bearer ${canaryToken}` } });
    await fetch(`http://127.0.0.1:${listenPort}/fail`, { headers: { Authorization: `Bearer ${canaryToken}` } });

    const allLogs = logMessages.join("\n");
    expect(allLogs).not.toContain(canaryToken);
    expect(allLogs).not.toContain(peerB.password!);

    for (const dir of [targetNode.stateDir, callerNode.stateDir]) {
      for (const file of readdirSync(dir)) {
        const full = join(dir, file);
        if (!statSync(full).isFile()) continue;
        const content = readFileSync(full, "utf8");
        expect(content).not.toContain(canaryToken);
        expect(content).not.toContain(peerB.password!);
      }
    }
  });

  it("supports off switch and port reconfiguration without changing other cross-daemon features (criteria 6, 7)", async () => {
    const target = await startTestHttpTarget((_req, res) => {
      res.statusCode = 200;
      res.end("ok");
    });
    const portA = await reserveLoopbackPort();
    const portB = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId] }],
      },
    });
    const callerNode = startPluginInstance({
      identity: peerAIdentity,
      initialState: ready({ enabled: true }),
      storedPeers: [peerB],
      clientFactory: createBridgeClientFactory(targetNode),
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort: portA, peer: peerBIdentity.serverId, target: "example-service" },
        ],
      },
    });
    await waitForListener(portA);

    // Existing cross-daemon tools continue working normally.
    await expect(callerNode.callTool("list_daemons", {})).resolves.toEqual({
      text: JSON.stringify({ daemons: [{ name: "peer-b", serverId: "srv_peer_b" }] }),
    });

    // Reconfigure port via config file + settings refresh.
    callerNode.writeTunnelConfig({
      version: 1,
      enabled: true,
      listeners: [
        { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort: portB, peer: peerBIdentity.serverId, target: "example-service" },
      ],
    });
    await callerNode.switchTo(ready({ enabled: true }, "r2"));
    await waitForListener(portB);
    await expectPortClosed(portA);
    expect((await fetch(`http://127.0.0.1:${portB}/health`)).status).toBe(200);

    // Off switch via tunnels.json enabled = false removes listener while leaving other cross-daemon tools unchanged.
    callerNode.writeTunnelConfig({
      version: 1,
      enabled: false,
      listeners: [
        { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort: portB, peer: peerBIdentity.serverId, target: "example-service" },
      ],
    });
    await callerNode.switchTo(ready({ enabled: true }, "r3"));
    await expectPortClosed(portB);
    await expect(callerNode.callTool("list_daemons", {})).resolves.toEqual({
      text: JSON.stringify({ daemons: [{ name: "peer-b", serverId: "srv_peer_b" }] }),
    });

    // Re-enable tunnels.json, then verify master crossDaemonSettings.enabled = false also removes the listener.
    callerNode.writeTunnelConfig({
      version: 1,
      enabled: true,
      listeners: [
        { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort: portB, peer: peerBIdentity.serverId, target: "example-service" },
      ],
    });
    await callerNode.switchTo(ready({ enabled: true }, "r4"));
    await waitForListener(portB);
    await callerNode.switchTo(ready({ enabled: false }, "r5"));
    await expectPortClosed(portB);
    await expect(callerNode.callTool("list_daemons", {})).resolves.toMatchObject({
      text: expect.stringContaining("No other daemon is reachable"),
    });
  });

  it("watches tunnels.json for live off-switch and port updates without settings events", async () => {
    const target = await startTestHttpTarget((_req, res) => {
      res.statusCode = 200;
      res.end("ok");
    });
    const port1 = await reserveLoopbackPort();
    const port2 = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId] }],
      },
    });
    const callerNode = startPluginInstance({
      identity: peerAIdentity,
      initialState: ready({ enabled: true }),
      storedPeers: [peerB],
      clientFactory: createBridgeClientFactory(targetNode),
      watchTunnelConfig: true,
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort: port1, peer: peerBIdentity.serverId, target: "example-service" },
        ],
      },
    });
    await waitForListener(port1);
    expect((await fetch(`http://127.0.0.1:${port1}/health`)).status).toBe(200);

    // Edit tunnels.json on disk to switch ports without any settings event.
    callerNode.writeTunnelConfig({
      version: 1,
      enabled: true,
      listeners: [
        { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort: port2, peer: peerBIdentity.serverId, target: "example-service" },
      ],
    });
    await waitForListener(port2);
    await expectPortClosed(port1);

    // Edit tunnels.json on disk to disable without any settings event.
    callerNode.writeTunnelConfig({
      version: 1,
      enabled: false,
      listeners: [
        { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort: port2, peer: peerBIdentity.serverId, target: "example-service" },
      ],
    });
    for (let i = 0; i < 40; i += 1) {
      const closed = await new Promise<boolean>((resolve) => {
        const sock = createConnection(port2, "127.0.0.1");
        sock.on("connect", () => {
          sock.destroy();
          resolve(false);
        });
        sock.on("error", () => resolve(true));
      });
      if (closed) break;
      await new Promise((r) => setTimeout(r, 25));
    }
    await expectPortClosed(port2);
  });

  it("handles mixed Paseo versions via capability gate and records >= 50-call latency (criterion 8)", async () => {
    const warnings: string[] = [];
    vi.spyOn(console, "warn").mockImplementation((...args) => warnings.push(args.map(String).join(" ")));

    const target = await startTestHttpTarget((_req, res, body) => {
      res.statusCode = 200;
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ ok: true, size: body.byteLength }));
    });
    const listenPort = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity, // 0.21.5 (unverified, >= 0.19.1)
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId] }],
      },
    });
    startPluginInstance({
      identity: peerAIdentity, // 0.22.4 (unverified, >= 0.19.1)
      initialState: ready({ enabled: true }),
      storedPeers: [peerB],
      clientFactory: createBridgeClientFactory(targetNode, { peerVersion: "0.21.5" }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          { name: "local-service", enabled: true, listenHost: "127.0.0.1", listenPort, peer: peerBIdentity.serverId, target: "example-service" },
        ],
      },
    });
    await waitForListener(listenPort);

    const latenciesMs: number[] = [];
    const totalCalls = 60;
    for (let i = 0; i < totalCalls; i += 1) {
      const t0 = performance.now();
      const res = await fetch(`http://127.0.0.1:${listenPort}/api/v1/items`, {
        method: "POST",
        headers: { Authorization: "Bearer slot-001", "content-type": "application/json" },
        body: JSON.stringify({ call: i }),
      });
      expect(res.status).toBe(200);
      await res.json();
      latenciesMs.push(performance.now() - t0);
    }

    const sorted = [...latenciesMs].sort((a, b) => a - b);
    const medianMs = sorted[Math.floor(sorted.length / 2)];
    const p95Ms = sorted[Math.min(sorted.length - 1, Math.ceil(sorted.length * 0.95) - 1)];
    console.info(`HTTP tunnel latency (${totalCalls} calls): median=${medianMs.toFixed(2)}ms p95=${p95Ms.toFixed(2)}ms`);

    expect(latenciesMs.length).toBeGreaterThanOrEqual(50);
    expect(medianMs).toBeGreaterThan(0);
    expect(p95Ms).toBeGreaterThanOrEqual(medianMs);
    expect(warnings.some((w) => w.includes("0.21.5") || w.includes("0.22.4"))).toBe(true);

    // Peer below minPaseoVersion (0.19.1) is refused fail-closed.
    const oldPort = await reserveLoopbackPort();
    startPluginInstance({
      identity: { name: "legacy-peer", serverId: "srv_legacy", version: "0.20.2" },
      initialState: ready({ enabled: true }),
      storedPeers: [peerB],
      clientFactory: createBridgeClientFactory(targetNode, { peerVersion: "0.18.0" }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          { name: "legacy-service", enabled: true, listenHost: "127.0.0.1", listenPort: oldPort, peer: peerBIdentity.serverId, target: "example-service" },
        ],
      },
    });
    await waitForListener(oldPort);
    const refused = await fetch(`http://127.0.0.1:${oldPort}/api/v1/health`);
    expect(refused.status).toBe(503);
  });
});

describe("http-tunnel round-2 hardening and regressions", () => {
  it("enforces deadlineMs and maxResponseBytes when a non-SSE response promotes to a stream (B1)", async () => {
    const target = await startTestHttpTarget((req, res) => {
      if (req.url === "/stall-after-first-byte") {
        res.statusCode = 200;
        res.setHeader("content-type", "application/json");
        res.flushHeaders();
        setTimeout(() => {
          if (!res.destroyed) res.write("{");
        }, 10);
        // Intentionally never ends.
        return;
      }
      if (req.url === "/oversize-after-promote") {
        res.statusCode = 200;
        res.setHeader("content-type", "application/octet-stream");
        res.flushHeaders();
        setTimeout(() => {
          if (!res.destroyed) res.write("A");
        }, 10);
        setTimeout(() => {
          if (!res.destroyed) res.end(Buffer.alloc(32 * 1024, 0x42));
        }, 150);
        return;
      }
      res.statusCode = 404;
      res.end();
    });

    const stateDir = makeTempDir("cd-b1-");
    const forwarder = createHttpTunnelForwarder({
      stateDir: Promise.resolve(stateDir),
      readSwitchedOnSettings: async () => crossDaemonSettings.schema.parse({ enabled: true }),
      readConfig: () => ({
        version: 1,
        enabled: true,
        listeners: [],
        routes: [
          {
            name: "example-service",
            enabled: true,
            targetUrl: target.url,
            allowedPeers: [peerAIdentity.serverId],
            deadlineMs: 300,
            maxRequestBytes: 1024 * 1024,
            maxResponseBytes: 1024,
          },
        ],
      }),
      nonSseStreamThresholdMs: 60,
      streamIdleTimeoutMs: 5000,
    });
    stops.push(async () => forwarder.dispose());

    // 1. Stalled non-SSE stream after promotion hits 504 timeout at deadlineMs instead of hanging.
    const t0 = Date.now();
    const initial = await forwarder.handleHttp({
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: peerAIdentity.serverId,
      target: "example-service",
      method: "GET",
      path: "/stall-after-first-byte",
      headers: [],
      bodyBase64: "",
      deadlineMs: 300,
      maxResponseBytes: 1024,
    });
    expect(initial.kind).toBe("stream");
    if (initial.kind !== "stream") throw new Error("expected promoted stream");

    const pullResult = await forwarder.handlePull({
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: peerAIdentity.serverId,
      streamId: initial.streamId,
      waitMs: 5000,
    });
    expect(pullResult).toMatchObject({ kind: "error", status: 504, code: "timeout" });
    expect(Date.now() - t0).toBeLessThan(1000);
    expect(forwarder.activeStreamCount()).toBe(0);

    // 2. Oversize non-SSE payload after promotion fails with 502 oversize instead of bypassing maxResponseBytes.
    const oversizeInitial = await forwarder.handleHttp({
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: peerAIdentity.serverId,
      target: "example-service",
      method: "GET",
      path: "/oversize-after-promote",
      headers: [],
      bodyBase64: "",
      deadlineMs: 2000,
      maxResponseBytes: 1024,
    });
    expect(oversizeInitial.kind).toBe("stream");
    if (oversizeInitial.kind !== "stream") throw new Error("expected promoted stream");

    const oversizePull = await forwarder.handlePull({
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: peerAIdentity.serverId,
      streamId: oversizeInitial.streamId,
      waitMs: 2000,
    });
    expect(oversizePull).toMatchObject({ kind: "error", status: 502, code: "oversize" });
    expect(forwarder.activeStreamCount()).toBe(0);
  });

  it("bounds the listener pull loop by deadlineMs for non-SSE and streamIdleTimeoutMs for SSE (B1)", async () => {
    const listenPort = await reserveLoopbackPort();
    let closeCalls = 0;
    const manager = createHttpTunnelListenerManager({
      stateDir: Promise.resolve(makeTempDir("cd-b1-listener-")),
      readSwitchedOnSettings: async () => crossDaemonSettings.schema.parse({ enabled: true }),
      readPeers: () => [peerB],
      ownDaemon: async () => peerAIdentity,
      resolveDaemonVersion: () => peerAIdentity.version!,
      compatibilityCache: createRelayCompatibilityCache(),
      hostProbe: () => ({}),
      watchConfig: false,
      streamPullWaitMs: 50,
      streamIdleTimeoutMs: 180,
      readConfig: () => ({
        version: 1,
        enabled: true,
        listeners: [
          {
            name: "local-service",
            enabled: true,
            listenHost: "127.0.0.1",
            listenPort,
            peer: peerBIdentity.serverId,
            target: "example-service",
            deadlineMs: 220,
            connectTimeoutMs: 500,
            maxRequestBytes: 1024 * 1024,
            maxResponseBytes: 1024 * 1024,
          },
        ],
        routes: [],
      }),
      clientFactory: {
        create: () => ({
          isConnected: true,
          async connect() {},
          async close() {},
          getLastServerInfoMessage: () => ({
            serverId: peerBIdentity.serverId,
            version: peerBIdentity.version,
            features: { plugins: true },
          }),
          async invokePluginRpc(_pluginId, method, input) {
            if (method === "cross-daemon.relay") {
              const req = input as { requestId: string; payload: { nonce: string } };
              return {
                status: "ok",
                protocolVersion: 1,
                requestId: req.requestId,
                payload: {
                  nonce: req.payload.nonce,
                  serverId: peerBIdentity.serverId,
                  protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                  plugin: CROSS_DAEMON_PLUGIN_VERSION,
                  paseo: peerBIdentity.version,
                  operations: [RELAY_CARRIER_HELLO_OPERATION],
                },
              };
            }
            if (method === "cross-daemon.tunnel-http") {
              const req = input as { requestId: string; path: string };
              const isSse = req.path === "/sse-silent";
              return {
                kind: "stream",
                requestId: req.requestId,
                streamId: randomUUID(),
                status: 200,
                headers: [["content-type", isSse ? "text/event-stream" : "application/json"]],
                chunkBase64: Buffer.from(isSse ? "event: start\ndata: 1\n\n" : "{").toString("base64"),
                done: false,
              };
            }
            if (method === "cross-daemon.tunnel-http-pull") {
              const req = input as { requestId: string; waitMs: number };
              await new Promise((r) => setTimeout(r, Math.min(req.waitMs, 40)));
              return { kind: "chunk", requestId: req.requestId, chunkBase64: "", done: false };
            }
            if (method === "cross-daemon.tunnel-http-close") {
              closeCalls += 1;
              return { closed: true };
            }
            throw new Error(`unexpected RPC ${method}`);
          },
        }),
      },
    });
    stops.push(() => manager.dispose());
    await manager.reconcile();
    await waitForListener(listenPort);

    const t0 = Date.now();
    await expect(
      fetch(`http://127.0.0.1:${listenPort}/non-sse-infinite`).then((r) => r.text()),
    ).rejects.toThrow();
    expect(Date.now() - t0).toBeLessThan(1000);
    expect(closeCalls).toBeGreaterThanOrEqual(1);

    const sseStart = Date.now();
    await expect(
      fetch(`http://127.0.0.1:${listenPort}/sse-silent`).then((r) => r.text()),
    ).rejects.toThrow();
    expect(Date.now() - sseStart).toBeLessThan(1000);
  });

  it("handles prototype-key headers safely and isolates invalid header errors without evicting shared connections (B2, N5)", async () => {
    const target = await startTestHttpTarget(async (req, res) => {
      if (req.url === "/slow") {
        await new Promise((r) => setTimeout(r, 400));
        if (!res.destroyed) {
          res.statusCode = 200;
          res.end("late");
        }
        return;
      }
      res.statusCode = 200;
      res.setHeader("content-type", "application/json");
      res.end(
        JSON.stringify({
          toStringHeader: req.headers.tostring ?? null,
          constructorHeader: req.headers.constructor ?? null,
          valueOfHeader: req.headers.valueof ?? null,
        }),
      );
    });
    const listenPort = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [
          {
            name: "example-service",
            enabled: true,
            targetUrl: target.url,
            allowedPeers: [peerAIdentity.serverId],
            deadlineMs: 180,
          },
        ],
      },
    });
    const bridge = createBridgeClientFactory(targetNode) as ReturnType<typeof createBridgeClientFactory> & { connectCount: () => number };
    startPluginInstance({
      identity: peerAIdentity,
      initialState: ready({ enabled: true }),
      storedPeers: [peerB],
      clientFactory: bridge,
      tunnelConfig: {
        version: 1,
        enabled: true,
        listeners: [
          {
            name: "local-service",
            enabled: true,
            listenHost: "127.0.0.1",
            listenPort,
            peer: peerBIdentity.serverId,
            target: "example-service",
            deadlineMs: 180,
          },
        ],
      },
    });
    await waitForListener(listenPort);

    // 1. Prototype-named headers must not pull Object.prototype methods onto outgoing wire headers.
    const protoRes = await fetch(`http://127.0.0.1:${listenPort}/proto`, {
      headers: {
        toString: "alpha",
        constructor: "beta",
        valueOf: "gamma",
      },
    });
    expect(protoRes.status).toBe(200);
    expect(await protoRes.json()).toEqual({
      toStringHeader: "alpha",
      constructorHeader: "beta",
      valueOfHeader: "gamma",
    });

    // 2. Invalid headers in direct RPC return 400 malformed instead of throwing and evicting shared connection.
    const invalidTokenReply = await targetNode.call("cross-daemon.tunnel-http", {
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: peerAIdentity.serverId,
      target: "example-service",
      method: "GET",
      path: "/api/v1/health",
      headers: [["Bad Header", "1"]],
      bodyBase64: "",
      deadlineMs: 1000,
      maxResponseBytes: 1024,
    });
    expect(invalidTokenReply).toMatchObject({ kind: "error", status: 400, code: "malformed" });

    const invalidCharReply = await targetNode.call("cross-daemon.tunnel-http", {
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: peerAIdentity.serverId,
      target: "example-service",
      method: "GET",
      path: "/api/v1/health",
      headers: [["X-Test", "val\u0100"]],
      bodyBase64: "",
      deadlineMs: 1000,
      maxResponseBytes: 1024,
    });
    expect(invalidCharReply).toMatchObject({ kind: "error", status: 400, code: "malformed" });

    // 3. Single upstream timeout returns 504 without evicting the shared peer connection (N5).
    const connectsBefore = bridge.connectCount();
    const slowRes = await fetch(`http://127.0.0.1:${listenPort}/slow`);
    expect(slowRes.status).toBe(504);
    const fastRes = await fetch(`http://127.0.0.1:${listenPort}/fast`);
    expect(fastRes.status).toBe(200);
    expect(bridge.connectCount()).toBe(connectsBefore);
  });

  it("evicts idle dropped connections proactively via real createHostDaemonClient connection state (N6)", async () => {
    const target = await startTestHttpTarget((_req, res) => {
      res.statusCode = 200;
      res.end("ok");
    });
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId] }],
      },
    });

    type Status = { status: string };
    let createdCount = 0;
    let activeInstance: { drop: () => void } | null = null;
    const mockDaemonClientLoader = async () => {
      class RealisticDaemonClient {
        private state: Status = { status: "idle" };
        private readonly listeners = new Set<(s: Status) => void>();
        get isConnected() {
          return this.state.status === "connected";
        }
        subscribeConnectionStatus(listener: (s: Status) => void) {
          this.listeners.add(listener);
          listener(this.state);
          return () => this.listeners.delete(listener);
        }
        private setState(next: Status) {
          this.state = next;
          for (const l of this.listeners) l(next);
        }
        async connect() {
          createdCount += 1;
          activeInstance = {
            drop: () => this.setState({ status: "disconnected" }),
          };
          this.setState({ status: "connecting" });
          await new Promise((r) => setTimeout(r, 25));
          this.setState({ status: "connected" });
        }
        async close() {
          this.setState({ status: "disposed" });
        }
        getLastServerInfoMessage() {
          return { serverId: peerBIdentity.serverId, version: peerBIdentity.version, features: { plugins: true } };
        }
        async invokePluginRpc(_pluginId: string, method: string, input: unknown) {
          if (!this.isConnected) {
            throw new Error("Daemon connection lost");
          }
          if (
            method === "cross-daemon.relay" &&
            typeof input === "object" &&
            input !== null &&
            Reflect.get(input, "operation") === RELAY_CARRIER_HELLO_OPERATION
          ) {
            return handleRelayCarrierRequest(input, (req) => {
              const parsed = relayCarrierHelloRequestSchema.parse(req.payload);
              return {
                nonce: parsed.nonce,
                serverId: peerBIdentity.serverId,
                protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                plugin: CROSS_DAEMON_PLUGIN_VERSION,
                paseo: peerBIdentity.version!,
                operations: [RELAY_CARRIER_HELLO_OPERATION],
              };
            });
          }
          return targetNode.call(method, input);
        }
      }
      return { DaemonClient: RealisticDaemonClient } as never;
    };

    const listenPort = await reserveLoopbackPort();
    const manager = createHttpTunnelListenerManager({
      stateDir: Promise.resolve(makeTempDir("cd-n6-")),
      readSwitchedOnSettings: async () => crossDaemonSettings.schema.parse({ enabled: true }),
      readPeers: () => [peerB],
      ownDaemon: async () => peerAIdentity,
      resolveDaemonVersion: () => peerAIdentity.version!,
      compatibilityCache: createRelayCompatibilityCache(),
      hostProbe: () => ({}),
      watchConfig: false,
      readConfig: () => ({
        version: 1,
        enabled: true,
        listeners: [
          {
            name: "local-service",
            enabled: true,
            listenHost: "127.0.0.1",
            listenPort,
            peer: peerBIdentity.serverId,
            target: "example-service",
            deadlineMs: 2000,
            connectTimeoutMs: 1000,
            maxRequestBytes: 1024 * 1024,
            maxResponseBytes: 1024 * 1024,
          },
        ],
        routes: [],
      }),
      clientFactory: {
        create: (cfg) => createHostDaemonClient(cfg, mockDaemonClientLoader),
      },
    });
    stops.push(() => manager.dispose());
    await manager.reconcile();
    await waitForListener(listenPort);

    // Concurrent requests during async connect() share one connection (must not evict while connecting).
    const [r1, r2] = await Promise.all([
      fetch(`http://127.0.0.1:${listenPort}/one`),
      fetch(`http://127.0.0.1:${listenPort}/two`),
    ]);
    expect(r1.status).toBe(200);
    expect(r2.status).toBe(200);
    expect(createdCount).toBe(1);
    expect(manager.poolSize()).toBe(1);

    // Simulate idle connection drop: pool entry must be evicted proactively before next request.
    activeInstance!.drop();
    expect(manager.poolSize()).toBe(0);

    // Very next request reconnects immediately and succeeds 200 on first try (no 502).
    const r3 = await fetch(`http://127.0.0.1:${listenPort}/after-drop`);
    expect(r3.status).toBe(200);
    expect(createdCount).toBe(2);
    expect(manager.poolSize()).toBe(1);
  });

  it("rejects unconfigured or outbound-blocked peers at the listener with 503 and evicts blocked pool entries", async () => {
    const target = await startTestHttpTarget((_req, res) => {
      res.statusCode = 200;
      res.end("ok");
    });
    const listenPort = await reserveLoopbackPort();
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [{ name: "example-service", enabled: true, targetUrl: target.url, allowedPeers: [peerAIdentity.serverId] }],
      },
    });

    let peersList: Peer[] = [];
    let settings = crossDaemonSettings.schema.parse({ enabled: true });
    const manager = createHttpTunnelListenerManager({
      stateDir: Promise.resolve(makeTempDir("cd-outbound-503-")),
      readSwitchedOnSettings: async () => settings,
      readPeers: () => peersList,
      ownDaemon: async () => peerAIdentity,
      resolveDaemonVersion: () => peerAIdentity.version!,
      compatibilityCache: createRelayCompatibilityCache(),
      hostProbe: () => ({}),
      watchConfig: false,
      clientFactory: createBridgeClientFactory(targetNode),
      readConfig: () => ({
        version: 1,
        enabled: true,
        listeners: [
          {
            name: "local-service",
            enabled: true,
            listenHost: "127.0.0.1",
            listenPort,
            peer: peerBIdentity.serverId,
            target: "example-service",
            deadlineMs: 2000,
            connectTimeoutMs: 1000,
            maxRequestBytes: 1024 * 1024,
            maxResponseBytes: 1024 * 1024,
          },
        ],
        routes: [],
      }),
    });
    stops.push(() => manager.dispose());
    await manager.reconcile();
    await waitForListener(listenPort);

    // 1. Unconfigured peer returns 503.
    const missingRes = await fetch(`http://127.0.0.1:${listenPort}/health`);
    expect(missingRes.status).toBe(503);

    // 2. Configured and allowed peer succeeds 200 and populates pool.
    peersList = [peerB];
    const okRes = await fetch(`http://127.0.0.1:${listenPort}/health`);
    expect(okRes.status).toBe(200);
    expect(manager.poolSize()).toBe(1);

    // 3. Outbound-blocked peer returns 503 and reconcile evicts its pooled connection.
    settings = crossDaemonSettings.schema.parse({
      enabled: true,
      peerAccess: { [peerB.serverId]: { outbound: false } },
    });
    await manager.reconcile();
    expect(manager.poolSize()).toBe(0);
    const blockedRes = await fetch(`http://127.0.0.1:${listenPort}/health`);
    expect(blockedRes.status).toBe(503);
  });

  it("rejects CONNECT method and oversize base64 payloads cleanly (N7)", async () => {
    const target = await startTestHttpTarget((_req, res) => {
      res.statusCode = 200;
      res.end("ok");
    });
    const targetNode = startPluginInstance({
      identity: peerBIdentity,
      initialState: ready({ enabled: true }),
      tunnelConfig: {
        version: 1,
        enabled: true,
        routes: [
          {
            name: "example-service",
            enabled: true,
            targetUrl: target.url,
            allowedPeers: [peerAIdentity.serverId],
            maxRequestBytes: 16,
          },
        ],
      },
    });

    const connectReply = await targetNode.call("cross-daemon.tunnel-http", {
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: peerAIdentity.serverId,
      target: "example-service",
      method: "CONNECT",
      path: "/api/v1/health",
      headers: [],
      bodyBase64: "",
      deadlineMs: 1000,
      maxResponseBytes: 1024,
    });
    expect(connectReply).toMatchObject({ kind: "error", status: 400, code: "malformed" });

    const oversizeReply = await targetNode.call("cross-daemon.tunnel-http", {
      protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
      requestId: randomUUID(),
      callerServerId: peerAIdentity.serverId,
      target: "example-service",
      method: "POST",
      path: "/api/v1/items",
      headers: [],
      bodyBase64: Buffer.alloc(32, 0x61).toString("base64"),
      deadlineMs: 1000,
      maxResponseBytes: 1024,
    });
    expect(oversizeReply).toMatchObject({ kind: "error", status: 413, code: "oversize" });
  });
});
