import { randomBytes, randomUUID } from "node:crypto";
import { watch, type FSWatcher } from "node:fs";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { Socket } from "node:net";
import type { CrossDaemonSettings, Peer } from "../shared/cross-daemon.shared";
import {
  HTTP_TUNNEL_DEFAULT_STREAM_IDLE_TIMEOUT_MS,
  HTTP_TUNNEL_DEFAULT_STREAM_WAIT_MS,
  HTTP_TUNNEL_PROTOCOL_VERSION,
  isValidTunnelRequestPath,
  tunnelHttpOutputSchema,
  tunnelHttpPullOutputSchema,
  type HttpHeaderPair,
  type LocalTunnelConfig,
  type TunnelListenerConfig,
} from "../shared/http-tunnel.shared";
import { isPeerAllowed } from "../shared/peer-access.shared";
import {
  CROSS_DAEMON_PLUGIN_VERSION,
  evaluatePaseoVersion,
  hasCarrierProtocolOverlap,
  RELAY_CARRIER_HELLO_OPERATION,
  RELAY_CARRIER_PROTOCOL_RANGE,
  RELAY_CARRIER_PROTOCOL_VERSION,
  RELAY_COMPATIBILITY,
  relayCarrierHelloReplySchema,
  relayCarrierReplySchema,
  type RelayCompatibility,
} from "../shared/relay-carrier.shared";
import { buildHostRelayWebSocketUrl, parseHostConnectionOffer } from "./host-runtime.server";
import {
  filterForwardHeaders,
  HttpTunnelConfigError,
  readLocalTunnelConfig,
  tunnelConfigPath,
  TUNNEL_CONFIG_FILE,
} from "./http-tunnel-config.server";
import {
  assertLocalRelayCarrierCompatibility,
  createHostDaemonClient,
  formatLocalUnverifiedWarning,
  formatPeerUnverifiedWarning,
  RelayCarrierError,
  type RelayCarrierClient,
  type RelayCarrierClientFactory,
  type RelayCarrierHostProbe,
  type RelayCarrierServerInfo,
  type RelayCompatibilityCache,
} from "./relay-carrier.server";
import type { DaemonIdentity } from "./tools.server";

export interface TunnelPeerClient extends RelayCarrierClient {
  readonly isConnected?: boolean;
  subscribeConnectionStatus?: (listener: (status: { status: string }) => void) => () => void;
}

export interface HttpTunnelListenerManagerOptions {
  stateDir: Promise<string>;
  readSwitchedOnSettings(): Promise<CrossDaemonSettings | null>;
  readPeers(): Promise<Peer[]> | Peer[];
  ownDaemon(): Promise<DaemonIdentity>;
  clientFactory?: RelayCarrierClientFactory;
  compatibility?: RelayCompatibility;
  compatibilityCache: RelayCompatibilityCache;
  hostProbe?: RelayCarrierHostProbe;
  resolveDaemonVersion?: () => Promise<string | null> | string | null;
  pluginVersion?: string;
  readConfig?: (stateDir: string) => LocalTunnelConfig;
  watchConfig?: boolean;
  streamPullWaitMs?: number;
  streamIdleTimeoutMs?: number;
  now?: () => number;
}

interface PoolEntry {
  link: string;
  password: string | undefined;
  connectPromise: Promise<TunnelPeerClient>;
  client?: TunnelPeerClient;
  connected: boolean;
  unsubscribeStatus?: () => void;
  closed: boolean;
}

interface RunningListener {
  config: TunnelListenerConfig;
  server: Server;
  sockets: Set<Socket>;
}

function listenersEqual(a: TunnelListenerConfig, b: TunnelListenerConfig): boolean {
  return (
    a.name === b.name &&
    a.enabled === b.enabled &&
    a.listenHost === b.listenHost &&
    a.listenPort === b.listenPort &&
    a.peer === b.peer &&
    a.target === b.target &&
    a.deadlineMs === b.deadlineMs &&
    a.connectTimeoutMs === b.connectTimeoutMs &&
    a.maxRequestBytes === b.maxRequestBytes &&
    a.maxResponseBytes === b.maxResponseBytes
  );
}

function rpcHeadroomMs(budgetMs: number): number {
  return Math.min(2_000, Math.max(150, Math.floor(budgetMs * 0.5)));
}

function isSseHeaders(pairs: readonly HttpHeaderPair[]): boolean {
  for (const [name, value] of pairs) {
    if (name.toLowerCase() === "content-type" && value.toLowerCase().includes("text/event-stream")) {
      return true;
    }
  }
  return false;
}

function findConfiguredPeer(peers: readonly Peer[], selector: string): Peer | undefined {
  return peers.find((peer) => peer.serverId === selector || peer.name === selector);
}

function writeTextError(res: ServerResponse, status: number, message: string): void {
  if (res.headersSent) {
    res.destroy();
    return;
  }
  const body = JSON.stringify({ error: { message } });
  res.writeHead(status, {
    "content-type": "application/json",
    "content-length": String(Buffer.byteLength(body)),
  });
  res.end(body);
}

function writeResponseHeaders(res: ServerResponse, status: number, pairs: readonly HttpHeaderPair[]): void {
  const grouped = new Map<string, string[]>();
  const displayNames = new Map<string, string>();
  for (const [name, value] of pairs) {
    const lower = name.toLowerCase();
    if (!displayNames.has(lower)) displayNames.set(lower, name);
    const list = grouped.get(lower);
    if (list) list.push(value);
    else grouped.set(lower, [value]);
  }
  for (const [lower, values] of grouped) {
    const name = displayNames.get(lower)!;
    res.setHeader(name, values.length === 1 ? values[0] : values);
  }
  res.statusCode = status;
}

async function readRequestBody(req: IncomingMessage, maxBytes: number): Promise<Buffer> {
  return new Promise<Buffer>((resolve, reject) => {
    const chunks: Buffer[] = [];
    let total = 0;
    let settled = false;
    const fail = (error: Error) => {
      if (settled) return;
      settled = true;
      reject(error);
    };
    req.on("data", (chunk: Buffer) => {
      if (settled) return;
      total += chunk.byteLength;
      if (total > maxBytes) {
        req.pause();
        fail(Object.assign(new Error("Request body exceeds configured limit"), { statusCode: 413 }));
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      if (settled) return;
      settled = true;
      resolve(chunks.length > 0 ? Buffer.concat(chunks, total) : Buffer.alloc(0));
    });
    req.on("aborted", () => fail(Object.assign(new Error("Client request aborted"), { statusCode: 499 })));
    req.on("error", (err) => fail(err));
  });
}

async function awaitWithDeadline<T>(
  promise: Promise<T>,
  timeoutMs: number,
  signal?: AbortSignal,
  timeoutMessage = "Tunnel request timed out",
): Promise<T> {
  if (signal?.aborted) throw Object.assign(new Error("Client disconnected"), { code: "aborted" });
  if (timeoutMs <= 0) throw Object.assign(new Error(timeoutMessage), { code: "timeout" });
  let timer: ReturnType<typeof setTimeout> | undefined;
  let onAbort: (() => void) | undefined;
  try {
    const raceTimeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(Object.assign(new Error(timeoutMessage), { code: "timeout" })), timeoutMs);
    });
    const racers: Promise<T>[] = [promise, raceTimeout];
    if (signal) {
      racers.push(
        new Promise<never>((_, reject) => {
          onAbort = () => reject(Object.assign(new Error("Client disconnected"), { code: "aborted" }));
          signal.addEventListener("abort", onAbort, { once: true });
        }),
      );
    }
    return await Promise.race(racers);
  } finally {
    if (timer) clearTimeout(timer);
    if (onAbort && signal) signal.removeEventListener("abort", onAbort);
  }
}

async function writeChunkWithBackpressure(res: ServerResponse, chunk: Buffer): Promise<void> {
  if (chunk.byteLength === 0 || res.destroyed || res.writableEnded) return;
  if (res.write(chunk)) return;
  await new Promise<void>((resolve) => {
    const onDone = () => {
      res.off("drain", onDone);
      res.off("close", onDone);
      res.off("error", onDone);
      resolve();
    };
    res.once("drain", onDone);
    res.once("close", onDone);
    res.once("error", onDone);
  });
}

export function createHttpTunnelListenerManager(options: HttpTunnelListenerManagerOptions) {
  const clientFactory: RelayCarrierClientFactory = options.clientFactory ?? {
    create: createHostDaemonClient,
  };
  const compatibility = options.compatibility ?? RELAY_COMPATIBILITY;
  const cache = options.compatibilityCache;
  const pluginVersion = options.pluginVersion ?? CROSS_DAEMON_PLUGIN_VERSION;
  const loadConfig = options.readConfig ?? readLocalTunnelConfig;
  const streamPullWaitMs = options.streamPullWaitMs ?? HTTP_TUNNEL_DEFAULT_STREAM_WAIT_MS;
  const streamIdleTimeoutMs = options.streamIdleTimeoutMs ?? HTTP_TUNNEL_DEFAULT_STREAM_IDLE_TIMEOUT_MS;
  const now = options.now ?? Date.now;

  const pool = new Map<string, PoolEntry>();
  const running = new Map<string, RunningListener>();
  let watcher: FSWatcher | null = null;
  let watchTimer: ReturnType<typeof setTimeout> | null = null;
  let reconcileQueue: Promise<void> = Promise.resolve();
  let disposed = false;

  const evictEntry = (serverId: string, entry: PoolEntry) => {
    if (pool.get(serverId) === entry) {
      pool.delete(serverId);
    }
    if (entry.closed) return;
    entry.closed = true;
    entry.unsubscribeStatus?.();
    entry.unsubscribeStatus = undefined;
    void entry.client?.close().catch(() => {});
  };

  const invalidatePeer = (serverId: string) => {
    const entry = pool.get(serverId);
    if (entry) evictEntry(serverId, entry);
  };

  const closeAllPool = () => {
    for (const [serverId, entry] of [...pool]) {
      evictEntry(serverId, entry);
    }
  };

  const verifyHelloAndCapabilities = async (
    client: TunnelPeerClient,
    peer: Peer,
    localVersion: string,
    localWarnUnverified: boolean,
    deadlineAt: number,
  ) => {
    const serverInfo: RelayCarrierServerInfo | null = client.getLastServerInfoMessage();
    const peerVersionCheck = evaluatePaseoVersion(serverInfo?.version ?? null, { peerName: peer.name }, compatibility);
    if (!peerVersionCheck.ok) {
      throw new RelayCarrierError("version-mismatch", peerVersionCheck.reason, undefined, undefined, false, peerVersionCheck.reason);
    }
    if (serverInfo?.features?.plugins !== true) {
      throw new RelayCarrierError("version-mismatch", `peer ${peer.name} does not offer plugin RPC`, undefined, undefined, false);
    }
    if (serverInfo?.serverId !== undefined && serverInfo.serverId !== peer.serverId) {
      throw new RelayCarrierError("version-mismatch", `peer serverId mismatch (${serverInfo.serverId})`, undefined, undefined, false);
    }

    const passKey = JSON.stringify([peer.serverId, peerVersionCheck.version, localVersion, pluginVersion, peer.link]);
    const failKey = JSON.stringify([peer.serverId, peerVersionCheck.version, localVersion, pluginVersion]);
    const cachedFail = cache.getFail(failKey);
    if (cachedFail !== null) {
      throw new RelayCarrierError("version-mismatch", cachedFail, undefined, undefined, false, cachedFail);
    }
    if (cache.getPass(passKey, now())) return;

    const helloNonce = randomBytes(16).toString("hex");
    const helloRequestId = randomUUID();
    const budget = Math.min(compatibility.selfTest.deadlineMs, Math.max(1, deadlineAt - now()));
    const rawHello = await awaitWithDeadline(
      client.invokePluginRpc("cross-daemon", "cross-daemon.relay", {
        protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
        requestId: helloRequestId,
        operation: RELAY_CARRIER_HELLO_OPERATION,
        deadlineMs: budget,
        mutating: false,
        payload: { nonce: helloNonce, protocol: compatibility.carrierProtocol },
      }),
      budget,
      undefined,
      "Relay compatibility check timed out",
    );
    const parsedReply = relayCarrierReplySchema.safeParse(rawHello);
    if (!parsedReply.success || parsedReply.data.requestId !== helloRequestId) {
      throw new RelayCarrierError("malformed", "Invalid carrier.hello reply", helloRequestId);
    }
    if (parsedReply.data.status === "error") {
      if (parsedReply.data.error.code === "unavailable" && compatibility.verifiedPaseoVersions.includes(peerVersionCheck.version)) {
        cache.clearFail(failKey);
        cache.setPass(passKey, peer.serverId, now());
        return;
      }
      const code = parsedReply.data.error.code === "version-mismatch" ? "version-mismatch" : "unavailable";
      if (code === "version-mismatch") {
        cache.setFail(failKey, peer.serverId, parsedReply.data.error.message);
      }
      throw new RelayCarrierError(code, parsedReply.data.error.message, helloRequestId);
    }
    const hello = relayCarrierHelloReplySchema.safeParse(parsedReply.data.payload);
    if (!hello.success || hello.data.nonce !== helloNonce || hello.data.serverId !== peer.serverId) {
      const reason = `relay self-test with ${peer.name} failed`;
      cache.setFail(failKey, peer.serverId, reason);
      throw new RelayCarrierError("version-mismatch", reason, helloRequestId);
    }
    if (!hasCarrierProtocolOverlap(hello.data.protocol, RELAY_CARRIER_PROTOCOL_RANGE)) {
      const reason = `no shared carrier protocol with ${peer.name}`;
      cache.setFail(failKey, peer.serverId, reason);
      throw new RelayCarrierError("version-mismatch", reason, helloRequestId);
    }

    cache.clearFail(failKey);
    cache.setPass(passKey, peer.serverId, now());
    const sessionKey = JSON.stringify([peer.serverId, peerVersionCheck.version, localVersion, peer.link]);
    if (peerVersionCheck.warnUnverified && !cache.hasWarned(`peer:${sessionKey}`)) {
      cache.markWarned(`peer:${sessionKey}`, peer.serverId);
      console.warn(formatPeerUnverifiedWarning(peer.name, peerVersionCheck.version, compatibility.verifiedPaseoVersions));
    }
    if (localWarnUnverified && !cache.hasWarned(`local:${localVersion}`)) {
      cache.markWarned(`local:${localVersion}`, "");
      console.warn(formatLocalUnverifiedWarning(localVersion, compatibility.verifiedPaseoVersions));
    }
  };

  const acquirePeerClient = async (
    peer: Peer,
    connectTimeoutMs: number,
    deadlineAt: number,
  ): Promise<{ client: TunnelPeerClient; evict: () => void }> => {
    const existing = pool.get(peer.serverId);
    if (existing) {
      const linkChanged = existing.link !== peer.link || existing.password !== peer.password;
      const disconnected = existing.connected && existing.client?.isConnected === false;
      if (existing.closed || linkChanged || disconnected) {
        evictEntry(peer.serverId, existing);
      } else {
        const client = await awaitWithDeadline(
          existing.connectPromise,
          Math.max(1, deadlineAt - now()),
          undefined,
          "Peer connection timed out",
        );
        return { client, evict: () => evictEntry(peer.serverId, existing) };
      }
    }

    const entry: PoolEntry = {
      link: peer.link,
      password: peer.password,
      connected: false,
      closed: false,
      connectPromise: Promise.resolve() as unknown as Promise<TunnelPeerClient>,
    };

    const connectAttempt = (async (): Promise<TunnelPeerClient> => {
      const resolvedVersion = options.resolveDaemonVersion ? await options.resolveDaemonVersion() : undefined;
      const localCheck = await assertLocalRelayCarrierCompatibility({
        ...(resolvedVersion !== undefined ? { daemonVersion: resolvedVersion } : {}),
        compatibility,
        hostProbe: options.hostProbe,
      });
      const offer = await parseHostConnectionOffer(peer.link);
      const connection = offer
        ? {
            url: await buildHostRelayWebSocketUrl({
              endpoint: offer.relay.endpoint,
              useTls: offer.relay.useTls !== false,
              serverId: offer.serverId,
              role: "client",
            }),
            e2ee: { enabled: true, daemonPublicKeyB64: offer.daemonPublicKeyB64 },
          }
        : { url: peer.link };
      const connectBudget = Math.min(connectTimeoutMs, Math.max(1, deadlineAt - now()));
      const client = clientFactory.create({
        ...connection,
        clientId: `cross-daemon-tunnel-${randomUUID()}`,
        clientType: "cli",
        password: peer.password,
        connectTimeoutMs: connectBudget,
        reconnect: { enabled: false },
      }) as TunnelPeerClient;
      entry.client = client;
      if (entry.closed) {
        await client.close().catch(() => {});
        throw new Error("Tunnel pool entry closed");
      }
      if (typeof client.subscribeConnectionStatus === "function") {
        let sawConnected = false;
        entry.unsubscribeStatus = client.subscribeConnectionStatus((state) => {
          if (state.status === "connected") {
            sawConnected = true;
          } else if (sawConnected && state.status !== "connecting") {
            evictEntry(peer.serverId, entry);
          }
        });
      }
      await awaitWithDeadline(client.connect(), connectBudget, undefined, "Peer connection timed out");
      entry.connected = true;
      if (entry.closed) {
        await client.close().catch(() => {});
        throw new Error("Tunnel pool entry closed");
      }
      await verifyHelloAndCapabilities(client, peer, localCheck.version, localCheck.warnUnverified, deadlineAt);
      return client;
    })().catch((error) => {
      evictEntry(peer.serverId, entry);
      throw error;
    });

    // Attach a no-op rejection handler so background eviction never triggers unhandledRejection.
    void connectAttempt.catch(() => {});
    entry.connectPromise = connectAttempt;
    pool.set(peer.serverId, entry);

    const client = await awaitWithDeadline(
      connectAttempt,
      Math.max(1, deadlineAt - now()),
      undefined,
      "Peer connection timed out",
    );
    return { client, evict: () => evictEntry(peer.serverId, entry) };
  };

  const handleIncomingRequest = async (listener: TunnelListenerConfig, req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const requestId = randomUUID();
    const rawUrl = req.url || "/";
    if (!isValidTunnelRequestPath(rawUrl)) {
      writeTextError(res, 400, "Invalid request path");
      return;
    }

    let body: Buffer;
    try {
      body = await readRequestBody(req, listener.maxRequestBytes);
    } catch (error) {
      const statusCode = typeof error === "object" && error !== null && typeof Reflect.get(error, "statusCode") === "number"
        ? (Reflect.get(error, "statusCode") as number)
        : 400;
      if (statusCode === 499) return;
      writeTextError(res, statusCode, statusCode === 413 ? "Request body exceeds tunnel limit" : "Failed to read request body");
      return;
    }

    const switchedOn = await options.readSwitchedOnSettings();
    if (!switchedOn) {
      writeTextError(res, 503, "Cross-daemon is switched off");
      return;
    }

    const peers = await options.readPeers();
    const peer = findConfiguredPeer(peers, listener.peer);
    if (!peer || !isPeerAllowed(switchedOn, peer.serverId, "outbound")) {
      writeTextError(res, 503, "Configured tunnel peer is unreachable or blocked");
      return;
    }

    let callerServerId: string;
    try {
      callerServerId = (await options.ownDaemon()).serverId;
    } catch {
      writeTextError(res, 503, "Local daemon identity is unavailable");
      return;
    }

    const clientAbort = new AbortController();
    const onResClose = () => {
      if (!res.writableFinished) clientAbort.abort();
    };
    res.on("close", onResClose);

    const deadlineAt = now() + listener.deadlineMs;
    const method = (req.method || "GET").toUpperCase();
    const forwardedHeaders = filterForwardHeaders(req.rawHeaders, { dropHost: true, dropContentLength: true });

    let acquired: { client: TunnelPeerClient; evict: () => void };
    try {
      acquired = await acquirePeerClient(peer, listener.connectTimeoutMs, deadlineAt);
    } catch (error) {
      res.off("close", onResClose);
      if (clientAbort.signal.aborted) return;
      const isTimeout = typeof error === "object" && error !== null && Reflect.get(error, "code") === "timeout";
      const isCompat = error instanceof RelayCarrierError && error.code === "version-mismatch";
      if (!isCompat) cache.invalidatePeer(peer.serverId);
      writeTextError(
        res,
        isTimeout ? 504 : isCompat ? 503 : 502,
        isTimeout ? "Tunnel peer connection timed out" : isCompat ? "Tunnel peer failed compatibility check" : "Tunnel peer is unreachable",
      );
      return;
    }

    const remainingMs = () => Math.max(0, deadlineAt - now());
    const initialBudgetMs = remainingMs();
    if (initialBudgetMs <= 0) {
      res.off("close", onResClose);
      writeTextError(res, 504, "Tunnel request timed out");
      return;
    }
    try {
      const rawOutput = await awaitWithDeadline(
        acquired.client.invokePluginRpc("cross-daemon", "cross-daemon.tunnel-http", {
          protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
          requestId,
          callerServerId,
          target: listener.target,
          method,
          path: rawUrl,
          headers: forwardedHeaders,
          bodyBase64: body.toString("base64"),
          deadlineMs: initialBudgetMs,
          maxResponseBytes: listener.maxResponseBytes,
        }),
        initialBudgetMs + rpcHeadroomMs(initialBudgetMs),
        clientAbort.signal,
        "Tunnel HTTP request timed out",
      );

      const parsed = tunnelHttpOutputSchema.safeParse(rawOutput);
      if (!parsed.success || parsed.data.requestId !== requestId) {
        acquired.evict();
        writeTextError(res, 502, "Tunnel peer returned an unusable response");
        return;
      }

      const reply = parsed.data;
      if (reply.kind === "error") {
        writeTextError(res, reply.status, reply.message);
        return;
      }

      if (reply.kind === "complete") {
        const replyBody = Buffer.from(reply.bodyBase64, "base64");
        try {
          writeResponseHeaders(res, reply.status, reply.headers);
        } catch {
          writeTextError(res, 502, "Tunnel peer returned invalid response headers");
          return;
        }
        if (method === "HEAD" || reply.status === 204 || reply.status === 304) {
          res.end();
        } else {
          res.setHeader("content-length", String(replyBody.byteLength));
          res.end(replyBody);
        }
        return;
      }

      // Streamed response (SSE / Streamable HTTP): write headers and initial chunk immediately, then pull.
      const sseResponse = isSseHeaders(reply.headers);
      const initialChunk = Buffer.from(reply.chunkBase64, "base64");
      let receivedBytes = initialChunk.byteLength;
      if (!sseResponse && receivedBytes > listener.maxResponseBytes) {
        void awaitWithDeadline(
          acquired.client.invokePluginRpc("cross-daemon", "cross-daemon.tunnel-http-close", {
            protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
            callerServerId,
            streamId: reply.streamId,
          }),
          2_000,
        ).catch(() => {});
        writeTextError(res, 502, "Target response exceeds size limit");
        return;
      }
      try {
        writeResponseHeaders(res, reply.status, reply.headers);
      } catch {
        writeTextError(res, 502, "Tunnel peer returned invalid response headers");
        return;
      }
      res.flushHeaders?.();
      await writeChunkWithBackpressure(res, initialChunk);

      if (reply.done) {
        res.end();
        return;
      }

      let streamDone = false;
      let lastDataAt = now();
      try {
        while (!streamDone && !clientAbort.signal.aborted && !disposed) {
          let pullWait: number;
          let pullRpcBudget: number;
          if (sseResponse) {
            const idleRem = lastDataAt + streamIdleTimeoutMs - now();
            if (idleRem <= 0) break;
            pullWait = Math.min(streamPullWaitMs, idleRem);
            pullRpcBudget = pullWait + 5_000;
          } else {
            const rem = deadlineAt - now();
            if (rem <= 0) break;
            pullWait = Math.min(streamPullWaitMs, rem);
            pullRpcBudget = Math.min(pullWait + 5_000, rem + rpcHeadroomMs(rem));
          }
          const pullRequestId = randomUUID();
          const pullRaw = await awaitWithDeadline(
            acquired.client.invokePluginRpc("cross-daemon", "cross-daemon.tunnel-http-pull", {
              protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
              requestId: pullRequestId,
              callerServerId,
              streamId: reply.streamId,
              waitMs: pullWait,
            }),
            pullRpcBudget,
            clientAbort.signal,
            "Tunnel stream pull timed out",
          );
          const pullParsed = tunnelHttpPullOutputSchema.safeParse(pullRaw);
          if (!pullParsed.success || pullParsed.data.requestId !== pullRequestId) {
            acquired.evict();
            res.destroy();
            return;
          }
          if (pullParsed.data.kind === "error") {
            res.destroy();
            return;
          }
          const chunk = Buffer.from(pullParsed.data.chunkBase64, "base64");
          if (chunk.byteLength > 0) {
            lastDataAt = now();
            receivedBytes += chunk.byteLength;
            if (!sseResponse && receivedBytes > listener.maxResponseBytes) {
              res.destroy();
              return;
            }
          }
          await writeChunkWithBackpressure(res, chunk);
          streamDone = pullParsed.data.done;
        }
        if (streamDone && !res.destroyed && !res.writableEnded) {
          res.end();
        } else if (!res.destroyed && !res.writableEnded) {
          res.destroy();
        }
      } finally {
        if (!streamDone) {
          void awaitWithDeadline(
            acquired.client.invokePluginRpc("cross-daemon", "cross-daemon.tunnel-http-close", {
              protocolVersion: HTTP_TUNNEL_PROTOCOL_VERSION,
              callerServerId,
              streamId: reply.streamId,
            }),
            2_000,
          ).catch(() => {});
        }
      }
    } catch (error) {
      if (clientAbort.signal.aborted) return;
      const code = typeof error === "object" && error !== null ? Reflect.get(error, "code") : undefined;
      acquired.evict();
      cache.invalidatePeer(peer.serverId);
      if (res.headersSent) {
        res.destroy();
        return;
      }
      writeTextError(
        res,
        code === "timeout" ? 504 : 502,
        code === "timeout" ? "Tunnel request timed out" : "Tunnel relay call failed",
      );
    } finally {
      res.off("close", onResClose);
    }
  };

  const stopListener = async (name: string): Promise<void> => {
    const entry = running.get(name);
    if (!entry) return;
    running.delete(name);
    for (const socket of entry.sockets) socket.destroy();
    entry.sockets.clear();
    entry.server.closeAllConnections?.();
    await new Promise<void>((resolve) => {
      entry.server.close(() => resolve());
    });
  };

  const startListener = async (config: TunnelListenerConfig): Promise<void> => {
    if (config.listenHost !== "127.0.0.1" && config.listenHost !== "::1") {
      throw new Error(`Refusing non-loopback tunnel listenHost: ${config.listenHost}`);
    }
    const sockets = new Set<Socket>();
    const server = createServer((req, res) => {
      void handleIncomingRequest(config, req, res).catch(() => {
        if (!res.headersSent) writeTextError(res, 500, "Internal tunnel error");
        else res.destroy();
      });
    });
    server.on("connection", (socket) => {
      sockets.add(socket);
      socket.on("close", () => sockets.delete(socket));
    });
    server.on("error", (error) => {
      console.error(`cross-daemon: tunnel listener ${config.name} error: ${error.message}`);
    });
    await new Promise<void>((resolve, reject) => {
      const onListenError = (error: Error) => {
        server.off("listening", onListen);
        reject(error);
      };
      const onListen = () => {
        server.off("error", onListenError);
        resolve();
      };
      server.once("error", onListenError);
      server.once("listening", onListen);
      server.listen(config.listenPort, config.listenHost);
    });
    running.set(config.name, { config, server, sockets });
  };

  const reconcileNow = async (): Promise<void> => {
    if (disposed) {
      await Promise.all([...running.keys()].map(stopListener));
      closeAllPool();
      return;
    }
    const switchedOn = await options.readSwitchedOnSettings();
    let config: LocalTunnelConfig | null = null;
    if (switchedOn) {
      try {
        config = loadConfig(await options.stateDir);
      } catch (error) {
        if (error instanceof HttpTunnelConfigError) {
          console.error(`cross-daemon: ${error.message}`);
        }
        config = null;
      }
    }

    const desired = new Map<string, TunnelListenerConfig>();
    if (switchedOn && config && config.enabled) {
      for (const listener of config.listeners) {
        if (listener.enabled) desired.set(listener.name, listener);
      }
    }

    if (desired.size === 0) {
      closeAllPool();
    } else if (switchedOn && pool.size > 0) {
      const peers = await options.readPeers();
      const peerIds = new Set(peers.map((p) => p.serverId));
      for (const [serverId, entry] of [...pool]) {
        if (!peerIds.has(serverId) || !isPeerAllowed(switchedOn, serverId, "outbound")) {
          evictEntry(serverId, entry);
        }
      }
    }

    if (watcher === null && options.watchConfig !== false && !disposed) {
      void startConfigWatch();
    }

    for (const [name, current] of [...running]) {
      const next = desired.get(name);
      if (!next || !listenersEqual(current.config, next)) {
        await stopListener(name);
      }
    }

    for (const [name, next] of desired) {
      if (disposed) break;
      if (!running.has(name)) {
        try {
          await startListener(next);
        } catch (error) {
          console.error(
            `cross-daemon: failed to bind tunnel listener ${name} on ${next.listenHost}:${next.listenPort}: ${
              error instanceof Error ? error.message : String(error)
            }`,
          );
        }
      }
    }
  };

  const reconcile = (): Promise<void> => {
    const next = reconcileQueue.then(reconcileNow);
    reconcileQueue = next.catch(() => {});
    return next;
  };

  const startConfigWatch = async () => {
    if (options.watchConfig === false || disposed) return;
    try {
      const dir = await options.stateDir;
      if (disposed) return;
      watcher = watch(dir, (_event, filename) => {
        if (disposed) return;
        if (filename && filename !== TUNNEL_CONFIG_FILE) return;
        if (watchTimer) clearTimeout(watchTimer);
        watchTimer = setTimeout(() => {
          watchTimer = null;
          void reconcile();
        }, 50);
      });
      watcher.unref?.();
      watcher.on("error", () => {});
    } catch {
      // Directory may not exist yet in isolated tests; settings.subscribe and explicit reconcile still run.
    }
  };

  if (options.watchConfig !== false) {
    void startConfigWatch();
  }

  const activeListeners = () =>
    [...running.entries()].map(([name, entry]) => {
      const address = entry.server.address();
      return {
        name,
        listenHost: entry.config.listenHost,
        listenPort: typeof address === "object" && address !== null ? address.port : entry.config.listenPort,
        peer: entry.config.peer,
        target: entry.config.target,
      };
    });

  const dispose = async (): Promise<void> => {
    disposed = true;
    if (watchTimer) {
      clearTimeout(watchTimer);
      watchTimer = null;
    }
    if (watcher) {
      watcher.close();
      watcher = null;
    }
    await reconcile();
  };

  return {
    reconcile,
    invalidatePeer,
    closeAllPool,
    activeListeners,
    poolSize: () => pool.size,
    configPath: async () => tunnelConfigPath(await options.stateDir),
    dispose,
  };
}
