import { describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  assertLocalRelayCarrierCompatibility,
  createHostDaemonClient,
  createRelayCarrier,
  createRelayCompatibilityCache,
  handleRelayCarrierRequest,
  readLocalClientSdkVersion,
  readLocalDaemonVersion,
  readPackageVersionFromEntrypoint,
  relayCarrierErrorReply,
  RelayCarrierError,
  resetLocalHostProbeCache,
  selfTestPeer,
  type RelayCarrierClient,
  type RelayCarrierClientFactory,
  type RelayCompatibilityCache,
} from "./relay-carrier.server";
import { importHostPackage } from "./host-runtime.server";
import {
  CROSS_DAEMON_PLUGIN_VERSION,
  RELAY_CARRIER_HELLO_OPERATION,
  RELAY_CARRIER_MAX_DEADLINE_MS,
  RELAY_CARRIER_MAX_RESPONSE_BYTES,
  RELAY_CARRIER_PROTOCOL_RANGE,
  RELAY_CARRIER_PROTOCOL_VERSION,
  RELAY_COMPATIBILITY,
  relayCarrierHelloRequestSchema,
  relayCarrierTestTrigger,
  type RelayCompatibility,
} from "../shared/relay-carrier.shared";

// Run with neither the daemon (process.argv[1]) nor the working directory able to resolve the host SDK.
async function withoutHostSdk(run: () => Promise<void>): Promise<void> {
  const empty = mkdtempSync(join(tmpdir(), "cd-no-host-sdk-"));
  const argv1 = process.argv[1];
  const cwd = vi.spyOn(process, "cwd").mockReturnValue(empty);
  process.argv[1] = join(empty, "plugin-process.js");
  try {
    await run();
  } finally {
    process.argv[1] = argv1;
    cwd.mockRestore();
    rmSync(empty, { recursive: true, force: true });
  }
}

const peer = {
  serverId: "peer-1",
  name: "isolated-peer",
  link: "https://relay.test/peer",
  password: "test-only-password",
};

function fakeFactory(
  invoke: RelayCarrierClient["invokePluginRpc"],
  version: string | null | undefined = "0.19.1",
  options: { plugins?: boolean; serverId?: string; autoHello?: boolean } = {},
): RelayCarrierClientFactory {
  const autoHello = options.autoHello ?? true;
  const plugins = options.plugins ?? true;
  const serverId = options.serverId ?? peer.serverId;
  return {
    create: () => ({
      connect: async () => {},
      close: async () => {},
      getLastServerInfoMessage: () => ({
        serverId,
        ...(version === null ? {} : { version }),
        ...(plugins ? { features: { plugins: true } } : {}),
      }),
      invokePluginRpc: async (pluginId, method, input) => {
        if (
          autoHello
          && typeof input === "object"
          && input !== null
          && Reflect.get(input, "operation") === RELAY_CARRIER_HELLO_OPERATION
        ) {
          return handleRelayCarrierRequest(input, (request) => {
            const req = relayCarrierHelloRequestSchema.parse(request.payload);
            return {
              nonce: req.nonce,
              serverId,
              protocol: RELAY_CARRIER_PROTOCOL_RANGE,
              plugin: CROSS_DAEMON_PLUGIN_VERSION,
              paseo: version ?? "unknown",
              operations: [RELAY_CARRIER_HELLO_OPERATION, "mcp.tools/list", "mcp.tools/call"],
            };
          });
        }
        return invoke(pluginId, method, input);
      },
    }),
  };
}

function warmCache(peerVersion = "0.19.1", localVersion = "0.19.1", pluginVersion: string = CROSS_DAEMON_PLUGIN_VERSION): RelayCompatibilityCache {
  const cache = createRelayCompatibilityCache();
  cache.setPass(JSON.stringify([peer.serverId, peerVersion, localVersion, pluginVersion, peer.link]), peer.serverId);
  return cache;
}

async function expectCarrierError(promise: Promise<unknown>, code: RelayCarrierError["code"]) {
  await expect(promise).rejects.toMatchObject({ name: "RelayCarrierError", code });
}

describe("relay carrier", () => {
  it("clamps caller deadlines, rejects receiver overflow, and emits no timer overflow warning", async () => {
    let sentDeadline = 0;
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1", timeoutMs: 4_294_967_296, compatibilityCache: warmCache(),
      clientFactory: { create: () => ({
        connect: async () => {},
        close: async () => {},
        getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }),
        invokePluginRpc: async (_plugin, _method, input) => {
          sentDeadline = (input as { deadlineMs: number }).deadlineMs;
          return handleRelayCarrierRequest(input, () => "ok");
        },
      }) }, log: () => {},
    });
    const warnings: string[] = [];
    const listener = (warning: Error) => warnings.push(warning.name + ":" + warning.message);
    process.on("warning", listener);
    try {
      await expect(carrier.call(peer, "read", null, { deadlineAt: Date.now() + 4_294_967_296, mutating: false })).resolves.toBe("ok");
      const rejected = await handleRelayCarrierRequest({
        protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION, requestId: randomUUID(),
        operation: "read", deadlineMs: RELAY_CARRIER_MAX_DEADLINE_MS + 1, mutating: false, payload: null,
      }, () => "must not run");
      expect(rejected).toMatchObject({ status: "error", error: { code: "malformed" } });
      await new Promise((resolve) => setImmediate(resolve));
    } finally {
      process.off("warning", listener);
    }
    expect(sentDeadline).toBeGreaterThan(RELAY_CARRIER_MAX_DEADLINE_MS - 100);
    expect(sentDeadline).toBeLessThanOrEqual(RELAY_CARRIER_MAX_DEADLINE_MS);
    expect(warnings.filter((warning) => warning.includes("TimeoutOverflowWarning"))).toEqual([]);
  });

  it("round-trips a fake echo payload through two isolated peer handlers", async () => {
    const receiver = (input: unknown) => handleRelayCarrierRequest(input, async (request) => ({
      received: request.payload,
      operation: request.operation,
      mutating: request.mutating,
    }));
    const carrier = createRelayCarrier({ daemonVersion: "0.19.1", clientFactory: fakeFactory((_, __, input) => receiver(input)) });
    await expect(carrier.call(peer, "echo", { value: "isolated" }, { deadlineAt: Date.now() + 1000, mutating: false }))
      .resolves.toEqual({ received: { value: "isolated" }, operation: "echo", mutating: false });
  });

  it("returns a typed malformed error for an invalid envelope", async () => {
    const malformed = await handleRelayCarrierRequest({ nope: true }, undefined);
    expect(malformed).toMatchObject({ status: "error", error: { code: "malformed" } });
  });

  it("returns a typed version-mismatch error for an unsupported envelope version", async () => {
    const mismatch = await handleRelayCarrierRequest({
      protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION + 1,
      requestId: randomUUID(), operation: "echo", deadlineMs: 1000, mutating: false, payload: null,
    }, undefined);
    expect(mismatch).toMatchObject({ status: "error", error: { code: "version-mismatch" } });
  });

  it("rejects an oversized request before invoking its handler", async () => {
    let calls = 0;
    const oversized = await handleRelayCarrierRequest({
      protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
      requestId: randomUUID(), operation: "echo", deadlineMs: 1000, mutating: false, payload: "x".repeat(300_000),
    }, () => { calls += 1; return null; });
    expect(oversized).toMatchObject({ status: "error", error: { code: "oversize" } });
    expect(calls).toBe(0);
  });

  it("returns a typed oversized-response error", async () => {
    const oversized = await handleRelayCarrierRequest({
      protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
      requestId: randomUUID(), operation: "echo", deadlineMs: 1000, mutating: false, payload: null,
    }, () => "x".repeat(RELAY_CARRIER_MAX_RESPONSE_BYTES + 1));
    expect(oversized).toMatchObject({ status: "error", error: { code: "oversize", message: "reply too large: page or filter (keys/limit/includeBody=false)" } });
  });

  it("returns a typed handler error", async () => {
    const failed = await handleRelayCarrierRequest({
      protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
      requestId: randomUUID(), operation: "echo", deadlineMs: 1000, mutating: false, payload: null,
    }, () => { throw new Error("receiver exploded"); });
    expect(failed).toMatchObject({ status: "error", error: { code: "handler-error", message: "relay carrier handler failed" } });
  });

  it("does not compare the relative budget against a skewed receiver clock", async () => {
    const reply = await handleRelayCarrierRequest({
      protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
      requestId: randomUUID(), operation: "echo", deadlineMs: 5_000, mutating: false, payload: null,
    }, () => "accepted", Date.now() + 6_000);
    expect(reply).toMatchObject({ status: "ok", payload: "accepted" });
  });

  it("fails closed on below-floor local version and binds the reply to requestId", async () => {
    const mismatch = createRelayCarrier({ daemonVersion: "0.9.1", log: () => {}, clientFactory: fakeFactory(async () => undefined) });
    await expectCarrierError(mismatch.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }), "version-mismatch");
    const wrongReply = createRelayCarrier({
      daemonVersion: "0.19.1", compatibilityCache: warmCache(), log: () => {},
      clientFactory: fakeFactory(async () => ({
        status: "ok", protocolVersion: 1, requestId: randomUUID(), payload: "wrong",
      }), "0.19.1", { autoHello: false }),
    });
    await expectCarrierError(wrongReply.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }), "malformed");
  });

  it("fails closed when the local daemon version is unknown", async () => {
    await expect(assertLocalRelayCarrierCompatibility({ daemonVersion: null }))
      .rejects.toMatchObject({ code: "version-mismatch", executionStarted: false });
    await expect(assertLocalRelayCarrierCompatibility({ daemonVersion: "not-a-version" }))
      .rejects.toMatchObject({ code: "version-mismatch", executionStarted: false });
  });

  it("fails closed when the local host probe lacks required exports", async () => {
    await expect(assertLocalRelayCarrierCompatibility({
      daemonVersion: "0.19.1",
      hostProbe: () => ({ missingExport: "invokePluginRpc" }),
    })).rejects.toMatchObject({
      code: "version-mismatch",
      executionStarted: false,
      message: "relay carrier compatibility check failed: this daemon's Paseo 0.19.1 lacks invokePluginRpc; see paseo plugin logs cross-daemon",
    });
  });

  it("checks local compatibility against the measured local daemon version", async () => {
    const measuredDaemon = readLocalDaemonVersion();
    const measuredClient = readLocalClientSdkVersion();
    expect(measuredDaemon).toBeNull();
    expect(measuredClient).toBe("0.19.1");
    await expect(assertLocalRelayCarrierCompatibility({ daemonVersion: "0.9.2" }))
      .rejects.toMatchObject({
        code: "version-mismatch",
        message: "relay carrier compatibility check failed: this daemon runs Paseo 0.9.2, older than the minimum 0.19.1; see paseo plugin logs cross-daemon",
      });
    await expect(assertLocalRelayCarrierCompatibility({ daemonVersion: "0.20.2" }))
      .resolves.toEqual({ version: "0.20.2", warnUnverified: false });
  });

  it("turns host SDK resolution failure into a typed carrier error", async () => {
    const unavailable = createRelayCarrier({
      daemonVersion: "0.19.1",
      clientFactory: { create: () => { throw new Error("Cannot find module @getpaseo/client/internal/daemon-client"); } },
      log: () => {},
    });
    await expectCarrierError(unavailable.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }), "unavailable");
  });

  it("fails closed when the peer daemon version is below minimum", async () => {
    const peerMismatch = createRelayCarrier({ daemonVersion: "0.19.1", log: () => {}, clientFactory: fakeFactory(async () => undefined, "0.18.1") });
    await expectCarrierError(peerMismatch.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }), "version-mismatch");
  });

  it("fails closed when the peer daemon version is missing or garbage", async () => {
    for (const version of [null, "not-a-version"]) {
      const unknownPeer = createRelayCarrier({ daemonVersion: "0.19.1", log: () => {}, clientFactory: fakeFactory(async () => undefined, version) });
      await expectCarrierError(unknownPeer.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }), "version-mismatch");
    }
  });

  it("maps an actual dynamic host-SDK import failure to a typed carrier error", async () => {
    resetLocalHostProbeCache();
    await withoutHostSdk(async () => {
      await expect(importHostPackage("@getpaseo/client/internal/daemon-client", "DaemonClient")).rejects.toMatchObject({ code: "MODULE_NOT_FOUND" });
      await expect(createHostDaemonClient({ url: peer.link, clientId: "no-host-sdk" }).connect()).rejects.toMatchObject({ code: "MODULE_NOT_FOUND" });
      const unavailable = createRelayCarrier({ daemonVersion: "0.19.1", log: () => {} });
      await expectCarrierError(unavailable.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }), "unavailable");
    });
  });

  it("loads the host SDK from the running daemon at call time", async () => {
    const client = await importHostPackage("@getpaseo/client/internal/daemon-client", "DaemonClient");
    expect(typeof client.DaemonClient).toBe("function");
    await expect(importHostPackage("@getpaseo/protocol/connection-offer", "notAnExport")).rejects.toThrow("lacks notAnExport");
  });

  it("uses one end-to-end budget for a slow read connect", async () => {
    const slow = createRelayCarrier({
      daemonVersion: "0.19.1", log: () => {},
      clientFactory: { create: () => ({
        connect: () => new Promise<void>((resolve) => setTimeout(resolve, 40)),
        close: async () => {}, getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }),
        invokePluginRpc: async () => "late",
      }) },
    });
    await expectCarrierError(slow.call(peer, "read", null, { deadlineAt: Date.now() + 10, mutating: false }), "timeout");
  });

  it("uses one end-to-end budget for a slow mutating connect without claiming dispatch", async () => {
    const slow = createRelayCarrier({
      daemonVersion: "0.19.1", log: () => {},
      clientFactory: { create: () => ({
        connect: () => new Promise<void>((resolve) => setTimeout(resolve, 40)),
        close: async () => {}, getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }),
        invokePluginRpc: async () => "late",
      }) },
    });
    await expectCarrierError(slow.call(peer, "write", null, { deadlineAt: Date.now() + 10, mutating: true }), "timeout");
  });

  it("does not reset the end-to-end budget between connect and reply", async () => {
    const slow = createRelayCarrier({
      daemonVersion: "0.19.1", timeoutMs: 60, compatibilityCache: warmCache(), log: () => {},
      clientFactory: { create: () => ({
        connect: () => new Promise<void>((resolve) => setTimeout(resolve, 40)),
        close: async () => {}, getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }),
        invokePluginRpc: async () => new Promise((resolve) => setTimeout(() => resolve({
          status: "ok", protocolVersion: 1, requestId: "00000000-0000-4000-8000-000000000000", payload: "late",
        }), 40)),
      }) },
    });
    await expectCarrierError(slow.call(peer, "read", null, { deadlineAt: Date.now() + 1000, mutating: false }), "timeout");
  });

  it("rechecks the deadline after serialization before dispatch", async () => {
    let dispatched = 0;
    const payload = { toJSON: () => { const end = Date.now() + 40; while (Date.now() < end) {} return "serialized"; } };
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1", compatibilityCache: warmCache(), log: () => {},
      clientFactory: fakeFactory(async () => { dispatched += 1; return null; }, "0.19.1", { autoHello: false }),
    });
    await expectCarrierError(carrier.call(peer, "write", payload, { deadlineAt: Date.now() + 20, mutating: true }), "timeout");
    expect(dispatched).toBe(0);
  });

  it("checks cancellation at every dispatch boundary and preserves outcome-unknown after dispatch", async () => {
    const replyFor = (input: unknown) => ({
      status: "ok" as const,
      protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
      requestId: (input as { requestId: string }).requestId,
      payload: "ok",
    });

    {
      const controller = new AbortController();
      controller.abort();
      let created = 0;
      const carrier = createRelayCarrier({
        daemonVersion: "0.19.1", log: () => {},
        clientFactory: { create: () => { created += 1; throw new Error("pre-aborted call created a client"); } },
      });
      await expect(carrier.call(peer, "write", null, { deadlineAt: Date.now() + 1000, mutating: true, signal: controller.signal }))
        .rejects.toMatchObject({ code: "unavailable", executionStarted: false });
      expect(created).toBe(0);
    }

    {
      const controller = new AbortController();
      let releaseConnect!: () => void;
      let connectEntered!: () => void;
      const connectStarted = new Promise<void>((resolve) => { connectEntered = resolve; });
      let dispatched = 0;
      const carrier = createRelayCarrier({
        daemonVersion: "0.19.1", log: () => {},
        clientFactory: { create: () => ({
          connect: async () => { connectEntered(); await new Promise<void>((resolve) => { releaseConnect = resolve; }); },
          close: async () => {},
          getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }),
          invokePluginRpc: async () => { dispatched += 1; return null; },
        }) },
      });
      const call = carrier.call(peer, "write", null, { deadlineAt: Date.now() + 1000, mutating: true, signal: controller.signal });
      await connectStarted;
      controller.abort();
      releaseConnect();
      await expect(call).rejects.toMatchObject({ code: "unavailable", executionStarted: false });
      expect(dispatched).toBe(0);
    }

    {
      const controller = new AbortController();
      let dispatchStarted!: () => void;
      const dispatchedPromise = new Promise<void>((resolve) => { dispatchStarted = resolve; });
      let dispatched = 0;
      let releaseReply!: () => void;
      const reply = new Promise<unknown>((resolve) => { releaseReply = () => resolve("late"); });
      const carrier = createRelayCarrier({
        daemonVersion: "0.19.1", compatibilityCache: warmCache(), log: () => {},
        clientFactory: { create: () => ({
          connect: async () => {},
          close: async () => {},
          getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }),
          invokePluginRpc: async () => { dispatched += 1; dispatchStarted(); return reply; },
        }) },
      });
      const call = carrier.call(peer, "write", null, { deadlineAt: Date.now() + 1000, mutating: true, signal: controller.signal });
      await dispatchedPromise;
      controller.abort();
      await expect(call).rejects.toMatchObject({ code: "outcome-unknown", executionStarted: true });
      expect(dispatched).toBe(1);
      releaseReply();
    }

    {
      const controller = new AbortController();
      let dispatched = 0;
      const carrier = createRelayCarrier({
        daemonVersion: "0.19.1", compatibilityCache: warmCache(), log: () => {},
        clientFactory: { create: () => ({
          connect: async () => {},
          close: async () => {},
          getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }),
          invokePluginRpc: async (_plugin, _method, input) => {
            dispatched += 1;
            const reply = replyFor(input) as { status: "ok"; protocolVersion: number; requestId: string; payload: unknown };
            Object.defineProperty(reply, "payload", { get: () => { controller.abort(); return "ok"; } });
            return reply;
          },
        }) },
      });
      await expect(carrier.call(peer, "write", null, { deadlineAt: Date.now() + 1000, mutating: true, signal: controller.signal }))
        .resolves.toBe("ok");
      expect(dispatched).toBe(1);
    }
  });

  it("enforces the receiver-local relative budget while the handler runs", async () => {
    const reply = await handleRelayCarrierRequest({
      protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
      requestId: randomUUID(), operation: "echo", deadlineMs: 1, mutating: false, payload: null,
    }, async () => { await new Promise((resolve) => setTimeout(resolve, 5)); return "too late"; });
    expect(reply).toMatchObject({ status: "error", error: { code: "timeout" } });
  });

  it("returns outcome-unknown for an oversized reply after a committed mutation", async () => {
    const requestId = randomUUID();
    const committed = createRelayCarrier({
      daemonVersion: "0.19.1", compatibilityCache: warmCache(), log: () => {},
      clientFactory: fakeFactory(async () => ({ status: "ok", protocolVersion: 1, requestId, payload: "x".repeat(RELAY_CARRIER_MAX_RESPONSE_BYTES + 1) }), "0.19.1", { autoHello: false }),
    });
    await expect(committed.call(peer, "write", null, { requestId, deadlineAt: Date.now() + 1000, mutating: true }))
      .rejects.toMatchObject({ code: "outcome-unknown", requestId, causeCode: "oversize" });
  });

  it("returns outcome-unknown for a wrong-ID reply after a committed mutation", async () => {
    const requestId = randomUUID();
    const committed = createRelayCarrier({
      daemonVersion: "0.19.1", compatibilityCache: warmCache(), log: () => {},
      clientFactory: fakeFactory(async () => ({ status: "ok", protocolVersion: 1, requestId: randomUUID(), payload: "committed" }), "0.19.1", { autoHello: false }),
    });
    await expect(committed.call(peer, "write", null, { requestId, deadlineAt: Date.now() + 1000, mutating: true }))
      .rejects.toMatchObject({ code: "outcome-unknown", requestId, causeCode: "malformed" });
  });

  it("returns outcome-unknown when a mutating handler throws version-mismatch after execution", async () => {
    const requestId = randomUUID();
    const committed = createRelayCarrier({
      daemonVersion: "0.19.1", compatibilityCache: warmCache(), log: () => {},
      clientFactory: fakeFactory(async (_pluginId, _method, input) => handleRelayCarrierRequest(input, async () => {
        throw new RelayCarrierError("version-mismatch", "late version failure");
      }), "0.19.1", { autoHello: false }),
    });
    await expect(committed.call(peer, "write", null, { requestId, deadlineAt: Date.now() + 1000, mutating: true }))
      .rejects.toMatchObject({ code: "outcome-unknown", requestId, causeCode: "version-mismatch" });
  });

  it("keeps a receiver-proven no-handler rejection definite before mutation execution", async () => {
    const requestId = randomUUID();
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1", compatibilityCache: warmCache(), log: () => {},
      clientFactory: fakeFactory(async (_pluginId, _method, input) => handleRelayCarrierRequest(input, undefined), "0.19.1", { autoHello: false }),
    });
    await expect(carrier.call(peer, "write", null, { requestId, deadlineAt: Date.now() + 1000, mutating: true }))
      .rejects.toMatchObject({ code: "unavailable", requestId });
  });

  it("closes a client created after a timed-out dynamic SDK import", async () => {
    let releaseImport: (() => void) | undefined;
    let constructed = 0;
    let connected = 0;
    let closed = 0;
    class DeferredClient {
      constructor() { constructed += 1; }
      async connect() { connected += 1; }
      async close() { closed += 1; }
      getLastServerInfoMessage() { return { serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }; }
      async invokePluginRpc() { return null; }
    }
    const adapter = createHostDaemonClient({ url: peer.link } as never, () => new Promise((resolve) => {
      releaseImport = () => resolve({ DaemonClient: DeferredClient } as never);
    }));
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1", clientFactory: { create: () => adapter }, log: () => {},
    });
    const call = carrier.call(peer, "read", null, { deadlineAt: Date.now() + 10, mutating: false });
    await expectCarrierError(call, "timeout");
    releaseImport?.();
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect({ constructed, connected, closed }).toEqual({ constructed: 1, connected: 0, closed: 1 });
  });

  it("walks past missing dist manifests to the real package root", () => {
    const manifests = new Map([["/host/node_modules/@getpaseo/client/package.json", JSON.stringify({ name: "@getpaseo/client", version: "0.19.1" })]]);
    const discovered = readPackageVersionFromEntrypoint("/host/node_modules/@getpaseo/client/dist/daemon-client.js", "@getpaseo/client", 8, (path) => {
      const manifest = manifests.get(path);
      if (!manifest) throw new Error("ENOENT");
      return manifest;
    });
    expect(discovered).toBe("0.19.1");
  });

  it("keeps the test trigger fixed to echo/read and rejects caller-chosen mutation", () => {
    const base = { peer: { ...peer, link: "https://app.paseo.sh/#offer=cGVlcg" }, payload: null };
    expect(relayCarrierTestTrigger.input.safeParse(base).success).toBe(true);
    expect(relayCarrierTestTrigger.input.safeParse({ ...base, operation: "delete" }).success).toBe(false);
    expect(relayCarrierTestTrigger.input.safeParse({ ...base, mutating: true }).success).toBe(false);
  });

  it("sanitizes handler and transport errors from logs and returned errors", async () => {
    const canary = "SYNTHETIC_SECRET_CANARY";
    const handlerReply = await handleRelayCarrierRequest({
      protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
      requestId: randomUUID(), operation: "echo", deadlineMs: 1000, mutating: false, payload: canary,
    }, () => { throw new Error(`payload=${canary} url=${peer.link} password=${peer.password}`); });
    expect(JSON.stringify(handlerReply)).not.toContain(canary);
    expect(JSON.stringify(handlerReply)).not.toContain(peer.link);
    expect(JSON.stringify(handlerReply)).not.toContain(peer.password);

    const logs: string[] = [];
    const transport = createRelayCarrier({ daemonVersion: "0.19.1", log: (message) => logs.push(message), clientFactory: {
      create: () => ({
        connect: async () => { throw new Error(`transport payload=${canary} url=${peer.link} password=${peer.password}`); },
        close: async () => {}, getLastServerInfoMessage: () => null, invokePluginRpc: async () => null,
      }),
    } });
    let failure: RelayCarrierError | undefined;
    try {
      await transport.call(peer, "read", canary, { deadlineAt: Date.now() + 1000, mutating: false });
    } catch (error) {
      failure = error as RelayCarrierError;
    }
    expect(failure).toBeDefined();
    expect(failure!.message).not.toContain(canary);
    expect(failure!.message).not.toContain(peer.link);
    expect(failure!.message).not.toContain(peer.password);
    expect(logs.join("\n")).not.toContain(canary);
    expect(logs.join("\n")).not.toContain(peer.link);
    expect(logs.join("\n")).not.toContain(peer.password);
  });

  it("drops an expired request at the receiver", async () => {
    const expired = await handleRelayCarrierRequest({
      protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
      requestId: randomUUID(), operation: "echo", deadlineMs: 0, mutating: false, payload: null,
    }, () => "must not run", 1000);
    expect(expired).toMatchObject({ status: "error", error: { code: "timeout" } });
  });

  it("distinguishes read timeout from mutating outcome-unknown and never retries", async () => {
    vi.useFakeTimers();
    let calls = 0;
    try {
      const neverReplies = createRelayCarrier({
        daemonVersion: "0.19.1", timeoutMs: 5, log: () => {},
        clientFactory: fakeFactory(async () => { calls += 1; return new Promise(() => {}); }, "0.19.1", { autoHello: true }),
      });
      const read = neverReplies.call(peer, "read", null, { deadlineAt: Date.now() + 1000, mutating: false });
      const readExpectation = expectCarrierError(read, "timeout");
      await vi.advanceTimersByTimeAsync(5);
      await readExpectation;
      const write = neverReplies.call(peer, "write", null, { deadlineAt: Date.now() + 1000, mutating: true });
      const writeExpectation = expect(write).rejects.toMatchObject({ code: "outcome-unknown", requestId: expect.any(String) });
      await vi.advanceTimersByTimeAsync(5);
      await writeExpectation;
      expect(calls).toBe(2);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("selfTestPeer (carrier.hello)", () => {
  const helloReceiver = (
    overrides: Partial<{
      nonce: string;
      serverId: string;
      protocol: { min: number; max: number };
      plugin: string;
      paseo: string;
      operations: string[];
    }> = {},
  ): RelayCarrierClient["invokePluginRpc"] => {
    return async (_pluginId, _method, input) => handleRelayCarrierRequest(input, (request) => {
      expect(request.operation).toBe(RELAY_CARRIER_HELLO_OPERATION);
      expect(request.mutating).toBe(false);
      const req = relayCarrierHelloRequestSchema.parse(request.payload);
      return {
        nonce: overrides.nonce ?? req.nonce,
        serverId: overrides.serverId ?? peer.serverId,
        protocol: overrides.protocol ?? RELAY_CARRIER_PROTOCOL_RANGE,
        plugin: overrides.plugin ?? CROSS_DAEMON_PLUGIN_VERSION,
        paseo: overrides.paseo ?? "0.19.1",
        operations: overrides.operations ?? ["carrier.hello", "mcp.tools/list", "mcp.tools/call"],
      };
    });
  };

  it("classifies a valid carrier.hello reply as pass", async () => {
    const result = await selfTestPeer(peer, {
      daemonVersion: "0.19.1",
      clientFactory: fakeFactory(helloReceiver(), "0.19.1", { autoHello: false }),
      log: () => {},
    });
    expect(result).toMatchObject({
      result: "pass",
      paseo: "0.19.1",
      protocol: RELAY_CARRIER_PROTOCOL_RANGE,
      reply: {
        serverId: peer.serverId,
        plugin: CROSS_DAEMON_PLUGIN_VERSION,
        paseo: "0.19.1",
        operations: ["carrier.hello", "mcp.tools/list", "mcp.tools/call"],
      },
    });
  });

  it("classifies nonce mismatch, serverId mismatch, malformed reply, oversize reply, and no protocol overlap as fail", async () => {
    const baseOptions = { daemonVersion: "0.19.1", log: () => {} };

    const nonceMismatch = await selfTestPeer(peer, {
      ...baseOptions,
      clientFactory: fakeFactory(helloReceiver({ nonce: "ffffffffffffffffffffffffffffffff" }), "0.19.1", { autoHello: false }),
    });
    expect(nonceMismatch.result).toBe("fail");
    expect(nonceMismatch.reason).toBe(`relay self-test with ${peer.name} (Paseo 0.19.1) failed: nonce did not match`);

    const replyServerMismatch = await selfTestPeer(peer, {
      ...baseOptions,
      clientFactory: fakeFactory(helloReceiver({ serverId: "other-peer" }), "0.19.1", { autoHello: false }),
    });
    expect(replyServerMismatch.result).toBe("fail");
    expect(replyServerMismatch.reason).toBe(`relay self-test with ${peer.name} (Paseo 0.19.1) failed: reply came from other-peer instead of ${peer.serverId}`);

    const serverInfoMismatch = await selfTestPeer(peer, {
      ...baseOptions,
      clientFactory: {
        create: () => ({
          connect: async () => {},
          close: async () => {},
          getLastServerInfoMessage: () => ({ serverId: "wrong-server-info", version: "0.19.1", features: { plugins: true } }),
          invokePluginRpc: helloReceiver(),
        }),
      },
    });
    expect(serverInfoMismatch.result).toBe("fail");
    expect(serverInfoMismatch.reason).toContain("wrong-server-info");

    const malformedReply = await selfTestPeer(peer, {
      ...baseOptions,
      clientFactory: fakeFactory(async (_pluginId, _method, input) => handleRelayCarrierRequest(input, () => ({ bad: true })), "0.19.1", { autoHello: false }),
    });
    expect(malformedReply.result).toBe("fail");
    expect(malformedReply.reason).toBe(`relay self-test with ${peer.name} (Paseo 0.19.1) failed: reply was not a valid hello`);

    // S1 non-blocking #1: client-side oversize reply from carrier.hello must classify as "fail", not "unreachable".
    const oversizeReply = await selfTestPeer(peer, {
      ...baseOptions,
      clientFactory: fakeFactory(async (_pluginId, _method, input) => ({
        status: "ok",
        protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
        requestId: (input as { requestId: string }).requestId,
        payload: {
          nonce: (input as { payload: { nonce: string } }).payload.nonce,
          serverId: peer.serverId,
          protocol: RELAY_CARRIER_PROTOCOL_RANGE,
          plugin: CROSS_DAEMON_PLUGIN_VERSION,
          paseo: "0.19.1",
          operations: ["x".repeat(RELAY_CARRIER_MAX_RESPONSE_BYTES + 1)],
        },
      }), "0.19.1", { autoHello: false }),
    });
    expect(oversizeReply.result).toBe("fail");
    expect(oversizeReply.reason).toContain("reply was not a valid hello");

    const noOverlap = await selfTestPeer(peer, {
      ...baseOptions,
      clientFactory: fakeFactory(helloReceiver({ protocol: { min: 2, max: 3 } }), "0.19.1", { autoHello: false }),
    });
    expect(noOverlap.result).toBe("fail");
    expect(noOverlap.reason).toBe(`relay self-test with ${peer.name} (Paseo 0.19.1) failed: no shared carrier protocol (peer 2-3, this daemon 1-1)`);
  });

  it("classifies legacy unavailable as pass-legacy only when peer version is verified", async () => {
    const legacyReceiver: RelayCarrierClient["invokePluginRpc"] = async (_pluginId, _method, input) =>
      handleRelayCarrierRequest(input, undefined);

    const verified = await selfTestPeer(peer, {
      daemonVersion: "0.19.1",
      clientFactory: fakeFactory(legacyReceiver, "0.19.1", { autoHello: false }),
      log: () => {},
    });
    expect(verified).toMatchObject({ result: "pass-legacy", paseo: "0.19.1", protocol: null });

    const unverified = await selfTestPeer(peer, {
      daemonVersion: "0.19.1",
      verifiedPaseoVersions: [],
      clientFactory: fakeFactory(legacyReceiver, "0.19.1", { autoHello: false }),
      log: () => {},
    });
    expect(unverified.result).toBe("fail");
    expect(unverified.reason).toBe(`peer ${peer.name} runs an older cross-daemon without the self-test, and Paseo 0.19.1 is not verified for it; update cross-daemon on ${peer.name}`);

    const legacyServerInfoMismatch = await selfTestPeer(peer, {
      daemonVersion: "0.19.1",
      clientFactory: {
        create: () => ({
          connect: async () => {},
          close: async () => {},
          getLastServerInfoMessage: () => ({ serverId: "wrong-server-info", version: "0.19.1", features: { plugins: true } }),
          invokePluginRpc: legacyReceiver,
        }),
      },
      log: () => {},
    });
    expect(legacyServerInfoMismatch.result).toBe("fail");

    const mismatchedPeerVersion = await selfTestPeer(peer, {
      daemonVersion: "0.19.1",
      clientFactory: fakeFactory(legacyReceiver, "0.18.1", { autoHello: false }),
      log: () => {},
    });
    expect(mismatchedPeerVersion.result).toBe("fail");
  });

  it("classifies transport timeout and connect failures as unreachable", async () => {
    const connectTimeout = await selfTestPeer(peer, {
      daemonVersion: "0.19.1",
      deadlineMs: 10,
      log: () => {},
      clientFactory: {
        create: () => ({
          connect: () => new Promise<void>((resolve) => setTimeout(resolve, 40)),
          close: async () => {},
          getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: "0.19.1", features: { plugins: true } }),
          invokePluginRpc: async () => null,
        }),
      },
    });
    expect(connectTimeout).toMatchObject({ result: "unreachable", protocol: null });

    const connectRejected = await selfTestPeer(peer, {
      daemonVersion: "0.19.1",
      log: () => {},
      clientFactory: {
        create: () => ({
          connect: async () => { throw new Error("ECONNREFUSED"); },
          close: async () => {},
          getLastServerInfoMessage: () => null,
          invokePluginRpc: async () => null,
        }),
      },
    });
    expect(connectRejected).toMatchObject({ result: "unreachable", paseo: null, protocol: null });
  });
});

describe("R2-C S2 capability gate, session cache, and warning semantics", () => {
  const allowListCompat: RelayCompatibility = {
    ...RELAY_COMPATIBILITY,
    policy: "allow-list",
    verifiedPaseoVersions: ["0.19.1"],
  };

  it("reports every caller-local reason string and keeps executionStarted=false on mutating calls", async () => {
    const echoFactory = (version: string | null, plugins = true, helloOverride?: RelayCarrierClient["invokePluginRpc"]) => {
      let targetCalls = 0;
      const factory = fakeFactory(async (_p, _m, input) => {
        if (helloOverride && typeof input === "object" && input !== null && Reflect.get(input, "operation") === RELAY_CARRIER_HELLO_OPERATION) {
          return helloOverride(_p, _m, input);
        }
        targetCalls += 1;
        return handleRelayCarrierRequest(input, () => "should-not-run");
      }, version, { plugins, autoHello: !helloOverride });
      return { factory, getTargetCalls: () => targetCalls };
    };

    const cases: Array<{
      label: string;
      options: Parameters<typeof createRelayCarrier>[0];
      setup: () => ReturnType<typeof echoFactory>;
      expectedReason: string;
    }> = [
      {
        label: "local lacks export",
        options: { daemonVersion: "0.20.2", hostProbe: () => ({ missingExport: "invokePluginRpc" }) },
        setup: () => echoFactory("0.19.1"),
        expectedReason: "this daemon's Paseo 0.20.2 lacks invokePluginRpc",
      },
      {
        label: "local unknown version",
        options: { daemonVersion: null },
        setup: () => echoFactory("0.19.1"),
        expectedReason: "this daemon's Paseo version is unknown",
      },
      {
        label: "local older than min",
        options: { daemonVersion: "0.18.9" },
        setup: () => echoFactory("0.19.1"),
        expectedReason: "this daemon runs Paseo 0.18.9, older than the minimum 0.19.1",
      },
      {
        label: "peer missing version",
        options: { daemonVersion: "0.19.1" },
        setup: () => echoFactory(null),
        expectedReason: `peer ${peer.name} did not report its Paseo version`,
      },
      {
        label: "peer older than min",
        options: { daemonVersion: "0.19.1" },
        setup: () => echoFactory("0.19.0"),
        expectedReason: `peer ${peer.name} runs Paseo 0.19.0, older than the minimum 0.19.1`,
      },
      {
        label: "peer lacks features.plugins",
        options: { daemonVersion: "0.19.1" },
        setup: () => echoFactory("0.20.2", false),
        expectedReason: `peer ${peer.name} does not offer plugin RPC (Paseo 0.20.2)`,
      },
      {
        label: "allow-list local refusal",
        options: { daemonVersion: "0.20.2", compatibility: allowListCompat },
        setup: () => echoFactory("0.19.1"),
        expectedReason: "Paseo 0.20.2 on this daemon is not on the verified list (0.19.1)",
      },
      {
        label: "allow-list peer refusal",
        options: { daemonVersion: "0.19.1", compatibility: allowListCompat },
        setup: () => echoFactory("0.20.2"),
        expectedReason: `Paseo 0.20.2 on peer ${peer.name} is not on the verified list (0.19.1)`,
      },
      {
        label: "legacy unverified refusal",
        options: { daemonVersion: "0.19.1", compatibility: { ...RELAY_COMPATIBILITY, verifiedPaseoVersions: ["0.19.1"] } },
        setup: () => echoFactory("0.20.2", true, async (_p, _m, input) => handleRelayCarrierRequest(input, undefined)),
        expectedReason: `peer ${peer.name} runs an older cross-daemon without the self-test, and Paseo 0.20.2 is not verified for it; update cross-daemon on ${peer.name}`,
      },
    ];

    for (const c of cases) {
      const { factory, getTargetCalls } = c.setup();
      const logs: string[] = [];
      const carrier = createRelayCarrier({ ...c.options, clientFactory: factory, log: (m) => logs.push(m) });
      await expect(carrier.call(peer, "write", { k: 1 }, { deadlineAt: Date.now() + 1000, mutating: true }))
        .rejects.toMatchObject({
          code: "version-mismatch",
          executionStarted: false,
          message: `relay carrier compatibility check failed: ${c.expectedReason}; see paseo plugin logs cross-daemon`,
        });
      expect(getTargetCalls(), c.label).toBe(0);
      expect(logs.join("\n"), c.label).toContain(c.expectedReason);
    }
  });

  it("caches passing carrier.hello with TTL and re-runs on expiry, version change, plugin change, link change, and reconnect", async () => {
    let nowMs = 1_000;
    let peerVersion = "0.20.2";
    let localVersion = "0.19.1";
    let pluginVersion: string = CROSS_DAEMON_PLUGIN_VERSION;
    let helloCount = 0;
    let opCount = 0;
    let failTransportOnce = false;

    const factory: RelayCarrierClientFactory = {
      create: () => ({
        connect: async () => {
          if (failTransportOnce) {
            failTransportOnce = false;
            throw new Error("ECONNRESET");
          }
        },
        close: async () => {},
        getLastServerInfoMessage: () => ({ serverId: peer.serverId, version: peerVersion, features: { plugins: true } }),
        invokePluginRpc: async (_pluginId, _method, input) => {
          return handleRelayCarrierRequest(input, (request) => {
            if (request.operation === RELAY_CARRIER_HELLO_OPERATION) {
              helloCount += 1;
              const req = relayCarrierHelloRequestSchema.parse(request.payload);
              return {
                nonce: req.nonce,
                serverId: peer.serverId,
                protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                plugin: pluginVersion,
                paseo: peerVersion,
                operations: [RELAY_CARRIER_HELLO_OPERATION, "echo"],
              };
            }
            opCount += 1;
            return { ok: opCount };
          });
        },
      }),
    };

    const cache = createRelayCompatibilityCache(10_000);
    const makeCarrier = () => createRelayCarrier({
      daemonVersion: localVersion,
      pluginVersion,
      compatibilityCache: cache,
      now: () => nowMs,
      clientFactory: factory,
      log: () => {},
    });

    // 1st call: runs hello inline on same connection before op
    await expect(makeCarrier().call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toEqual({ ok: 1 });
    expect({ helloCount, opCount }).toEqual({ helloCount: 1, opCount: 1 });

    // 2nd call within TTL: cache hit, skips hello
    nowMs += 5_000;
    await expect(makeCarrier().call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toEqual({ ok: 2 });
    expect({ helloCount, opCount }).toEqual({ helloCount: 1, opCount: 2 });

    // TTL expiry: re-runs hello
    nowMs += 6_000;
    await expect(makeCarrier().call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toEqual({ ok: 3 });
    expect({ helloCount, opCount }).toEqual({ helloCount: 2, opCount: 3 });

    // Peer version change: cache miss, re-runs hello
    peerVersion = "0.20.3";
    await expect(makeCarrier().call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toEqual({ ok: 4 });
    expect({ helloCount, opCount }).toEqual({ helloCount: 3, opCount: 4 });

    // Local version change: cache miss, re-runs hello
    localVersion = "0.20.2";
    await expect(makeCarrier().call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toEqual({ ok: 5 });
    expect({ helloCount, opCount }).toEqual({ helloCount: 4, opCount: 5 });

    // Plugin version change: cache miss, re-runs hello
    pluginVersion = `${CROSS_DAEMON_PLUGIN_VERSION}-next`;
    await expect(makeCarrier().call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toEqual({ ok: 6 });
    expect({ helloCount, opCount }).toEqual({ helloCount: 5, opCount: 6 });

    // Peer link change (reconnect with new pairing offer): cache miss, re-runs hello
    const updatedPeer = { ...peer, link: "https://relay.test/peer-repaired" };
    await expect(makeCarrier().call(updatedPeer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toEqual({ ok: 7 });
    expect({ helloCount, opCount }).toEqual({ helloCount: 6, opCount: 7 });

    // Transport failure (peer stopped/unreachable): invalidates PASS, NOT cached as FAIL; next call re-runs hello
    failTransportOnce = true;
    await expect(makeCarrier().call(updatedPeer, "write", null, { deadlineAt: nowMs + 1000, mutating: true }))
      .rejects.toMatchObject({ code: "unavailable", executionStarted: false });
    await expect(makeCarrier().call(updatedPeer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toEqual({ ok: 8 });
    expect({ helloCount, opCount }).toEqual({ helloCount: 7, opCount: 8 });
  });

  it("caches completed bad hello replies as FAIL until key field changes and never caches transport failures as FAIL", async () => {
    let helloCount = 0;
    let peerVersion = "0.20.2";
    let badNonce = true;
    const cache = createRelayCompatibilityCache(10_000);
    const carrier = () => createRelayCarrier({
      daemonVersion: "0.19.1",
      compatibilityCache: cache,
      log: () => {},
      clientFactory: fakeFactory(async (_p, _m, input) => {
        return handleRelayCarrierRequest(input, (request) => {
          if (request.operation === RELAY_CARRIER_HELLO_OPERATION) {
            helloCount += 1;
            const req = relayCarrierHelloRequestSchema.parse(request.payload);
            return {
              nonce: badNonce ? "ffffffffffffffffffffffffffffffff" : req.nonce,
              serverId: peer.serverId,
              protocol: RELAY_CARRIER_PROTOCOL_RANGE,
              plugin: CROSS_DAEMON_PLUGIN_VERSION,
              paseo: peerVersion,
              operations: [RELAY_CARRIER_HELLO_OPERATION, "echo"],
            };
          }
          return "ok";
        });
      }, peerVersion, { autoHello: false }),
    });

    await expectCarrierError(carrier().call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }), "version-mismatch");
    await expectCarrierError(carrier().call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }), "version-mismatch");
    expect(helloCount).toBe(1);

    // Key field change (peer version changed + fixed nonce): re-runs hello and passes
    badNonce = false;
    peerVersion = "0.20.3";
    await expect(carrier().call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false })).resolves.toBeDefined();
    expect(helloCount).toBe(2);
  });

  it("clears a cached FAIL when a later self-test passes for the same key", async () => {
    let badNonce = true;
    let targetCalls = 0;
    const cache = createRelayCompatibilityCache(60_000);
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1",
      compatibilityCache: cache,
      log: () => {},
      clientFactory: fakeFactory(async (_p, _m, input) => handleRelayCarrierRequest(input, (request) => {
        if (request.operation !== RELAY_CARRIER_HELLO_OPERATION) {
          targetCalls += 1;
          return "ok";
        }
        const req = relayCarrierHelloRequestSchema.parse(request.payload);
        return {
          nonce: badNonce ? "ffffffffffffffffffffffffffffffff" : req.nonce,
          serverId: peer.serverId,
          protocol: RELAY_CARRIER_PROTOCOL_RANGE,
          plugin: CROSS_DAEMON_PLUGIN_VERSION,
          paseo: "0.19.1",
          operations: [RELAY_CARRIER_HELLO_OPERATION, "echo"],
        };
      }), "0.19.1", { autoHello: false }),
    });

    await expectCarrierError(carrier.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }), "version-mismatch");
    expect(targetCalls).toBe(0);

    badNonce = false; // peer repaired, no key field changed
    await expect(carrier.selfTest(peer)).resolves.toMatchObject({ result: "pass" });
    await expect(carrier.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false })).resolves.toBe("ok");
    expect(targetCalls).toBe(1);
  });

  it("keeps refusing pre-dispatch with targetCalls=0 when a cached FAIL has no later PASS", async () => {
    let helloCount = 0;
    let targetCalls = 0;
    const cache = createRelayCompatibilityCache(60_000);
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1",
      compatibilityCache: cache,
      log: () => {},
      clientFactory: fakeFactory(async (_p, _m, input) => handleRelayCarrierRequest(input, (request) => {
        if (request.operation !== RELAY_CARRIER_HELLO_OPERATION) {
          targetCalls += 1;
          return "ok";
        }
        helloCount += 1;
        return {
          nonce: "ffffffffffffffffffffffffffffffff",
          serverId: peer.serverId,
          protocol: RELAY_CARRIER_PROTOCOL_RANGE,
          plugin: CROSS_DAEMON_PLUGIN_VERSION,
          paseo: "0.19.1",
          operations: [RELAY_CARRIER_HELLO_OPERATION, "write"],
        };
      }), "0.19.1", { autoHello: false }),
    });

    await expect(carrier.call(peer, "write", { k: 1 }, { deadlineAt: Date.now() + 1000, mutating: true }))
      .rejects.toMatchObject({ code: "version-mismatch", executionStarted: false });
    await expect(carrier.call(peer, "write", { k: 2 }, { deadlineAt: Date.now() + 1000, mutating: true }))
      .rejects.toMatchObject({ code: "version-mismatch", executionStarted: false });
    expect(helloCount).toBe(1);
    expect(targetCalls).toBe(0);
  });

  it("emits ONE warning per session in capability mode for an unverified-but-capable version", async () => {
    const warnings: string[] = [];
    const cache = createRelayCompatibilityCache(60_000);
    let nowMs = 1_000;
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1",
      compatibilityCache: cache,
      helloCacheTtlMs: 5_000,
      now: () => nowMs,
      warn: (m) => warnings.push(m),
      log: () => {},
      clientFactory: fakeFactory(async (_p, _m, input) => handleRelayCarrierRequest(input, () => "ok"), "0.21.0"),
    });

    await expect(carrier.call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toBe("ok");
    await expect(carrier.call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toBe("ok");
    // Even after TTL expiry on the same session, warning does not repeat.
    nowMs += 70_000;
    await expect(carrier.call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toBe("ok");
    expect(warnings).toEqual([
      `cross-daemon: Paseo 0.21.0 on peer ${peer.name} is not on the verified list (0.19.1, 0.20.2); self-test passed, continuing`,
    ]);

    // After reconnect/invalidation, the new session emits one warning again.
    carrier.invalidatePeer(peer.serverId);
    await expect(carrier.call(peer, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toBe("ok");
    expect(warnings).toHaveLength(2);
  });

  it("caches client-side completed bad replies in selfTest as FAIL and clears on recovery", async () => {
    for (const mode of ["malformed", "oversize"] as const) {
      let bad = true;
      let helloCount = 0;
      let targetCalls = 0;
      const cache = createRelayCompatibilityCache(60_000);
      const carrier = createRelayCarrier({
        daemonVersion: "0.19.1",
        compatibilityCache: cache,
        log: () => {},
        clientFactory: fakeFactory(async (_p, _m, input) => {
          const req = input as { operation: string; requestId: string; payload: { nonce?: string } };
          if (req.operation !== RELAY_CARRIER_HELLO_OPERATION) {
            targetCalls += 1;
            return handleRelayCarrierRequest(input, () => "ok");
          }
          helloCount += 1;
          if (bad && mode === "malformed") {
            return { malformed: true };
          }
          if (bad && mode === "oversize") {
            return {
              status: "ok",
              protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
              requestId: req.requestId,
              payload: {
                nonce: req.payload.nonce,
                serverId: peer.serverId,
                protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                plugin: CROSS_DAEMON_PLUGIN_VERSION,
                paseo: "0.19.1",
                operations: ["x".repeat(RELAY_CARRIER_MAX_RESPONSE_BYTES + 1)],
              },
            };
          }
          return handleRelayCarrierRequest(input, (helloReq) => {
            const parsed = relayCarrierHelloRequestSchema.parse(helloReq.payload);
            return {
              nonce: parsed.nonce,
              serverId: peer.serverId,
              protocol: RELAY_CARRIER_PROTOCOL_RANGE,
              plugin: CROSS_DAEMON_PLUGIN_VERSION,
              paseo: "0.19.1",
              operations: [RELAY_CARRIER_HELLO_OPERATION, "echo"],
            };
          });
        }, "0.19.1", { autoHello: false }),
      });

      const first = await carrier.selfTest(peer);
      expect(first.result, mode).toBe("fail");
      await expect(carrier.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }))
        .rejects.toMatchObject({ code: "version-mismatch", executionStarted: false });
      expect(helloCount, mode).toBe(1);
      expect(targetCalls, mode).toBe(0);

      bad = false;
      await expect(carrier.selfTest(peer)).resolves.toMatchObject({ result: "pass" });
      await expect(carrier.call(peer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false })).resolves.toBe("ok");
      expect(targetCalls, mode).toBe(1);
    }
  });

  it("does not re-arm local unverified warnings for another peer when invalidatePeer runs on the first peer", async () => {
    const peerA = { serverId: "peer-a", name: "alpha", link: "https://relay.test/a", password: "pw-a" };
    const peerB = { serverId: "peer-b", name: "beta", link: "https://relay.test/b", password: "pw-b" };
    const warnings: string[] = [];
    const cache = createRelayCompatibilityCache(5_000);
    let nowMs = 1_000;
    const factory: RelayCarrierClientFactory = {
      create: (config) => {
        const currentPeer = config.url === peerA.link ? peerA : peerB;
        return {
          connect: async () => {},
          close: async () => {},
          getLastServerInfoMessage: () => ({ serverId: currentPeer.serverId, version: "0.21.0", features: { plugins: true } }),
          invokePluginRpc: async (_p, _m, input) => handleRelayCarrierRequest(input, (request) => {
            if (request.operation === RELAY_CARRIER_HELLO_OPERATION) {
              const req = relayCarrierHelloRequestSchema.parse(request.payload);
              return {
                nonce: req.nonce,
                serverId: currentPeer.serverId,
                protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                plugin: CROSS_DAEMON_PLUGIN_VERSION,
                paseo: "0.21.0",
                operations: [RELAY_CARRIER_HELLO_OPERATION, "echo"],
              };
            }
            return "ok";
          }),
        };
      },
    };
    const carrier = createRelayCarrier({
      daemonVersion: "0.21.0",
      compatibilityCache: cache,
      helloCacheTtlMs: 5_000,
      now: () => nowMs,
      warn: (m) => warnings.push(m),
      log: () => {},
      clientFactory: factory,
    });

    await expect(carrier.call(peerA, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toBe("ok");
    await expect(carrier.call(peerB, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toBe("ok");
    expect(warnings.filter((w) => w.includes("on this daemon"))).toHaveLength(1);
    expect(warnings.filter((w) => w.includes("on peer alpha"))).toHaveLength(1);
    expect(warnings.filter((w) => w.includes("on peer beta"))).toHaveLength(1);

    carrier.invalidatePeer(peerA.serverId);
    nowMs += 10_000;
    await expect(carrier.call(peerB, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toBe("ok");
    expect(warnings.filter((w) => w.includes("on this daemon"))).toHaveLength(1);
    expect(warnings.filter((w) => w.includes("on peer beta"))).toHaveLength(1);

    await expect(carrier.call(peerA, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toBe("ok");
    expect(warnings.filter((w) => w.includes("on this daemon"))).toHaveLength(1);
    expect(warnings.filter((w) => w.includes("on peer alpha"))).toHaveLength(2);

    carrier.clearCache();
    await expect(carrier.call(peerB, "echo", null, { deadlineAt: nowMs + 1000, mutating: false })).resolves.toBe("ok");
    expect(warnings.filter((w) => w.includes("on this daemon"))).toHaveLength(2);
  });

  it("does not block relayCarrier.call on a slow onSelfTest callback", async () => {
    let releaseSelfTest!: () => void;
    const blockedSelfTest = new Promise<void>((resolve) => { releaseSelfTest = resolve; });
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1",
      clientFactory: fakeFactory(async (_p, _m, input) => handleRelayCarrierRequest(input, () => "fast-ok")),
      onSelfTest: async () => { await blockedSelfTest; },
      log: () => {},
    });
    await expect(carrier.call(peer, "echo", null, { deadlineAt: Date.now() + 200, mutating: false }))
      .resolves.toBe("fast-ok");
    releaseSelfTest();
  });
});
