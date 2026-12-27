import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { loadavg } from "node:os";
import { join, resolve } from "node:path";
import { afterAll, afterEach, describe, expect, it } from "vitest";
import { CROSS_DAEMON_PLUGIN_VERSION } from "../shared/relay-carrier.shared";
import { createPasswordSealer } from "./password-sealer.server";
import { readDaemonSecretKey } from "./daemon-secret-key.server";
import { createTargetHeaderStore } from "./target-header-store.server";
import { remoteTargetKey } from "./remote-target-manifests.server";
import { targetProxyFileName, waitForToolProxyReady } from "./tool-proxy.server";
import { relayServerName } from "./relay-server-name.server";
import {
  agyInvalidToolLines,
  antigravityTarget,
  cleanAgyCache,
  cleanupIsolatedResources,
  configure,
  createRealAgent,
  DERIVED_CLAUDE,
  descendantProcesses,
  execFile,
  expectInvokeFailure,
  homes,
  installCrossDaemon,
  invokePlugin,
  listDir,
  LONG_TARGET,
  measureReplySize,
  OVERLONG_TOOL,
  pairing,
  paseo,
  pluginFolder,
  pluginLogLines,
  processEnvHas,
  REAL_SHAPED_TARGET,
  REAL_SHAPED_TOOLS,
  registerRealDaemonSignalHandlers,
  removeInstallClone,
  requireAntigravity,
  reservePort,
  runInjectedProxy,
  runtimeSpecA,
  runtimeSpecB,
  setRelayEnabled,
  setRemoteTargets,
  shortCanary,
  startAntigravityPair,
  startCrossPair,
  startDaemon,
  startMcpTarget,
  startNamingPair,
  storedAgentConfig,
  storedServerFor,
  storedSettingsVersion,
  waitFor,
  WARN_TARGET,
  withAgentClient,
  writeTargets,
} from "./relay-carrier.real-daemon.test-support";

const enabled = process.env.PASEO_REAL_DAEMON === "1";
const crossVersionBinB = process.env.CROSS_DAEMON_REAL_PASEO_BIN_B;
const crossVersionSkipReason = !enabled
  ? "set PASEO_REAL_DAEMON=1 to run"
  : crossVersionBinB
    ? ""
    : "set CROSS_DAEMON_REAL_PASEO_BIN_B to run cross-version legs";

registerRealDaemonSignalHandlers();

afterEach(cleanupIsolatedResources);
afterAll(async () => {
  await cleanupIsolatedResources();
  removeInstallClone();
});

describe("real isolated-daemon relay carrier", () => {
  it.skipIf(!enabled)("round-trips A -> paired B -> A through DaemonClient.invokePluginRpc", async () => {
    const homeA = await mkdtemp("/tmp/cd-carrier-a-");
    const homeB = await mkdtemp("/tmp/cd-carrier-b-");
    homes.push(homeA, homeB);
    await configure(homeA, 17691);
    await configure(homeB, 17692);
    await startDaemon(homeA, 17691);
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    await installCrossDaemon(homeA);
    await startDaemon(homeB, 17692);
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    await installCrossDaemon(homeB);
    const a = await pairing(homeA);
    const b = await pairing(homeB);
    const resultAB = await invokePlugin(a, "cross-daemon.test-relay-trigger", {
      peer: { serverId: b.serverId, name: "isolated-b", link: b.url },
      payload: { direction: "A-to-B", value: "real-daemon" },
    });
    const resultBA = await invokePlugin(b, "cross-daemon.test-relay-trigger", {
      peer: { serverId: a.serverId, name: "isolated-a", link: a.url },
      payload: { direction: "B-to-A", value: "real-daemon" },
    });
    expect(resultAB).toEqual({ operation: "echo", payload: { direction: "A-to-B", value: "real-daemon" }, mutating: false, serverId: b.serverId });
    expect(resultBA).toEqual({ operation: "echo", payload: { direction: "B-to-A", value: "real-daemon" }, mutating: false, serverId: a.serverId });
    for (const sizeMiB of [1, 2, 4]) {
      const measurement = await measureReplySize(a, b, sizeMiB * 1024 * 1024);
      console.log(`REAL_DAEMON_REPLY_SIZE_SUMMARY sizeMiB=${sizeMiB} status=${measurement.status} elapsedMs=${Math.round(measurement.elapsedMs)} peakRssMiB=${measurement.peakRssMiB.toFixed(1)} load1m=${loadavg()[0].toFixed(1)}`);
      expect(measurement.status).toBe("PASS");
    }
    console.log(`REAL_DAEMON_CARRIER_SUMMARY PASS A(${a.serverId})->B(${b.serverId})->A; exitCode=0`);
  }, 300_000);

  it.skipIf(!enabled)("forwards HTTP tunnel calls (>= 50 calls median/p95, headers, SSE) and recovers from relay outage across two isolated real daemons", async () => {
    const targetSockets = new Set<import("node:net").Socket>();
    const targetServer = createHttpServer((req, res) => {
      if (req.url === "/health") {
        res.statusCode = 200;
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ ok: true }));
        return;
      }
      if (req.url === "/sse") {
        res.statusCode = 200;
        res.setHeader("content-type", "text/event-stream");
        res.setHeader("mcp-session-id", String(req.headers["mcp-session-id"] ?? ""));
        res.flushHeaders();
        res.write("event: message\ndata: {\"step\":1}\n\n");
        setTimeout(() => {
          if (!res.destroyed) res.end("event: message\ndata: {\"step\":2}\n\n");
        }, 40);
        return;
      }
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        res.statusCode = 200;
        res.setHeader("content-type", "application/json");
        res.setHeader("mcp-session-id", String(req.headers["mcp-session-id"] ?? ""));
        res.end(JSON.stringify({
          ok: true,
          auth: req.headers.authorization ?? null,
          session: req.headers["mcp-session-id"] ?? null,
          body: Buffer.concat(chunks).toString("utf8"),
        }));
      });
    });
    targetServer.on("connection", (sock) => {
      targetSockets.add(sock);
      sock.on("close", () => targetSockets.delete(sock));
    });
    await new Promise<void>((resolvePromise) => targetServer.listen(0, "127.0.0.1", resolvePromise));
    const targetAddress = targetServer.address();
    if (!targetAddress || typeof targetAddress === "string") throw new Error("target did not bind port");
    const targetUrl = `http://127.0.0.1:${targetAddress.port}`;

    try {
      const homeA = await mkdtemp("/tmp/cd-tun-a-");
      const homeB = await mkdtemp("/tmp/cd-tun-b-");
      homes.push(homeA, homeB);
      const [portA, portB, listenPort] = await Promise.all([reservePort(), reservePort(), reservePort()]);
      await Promise.all([configure(homeA, portA), configure(homeB, portB)]);
      await startDaemon(homeA, portA);
      await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
      await installCrossDaemon(homeA);
      const childB = await startDaemon(homeB, portB);
      await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
      await installCrossDaemon(homeB);

      const [a, b] = await Promise.all([pairing(homeA), pairing(homeB)]);

      const stateDirA = resolve(homeA, "plugin-data", "cross-daemon");
      const stateDirB = resolve(homeB, "plugin-data", "cross-daemon");
      mkdirSync(stateDirA, { recursive: true, mode: 0o700 });
      mkdirSync(stateDirB, { recursive: true, mode: 0o700 });
      const tunnelFileB = resolve(stateDirB, "tunnels.json");
      writeFileSync(tunnelFileB, JSON.stringify({
        version: 1,
        enabled: true,
        routes: [{
          name: "example-service",
          enabled: true,
          targetUrl,
          allowedPeers: [a.serverId],
          deadlineMs: 10_000,
        }],
      }), { mode: 0o600 });
      chmodSync(tunnelFileB, 0o600);

      const tunnelFileA = resolve(stateDirA, "tunnels.json");
      writeFileSync(tunnelFileA, JSON.stringify({
        version: 1,
        enabled: true,
        listeners: [{
          name: "local-service",
          enabled: true,
          listenHost: "127.0.0.1",
          listenPort,
          peer: b.serverId,
          target: "example-service",
          deadlineMs: 5_000,
          connectTimeoutMs: 5_000,
        }],
      }), { mode: 0o600 });
      chmodSync(tunnelFileA, 0o600);

      await setRelayEnabled(a, true);
      await setRelayEnabled(b, true);
      await invokePlugin(a, "cross-daemon.set-peers", {
        peers: [{ serverId: b.serverId, name: "peer-b", link: b.url }],
        answeredServerIds: [b.serverId],
      });

      await waitFor(
        async () => {
          const res = await fetch(`http://127.0.0.1:${listenPort}/health`);
          return `${res.status}:${await res.text()}`;
        },
        (val) => val.startsWith("200:"),
        "isolated real-daemon HTTP tunnel listener",
      );

      // 1. >= 50 calls through the real Paseo relay with per-request headers.
      const totalCalls = 60;
      const latenciesMs: number[] = [];
      for (let i = 0; i < totalCalls; i += 1) {
        const t0 = performance.now();
        const res = await fetch(`http://127.0.0.1:${listenPort}/echo`, {
          method: "POST",
          headers: {
            Authorization: `Bearer real-token-${i}`,
            "Mcp-Session-Id": `real-sess-${i}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ seq: i }),
        });
        expect(res.status).toBe(200);
        expect(res.headers.get("mcp-session-id")).toBe(`real-sess-${i}`);
        const json = await res.json() as { ok: boolean; auth: string; session: string; body: string };
        expect(json).toEqual({
          ok: true,
          auth: `Bearer real-token-${i}`,
          session: `real-sess-${i}`,
          body: JSON.stringify({ seq: i }),
        });
        latenciesMs.push(performance.now() - t0);
      }
      const sorted = [...latenciesMs].sort((x, y) => x - y);
      const medianMs = sorted[Math.floor(sorted.length / 2)];
      const p95Ms = sorted[Math.min(sorted.length - 1, Math.ceil(sorted.length * 0.95) - 1)];
      console.log(`REAL_DAEMON_HTTP_TUNNEL_LATENCY calls=${totalCalls} medianMs=${medianMs.toFixed(2)} p95Ms=${p95Ms.toFixed(2)}`);
      expect(latenciesMs.length).toBeGreaterThanOrEqual(50);

      // 2. SSE streaming through the real relay.
      const sseRes = await fetch(`http://127.0.0.1:${listenPort}/sse`, {
        headers: { "Mcp-Session-Id": "real-sse-1" },
      });
      expect(sseRes.status).toBe(200);
      expect(sseRes.headers.get("content-type")).toContain("text/event-stream");
      expect(sseRes.headers.get("mcp-session-id")).toBe("real-sse-1");
      const sseBody = await sseRes.text();
      expect(sseBody).toContain('{"step":1}');
      expect(sseBody).toContain('{"step":2}');

      // 3. Real relay outage & self-recovery: stop daemon B -> fast bounded error, restart B -> self-recovers without restarting A.
      await paseo(["daemon", "stop", "--home", homeB], 15_000);
      await new Promise<void>((resolveExit) => {
        if (childB.exitCode !== null) { resolveExit(); return; }
        childB.once("exit", () => resolveExit());
        setTimeout(() => { childB.kill("SIGKILL"); resolveExit(); }, 5_000);
      });

      const downStart = performance.now();
      const downRes = await fetch(`http://127.0.0.1:${listenPort}/health`);
      const downElapsedMs = performance.now() - downStart;
      expect([502, 504]).toContain(downRes.status);
      expect(downElapsedMs).toBeLessThan(8_000);

      await startDaemon(homeB, portB);
      await waitFor(
        async () => JSON.parse(await paseo(["plugin", "ls", "cross-daemon", "--home", homeB, "--json"], 15_000)) as Array<{ status?: string }>,
        (plugins) => plugins[0]?.status === "running",
        `restarted cross-daemon plugin in ${homeB}`,
      );

      await waitFor(
        async () => {
          const res = await fetch(`http://127.0.0.1:${listenPort}/health`);
          return res.status;
        },
        (status) => status === 200,
        "self-recovered HTTP tunnel after daemon B restart",
      );
      console.log(`REAL_DAEMON_HTTP_TUNNEL_RECOVERY downStatus=${downRes.status} downMs=${Math.round(downElapsedMs)} recoveredStatus=200`);
    } finally {
      for (const s of targetSockets) s.destroy();
      targetServer.closeAllConnections?.();
      await new Promise<void>((resolveClose) => targetServer.close(() => resolveClose()));
    }
  }, 300_000);

  it.skipIf(!enabled)("runs carrier.hello self-test both directions on head and detects base 258d1b63 as pass-legacy", async () => {
    const homeA = await mkdtemp("/tmp/cd-hello-a-");
    const homeB = await mkdtemp("/tmp/cd-hello-b-");
    const homePlain = await mkdtemp("/tmp/cd-hello-p-");
    const homeLegacy = await mkdtemp("/tmp/cd-hello-l-");
    homes.push(homeA, homeB, homePlain, homeLegacy);
    const [portA, portB, portPlain, portLegacy] = await Promise.all([reservePort(), reservePort(), reservePort(), reservePort()]);
    await Promise.all([
      configure(homeA, portA),
      configure(homeB, portB),
      configure(homePlain, portPlain),
      configure(homeLegacy, portLegacy),
    ]);

    await startDaemon(homeA, portA);
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    await installCrossDaemon(homeA);

    await startDaemon(homeB, portB);
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    await installCrossDaemon(homeB);

    // Receiver with no test env flags and default switched-off settings must still answer carrier.hello.
    await startDaemon(homePlain, portPlain, { PASEO_CROSS_DAEMON_TEST_ECHO: "0" });
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    await installCrossDaemon(homePlain);

    const baseRef = process.env.CROSS_DAEMON_BASE_REF || "258d1b6304b61bf6a5048cffe101814897449e1f";
    await startDaemon(homeLegacy, portLegacy, { PASEO_CROSS_DAEMON_TEST_ECHO: "0" });
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    await installCrossDaemon(homeLegacy, baseRef);

    const [a, b, plain, legacy] = await Promise.all([pairing(homeA), pairing(homeB), pairing(homePlain), pairing(homeLegacy)]);

    const helloAB = await invokePlugin(a, "cross-daemon.test-hello-trigger", {
      peer: { serverId: b.serverId, name: "isolated-b", link: b.url },
    });
    const helloBA = await invokePlugin(b, "cross-daemon.test-hello-trigger", {
      peer: { serverId: a.serverId, name: "isolated-a", link: a.url },
    });
    const helloPlain = await invokePlugin(a, "cross-daemon.test-hello-trigger", {
      peer: { serverId: plain.serverId, name: "isolated-plain", link: plain.url },
    });
    const helloLegacy = await invokePlugin(a, "cross-daemon.test-hello-trigger", {
      peer: { serverId: legacy.serverId, name: "isolated-legacy", link: legacy.url },
    });

    expect(helloAB).toMatchObject({
      result: "pass",
      paseo: "0.19.1",
      protocol: { min: 1, max: 1 },
      reply: { serverId: b.serverId, paseo: "0.19.1", operations: expect.arrayContaining(["carrier.hello"]) },
    });
    expect(helloBA).toMatchObject({
      result: "pass",
      paseo: "0.19.1",
      protocol: { min: 1, max: 1 },
      reply: { serverId: a.serverId, paseo: "0.19.1", operations: expect.arrayContaining(["carrier.hello"]) },
    });
    expect(helloPlain).toMatchObject({
      result: "pass",
      paseo: "0.19.1",
      protocol: { min: 1, max: 1 },
      reply: { serverId: plain.serverId, paseo: "0.19.1", operations: expect.arrayContaining(["carrier.hello"]) },
    });
    expect(helloLegacy).toMatchObject({
      result: "pass-legacy",
      paseo: "0.19.1",
      protocol: null,
    });
    console.log(`REAL_DAEMON_HELLO_SUMMARY PASS head<->head=pass head->plain=pass head->base(${baseRef.slice(0, 8)})=pass-legacy; exitCode=0`);
  }, 300_000);

  it.skipIf(!enabled)("injects a remote target through the production agent launch path", async () => {
    const alpha = await startMcpTarget("alpha_echo", "ALPHA");
    const slow = await startMcpTarget("slow_echo", "SLOW");
    const homeA = await mkdtemp("/tmp/cd-injection-a-");
    const homeB = await mkdtemp("/tmp/cd-injection-b-");
    homes.push(homeA, homeB);
    const portA = await reservePort();
    const portB = await reservePort();
    await configure(homeA, portA);
    await configure(homeB, portB);
    await startDaemon(homeA, portA);
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    await installCrossDaemon(homeA);
    await startDaemon(homeB, portB);
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    await writeTargets(homeB, [
      { name: "test-alpha", url: alpha.url, deadlineMs: 2_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, manifest: { version: alpha.manifest, tools: alpha.tools }, enabled: true, headerRefs: {} },
      { name: "test-slow", url: slow.url, deadlineMs: 20_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, manifest: { version: slow.manifest, tools: slow.tools }, enabled: true, headerRefs: {} },
    ]);
    await installCrossDaemon(homeB);
    const a = await pairing(homeA);
    const b = await pairing(homeB);
    const peer = { serverId: b.serverId, name: "target-b", link: b.url };
    await setRelayEnabled(a, true);
    await setRelayEnabled(b, true);
    await invokePlugin(a, "cross-daemon.set-peers", { peers: [peer], answeredServerIds: [peer.serverId] });
    await setRemoteTargets(a, [{ peer: peer.serverId, target: "test-alpha" }]);
    const alphaCachePath = resolve(homeA, "plugin-data", "cross-daemon", "remote-target-manifests.json");
    await waitFor(async () => JSON.parse(readFileSync(alphaCachePath, "utf8")) as { entries?: Array<{ target?: string }> }, (cache) => cache.entries?.some((entry) => entry.target === "test-alpha") === true, "warm remote target manifest");
    const warmAgent = await createRealAgent(a, homeA);
    expect(warmAgent.id).toEqual(expect.any(String));
    const warmProxyPath = resolve(homeA, "plugin-data", "cross-daemon", targetProxyFileName(remoteTargetKey(peer.serverId, "test-alpha")));
    await waitForToolProxyReady(warmProxyPath);
    const warmInjected = await runInjectedProxy({ command: process.execPath, args: [warmProxyPath], env: { ELECTRON_RUN_AS_NODE: "1" } }, "alpha_echo");
    expect(warmInjected.tools).toEqual(alpha.tools);
    expect(warmInjected.call).toEqual({ content: [{ type: "text", text: "ALPHA:through-injection" }] });
    console.log(`REAL_DAEMON_INJECTION_WARM_SUMMARY PASS prelaunch-cache=true tools=${warmInjected.tools.length} schemas=exact; exitCode=0`);
    await rm(warmProxyPath, { force: true });

    slow.delayNextToolsList(12_000);
    await setRemoteTargets(a, [{ peer: peer.serverId, target: "test-slow" }]);
    const slowProxyPath = resolve(homeA, "plugin-data", "cross-daemon", targetProxyFileName(remoteTargetKey(peer.serverId, "test-slow")));
    const coldFirstAgent = await createRealAgent(a, homeA);
    expect(coldFirstAgent.id).toEqual(expect.any(String));
    expect(existsSync(slowProxyPath)).toBe(false);
    expect(readFileSync(resolve(homeA, "daemon.log"), "utf8")).toContain("remote target test-slow discovery failed; no server was injected");
    await waitFor(async () => JSON.parse(readFileSync(alphaCachePath, "utf8")) as { entries?: Array<{ target?: string }> }, (cache) => cache.entries?.some((entry) => entry.target === "test-slow") === true, "background remote target manifest");
    const coldLaterAgent = await createRealAgent(a, homeA);
    expect(coldLaterAgent.id).toEqual(expect.any(String));
    await waitForToolProxyReady(slowProxyPath);
    const coldInjected = await runInjectedProxy({ command: process.execPath, args: [slowProxyPath], env: { ELECTRON_RUN_AS_NODE: "1" } }, "slow_echo");
    expect(coldInjected.tools).toEqual(slow.tools);
    expect(coldInjected.call).toEqual({ content: [{ type: "text", text: "SLOW:through-injection" }] });
    console.log(`REAL_DAEMON_INJECTION_COLD_SUMMARY PASS warning=visible first=no-server later=server background-cache=true; exitCode=0`);
    await rm(slowProxyPath, { force: true });

    await writeTargets(homeB, [{ name: "test-alpha", url: alpha.url, deadlineMs: 2_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, manifest: { version: alpha.manifest, tools: alpha.tools }, enabled: false, headerRefs: {} }]);
    await setRemoteTargets(a, [{ peer: peer.serverId, target: "test-alpha" }]);
    const disabledAgent = await createRealAgent(a, homeA);
    expect(disabledAgent.id).toEqual(expect.any(String));
    const proxyPath = resolve(homeA, "plugin-data", "cross-daemon", targetProxyFileName(remoteTargetKey(peer.serverId, "test-alpha")));
    expect(existsSync(proxyPath)).toBe(false);
    await writeTargets(homeB, [{ name: "test-alpha", url: alpha.url, deadlineMs: 2_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, manifest: null, enabled: false, headerRefs: {} }]);
    const unpinnedAgent = await createRealAgent(a, homeA);
    expect(unpinnedAgent.id).toEqual(expect.any(String));
    expect(existsSync(proxyPath)).toBe(false);
    console.log(`REAL_DAEMON_INJECTION_SUMMARY PASS disabled=no-server unpinned=no-server; exitCode=0`);
  }, 300_000);

  it.skipIf(!enabled)("forwards two real Streamable HTTP MCP targets through A -> B -> A", async () => {
    const alpha = await startMcpTarget("alpha_echo", "ALPHA", undefined, { slowMs: 3_000, controlSlowMs: 100 });
    const beta = await startMcpTarget("beta_echo", "BETA", "SYNTHETIC_BETA_AUTH_CANARY");
    const disabled = await startMcpTarget("disabled_echo", "DISABLED");
    const targetConfig = JSON.stringify({
      "test-alpha": { url: alpha.url, manifest: { version: alpha.manifest, tools: alpha.tools }, deadlineMs: 2_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, enabled: true, headers: {} },
      "test-beta": { url: beta.url, manifest: { version: beta.manifest, tools: beta.tools }, deadlineMs: 10_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, enabled: true, headers: { authorization: "SYNTHETIC_BETA_AUTH_CANARY" } },
      "test-disabled": { url: disabled.url, manifest: { version: disabled.manifest, tools: disabled.tools }, deadlineMs: 10_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, enabled: false, headers: {} },
    });
    const homeA = await mkdtemp("/tmp/cd-target-a-");
    const homeB = await mkdtemp("/tmp/cd-target-b-");
    homes.push(homeA, homeB);
    const portA = await reservePort();
    const portB = await reservePort();
    await configure(homeA, portA);
    await configure(homeB, portB);
    await startDaemon(homeA, portA, { PASEO_CROSS_DAEMON_TEST_TARGET_CONFIG: targetConfig });
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    await installCrossDaemon(homeA);
    await startDaemon(homeB, portB, { PASEO_CROSS_DAEMON_TEST_TARGET_CONFIG: targetConfig });
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
    const stateDirB = resolve(homeB, "plugin-data", "cross-daemon");
    const targetFile = resolve(stateDirB, "targets.json");
    const headerFile = resolve(stateDirB, "target-headers.json");
    mkdirSync(stateDirB, { recursive: true, mode: 0o700 });
    writeFileSync(targetFile, JSON.stringify({
      version: 1,
      targets: [{
        name: "example-target",
        url: "http://127.0.0.1:43123/mcp",
        deadlineMs: 30_000,
        maxRequestBytes: 262_144,
        maxResponseBytes: 262_144,
        manifest: null,
        enabled: false,
        headerRefs: { authorization: "example-token" },
      }],
    }, null, 2), { mode: 0o600 });
    createTargetHeaderStore(stateDirB, createPasswordSealer(readDaemonSecretKey(homeB)))
      .write("example-target", "example-token", "SYNTHETIC_SECRET_CANARY");
    await installCrossDaemon(homeB);
    const a = await pairing(homeA);
    const b = await pairing(homeB);
    const peer = { serverId: b.serverId, name: "target-b", link: b.url };
    await setRelayEnabled(a, true);
    await setRelayEnabled(b, true);
    const registered = { name: "test-alpha", url: alpha.url, deadlineMs: 2_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, manifest: { version: alpha.manifest, tools: alpha.tools }, enabled: true, headerRefs: {} };
    const registeredBeta = { name: "test-beta", url: beta.url, deadlineMs: 10_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, manifest: { version: beta.manifest, tools: beta.tools }, enabled: true, headerRefs: { authorization: "beta-token" } };
    const registeredDisabled = { name: "test-disabled", url: disabled.url, deadlineMs: 10_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, manifest: { version: disabled.manifest, tools: disabled.tools }, enabled: false, headerRefs: {} };
    createTargetHeaderStore(stateDirB, createPasswordSealer(readDaemonSecretKey(homeB)))
      .write("test-beta", "beta-token", "SYNTHETIC_BETA_AUTH_CANARY");
    await writeTargets(homeB, [registered, registeredBeta, registeredDisabled]);
    const request = (kind: "tools/list" | "tools/call", target: "test-alpha" | "test-beta" | "test-disabled", name?: string, value = "through-carrier") => ({
      peer,
      request: kind === "tools/list"
        ? { kind, request: { target, expectedManifest: target === "test-alpha" ? alpha.manifest : beta.manifest } }
        : { kind, request: { target, name: name!, arguments: { value } } },
    });
    const switchState = await invokePlugin(a, "settings.cross-daemon.read", {}) as { revision: string; values: Record<string, unknown> };
    const switchedOff = await invokePlugin(a, "settings.cross-daemon.write", {
      revision: switchState.revision,
      values: { ...switchState.values, enabled: false },
    }) as { revision: string };
    const offReply = await invokePlugin(a, "cross-daemon.relay", {
      protocolVersion: 1,
      requestId: randomUUID(),
      operation: "mcp.tools/list",
      deadlineMs: 1_000,
      mutating: false,
      payload: { kind: "tools/list", request: { target: "test-disabled" } },
    }) as { status: string; error?: { code?: string } };
    expect(offReply).toMatchObject({ status: "error", error: { code: "unavailable" } });
    expect(disabled.wasContacted()).toBe(false);
    await invokePlugin(a, "settings.cross-daemon.write", { revision: switchedOff.revision, values: switchState.values });
    const alphaList = await invokePlugin(a, "cross-daemon.test-target-trigger", request("tools/list", "test-alpha"));
    const betaList = await invokePlugin(a, "cross-daemon.test-target-trigger", request("tools/list", "test-beta"));
    const alphaCall = await invokePlugin(a, "cross-daemon.test-target-trigger", request("tools/call", "test-alpha", "alpha_echo"));
    const betaCall = await invokePlugin(a, "cross-daemon.test-target-trigger", request("tools/call", "test-beta", "beta_echo"));
    expect(alphaList).toEqual({ manifest: alpha.manifest, result: { tools: alpha.tools } });
    expect(betaList).toEqual({ manifest: beta.manifest, result: { tools: beta.tools } });
    expect(alphaCall).toEqual({ manifest: alpha.manifest, result: { content: [{ type: "text", text: "ALPHA:through-carrier" }] } });
    expect(betaCall).toEqual({ manifest: beta.manifest, result: { content: [{ type: "text", text: "BETA:through-carrier" }] } });
    expect(beta.wasAuthorized()).toBe(true);
    const disabledOutcome = await (async () => {
      try {
        await invokePlugin(a, "cross-daemon.test-target-trigger", request("tools/list", "test-disabled"));
        return "unexpected-success";
      } catch (error) {
        return String(error);
      }
    })();
    expect(disabledOutcome).toContain("target registration is unknown or disabled");
    expect(disabled.wasContacted()).toBe(false);
    const policyOutcomes: unknown[] = [];
    for (const action of ["create", "change", "enable"] as const) {
      policyOutcomes.push(await invokePlugin(a, "cross-daemon.test-target-policy", { peer, action }));
    }
    const targetBytesBefore = readFileSync(targetFile);
    const targetMtimeBefore = statSync(targetFile, { bigint: true }).mtimeNs;
    const headerBytesBefore = readFileSync(headerFile);
    const headerMtimeBefore = statSync(headerFile, { bigint: true }).mtimeNs;
    expect(policyOutcomes).toHaveLength(3);
    for (const outcome of policyOutcomes) {
      expect(outcome).toMatchObject({ writeStatus: "saved", resetStatus: "saved", restoreStatus: "saved", settingsRestored: true, removedRpcRejections: [true, true] });
      expect(JSON.stringify(outcome)).not.toContain("43123");
      expect(JSON.stringify(outcome)).not.toContain("SYNTHETIC_SECRET_CANARY");
    }
    const settingsRead = await invokePlugin(b, "settings.cross-daemon.read", {});
    const settingsText = JSON.stringify(settingsRead);
    expect(settingsText).not.toContain("43123");
    expect(settingsText).not.toContain("SYNTHETIC_SECRET_CANARY");
    expect(settingsText).not.toContain("example-target");
    expect(readFileSync(targetFile)).toEqual(targetBytesBefore);
    expect(statSync(targetFile, { bigint: true }).mtimeNs).toBe(targetMtimeBefore);
    expect(readFileSync(headerFile)).toEqual(headerBytesBefore);
    expect(statSync(headerFile, { bigint: true }).mtimeNs).toBe(headerMtimeBefore);
    console.log(`REAL_DAEMON_TARGET_POLICY_SUMMARY PASS read=returned write=saved reset=saved restore=saved targetFields=stripped targetsFile=unchanged-bytes-and-mtime headerStore=unchanged-bytes-and-mtime removed-target-RPCs=absent disabled=not-contacted; exitCode=0`);
    const slowOutcome = await (async () => {
      try {
        return { ok: true, text: JSON.stringify(await invokePlugin(a, "cross-daemon.test-target-trigger", request("tools/call", "test-alpha", "alpha_echo", "slow"))) };
      } catch (error) {
        return { ok: false, text: `${String(error)} ${JSON.stringify(error)}` };
      }
    })();
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_200));
    expect(slowOutcome.ok).toBe(false);
    expect(slowOutcome.text).toContain("mutation outcome is unknown");
    const cancelledCall = alpha.slowCalls().find((call) => call.value === "slow");
    expect(cancelledCall).toEqual({ value: "slow", started: true, aborted: true, committed: false });

    const controlOutcome = await (async () => {
      try {
        return { ok: true, text: JSON.stringify(await invokePlugin(a, "cross-daemon.test-target-trigger", request("tools/call", "test-alpha", "alpha_echo", "slow-control"))) };
      } catch (error) {
        return { ok: false, text: `${String(error)} ${JSON.stringify(error)}` };
      }
    })();
    expect(controlOutcome).toMatchObject({ ok: true });
    const controlCall = alpha.slowCalls().find((call) => call.value === "slow-control");
    expect(controlCall).toEqual({ value: "slow-control", started: true, aborted: false, committed: true });
    if (!cancelledCall || !controlCall) throw new Error("slow target observations were not recorded");
    expect(alpha.slowCommits()).toBe(1);
    console.log(`REAL_DAEMON_TARGET_SLOW_SUMMARY PASS cancelled=outcome-unknown aborted=${cancelledCall.aborted} commits=${Number(cancelledCall.committed)} control=completed aborted=${controlCall.aborted} commits=${Number(controlCall.committed)}; exitCode=0`);
    console.log(`REAL_DAEMON_TARGET_SUMMARY PASS A(${a.serverId})->B(${b.serverId}) alpha+beta tools/list+tools/call; exitCode=0`);
  }, 600_000);
});

// Opt-in: PASEO_REAL_ANTIGRAVITY=1 runs a real antigravity agent on isolated daemons. It spends one
// short model turn and needs the `agy` CLI signed in. The default test run skips it.
const antigravityEnabled = process.env.PASEO_REAL_ANTIGRAVITY === "1";
const agyOnPath = antigravityEnabled && (() => {
  try {
    execFileSync("which", ["agy"], { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
})();
const antigravitySkipReason = !antigravityEnabled ? "set PASEO_REAL_ANTIGRAVITY=1 to run" : agyOnPath ? "" : "the agy CLI is not on PATH";
if (antigravitySkipReason) console.info(`REAL_ANTIGRAVITY_SKIPPED reason="${antigravitySkipReason}"`);
const antigravityModel = process.env.PASEO_REAL_ANTIGRAVITY_MODEL || "gemini-4-hydrogen";

describe("real isolated-daemon antigravity injection", () => {
  it.skipIf(antigravitySkipReason !== "")(`antigravity agent calls a relay target through the injected server${antigravitySkipReason ? ` [skipped: ${antigravitySkipReason}]` : ""}`, async (context) => {
    const pair = await startAntigravityPair("tbag-a-", "tbag-b-");
    await requireAntigravity(pair.homeA, context.skip);
    const serverName = relayServerName(pair.key, antigravityTarget);
    const cacheDir = join(pair.agyRoot, "mcp", serverName);
    const canary = shortCanary();
    try {
      const agent = await createRealAgent(pair.a, pair.homeA, { provider: "antigravity", modeId: "full-access", model: antigravityModel, thinkingOptionId: "low" });
      const stored = await storedAgentConfig(pair.homeA, agent.id);
      const prompt = [
        "List the names of the MCP servers and tools you have.",
        `Then call the tool echo on the MCP server ${serverName} exactly once with value "${canary}", or reply NOT FOUND if that server or tool is absent.`,
        "Call no other tool. Do not read files or run commands.",
      ].join(" ");
      const finish = await withAgentClient(pair.a, async (client) => {
        await client.sendAgentMessage(agent.id, prompt);
        return client.waitForFinish(agent.id, 240_000);
      });
      const timeline = await withAgentClient(pair.a, (client) => client.fetchAgentTimeline(agent.id, { limit: 200 }));
      const timelineToolCall = JSON.stringify((timeline as { entries?: unknown[] }).entries ?? timeline)
        .split(prompt).join("").includes(serverName);
      const processes = await descendantProcesses(pair.daemonPid);
      const crossDaemonProxies = processes.filter((process) => /tool-proxy\.cjs/.test(process.command));
      const injectedCrossDaemon = crossDaemonProxies.some((process) => process.command.includes(pair.homeA));
      const staticCrossDaemon = crossDaemonProxies.some((process) => !process.command.includes(pair.homeA));
      const relayProxy = processes.find((process) => process.command.includes(targetProxyFileName(pair.key)));
      const agentIdReachedProxy = relayProxy ? String(await processEnvHas(relayProxy.pid, `PASEO_AGENT_ID=${agent.id}`)) : "proxy-not-running";
      const canaryCalls = pair.target.toolCallValues().filter((value) => value.startsWith("CANARY-"));
      const proxyPath = resolve(pair.homeA, "plugin-data", "cross-daemon", targetProxyFileName(pair.key));
      const proxyPinsManifest = existsSync(proxyPath) && readFileSync(proxyPath, "utf8").includes(`"expectedManifest":"${pair.target.manifest}"`);
      console.log(`REAL_ANTIGRAVITY_SUMMARY model=${antigravityModel} relayInjected=${serverName in (stored.mcpServers ?? {})} crossDaemonInjected=${"cross-daemon" in (stored.mcpServers ?? {})} toolPolicy=${stored.toolPolicy ? "present" : "absent"} finish=${finish.status} canaryCalls=${canaryCalls.length} canaryMatches=${canaryCalls.filter((value) => value === canary).length} proxyPinsManifest=${proxyPinsManifest} timelineMentionsRelay=${timelineToolCall} cacheDir=${existsSync(cacheDir)} crossDaemonKept=${injectedCrossDaemon && staticCrossDaemon ? "both" : injectedCrossDaemon ? "injected" : staticCrossDaemon ? "static" : "none-running"} agentIdReachedProxy=${agentIdReachedProxy}`);
      console.log(`REAL_ANTIGRAVITY_REPLY ${JSON.stringify((finish.lastMessage ?? "").slice(0, 800))}`);
      await withAgentClient(pair.a, (client) => client.archiveAgent(agent.id)).catch(() => {});
      expect(stored.mcpServers?.[serverName]).toEqual({ type: "stdio", command: expect.any(String), args: [proxyPath], env: { ELECTRON_RUN_AS_NODE: "1" } });
      expect(stored.mcpServers?.["cross-daemon"]).toBeDefined();
      expect(stored.toolPolicy).toBeUndefined();
      expect(staticCrossDaemon).toBe(false);
      expect(finish.status).toBe("idle");
      expect(canaryCalls).toHaveLength(1);
      expect(canaryCalls[0]).toMatch(/^CANARY-[0-9a-f]{8}$/i);
      expect(proxyPinsManifest).toBe(true);
    } finally {
      if (/^relay-[A-Za-z0-9_-]+$/.test(serverName)) rmSync(cacheDir, { recursive: true, force: true });
    }
  }, 600_000);

  it.skipIf(antigravitySkipReason !== "")(`antigravity regression legs: tool policy refused, switch off, account provider${antigravitySkipReason ? ` [skipped: ${antigravitySkipReason}]` : ""}`, async (context) => {
    const pair = await startAntigravityPair("tbag-c-", "tbag-d-", async (homeA) => {
      // A fresh home has no provider entries, so replacing the whole map adds only this one.
      await paseo(["daemon", "config", "set", "agents.providers", JSON.stringify({ "claude-tbp5d": { extends: "claude", label: "tbp5d" } }), "--home", homeA]);
    });
    await requireAntigravity(pair.homeA, context.skip);
    const serverName = relayServerName(pair.key, antigravityTarget);

    // Created with no prompt, so no model turn runs.
    const account = await createRealAgent(pair.a, pair.homeA, { provider: "claude-tbp5d" });
    const accountConfig = await storedAgentConfig(pair.homeA, account.id);
    const accountGrants = (accountConfig.toolPolicy?.preapproved ?? []).filter((grant) => grant.server === serverName || grant.server === "cross-daemon");
    console.log(`REAL_ANTIGRAVITY_ACCOUNT_SUMMARY relayInjected=${serverName in (accountConfig.mcpServers ?? {})} grants=${accountGrants.length}`);
    expect(accountConfig.mcpServers?.[serverName]).toBeDefined();
    expect(accountGrants).toContainEqual(expect.objectContaining({ server: serverName, tool: "echo" }));
    expect(accountGrants).toContainEqual(expect.objectContaining({ server: "cross-daemon", tool: "list_daemons" }));

    // The grant names a server the caller supplies itself, so the request passes Paseo's check that
    // every grant has its server, with or without plugin injection, and reaches the tool-policy check.
    const refused = await createRealAgent(pair.a, pair.homeA, {
      provider: "antigravity", modeId: "full-access", model: antigravityModel,
      mcpServers: { "caller-own": { type: "stdio", command: process.execPath, args: ["--version"] } },
      toolPolicy: { preapproved: [{ kind: "mcp", server: "caller-own", tool: "noop" }] },
    }).then(() => "created", (error: unknown) => String(error));
    console.log(`REAL_ANTIGRAVITY_TOOL_POLICY_SUMMARY outcome=${JSON.stringify(refused.slice(0, 300))}`);
    // ToolPolicyUnsupportedError: the runtime refuses any tool policy for antigravity, so the plugin must not add one.
    expect(refused).toContain("cannot preapprove exact MCP tools: its connection does not offer permission.tool_policy");

    await setRelayEnabled(pair.a, false);
    const off = await createRealAgent(pair.a, pair.homeA, { provider: "antigravity", modeId: "full-access", model: antigravityModel });
    const offConfig = await storedAgentConfig(pair.homeA, off.id);
    console.log(`REAL_ANTIGRAVITY_SWITCH_OFF_SUMMARY relayInjected=${serverName in (offConfig.mcpServers ?? {})} toolPolicy=${offConfig.toolPolicy ? "present" : "absent"}`);
    expect(offConfig.mcpServers?.[serverName]).toBeUndefined();
    expect(offConfig.toolPolicy).toBeUndefined();
    for (const id of [account.id, off.id]) await withAgentClient(pair.a, (client) => client.archiveAgent(id)).catch(() => {});
  }, 600_000);
});

const claudeEnabled = process.env.PASEO_REAL_CLAUDE === "1";
const claudeModel = process.env.PASEO_REAL_CLAUDE_MODEL || "haiku";

describe("real isolated-daemon relay naming", () => {
  it.skipIf(!enabled)("relay naming invariants: manifests, proxy file, settings version, switch-off and derived-claude grants", async () => {
    const pair = await startNamingPair("tbn-i", [{ name: REAL_SHAPED_TARGET, tools: REAL_SHAPED_TOOLS }], async (homeA) => {
      await paseo(["daemon", "config", "set", "agents.providers", JSON.stringify({ [DERIVED_CLAUDE]: { extends: "claude", label: "tbp5e" } }), "--home", homeA]);
    });
    const target = pair.targets.get(REAL_SHAPED_TARGET)!;
    const key = remoteTargetKey(pair.peerId, REAL_SHAPED_TARGET);
    const stateDir = resolve(pair.homeA, "plugin-data", "cross-daemon");
    const manifests = JSON.parse(readFileSync(join(stateDir, "remote-target-manifests.json"), "utf8")) as unknown;
    expect(manifests).toEqual({ version: 1, entries: [{ key, peer: pair.peerId, target: REAL_SHAPED_TARGET, manifest: { version: target.manifest, tools: target.tools } }] });

    // Created with no prompt, so no model turn runs.
    const agent = await createRealAgent(pair.a, pair.homeA, { provider: DERIVED_CLAUDE });
    const stored = await storedAgentConfig(pair.homeA, agent.id);
    const serverName = storedServerFor(stored, pair.homeA, key);
    const proxyPath = join(stateDir, targetProxyFileName(key));
    const proxySource = readFileSync(proxyPath, "utf8");
    const normalizedProxy = proxySource.split(key).join("<KEY>").split(stateDir).join("<STATE>").split(target.manifest).join("<MANIFEST>");
    const grants = (stored.toolPolicy?.preapproved ?? []).filter((grant) => grant.server === serverName);
    const settingsVersion = storedSettingsVersion(pair.homeA);
    await setRelayEnabled(pair.a, false);
    const off = await createRealAgent(pair.a, pair.homeA, { provider: DERIVED_CLAUDE });
    const offConfig = await storedAgentConfig(pair.homeA, off.id);
    const offRelay = Object.keys(offConfig.mcpServers ?? {}).filter((name) => name.startsWith("relay-"));
    const manifestSha = createHash("sha256").update(JSON.stringify(manifests).split(pair.peerId).join("<PEER>").split(key).join("<KEY>")).digest("hex");
    const proxySha = createHash("sha256").update(normalizedProxy).digest("hex");
    console.log(`REAL_NAMING_INVARIANTS server=${serverName} serverLength=${serverName?.length} proxyFile=${targetProxyFileName(key) === proxyPath.split("/").at(-1)} proxyArgs=${stored.mcpServers?.[serverName ?? ""]?.args?.[0] === proxyPath} grants=${grants.length} manifestSha=${manifestSha} proxySha=${proxySha} settingsVersion=${settingsVersion} switchOffRelay=${offRelay.length}`);
    for (const id of [agent.id, off.id]) await withAgentClient(pair.a, (client) => client.archiveAgent(id)).catch(() => {});
    expect(serverName).toBeDefined();
    expect(grants.map((grant) => grant.tool)).toEqual(REAL_SHAPED_TOOLS);
    expect(proxySource).toContain(`"target":"${key}"`);
    expect(proxySource).toContain(`"expectedManifest":"${target.manifest}"`);
    expect(offRelay).toEqual([]);
    expect(settingsVersion.split("@")[0]).toBe("4");
  }, 600_000);

  it.skipIf(antigravitySkipReason !== "")(`relay naming: antigravity calls a realistic target tool and the plugin warns about an overlong one${antigravitySkipReason ? ` [skipped: ${antigravitySkipReason}]` : ""}`, async (context) => {
    const pair = await startNamingPair("tbn-g", [
      { name: REAL_SHAPED_TARGET, tools: REAL_SHAPED_TOOLS },
      { name: WARN_TARGET, tools: ["manage_plan_documents", OVERLONG_TOOL] },
    ], async (homeA) => {
      await paseo(["daemon", "config", "set", "agents.providers", JSON.stringify({ [DERIVED_CLAUDE]: { extends: "claude", label: "tbp5e" } }), "--home", homeA]);
    }, { isolateAgy: true });
    await requireAntigravity(pair.homeA, context.skip);
    const key = remoteTargetKey(pair.peerId, REAL_SHAPED_TARGET);
    const target = pair.targets.get(REAL_SHAPED_TARGET)!;
    const agyRoot = pair.agyRoot!;
    const cacheBefore = listDir(join(agyRoot, "mcp"));
    const serverNames: string[] = [];
    const startedAt = Date.now();
    const canary = shortCanary();
    try {
      const logsBefore = (await pluginLogLines(pair.homeA)).length;
      const agent = await createRealAgent(pair.a, pair.homeA, { provider: "antigravity", modeId: "full-access", model: antigravityModel, thinkingOptionId: "low" });
      const stored = await storedAgentConfig(pair.homeA, agent.id);
      serverNames.push(...Object.keys(stored.mcpServers ?? {}).filter((name) => name.startsWith("relay-")));
      const serverName = storedServerFor(stored, pair.homeA, key) ?? "absent";
      const agyWarnings = (await pluginLogLines(pair.homeA)).slice(logsBefore).filter((line) => line.includes("tool-name limit"));
      const prompt = [
        "List the names of the MCP servers and tools you have.",
        `Then call the tool manage_plan_documents on the MCP server ${serverName} exactly once with arguments {"operation": "list", "note": "${canary}"},`,
        "or reply NOT FOUND if that server or tool is absent.",
        "Call no other tool. Do not read files or run commands.",
      ].join(" ");
      const finish = await withAgentClient(pair.a, async (client) => {
        await client.sendAgentMessage(agent.id, prompt);
        return client.waitForFinish(agent.id, 240_000);
      });
      const canaryCalls = target.calls().filter((call) => String(call.args.note ?? "").startsWith("CANARY-"));
      const invalid = agyInvalidToolLines(agyRoot, startedAt, serverName);
      const proxyPath = resolve(pair.homeA, "plugin-data", "cross-daemon", targetProxyFileName(key));
      const proxyPinsManifest = readFileSync(proxyPath, "utf8").includes(`"expectedManifest":"${target.manifest}"`);
      const logsBeforeClaude = (await pluginLogLines(pair.homeA)).length;
      const claudeAgent = await createRealAgent(pair.a, pair.homeA, { provider: DERIVED_CLAUDE });
      const claudeWarnings = (await pluginLogLines(pair.homeA)).slice(logsBeforeClaude).filter((line) => line.includes("tool-name limit"));
      console.log(`REAL_NAMING_ANTIGRAVITY_SUMMARY model=${antigravityModel} server=${serverName} serverLength=${serverName.length} proxyArgs=${stored.mcpServers?.[serverName]?.args?.[0] === proxyPath} toolPolicy=${stored.toolPolicy ? "present" : "absent"} finish=${finish.status} canaryCalls=${JSON.stringify(canaryCalls.map((call) => `${call.tool}:${call.args.note === canary}`))} agyInvalidLines=${invalid.length} proxyPinsManifest=${proxyPinsManifest} antigravityWarnings=${agyWarnings.length} claudeWarnings=${claudeWarnings.length}`);
      if (invalid[0]) console.log(`REAL_NAMING_AGY_INVALID ${JSON.stringify(invalid[0].slice(0, 400))}`);
      for (const line of agyWarnings) console.log(`REAL_NAMING_PLUGIN_WARNING ${JSON.stringify(line.slice(0, 400))}`);
      console.log(`REAL_NAMING_ANTIGRAVITY_REPLY ${JSON.stringify((finish.lastMessage ?? "").slice(0, 600))}`);
      for (const id of [agent.id, claudeAgent.id]) await withAgentClient(pair.a, (client) => client.archiveAgent(id)).catch(() => {});
      expect(stored.toolPolicy).toBeUndefined();
      expect(stored.mcpServers?.[serverName]).toEqual({ type: "stdio", command: expect.any(String), args: [proxyPath], env: { ELECTRON_RUN_AS_NODE: "1" } });
      expect(finish.status).toBe("idle");
      expect(invalid).toEqual([]);
      expect(canaryCalls).toHaveLength(1);
      expect(canaryCalls[0]?.tool).toBe("manage_plan_documents");
      expect(String(canaryCalls[0]?.args.note ?? "")).toMatch(/^CANARY-[0-9a-f]{8}$/i);
      expect(proxyPinsManifest).toBe(true);
      expect(agyWarnings).toHaveLength(1);
      expect(agyWarnings[0]).toContain(`remote target ${WARN_TARGET} `);
      expect(agyWarnings[0]).toContain(`${OVERLONG_TOOL}=`);
      expect(agyWarnings[0]).toContain("antigravity tool-name limit 64");
      expect(claudeWarnings).toEqual([]);
    } finally {
      cleanAgyCache(agyRoot, cacheBefore, serverNames);
    }
  }, 600_000);

  it.skipIf(!claudeEnabled)(`relay naming: a derived Claude provider calls realistic target tools at real-length and 64-character target names${claudeEnabled ? "" : " [skipped: set PASEO_REAL_CLAUDE=1 to run]"}`, async () => {
    const pair = await startNamingPair("tbn-c", [
      { name: REAL_SHAPED_TARGET, tools: REAL_SHAPED_TOOLS },
      { name: LONG_TARGET, tools: REAL_SHAPED_TOOLS },
    ], async (homeA) => {
      await paseo(["daemon", "config", "set", "agents.providers", JSON.stringify({ [DERIVED_CLAUDE]: { extends: "claude", label: "tbp5e" } }), "--home", homeA]);
    });
    expect(LONG_TARGET).toHaveLength(64);
    const results: Record<string, unknown> = {};
    for (const name of [REAL_SHAPED_TARGET, LONG_TARGET]) {
      const key = remoteTargetKey(pair.peerId, name);
      const target = pair.targets.get(name)!;
      const canary = shortCanary();
      const agent = await createRealAgent(pair.a, pair.homeA, { provider: DERIVED_CLAUDE, model: claudeModel });
      const stored = await storedAgentConfig(pair.homeA, agent.id);
      const serverName = storedServerFor(stored, pair.homeA, key) ?? "absent";
      const grants = (stored.toolPolicy?.preapproved ?? []).filter((grant) => grant.server === serverName).length;
      const prompt = [
        `Call the tool manage_project_config on the MCP server ${serverName} exactly once with arguments {"operation": "list", "note": "${canary}"},`,
        "or reply NOT FOUND if that server or tool is absent. Call no other tool. Do not read files or run commands.",
      ].join(" ");
      let finishStatus = "not-run";
      let reply = "";
      try {
        const finish = await withAgentClient(pair.a, async (client) => {
          await client.sendAgentMessage(agent.id, prompt);
          return client.waitForFinish(agent.id, 240_000);
        });
        finishStatus = finish.status;
        reply = finish.lastMessage ?? "";
      } catch (error) {
        finishStatus = `error:${String(error).slice(0, 300)}`;
      }
      const calls = target.calls().filter((call) => call.args.note === canary).map((call) => call.tool);
      const composed = 5 + serverName.length + 2 + "manage_project_config".length;
      results[name === REAL_SHAPED_TARGET ? "real" : "long64"] = { serverName, serverLength: serverName.length, composed, grants, finishStatus, calls };
      console.log(`REAL_NAMING_CLAUDE_SUMMARY target=${name === REAL_SHAPED_TARGET ? "real" : "long64"} model=${claudeModel} server=${serverName} serverLength=${serverName.length} composed=${composed} grants=${grants} finish=${finishStatus} calls=${JSON.stringify(calls)}`);
      console.log(`REAL_NAMING_CLAUDE_REPLY ${JSON.stringify(reply.slice(0, 400))}`);
      await withAgentClient(pair.a, (client) => client.archiveAgent(agent.id)).catch(() => {});
    }
    expect(results).toMatchObject({
      real: { grants: 16, finishStatus: "idle", calls: ["manage_project_config"] },
      long64: { grants: 16, finishStatus: "idle", calls: ["manage_project_config"] },
    });
  }, 900_000);
});

describe("real isolated-daemon cross-version compatibility", () => {
  const baseRef = process.env.CROSS_DAEMON_BASE_REF || "258d1b6304b61bf6a5048cffe101814897449e1f";
  const refA = process.env.CROSS_DAEMON_INSTALL_REF_A || process.env.CROSS_DAEMON_INSTALL_REF || "HEAD";
  const refB = process.env.CROSS_DAEMON_INSTALL_REF_B || process.env.CROSS_DAEMON_INSTALL_REF || "HEAD";

  it.skipIf(crossVersionSkipReason !== "")(`L1/L2 base 258d1b63 fails closed and L1/L2 head passes with 0.19.1 <-> 0.20.2, real-shaped target, 1/2/4 MiB, and slow mutating legs${crossVersionSkipReason ? ` [skipped: ${crossVersionSkipReason}]` : ""}`, async () => {
    // L1 base: caller 0.20.2 (base) -> serving 0.19.1 (base) FAIL
    {
      const pair = await startCrossPair("cd-l1b-a-", "cd-l1b-b-", runtimeSpecB, runtimeSpecA, baseRef, baseRef, true);
      const err = await expectInvokeFailure(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: "test-alpha", name: "alpha_echo", arguments: { value: "CANARY-L1-BASE" } } },
      });
      expect(err).toMatch(/requires (@getpaseo\/client|Paseo daemon) 0\.19\.1; found 0\.20\.2/);
      expect(pair.slowAlpha!.toolCallValues()).toEqual([]);
      console.log(`REAL_DAEMON_L1_BASE_SUMMARY FAIL-AS-EXPECTED targetCalls=0 err=${JSON.stringify(err.slice(0, 160))}`);
    }
    await cleanupIsolatedResources();

    // L2 base: caller 0.19.1 (base) -> serving 0.20.2 (base) FAIL
    {
      const pair = await startCrossPair("cd-l2b-a-", "cd-l2b-b-", runtimeSpecA, runtimeSpecB, baseRef, baseRef, true);
      const err = await expectInvokeFailure(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: "test-alpha", name: "alpha_echo", arguments: { value: "CANARY-L2-BASE" } } },
      });
      expect(err).toContain("version preflight failed");
      expect(pair.slowAlpha!.toolCallValues()).toEqual([]);
      console.log(`REAL_DAEMON_L2_BASE_SUMMARY FAIL-AS-EXPECTED targetCalls=0 err=${JSON.stringify(err.slice(0, 160))}`);
    }
    await cleanupIsolatedResources();

    // L1 head (A=0.20.2 -> B=0.19.1) and L2 head (A=0.19.1 -> B=0.20.2)
    for (const [leg, specCaller, specServer] of [
      ["L1_HEAD", runtimeSpecB, runtimeSpecA],
      ["L2_HEAD", runtimeSpecA, runtimeSpecB],
    ] as const) {
      const expectedPeerVersion = specServer === runtimeSpecB ? "0.20.2" : "0.19.1";
      const pair = await startCrossPair(`cd-${leg.toLowerCase()}-a-`, `cd-${leg.toLowerCase()}-b-`, specCaller, specServer, refA, refB, true);
      const hello = await invokePlugin(pair.a, "cross-daemon.test-hello-trigger", { peer: pair.peerB });
      expect(hello).toMatchObject({
        result: "pass",
        paseo: expectedPeerVersion,
        protocol: { min: 1, max: 1 },
        reply: { serverId: pair.b.serverId, paseo: expectedPeerVersion, operations: expect.arrayContaining(["carrier.hello", "mcp.tools/list", "mcp.tools/call"]) },
      });

      const listed = await invokePlugin(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/list", request: { target: REAL_SHAPED_TARGET, expectedManifest: pair.shaped!.manifest } },
      }) as { manifest: string; result: { tools: unknown[] } };
      expect(listed.result.tools).toHaveLength(16);

      const canary = `CANARY-${leg}-${randomUUID()}`;
      const called = await invokePlugin(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: REAL_SHAPED_TARGET, name: "claim_item", arguments: { operation: "claim", note: canary }, expectedManifest: pair.shaped!.manifest } },
      }) as { manifest: string; result: { content: Array<{ text: string }> } };
      expect(called.manifest).toBe(pair.shaped!.manifest);
      expect(pair.shaped!.calls().filter((c) => c.args.note === canary)).toEqual([{ tool: "claim_item", args: { operation: "claim", note: canary } }]);

      for (const sizeMiB of [1, 2, 4]) {
        const m = await measureReplySize(pair.a, pair.b, sizeMiB * 1024 * 1024);
        console.log(`REAL_DAEMON_${leg}_REPLY_SIZE sizeMiB=${sizeMiB} status=${m.status} elapsedMs=${Math.round(m.elapsedMs)} load1m=${loadavg()[0].toFixed(1)}`);
        expect(m.status).toBe("PASS");
      }

      const slowErr = await expectInvokeFailure(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: "test-alpha", name: "alpha_echo", arguments: { value: "slow" } } },
      });
      await new Promise((r) => setTimeout(r, 3_200));
      expect(slowErr).toContain("mutation outcome is unknown");
      const slowCtrl = await invokePlugin(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: "test-alpha", name: "alpha_echo", arguments: { value: "slow-control" } } },
      });
      expect(slowCtrl).toMatchObject({ manifest: pair.slowAlpha!.manifest });
      expect(pair.slowAlpha!.slowCalls().find((c) => c.value === "slow")).toEqual({ value: "slow", started: true, aborted: true, committed: false });
      expect(pair.slowAlpha!.slowCalls().find((c) => c.value === "slow-control")).toEqual({ value: "slow-control", started: true, aborted: false, committed: true });
      console.log(`REAL_DAEMON_${leg}_SUMMARY PASS hello=pass peerVersion=${expectedPeerVersion} tools=16 canaryCalls=1 sizes=1,2,4MiB slow=outcome-unknown`);
      await cleanupIsolatedResources();
    }
  }, 900_000);

  it.skipIf(crossVersionSkipReason !== "")(`L3, L4, and L6 cross-version transition and stop/restart legs${crossVersionSkipReason ? ` [skipped: ${crossVersionSkipReason}]` : ""}`, async () => {
    // L3: head caller 0.19.1 -> base 258d1b63 serving on 0.20.2: refuses pre-dispatch, target 0 calls
    {
      const pair = await startCrossPair("cd-l3-a-", "cd-l3-b-", runtimeSpecA, runtimeSpecB, refA, baseRef, true);
      const hello = await invokePlugin(pair.a, "cross-daemon.test-hello-trigger", { peer: pair.peerB });
      expect(hello).toMatchObject({ result: "fail" });
      const err = await expectInvokeFailure(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: "test-alpha", name: "alpha_echo", arguments: { value: "CANARY-L3" } } },
      });
      expect(err).toContain("compatibility check failed");
      expect(err).not.toContain("outcome is unknown");
      expect(pair.slowAlpha!.toolCallValues()).toEqual([]);
      console.log(`REAL_DAEMON_L3_SUMMARY PASS refused=pre-dispatch targetCalls=0 err=${JSON.stringify(err.slice(0, 160))}`);
    }
    await cleanupIsolatedResources();

    // L4: head caller 0.20.2 -> base 258d1b63 serving on 0.19.1: pass-legacy with warn, CANARY seen once
    {
      const pair = await startCrossPair("cd-l4-a-", "cd-l4-b-", runtimeSpecB, runtimeSpecA, refA, baseRef, true);
      const hello = await invokePlugin(pair.a, "cross-daemon.test-hello-trigger", { peer: pair.peerB });
      expect(hello).toMatchObject({ result: "pass-legacy", paseo: "0.19.1", protocol: null });
      const canary = `CANARY-L4-${randomUUID()}`;
      const called = await invokePlugin(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: "test-alpha", name: "alpha_echo", arguments: { value: canary } } },
      }) as { result: { content: Array<{ text: string }> } };
      expect(called.result.content[0]?.text).toBe(`ALPHA:${canary}`);
      expect(pair.slowAlpha!.toolCallValues().filter((v) => v === canary)).toEqual([canary]);
      const logs = await pluginLogLines(pair.homeA, runtimeSpecB);
      expect(logs.some((line) => line.includes("older cross-daemon without carrier.hello"))).toBe(true);
      console.log(`REAL_DAEMON_L4_SUMMARY PASS hello=pass-legacy warn=logged canaryCalls=1`);
    }
    await cleanupIsolatedResources();

    // L6: head 0.19.1 -> head 0.20.2, stop peer B -> unavailable (not version-mismatch, not cached), restart B -> next call passes
    {
      const pair = await startCrossPair("cd-l6-a-", "cd-l6-b-", runtimeSpecA, runtimeSpecB, refA, refB, true);
      const canary1 = `CANARY-L6-1-${randomUUID()}`;
      await invokePlugin(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: REAL_SHAPED_TARGET, name: "claim_item", arguments: { operation: "claim", note: canary1 }, expectedManifest: pair.shaped!.manifest } },
      });
      expect(pair.shaped!.calls().filter((c) => c.args.note === canary1)).toHaveLength(1);

      await paseo(["daemon", "stop", "--home", pair.homeB], 15_000, runtimeSpecB);
      await new Promise<void>((resolveExit) => {
        if (pair.childB.exitCode !== null) { resolveExit(); return; }
        pair.childB.once("exit", () => resolveExit());
        setTimeout(() => { pair.childB.kill("SIGKILL"); resolveExit(); }, 5_000);
      });

      const canaryDown = `CANARY-L6-DOWN-${randomUUID()}`;
      const downErr = await expectInvokeFailure(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: REAL_SHAPED_TARGET, name: "claim_item", arguments: { operation: "claim", note: canaryDown }, expectedManifest: pair.shaped!.manifest } },
      });
      expect(downErr).toMatch(/unavailable|deadline expired/);
      expect(downErr).not.toContain("compatibility check failed");
      expect(downErr).not.toContain("outcome is unknown");
      expect(pair.shaped!.calls().filter((c) => c.args.note === canaryDown)).toHaveLength(0);

      await startDaemon(pair.homeB, pair.portB, pair.envB, runtimeSpecB);
      await waitFor(
        async () => JSON.parse(await paseo(["plugin", "ls", "cross-daemon", "--home", pair.homeB, "--json"], 15_000, runtimeSpecB)) as Array<{ status?: string }>,
        (plugins) => plugins[0]?.status === "running",
        `restarted cross-daemon plugin in ${pair.homeB}`,
      );

      const canary2 = `CANARY-L6-2-${randomUUID()}`;
      const afterRestart = await invokePlugin(pair.a, "cross-daemon.test-target-trigger", {
        peer: pair.peerB,
        request: { kind: "tools/call", request: { target: REAL_SHAPED_TARGET, name: "claim_item", arguments: { operation: "claim", note: canary2 }, expectedManifest: pair.shaped!.manifest } },
      }) as { manifest: string };
      expect(afterRestart.manifest).toBe(pair.shaped!.manifest);
      expect(pair.shaped!.calls().filter((c) => c.args.note === canary2)).toHaveLength(1);
      console.log(`REAL_DAEMON_L6_SUMMARY PASS stopped=unavailable restart=pass canaryCalls=1`);
    }
  }, 900_000);

  it.skipIf(crossVersionSkipReason !== "")(`L5 same-home 0.19.1 -> 0.20.2 version-change alert, relay-status.json, and CLI status (with base fail-then-pass)${crossVersionSkipReason ? ` [skipped: ${crossVersionSkipReason}]` : ""}`, async () => {
    const targetCliPath = resolve(pluginFolder, "scripts", "target-cli.mjs");

    // L5 base (258d1b63): same-home restart 0.19.1 -> 0.20.2 emits no alert line and writes no relay-status.json.
    {
      const pair = await startCrossPair("cd-l5b-a-", "cd-l5b-b-", runtimeSpecA, runtimeSpecA, baseRef, baseRef, false);
      await invokePlugin(pair.a, "cross-daemon.set-peers", { peers: [pair.peerB], answeredServerIds: [pair.b.serverId] });
      await paseo(["daemon", "stop", "--home", pair.homeA], 15_000, runtimeSpecA);
      await new Promise<void>((resolveExit) => {
        if (pair.childA.exitCode !== null) { resolveExit(); return; }
        pair.childA.once("exit", () => resolveExit());
        setTimeout(() => { pair.childA.kill("SIGKILL"); resolveExit(); }, 5_000);
      });
      await startDaemon(pair.homeA, pair.portA, {}, runtimeSpecB);
      await waitFor(
        async () => JSON.parse(await paseo(["plugin", "ls", "cross-daemon", "--home", pair.homeA, "--json"], 15_000, runtimeSpecB)) as Array<{ status?: string }>,
        (plugins) => plugins[0]?.status === "running",
        `base cross-daemon plugin on 0.20.2 in ${pair.homeA}`,
      );
      await new Promise((r) => setTimeout(r, 1_000));
      const baseLogs = await pluginLogLines(pair.homeA, runtimeSpecB);
      expect(baseLogs.some((line) => line.includes("recording Paseo") || line.includes("Paseo changed from"))).toBe(false);
      expect(existsSync(resolve(pair.homeA, "plugin-data", "cross-daemon", "relay-status.json"))).toBe(false);
      console.log("REAL_DAEMON_L5_BASE_SUMMARY FAIL-AS-EXPECTED alertLines=0 statusFile=false");
      await cleanupIsolatedResources();
    }

    // L5 head: same-home 0.19.1 -> 0.20.2 with a reachable peer emits exact lines, writes 0600 relay-status.json, and CLI status exits 0.
    {
      const pair = await startCrossPair("cd-l5h-a-", "cd-l5h-b-", runtimeSpecA, runtimeSpecB, refA, refB, false);
      const firstLine = "cross-daemon: recording Paseo 0.19.1; relay self-test: 0 passed, 0 failed, 0 unreachable";
      await waitFor(
        () => pluginLogLines(pair.homeA, runtimeSpecA),
        (lines) => lines.some((line) => line.includes(firstLine)),
        "initial 0.19.1 recording Paseo log line",
      );
      await invokePlugin(pair.a, "cross-daemon.set-peers", { peers: [pair.peerB], answeredServerIds: [pair.b.serverId] });
      await paseo(["daemon", "stop", "--home", pair.homeA], 15_000, runtimeSpecA);
      await new Promise<void>((resolveExit) => {
        if (pair.childA.exitCode !== null) { resolveExit(); return; }
        pair.childA.once("exit", () => resolveExit());
        setTimeout(() => { pair.childA.kill("SIGKILL"); resolveExit(); }, 5_000);
      });

      await startDaemon(pair.homeA, pair.portA, {}, runtimeSpecB);
      await waitFor(
        async () => JSON.parse(await paseo(["plugin", "ls", "cross-daemon", "--home", pair.homeA, "--json"], 15_000, runtimeSpecB)) as Array<{ status?: string }>,
        (plugins) => plugins[0]?.status === "running",
        `head cross-daemon plugin on 0.20.2 in ${pair.homeA}`,
      );
      const changedLine = "cross-daemon: Paseo changed from 0.19.1 to 0.20.2; relay self-test: 1 passed, 0 failed, 0 unreachable";
      const logs = await waitFor(
        () => pluginLogLines(pair.homeA, runtimeSpecB),
        (lines) => lines.some((line) => line.includes(changedLine))
          && lines.some((line) => /cross-daemon: Paseo version notification (sent|deduplicated|rate_limited|unavailable)/.test(line)),
        "0.20.2 changed Paseo log line and notification outcome",
      );

      const stateDir = resolve(pair.homeA, "plugin-data", "cross-daemon");
      const statusFile = resolve(stateDir, "relay-status.json");
      expect(existsSync(statusFile)).toBe(true);
      expect(statSync(statusFile).mode & 0o777).toBe(0o600);
      const statusJson = JSON.parse(readFileSync(statusFile, "utf8")) as Record<string, unknown>;
      expect(statusJson).toMatchObject({
        previousPaseo: "0.19.1",
        local: { paseo: "0.20.2", plugin: CROSS_DAEMON_PLUGIN_VERSION, probe: "ok" },
        peers: {
          [pair.b.serverId]: {
            name: "peer-b",
            paseo: "0.20.2",
            result: "pass",
            protocol: { min: 1, max: 1 },
          },
        },
      });

      const cliOut = await execFile(process.execPath, [targetCliPath, "status", "--state-dir", stateDir], {
        maxBuffer: 1024 * 1024,
        timeout: 15_000,
      });
      expect(JSON.parse(cliOut.stdout)).toEqual(statusJson);

      const notifLine = logs.find((line) => /cross-daemon: Paseo version notification (sent|deduplicated|rate_limited|unavailable)/.test(line)) ?? "";
      const notifResult = /notification (sent|deduplicated|rate_limited|unavailable)/.exec(notifLine)?.[1] ?? "unknown";
      console.log(`REAL_DAEMON_L5_FIRST_LOG ${JSON.stringify(firstLine)}`);
      console.log(`REAL_DAEMON_L5_CHANGED_LOG ${JSON.stringify(changedLine)}`);
      console.log(`REAL_DAEMON_L5_NOTIFICATION_LOG ${JSON.stringify(notifLine.trim())}`);
      console.log(`REAL_DAEMON_L5_SUMMARY PASS previous=0.19.1 current=0.20.2 peerResult=pass cliExit=0 mode=0600 notification=${notifResult}`);
      await cleanupIsolatedResources();
    }
  }, 900_000);
});
