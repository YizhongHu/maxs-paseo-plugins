import { execFile as execFileCallback, execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createServer as createHttpServer, type IncomingMessage } from "node:http";
import { createServer as createNetServer } from "node:net";
import { createHash, randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";
import { chmodSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { homedir, loadavg, tmpdir } from "node:os";
import { promisify } from "node:util";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { afterAll, afterEach, describe, expect, it } from "vitest";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { z } from "zod";
import { DaemonClient, type DaemonClientConfig } from "@getpaseo/client/internal/daemon-client";
import type { WebSocketFactory } from "@getpaseo/client/internal/daemon-client-transport-types";
import { parseConnectionOfferFromUrl } from "@getpaseo/protocol/connection-offer";
import { buildRelayWebSocketUrl } from "@getpaseo/protocol/daemon-endpoints";
import type { Peer } from "../shared/cross-daemon.shared";
import { CROSS_DAEMON_PLUGIN_VERSION } from "../shared/relay-carrier.shared";
import { targetRegistrationConfigSchema } from "../shared/target-registry.shared";
import { createPasswordSealer } from "./password-sealer.server";
import { readDaemonSecretKey } from "./daemon-secret-key.server";
import { createTargetHeaderStore } from "./target-header-store.server";
import { targetManifestVersion } from "./target-registry.server";
import { remoteTargetKey } from "./remote-target-manifests.server";
import { targetProxyFileName, waitForToolProxyReady } from "./tool-proxy.server";
import { relayServerName } from "./relay-server-name.server";

const execFile = promisify(execFileCallback);
const enabled = process.env.PASEO_REAL_DAEMON === "1";
const homes: string[] = [];
const homeSpecs = new Map<string, DaemonRuntimeSpec>();
const daemons: ChildProcess[] = [];
const targetServers: Array<{ close(): Promise<void> }> = [];

interface DaemonRuntimeSpec {
  bin: string;
  pathPrefix?: string;
}

const runtimeSpecA: DaemonRuntimeSpec = {
  bin: process.env.CROSS_DAEMON_REAL_PASEO_BIN_A || "paseo",
  pathPrefix: process.env.CROSS_DAEMON_REAL_PASEO_PATH_A,
};
const runtimeSpecB: DaemonRuntimeSpec = {
  bin: process.env.CROSS_DAEMON_REAL_PASEO_BIN_B || "paseo",
  pathPrefix: process.env.CROSS_DAEMON_REAL_PASEO_PATH_B,
};
const crossVersionBinB = process.env.CROSS_DAEMON_REAL_PASEO_BIN_B;
const crossVersionSkipReason = !enabled
  ? "set PASEO_REAL_DAEMON=1 to run"
  : crossVersionBinB
    ? ""
    : "set CROSS_DAEMON_REAL_PASEO_BIN_B to run cross-version legs";

function isolatedPaseoEnv(spec: DaemonRuntimeSpec, extraEnv: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = { ...process.env, ...extraEnv };
  if (spec.pathPrefix) env.PATH = `${spec.pathPrefix}:${env.PATH ?? ""}`;
  delete env.VITEST;
  delete env.VITEST_WORKER_ID;
  delete env.PASEO_CLI;
  delete env.PASEO_HOME;
  delete env.PASEO_AGENT_CWD;
  delete env.PASEO_AGENT_ID;
  delete env.PASEO_WORKSPACE_ID;
  return env;
}

const testRequire = createRequire(import.meta.url);
type NodeWebSocket = new (url: string, protocols?: string | string[], options?: { headers?: Record<string, string> }) => ReturnType<WebSocketFactory>;
const webSocketFactory: WebSocketFactory = (url, options) => {
  const WebSocket = testRequire("ws") as NodeWebSocket;
  return new WebSocket(url, options?.protocols, { headers: options?.headers });
};

async function paseo(args: string[], timeout = 15_000, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<string> {
  const env = isolatedPaseoEnv(spec);
  const result = await execFile(spec.bin, args, { env, maxBuffer: 4 * 1024 * 1024, timeout, killSignal: "SIGKILL" });
  return result.stdout;
}

async function paseoWithoutOutput(args: string[], timeout = 120_000, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<void> {
  const env = isolatedPaseoEnv(spec);
  await new Promise<void>((resolvePromise, reject) => {
    const child = spawn(spec.bin, args, { env, stdio: ["ignore", "pipe", "pipe"] });
    const stderr: string[] = [];
    child.stdout?.resume();
    child.stderr?.on("data", (chunk: Buffer) => {
      if (stderr.length < 20) stderr.push(chunk.toString("utf8"));
    });
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`paseo command timed out (${args.slice(0, 3).join(" ")}): ${stderr.join("")}`));
    }, timeout);
    child.once("error", reject);
    child.once("exit", (code) => {
      clearTimeout(timer);
      if (code === 0) resolvePromise();
      else reject(new Error(`paseo command exited with code ${code ?? "unknown"} (${args.slice(0, 3).join(" ")}): ${stderr.join("").slice(0, 500)}`));
    });
  });
}

async function configure(home: string, port: number, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<void> {
  await paseo(["daemon", "config", "set", "daemon.listen", `127.0.0.1:${port}`, "--home", home], 15_000, spec);
  await paseo(["daemon", "config", "set", "daemon.relay.enabled", "true", "--home", home], 15_000, spec);
  await paseo(["daemon", "config", "set", "pluginsEnabled", "true", "--home", home], 15_000, spec);
}

async function reservePort(): Promise<number> {
  const server = createNetServer();
  await new Promise<void>((resolvePromise, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolvePromise());
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("test daemon did not reserve a port");
  const port = address.port;
  await new Promise<void>((resolvePromise) => server.close(() => resolvePromise()));
  return port;
}

async function waitFor<T>(read: () => Promise<T>, ready: (value: T) => boolean, label: string): Promise<T> {
  let last: unknown;
  for (let attempt = 0; attempt < 60; attempt += 1) {
    try {
      const value = await read();
      if (ready(value)) return value;
      last = value;
    } catch (error) {
      last = error;
    }
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 500));
  }
  throw new Error(`timed out waiting for ${label}: ${String(last)}`);
}

async function startDaemon(home: string, port: number, extraEnv: NodeJS.ProcessEnv = {}, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<ChildProcess> {
  homeSpecs.set(home, spec);
  const env = isolatedPaseoEnv(spec, { PASEO_CROSS_DAEMON_TEST_ECHO: "1", ...extraEnv });
  if (extraEnv.PASEO_CROSS_DAEMON_TEST_TARGET_CONFIG) env.PASEO_CROSS_DAEMON_TEST_TARGETS = "1";
  const child = spawn(spec.bin, ["daemon", "run", "--home", home], {
    env,
    stdio: "ignore",
  });
  daemons.push(child);
  await waitFor(
    async () => JSON.parse(await paseo(["daemon", "status", "--home", home, "--json"], 15_000, spec)) as { listen?: string },
    (status) => status.listen === `127.0.0.1:${port}`,
    `daemon ${port}`,
  );
  return child;
}

async function readBody(request: IncomingMessage): Promise<unknown> {
  let body = "";
  for await (const chunk of request) body += String(chunk);
  return body ? JSON.parse(body) : undefined;
}

type SlowCallObservation = { value: string; started: boolean; aborted: boolean; committed: boolean };
type ActiveToolCall = { aborted: boolean; observation?: SlowCallObservation };
type McpSession = { transport: StreamableHTTPServerTransport; server: McpServer; activeCall?: ActiveToolCall };

async function startMcpTarget(toolName: string, resultText: string, authorization?: string, options: { slowMs?: number; controlSlowMs?: number } = {}): Promise<{ url: string; tools: unknown[]; manifest: string; wasAuthorized(): boolean; wasContacted(): boolean; wasSlowAborted(): boolean; slowCommits(): number; slowCalls(): SlowCallObservation[]; toolCallValues(): string[]; delayNextToolsList(delayMs: number): void; close(): Promise<void> }> {
  const tools = [{ name: toolName, description: `${toolName} test tool`, inputSchema: { type: "object", properties: { value: { type: "string" } }, required: ["value"] } }];
  let authorized = false;
  let contacted = false;
  let slowAborted = false;
  let slowCommits = 0;
  let nextToolsListDelayMs = 0;
  const slowCalls: SlowCallObservation[] = [];
  const toolCallValues: string[] = [];
  const sessions = new Map<string, McpSession>();
  const httpServer = createHttpServer(async (request, response) => {
    try {
      if (request.url !== "/mcp" || request.method !== "POST") { response.writeHead(404).end(); return; }
      contacted = true;
      if (authorization && request.headers.authorization !== authorization) { response.writeHead(401).end(); return; }
      if (authorization) authorized = true;
      const body = await readBody(request);
      const sessionId = typeof request.headers["mcp-session-id"] === "string" ? request.headers["mcp-session-id"] : undefined;
      let session = sessionId ? sessions.get(sessionId) : undefined;
      if (!session) {
        if (typeof body !== "object" || body === null || (body as { method?: string }).method !== "initialize") { response.writeHead(400).end(); return; }
        const server = new McpServer({ name: toolName, version: "1.0.0" });
        let entry: McpSession;
        server.registerTool(toolName, { description: `${toolName} test tool`, inputSchema: { value: z.string() } }, async ({ value }) => {
          toolCallValues.push(value);
          const activeCall = entry.activeCall;
          if (activeCall && (value === "slow" || value === "slow-control")) {
            const observation: SlowCallObservation = { value, started: true, aborted: false, committed: false };
            activeCall.observation = observation;
            slowCalls.push(observation);
            const delay = value === "slow-control" ? options.controlSlowMs : options.slowMs;
            await new Promise((resolvePromise) => setTimeout(resolvePromise, delay));
            if (activeCall.aborted) {
              observation.aborted = true;
              slowAborted = true;
              return { isError: true, content: [{ type: "text", text: "slow request aborted" }] };
            }
            observation.committed = true;
            slowCommits += 1;
          }
          return { content: [{ type: "text", text: `${resultText}:${value}` }] };
        });
        const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: () => randomUUID(), onsessioninitialized: (id) => { sessions.set(id, entry); } });
        entry = { transport, server };
        await server.connect(transport);
        session = entry;
      }
      const method = typeof body === "object" && body !== null && typeof (body as { method?: unknown }).method === "string"
        ? (body as { method: string }).method
        : undefined;
      if (method === "tools/list" && nextToolsListDelayMs > 0) {
        const delay = nextToolsListDelayMs;
        nextToolsListDelayMs = 0;
        await new Promise((resolvePromise) => setTimeout(resolvePromise, delay));
      }
      const activeCall = method === "tools/call" ? { aborted: false } : undefined;
      if (activeCall) {
        session.activeCall = activeCall;
        request.once("aborted", () => { activeCall.aborted = true; });
        response.once("close", () => { if (!response.writableFinished) activeCall.aborted = true; });
      }
      try {
        await session.transport.handleRequest(request, response, body);
      } finally {
        if (activeCall && session.activeCall === activeCall) delete session.activeCall;
      }
    } catch {
      if (!response.headersSent) response.writeHead(500).end();
    }
  });
  await new Promise<void>((resolvePromise) => httpServer.listen(0, "127.0.0.1", resolvePromise));
  const address = httpServer.address();
  if (!address || typeof address === "string") throw new Error("MCP target did not bind an ephemeral port");
  const close = async () => {
    await Promise.all([...sessions.values()].map(({ transport }) => transport.close().catch(() => {})));
    await new Promise<void>((resolvePromise) => httpServer.close(() => resolvePromise()));
  };
  targetServers.push({ close });
  const url = `http://127.0.0.1:${address.port}/mcp`;
  const probeTransport = new StreamableHTTPClientTransport(new URL(url), { requestInit: { headers: authorization ? { authorization } : {} } });
  const probe = new Client({ name: "target-probe", version: "1.0.0" });
  await probe.connect(probeTransport);
  const discovered = (await probe.listTools()).tools;
  await probeTransport.close();
  authorized = false;
  contacted = false;
  const manifest = targetManifestVersion(discovered);
  return { url, tools: discovered, manifest, wasAuthorized: () => authorized, wasContacted: () => contacted, wasSlowAborted: () => slowAborted, slowCommits: () => slowCommits, slowCalls: () => slowCalls.map((call) => ({ ...call })), toolCallValues: () => [...toolCallValues], delayNextToolsList: (delayMs) => { nextToolsListDelayMs = delayMs; }, close };
}

async function git(args: string[], cwd: string): Promise<string> {
  return (await execFile("git", args, { cwd, maxBuffer: 4 * 1024 * 1024 })).stdout.trim();
}

function findNodeModules(directory: string): string[] {
  if (!existsSync(directory)) return [];
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    if (!entry.isDirectory()) return [];
    const path = join(directory, entry.name);
    return entry.name === "node_modules" ? [path] : findNodeModules(path);
  });
}

function findFile(directory: string, name: string): string[] {
  if (!existsSync(directory)) return [];
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) return findFile(path, name);
    return entry.name === name ? [path] : [];
  });
}

// Each test daemon installs the committed plugin the way a user does from Git: Paseo clones the
// repository and compiles the plugin folder, which has no node_modules. CROSS_DAEMON_INSTALL_REF
// selects another commit; the default is HEAD, and uncommitted plugin changes fail the run so it
// never tests code other than what it reports.
const pluginFolder = resolve(import.meta.dirname, "..");
const installSourcePromises = new Map<string, Promise<{ url: string; ref: string }>>();
const installClones: string[] = [];
function cleanGitInstallSource(requestedRef = process.env.CROSS_DAEMON_INSTALL_REF || "HEAD"): Promise<{ url: string; ref: string }> {
  let promise = installSourcePromises.get(requestedRef);
  if (!promise) {
    promise = (async () => {
      const changes = await git(["status", "--porcelain", "--untracked-files=all", "--", "."], pluginFolder);
      if (changes !== "") throw new Error(`cross-daemon has uncommitted changes; commit them before the real-daemon run:\n${changes}`);
      const repository = await git(["rev-parse", "--show-toplevel"], pluginFolder);
      const ref = await git(["rev-parse", "--verify", `${requestedRef}^{commit}`], pluginFolder);
      const installClone = await mkdtemp("/tmp/cd-clone-");
      installClones.push(installClone);
      await git(["clone", "--quiet", "--no-local", repository, installClone], pluginFolder);
      await git(["checkout", "--quiet", "--detach", ref], installClone);
      const nodeModules = findNodeModules(installClone);
      if (nodeModules.length > 0) throw new Error(`clean clone contains node_modules: ${nodeModules.join(", ")}`);
      console.log(`REAL_DAEMON_INSTALL_SOURCE ref=${ref} node_modules=0`);
      return { url: pathToFileURL(installClone).href, ref };
    })();
    installSourcePromises.set(requestedRef, promise);
  }
  return promise;
}

function removeInstallClone(): void {
  for (const installClone of installClones.splice(0)) rmSync(installClone, { recursive: true, force: true });
  installSourcePromises.clear();
}

async function installCrossDaemon(home: string, requestedRef?: string, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<void> {
  const source = await cleanGitInstallSource(requestedRef);
  await paseoWithoutOutput(["plugin", "add", source.url, "--ref", source.ref, "--path", "cross-daemon", "--home", home, "--json"], 120_000, spec);
  const installed = resolve(home, "plugins", "cross-daemon");
  expect(findFile(installed, "paseo-plugin.json").length).toBeGreaterThan(0);
  expect(findNodeModules(installed)).toEqual([]);
  await waitFor(
    async () => JSON.parse(await paseo(["plugin", "ls", "cross-daemon", "--home", home, "--json"], 15_000, spec)) as Array<{ status?: string }>,
    (plugins) => plugins[0]?.status === "running",
    `cross-daemon plugin in ${home}`,
  );
}

async function pairing(home: string, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<{ serverId: string; url: string }> {
  const status = JSON.parse(await paseo(["daemon", "status", "--home", home, "--json"], 15_000, spec)) as { serverId: string };
  const offer = JSON.parse(await paseo(["daemon", "pair", "--relay", "--home", home, "--json"], 15_000, spec)) as { url: string };
  return { serverId: status.serverId, url: offer.url };
}

async function invokePlugin(peer: { serverId: string; url: string }, method: string, input: unknown): Promise<unknown> {
  const offer = parseConnectionOfferFromUrl(peer.url);
  if (!offer) throw new Error("test pairing offer did not parse");
  const config: DaemonClientConfig = {
    url: buildRelayWebSocketUrl({ endpoint: offer.relay.endpoint, useTls: offer.relay.useTls !== false, serverId: offer.serverId, role: "client" }),
    e2ee: { enabled: true, daemonPublicKeyB64: offer.daemonPublicKeyB64 },
    clientId: `real-daemon-test-${peer.serverId}`,
    clientType: "cli",
    reconnect: { enabled: false },
    webSocketFactory,
  };
  const client = new DaemonClient(config);
  try {
    await client.connect();
    return await client.invokePluginRpc("cross-daemon", method, input);
  } finally {
    await client.close().catch(() => {});
  }
}

async function createRealAgent(peer: { serverId: string; url: string }, cwd: string, config: Record<string, unknown> = {}): Promise<{ id: string }> {
  return withAgentClient(peer, (client) => client.createAgent({ config: { provider: "claude", cwd, ...config }, cwd } as Parameters<DaemonClient["createAgent"]>[0]));
}

async function withAgentClient<T>(peer: { serverId: string; url: string }, use: (client: DaemonClient) => Promise<T>): Promise<T> {
  const offer = parseConnectionOfferFromUrl(peer.url);
  if (!offer) throw new Error("test pairing offer did not parse");
  const config: DaemonClientConfig = {
    url: buildRelayWebSocketUrl({ endpoint: offer.relay.endpoint, useTls: offer.relay.useTls !== false, serverId: offer.serverId, role: "client" }),
    e2ee: { enabled: true, daemonPublicKeyB64: offer.daemonPublicKeyB64 },
    clientId: `real-agent-create-${peer.serverId}`,
    clientType: "cli",
    reconnect: { enabled: false },
    webSocketFactory,
  };
  const client = new DaemonClient(config);
  try {
    await client.connect();
    return await use(client);
  } finally {
    await client.close().catch(() => {});
  }
}

async function writeTargets(home: string, targets: unknown[]): Promise<void> {
  const stateDir = resolve(home, "plugin-data", "cross-daemon");
  mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  const file = resolve(stateDir, "targets.json");
  const parsedTargets = targets.map((target) => targetRegistrationConfigSchema.parse(target));
  writeFileSync(file, JSON.stringify({ version: 1, targets: parsedTargets }, null, 2), { mode: 0o600 });
  chmodSync(file, 0o600);
}

async function setRelayEnabled(peer: { serverId: string; url: string }, enabled: boolean): Promise<void> {
  const current = await invokePlugin(peer, "settings.cross-daemon.read", {}) as { revision: string; values: Record<string, unknown> };
  await invokePlugin(peer, "settings.cross-daemon.write", {
    revision: current.revision,
    values: { ...current.values, enabled },
  });
}

async function setRemoteTargets(peer: { serverId: string; url: string }, remoteTargets: Array<{ peer: string; target: string }>): Promise<void> {
  const current = await invokePlugin(peer, "settings.cross-daemon.read", {}) as { revision: string; values: Record<string, unknown> };
  await invokePlugin(peer, "settings.cross-daemon.write", {
    revision: current.revision,
    values: { ...current.values, remoteTargets },
  });
}

async function runInjectedProxy(server: unknown, toolName: string): Promise<{ tools: unknown[]; call: unknown }> {
  if (typeof server !== "object" || server === null) throw new Error("injected server was not returned");
  const config = server as { command?: unknown; args?: unknown; env?: unknown };
  if (typeof config.command !== "string" || !Array.isArray(config.args) || !config.args.every((arg) => typeof arg === "string")) {
    throw new Error("injected server config was malformed");
  }
  const proxySource = readFileSync(config.args[0] as string, "utf8");
  const socketPath = /^.*"socketPath":"([^"]+)".*$/m.exec(proxySource)?.[1];
  if (!socketPath) throw new Error("injected proxy did not declare a plugin socket");
  await waitFor(async () => existsSync(socketPath), Boolean, "injected plugin socket");
  // The daemon's executable is an app wrapper; Node can run the returned CJS script directly in this harness.
  const child = spawn(process.execPath, config.args as string[], {
    env: { ...process.env, ...(typeof config.env === "object" && config.env !== null ? config.env as Record<string, string> : {}), PASEO_AGENT_ID: "injection-test-agent" },
    stdio: ["pipe", "pipe", "pipe"],
  });
  const stderr: string[] = [];
  const childErrors: string[] = [];
  child.on("error", (error) => childErrors.push(String(error)));
  child.stderr?.on("data", (chunk: Buffer) => stderr.push(chunk.toString()));
  const lines = createInterface({ input: child.stdout });
  let nextId = 1;
  const pending = new Map<number, { resolve(reply: any): void; reject(error: Error): void }>();
  lines.on("line", (line) => {
    try {
      const reply = JSON.parse(line) as { id?: number };
      if (typeof reply.id === "number") pending.get(reply.id)?.resolve(reply);
    } catch (error) {
      for (const waiter of pending.values()) waiter.reject(error instanceof Error ? error : new Error(String(error)));
      pending.clear();
    }
  });
  child.once("close", () => {
    const error = new Error(`injected proxy exited before replying: error=${childErrors.join("")} stderr=${stderr.join("")}`);
    for (const waiter of pending.values()) waiter.reject(error);
    pending.clear();
  });
  const request = (method: string, params: unknown = {}): Promise<any> => {
    const id = nextId++;
    return new Promise((resolvePromise, reject) => {
      pending.set(id, { resolve: resolvePromise, reject });
      child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
    });
  };
  try {
    await request("initialize", { protocolVersion: "2025-06-18" });
    const listed = await request("tools/list");
    const call = await request("tools/call", { name: toolName, arguments: { value: "through-injection" } });
    return { tools: listed.result.tools, call: call.result };
  } finally {
    lines.close();
    child.kill("SIGTERM");
    await new Promise<void>((resolvePromise) => child.once("exit", () => resolvePromise()));
  }
}

async function processRssBytes(pid: number | undefined): Promise<number> {
  if (!pid) return 0;
  try {
    const { stdout } = await execFile("ps", ["-o", "rss=", "-p", String(pid)]);
    const kib = Number.parseInt(stdout.trim(), 10);
    return Number.isFinite(kib) ? kib * 1024 : 0;
  } catch {
    return 0;
  }
}

async function measureReplySize(a: { serverId: string; url: string }, b: { serverId: string; url: string }, sizeBytes: number): Promise<{ status: "PASS" | "OVERSIZE"; elapsedMs: number; peakRssMiB: number; error?: string }> {
  let peakRssBytes = process.memoryUsage().rss;
  let sample = Promise.resolve();
  const sampleRss = () => {
    sample = sample.then(async () => {
      const values = await Promise.all([processRssBytes(process.pid), ...daemons.map((child) => processRssBytes(child.pid))]);
      peakRssBytes = Math.max(peakRssBytes, ...values);
    });
    return sample;
  };
  await sampleRss();
  const timer = setInterval(() => { void sampleRss(); }, 25);
  const startedAt = performance.now();
  let status: "PASS" | "OVERSIZE";
  let errorText: string | undefined;
  try {
    const result = await invokePlugin(a, "cross-daemon.test-relay-trigger", {
      peer: { serverId: b.serverId, name: "isolated-b", link: b.url },
      payload: { replySizeBytes: sizeBytes },
    });
    expect(result).toEqual({ operation: "echo", payload: "x".repeat(sizeBytes), mutating: false, serverId: b.serverId });
    status = "PASS";
  } catch (error) {
    status = "OVERSIZE";
    errorText = String(error);
  } finally {
    clearInterval(timer);
    await sampleRss();
  }
  return { status, elapsedMs: performance.now() - startedAt, peakRssMiB: peakRssBytes / 1024 / 1024, ...(errorText ? { error: errorText } : {}) };
}

let cleanupPromise: Promise<void> | undefined;
async function cleanupIsolatedResources(): Promise<void> {
  if (cleanupPromise) return cleanupPromise;
  cleanupPromise = (async () => {
  const children = daemons.splice(0);
  for (const child of children) child.kill("SIGTERM");
  await new Promise((resolvePromise) => setTimeout(resolvePromise, 1_000));
  for (const child of children) child.kill("SIGKILL");
  for (const target of targetServers.splice(0)) await target.close().catch(() => {});
  for (const home of homes.splice(0)) {
    const spec = homeSpecs.get(home) ?? runtimeSpecA;
    homeSpecs.delete(home);
    await paseo(["daemon", "stop", "--home", home], 10_000, spec).catch(() => {});
    await rm(home, { recursive: true, force: true });
  }
  })();
  await cleanupPromise;
  cleanupPromise = undefined;
}

function emergencyStopChildren(exitCode: number): void {
  for (const child of daemons.splice(0)) child.kill("SIGKILL");
  for (const target of targetServers.splice(0)) void target.close().catch(() => {});
  removeInstallClone();
  process.exit(exitCode);
}

process.once("SIGTERM", () => emergencyStopChildren(143));
process.once("SIGINT", () => emergencyStopChildren(130));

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
const antigravityTarget = "test-echo";

type IsolatedPeer = { serverId: string; url: string };
type AntigravityPair = { homeA: string; a: IsolatedPeer; key: string; daemonPid: number; target: Awaited<ReturnType<typeof startMcpTarget>> };

async function startAntigravityPair(prefixA: string, prefixB: string, beforeStartA?: (homeA: string) => Promise<void>): Promise<AntigravityPair> {
  const target = await startMcpTarget("echo", "ECHO");
  // Short prefixes keep the plugin's Unix socket path under the macOS limit.
  const homeA = await mkdtemp(join(tmpdir(), prefixA));
  const homeB = await mkdtemp(join(tmpdir(), prefixB));
  homes.push(homeA, homeB);
  const portA = await reservePort();
  const portB = await reservePort();
  await configure(homeA, portA);
  await configure(homeB, portB);
  await beforeStartA?.(homeA);
  await startDaemon(homeA, portA);
  const daemonPid = daemons[daemons.length - 1]?.pid ?? 0;
  await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
  await installCrossDaemon(homeA);
  await startDaemon(homeB, portB);
  await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
  await writeTargets(homeB, [{ name: antigravityTarget, url: target.url, deadlineMs: 10_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, manifest: { version: target.manifest, tools: target.tools }, enabled: true, headerRefs: {} }]);
  await installCrossDaemon(homeB);
  const a = await pairing(homeA);
  const b = await pairing(homeB);
  const peer = { serverId: b.serverId, name: "target-b", link: b.url };
  await setRelayEnabled(a, true);
  await setRelayEnabled(b, true);
  await invokePlugin(a, "cross-daemon.set-peers", { peers: [peer], answeredServerIds: [peer.serverId] });
  await setRemoteTargets(a, [{ peer: peer.serverId, target: antigravityTarget }]);
  const cachePath = resolve(homeA, "plugin-data", "cross-daemon", "remote-target-manifests.json");
  await waitFor(async () => JSON.parse(readFileSync(cachePath, "utf8")) as { entries?: Array<{ target?: string }> }, (cache) => cache.entries?.some((entry) => entry.target === antigravityTarget) === true, "warm remote target manifest");
  return { homeA, a, key: remoteTargetKey(peer.serverId, antigravityTarget), daemonPid, target };
}

async function requireAntigravity(home: string, skip: (note: string) => never): Promise<void> {
  const providers = await waitFor(
    async () => JSON.parse(await paseo(["provider", "ls", "--home", home, "--json"])) as Array<{ provider?: string; status?: string }>,
    (list) => list.find((entry) => entry.provider === "antigravity")?.status !== "loading",
    "antigravity provider status",
  );
  const status = providers.find((entry) => entry.provider === "antigravity")?.status;
  if (status !== "available") skip(`antigravity provider is ${status ?? "absent"} on the isolated daemon`);
}

type StoredAgentConfig = { mcpServers?: Record<string, { args?: string[]; env?: Record<string, string> }>; toolPolicy?: { preapproved?: Array<{ server?: string; tool?: string }> } };
async function storedAgentConfig(home: string, agentId: string): Promise<StoredAgentConfig> {
  const file = await waitFor(async () => findFile(resolve(home, "agents"), `${agentId}.json`)[0], Boolean, "stored agent record");
  return (JSON.parse(readFileSync(file, "utf8")) as { config?: StoredAgentConfig }).config ?? {};
}

async function descendantProcesses(rootPid: number): Promise<Array<{ pid: number; command: string }>> {
  const { stdout } = await execFile("ps", ["-axww", "-o", "pid=,ppid=,command="], { maxBuffer: 16 * 1024 * 1024 });
  const rows = stdout.split("\n").map((line) => /^\s*(\d+)\s+(\d+)\s+(.*)$/.exec(line)).filter((match) => match !== null)
    .map((match) => ({ pid: Number(match[1]), ppid: Number(match[2]), command: match[3] }));
  const found = new Set([rootPid]);
  for (let grew = true; grew;) {
    grew = false;
    for (const row of rows) if (found.has(row.ppid) && !found.has(row.pid)) { found.add(row.pid); grew = true; }
  }
  return rows.filter((row) => row.pid !== rootPid && found.has(row.pid));
}

async function processEnvHas(pid: number, entry: string): Promise<boolean> {
  try {
    const { stdout } = await execFile("ps", ["eww", "-o", "command=", "-p", String(pid)], { maxBuffer: 4 * 1024 * 1024 });
    return stdout.split(/\s+/).includes(entry);
  } catch {
    return false;
  }
}

describe("real isolated-daemon antigravity injection", () => {
  it.skipIf(antigravitySkipReason !== "")(`antigravity agent calls a relay target through the injected server${antigravitySkipReason ? ` [skipped: ${antigravitySkipReason}]` : ""}`, async (context) => {
    const pair = await startAntigravityPair("tbag-a-", "tbag-b-");
    await requireAntigravity(pair.homeA, context.skip);
    const serverName = relayServerName(pair.key, antigravityTarget);
    const cacheDir = join(homedir(), ".gemini", "antigravity-cli", "mcp", serverName);
    const canary = `CANARY-${randomUUID()}`;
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
      expect(finish.status).toBe("idle");
      expect(canaryCalls).toEqual([canary]);
      expect(proxyPinsManifest).toBe(true);
    } finally {
      // Remove only the tool cache agy wrote for this test's relay server.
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

// Relay server naming against a target shaped like a real deployment. Real-daemon tests
// mirror real target characteristics (name lengths, tool names, reply shapes), not minimal fixtures:
// the short echo fixture above hid a tool-name budget overflow. PASEO_REAL_DAEMON=1 runs the
// no-model invariants leg; PASEO_REAL_ANTIGRAVITY=1 and PASEO_REAL_CLAUDE=1 each spend model turns.
// CROSS_DAEMON_INSTALL_REF selects the plugin commit, so the same legs run against an older release.
// PASEO_REAL_NAMING_TARGET runs the legs under a deployment's own target name.
const REAL_SHAPED_TARGET = process.env.PASEO_REAL_NAMING_TARGET || "work-item-tracker";
const REAL_SHAPED_TOOLS = [
  "manage_project_config", "manage_plan_documents", "manage_dependencies", "query_dependencies", "get_blocked_items",
  "create_work_tree", "get_next_status", "get_next_item", "complete_tree", "manage_items", "manage_notes", "advance_item",
  "query_items", "query_notes", "get_context", "claim_item",
];
// A valid 64-character target name: the old server name for it pushes every tool past Claude's 128.
const LONG_TARGET = `${REAL_SHAPED_TARGET}-${"long-selector-name-".repeat(3)}abcdefghij`.slice(0, 64);
const WARN_TARGET = `${REAL_SHAPED_TARGET}-warn`;
const OVERLONG_TOOL = "manage_plan_documents_with_an_intentionally_overlong_name_xy";
const AGY_INVALID_TOOL = "violates ^[a-zA-Z0-9_-]{1,64}$";
const claudeEnabled = process.env.PASEO_REAL_CLAUDE === "1";
const claudeModel = process.env.PASEO_REAL_CLAUDE_MODEL || "haiku";
const DERIVED_CLAUDE = "claude-tbp5e";

type RecordedCall = { tool: string; args: Record<string, unknown> };
type ShapedTarget = { name: string; url: string; tools: unknown[]; manifest: string; calls(): RecordedCall[] };

// A realistic reply: MCP text content holding a few KB of JSON.
function realShapedReply(tool: string, args: Record<string, unknown>): string {
  const items = Array.from({ length: 12 }, (_, index) => ({
    id: randomUUID(), title: `Item ${index} for ${tool}`, role: index % 2 ? "queue" : "work", priority: "medium",
    tags: "relay,naming", summary: "Synthetic work-item-tracker record used to give the reply a realistic size.".repeat(2),
  }));
  return JSON.stringify({ success: true, data: { operation: args.operation ?? "list", items, total: items.length } });
}

async function startShapedTarget(name: string, toolNames: readonly string[]): Promise<ShapedTarget> {
  const calls: RecordedCall[] = [];
  const sessions = new Map<string, StreamableHTTPServerTransport>();
  const httpServer = createHttpServer(async (request, response) => {
    try {
      if (request.url !== "/mcp" || request.method !== "POST") { response.writeHead(404).end(); return; }
      const body = await readBody(request);
      const sessionId = typeof request.headers["mcp-session-id"] === "string" ? request.headers["mcp-session-id"] : undefined;
      let transport = sessionId ? sessions.get(sessionId) : undefined;
      if (!transport) {
        if (typeof body !== "object" || body === null || (body as { method?: string }).method !== "initialize") { response.writeHead(400).end(); return; }
        const server = new McpServer({ name: "work-item-tracker", version: "3.0.0" });
        for (const tool of toolNames) {
          server.registerTool(tool, {
            description: `Work item tracker ${tool}`,
            inputSchema: { operation: z.string().optional(), itemId: z.string().optional(), note: z.string().optional() },
          }, async (args) => {
            calls.push({ tool, args: { ...args } });
            return { content: [{ type: "text", text: realShapedReply(tool, args) }] };
          });
        }
        const created: StreamableHTTPServerTransport = new StreamableHTTPServerTransport({ sessionIdGenerator: () => randomUUID(), onsessioninitialized: (id) => { sessions.set(id, created); } });
        await server.connect(created);
        transport = created;
      }
      await transport.handleRequest(request, response, body);
    } catch {
      if (!response.headersSent) response.writeHead(500).end();
    }
  });
  await new Promise<void>((resolvePromise) => httpServer.listen(0, "127.0.0.1", resolvePromise));
  const address = httpServer.address();
  if (!address || typeof address === "string") throw new Error("shaped target did not bind an ephemeral port");
  targetServers.push({
    close: async () => {
      await Promise.all([...sessions.values()].map((transport) => transport.close().catch(() => {})));
      await new Promise<void>((resolvePromise) => httpServer.close(() => resolvePromise()));
    },
  });
  const url = `http://127.0.0.1:${address.port}/mcp`;
  const probeTransport = new StreamableHTTPClientTransport(new URL(url));
  const probe = new Client({ name: "target-probe", version: "1.0.0" });
  await probe.connect(probeTransport);
  const tools = (await probe.listTools()).tools;
  await probeTransport.close();
  return { name, url, tools, manifest: targetManifestVersion(tools), calls: () => calls.map((call) => ({ ...call })) };
}

type NamingPair = { homeA: string; a: IsolatedPeer; peerId: string; daemonPid: number; targets: Map<string, ShapedTarget> };

async function startNamingPair(prefix: string, targetSpecs: Array<{ name: string; tools: readonly string[] }>, beforeStartA?: (homeA: string) => Promise<void>): Promise<NamingPair> {
  const targets = new Map<string, ShapedTarget>();
  for (const spec of targetSpecs) targets.set(spec.name, await startShapedTarget(spec.name, spec.tools));
  // Short prefixes keep the plugin's Unix socket path under the macOS limit.
  const homeA = await mkdtemp(join(tmpdir(), `${prefix}a-`));
  const homeB = await mkdtemp(join(tmpdir(), `${prefix}b-`));
  homes.push(homeA, homeB);
  const portA = await reservePort();
  const portB = await reservePort();
  await configure(homeA, portA);
  await configure(homeB, portB);
  await beforeStartA?.(homeA);
  await startDaemon(homeA, portA);
  const daemonPid = daemons[daemons.length - 1]?.pid ?? 0;
  await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
  await installCrossDaemon(homeA);
  await startDaemon(homeB, portB);
  await new Promise((resolvePromise) => setTimeout(resolvePromise, 3_000));
  await writeTargets(homeB, [...targets.values()].map((target) => ({
    name: target.name, url: target.url, deadlineMs: 30_000, manifest: { version: target.manifest, tools: target.tools }, enabled: true, headerRefs: {},
  })));
  await installCrossDaemon(homeB);
  const a = await pairing(homeA);
  const b = await pairing(homeB);
  const peer = { serverId: b.serverId, name: "target-b", link: b.url };
  await setRelayEnabled(a, true);
  await setRelayEnabled(b, true);
  await invokePlugin(a, "cross-daemon.set-peers", { peers: [peer], answeredServerIds: [peer.serverId] });
  await setRemoteTargets(a, [...targets.keys()].map((target) => ({ peer: peer.serverId, target })));
  const cachePath = resolve(homeA, "plugin-data", "cross-daemon", "remote-target-manifests.json");
  await waitFor(
    async () => JSON.parse(readFileSync(cachePath, "utf8")) as { entries?: Array<{ target?: string }> },
    (cache) => [...targets.keys()].every((name) => cache.entries?.some((entry) => entry.target === name)),
    "warm remote target manifests",
  );
  return { homeA, a, peerId: b.serverId, daemonPid, targets };
}

// The stored server name for one target, found by its proxy file, so it works for any plugin release.
function storedServerFor(stored: StoredAgentConfig, home: string, key: string): string | undefined {
  const proxyPath = resolve(home, "plugin-data", "cross-daemon", targetProxyFileName(key));
  return Object.entries(stored.mcpServers ?? {}).find(([, server]) => server.args?.[0] === proxyPath)?.[0];
}

async function pluginLogLines(home: string, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<string[]> {
  const raw = await paseo(["plugin", "logs", "cross-daemon", "--home", home, "--json"], 15_000, spec);
  const lines: string[] = [];
  const walk = (value: unknown): void => {
    if (typeof value === "string") lines.push(...value.split("\n"));
    else if (Array.isArray(value)) value.forEach(walk);
    else if (typeof value === "object" && value !== null) Object.values(value).forEach(walk);
  };
  walk(JSON.parse(raw));
  return lines.filter((line) => line.trim() !== "");
}

// The version the daemon stored with this plugin's settings, wherever under the home it keeps them.
function storedSettingsVersion(home: string): string {
  const files = (function walk(directory: string): string[] {
    return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
      const path = join(directory, entry.name);
      if (entry.isDirectory()) return ["plugins", "agents", "node_modules"].includes(entry.name) ? [] : walk(path);
      return entry.name.endsWith(".json") && statSync(path).size < 1_000_000 ? [path] : [];
    });
  })(home);
  for (const file of files) {
    const text = readFileSync(file, "utf8");
    if (!text.includes('"remoteTargets"')) continue;
    const found = (function search(value: unknown): string | undefined {
      if (typeof value !== "object" || value === null) return undefined;
      const record = value as Record<string, unknown>;
      const values = record.values ?? record.value;
      if (typeof record.version === "number" && typeof values === "object" && values !== null && "remoteTargets" in values) return String(record.version);
      for (const child of Object.values(record)) {
        const hit = search(child);
        if (hit) return hit;
      }
      return undefined;
    })(JSON.parse(text));
    if (found) return `${found}@${file.slice(home.length + 1)}`;
  }
  return "absent";
}

const agyRoot = join(homedir(), ".gemini", "antigravity-cli");
function listDir(path: string): Set<string> {
  return existsSync(path) ? new Set(readdirSync(path)) : new Set();
}

// Lines agy logged, since `since`, about invalid tools of the given server.
function agyInvalidToolLines(sinceMs: number, serverName: string): string[] {
  const logDir = join(agyRoot, "log");
  return [...listDir(logDir)]
    .map((name) => join(logDir, name))
    .filter((path) => statSync(path).isFile() && statSync(path).mtimeMs >= sinceMs)
    .flatMap((path) => readFileSync(path, "utf8").split("\n"))
    .filter((line) => line.includes(AGY_INVALID_TOOL) && line.includes(`mcp_${serverName}_`));
}

// Remove only the relay cache directories agy wrote for this run's servers; report every new one.
function cleanAgyCache(before: Set<string>, serverNames: string[]): void {
  const mcpDir = join(agyRoot, "mcp");
  const created = [...listDir(mcpDir)].filter((name) => !before.has(name));
  const removed = created.filter((name) => serverNames.includes(name) && /^relay-[A-Za-z0-9_-]+$/.test(name));
  for (const name of removed) rmSync(join(mcpDir, name), { recursive: true, force: true });
  console.log(`REAL_NAMING_AGY_CACHE created=${JSON.stringify(created)} removed=${JSON.stringify(removed)}`);
}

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
    });
    await requireAntigravity(pair.homeA, context.skip);
    const key = remoteTargetKey(pair.peerId, REAL_SHAPED_TARGET);
    const target = pair.targets.get(REAL_SHAPED_TARGET)!;
    const cacheBefore = listDir(join(agyRoot, "mcp"));
    const serverNames: string[] = [];
    const startedAt = Date.now();
    const canary = `CANARY-${randomUUID()}`;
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
      const invalid = agyInvalidToolLines(startedAt, serverName);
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
      expect(canaryCalls.map((call) => [call.tool, call.args.note])).toEqual([["manage_plan_documents", canary]]);
      expect(proxyPinsManifest).toBe(true);
      expect(agyWarnings).toHaveLength(1);
      expect(agyWarnings[0]).toContain(`remote target ${WARN_TARGET} `);
      expect(agyWarnings[0]).toContain(`${OVERLONG_TOOL}=`);
      expect(agyWarnings[0]).toContain("antigravity tool-name limit 64");
      expect(claudeWarnings).toEqual([]);
    } finally {
      cleanAgyCache(cacheBefore, serverNames);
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
      const canary = `CANARY-${randomUUID()}`;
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

describe("real isolated-daemon cross-version compatibility (R2-C S2)", () => {
  const baseRef = process.env.CROSS_DAEMON_BASE_REF || "258d1b6304b61bf6a5048cffe101814897449e1f";
  const refA = process.env.CROSS_DAEMON_INSTALL_REF_A || process.env.CROSS_DAEMON_INSTALL_REF || "HEAD";
  const refB = process.env.CROSS_DAEMON_INSTALL_REF_B || process.env.CROSS_DAEMON_INSTALL_REF || "HEAD";

  async function startCrossPair(
    prefixA: string,
    prefixB: string,
    specA: DaemonRuntimeSpec,
    specB: DaemonRuntimeSpec,
    pluginRefA: string,
    pluginRefB: string,
    serveTargetsOnB: boolean,
  ) {
    const shaped = serveTargetsOnB ? await startShapedTarget(REAL_SHAPED_TARGET, REAL_SHAPED_TOOLS) : undefined;
    const slowAlpha = serveTargetsOnB ? await startMcpTarget("alpha_echo", "ALPHA", undefined, { slowMs: 3_000, controlSlowMs: 100 }) : undefined;
    const targetConfig = serveTargetsOnB && slowAlpha
      ? JSON.stringify({
          "test-alpha": { url: slowAlpha.url, manifest: { version: slowAlpha.manifest, tools: slowAlpha.tools }, deadlineMs: 2_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, enabled: true, headers: {} },
          "test-beta": { url: slowAlpha.url, manifest: { version: slowAlpha.manifest, tools: slowAlpha.tools }, deadlineMs: 2_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, enabled: false, headers: {} },
          "test-disabled": { url: slowAlpha.url, manifest: { version: slowAlpha.manifest, tools: slowAlpha.tools }, deadlineMs: 2_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, enabled: false, headers: {} },
        })
      : undefined;
    const homeA = await mkdtemp(`/tmp/${prefixA}`);
    const homeB = await mkdtemp(`/tmp/${prefixB}`);
    homes.push(homeA, homeB);
    const [portA, portB] = await Promise.all([reservePort(), reservePort()]);
    await Promise.all([configure(homeA, portA, specA), configure(homeB, portB, specB)]);
    const envA: NodeJS.ProcessEnv = { PASEO_CROSS_DAEMON_TEST_ECHO: "1", ...(targetConfig ? { PASEO_CROSS_DAEMON_TEST_TARGET_CONFIG: targetConfig } : {}) };
    const envB: NodeJS.ProcessEnv = { PASEO_CROSS_DAEMON_TEST_ECHO: "1", ...(targetConfig ? { PASEO_CROSS_DAEMON_TEST_TARGET_CONFIG: targetConfig } : {}) };
    const childA = await startDaemon(homeA, portA, envA, specA);
    await new Promise((r) => setTimeout(r, 2_000));
    await installCrossDaemon(homeA, pluginRefA, specA);

    const childB = await startDaemon(homeB, portB, envB, specB);
    await new Promise((r) => setTimeout(r, 2_000));
    if (serveTargetsOnB && shaped && slowAlpha) {
      await writeTargets(homeB, [
        { name: REAL_SHAPED_TARGET, url: shaped.url, deadlineMs: 30_000, maxRequestBytes: 16_384, maxResponseBytes: 65_536, manifest: { version: shaped.manifest, tools: shaped.tools }, enabled: true, headerRefs: {} },
        { name: "test-alpha", url: slowAlpha.url, deadlineMs: 2_000, maxRequestBytes: 16_384, maxResponseBytes: 16_384, manifest: { version: slowAlpha.manifest, tools: slowAlpha.tools }, enabled: true, headerRefs: {} },
      ]);
    }
    await installCrossDaemon(homeB, pluginRefB, specB);

    const [a, b] = await Promise.all([pairing(homeA, specA), pairing(homeB, specB)]);
    await Promise.all([setRelayEnabled(a, true), setRelayEnabled(b, true)]);
    const peerB = { serverId: b.serverId, name: "peer-b", link: b.url };
    const peerA = { serverId: a.serverId, name: "peer-a", link: a.url };
    return { homeA, homeB, portA, portB, envB, childA, childB, a, b, peerA, peerB, shaped, slowAlpha };
  }

  async function expectInvokeFailure(peer: { serverId: string; url: string }, method: string, input: unknown): Promise<string> {
    try {
      await invokePlugin(peer, method, input);
      throw new Error(`expected ${method} to fail`);
    } catch (error) {
      return error instanceof Error ? `${error.message} ${JSON.stringify(error)}` : String(error);
    }
  }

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
