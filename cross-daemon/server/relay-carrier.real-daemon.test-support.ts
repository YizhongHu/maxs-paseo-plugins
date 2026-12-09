import { execFile as execFileCallback, spawn, type ChildProcess } from "node:child_process";
import { createServer as createHttpServer, type IncomingMessage } from "node:http";
import { createServer as createNetServer } from "node:net";
import { randomBytes, randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";
import { chmodSync, copyFileSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import { promisify } from "node:util";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { expect } from "vitest";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { z } from "zod";
import { DaemonClient, type DaemonClientConfig } from "@getpaseo/client/internal/daemon-client";
import type { WebSocketFactory } from "@getpaseo/client/internal/daemon-client-transport-types";
import { parseConnectionOfferFromUrl } from "@getpaseo/protocol/connection-offer";
import { buildRelayWebSocketUrl } from "@getpaseo/protocol/daemon-endpoints";
import { targetRegistrationConfigSchema } from "../shared/target-registry.shared";
import { targetManifestVersion } from "./target-registry.server";
import { remoteTargetKey } from "./remote-target-manifests.server";
import { targetProxyFileName } from "./tool-proxy.server";

export const execFile = promisify(execFileCallback);

export interface DaemonRuntimeSpec {
  bin: string;
  pathPrefix?: string;
}

export const runtimeSpecA: DaemonRuntimeSpec = {
  bin: process.env.CROSS_DAEMON_REAL_PASEO_BIN_A || "paseo",
  pathPrefix: process.env.CROSS_DAEMON_REAL_PASEO_PATH_A,
};
export const runtimeSpecB: DaemonRuntimeSpec = {
  bin: process.env.CROSS_DAEMON_REAL_PASEO_BIN_B || "paseo",
  pathPrefix: process.env.CROSS_DAEMON_REAL_PASEO_PATH_B,
};

export const homes: string[] = [];
const homeSpecs = new Map<string, DaemonRuntimeSpec>();
export const daemons: ChildProcess[] = [];
const targetServers: Array<{ close(): Promise<void> }> = [];

export function isolatedPaseoEnv(spec: DaemonRuntimeSpec, extraEnv: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = { ...process.env };
  if (spec.pathPrefix) env.PATH = `${spec.pathPrefix}:${env.PATH ?? ""}`;
  delete env.VITEST;
  delete env.VITEST_WORKER_ID;
  delete env.PASEO_CLI;
  delete env.PASEO_HOME;
  delete env.PASEO_AGENT_CWD;
  delete env.PASEO_AGENT_ID;
  delete env.PASEO_WORKSPACE_ID;
  for (const key of Object.keys(env)) {
    if (key.startsWith("ANTIGRAVITY_")) delete env[key];
  }
  return { ...env, ...extraEnv };
}

const testRequire = createRequire(import.meta.url);
type NodeWebSocket = new (url: string, protocols?: string | string[], options?: { headers?: Record<string, string> }) => ReturnType<WebSocketFactory>;
const webSocketFactory: WebSocketFactory = (url, options) => {
  const WebSocket = testRequire("ws") as NodeWebSocket;
  return new WebSocket(url, options?.protocols, { headers: options?.headers });
};

export async function paseo(args: string[], timeout = 15_000, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<string> {
  const env = isolatedPaseoEnv(spec);
  const result = await execFile(spec.bin, args, { env, maxBuffer: 4 * 1024 * 1024, timeout, killSignal: "SIGKILL" });
  return result.stdout;
}

export async function paseoWithoutOutput(args: string[], timeout = 120_000, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<void> {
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

export async function configure(home: string, port: number, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<void> {
  await paseo(["daemon", "config", "set", "daemon.listen", `127.0.0.1:${port}`, "--home", home], 15_000, spec);
  await paseo(["daemon", "config", "set", "daemon.relay.enabled", "true", "--home", home], 15_000, spec);
  await paseo(["daemon", "config", "set", "pluginsEnabled", "true", "--home", home], 15_000, spec);
}

export async function reservePort(): Promise<number> {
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

export async function waitFor<T>(read: () => Promise<T>, ready: (value: T) => boolean, label: string): Promise<T> {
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

export async function startDaemon(home: string, port: number, extraEnv: NodeJS.ProcessEnv = {}, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<ChildProcess> {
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

export type SlowCallObservation = { value: string; started: boolean; aborted: boolean; committed: boolean };
type ActiveToolCall = { aborted: boolean; observation?: SlowCallObservation };
type McpSession = { transport: StreamableHTTPServerTransport; server: McpServer; activeCall?: ActiveToolCall };

export async function startMcpTarget(toolName: string, resultText: string, authorization?: string, options: { slowMs?: number; controlSlowMs?: number } = {}): Promise<{ url: string; tools: unknown[]; manifest: string; wasAuthorized(): boolean; wasContacted(): boolean; wasSlowAborted(): boolean; slowCommits(): number; slowCalls(): SlowCallObservation[]; toolCallValues(): string[]; delayNextToolsList(delayMs: number): void; close(): Promise<void> }> {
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

export function findNodeModules(directory: string): string[] {
  if (!existsSync(directory)) return [];
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    if (!entry.isDirectory()) return [];
    const path = join(directory, entry.name);
    return entry.name === "node_modules" ? [path] : findNodeModules(path);
  });
}

export function findFile(directory: string, name: string): string[] {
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
export const pluginFolder = resolve(import.meta.dirname, "..");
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

export function removeInstallClone(): void {
  for (const installClone of installClones.splice(0)) rmSync(installClone, { recursive: true, force: true });
  installSourcePromises.clear();
}

export async function installCrossDaemon(home: string, requestedRef?: string, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<void> {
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

export async function pairing(home: string, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<{ serverId: string; url: string }> {
  const status = JSON.parse(await paseo(["daemon", "status", "--home", home, "--json"], 15_000, spec)) as { serverId: string };
  const offer = JSON.parse(await paseo(["daemon", "pair", "--relay", "--home", home, "--json"], 15_000, spec)) as { url: string };
  return { serverId: status.serverId, url: offer.url };
}

export async function invokePlugin(peer: { serverId: string; url: string }, method: string, input: unknown): Promise<unknown> {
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

export async function createRealAgent(peer: { serverId: string; url: string }, cwd: string, config: Record<string, unknown> = {}): Promise<{ id: string }> {
  return withAgentClient(peer, (client) => client.createAgent({ config: { provider: "claude", cwd, ...config }, cwd } as Parameters<DaemonClient["createAgent"]>[0]));
}

export async function withAgentClient<T>(peer: { serverId: string; url: string }, use: (client: DaemonClient) => Promise<T>): Promise<T> {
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

export async function writeTargets(home: string, targets: unknown[]): Promise<void> {
  const stateDir = resolve(home, "plugin-data", "cross-daemon");
  mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  const file = resolve(stateDir, "targets.json");
  const parsedTargets = targets.map((target) => targetRegistrationConfigSchema.parse(target));
  writeFileSync(file, JSON.stringify({ version: 1, targets: parsedTargets }, null, 2), { mode: 0o600 });
  chmodSync(file, 0o600);
}

export async function setRelayEnabled(peer: { serverId: string; url: string }, enabled: boolean): Promise<void> {
  const current = await invokePlugin(peer, "settings.cross-daemon.read", {}) as { revision: string; values: Record<string, unknown> };
  await invokePlugin(peer, "settings.cross-daemon.write", {
    revision: current.revision,
    values: { ...current.values, enabled },
  });
}

export async function setRemoteTargets(peer: { serverId: string; url: string }, remoteTargets: Array<{ peer: string; target: string }>): Promise<void> {
  const current = await invokePlugin(peer, "settings.cross-daemon.read", {}) as { revision: string; values: Record<string, unknown> };
  await invokePlugin(peer, "settings.cross-daemon.write", {
    revision: current.revision,
    values: { ...current.values, remoteTargets },
  });
}

export async function runInjectedProxy(server: unknown, toolName: string): Promise<{ tools: unknown[]; call: unknown }> {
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

export async function measureReplySize(a: { serverId: string; url: string }, b: { serverId: string; url: string }, sizeBytes: number): Promise<{ status: "PASS" | "OVERSIZE"; elapsedMs: number; peakRssMiB: number; error?: string }> {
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
export async function cleanupIsolatedResources(): Promise<void> {
  if (cleanupPromise) return cleanupPromise;
  cleanupPromise = (async () => {
    const children = daemons.splice(0);
    for (const child of children) child.kill("SIGTERM");
    await new Promise((resolvePromise) => setTimeout(resolvePromise, 1_000));
    for (const child of children) child.kill("SIGKILL");
    for (const target of targetServers.splice(0)) await target.close().catch(() => {});
    for (const home of homes.splice(0)) {
      const spec = homeSpecs.get(home);
      homeSpecs.delete(home);
      if (spec) await paseo(["daemon", "stop", "--home", home], 10_000, spec).catch(() => {});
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

let signalsRegistered = false;
export function registerRealDaemonSignalHandlers(): void {
  if (signalsRegistered) return;
  signalsRegistered = true;
  process.once("SIGTERM", () => emergencyStopChildren(143));
  process.once("SIGINT", () => emergencyStopChildren(130));
}

export const antigravityTarget = "test-echo";

export interface IsolatedGeminiEnv {
  agyHome: string;
  agyRoot: string;
  env: Record<string, string>;
}

// Isolate antigravity's ~/.gemini MCP config and runtime dirs inside a temp HOME so tests never see
// global MCP servers or static cross-daemon entries, and never write caches/logs into live ~/.gemini.
export function prepareIsolatedGeminiHome(destHome: string, sourceHome = process.env.HOME || homedir()): IsolatedGeminiEnv {
  const destGemini = join(destHome, ".gemini");
  const destConfig = join(destGemini, "config");
  const destCli = join(destGemini, "antigravity-cli");
  mkdirSync(destConfig, { recursive: true, mode: 0o700 });
  mkdirSync(join(destCli, "mcp"), { recursive: true, mode: 0o700 });
  mkdirSync(join(destCli, "log"), { recursive: true, mode: 0o700 });
  writeFileSync(join(destConfig, "mcp_config.json"), JSON.stringify({ mcpServers: {} }, null, 2), { mode: 0o600 });

  const sourceCli = join(sourceHome, ".gemini", "antigravity-cli");
  for (const name of ["antigravity-oauth-token", "settings.json", "installation_id", "jetski_state.pbtxt"]) {
    const src = join(sourceCli, name);
    if (!existsSync(src)) continue;
    const dst = join(destCli, name);
    copyFileSync(src, dst);
    chmodSync(dst, 0o600);
  }

  return {
    agyHome: destHome,
    agyRoot: destCli,
    env: {
      HOME: destHome,
      ANTIGRAVITY_HOME: destCli,
      ANTIGRAVITY_APP_DATA_DIR: destCli,
      ...(existsSync(join(destCli, "antigravity-oauth-token")) ? { AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "1" } : {}),
    },
  };
}

export function shortCanary(prefix = "CANARY"): string {
  return `${prefix}-${randomBytes(4).toString("hex")}`;
}

export type IsolatedPeer = { serverId: string; url: string };
export type AntigravityPair = { homeA: string; agyHome: string; agyRoot: string; a: IsolatedPeer; key: string; daemonPid: number; target: Awaited<ReturnType<typeof startMcpTarget>> };

export async function startAntigravityPair(prefixA: string, prefixB: string, beforeStartA?: (homeA: string) => Promise<void>): Promise<AntigravityPair> {
  const target = await startMcpTarget("echo", "ECHO");
  // Short prefixes keep the plugin's Unix socket path under the macOS limit.
  const homeA = await mkdtemp(join(tmpdir(), prefixA));
  const homeB = await mkdtemp(join(tmpdir(), prefixB));
  const agyHome = await mkdtemp(join(tmpdir(), `${prefixA}h-`));
  homes.push(homeA, homeB, agyHome);
  const isolatedAgy = prepareIsolatedGeminiHome(agyHome);
  const portA = await reservePort();
  const portB = await reservePort();
  await configure(homeA, portA);
  await configure(homeB, portB);
  await beforeStartA?.(homeA);
  await startDaemon(homeA, portA, isolatedAgy.env);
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
  return { homeA, agyHome: isolatedAgy.agyHome, agyRoot: isolatedAgy.agyRoot, a, key: remoteTargetKey(peer.serverId, antigravityTarget), daemonPid, target };
}

export async function requireAntigravity(home: string, skip: (note: string) => never): Promise<void> {
  const providers = await waitFor(
    async () => JSON.parse(await paseo(["provider", "ls", "--home", home, "--json"])) as Array<{ provider?: string; status?: string }>,
    (list) => list.find((entry) => entry.provider === "antigravity")?.status !== "loading",
    "antigravity provider status",
  );
  const status = providers.find((entry) => entry.provider === "antigravity")?.status;
  if (status !== "available") skip(`antigravity provider is ${status ?? "absent"} on the isolated daemon`);
}

export type StoredAgentConfig = { mcpServers?: Record<string, { args?: string[]; env?: Record<string, string> }>; toolPolicy?: { preapproved?: Array<{ server?: string; tool?: string }> } };
export async function storedAgentConfig(home: string, agentId: string): Promise<StoredAgentConfig> {
  const file = await waitFor(async () => findFile(resolve(home, "agents"), `${agentId}.json`)[0], Boolean, "stored agent record");
  return (JSON.parse(readFileSync(file, "utf8")) as { config?: StoredAgentConfig }).config ?? {};
}

export async function descendantProcesses(rootPid: number): Promise<Array<{ pid: number; command: string }>> {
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

export async function processEnvHas(pid: number, entry: string): Promise<boolean> {
  try {
    const { stdout } = await execFile("ps", ["eww", "-o", "command=", "-p", String(pid)], { maxBuffer: 4 * 1024 * 1024 });
    return stdout.split(/\s+/).includes(entry);
  } catch {
    return false;
  }
}

export const REAL_SHAPED_TARGET = process.env.PASEO_REAL_NAMING_TARGET || "work-item-tracker";
export const REAL_SHAPED_TOOLS = [
  "manage_project_config", "manage_plan_documents", "manage_dependencies", "query_dependencies", "get_blocked_items",
  "create_work_tree", "get_next_status", "get_next_item", "complete_tree", "manage_items", "manage_notes", "advance_item",
  "query_items", "query_notes", "get_context", "claim_item",
];
// A valid 64-character target name: the old server name for it pushes every tool past Claude's 128.
export const LONG_TARGET = `${REAL_SHAPED_TARGET}-${"long-selector-name-".repeat(3)}abcdefghij`.slice(0, 64);
export const WARN_TARGET = `${REAL_SHAPED_TARGET}-warn`;
export const OVERLONG_TOOL = "manage_plan_documents_with_an_intentionally_overlong_name_xy";
export const AGY_INVALID_TOOL = "violates ^[a-zA-Z0-9_-]{1,64}$";
export const DERIVED_CLAUDE = "claude-tbp5e";

export type RecordedCall = { tool: string; args: Record<string, unknown> };
export type ShapedTarget = { name: string; url: string; tools: unknown[]; manifest: string; calls(): RecordedCall[] };

// A realistic reply: MCP text content holding a few KB of JSON.
function realShapedReply(tool: string, args: Record<string, unknown>): string {
  const items = Array.from({ length: 12 }, (_, index) => ({
    id: randomUUID(), title: `Item ${index} for ${tool}`, role: index % 2 ? "queue" : "work", priority: "medium",
    tags: "relay,naming", summary: "Synthetic work-item-tracker record used to give the reply a realistic size.".repeat(2),
  }));
  return JSON.stringify({ success: true, data: { operation: args.operation ?? "list", items, total: items.length } });
}

export async function startShapedTarget(name: string, toolNames: readonly string[]): Promise<ShapedTarget> {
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

export type NamingPair = { homeA: string; agyRoot?: string; a: IsolatedPeer; peerId: string; daemonPid: number; targets: Map<string, ShapedTarget> };

export async function startNamingPair(
  prefix: string,
  targetSpecs: Array<{ name: string; tools: readonly string[] }>,
  beforeStartA?: (homeA: string) => Promise<void>,
  options: { isolateAgy?: boolean } = {},
): Promise<NamingPair> {
  const targets = new Map<string, ShapedTarget>();
  for (const spec of targetSpecs) targets.set(spec.name, await startShapedTarget(spec.name, spec.tools));
  // Short prefixes keep the plugin's Unix socket path under the macOS limit.
  const homeA = await mkdtemp(join(tmpdir(), `${prefix}a-`));
  const homeB = await mkdtemp(join(tmpdir(), `${prefix}b-`));
  homes.push(homeA, homeB);
  let isolatedAgy: IsolatedGeminiEnv | undefined;
  if (options.isolateAgy) {
    const agyHome = await mkdtemp(join(tmpdir(), `${prefix}h-`));
    homes.push(agyHome);
    isolatedAgy = prepareIsolatedGeminiHome(agyHome);
  }
  const portA = await reservePort();
  const portB = await reservePort();
  await configure(homeA, portA);
  await configure(homeB, portB);
  await beforeStartA?.(homeA);
  await startDaemon(homeA, portA, isolatedAgy?.env);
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
  return { homeA, ...(isolatedAgy ? { agyRoot: isolatedAgy.agyRoot } : {}), a, peerId: b.serverId, daemonPid, targets };
}

// The stored server name for one target, found by its proxy file, so it works for any plugin release.
export function storedServerFor(stored: StoredAgentConfig, home: string, key: string): string | undefined {
  const proxyPath = resolve(home, "plugin-data", "cross-daemon", targetProxyFileName(key));
  return Object.entries(stored.mcpServers ?? {}).find(([, server]) => server.args?.[0] === proxyPath)?.[0];
}

export async function pluginLogLines(home: string, spec: DaemonRuntimeSpec = runtimeSpecA): Promise<string[]> {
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
export function storedSettingsVersion(home: string): string {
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

export function listDir(path: string): Set<string> {
  return existsSync(path) ? new Set(readdirSync(path)) : new Set();
}

// Lines agy logged, since `since`, about invalid tools of the given server.
export function agyInvalidToolLines(agyRoot: string, sinceMs: number, serverName: string): string[] {
  const logDir = join(agyRoot, "log");
  return [...listDir(logDir)]
    .map((name) => join(logDir, name))
    .filter((path) => statSync(path).isFile() && statSync(path).mtimeMs >= sinceMs)
    .flatMap((path) => readFileSync(path, "utf8").split("\n"))
    .filter((line) => line.includes(AGY_INVALID_TOOL) && line.includes(`mcp_${serverName}_`));
}

// Remove only the relay cache directories agy wrote for this run's servers; report every new one.
export function cleanAgyCache(agyRoot: string, before: Set<string>, serverNames: string[]): void {
  const mcpDir = join(agyRoot, "mcp");
  const created = [...listDir(mcpDir)].filter((name) => !before.has(name));
  const removed = created.filter((name) => serverNames.includes(name) && /^relay-[A-Za-z0-9_-]+$/.test(name));
  for (const name of removed) rmSync(join(mcpDir, name), { recursive: true, force: true });
  console.log(`REAL_NAMING_AGY_CACHE created=${JSON.stringify(created)} removed=${JSON.stringify(removed)}`);
}

export async function startCrossPair(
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

export async function expectInvokeFailure(peer: { serverId: string; url: string }, method: string, input: unknown): Promise<string> {
  try {
    await invokePlugin(peer, method, input);
    throw new Error(`expected ${method} to fail`);
  } catch (error) {
    return error instanceof Error ? `${error.message} ${JSON.stringify(error)}` : String(error);
  }
}
