import { execFile as execFileCallback, spawn, type ChildProcess } from "node:child_process";
import { createRequire } from "node:module";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { promisify } from "node:util";
import { resolve } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { DaemonClient, type DaemonClientConfig } from "@getpaseo/client/internal/daemon-client";
import type { WebSocketFactory } from "@getpaseo/client/internal/daemon-client-transport-types";
import { parseConnectionOfferFromUrl } from "@getpaseo/protocol/connection-offer";
import { buildRelayWebSocketUrl } from "@getpaseo/protocol/daemon-endpoints";
import type { Peer } from "../shared/cross-daemon.shared";

const execFile = promisify(execFileCallback);
const enabled = process.env.PASEO_REAL_DAEMON === "1";
const homes: string[] = [];
const daemons: ChildProcess[] = [];
const testRequire = createRequire(import.meta.url);
type NodeWebSocket = new (url: string, protocols?: string | string[], options?: { headers?: Record<string, string> }) => ReturnType<WebSocketFactory>;
const webSocketFactory: WebSocketFactory = (url, options) => {
  const WebSocket = testRequire("ws") as NodeWebSocket;
  return new WebSocket(url, options?.protocols, { headers: options?.headers });
};

async function paseo(args: string[], timeout = 15_000): Promise<string> {
  const env = { ...process.env };
  delete env.VITEST;
  delete env.VITEST_WORKER_ID;
  delete env.PASEO_CLI;
  delete env.PASEO_HOME;
  delete env.PASEO_AGENT_CWD;
  delete env.PASEO_AGENT_ID;
  delete env.PASEO_WORKSPACE_ID;
  const result = await execFile("paseo", args, { env, maxBuffer: 4 * 1024 * 1024, timeout, killSignal: "SIGKILL" });
  return result.stdout;
}

async function configure(home: string, port: number): Promise<void> {
  await paseo(["daemon", "config", "set", "daemon.listen", `127.0.0.1:${port}`, "--home", home]);
  await paseo(["daemon", "config", "set", "daemon.relay.enabled", "true", "--home", home]);
  await paseo(["daemon", "config", "set", "pluginsEnabled", "true", "--home", home]);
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

async function startDaemon(home: string, port: number): Promise<void> {
  const env: NodeJS.ProcessEnv = { ...process.env, PASEO_CROSS_DAEMON_TEST_ECHO: "1" };
  delete env.VITEST;
  delete env.VITEST_WORKER_ID;
  delete env.PASEO_CLI;
  delete env.PASEO_HOME;
  delete env.PASEO_AGENT_CWD;
  delete env.PASEO_AGENT_ID;
  delete env.PASEO_WORKSPACE_ID;
  const child = spawn("paseo", ["daemon", "run", "--home", home], {
    env,
    stdio: "ignore",
  });
  daemons.push(child);
  await waitFor(
    async () => JSON.parse(await paseo(["daemon", "status", "--home", home, "--json"])) as { listen?: string },
    (status) => status.listen === `127.0.0.1:${port}`,
    `daemon ${port}`,
  );
}

async function installCrossDaemon(home: string): Promise<void> {
  const source = resolve(import.meta.dirname, "..");
  await paseo(["plugin", "install", source, "--home", home, "--json"], 60_000);
  await waitFor(
    async () => JSON.parse(await paseo(["plugin", "ls", "cross-daemon", "--home", home, "--json"])) as Array<{ status?: string }>,
    (plugins) => plugins[0]?.status === "running",
    `cross-daemon plugin in ${home}`,
  );
}

async function pairing(home: string): Promise<{ serverId: string; url: string }> {
  const status = JSON.parse(await paseo(["daemon", "status", "--home", home, "--json"])) as { serverId: string };
  const offer = JSON.parse(await paseo(["daemon", "pair", "--relay", "--home", home, "--json"])) as { url: string };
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

afterEach(async () => {
  const children = daemons.splice(0);
  for (const child of children) child.kill("SIGTERM");
  await new Promise((resolvePromise) => setTimeout(resolvePromise, 1_000));
  for (const child of children) child.kill("SIGKILL");
  for (const home of homes.splice(0)) {
    await paseo(["daemon", "stop", "--home", home], 10_000).catch(() => {});
    await rm(home, { recursive: true, force: true });
  }
});

describe("real isolated-daemon relay carrier", () => {
  it.skipIf(!enabled)("round-trips A -> paired B -> A through DaemonClient.invokePluginRpc", async () => {
    const homeA = await mkdtemp(`${tmpdir()}/paseo-carrier-a-`);
    const homeB = await mkdtemp(`${tmpdir()}/paseo-carrier-b-`);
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
    console.log(`REAL_DAEMON_CARRIER_SUMMARY PASS A(${a.serverId})->B(${b.serverId})->A; exitCode=0`);
  }, 120_000);
});
