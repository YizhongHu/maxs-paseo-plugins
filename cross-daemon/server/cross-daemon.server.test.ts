import { randomBytes, randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync, statSync, writeFileSync, mkdirSync } from "node:fs";
import { createConnection } from "node:net";
import { join } from "node:path";
import type { PluginServerContext, PluginSettingsState } from "@getpaseo/plugin/server";
import { settingsRpc } from "@getpaseo/plugin";
import type { PaseoApi } from "@getpaseo/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type CrossDaemonSettings, crossDaemonSettings, type Peer } from "../shared/cross-daemon.shared";
import {
  CROSS_DAEMON_PLUGIN_VERSION,
  RELAY_CARRIER_HELLO_OPERATION,
  RELAY_CARRIER_MAX_RESPONSE_BYTES,
  RELAY_CARRIER_PROTOCOL_RANGE,
  RELAY_CARRIER_PROTOCOL_VERSION,
  RELAY_COMPATIBILITY,
  relayCarrierHelloRequestSchema,
  type RelayCompatibility,
} from "../shared/relay-carrier.shared";
import { TARGET_REGISTRY_MAX_RESPONSE_BYTES, targetRegistrationConfigSchema, type TargetRegistrationConfig } from "../shared/target-registry.shared";
import { registerCrossDaemon } from "./cross-daemon.server";
import {
  createHostDaemonClient,
  createRelayCarrier,
  createRelayCompatibilityCache,
  handleRelayCarrierRequest,
  RelayCarrierError,
  selfTestPeer,
  type RelayCarrierClientFactory,
  type RelayCarrierHandler,
  type RelayCarrierHostProbe,
} from "./relay-carrier.server";
import { makeTempDir } from "./temp-dir.test-support";
import { createPasswordSealer } from "./password-sealer.server";
import { createTargetHeaderStore } from "./target-header-store.server";
import { TARGET_CONFIG_FILE, TARGET_CONFIG_VERSION } from "./target-config-file.server";
import { writePrivateJson } from "./private-json.server";
import { createRemoteTargetClient, createTargetExecutor, createTargetRegistry, targetManifestVersion, type RemoteTargetClient, type TargetExecutor, type TargetRegistry } from "./target-registry.server";
import { readRemoteTargetManifests, remoteTargetKey, remoteTargetManifestsPath } from "./remote-target-manifests.server";
import { readRelayStatus, relayStatusPath, writeRelayStatus } from "./relay-status.server";
import { REMOTE_TARGET_DISCOVERY_BACKOFF_MS, REMOTE_TARGET_DISCOVERY_BUDGET_MS } from "./cross-daemon.server";
import { targetProxyFileName } from "./tool-proxy.server";
import { relayServerName } from "./relay-server-name.server";
import { prepareIsolatedGeminiHome } from "./relay-carrier.real-daemon.test-support";

const relayName = (peer: string, target: string) => relayServerName(remoteTargetKey(peer, target), target);

const tower: Peer = { serverId: "srv_tower", name: "tower", link: "https://app.paseo.sh/#offer=dG93ZXI" };
const mac: Peer = { serverId: "srv_mac", name: "mac", link: "https://app.paseo.sh/#offer=bWFj" };
const brs: Peer = { serverId: "srv_brs", name: "brs", link: "https://app.paseo.sh/#offer=YnJz" };
const relayPeer: Peer = { serverId: "peer-1", name: "isolated-peer", link: "https://relay.test/peer", password: "test-only-password" };
const testDaemonKey = randomBytes(32);

type State = PluginSettingsState<typeof crossDaemonSettings.schema>;
const ready = (values: Partial<CrossDaemonSettings>, revision = "r1"): Extract<State, { status: "ready" }> => ({
  status: "ready",
  revision,
  values: crossDaemonSettings.schema.parse(values),
});
const on = ready({ enabled: true });
const off = ready({ enabled: false }, "r2");
const invalid: State = { status: "invalid", revision: "r3", error: "schema version 9 is newer" };
type RelayTestOptions = {
  daemonVersion?: string | null;
  pluginVersion?: string;
  compatibility?: RelayCompatibility;
  hostProbe?: RelayCarrierHostProbe;
  clientFactory?: RelayCarrierClientFactory;
  helloCacheTtlMs?: number;
  relayHandler?: RelayCarrierHandler;
  remoteTargetClient?: RemoteTargetClient;
  notifications?: { send: (input: { title: string; body: string; key?: string }) => unknown };
  /** Replaces the daemon config read seen by the agent.create hook only. */
  agentCreateConfig?: () => Promise<{ config: Record<string, unknown> }>;
  relayServerNameDigest?: (key: string) => string;
};
// The `agents.providers` shape a Paseo 0.19.1 daemon returns: antigravity is a built-in plugin provider with no `extends`.
const realProviders = {
  antigravity: { enabled: true },
  "claude-c3e7b5a52dde": { extends: "claude", label: "Claude (account)", description: "Claude account", env: {} },
  "codex-fcf50c3caa72": { extends: "codex", label: "Codex (account)", description: "Codex account", env: {} },
  deepagents: { extends: "acp", command: ["deepagents", "--acp"], enabled: false },
};

function startPlugin(
  initial: State,
  stored: Peer[] = [],
  stateDirOverride?: Promise<string>,
  relayEnabled = true,
  daemonSecretKey: Uint8Array = testDaemonKey,
  targetExecutor?: TargetExecutor,
  register = registerCrossDaemon,
  relayOptions: RelayTestOptions = {},
  targetRegistry?: TargetRegistry,
  prepareState?: (stateDir: string) => void,
) {
  const stateDir = join(makeTempDir("cd-"), "cross-daemon");
  mkdirSync(stateDir, { recursive: true });
  writeFileSync(join(stateDir, "peers.json"), JSON.stringify(stored));
  prepareState?.(stateDir);
  let state = initial;
  const listeners = new Set<(next: State) => void>();
  const handlers = new Map<string, (input: unknown) => unknown>();
  const hooks = new Map<string, (input: { request: unknown }, context?: unknown) => unknown>();
  const context = { paseo: { config: { get: async () => ({ config: {
    relay: { enabled: relayEnabled },
    providers: realProviders,
  } }) } } as unknown as PaseoApi };
  const agentCreateContext = relayOptions.agentCreateConfig
    ? { paseo: { config: { get: relayOptions.agentCreateConfig } } as unknown as PaseoApi }
    : context;
  const server = {
    registerSettings: () => {
      const contracts = settingsRpc(crossDaemonSettings.id);
      handlers.set(contracts.read.name, async () => state);
      handlers.set(contracts.write.name, async (input: unknown) => {
        const parsed = contracts.write.input.parse(input);
        if (parsed.revision !== state.revision) return { status: "conflict", error: "settings changed" };
        const next = ready(parsed.values as Partial<CrossDaemonSettings>, "settings-written");
        state = next;
        await Promise.all([...listeners].map((listener) => listener(next)));
        return { status: "saved", revision: next.revision, values: next.values };
      });
      handlers.set(contracts.reset.name, async (input: unknown) => {
        const parsed = contracts.reset.input.parse(input);
        if (parsed.revision !== state.revision) return { status: "conflict", error: "settings changed" };
        const next = ready({}, "settings-reset");
        state = next;
        await Promise.all([...listeners].map((listener) => listener(next)));
        return { status: "saved", revision: next.revision, values: next.values };
      });
      return {
        read: async () => state,
        subscribe: (listener: (next: State) => void) => {
          listeners.add(listener);
          return () => listeners.delete(listener);
        },
      };
    },
    handle: (contract: { name: string }, handler: (input: unknown, ctx: unknown) => unknown) =>
      handlers.set(contract.name, (input) => handler(input, context)),
    registerProvider: () => {},
    on: () => () => {},
    before: (name: string, hook: (input: { request: unknown }) => unknown) => hooks.set(name, hook),
    ...(relayOptions.notifications ? { notifications: relayOptions.notifications } : {}),
  } as unknown as PluginServerContext;
  const reachedPeers: Peer[] = [];
  const dispose = register(server, { readOwnPeer: async (relayOn: boolean) => (relayOn ? tower : null), stateDir: stateDirOverride ?? Promise.resolve(stateDir),
    daemonSecretKey: Promise.resolve(daemonSecretKey),
    cli: {
      run: async (peer: Peer) => {
        reachedPeers.push(peer);
        return "[]";
      },
      runLocal: async () => "[]",
    },
    ownDaemon: async () => ({
      name: "tower",
      serverId: "srv_tower",
      version: ("daemonVersion" in relayOptions ? relayOptions.daemonVersion : "0.19.1") ?? undefined,
    }),
    ...(targetExecutor ? { targetExecutor } : {}),
    relayHandler: relayOptions.relayHandler,
    remoteTargetClient: relayOptions.remoteTargetClient,
    pluginVersion: relayOptions.pluginVersion,
    compatibility: relayOptions.compatibility,
    hostProbe: relayOptions.hostProbe,
    clientFactory: relayOptions.clientFactory,
    helloCacheTtlMs: relayOptions.helloCacheTtlMs,
    relayServerNameDigest: relayOptions.relayServerNameDigest,
    ...(targetRegistry ? { targetRegistry } : {}),
  });
  stops.push(async () => {
    await dispose().catch(() => {});
  });
  return {
    storedPeers: () => JSON.parse(readFileSync(join(stateDir, "peers.json"), "utf8")),
    call: async (name: string, input: unknown = {}) => handlers.get(name)!(input),
    hasRpc: (name: string) => handlers.has(name),
    linkGivenTo: async (serverId: string) => {
      const { grants } = (await handlers.get("cross-daemon.grant-access")!({ to: [serverId] })) as { grants: { to: string; peer: Peer }[] };
      return grants.find((grant) => grant.to === serverId)?.peer ?? null;
    },
    switchTo: async (next: State) => {
      state = next;
      await Promise.all([...listeners].map((listener) => listener(next)));
    },
    settle: () => new Promise((resolve) => setTimeout(resolve, 10)),
    createAgent: async (config: object) => hooks.get("agent.create")!({ request: { config } }, agentCreateContext),
    callTool: async (name: string, args: object) => callTool(join(await (stateDirOverride ?? Promise.resolve(stateDir)), "tools.sock"), name, args),
    callTarget: async (target: string, name: string, args: object, expectedManifest?: string) => callSocket(join(await (stateDirOverride ?? Promise.resolve(stateDir)), "tools.sock"), {
      type: "target-call", target, name, arguments: args, ...(expectedManifest ? { expectedManifest } : {}), callerAgentId: null,
    }),
    reachedServerIds: () => reachedPeers.map((peer) => peer.serverId),
    passwordUsedFor: async (daemon: string) => {
      await callTool(join(await (stateDirOverride ?? Promise.resolve(stateDir)), "tools.sock"), "list_workspaces", { daemon });
      return reachedPeers.at(-1)?.password;
    },
    stateDir,
  };
}

async function callTool(socketPath: string, name: string, args: object): Promise<unknown> {
  return callSocket(socketPath, { type: "call", name, arguments: args, callerAgentId: null });
}

async function callSocket(socketPath: string, payload: object): Promise<unknown> {
  const reply = await new Promise<string>((resolve, reject) => {
    let body = "";
    const socket = createConnection(socketPath);
    socket.setEncoding("utf8");
    socket.on("data", (chunk) => (body += chunk));
    socket.on("end", () => resolve(body));
    socket.on("error", reject);
    socket.end(JSON.stringify(payload));
  });
  return JSON.parse(reply);
}

const stops: (() => Promise<void>)[] = [];
afterEach(async () => {
  await Promise.all(stops.splice(0).map((stop) => stop()));
});

describe("cross-daemon switch", () => {
  it("keeps existing tools registered independently of the carrier adapter", async () => {
    const plugin = startPlugin(on);
    await plugin.settle();
    await expect(plugin.callTool("list_workspaces", { daemon: "mac" })).resolves.toBeDefined();
  });

  it("clears peers left from before a restart when the daemon starts switched off", async () => {
    const plugin = startPlugin(off, [mac]);
    await plugin.settle();
    expect(plugin.storedPeers()).toEqual([]);
  });

  it("treats unreadable settings as switched off: clears peers and gives no link", async () => {
    const plugin = startPlugin(invalid, [mac]);
    await plugin.settle();
    expect(plugin.storedPeers()).toEqual([]);
    expect(await plugin.linkGivenTo("srv_mac")).toBeNull();
  });

  it("keeps peers across a restart while switched on", async () => {
    const plugin = startPlugin(on, [mac]);
    await plugin.settle();
    expect(plugin.storedPeers()).toEqual([mac]);
  });

  it("clears peers the moment the daemon is switched off", async () => {
    const plugin = startPlugin(on, [mac]);
    await plugin.switchTo(off);
    await plugin.settle();
    expect(plugin.storedPeers()).toEqual([]);
  });

  it("shares this daemon's link only while switched on", async () => {
    const plugin = startPlugin(on);
    await expect(plugin.call("cross-daemon.describe")).resolves.toEqual({ serverId: "srv_tower", switchedOn: true, passwordSet: false });
    await expect(plugin.call("cross-daemon.grant-access", { to: ["srv_mac", "srv_brs"] })).resolves.toEqual({
      grants: [
        { to: "srv_mac", peer: tower },
        { to: "srv_brs", peer: tower },
      ],
    });
    await plugin.switchTo(off);
    await expect(plugin.call("cross-daemon.describe")).resolves.toEqual({ serverId: "srv_tower", switchedOn: false, passwordSet: false });
    await expect(plugin.call("cross-daemon.grant-access", { to: ["srv_mac"] })).resolves.toEqual({ grants: [] });
  });

  it("stores the other daemons it is given while switched on, but never itself", async () => {
    const plugin = startPlugin(on);
    await expect(
      plugin.call("cross-daemon.set-peers", { peers: [tower, mac], answeredServerIds: ["srv_tower", "srv_mac"] }),
    ).resolves.toEqual({ stored: 1 });
    expect(plugin.storedPeers()).toEqual([mac]);
  });

  it("keeps a stored peer that did not answer this sync, such as a sleeping Mac", async () => {
    const plugin = startPlugin(on, [mac]);
    await plugin.call("cross-daemon.set-peers", { peers: [], answeredServerIds: ["srv_tower"] });
    expect(plugin.storedPeers()).toEqual([mac]);
  });

  it("drops a stored peer that answered switched off", async () => {
    const plugin = startPlugin(on, [mac]);
    await plugin.call("cross-daemon.set-peers", { peers: [], answeredServerIds: ["srv_tower", "srv_mac"] });
    expect(plugin.storedPeers()).toEqual([]);
  });

  it("replaces a stored peer's link with the one it just gave", async () => {
    const renewed = { ...mac, link: "https://app.paseo.sh/#offer=bmV3" };
    const plugin = startPlugin(on, [mac]);
    await plugin.call("cross-daemon.set-peers", { peers: [renewed], answeredServerIds: ["srv_mac"] });
    expect(plugin.storedPeers()).toEqual([renewed]);
  });

  it("lists its peers by name and server ID, never by link", async () => {
    const plugin = startPlugin(on, [mac]);
    await expect(plugin.call("cross-daemon.list-peers")).resolves.toEqual({ peers: [{ serverId: "srv_mac", name: "mac", password: "none" }] });
  });

  it("still reports its server ID when its relay is off, so the app can match it to a host", async () => {
    const plugin = startPlugin(on, [], undefined, false);
    await expect(plugin.call("cross-daemon.describe")).resolves.toEqual({ serverId: "srv_tower", switchedOn: true, passwordSet: false });
    expect(await plugin.linkGivenTo("srv_mac")).toBeNull();
  });

  it("stores no peers while switched off", async () => {
    const plugin = startPlugin(off);
    await expect(plugin.call("cross-daemon.set-peers", { peers: [mac], answeredServerIds: ["srv_mac"] })).resolves.toEqual({ stored: 0 });
    expect(plugin.storedPeers()).toEqual([]);
  });
});

describe("per-peer access", () => {
  const onlyMac = ready({ enabled: true, defaultPeerAccess: "blocked", peerAccess: { srv_mac: { inbound: true, outbound: true } } });

  it("gives its link and password only to peers it lets reach it", async () => {
    const plugin = startPlugin(onlyMac);
    await plugin.call("cross-daemon.set-own-password", { password: "tower-password" });
    await expect(plugin.call("cross-daemon.grant-access", { to: ["srv_mac", "srv_brs"] })).resolves.toEqual({
      grants: [{ to: "srv_mac", peer: { ...tower, password: "tower-password" } }],
    });
  });

  it("gives one grant per daemon asked for, and none to itself", async () => {
    const plugin = startPlugin(on);
    await expect(plugin.call("cross-daemon.grant-access", { to: ["srv_mac", "srv_mac", "srv_tower"] })).resolves.toEqual({
      grants: [{ to: "srv_mac", peer: tower }],
    });
  });

  it("gives its link to a peer it may not reach, when that peer may reach it", async () => {
    const plugin = startPlugin(ready({ enabled: true, peerAccess: { srv_brs: { inbound: true, outbound: false } } }));
    expect(await plugin.linkGivenTo("srv_brs")).toEqual(tower);
  });

  it("refuses to store a peer it may not reach, even when that peer gives its link", async () => {
    const plugin = startPlugin(onlyMac);
    await expect(plugin.call("cross-daemon.set-peers", { peers: [mac, brs], answeredServerIds: ["srv_mac", "srv_brs"] })).resolves.toEqual({
      stored: 1,
    });
    expect(plugin.storedPeers()).toEqual([mac]);
  });

  it("drops a blocked peer kept from an earlier sync, even when it did not answer this one", async () => {
    const plugin = startPlugin(onlyMac, [mac, brs]);
    await plugin.call("cross-daemon.set-peers", { peers: [], answeredServerIds: [] });
    expect(plugin.storedPeers()).toEqual([mac]);
  });

  it("drops a peer at once when it is blocked, and its tools then refuse that peer", async () => {
    const plugin = startPlugin(on, [mac, brs]);
    await plugin.settle();
    await plugin.switchTo(ready({ enabled: true, peerAccess: { srv_brs: { inbound: true, outbound: false } } }, "r4"));
    await plugin.settle();
    expect(plugin.storedPeers()).toEqual([mac]);
    await expect(plugin.callTool("list_workspaces", { daemon: "brs" })).resolves.toMatchObject({ isError: true });
    expect(plugin.reachedServerIds()).not.toContain("srv_brs");
  });

  it("drops a peer it may not reach at start, as settings saved while it was stopped say", async () => {
    const plugin = startPlugin(onlyMac, [mac, brs]);
    await plugin.settle();
    expect(plugin.storedPeers()).toEqual([mac]);
  });
});

describe("this daemon's password", () => {
  it("gives its password to its peers with its link, so they can reach it over the relay", async () => {
    const plugin = startPlugin(on);
    await expect(plugin.call("cross-daemon.set-own-password", { password: "tower-password" })).resolves.toEqual({ passwordSet: true });
    await expect(plugin.call("cross-daemon.describe")).resolves.toEqual({ serverId: "srv_tower", switchedOn: true, passwordSet: true });
    expect(await plugin.linkGivenTo("srv_mac")).toEqual({ ...tower, password: "tower-password" });
  });

  it("shares no password while switched off", async () => {
    const plugin = startPlugin(off);
    await plugin.call("cross-daemon.set-own-password", { password: "tower-password" });
    await expect(plugin.call("cross-daemon.describe")).resolves.toEqual({ serverId: "srv_tower", switchedOn: false, passwordSet: true });
    expect(await plugin.linkGivenTo("srv_mac")).toBeNull();
  });

  it("keeps the password across a restart, in an owner-only file", async () => {
    const plugin = startPlugin(on);
    await plugin.call("cross-daemon.set-own-password", { password: "tower-password" });
    const restarted = startPlugin(on, [], Promise.resolve(plugin.stateDir));
    expect(await restarted.linkGivenTo("srv_mac")).toMatchObject({ password: "tower-password" });
    expect(statSync(join(plugin.stateDir, "own-password.json")).mode & 0o777).toBe(0o600);
  });

  it("stops sharing the password once it is cleared", async () => {
    const plugin = startPlugin(on);
    await plugin.call("cross-daemon.set-own-password", { password: "tower-password" });
    await expect(plugin.call("cross-daemon.set-own-password", { password: null })).resolves.toEqual({ passwordSet: false });
    await expect(plugin.call("cross-daemon.describe")).resolves.toEqual({ serverId: "srv_tower", switchedOn: true, passwordSet: false });
    expect(await plugin.linkGivenTo("srv_mac")).toEqual(tower);
  });

  it("stores a peer's password with it but never lists it", async () => {
    const plugin = startPlugin(on);
    const protectedMac = { ...mac, password: "mac-password" };
    await plugin.call("cross-daemon.set-peers", { peers: [protectedMac], answeredServerIds: ["srv_mac"] });
    expect(plugin.storedPeers()).toEqual([{ ...mac, sealedPassword: expect.any(Object) }]);
    expect(await plugin.passwordUsedFor("mac")).toBe("mac-password");
    await expect(plugin.call("cross-daemon.list-peers")).resolves.toEqual({ peers: [{ serverId: "srv_mac", name: "mac", password: "announced" }] });
  });
});

describe("a peer's password set on this daemon", () => {
  it("survives a sync that brings that peer without a password", async () => {
    const plugin = startPlugin(on, [mac]);
    await plugin.settle();
    await expect(plugin.call("cross-daemon.set-peer-password", { serverId: "srv_mac", password: "typed-mac-password" })).resolves.toEqual({
      passwordSet: true,
    });
    await plugin.call("cross-daemon.set-peers", { peers: [mac], answeredServerIds: ["srv_mac"] });
    expect(plugin.storedPeers()).toEqual([mac]);
    expect(await plugin.passwordUsedFor("mac")).toBe("typed-mac-password");
  });

  it("gives way to the password the peer announces itself, which its owner keeps current", async () => {
    const plugin = startPlugin(on, [mac]);
    await plugin.settle();
    await plugin.call("cross-daemon.set-peer-password", { serverId: "srv_mac", password: "typed-mac-password" });
    await plugin.call("cross-daemon.set-peers", { peers: [{ ...mac, password: "announced-mac-password" }], answeredServerIds: ["srv_mac"] });
    expect(await plugin.passwordUsedFor("mac")).toBe("announced-mac-password");
  });

  it("is kept out of peers.json, across a restart, in an owner-only file", async () => {
    const plugin = startPlugin(on, [mac]);
    await plugin.settle();
    await plugin.call("cross-daemon.set-peer-password", { serverId: "srv_mac", password: "typed-mac-password" });
    expect(plugin.storedPeers()).toEqual([mac]);
    const restarted = startPlugin(on, [mac], Promise.resolve(plugin.stateDir));
    await restarted.settle();
    expect(await restarted.passwordUsedFor("mac")).toBe("typed-mac-password");
    expect(statSync(join(plugin.stateDir, "peer-passwords.json")).mode & 0o777).toBe(0o600);
  });

  it("is forgotten when cleared", async () => {
    const plugin = startPlugin(on, [mac]);
    await plugin.settle();
    await plugin.call("cross-daemon.set-peer-password", { serverId: "srv_mac", password: "typed-mac-password" });
    await expect(plugin.call("cross-daemon.set-peer-password", { serverId: "srv_mac", password: null })).resolves.toEqual({ passwordSet: false });
    expect(await plugin.passwordUsedFor("mac")).toBeUndefined();
  });

  it("is listed only as where the peer's password comes from, never as the password", async () => {
    const plugin = startPlugin(on, [mac, { ...tower, serverId: "srv_brs", name: "brs", password: "announced" }]);
    await plugin.settle();
    await plugin.call("cross-daemon.set-peer-password", { serverId: "srv_mac", password: "typed-mac-password" });
    await expect(plugin.call("cross-daemon.list-peers")).resolves.toEqual({
      peers: [
        { serverId: "srv_mac", name: "mac", password: "set-here" },
        { serverId: "srv_brs", name: "brs", password: "announced" },
      ],
    });
  });
});

function filesIn(dir: string): string {
  return readdirSync(dir)
    .filter((name) => statSync(join(dir, name)).isFile())
    .map((name) => readFileSync(join(dir, name), "utf8"))
    .join("\n");
}

async function storeAllThreePasswords(plugin: ReturnType<typeof startPlugin>) {
  await plugin.settle();
  await plugin.call("cross-daemon.set-own-password", { password: "fake-tower-password" });
  await plugin.call("cross-daemon.set-peer-password", { serverId: "srv_mac", password: "fake-typed-mac-password" });
  await plugin.call("cross-daemon.set-peers", { peers: [mac, { ...brs, password: "fake-brs-password" }], answeredServerIds: ["srv_mac", "srv_brs"] });
}

describe("passwords at rest", () => {
  it("seals every password it keeps, so none is on disk in plain text", async () => {
    const plugin = startPlugin(on);
    await storeAllThreePasswords(plugin);
    const onDisk = filesIn(plugin.stateDir);
    for (const password of ["fake-tower-password", "fake-typed-mac-password", "fake-brs-password"]) expect(onDisk).not.toContain(password);
    expect(await plugin.linkGivenTo("srv_mac")).toMatchObject({ password: "fake-tower-password" });
    expect(await plugin.passwordUsedFor("mac")).toBe("fake-typed-mac-password");
    expect(await plugin.passwordUsedFor("brs")).toBe("fake-brs-password");
  });

  it("seals the plain password files an older version left, when it starts", async () => {
    const stateDir = join(makeTempDir("cd-"), "cross-daemon");
    mkdirSync(stateDir, { recursive: true });
    writeFileSync(join(stateDir, "own-password.json"), JSON.stringify("fake-tower-password"));
    writeFileSync(join(stateDir, "peer-passwords.json"), JSON.stringify({ srv_mac: "fake-typed-mac-password" }));
    writeFileSync(join(stateDir, "peers.json"), JSON.stringify([mac, { ...brs, password: "fake-brs-password" }]));
    const plugin = startPlugin(on, [], Promise.resolve(stateDir));
    await plugin.settle();
    const onDisk = filesIn(stateDir);
    for (const password of ["fake-tower-password", "fake-typed-mac-password", "fake-brs-password"]) expect(onDisk).not.toContain(password);
    await expect(plugin.call("cross-daemon.describe")).resolves.toMatchObject({ passwordSet: true });
    expect(await plugin.linkGivenTo("srv_mac")).toMatchObject({ password: "fake-tower-password" });
    expect(await plugin.passwordUsedFor("mac")).toBe("fake-typed-mac-password");
    expect(await plugin.passwordUsedFor("brs")).toBe("fake-brs-password");
  });

  it("names each password it can no longer open after Paseo makes a new daemon key, without showing it", async () => {
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    const plugin = startPlugin(on);
    await storeAllThreePasswords(plugin);
    const restarted = startPlugin(on, [], Promise.resolve(plugin.stateDir), true, randomBytes(32));
    await restarted.settle();

    const logged = errors.mock.calls.flat().join("\n");
    expect(logged).toContain("this daemon's own password");
    expect(logged).toContain("Password for mac");
    expect(logged).toContain("brs gives it again at the next sync");
    for (const password of ["fake-tower-password", "fake-typed-mac-password", "fake-brs-password"]) expect(logged).not.toContain(password);
    await expect(restarted.call("cross-daemon.describe")).resolves.toEqual({
      serverId: "srv_tower",
      switchedOn: true,
      passwordSet: false,
      passwordUnreadable: true,
    });
    expect(await restarted.linkGivenTo("srv_mac")).toEqual(tower);
    await expect(restarted.call("cross-daemon.list-peers")).resolves.toEqual({
      peers: [
        { serverId: "srv_mac", name: "mac", password: "unreadable" },
        { serverId: "srv_brs", name: "brs", password: "none" },
      ],
    });
    expect(await restarted.passwordUsedFor("mac")).toBeUndefined();

    await restarted.call("cross-daemon.set-peer-password", { serverId: "srv_mac", password: "fake-new-mac-password" });
    expect(await restarted.passwordUsedFor("mac")).toBe("fake-new-mac-password");
  });

  it("gets a peer's own password back at the next sync after a key change", async () => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    const plugin = startPlugin(on);
    await storeAllThreePasswords(plugin);
    const restarted = startPlugin(on, [], Promise.resolve(plugin.stateDir), true, randomBytes(32));
    await restarted.settle();
    await restarted.call("cross-daemon.set-peers", { peers: [mac, { ...brs, password: "fake-brs-password" }], answeredServerIds: ["srv_mac", "srv_brs"] });
    expect(await restarted.passwordUsedFor("brs")).toBe("fake-brs-password");
  });

  it("keeps one peer's unreadable password while another's is set, and forgets it on request", async () => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    const plugin = startPlugin(on);
    await storeAllThreePasswords(plugin);
    const restarted = startPlugin(on, [], Promise.resolve(plugin.stateDir), true, randomBytes(32));
    await restarted.settle();
    await restarted.call("cross-daemon.set-peer-password", { serverId: "srv_brs", password: "fake-typed-brs-password" });
    await expect(restarted.call("cross-daemon.list-peers")).resolves.toMatchObject({ peers: [{ serverId: "srv_mac", password: "unreadable" }, {}] });
    await restarted.call("cross-daemon.set-peer-password", { serverId: "srv_mac", password: null });
    await expect(restarted.call("cross-daemon.list-peers")).resolves.toMatchObject({ peers: [{ serverId: "srv_mac", password: "none" }, {}] });
  });

  it("reports a damaged sealed password as unreadable instead of failing", async () => {
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    const stateDir = join(makeTempDir("cd-"), "cross-daemon");
    mkdirSync(stateDir, { recursive: true });
    writeFileSync(join(stateDir, "peers.json"), JSON.stringify([mac]));
    writeFileSync(join(stateDir, "peer-passwords.json"), JSON.stringify({ srv_mac: { iv: "AAA=", tag: "AAA=", data: "AAA=" } }));
    const plugin = startPlugin(on, [], Promise.resolve(stateDir));
    await plugin.settle();
    expect(errors.mock.calls.flat().join("\n")).toContain("Password for mac");
    await expect(plugin.call("cross-daemon.list-peers")).resolves.toEqual({ peers: [{ serverId: "srv_mac", name: "mac", password: "unreadable" }] });
  });
});

describe("registered relay carrier handler", () => {
  const request = (overrides: Record<string, unknown> = {}) => ({
    protocolVersion: RELAY_CARRIER_PROTOCOL_VERSION,
    requestId: "00000000-0000-4000-8000-000000000000",
    operation: "echo",
    deadlineMs: 1000,
    mutating: false,
    payload: null,
    ...overrides,
  });

  const startRelayPlugin = (relayHandler: RelayCarrierHandler, register = registerCrossDaemon) => startPlugin(on, [], undefined, true, testDaemonKey, undefined, register, {
    daemonVersion: "0.19.1",
    relayHandler,
  });

  it.each([
    ["below-minimum daemon", { daemonVersion: "0.18.1" }],
    ["unknown daemon", { daemonVersion: null }],
    ["unparseable daemon", { daemonVersion: "not-a-version" }],
    ["host lacking invokePluginRpc", { daemonVersion: "0.19.1", hostProbe: () => ({ missingExport: "invokePluginRpc" }) }],
    ["allow-list unlisted daemon", { daemonVersion: "0.20.2", compatibility: { ...RELAY_COMPATIBILITY, policy: "allow-list" as const, verifiedPaseoVersions: ["0.19.1"] } }],
  ])("fails closed for a registered receiver with a %s", async (_label, options) => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    const handler = vi.fn(async () => "unexpected");
    const plugin = startPlugin(on, [], undefined, true, testDaemonKey, undefined, registerCrossDaemon, {
      ...options,
      relayHandler: handler,
    });
    await expect(plugin.call("cross-daemon.relay", request())).resolves.toMatchObject({
      status: "error",
      error: {
        code: "version-mismatch",
        message: "relay carrier compatibility check failed",
        executionStarted: false,
      },
    });
    expect(handler).not.toHaveBeenCalled();
  });

  it("returns a typed malformed error through the registered RPC handler", async () => {
    const handler = vi.fn(async () => "unexpected");
    const plugin = startRelayPlugin(handler);
    await expect(plugin.call("cross-daemon.relay", { malformed: true })).resolves.toMatchObject({
      status: "error",
      error: { code: "malformed" },
    });
    expect(handler).not.toHaveBeenCalled();
  });

  it("rejects oversized requests before forwarding and oversized responses at the registered handler", async () => {
    const requestHandler = vi.fn(async () => "unexpected");
    const requestPlugin = startRelayPlugin(requestHandler);
    await expect(requestPlugin.call("cross-daemon.relay", request({ payload: "x".repeat(300_000) }))).resolves.toMatchObject({
      status: "error",
      error: { code: "oversize" },
    });
    expect(requestHandler).not.toHaveBeenCalled();

    const responseHandler = vi.fn(async () => "x".repeat(RELAY_CARRIER_MAX_RESPONSE_BYTES + 1));
    const responsePlugin = startRelayPlugin(responseHandler);
    await expect(responsePlugin.call("cross-daemon.relay", request())).resolves.toMatchObject({
      status: "error",
      error: { code: "oversize" },
    });
    expect(responseHandler).toHaveBeenCalledOnce();
  });

  it("fails closed for mismatched and unknown protocol versions through the registered handler", async () => {
    const handler = vi.fn(async () => "unexpected");
    const plugin = startRelayPlugin(handler);
    for (const protocolVersion of [RELAY_CARRIER_PROTOCOL_VERSION + 1, 99]) {
      await expect(plugin.call("cross-daemon.relay", request({ protocolVersion }))).resolves.toMatchObject({
        status: "error",
        error: { code: "version-mismatch" },
      });
    }
    expect(handler).not.toHaveBeenCalled();
  });

  it("returns a typed adapter error while the registered plugin remains usable", async () => {
    const plugin = startPlugin(off);
    const adapter = createHostDaemonClient({ url: relayPeer.link } as never, async () => {
      throw new Error("adapter import failed");
    });
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1",
      clientFactory: { create: () => adapter },
      log: () => {},
    });
    await expect(carrier.call(relayPeer, "echo", null, { deadlineAt: Date.now() + 1000, mutating: false }))
      .rejects.toMatchObject({ name: "RelayCarrierError", code: "unavailable" });
    await expect(plugin.call("cross-daemon.describe")).resolves.toMatchObject({ switchedOn: false });
  });

  it("drops an expired deadline at the registered receiver before invoking the handler", async () => {
    const handler = vi.fn(async () => "unexpected");
    const plugin = startRelayPlugin(handler);
    const clock = vi.spyOn(Date, "now").mockReturnValueOnce(1000).mockReturnValueOnce(1002).mockReturnValue(1002);
    try {
      await expect(plugin.call("cross-daemon.relay", request({ deadlineMs: 1 }))).resolves.toMatchObject({
        status: "error",
        error: { code: "timeout" },
      });
      expect(handler).not.toHaveBeenCalled();
    } finally {
      clock.mockRestore();
    }
  });

  it("returns outcome-unknown after a stalled connect without retrying a mutation", async () => {
    vi.useFakeTimers();
    let handlerCalls = 0;
    let wrapperCalls = 0;
    let resolveHandlerStarted!: () => void;
    let resolveHandlerFinished!: () => void;
    const handlerStarted = new Promise<void>((resolve) => {
      resolveHandlerStarted = resolve;
    });
    const handlerFinished = new Promise<void>((resolve) => {
      resolveHandlerFinished = resolve;
    });
    const receiver = startRelayPlugin(async () => {
      handlerCalls += 1;
      resolveHandlerStarted();
      await handlerFinished;
      return "late";
    });
    const clientFactory: RelayCarrierClientFactory = {
      create: () => ({
        connect: async () => {
          await new Promise<void>((resolve) => setTimeout(resolve, 150));
        },
        close: async () => {},
        getLastServerInfoMessage: () => ({ serverId: relayPeer.serverId, version: "0.19.1", features: { plugins: true } }),
        invokePluginRpc: async (_pluginId, _method, input) => {
          wrapperCalls += 1;
          return receiver.call("cross-daemon.relay", { ...(input as Record<string, unknown>), deadlineMs: 50 });
        },
      }),
    };
    const cache = createRelayCompatibilityCache();
    cache.setPass(JSON.stringify([relayPeer.serverId, "0.19.1", "0.19.1", CROSS_DAEMON_PLUGIN_VERSION, relayPeer.link]), relayPeer.serverId);
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1",
      compatibilityCache: cache,
      timeoutMs: 300,
      clientFactory,
      log: () => {},
    });
    try {
      const call = carrier.call(relayPeer, "write", null, { deadlineAt: Date.now() + 1000, mutating: true });
      const outcome = expect(call).rejects.toMatchObject({ code: "outcome-unknown" });
      await vi.advanceTimersByTimeAsync(150);
      await handlerStarted;
      await vi.advanceTimersByTimeAsync(50);
      await outcome;
      expect({ handlerCalls, wrapperCalls }).toEqual({ handlerCalls: 1, wrapperCalls: 1 });
      resolveHandlerFinished();
      await handlerFinished;
    } finally {
      resolveHandlerFinished();
      vi.useRealTimers();
    }
  });
});

describe("agent tools", () => {
  it("gives every new agent the cross-daemon tool server, reaching this plugin's socket", async () => {
    const plugin = startPlugin(off);
    const created = await plugin.createAgent({ provider: "claude", cwd: "/repo" });
    expect(created).toMatchObject({
      config: {
        mcpServers: {
          "cross-daemon": {
            command: process.execPath,
            args: [join(plugin.stateDir, "tool-proxy.cjs")],
          },
        },
      },
    });
  });

  it("still creates agents, without the tools, when the tool server cannot start", async () => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    const plugin = startPlugin(off, [], Promise.reject(new Error("disk full")));
    const request = { config: { provider: "claude", cwd: "/repo" } };
    await expect(plugin.createAgent(request.config)).resolves.toEqual(request);
  });
});

describe("registered relay target dispatch", () => {
  it("maps a cold-start target deadline abort through the fresh registered RPC handler", async () => {
    vi.resetModules();
    const [{ registerCrossDaemon: freshRegister }, freshTarget] = await Promise.all([
      import("./cross-daemon.server"),
      import("./target-registry.server"),
    ]);
    const tools = [{ name: "echo", inputSchema: { type: "object" } }];
    const registry = freshTarget.createTargetRegistry([{
      name: "local", url: "http://127.0.0.1:43123/mcp", manifest: { version: freshTarget.targetManifestVersion(tools), tools },
      deadlineMs: 200, maxRequestBytes: 4096, maxResponseBytes: 4096, enabled: true, headers: {},
    }]);
    const executor = freshTarget.createTargetExecutor({ registry, fetch: (async (_url: string, init: { body: string; signal: AbortSignal }) => {
      const request = JSON.parse(init.body) as { id?: string; method: string };
      if (request.method === "initialize") {
        return new Promise<Response>((resolve, reject) => {
          const timer = setTimeout(() => resolve(new Response(JSON.stringify({ jsonrpc: "2.0", id: request.id, result: {
            protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "cold", version: "1" },
          } }), { headers: { "content-type": "application/json" } })), 1000);
          init.signal.addEventListener("abort", () => { clearTimeout(timer); reject(Object.assign(new Error("aborted"), { name: "AbortError" })); }, { once: true });
        });
      }
      return new Response(null, { status: 202 });
    }) as never });
    const plugin = startPlugin(on, [], undefined, true, testDaemonKey, executor, freshRegister);
    const reply = await plugin.call("cross-daemon.relay", {
      protocolVersion: 1, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 250, mutating: true,
      payload: { kind: "tools/call", request: { target: "local", name: "echo", arguments: {} } },
    });
    expect(reply).toMatchObject({ status: "error", error: { code: "timeout" } });
  });

  it("passes the registered RPC handler deadline context through to the target executor", async () => {
    const tools = [{ name: "echo", inputSchema: { type: "object" } }];
    const registry = createTargetRegistry([{
      name: "local", url: "http://127.0.0.1:43123/mcp", manifest: { version: targetManifestVersion(tools), tools },
      deadlineMs: 500, maxRequestBytes: 4096, maxResponseBytes: 4096, enabled: true, headers: {},
    }]);
    let writes = 0;
    const executor = createTargetExecutor({ registry, fetch: (async (_url: string, init: { body: string; signal: AbortSignal }) => {
      const request = JSON.parse(init.body) as { id?: string; method: string };
      const reply = (result: unknown) => new Response(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }), { headers: { "content-type": "application/json", "mcp-session-id": "registered" } });
      if (request.method === "initialize") return reply({ protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "registered", version: "1" } });
      if (request.method === "notifications/initialized") return new Response(null, { status: 202 });
      if (request.method === "tools/list") {
        return new Promise<Response>((resolve, reject) => {
          const timer = setTimeout(() => resolve(reply({ tools })), 60);
          init.signal.addEventListener("abort", () => { clearTimeout(timer); reject(Object.assign(new Error("aborted"), { name: "AbortError" })); }, { once: true });
        });
      }
      writes += 1;
      return reply({ content: [] });
    }) as never });
    let receivedContext: { deadlineAt: number; signal: AbortSignal } | undefined;
    const targetExecutor: TargetExecutor = {
      discover: executor.discover,
      execute: (request, context) => { receivedContext = context; return executor.execute(request, context); },
    };
    const plugin = startPlugin(on, [], undefined, true, testDaemonKey, targetExecutor);
    const reply = await plugin.call("cross-daemon.relay", {
      protocolVersion: 1, requestId: randomUUID(), operation: "mcp.tools/call", deadlineMs: 20, mutating: true,
      payload: { kind: "tools/call", request: { target: "local", name: "echo", arguments: {} } },
    });
    await new Promise((resolve) => setTimeout(resolve, 90));
    expect(reply).toMatchObject({ status: "error", error: { code: "timeout", executionStarted: false } });
    expect(receivedContext?.signal).toBeDefined();
    expect(writes).toBe(0);
  });
});

describe("registered target configuration through the production RPC entrypoint", () => {
  const configTools = [{ name: "echo", inputSchema: { type: "object" } }];
  const configManifest = targetManifestVersion(configTools);
  const configTarget = (overrides: Partial<TargetRegistrationConfig> = {}): TargetRegistrationConfig => targetRegistrationConfigSchema.parse({
    name: "example-target",
    url: "http://127.0.0.1:43123/mcp",
    deadlineMs: 500,
    maxRequestBytes: 4096,
    manifest: { version: configManifest, tools: configTools },
    enabled: false,
    headerRefs: {},
    ...overrides,
  });
  const relayRequest = (operation: string, payload: unknown, mutating = false) => ({
    protocolVersion: 1,
    requestId: randomUUID(),
    operation,
    deadlineMs: 1000,
    mutating,
    payload,
  });

  function configuredPlugin(target: TargetRegistrationConfig, responseTools = configTools, responseText = "", beforeRequest?: (method: string) => void | Promise<void>, headerMode: "valid" | "missing" | "removed" | "wrong-key" = "valid") {
    const registry = createTargetRegistry([{
      name: target.name, url: target.url, manifest: target.manifest ?? { version: configManifest, tools: configTools },
      deadlineMs: target.deadlineMs, maxRequestBytes: target.maxRequestBytes, maxResponseBytes: target.maxResponseBytes, enabled: true, headers: {},
    }]);
    const seenHeaders: Record<string, string>[] = [];
    const seenRequests: { url: string; method: string; headers: Record<string, string> }[] = [];
    const executor = createTargetExecutor({ registry, fetch: (async (url: string, init: { body: string; headers: Record<string, string> }) => {
      const request = JSON.parse(init.body) as { id?: string; method: string };
      await beforeRequest?.(request.method);
      seenHeaders.push(init.headers);
      seenRequests.push({ url, method: request.method, headers: init.headers });
      const reply = (result: unknown) => new Response(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }), { headers: { "content-type": "application/json", "mcp-session-id": "configured" } });
      if (request.method === "initialize") return reply({ protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "configured", version: "1" } });
      if (request.method === "notifications/initialized") return new Response(null, { status: 202 });
      if (request.method === "tools/list") return reply({ tools: responseTools });
      return reply({ content: responseText ? [{ type: "text", text: responseText }] : [] });
    }) as never });
    const plugin = startPlugin(ready({ enabled: true }), [], undefined, true, testDaemonKey, executor, registerCrossDaemon, {}, registry, (stateDir) => {
      writePrivateJson(join(stateDir, TARGET_CONFIG_FILE), { version: TARGET_CONFIG_VERSION, targets: [target] });
      for (const [header, reference] of Object.entries(target.headerRefs)) {
        if (headerMode === "valid") createTargetHeaderStore(stateDir, createPasswordSealer(testDaemonKey)).write(target.name, reference, `SYNTHETIC_SECRET_CANARY-${header}`);
        if (headerMode === "removed") {
          const store = createTargetHeaderStore(stateDir, createPasswordSealer(testDaemonKey));
          store.write(target.name, reference, `SYNTHETIC_SECRET_CANARY-${header}`);
          store.write(target.name, reference, null);
        }
        if (headerMode === "wrong-key") createTargetHeaderStore(stateDir, createPasswordSealer(randomBytes(32))).write(target.name, reference, `SYNTHETIC_SECRET_CANARY-${header}`);
      }
    });
    const setTarget = (next: TargetRegistrationConfig) => writePrivateJson(join(plugin.stateDir, TARGET_CONFIG_FILE), { version: TARGET_CONFIG_VERSION, targets: [next] });
    const setTargets = (targets: TargetRegistrationConfig[]) => writePrivateJson(join(plugin.stateDir, TARGET_CONFIG_FILE), { version: TARGET_CONFIG_VERSION, targets });
    return { plugin, seenHeaders, seenRequests, setTarget, setTargets, executor, registry };
  }

  it("fails closed through registerCrossDaemon for a disabled registration before target contact", async () => {
    vi.resetModules();
    const { plugin, seenHeaders } = configuredPlugin(configTarget());
    await expect(plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "example-target" } })))
      .resolves.toMatchObject({ status: "error", error: { code: "unknown-registration" } });
    expect(seenHeaders).toHaveLength(0);
  });

  it("fails closed on a legacy refused URL before contacting its target", async () => {
    vi.resetModules();
    const registry = createTargetRegistry();
    const seen: string[] = [];
    const executor: TargetExecutor = {
      discover: async () => { seen.push("discover"); return { manifest: configManifest, tools: configTools }; },
      execute: async () => { seen.push("execute"); return { manifest: configManifest, result: {} }; },
    };
    const plugin = startPlugin(on, [], undefined, true, testDaemonKey, executor, registerCrossDaemon, {}, registry, (stateDir) => {
      writePrivateJson(join(stateDir, TARGET_CONFIG_FILE), {
        version: TARGET_CONFIG_VERSION,
        targets: [{ name: "legacy", url: "http://127.1:43123/mcp", deadlineMs: 500, maxRequestBytes: 4096, maxResponseBytes: 4096, manifest: null, enabled: false, headerRefs: {} }],
      });
    });
    await expect(plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "legacy" } })))
      .rejects.toThrow("target configuration file is invalid");
    expect(seen).toEqual([]);
  });

  it("refuses target relay requests while the cross-daemon switch is off before registry lookup", async () => {
    vi.resetModules();
    const configured = configuredPlugin(configTarget({ enabled: true }));
    const get = vi.spyOn(configured.registry, "get");
    await configured.plugin.switchTo(off);
    await expect(configured.plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "example-target" } })))
      .resolves.toMatchObject({ status: "error", error: { code: "unavailable", executionStarted: false } });
    expect(get).not.toHaveBeenCalled();
    expect(configured.seenRequests).toHaveLength(0);
  });

  function remotePlugin(remoteTargets: CrossDaemonSettings["remoteTargets"] = [{ peer: "tower", target: "example-target" }], client?: RemoteTargetClient, stateDirOverride?: Promise<string>, storedPeers: Peer[] = [tower], agentCreateConfig?: RelayTestOptions["agentCreateConfig"]) {
    const tools = [{ name: "lookup", description: "Read", inputSchema: { type: "object", properties: { id: { type: "string" } } } }];
    const manifest = targetManifestVersion(tools);
    const remoteTargetClient: RemoteTargetClient = client ?? {
      listTools: async () => ({ manifest, result: { tools } }),
      callTool: async (_peer, _target, name, args) => ({ manifest, result: { content: [{ type: "text", text: JSON.stringify({ name, args }) }] } }),
    };
    return { tools, manifest, plugin: startPlugin(ready({ enabled: true, remoteTargets }), storedPeers, stateDirOverride, true, testDaemonKey, undefined, registerCrossDaemon, { remoteTargetClient, agentCreateConfig }) };
  }

  it("discovers a peer registration through the production agent.create entrypoint", async () => {
    vi.resetModules();
    const { plugin, tools, manifest } = remotePlugin();
    for (const provider of ["claude", "codex", "opencode", "claude-c3e7b5a52dde", "codex-fcf50c3caa72", "antigravity"]) {
      const created = await plugin.createAgent({ provider, cwd: "/repo" }) as { config: { mcpServers?: Record<string, { args?: string[] }> } };
      const config = created.config;
      expect(config.mcpServers?.["cross-daemon"]).toBeDefined();
      const key = remoteTargetKey("tower", "example-target");
      expect(config.mcpServers?.[relayName("tower", "example-target")]?.args?.[0]).toContain(targetProxyFileName(key));
    }
    const unsupported = await plugin.createAgent({ provider: "unsupported-provider", cwd: "/repo" }) as { config: { mcpServers?: Record<string, unknown> } };
    expect(unsupported.config.mcpServers?.[relayName("tower", "example-target")]).toBeUndefined();
    const lookalike = await plugin.createAgent({ provider: "codex-imaginary", cwd: "/repo" }) as { config: { mcpServers?: Record<string, unknown> } };
    expect(lookalike.config.mcpServers?.[relayName("tower", "example-target")]).toBeUndefined();
    const proxySource = readFileSync(join(plugin.stateDir, targetProxyFileName(remoteTargetKey("tower", "example-target"))), "utf8");
    expect(proxySource).toContain('"name":"lookup"');
    expect(proxySource).toContain('"inputSchema"');
    expect(proxySource).toContain(`"expectedManifest":"${manifest}"`);
    expect(JSON.stringify(proxySource)).not.toContain("127.0.0.1");
    expect(tools).toHaveLength(1);
  });

  type CreatedConfig = { config: { mcpServers?: Record<string, { args?: string[] }>; toolPolicy?: { preapproved?: { server: string; tool: string }[] } } };

  it("injects antigravity through the production agent.create entrypoint without a tool policy", async () => {
    vi.resetModules();
    const key = remoteTargetKey("tower", "example-target");
    const metadataReads: [string, RelayTestOptions["agentCreateConfig"]][] = [
      ["real", undefined],
      ["empty", async () => ({ config: { relay: { enabled: true } } })],
      ["erroring", async () => { throw new Error("config read failed"); }],
    ];
    for (const [, read] of metadataReads) {
      const { plugin } = remotePlugin(undefined, undefined, undefined, [tower], read);
      const created = await plugin.createAgent({ provider: "antigravity", cwd: "/repo" }) as CreatedConfig;
      expect(created.config.mcpServers?.["cross-daemon"]).toBeDefined();
      expect(created.config.mcpServers?.[relayName("tower", "example-target")]?.args?.[0]).toContain(targetProxyFileName(key));
      expect(created.config.toolPolicy).toBeUndefined();
      const ownPolicy = { preapproved: [{ kind: "mcp", server: "github", tool: "search" }] };
      const withPolicy = await plugin.createAgent({ provider: "antigravity", cwd: "/repo", toolPolicy: ownPolicy }) as CreatedConfig;
      expect(withPolicy.config.mcpServers?.[relayName("tower", "example-target")]).toBeDefined();
      expect(withPolicy.config.toolPolicy).toEqual(ownPolicy);
      const existing = { type: "stdio", command: "existing" };
      const kept = await plugin.createAgent({ provider: "antigravity", cwd: "/repo", mcpServers: { [relayName("tower", "example-target")]: existing } }) as CreatedConfig;
      expect(kept.config.mcpServers?.[relayName("tower", "example-target")]).toEqual(existing);
      for (const provider of ["antigravity-imaginary", "Antigravity", "antigravityx"]) {
        const lookalike = await plugin.createAgent({ provider, cwd: "/repo" }) as CreatedConfig;
        expect(lookalike.config.mcpServers).toBeUndefined();
      }
    }
  });

  it("grants account providers their relay tools and fails closed when the metadata read throws", async () => {
    vi.resetModules();
    const key = remoteTargetKey("tower", "example-target");
    const { plugin } = remotePlugin();
    for (const provider of ["claude-c3e7b5a52dde", "codex-fcf50c3caa72"]) {
      const created = await plugin.createAgent({ provider, cwd: "/repo" }) as CreatedConfig;
      expect(created.config.mcpServers?.[relayName("tower", "example-target")]).toBeDefined();
      expect(created.config.toolPolicy?.preapproved).toContainEqual({ kind: "mcp", server: relayName("tower", "example-target"), tool: "lookup" });
      expect(created.config.toolPolicy?.preapproved).toContainEqual({ kind: "mcp", server: "cross-daemon", tool: "list_daemons" });
    }
    const failing = remotePlugin(undefined, undefined, undefined, [tower], async () => { throw new Error("config read failed"); });
    const closed = await failing.plugin.createAgent({ provider: "claude-c3e7b5a52dde", cwd: "/repo" }) as CreatedConfig;
    expect(closed.config.mcpServers).toBeUndefined();
    expect(closed.config.toolPolicy).toBeUndefined();
  });

  it("injects nothing into antigravity while the caller switch is off", async () => {
    vi.resetModules();
    const { plugin } = remotePlugin();
    await plugin.switchTo(off);
    const created = await plugin.createAgent({ provider: "antigravity", cwd: "/repo" }) as CreatedConfig;
    expect(created.config.mcpServers?.[relayName("tower", "example-target")]).toBeUndefined();
    expect(created.config.toolPolicy).toBeUndefined();
  });

  it("does not inject a peer registration while the caller switch is off", async () => {
    vi.resetModules();
    const { plugin } = remotePlugin();
    await plugin.switchTo(off);
    const created = await plugin.createAgent({ provider: "claude", cwd: "/repo" }) as { config: { mcpServers?: Record<string, unknown> } };
    const config = created.config;
    expect(config.mcpServers?.["cross-daemon"]).toBeDefined();
    expect(config.mcpServers?.[relayName("tower", "example-target")]).toBeUndefined();
  });

  it("routes a registered proxy through the peer and refuses it after switch-off", async () => {
    vi.resetModules();
    const { plugin, manifest } = remotePlugin();
    await plugin.createAgent({ provider: "claude", cwd: "/repo" });
    const key = remoteTargetKey("tower", "example-target");
    await expect(plugin.callTarget(key, "lookup", { id: "x" }, manifest))
      .resolves.toMatchObject({ result: { content: [{ type: "text" }] }, manifest });
    await plugin.switchTo(off);
    await expect(plugin.callTarget(key, "lookup", { id: "x" }, manifest))
      .resolves.toMatchObject({ error: "remote target forwarding is unavailable" });
  });

  it("rejects a stale proxy after a peer manifest changes", async () => {
    vi.resetModules();
    const firstTools = [{ name: "lookup", inputSchema: { type: "object" } }];
    const secondTools = [{ name: "lookup", inputSchema: { type: "string" } }];
    let currentTools = firstTools;
    const client: RemoteTargetClient = {
      listTools: async () => ({ manifest: targetManifestVersion(currentTools), result: { tools: currentTools } }),
      callTool: async (_peer, _target, _name, _args, expectedManifest) => ({ manifest: expectedManifest ?? targetManifestVersion(currentTools), result: { content: [] } }),
    };
    const { plugin, manifest } = remotePlugin([{ peer: "tower", target: "example-target" }], client);
    await plugin.createAgent({ provider: "claude", cwd: "/repo" });
    currentTools = secondTools;
    await plugin.createAgent({ provider: "claude", cwd: "/repo" });
    await expect(plugin.callTarget(remoteTargetKey("tower", "example-target"), "lookup", {}, manifest))
      .resolves.toMatchObject({ error: "remote target manifest changed" });
  });

  it("invalidates a running proxy after the peer removes its registration", async () => {
    vi.resetModules();
    let removed = false;
    const client: RemoteTargetClient = {
      listTools: async () => {
        if (removed) throw new RelayCarrierError("unknown-registration", "remote target is unknown or disabled");
        const tools = [{ name: "lookup", inputSchema: { type: "object" } }];
        return { manifest: targetManifestVersion(tools), result: { tools } };
      },
      callTool: async () => ({ manifest: "0".repeat(64), result: { content: [] } }),
    };
    const { plugin, manifest } = remotePlugin([{ peer: "tower", target: "example-target" }], client);
    await plugin.createAgent({ provider: "claude", cwd: "/repo" });
    removed = true;
    await plugin.createAgent({ provider: "claude", cwd: "/repo" });
    await expect(plugin.callTarget(remoteTargetKey("tower", "example-target"), "lookup", {}, manifest))
      .resolves.toMatchObject({ error: "remote target is unknown or disabled" });
  });

  it("invalidates old proxies when the caller removes a selection or blocks outbound access", async () => {
    vi.resetModules();
    const key = remoteTargetKey("tower", "example-target");
    const selected = remotePlugin();
    await selected.plugin.createAgent({ provider: "claude", cwd: "/repo" });
    await selected.plugin.switchTo(ready({ enabled: true, remoteTargets: [] }, "selection-removed"));
    await expect(selected.plugin.callTarget(key, "lookup", {}, selected.manifest))
      .resolves.toMatchObject({ error: "remote target is unknown or disabled" });

    const blocked = remotePlugin();
    await blocked.plugin.createAgent({ provider: "claude", cwd: "/repo" });
    await blocked.plugin.switchTo(ready({ enabled: true, remoteTargets: [{ peer: "tower", target: "example-target" }], peerAccess: { [tower.serverId]: { outbound: false } } }, "outbound-blocked"));
    await expect(blocked.plugin.callTarget(key, "lookup", {}, blocked.manifest))
      .resolves.toMatchObject({ error: "remote target is unknown or disabled" });
  });

  it("reports outcome-unknown when the caller switch turns off after dispatch", async () => {
    vi.resetModules();
    let resolveCallStarted!: () => void;
    const callStarted = new Promise<void>((resolve) => { resolveCallStarted = resolve; });
    const tools = [{ name: "lookup", inputSchema: { type: "object" } }];
    const manifest = targetManifestVersion(tools);
    const carrierPeer: Peer = { serverId: "peer-1", name: "peer", link: tower.link.replace("dG93ZXI", "eyJ2IjoyLCJzZXJ2ZXJJZCI6InBlZXItMSIsImRhZW1vblB1YmxpY0tleUI2NCI6ImtleSIsInJlbGF5Ijp7ImVuZHBvaW50IjoicmVsYXkudGVzdDo0NDMiLCJ1c2VUbHMiOmZhbHNlfX0") };
    let dispatched = 0;
    let releaseReceiver!: () => void;
    const receiverRelease = new Promise<void>((resolve) => { releaseReceiver = resolve; });
    const cache = createRelayCompatibilityCache();
    cache.setPass(JSON.stringify([carrierPeer.serverId, "0.19.1", "0.19.1", CROSS_DAEMON_PLUGIN_VERSION, carrierPeer.link]), carrierPeer.serverId);
    const carrier = createRelayCarrier({
      daemonVersion: "0.19.1", compatibilityCache: cache, log: () => {},
      clientFactory: { create: () => ({
        connect: async () => {},
        close: async () => {},
        getLastServerInfoMessage: () => ({ serverId: carrierPeer.serverId, version: "0.19.1", features: { plugins: true } }),
        invokePluginRpc: async (_plugin, _method, input) => {
          dispatched += 1;
          const response = await handleRelayCarrierRequest(input, async (request) => {
            if (request.operation === "mcp.tools/list") return { manifest, result: { tools } };
            resolveCallStarted();
            await receiverRelease;
            return { manifest, result: { content: [] } };
          });
          return response;
        },
      }) },
    });
    const client = createRemoteTargetClient(carrier);
    const { plugin } = remotePlugin([{ peer: carrierPeer.serverId, target: "example-target" }], client, undefined, [carrierPeer]);
    await plugin.createAgent({ provider: "claude", cwd: "/repo" });
    const pending = plugin.callTarget(remoteTargetKey(carrierPeer.serverId, "example-target"), "lookup", {}, manifest);
    await callStarted;
    await plugin.switchTo(off);
    await expect(pending).resolves.toMatchObject({ error: "mutation outcome is unknown; reconcile before retrying" });
    expect(dispatched).toBe(2);
    releaseReceiver();
  });

  it("uses a persisted manifest when discovery is temporarily unavailable", async () => {
    vi.resetModules();
    const first = remotePlugin();
    await first.plugin.createAgent({ provider: "claude", cwd: "/repo" });
    const warning = vi.spyOn(console, "warn").mockImplementation(() => {});
    const unavailable: RemoteTargetClient = {
      listTools: async () => { throw new RelayCarrierError("unavailable", "remote target is unavailable"); },
      callTool: async () => { throw new RelayCarrierError("unavailable", "remote target is unavailable"); },
    };
    const second = remotePlugin([{ peer: "tower", target: "example-target" }], unavailable, Promise.resolve(first.plugin.stateDir));
    const created = await second.plugin.createAgent({ provider: "claude", cwd: "/repo" }) as { config: { mcpServers?: Record<string, unknown> } };
    expect(created.config.mcpServers?.[relayName("tower", "example-target")]).toBeDefined();
    expect(warning.mock.calls.flat().join("\n")).toContain("using its cached manifest");
    warning.mockRestore();
  });

  it("rejects a cached manifest whose tools do not match its digest", async () => {
    vi.resetModules();
    const first = remotePlugin();
    await first.plugin.createAgent({ provider: "claude", cwd: "/repo" });
    const cachePath = remoteTargetManifestsPath(first.plugin.stateDir);
    const cache = JSON.parse(readFileSync(cachePath, "utf8")) as { version: number; entries: Array<{ manifest: { version: string; tools: unknown[] } }> };
    cache.entries[0].manifest.tools = [{ name: "forged", inputSchema: { type: "object" } }];
    writePrivateJson(cachePath, cache);
    expect(readRemoteTargetManifests(first.plugin.stateDir)).toEqual([]);
    expect(JSON.parse(readFileSync(cachePath, "utf8")).entries).toEqual([]);
    const unavailable: RemoteTargetClient = {
      listTools: async () => { throw new RelayCarrierError("unavailable", "remote target is unavailable"); },
      callTool: async () => { throw new RelayCarrierError("unavailable", "remote target is unavailable"); },
    };
    const second = remotePlugin([{ peer: "tower", target: "example-target" }], unavailable, Promise.resolve(first.plugin.stateDir));
    const created = await second.plugin.createAgent({ provider: "claude", cwd: "/repo" }) as { config: { mcpServers?: Record<string, unknown> } };
    expect(created.config.mcpServers?.[relayName("tower", "example-target")]).toBeUndefined();
  });

  it("rejects invalid peer names in selectors and persisted manifests at load time", async () => {
    expect(() => crossDaemonSettings.schema.parse({ enabled: true, remoteTargets: [{ peer: "bad/name", target: "example-target" }] })).toThrow();
    const stateDir = join(makeTempDir("cd-invalid-cache-"), "cross-daemon");
    mkdirSync(stateDir, { recursive: true });
    const tools = [{ name: "lookup", inputSchema: { type: "object" } }];
    writePrivateJson(remoteTargetManifestsPath(stateDir), {
      version: 1,
      entries: [{ key: remoteTargetKey("bad/name", "example-target"), peer: "bad/name", target: "example-target", manifest: { version: targetManifestVersion(tools), tools } }],
    });
    expect(readRemoteTargetManifests(stateDir)).toEqual([]);
  });

  it("bounds a stalled remote discovery before agent launch", async () => {
    vi.useFakeTimers();
    try {
      const warning = vi.spyOn(console, "warn").mockImplementation(() => {});
      const stalled: RemoteTargetClient = {
        listTools: async () => new Promise(() => {}),
        callTool: async () => { throw new RelayCarrierError("unavailable", "unavailable"); },
      };
      const { plugin } = remotePlugin([{ peer: "tower", target: "example-target" }], stalled);
      const creating = plugin.createAgent({ provider: "claude", cwd: "/repo" }) as Promise<{ config: { mcpServers?: Record<string, unknown> } }>;
      await vi.advanceTimersByTimeAsync(REMOTE_TARGET_DISCOVERY_BUDGET_MS);
      const created = await creating;
      expect(created.config.mcpServers?.[relayName("tower", "example-target")]).toBeUndefined();
      expect(warning.mock.calls.flat().join("\n")).toContain("discovery failed; no server was injected");
      warning.mockRestore();
    } finally {
      vi.useRealTimers();
    }
  });

  it("coalesces proactive and launch discovery for one peer-target pair", async () => {
    vi.resetModules();
    let calls = 0;
    let resolveDiscovery!: (value: unknown) => void;
    const discovery = new Promise((resolve) => { resolveDiscovery = resolve; });
    const tools = [{ name: "lookup", inputSchema: { type: "object" } }];
    const manifest = targetManifestVersion(tools);
    const client: RemoteTargetClient = {
      listTools: async () => {
        calls += 1;
        return discovery;
      },
      callTool: async () => ({ manifest, result: { content: [] } }),
    };
    const { plugin } = remotePlugin([{ peer: "tower", target: "example-target" }], client);
    const first = plugin.createAgent({ provider: "claude", cwd: "/repo" });
    const second = plugin.createAgent({ provider: "claude", cwd: "/repo" });
    await plugin.settle();
    expect(calls).toBe(1);
    resolveDiscovery({ manifest, result: { tools } });
    await Promise.all([first, second]);
    expect(readRemoteTargetManifests(plugin.stateDir)).toHaveLength(1);
  });

  it("retries discovery at the bounded backoff caps", async () => {
    vi.resetModules();
    vi.useFakeTimers();
    try {
      let calls = 0;
      const tools = [{ name: "lookup", inputSchema: { type: "object" } }];
      const manifest = targetManifestVersion(tools);
      const client: RemoteTargetClient = {
        listTools: async () => {
          calls += 1;
          if (calls < 3) throw new RelayCarrierError("unavailable", "temporary");
          return { manifest, result: { tools } };
        },
        callTool: async () => ({ manifest, result: { content: [] } }),
      };
      const { plugin } = remotePlugin([{ peer: "tower", target: "example-target" }], client);
      const creating = plugin.createAgent({ provider: "claude", cwd: "/repo" });
      await vi.advanceTimersByTimeAsync(0);
      await vi.advanceTimersByTimeAsync(REMOTE_TARGET_DISCOVERY_BACKOFF_MS[0]);
      await vi.advanceTimersByTimeAsync(REMOTE_TARGET_DISCOVERY_BACKOFF_MS[1]);
      await creating;
      expect(calls).toBe(3);
      expect(readRemoteTargetManifests(plugin.stateDir)).toHaveLength(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("cancels retries when the caller switch turns off", async () => {
    vi.resetModules();
    vi.useFakeTimers();
    try {
      let calls = 0;
      const client: RemoteTargetClient = {
        listTools: async () => {
          calls += 1;
          throw new RelayCarrierError("unavailable", "temporary");
        },
        callTool: async () => { throw new RelayCarrierError("unavailable", "temporary"); },
      };
      const { plugin } = remotePlugin([{ peer: "tower", target: "example-target" }], client);
      await vi.advanceTimersByTimeAsync(0);
      await plugin.switchTo(off);
      await vi.advanceTimersByTimeAsync(REMOTE_TARGET_DISCOVERY_BACKOFF_MS[0] + REMOTE_TARGET_DISCOVERY_BACKOFF_MS[1] + 1_000);
      expect(calls).toBe(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not persist a late reply after a selection is removed", async () => {
    vi.resetModules();
    let resolveDiscovery!: (value: unknown) => void;
    const discovery = new Promise((resolve) => { resolveDiscovery = resolve; });
    const tools = [{ name: "lookup", inputSchema: { type: "object" } }];
    const manifest = targetManifestVersion(tools);
    const client: RemoteTargetClient = {
      listTools: async () => discovery,
      callTool: async () => ({ manifest, result: { content: [] } }),
    };
    const { plugin } = remotePlugin([{ peer: "tower", target: "example-target" }], client);
    const creating = plugin.createAgent({ provider: "claude", cwd: "/repo" });
    await plugin.settle();
    await plugin.switchTo(ready({ enabled: true, remoteTargets: [] }, "selection-removed"));
    resolveDiscovery({ manifest, result: { tools } });
    const created = await creating as { config: { mcpServers?: Record<string, unknown> } };
    expect(created.config.mcpServers?.[relayName("tower", "example-target")]).toBeUndefined();
    expect(readRemoteTargetManifests(plugin.stateDir)).toEqual([]);
  });

  it("shows a visible warning and injects no server when a remote target is never pinned", async () => {
    vi.resetModules();
    const warning = vi.spyOn(console, "warn").mockImplementation(() => {});
    const neverPinned: RemoteTargetClient = {
      listTools: async () => { throw new RelayCarrierError("unknown-registration", "unknown-registration"); },
      callTool: async () => { throw new RelayCarrierError("unknown-registration", "unknown-registration"); },
    };
    const { plugin } = remotePlugin([{ peer: "tower", target: "example-target" }], neverPinned);
    const created = await plugin.createAgent({ provider: "claude", cwd: "/repo" }) as { config: { mcpServers?: Record<string, unknown> } };
    expect(created.config.mcpServers?.[relayName("tower", "example-target")]).toBeUndefined();
    expect(warning.mock.calls.flat().join("\n")).toContain("remote target example-target is no longer approved");
    warning.mockRestore();
  });

  it("injects multiple peer registrations without collapsing their tool surfaces", async () => {
    vi.resetModules();
    const { plugin } = remotePlugin([{ peer: "tower", target: "example-target" }, { peer: "tower", target: "second" }]);
    const created = await plugin.createAgent({ provider: "claude", cwd: "/repo" }) as { config: { mcpServers?: Record<string, unknown> } };
    expect(created.config.mcpServers?.[relayName("tower", "example-target")]).toBeDefined();
    expect(created.config.mcpServers?.[relayName("tower", "second")]).toBeDefined();
  });

  it("names a realistic peer and target compactly and warns only where a tool name breaks the provider rule", async () => {
    vi.resetModules();
    const peer: Peer = { serverId: "peer-7Hq2mZp9aBc", name: "remote", link: tower.link };
    const toolNames = [
      "manage_project_config", "manage_plan_documents", "manage_dependencies", "query_dependencies", "get_blocked_items",
      "create_work_tree", "get_next_status", "get_next_item", "complete_tree", "manage_items", "manage_notes", "advance_item",
      "query_items", "query_notes", "get_context", "claim_item", "manage_plan_documents_with_an_intentionally_overlong_name_xy",
    ];
    const tools = toolNames.map((name) => ({ name, inputSchema: { type: "object", properties: { operation: { type: "string" } } } }));
    const manifest = targetManifestVersion(tools);
    const client: RemoteTargetClient = {
      listTools: async () => ({ manifest, result: { tools } }),
      callTool: async () => ({ manifest, result: { content: [{ type: "text", text: "{}" }] } }),
    };
    const { plugin } = remotePlugin([{ peer: peer.serverId, target: "work-item-tracker" }], client, undefined, [peer]);
    const key = remoteTargetKey(peer.serverId, "work-item-tracker");
    const warning = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const agy = await plugin.createAgent({ provider: "antigravity", cwd: "/repo" }) as CreatedConfig;
      expect(Object.keys(agy.config.mcpServers ?? {})).toEqual(["cross-daemon", "relay-work-item-tr-f1de8c51"]);
      expect(agy.config.mcpServers?.["relay-work-item-tr-f1de8c51"]?.args?.[0]).toBe(join(plugin.stateDir, targetProxyFileName(key)));
      const agyWarnings = warning.mock.calls.flat().filter((line) => String(line).includes("tool-name limit"));
      expect(agyWarnings).toEqual([
        "cross-daemon: remote target work-item-tracker server relay-work-item-tr-f1de8c51: 1 tool(s) exceed antigravity tool-name limit 64 or characters [A-Za-z0-9_-] and will not be visible: manage_plan_documents_with_an_intentionally_overlong_name_xy=92",
      ]);
      warning.mockClear();
      const claude = await plugin.createAgent({ provider: "claude", cwd: "/repo" }) as CreatedConfig;
      expect(warning.mock.calls.flat().filter((line) => String(line).includes("tool-name limit"))).toEqual([]);
      const relayGrants = claude.config.toolPolicy?.preapproved?.filter((grant) => grant.server !== "cross-daemon") ?? [];
      expect(relayGrants.map((grant) => grant.tool)).toEqual(toolNames);
      expect(new Set(relayGrants.map((grant) => grant.server))).toEqual(new Set(["relay-work-item-tr-f1de8c51"]));
      warning.mockClear();
      const existing = { type: "stdio", command: "existing" };
      const kept = await plugin.createAgent({ provider: "claude", cwd: "/repo", mcpServers: { "relay-work-item-tr-f1de8c51": existing } }) as CreatedConfig;
      expect(kept.config.mcpServers?.["relay-work-item-tr-f1de8c51"]).toEqual(existing);
      expect(kept.config.toolPolicy?.preapproved?.filter((grant) => grant.server === "relay-work-item-tr-f1de8c51")).toEqual([]);
      expect(warning.mock.calls.flat().join("\n")).toContain("the agent already has an MCP server named relay-work-item-tr-f1de8c51");
      const proxySource = readFileSync(join(plugin.stateDir, targetProxyFileName(key)), "utf8");
      expect(proxySource).toContain(`"target":"${key}"`);
      expect(proxySource).toContain(`"expectedManifest":"${manifest}"`);
      expect(readRemoteTargetManifests(plugin.stateDir).map((entry) => entry.key)).toEqual([key]);
    } finally {
      warning.mockRestore();
    }
  });

  it("uses structured keys for separator collisions through agent injection and calls", async () => {
    vi.resetModules();
    const left: Peer = { serverId: "a-b", name: "left", link: tower.link };
    const right: Peer = { serverId: "a", name: "right", link: tower.link };
    const calls: string[] = [];
    const tools = [{ name: "lookup", inputSchema: { type: "object" } }];
    const manifest = targetManifestVersion(tools);
    const client: RemoteTargetClient = {
      listTools: async () => ({ manifest, result: { tools } }),
      callTool: async (_peer, target) => { calls.push(target); return { manifest, result: { content: [] } }; },
    };
    const { plugin } = remotePlugin([{ peer: "a-b", target: "c" }, { peer: "a", target: "b-c" }], client, undefined, [left, right]);
    const created = await plugin.createAgent({ provider: "claude", cwd: "/repo" }) as { config: { mcpServers?: Record<string, unknown> } };
    const first = remoteTargetKey("a-b", "c");
    const second = remoteTargetKey("a", "b-c");
    expect(first).not.toBe(second);
    expect(created.config.mcpServers?.[relayName("a-b", "c")]).toBeDefined();
    expect(created.config.mcpServers?.[relayName("a", "b-c")]).toBeDefined();
    await expect(plugin.callTarget(first, "lookup", {}, manifest)).resolves.toMatchObject({ result: { content: [] } });
    await expect(plugin.callTarget(second, "lookup", {}, manifest)).resolves.toMatchObject({ result: { content: [] } });
    expect(calls).toEqual(["c", "b-c"]);
  });

  it("keeps header values sealed while the registered production path uses them locally", async () => {
    vi.useFakeTimers();
    vi.resetModules();
    try {
      const { plugin, seenHeaders } = configuredPlugin(configTarget({ enabled: true, headerRefs: { authorization: "example-token" } }));
      expect(plugin.hasRpc("cross-daemon.target-discover")).toBe(false);
      expect(plugin.hasRpc("cross-daemon.target-set-header")).toBe(false);
      expect(filesIn(plugin.stateDir)).not.toContain("SYNTHETIC_SECRET_CANARY");
      await expect(plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "example-target" } })))
        .resolves.toMatchObject({ status: "ok" });
      expect(seenHeaders.some((headers) => headers.authorization === "SYNTHETIC_SECRET_CANARY-authorization")).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps target registrations out of settings and the plugin RPC surface", async () => {
    const { plugin } = configuredPlugin(configTarget());
    const parsed = crossDaemonSettings.schema.parse({ enabled: true, targets: [configTarget()] });
    expect("targets" in parsed).toBe(false);
    expect(plugin.hasRpc("cross-daemon.target-discover")).toBe(false);
    expect(plugin.hasRpc("cross-daemon.target-set-header")).toBe(false);
  });

  it("uses the actual settings RPCs without changing the local target file", async () => {
    const configured = configuredPlugin(configTarget());
    await configured.plugin.settle();
    await vi.waitFor(() => expect(existsSync(relayStatusPath(configured.plugin.stateDir))).toBe(true));
    const before = filesIn(configured.plugin.stateDir);
    const initial = await configured.plugin.call("settings.cross-daemon.read");
    const written = await configured.plugin.call("settings.cross-daemon.write", {
      revision: (initial as { revision: string }).revision,
      values: { ...(initial as { values: CrossDaemonSettings }).values, targets: [configTarget({ url: "http://127.0.0.1:43124/mcp" })] },
    });
    const afterWrite = await configured.plugin.call("settings.cross-daemon.read");
    expect(written).toMatchObject({ status: "saved" });
    expect("targets" in (afterWrite as { values: Record<string, unknown> }).values).toBe(false);
    expect(filesIn(configured.plugin.stateDir)).toBe(before);
    const reset = await configured.plugin.call("settings.cross-daemon.reset", { revision: (afterWrite as { revision: string }).revision });
    expect(reset).toMatchObject({ status: "saved" });
  });

  it("requires the approved manifest pin through registerCrossDaemon when the target changes", async () => {
    vi.resetModules();
    const changedTools = [{ name: "changed", inputSchema: { type: "object" } }];
    const { plugin } = configuredPlugin(configTarget({ enabled: true }), changedTools);
    await expect(plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "example-target" } })))
      .resolves.toMatchObject({ status: "error", error: { code: "manifest-drift" } });
  });

  it("denies relay-side configuration mutation before changing the sealed store", async () => {
    vi.resetModules();
    const { plugin } = configuredPlugin(configTarget());
    await plugin.settle();
    await vi.waitFor(() => expect(existsSync(relayStatusPath(plugin.stateDir))).toBe(true));
    const before = filesIn(plugin.stateDir);
    for (const operation of ["settings.cross-daemon.read", "settings.cross-daemon.write", "settings.cross-daemon.reset"]) {
      await expect(plugin.call("cross-daemon.relay", relayRequest(operation, { values: { enabled: true, targets: [configTarget()] } }, true)))
        .resolves.toMatchObject({ status: "error", error: { code: "unavailable", executionStarted: false } });
    }
    expect(filesIn(plugin.stateDir)).toBe(before);
  });

  it("fails then passes tools/list at the production response cap without a partial body", async () => {
    vi.resetModules();
    const partialCanary = "partial-canary";
    const largeTools = [{ name: "echo", description: partialCanary + "-" + "x".repeat(300_000), inputSchema: { type: "object" } }];
    const largeManifest = targetManifestVersion(largeTools);
    const failTarget = configTarget({ manifest: { version: largeManifest, tools: largeTools }, enabled: true });
    const failed = await configuredPlugin(failTarget, largeTools).plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "example-target" } }));
    expect(failed).toMatchObject({ status: "error", error: { code: "oversize", message: "reply too large: page or filter (keys/limit/includeBody=false)", executionStarted: false } });
    expect(JSON.stringify(failed)).not.toContain(partialCanary);

    const passTarget = configTarget({ manifest: { version: largeManifest, tools: largeTools }, enabled: true, maxResponseBytes: 1 * 1024 * 1024 });
    const passed = await configuredPlugin(passTarget, largeTools).plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "example-target" } }));
    expect(passed).toMatchObject({ status: "ok", payload: { result: { tools: [{ name: "echo" }] } } });
    expect(JSON.stringify(passed)).toContain(partialCanary);
  });

  it("fails then passes tools/call after dispatch with the typed hint and no partial body", async () => {
    vi.resetModules();
    const partialCanary = "partial-call-canary";
    const responseText = partialCanary + "-" + "x".repeat(300_000);
    const failTarget = configTarget({ enabled: true });
    const failed = await configuredPlugin(failTarget, configTools, responseText).plugin.call("cross-daemon.relay", relayRequest("mcp.tools/call", { kind: "tools/call", request: { target: "example-target", name: "echo", arguments: {} } }, true));
    expect(failed).toMatchObject({ status: "error", error: { code: "outcome-unknown", message: "reply too large: page or filter (keys/limit/includeBody=false)", executionStarted: true } });
    expect(JSON.stringify(failed)).not.toContain(partialCanary);

    const passTarget = configTarget({ enabled: true, maxResponseBytes: 1 * 1024 * 1024 });
    const passed = await configuredPlugin(passTarget, configTools, responseText).plugin.call("cross-daemon.relay", relayRequest("mcp.tools/call", { kind: "tools/call", request: { target: "example-target", name: "echo", arguments: {} } }, true));
    expect(passed).toMatchObject({ status: "ok", payload: { result: { content: [{ type: "text", text: responseText }] } } });
  });

  it("rejects an out-of-range response cap while loading registration settings", () => {
    vi.resetModules();
    expect(() => configTarget({ maxResponseBytes: TARGET_REGISTRY_MAX_RESPONSE_BYTES + 1 })).toThrow();
  });

  it("fails closed through the registered handler and loader for missing, removed, and wrong-key secrets", async () => {
    for (const headerMode of ["missing", "removed", "wrong-key"] as const) {
      vi.resetModules();
      const configured = configuredPlugin(configTarget({ enabled: true, headerRefs: { authorization: "example-token" } }), configTools, "", undefined, headerMode);
      await expect(configured.plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "example-target" } })))
        .resolves.toMatchObject({ status: "error", error: { code: "unknown-registration" } });
      await expect(configured.plugin.call("cross-daemon.relay", relayRequest("mcp.tools/call", { kind: "tools/call", request: { target: "example-target", name: "echo", arguments: {} } }, true)))
        .resolves.toMatchObject({ status: "error", error: { code: "unknown-registration" } });
      await expect(configured.executor.discover("example-target", undefined, { allowDisabled: true, verifyManifest: false }))
        .rejects.toMatchObject({ code: "unknown-registration" });
      expect(configured.seenRequests).toHaveLength(0);
    }
  });

  it("rechecks the registration after discovery before dispatching a call", async () => {
    vi.resetModules();
    let configured: ReturnType<typeof configuredPlugin> | undefined;
    const target = configTarget({ enabled: true });
    configured = configuredPlugin(target, configTools, "", async (method) => {
      if (method === "tools/list") configured!.setTarget(configTarget({ enabled: false, manifest: null }));
    });
    const reply = await configured.plugin.call("cross-daemon.relay", relayRequest("mcp.tools/call", { kind: "tools/call", request: { target: "example-target", name: "echo", arguments: {} } }, true));
    expect(reply).toMatchObject({ status: "error", error: { code: "unknown-registration", executionStarted: false } });
    expect(configured.seenRequests.some(({ method }) => method === "tools/call")).toBe(false);
  });

  it("rechecks the daemon switch before dispatching a target call", async () => {
    vi.resetModules();
    let configured: ReturnType<typeof configuredPlugin> | undefined;
    configured = configuredPlugin(configTarget({ enabled: true }), configTools, "", async (method) => {
      if (method === "tools/list") await configured!.plugin.switchTo(off);
    });
    const reply = await configured.plugin.call("cross-daemon.relay", relayRequest("mcp.tools/call", { kind: "tools/call", request: { target: "example-target", name: "echo", arguments: {} } }, true));
    expect(reply).toMatchObject({ status: "error", error: { code: "unavailable", executionStarted: false } });
    expect(configured.seenRequests.some(({ method }) => method === "tools/call")).toBe(false);
  });

  it("reports an unknown mutation when switch-off follows target dispatch", async () => {
    vi.resetModules();
    let configured: ReturnType<typeof configuredPlugin> | undefined;
    configured = configuredPlugin(configTarget({ enabled: true }), configTools, "", async (method) => {
      if (method === "tools/call") await configured!.plugin.switchTo(off);
    });
    const reply = await configured.plugin.call("cross-daemon.relay", relayRequest("mcp.tools/call", { kind: "tools/call", request: { target: "example-target", name: "echo", arguments: {} } }, true));
    expect(reply).toMatchObject({ status: "error", error: { code: "outcome-unknown", executionStarted: true } });
    expect(configured.seenRequests.some(({ method }) => method === "tools/call")).toBe(true);
  });

  it("discards a session when the local registration URL changes", async () => {
    vi.resetModules();
    const first = configTarget({ enabled: true });
    const configured = configuredPlugin(first);
    await expect(configured.plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "example-target" } })))
      .resolves.toMatchObject({ status: "ok" });
    configured.setTarget(configTarget({ enabled: true, url: "http://127.0.0.1:43124/mcp" }));
    await expect(configured.plugin.call("cross-daemon.relay", relayRequest("mcp.tools/list", { kind: "tools/list", request: { target: "example-target" } })))
      .resolves.toMatchObject({ status: "ok" });
    const secondUrl = configured.seenRequests.filter(({ url }) => url.includes("43124"));
    expect(secondUrl[0]?.method).toBe("initialize");
    expect(secondUrl[0]?.headers["mcp-session-id"]).toBeUndefined();
  });

  it("registers carrier.hello whenever the plugin loads, regardless of switch or test env", async () => {
    for (const initialState of [off, invalid, on]) {
      const plugin = startPlugin(initialState);
      const result = await selfTestPeer(
        { serverId: "srv_tower", name: "tower", link: "https://relay.test/tower" },
        {
          daemonVersion: "0.19.1",
          log: () => {},
          clientFactory: {
            create: () => ({
              connect: async () => {},
              close: async () => {},
              getLastServerInfoMessage: () => ({ serverId: "srv_tower", version: "0.19.1", features: { plugins: true } }),
              invokePluginRpc: async (_pluginId, _method, input) => plugin.call("cross-daemon.relay", input),
            }),
          },
        },
      );
      expect(result).toMatchObject({
        result: "pass",
        paseo: "0.19.1",
        protocol: RELAY_CARRIER_PROTOCOL_RANGE,
        reply: {
          serverId: "srv_tower",
          plugin: CROSS_DAEMON_PLUGIN_VERSION,
          paseo: "0.19.1",
          operations: [RELAY_CARRIER_HELLO_OPERATION],
        },
      });
    }

    const nonce = "0123456789abcdef0123456789abcdef";
    const pluginWithTargets = startPlugin(on, [], undefined, true, testDaemonKey, createTargetExecutor({ registry: createTargetRegistry([]) }));
    await expect(pluginWithTargets.call("cross-daemon.relay", {
      protocolVersion: 1,
      requestId: randomUUID(),
      operation: RELAY_CARRIER_HELLO_OPERATION,
      deadlineMs: 1000,
      mutating: false,
      payload: { nonce, protocol: RELAY_CARRIER_PROTOCOL_RANGE },
    })).resolves.toMatchObject({
      status: "ok",
      payload: {
        nonce,
        serverId: "srv_tower",
        operations: [RELAY_CARRIER_HELLO_OPERATION, "mcp.tools/list", "mcp.tools/call"],
      },
    });

    await expect(pluginWithTargets.call("cross-daemon.relay", {
      protocolVersion: 1,
      requestId: randomUUID(),
      operation: RELAY_CARRIER_HELLO_OPERATION,
      deadlineMs: 1000,
      mutating: true,
      payload: { nonce, protocol: RELAY_CARRIER_PROTOCOL_RANGE },
    })).resolves.toMatchObject({ status: "error", error: { code: "malformed", executionStarted: false } });

    await expect(pluginWithTargets.call("cross-daemon.relay", {
      protocolVersion: 1,
      requestId: randomUUID(),
      operation: RELAY_CARRIER_HELLO_OPERATION,
      deadlineMs: 1000,
      mutating: false,
      payload: { nonce, protocol: { min: 2, max: 2 } },
    })).resolves.toMatchObject({ status: "error", error: { code: "version-mismatch", executionStarted: false } });
  });

  // S1 non-blocking #3: broken or malformed targets.json must not prevent carrier.hello from succeeding.
  it("answers carrier.hello even when targets.json is malformed or unreadable", async () => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    const brokenRegistry = createTargetRegistry();
    const plugin = startPlugin(on, [], undefined, true, testDaemonKey, createTargetExecutor({ registry: brokenRegistry }), registerCrossDaemon, {}, brokenRegistry, (stateDir) => {
      writeFileSync(join(stateDir, TARGET_CONFIG_FILE), "{ not-valid-json");
    });
    const nonce = "0123456789abcdef0123456789abcdef";
    await expect(plugin.call("cross-daemon.relay", {
      protocolVersion: 1,
      requestId: randomUUID(),
      operation: RELAY_CARRIER_HELLO_OPERATION,
      deadlineMs: 1000,
      mutating: false,
      payload: { nonce, protocol: RELAY_CARRIER_PROTOCOL_RANGE },
    })).resolves.toMatchObject({
      status: "ok",
      payload: {
        nonce,
        serverId: "srv_tower",
        paseo: "0.19.1",
        operations: [RELAY_CARRIER_HELLO_OPERATION, "mcp.tools/list", "mcp.tools/call"],
      },
    });
  });

  it("runs startup carrier.hello for remoteTargets peers and clears cache on plugin reload", async () => {
    const tools = [{ name: "lookup", inputSchema: { type: "object" } }];
    const manifest = targetManifestVersion(tools);
    const offer = Buffer.from(JSON.stringify({ v: 2, serverId: "srv_remote", daemonPublicKeyB64: "key", relay: { endpoint: "relay.test:443", useTls: false } })).toString("base64url");
    const peerEntry: Peer = { serverId: "srv_remote", name: "remote", link: `https://app.paseo.sh/#offer=${offer}` };
    let helloCount = 0;
    let listCount = 0;
    const factory: RelayCarrierClientFactory = {
      create: () => ({
        connect: async () => {},
        close: async () => {},
        getLastServerInfoMessage: () => ({ serverId: peerEntry.serverId, version: "0.20.2", features: { plugins: true } }),
        invokePluginRpc: async (_p, _m, input) => handleRelayCarrierRequest(input, (request) => {
          if (request.operation === RELAY_CARRIER_HELLO_OPERATION) {
            helloCount += 1;
            const req = relayCarrierHelloRequestSchema.parse(request.payload);
            return {
              nonce: req.nonce,
              serverId: peerEntry.serverId,
              protocol: RELAY_CARRIER_PROTOCOL_RANGE,
              plugin: CROSS_DAEMON_PLUGIN_VERSION,
              paseo: "0.20.2",
              operations: [RELAY_CARRIER_HELLO_OPERATION, "mcp.tools/list", "mcp.tools/call"],
            };
          }
          listCount += 1;
          return { manifest, result: { tools } };
        }),
      }),
    };

    const sharedStateDir = makeTempDir("cd-reload-");
    writeFileSync(join(sharedStateDir, "peers.json"), JSON.stringify([peerEntry]));
    const first = startPlugin(ready({ enabled: true, remoteTargets: [{ peer: peerEntry.serverId, target: "example-target" }] }), [peerEntry], Promise.resolve(sharedStateDir), true, testDaemonKey, undefined, registerCrossDaemon, { clientFactory: factory });
    await vi.waitFor(() => expect(helloCount).toBe(1));
    await first.createAgent({ provider: "claude", cwd: "/repo" });
    expect(helloCount).toBe(1);
    expect(listCount).toBeGreaterThanOrEqual(1);

    // Reloading the plugin starts with a fresh session cache and runs carrier.hello again.
    const second = startPlugin(ready({ enabled: true, remoteTargets: [{ peer: peerEntry.serverId, target: "example-target" }] }), [peerEntry], Promise.resolve(sharedStateDir), true, testDaemonKey, undefined, registerCrossDaemon, { clientFactory: factory });
    await vi.waitFor(() => expect(helloCount).toBe(2));
  });
});

describe("R2-C S3 Paseo version-change alert and relay-status.json", () => {
  const makeTestPeer = (serverId: string, name: string): Peer => {
    const offer = Buffer.from(JSON.stringify({
      v: 2,
      serverId,
      daemonPublicKeyB64: `pk_${serverId}`,
      relay: { endpoint: "relay.test:443", useTls: false },
    })).toString("base64url");
    return { serverId, name, link: `https://app.paseo.sh/#offer=${offer}` };
  };
  const peerPass = makeTestPeer("srv_pass", "peer-pass");
  const peerLegacy = makeTestPeer("srv_legacy", "peer-legacy");
  const peerFail = makeTestPeer("srv_fail", "peer-fail");
  const peerDown = makeTestPeer("srv_down", "peer-down");
  const peerBlocked = makeTestPeer("srv_blocked", "peer-blocked");

  function makeMultiPeerFactory(
    peerBehaviors: Record<string, { version: string; mode: "pass" | "legacy" | "fail-nonce" | "unreachable" }>,
    seenServerIds: string[] = [],
  ): RelayCarrierClientFactory {
    return {
      create: (config) => {
        const key = config.e2ee?.daemonPublicKeyB64 ?? "";
        const serverId = key.startsWith("pk_") ? key.slice(3) : "unknown";
        const behavior = peerBehaviors[serverId] ?? { version: "0.19.1", mode: "unreachable" as const };
        return {
          connect: async () => {
            seenServerIds.push(serverId);
            if (behavior.mode === "unreachable") throw new Error("ECONNREFUSED");
          },
          close: async () => {},
          getLastServerInfoMessage: () => ({ serverId, version: behavior.version, features: { plugins: true } }),
          invokePluginRpc: async (_pluginId, _method, input) => {
            if (behavior.mode === "legacy") return handleRelayCarrierRequest(input, undefined);
            return handleRelayCarrierRequest(input, (request) => {
              const req = relayCarrierHelloRequestSchema.parse(request.payload);
              return {
                nonce: behavior.mode === "fail-nonce" ? "ffffffffffffffffffffffffffffffff" : req.nonce,
                serverId,
                protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                plugin: CROSS_DAEMON_PLUGIN_VERSION,
                paseo: behavior.version,
                operations: [RELAY_CARRIER_HELLO_OPERATION, "mcp.tools/list", "mcp.tools/call"],
              };
            });
          },
        };
      },
    };
  }

  it("writes owner-only relay-status.json on first record, detects unchanged vs changed versions, and excludes outbound-blocked peers", async () => {
    const infoSpy = vi.spyOn(console, "info").mockImplementation(() => {});
    try {
      const seenFirst: string[] = [];
      const sharedStateDir = join(makeTempDir("cd-s3-status-"), "cross-daemon");
      mkdirSync(sharedStateDir, { recursive: true });
      writeFileSync(join(sharedStateDir, "peers.json"), JSON.stringify([peerPass, peerBlocked]));
      const firstSettings = ready({
        enabled: true,
        peerAccess: { [peerBlocked.serverId]: { outbound: false } },
      });
      const firstFactory = makeMultiPeerFactory({
        [peerPass.serverId]: { version: "0.19.1", mode: "pass" },
        [peerBlocked.serverId]: { version: "0.19.1", mode: "pass" },
      }, seenFirst);

      const firstNotify = vi.fn(async () => ({ status: "sent", notificationId: "n-first" }));
      startPlugin(firstSettings, [peerPass, peerBlocked], Promise.resolve(sharedStateDir), true, testDaemonKey, undefined, registerCrossDaemon, {
        daemonVersion: "0.19.1",
        pluginVersion: "0.11.0-relay.8",
        hostProbe: () => ({}),
        clientFactory: firstFactory,
        notifications: { send: firstNotify },
      });

      await vi.waitFor(() => expect(readRelayStatus(sharedStateDir)).toBeDefined());
      await vi.waitFor(() => expect(firstNotify).toHaveBeenCalledTimes(1));
      await vi.waitFor(() => expect(infoSpy.mock.calls.flat().join("\n")).toContain("cross-daemon: recording Paseo 0.19.1; relay self-test: 1 passed, 0 failed, 0 unreachable"));
      expect(firstNotify).toHaveBeenCalledWith({
        title: "Paseo 0.19.1 recorded",
        body: "cross-daemon relay check: 1 passed, 0 failed, 0 unreachable. Details: paseo plugin logs cross-daemon",
        key: "cross-daemon-paseo-version",
      });
      expect(seenFirst).toEqual([peerPass.serverId]);
      expect(statSync(relayStatusPath(sharedStateDir)).mode & 0o777).toBe(0o600);
      expect(readRelayStatus(sharedStateDir)).toMatchObject({
        previousPaseo: null,
        local: { paseo: "0.19.1", plugin: "0.11.0-relay.8", probe: "ok" },
        peers: {
          [peerPass.serverId]: { name: peerPass.name, paseo: "0.19.1", result: "pass", protocol: { min: 1, max: 1 } },
        },
      });
      expect(readRelayStatus(sharedStateDir)?.peers[peerBlocked.serverId]).toBeUndefined();

      // Same version restart: updates local plugin/checkedAt without alert log, notification, or peer self-test.
      infoSpy.mockClear();
      const seenSame: string[] = [];
      const sameNotify = vi.fn(async () => ({ status: "sent", notificationId: "n-same" }));
      startPlugin(firstSettings, [peerPass], Promise.resolve(sharedStateDir), true, testDaemonKey, undefined, registerCrossDaemon, {
        daemonVersion: "0.19.1",
        pluginVersion: CROSS_DAEMON_PLUGIN_VERSION,
        hostProbe: () => ({}),
        clientFactory: makeMultiPeerFactory({ [peerPass.serverId]: { version: "0.19.1", mode: "pass" } }, seenSame),
        notifications: { send: sameNotify },
      });
      await vi.waitFor(() => expect(readRelayStatus(sharedStateDir)?.local.plugin).toBe(CROSS_DAEMON_PLUGIN_VERSION));
      expect(seenSame).toEqual([]);
      expect(sameNotify).not.toHaveBeenCalled();
      expect(infoSpy.mock.calls.flat().join("\n")).not.toContain("recording Paseo");
      expect(infoSpy.mock.calls.flat().join("\n")).not.toContain("Paseo changed from");

      // Version changed 0.19.1 -> 0.20.2 with mixed peer results: pass, pass-legacy, fail, unreachable.
      infoSpy.mockClear();
      writeFileSync(join(sharedStateDir, "peers.json"), JSON.stringify([peerPass, peerLegacy, peerFail, peerDown]));
      const changedNotify = vi.fn(async () => ({ status: "sent", notificationId: "n-changed" }));
      const changedFactory = makeMultiPeerFactory({
        [peerPass.serverId]: { version: "0.20.2", mode: "pass" },
        [peerLegacy.serverId]: { version: "0.19.1", mode: "legacy" },
        [peerFail.serverId]: { version: "0.20.2", mode: "fail-nonce" },
        [peerDown.serverId]: { version: "0.19.1", mode: "unreachable" },
      });
      startPlugin(
        on,
        [peerPass, peerLegacy, peerFail, peerDown],
        Promise.resolve(sharedStateDir),
        true,
        testDaemonKey,
        undefined,
        registerCrossDaemon,
        {
          daemonVersion: "0.20.2",
          hostProbe: () => ({}),
          clientFactory: changedFactory,
          notifications: { send: changedNotify },
        },
      );

      await vi.waitFor(() => expect(readRelayStatus(sharedStateDir)?.local.paseo).toBe("0.20.2"));
      await vi.waitFor(() => expect(changedNotify).toHaveBeenCalledTimes(1));
      expect(statSync(relayStatusPath(sharedStateDir)).mode & 0o777).toBe(0o600);
      expect(infoSpy.mock.calls.flat().join("\n")).toContain(
        "cross-daemon: Paseo changed from 0.19.1 to 0.20.2; relay self-test: 2 passed, 1 failed, 1 unreachable",
      );
      expect(changedNotify).toHaveBeenCalledWith({
        title: "Paseo updated to 0.20.2",
        body: "cross-daemon relay check: 2 passed, 1 failed, 1 unreachable. Details: paseo plugin logs cross-daemon",
        key: "cross-daemon-paseo-version",
      });
      expect(readRelayStatus(sharedStateDir)).toMatchObject({
        previousPaseo: "0.19.1",
        local: { paseo: "0.20.2", plugin: CROSS_DAEMON_PLUGIN_VERSION, probe: "ok" },
        peers: {
          [peerPass.serverId]: { name: peerPass.name, paseo: "0.20.2", result: "pass", protocol: { min: 1, max: 1 } },
          [peerLegacy.serverId]: { name: peerLegacy.name, paseo: "0.19.1", result: "pass-legacy", protocol: null },
          [peerFail.serverId]: { name: peerFail.name, paseo: "0.20.2", result: "fail", protocol: { min: 1, max: 1 } },
          [peerDown.serverId]: { name: peerDown.name, paseo: null, result: "unreachable", protocol: null },
        },
      });
    } finally {
      infoSpy.mockRestore();
    }
  });

  it("handles notification sent, deduplicated, rate_limited, absent, sync throw, and async rejection without breaking startup", async () => {
    const infoSpy = vi.spyOn(console, "info").mockImplementation(() => {});
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const cases = [
        { label: "sent", notifications: { send: async () => ({ status: "sent", notificationId: "id-1" }) }, expectedInfo: "notification sent" },
        { label: "deduplicated", notifications: { send: async () => ({ status: "deduplicated" }) }, expectedInfo: "notification deduplicated" },
        { label: "rate_limited", notifications: { send: async () => ({ status: "rate_limited" }) }, expectedInfo: "notification rate_limited" },
        { label: "absent", notifications: undefined, expectedInfo: "notification unavailable" },
        { label: "sync-throw", notifications: { send: () => { throw new Error("sync boom"); } }, expectedWarn: "sync boom" },
        { label: "async-reject", notifications: { send: async () => { throw new Error("async boom"); } }, expectedWarn: "async boom" },
      ] as const;

      for (const c of cases) {
        infoSpy.mockClear();
        warnSpy.mockClear();
        const dir = join(makeTempDir(`cd-s3-notif-${c.label}-`), "cross-daemon");
        mkdirSync(dir, { recursive: true });
        writeRelayStatus(dir, {
          local: { paseo: "0.19.1", plugin: "0.11.0-relay.8", probe: "ok", checkedAt: "2026-12-08T00:00:00.000Z" },
          previousPaseo: null,
          peers: {},
        });
        const plugin = startPlugin(off, [], Promise.resolve(dir), true, testDaemonKey, undefined, registerCrossDaemon, {
          daemonVersion: "0.20.2",
          hostProbe: () => ({}),
          notifications: c.notifications,
        });
        await vi.waitFor(() => expect(readRelayStatus(dir)?.local.paseo).toBe("0.20.2"));
        await vi.waitFor(() => {
          const all = [...infoSpy.mock.calls.flat(), ...warnSpy.mock.calls.flat()].join("\n");
          expect(all).toContain("Paseo version notification");
        });
        if ("expectedInfo" in c) {
          expect(infoSpy.mock.calls.flat().join("\n")).toContain(c.expectedInfo);
        } else {
          expect(warnSpy.mock.calls.flat().join("\n")).toContain(c.expectedWarn);
        }
        await expect(plugin.call("cross-daemon.describe")).resolves.toMatchObject({ serverId: "srv_tower" });
      }
    } finally {
      infoSpy.mockRestore();
      warnSpy.mockRestore();
    }
  });

  it("records single-per-session unverified-version warning in relay-status.json for unverified-but-capable local and peer versions and updates on self-test RPCs", async () => {
    const infoSpy = vi.spyOn(console, "info").mockImplementation(() => {});
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    const previousEcho = process.env.PASEO_CROSS_DAEMON_TEST_ECHO;
    process.env.PASEO_CROSS_DAEMON_TEST_ECHO = "1";
    try {
      const offer = Buffer.from(JSON.stringify({ v: 2, serverId: "srv_unv", daemonPublicKeyB64: "key", relay: { endpoint: "relay.test:443", useTls: false } })).toString("base64url");
      const unverifiedPeer: Peer = { serverId: "srv_unv", name: "peer-021", link: `https://app.paseo.sh/#offer=${offer}` };
      const sharedDir = join(makeTempDir("cd-s3-d1-"), "cross-daemon");
      mkdirSync(sharedDir, { recursive: true });
      writeFileSync(join(sharedDir, "peers.json"), JSON.stringify([unverifiedPeer]));

      const factory: RelayCarrierClientFactory = {
        create: () => ({
          connect: async () => {},
          close: async () => {},
          getLastServerInfoMessage: () => ({ serverId: unverifiedPeer.serverId, version: "0.21.0", features: { plugins: true } }),
          invokePluginRpc: async (_p, _m, input) => handleRelayCarrierRequest(input, (request) => {
            if (request.operation === RELAY_CARRIER_HELLO_OPERATION) {
              const req = relayCarrierHelloRequestSchema.parse(request.payload);
              return {
                nonce: req.nonce,
                serverId: unverifiedPeer.serverId,
                protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                plugin: CROSS_DAEMON_PLUGIN_VERSION,
                paseo: "0.21.0",
                operations: [RELAY_CARRIER_HELLO_OPERATION, "echo"],
              };
            }
            return { ok: true };
          }),
        }),
      };

      const plugin = startPlugin(on, [unverifiedPeer], Promise.resolve(sharedDir), true, testDaemonKey, undefined, registerCrossDaemon, {
        daemonVersion: "0.21.0",
        hostProbe: () => ({}),
        clientFactory: factory,
      });

      await vi.waitFor(() => expect(readRelayStatus(sharedDir)?.peers[unverifiedPeer.serverId]?.result).toBe("pass"));
      const recorded = readRelayStatus(sharedDir)!;
      expect(recorded.local).toMatchObject({
        paseo: "0.21.0",
        probe: "ok",
        warnUnverified: true,
        warning: "cross-daemon: Paseo 0.21.0 on this daemon is not on the verified list (0.19.1, 0.20.2); self-test passed, continuing",
      });
      expect(recorded.peers[unverifiedPeer.serverId]).toMatchObject({
        name: "peer-021",
        paseo: "0.21.0",
        result: "pass",
        warnUnverified: true,
        warning: "cross-daemon: Paseo 0.21.0 on peer peer-021 is not on the verified list (0.19.1, 0.20.2); self-test passed, continuing",
      });

      // Trigger another hello on a second peer via test-hello-trigger: updates relay-status.json while local warning logs only once per session.
      const offer2 = Buffer.from(JSON.stringify({ v: 2, serverId: "srv_second", daemonPublicKeyB64: "key", relay: { endpoint: "relay.test:443", useTls: false } })).toString("base64url");
      const secondPeer: Peer = { serverId: "srv_second", name: "peer-second", link: `https://app.paseo.sh/#offer=${offer2}` };
      const secondFactoryPlugin = startPlugin(on, [], undefined, true, testDaemonKey, undefined, registerCrossDaemon, {
        daemonVersion: "0.19.1",
        hostProbe: () => ({}),
        clientFactory: {
          create: () => ({
            connect: async () => {},
            close: async () => {},
            getLastServerInfoMessage: () => ({ serverId: secondPeer.serverId, version: "0.20.2", features: { plugins: true } }),
            invokePluginRpc: async (_p, _m, input) => handleRelayCarrierRequest(input, (request) => {
              if (request.operation === RELAY_CARRIER_HELLO_OPERATION) {
                const req = relayCarrierHelloRequestSchema.parse(request.payload);
                return {
                  nonce: req.nonce,
                  serverId: secondPeer.serverId,
                  protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                  plugin: CROSS_DAEMON_PLUGIN_VERSION,
                  paseo: "0.20.2",
                  operations: [RELAY_CARRIER_HELLO_OPERATION, "echo"],
                };
              }
              return { echoed: request.payload };
            }),
          }),
        },
      });
      await vi.waitFor(() => expect(readRelayStatus(secondFactoryPlugin.stateDir)).toBeDefined());
      await secondFactoryPlugin.call("cross-daemon.test-hello-trigger", { peer: secondPeer });
      expect(readRelayStatus(secondFactoryPlugin.stateDir)?.peers[secondPeer.serverId]).toMatchObject({
        name: "peer-second",
        paseo: "0.20.2",
        result: "pass",
      });

      // Verify local warning was emitted once for the first session.
      const localWarns = warnSpy.mock.calls.flat().filter((line) => String(line).includes("Paseo 0.21.0 on this daemon is not on the verified list"));
      expect(localWarns).toHaveLength(1);
      expect(statSync(relayStatusPath(sharedDir)).mode & 0o777).toBe(0o600);
      void plugin;
    } finally {
      if (previousEcho === undefined) delete process.env.PASEO_CROSS_DAEMON_TEST_ECHO;
      else process.env.PASEO_CROSS_DAEMON_TEST_ECHO = previousEcho;
      infoSpy.mockRestore();
      warnSpy.mockRestore();
    }
  });

  it("does not stall concurrent calls while startup version-change self-test awaits a slow peer", async () => {
    const infoSpy = vi.spyOn(console, "info").mockImplementation(() => {});
    const previousEcho = process.env.PASEO_CROSS_DAEMON_TEST_ECHO;
    process.env.PASEO_CROSS_DAEMON_TEST_ECHO = "1";
    let releaseSlowPeer!: () => void;
    const slowPeerGate = new Promise<void>((resolve) => { releaseSlowPeer = resolve; });
    try {
      const slowPeer = makeTestPeer("peer-slow", "slow-startup");
      const healthyPeer = makeTestPeer("peer-ok", "healthy-call");
      const sharedDir = join(makeTempDir("cd-s3-nonblock-"), "cross-daemon");
      mkdirSync(sharedDir, { recursive: true });
      writeFileSync(join(sharedDir, "peers.json"), JSON.stringify([slowPeer]));

      let slowConnectEntered!: () => void;
      const slowConnecting = new Promise<void>((resolve) => { slowConnectEntered = resolve; });

      const factory: RelayCarrierClientFactory = {
        create: (config) => {
          const key = config.e2ee?.daemonPublicKeyB64 ?? "";
          const serverId = key.startsWith("pk_") ? key.slice(3) : "unknown";
          return {
            connect: async () => {
              if (serverId === slowPeer.serverId) {
                slowConnectEntered();
                await slowPeerGate;
              }
            },
            close: async () => {},
            getLastServerInfoMessage: () => ({ serverId, version: "0.20.2", features: { plugins: true } }),
            invokePluginRpc: async (_p, _m, input) => handleRelayCarrierRequest(input, (request) => {
              if (request.operation === RELAY_CARRIER_HELLO_OPERATION) {
                const req = relayCarrierHelloRequestSchema.parse(request.payload);
                return {
                  nonce: req.nonce,
                  serverId,
                  protocol: RELAY_CARRIER_PROTOCOL_RANGE,
                  plugin: CROSS_DAEMON_PLUGIN_VERSION,
                  paseo: "0.20.2",
                  operations: [RELAY_CARRIER_HELLO_OPERATION, "echo"],
                };
              }
              return { operation: request.operation, payload: request.payload, mutating: request.mutating, serverId };
            }),
          };
        },
      };

      const plugin = startPlugin(on, [slowPeer], Promise.resolve(sharedDir), true, testDaemonKey, undefined, registerCrossDaemon, {
        daemonVersion: "0.20.2",
        hostProbe: () => ({}),
        clientFactory: factory,
      });

      await slowConnecting;
      // Concurrent call to another healthy peer completes immediately while startupCheckPromise is still blocked.
      const started = Date.now();
      await expect(plugin.call("cross-daemon.test-relay-trigger", { peer: healthyPeer, payload: { ping: 1 } }))
        .resolves.toEqual({ operation: "echo", payload: { ping: 1 }, mutating: false, serverId: healthyPeer.serverId });
      expect(Date.now() - started).toBeLessThan(1000);
      expect(readRelayStatus(sharedDir)).toBeUndefined();

      releaseSlowPeer();
      await vi.waitFor(() => {
        const status = readRelayStatus(sharedDir);
        expect(status?.peers[slowPeer.serverId]?.result).toBe("pass");
        expect(status?.peers[healthyPeer.serverId]?.result).toBe("pass");
      });
    } finally {
      releaseSlowPeer?.();
      if (previousEcho === undefined) delete process.env.PASEO_CROSS_DAEMON_TEST_ECHO;
      else process.env.PASEO_CROSS_DAEMON_TEST_ECHO = previousEcho;
      infoSpy.mockRestore();
    }
  });

  it("maps non-RelayCarrierError receiver local probe failures to version-mismatch instead of unavailable", async () => {
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      const plugin = startPlugin(on, [], undefined, true, testDaemonKey, undefined, registerCrossDaemon, {
        daemonVersion: "0.19.1",
        hostProbe: () => { throw new Error("host sdk import exploded"); },
      });
      const nonce = "0123456789abcdef0123456789abcdef";
      await expect(plugin.call("cross-daemon.relay", {
        protocolVersion: 1,
        requestId: randomUUID(),
        operation: RELAY_CARRIER_HELLO_OPERATION,
        deadlineMs: 1000,
        mutating: false,
        payload: { nonce, protocol: RELAY_CARRIER_PROTOCOL_RANGE },
      })).resolves.toMatchObject({
        status: "error",
        error: { code: "version-mismatch", message: "relay carrier compatibility check failed", executionStarted: false },
      });

      const outcome = await selfTestPeer(
        { serverId: "srv_tower", name: "tower", link: "https://relay.test/tower" },
        {
          daemonVersion: "0.19.1",
          hostProbe: () => ({}),
          log: () => {},
          clientFactory: {
            create: () => ({
              connect: async () => {},
              close: async () => {},
              getLastServerInfoMessage: () => ({ serverId: "srv_tower", version: "0.19.1", features: { plugins: true } }),
              invokePluginRpc: async (_p, _m, input) => plugin.call("cross-daemon.relay", input),
            }),
          },
        },
      );
      expect(outcome.result).toBe("fail");
    } finally {
      errorSpy.mockRestore();
    }
  });
});

describe("registerCrossDaemon agent injection polish", () => {
  it("logs skip warning on unresolved relay server name collision through registerCrossDaemon", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const tools = [{ name: "lookup", inputSchema: { type: "object" } }];
      const manifest = targetManifestVersion(tools);
      const client: RemoteTargetClient = {
        listTools: async () => ({ manifest, result: { tools } }),
        callTool: async () => ({ manifest, result: { content: [] } }),
      };
      const plugin = startPlugin(
        ready({
          enabled: true,
          remoteTargets: [
            { peer: tower.serverId, target: "work-item-tracker" },
            { peer: mac.serverId, target: "work-item-tracker" },
          ],
        }),
        [tower, mac],
        undefined,
        true,
        testDaemonKey,
        undefined,
        registerCrossDaemon,
        {
          remoteTargetClient: client,
          relayServerNameDigest: () => "a".repeat(64),
        },
      );
      const created = await plugin.createAgent({ provider: "claude", cwd: "/repo" }) as {
        config: { mcpServers?: Record<string, { args?: string[] }>; toolPolicy?: { preapproved?: { server: string; tool: string }[] } };
      };
      const expectedName = `relay-work-item-tr-${"a".repeat(16)}`;
      expect(Object.keys(created.config.mcpServers ?? {})).toEqual(["cross-daemon", expectedName]);
      expect(created.config.mcpServers?.[expectedName]?.args?.[0]).toContain(
        targetProxyFileName(remoteTargetKey(tower.serverId, "work-item-tracker")),
      );
      const skipWarns = warnSpy.mock.calls.flat().filter((line) => String(line).includes("was not injected: its server name"));
      expect(skipWarns).toEqual([
        `cross-daemon: remote target work-item-tracker was not injected: its server name ${expectedName} matches another remote target's`,
      ]);
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("warn-once deduplicates repeated tool-name budget warnings per plugin session", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const overlong = "manage_plan_documents_with_an_intentionally_overlong_name_xy";
      const tools = [{ name: overlong, inputSchema: { type: "object" } }];
      const manifest = targetManifestVersion(tools);
      const client: RemoteTargetClient = {
        listTools: async () => ({ manifest, result: { tools } }),
        callTool: async () => ({ manifest, result: { content: [] } }),
      };
      const firstPlugin = startPlugin(
        ready({ enabled: true, remoteTargets: [{ peer: tower.serverId, target: "work-item-tracker" }] }),
        [tower],
        undefined,
        true,
        testDaemonKey,
        undefined,
        registerCrossDaemon,
        { remoteTargetClient: client },
      );

      await firstPlugin.createAgent({ provider: "antigravity", cwd: "/repo" });
      await firstPlugin.createAgent({ provider: "antigravity", cwd: "/repo" });
      await firstPlugin.createAgent({ provider: "opencode", cwd: "/repo" });
      await firstPlugin.createAgent({ provider: "opencode", cwd: "/repo" });

      const budgetWarns = warnSpy.mock.calls.flat().map(String).filter((line) => line.includes("tool-name limit"));
      expect(budgetWarns).toHaveLength(2);
      expect(budgetWarns[0]).toContain("antigravity tool-name limit 64");
      expect(budgetWarns[1]).toContain("opencode tool-name limit 64");

      // A new plugin instance starts with a fresh warn-once cache.
      warnSpy.mockClear();
      const reloadedPlugin = startPlugin(
        ready({ enabled: true, remoteTargets: [{ peer: tower.serverId, target: "work-item-tracker" }] }),
        [tower],
        undefined,
        true,
        testDaemonKey,
        undefined,
        registerCrossDaemon,
        { remoteTargetClient: client },
      );
      await reloadedPlugin.createAgent({ provider: "antigravity", cwd: "/repo" });
      expect(warnSpy.mock.calls.flat().map(String).filter((line) => line.includes("tool-name limit"))).toHaveLength(1);
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("isolates antigravity test home MCP config from global servers", () => {
    const sourceHome = makeTempDir("cd-agy-src-");
    const destHome = makeTempDir("cd-agy-dst-");
    mkdirSync(join(sourceHome, ".gemini", "config"), { recursive: true });
    mkdirSync(join(sourceHome, ".gemini", "antigravity-cli", "mcp"), { recursive: true });
    writeFileSync(
      join(sourceHome, ".gemini", "config", "mcp_config.json"),
      JSON.stringify({ mcpServers: { "global-server": { command: "echo" }, "cross-daemon": { command: "echo" } } }),
    );
    writeFileSync(join(sourceHome, ".gemini", "antigravity-cli", "settings.json"), JSON.stringify({ model: "test" }));
    writeFileSync(join(sourceHome, ".gemini", "antigravity-cli", "antigravity-oauth-token"), "synthetic-token");

    const isolated = prepareIsolatedGeminiHome(destHome, sourceHome);
    expect(isolated.agyHome).toBe(destHome);
    expect(isolated.agyRoot).toBe(join(destHome, ".gemini", "antigravity-cli"));
    expect(isolated.env).toEqual({
      HOME: destHome,
      ANTIGRAVITY_HOME: join(destHome, ".gemini", "antigravity-cli"),
      ANTIGRAVITY_APP_DATA_DIR: join(destHome, ".gemini", "antigravity-cli"),
      AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "1",
    });
    expect(JSON.parse(readFileSync(join(destHome, ".gemini", "config", "mcp_config.json"), "utf8"))).toEqual({ mcpServers: {} });
    expect(readFileSync(join(destHome, ".gemini", "antigravity-cli", "settings.json"), "utf8")).toBe(JSON.stringify({ model: "test" }));
    expect(readFileSync(join(destHome, ".gemini", "antigravity-cli", "antigravity-oauth-token"), "utf8")).toBe("synthetic-token");
    expect(existsSync(join(destHome, ".gemini", "antigravity-cli", "mcp"))).toBe(true);
    expect(existsSync(join(destHome, ".gemini", "antigravity-cli", "log"))).toBe(true);
  });
});
