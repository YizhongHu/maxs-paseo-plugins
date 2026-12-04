import { join } from "node:path";
import type { PluginBeforeRequests, PluginServerContext } from "@getpaseo/plugin/server";
import { parseConnectionOfferFromUrl } from "@getpaseo/protocol/connection-offer";
import {
  crossDaemonSettings,
  describeDaemon,
  grantAccess,
  listPeers,
  type Peer,
  peerSchema,
  type PeerPasswordSource,
  setOwnPassword,
  setPeerPassword,
  setPeers,
} from "../shared/cross-daemon.shared";
import { withCrossDaemonTools } from "./agent-injection.server";
import { createAgentLifecycle } from "./agent-lifecycle.server";
import type { PaseoCli } from "./paseo-cli.server";
import { createMessenger, startDeliveryWorker } from "./messenger.server";
import { createMessageQueue } from "./message-queue.server";
import { openPasswordStores, type PasswordStores } from "./password-stores.server";
import { withPeerPasswords } from "./peer-password-store.server";
import { createStartedAgents } from "./started-agents.server";
import { createWatchList } from "./watch-list.server";
import { isPeerAllowed } from "../shared/peer-access.shared";
import { isSwitchedOn, peersToStore, switchedOnSettings } from "./switch-policy.server";
import { installTargetProxy, installToolProxy } from "./tool-proxy.server";
import { serveTools, type TargetCall } from "./tool-socket.server";
import { createTools, type DaemonIdentity } from "./tools.server";
import { assertLocalRelayCarrierVersion, createPeerDaemonClient, handleRelayCarrierRequest, relayCarrierErrorReply, RelayCarrierError, type RelayCarrierHandler } from "./relay-carrier.server";
import { relayCarrierRpc, relayCarrierTestInjectionTrigger, relayCarrierTestPolicyTrigger, relayCarrierTestTargetTrigger, relayCarrierTestTrigger } from "../shared/relay-carrier.shared";
import { createRelayCarrier } from "./relay-carrier.server";
import { createRemoteTargetClient, targetRelayHandler, type TargetExecutor, type TargetRegistry } from "./target-registry.server";
import type { TargetRequest } from "../shared/target-registry.shared";
import { readLocalTargetConfig, TargetConfigFileError } from "./target-config-file.server";

const DELIVERY_INTERVAL_MS = 15_000;

interface CrossDaemonDependencies {
  readOwnPeer(relayEnabled: boolean): Promise<Peer | null>;
  stateDir: Promise<string>;
  daemonSecretKey: Promise<Uint8Array>;
  cli: PaseoCli;
  ownDaemon(): Promise<DaemonIdentity>;
  relayHandler?: RelayCarrierHandler;
  targetExecutor?: TargetExecutor;
  targetRegistry?: TargetRegistry;
}

function startToolServer(
  stateDir: string,
  { peers, peerPasswords }: PasswordStores,
  { cli, ownDaemon, targetExecutor, targetCall }: Pick<CrossDaemonDependencies, "cli" | "ownDaemon" | "targetExecutor"> & { targetCall?: TargetCall },
) {
  const queue = createMessageQueue(stateDir);
  const watches = createWatchList(stateDir);
  const readPeers = () => withPeerPasswords(peers.read(), peerPasswords.read());
  const messenger = createMessenger({ queue, watches, readPeers, cli });
  const lifecycle = createAgentLifecycle({ cli, watches, startedAgents: createStartedAgents(stateDir) });
  const tools = createTools({ readPeers, cli, messenger, lifecycle, ownDaemon });
  const socketPath = join(stateDir, "tools.sock");
  const stopServing = serveTools(socketPath, tools, targetExecutor, targetCall);
  const stopDelivering = startDeliveryWorker(messenger, DELIVERY_INTERVAL_MS);
  const proxyPath = installToolProxy(stateDir, { socketPath, tools: tools.definitions });
  const stop = () => {
    stopServing();
    stopDelivering();
  };
  return {
    launch: { command: process.execPath, proxyPath },
    toolNames: tools.definitions.map((tool) => tool.name),
    targetProxy: (target: string, targetTools: readonly unknown[]) => installTargetProxy(stateDir, { socketPath, target, tools: targetTools }),
    stop,
  };
}

export function registerCrossDaemon(
  server: PluginServerContext,
  { readOwnPeer, stateDir, daemonSecretKey, cli, ownDaemon, relayHandler, targetExecutor, targetRegistry }: CrossDaemonDependencies,
) {
  const settings = server.registerSettings(crossDaemonSettings);
  const stores = Promise.all([stateDir, daemonSecretKey]).then(([dir, key]) => openPasswordStores(dir, key));
  let testPeer: Peer | undefined;
  let testInjectionPeer: Peer | undefined;
  const testTargetCall: TargetCall | undefined = process.env.PASEO_CROSS_DAEMON_TEST_INJECTION === "1"
    ? async (request: TargetRequest) => {
        if (!testInjectionPeer) throw new Error("injection peer is not configured");
        if (request.kind !== "tools/call") throw new Error("injection accepts calls only");
        const remote = createRemoteTargetClient(createRelayCarrier());
        return await remote.callTool(testInjectionPeer, request.request.target, request.request.name, request.request.arguments) as { result: unknown };
      }
    : undefined;
  const toolServer = Promise.all([stateDir, stores]).then(([dir, opened]) => startToolServer(dir, opened, { cli, ownDaemon, targetExecutor, targetCall: testTargetCall }));
  toolServer.catch((error: unknown) => console.error("cross-daemon: the tool server did not start", error));
  const configuredTargetNames = new Set<string>();
  const syncConfiguredTargets = async () => {
    if (!targetRegistry) return [];
    let configs: Awaited<ReturnType<typeof readLocalTargetConfig>>["targets"];
    try {
      configs = (await readLocalTargetConfig(await stateDir)).targets;
    } catch (error) {
      if (error instanceof TargetConfigFileError) {
        for (const name of configuredTargetNames) targetRegistry.remove(name);
        configuredTargetNames.clear();
        throw error;
      }
      throw error;
    }
    const headers = (await stores).targetHeaders;
    const configured = new Set(configs.map((config) => config.name));
    for (const name of configuredTargetNames) {
      if (!configured.has(name)) targetRegistry.remove(name);
    }
    configuredTargetNames.clear();
    for (const config of configs) {
      const storedHeaders = headers.read(config.name);
      const resolvedHeaders = Object.fromEntries(Object.entries(config.headerRefs)
        .flatMap(([header, reference]) => storedHeaders[reference] === undefined ? [] : [[header, storedHeaders[reference]] as const]));
      const missingHeader = Object.values(config.headerRefs).some((reference) => storedHeaders[reference] === undefined);
      const manifest = config.manifest ?? { version: "0".repeat(64), tools: [] };
      const target = {
        name: config.name,
        url: config.url,
        manifest,
        deadlineMs: config.deadlineMs,
        maxRequestBytes: config.maxRequestBytes,
        maxResponseBytes: config.maxResponseBytes,
        enabled: config.enabled && config.manifest !== null && !missingHeader,
        headers: resolvedHeaders,
      };
      const existing = targetRegistry.snapshot(config.name);
      if (!existing || existing.discoveryAllowed !== !missingHeader || JSON.stringify(existing.target) !== JSON.stringify(target)) {
        targetRegistry.register(target, { discoveryAllowed: !missingHeader });
      }
      configuredTargetNames.add(config.name);
    }
    return configs;
  };
  const refreshConfiguredTargets = async (_name = "") => { await syncConfiguredTargets(); };
  targetRegistry?.setBeforeDispatch(refreshConfiguredTargets);
  const dropPeersNotAllowed = async () => {
    const { peers } = await stores;
    const switchedOnValues = switchedOnSettings(await settings.read());
    peers.keepOnly((serverId) => switchedOnValues !== null && isPeerAllowed(switchedOnValues, serverId, "outbound"));
  };

  // This is the sole receiver entry point for the interim carrier. The operation
  // remains unavailable until a future feature supplies a target handler; keeping
  // the endpoint registered gives callers a typed, fail-closed response.
  server.handle(relayCarrierRpc, async (input) => {
    const operation = typeof input === "object" && input !== null && typeof Reflect.get(input, "operation") === "string"
      ? Reflect.get(input, "operation") as string
      : undefined;
    const requestId = typeof input === "object" && input !== null && typeof Reflect.get(input, "requestId") === "string"
      ? Reflect.get(input, "requestId") as string
      : "00000000-0000-4000-8000-000000000000";
    if ((operation === "mcp.tools/list" || operation === "mcp.tools/call") && switchedOnSettings(await settings.read()) === null) {
      return relayCarrierErrorReply(requestId, "unavailable", "relay operation is unavailable");
    }
    await refreshConfiguredTargets();
    const daemon = await ownDaemon();
    try {
      assertLocalRelayCarrierVersion({ daemonVersion: daemon.version });
    } catch (error) {
      const code = error instanceof RelayCarrierError ? error.code : "version-mismatch";
      console.error(`cross-daemon: relay carrier ${code}`);
      return relayCarrierErrorReply(requestId, code, "relay carrier version preflight failed");
    }
    const targetHandler = targetExecutor ? targetRelayHandler(targetExecutor) : undefined;
    const handler = targetHandler || relayHandler
      ? async (request: Parameters<RelayCarrierHandler>[0], context: Parameters<RelayCarrierHandler>[1]) => {
          if (request.operation === "mcp.tools/list" || request.operation === "mcp.tools/call") {
            if (!targetHandler) throw new RelayCarrierError("unavailable", "relay operation is unavailable", undefined, undefined, false);
            return targetHandler(request, context);
          }
          if (relayHandler) return relayHandler(request, context);
          throw new RelayCarrierError("unavailable", "relay operation is unavailable", undefined, undefined, false);
        }
      : undefined;
    return handleRelayCarrierRequest(input, handler);
  });

  if (process.env.PASEO_CROSS_DAEMON_TEST_ECHO === "1") {
    server.handle(relayCarrierTestTrigger, async ({ peer, payload }) => {
      const offer = parseConnectionOfferFromUrl(peer.link);
      if (!offer || offer.serverId !== peer.serverId) throw new RelayCarrierError("unavailable", "test peer is not a paired relay peer");
      if (testPeer && (testPeer.serverId !== peer.serverId || testPeer.link !== peer.link || testPeer.password !== peer.password)) {
        throw new RelayCarrierError("unavailable", "test peer is not the configured paired peer");
      }
      testPeer = peerSchema.parse(testPeer ?? peer);
      return createRelayCarrier().call(testPeer, "echo", payload, { deadlineAt: Date.now() + 15_000, mutating: false });
    });
  }

  if (process.env.PASEO_CROSS_DAEMON_TEST_TARGETS === "1") {
    server.handle(relayCarrierTestTargetTrigger, async ({ peer, request }) => {
      const offer = parseConnectionOfferFromUrl(peer.link);
      if (!offer || offer.serverId !== peer.serverId) throw new RelayCarrierError("unavailable", "test peer is not a paired relay peer");
      if (request.kind === "tools/list") return createRemoteTargetClient(createRelayCarrier()).listTools(peer, request.request.target, request.request.expectedManifest);
      return createRemoteTargetClient(createRelayCarrier()).callTool(peer, request.request.target, request.request.name, request.request.arguments, request.request.expectedManifest);
    });
    server.handle(relayCarrierTestPolicyTrigger, async ({ peer, action }) => {
      const offer = parseConnectionOfferFromUrl(peer.link);
      if (!offer || offer.serverId !== peer.serverId) throw new RelayCarrierError("unavailable", "test peer is not a paired relay peer");
      const client = createPeerDaemonClient(peer);
      await client.connect();
      try {
        const baseline = await client.invokePluginRpc("cross-daemon", "settings.cross-daemon.read", {});
        if (typeof baseline !== "object" || baseline === null || typeof Reflect.get(baseline, "revision") !== "string" || typeof Reflect.get(baseline, "values") !== "object") {
          throw new RelayCarrierError("unavailable", "peer settings could not be read");
        }
        const field = (value: unknown, key: string): unknown => (value as Record<string, unknown>)[key];
        const values = { ...(Reflect.get(baseline, "values") as Record<string, unknown>), enabled: action === "enable", targets: [{ name: "example-target" }] };
        const write = await client.invokePluginRpc("cross-daemon", "settings.cross-daemon.write", { revision: Reflect.get(baseline, "revision"), values });
        const afterWrite = await client.invokePluginRpc("cross-daemon", "settings.cross-daemon.read", {});
        const reset = await client.invokePluginRpc("cross-daemon", "settings.cross-daemon.reset", { revision: field(afterWrite, "revision") });
        const afterReset = await client.invokePluginRpc("cross-daemon", "settings.cross-daemon.read", {});
        const restore = await client.invokePluginRpc("cross-daemon", "settings.cross-daemon.write", { revision: field(afterReset, "revision"), values: field(baseline, "values") });
        const finalState = await client.invokePluginRpc("cross-daemon", "settings.cross-daemon.read", {});
        const removedRpcRejections: boolean[] = [];
        for (const [method, input] of [
          ["cross-daemon.target-discover", { name: "example-target" }],
          ["cross-daemon.target-set-header", { name: "example-target", reference: "example-token", value: "SYNTHETIC_SECRET_CANARY" }],
        ] as const) {
          try {
            await client.invokePluginRpc("cross-daemon", method, input);
            removedRpcRejections.push(false);
          } catch {
            removedRpcRejections.push(true);
          }
        }
        return {
          action,
          writeStatus: field(write, "status"),
          resetStatus: field(reset, "status"),
          restoreStatus: field(restore, "status"),
          settingsRestored: JSON.stringify(field(finalState, "values")) === JSON.stringify(field(baseline, "values")),
          removedRpcRejections,
        };
      } finally {
        await client.close().catch(() => {});
      }
    });
  }

  const prepareAgentRequest = async (request: PluginBeforeRequests["agent.create"]): Promise<PluginBeforeRequests["agent.create"]> => {
    try {
      const { launch, toolNames, targetProxy } = await toolServer;
      const targetServers = [] as { name: string; command: string; proxyPath: string; tools: readonly unknown[] }[];
      if (targetExecutor && targetRegistry) {
        const configs = await syncConfiguredTargets();
        for (const config of configs) {
          const registered = targetRegistry.get(config.name);
          if (!registered?.enabled || !config.manifest) continue;
          targetServers.push({
            name: config.name,
            command: launch.command,
            proxyPath: targetProxy(config.name, config.manifest.tools),
            tools: config.manifest.tools,
          });
        }
      }
      return { ...request, config: withCrossDaemonTools(request.config, launch, toolNames, targetServers) };
    } catch {
      return request;
    }
  };

  if (process.env.PASEO_CROSS_DAEMON_TEST_INJECTION === "1") {
    server.handle(relayCarrierTestInjectionTrigger, async ({ peer, target, provider }) => {
      const offer = parseConnectionOfferFromUrl(peer.link);
      if (!offer || offer.serverId !== peer.serverId) throw new RelayCarrierError("unavailable", "test peer is not a paired relay peer");
      if (testInjectionPeer && (testInjectionPeer.serverId !== peer.serverId || testInjectionPeer.link !== peer.link || testInjectionPeer.password !== peer.password)) {
        throw new RelayCarrierError("unavailable", "test peer is not the configured paired peer");
      }
      testInjectionPeer = peerSchema.parse(testInjectionPeer ?? peer);
      const configs = await syncConfiguredTargets();
      const manifest = configs.find((candidate) => candidate.name === target)?.manifest ?? null;
      const prepared = await prepareAgentRequest({ config: { provider, cwd: "/" } });
      const serverConfig = prepared.config.mcpServers?.[`relay-${target}`];
      return { server: serverConfig ? JSON.parse(JSON.stringify(serverConfig)) : null, tools: manifest?.tools ?? [] };
    });
  }

  // A plugin fault must not stop agents being created: they start without the cross-daemon tools.
  server.before("agent.create", async ({ request }) => prepareAgentRequest(request));

  server.handle(describeDaemon, async (_input, { paseo }) => {
    const { config } = await paseo.config.get();
    const own = await readOwnPeer(config.relay?.enabled === true);
    const { ownPassword } = await stores;
    return {
      serverId: own?.serverId ?? (await ownDaemon()).serverId,
      switchedOn: isSwitchedOn(await settings.read()),
      passwordSet: ownPassword.read() !== null,
      ...(ownPassword.isUnreadable() ? { passwordUnreadable: true as const } : {}),
    };
  });

  // The only way this daemon's link and password leave it: each grant names the one daemon it is for,
  // and this daemon's own settings decide which daemons get one.
  server.handle(grantAccess, async ({ to }, { paseo }) => {
    const { config } = await paseo.config.get();
    const own = await readOwnPeer(config.relay?.enabled === true);
    const password = (await stores).ownPassword.read();
    const switchedOnValues = switchedOnSettings(await settings.read());
    if (!own || !switchedOnValues) return { grants: [] };
    const peer = password ? { ...own, password } : own;
    const allowed = [...new Set(to)].filter((serverId) => serverId !== own.serverId && isPeerAllowed(switchedOnValues, serverId, "inbound"));
    return { grants: allowed.map((serverId) => ({ to: serverId, peer })) };
  });

  server.handle(setOwnPassword, async ({ password }) => {
    (await stores).ownPassword.write(password);
    return { passwordSet: password !== null };
  });

  server.handle(setPeers, async (input, { paseo }) => {
    const { peers } = await stores;
    const { config } = await paseo.config.get();
    const ownServerId = (await readOwnPeer(config.relay?.enabled === true))?.serverId ?? (await ownDaemon()).serverId;
    // Read the switch last, so a switch-off that lands during the awaits above is not overwritten.
    const next = peersToStore({ settings: switchedOnSettings(await settings.read()), ownServerId, stored: peers.read(), ...input });
    peers.write(next);
    return { stored: next.length };
  });

  server.handle(setPeerPassword, async ({ serverId, password }) => {
    (await stores).peerPasswords.write(serverId, password);
    return { passwordSet: password !== null };
  });

  server.handle(listPeers, async () => {
    const { peers, peerPasswords } = await stores;
    const passwordsSetHere = peerPasswords.read();
    const unreadableHere = new Set(peerPasswords.unreadableServerIds());
    const passwordSource = (peer: Peer): PeerPasswordSource => {
      if (peer.password) return "announced";
      if (passwordsSetHere[peer.serverId]) return "set-here";
      return unreadableHere.has(peer.serverId) ? "unreadable" : "none";
    };
    return { peers: peers.read().map((peer) => ({ serverId: peer.serverId, name: peer.name, password: passwordSource(peer) })) };
  });

  dropPeersNotAllowed().catch((error: unknown) => console.error("cross-daemon: could not drop peers at start", error));
  refreshConfiguredTargets().catch((error: unknown) => console.error("cross-daemon: could not load target registrations", error));
  const unsubscribe = settings.subscribe(async (state) => {
    await dropPeersNotAllowed();
  });
  return async () => {
    unsubscribe();
    (await toolServer).stop();
  };
}
