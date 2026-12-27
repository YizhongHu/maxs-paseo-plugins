import { join } from "node:path";
import type { PluginBeforeRequests, PluginHandlerContext, PluginServerContext } from "@getpaseo/plugin/server";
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
  type CrossDaemonSettings,
} from "../shared/cross-daemon.shared";
import { withCrossDaemonTools, type InjectedTargetServer, type ProviderMetadata } from "./agent-injection.server";
import { assignRelayServerNames } from "./relay-server-name.server";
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
import { installTargetProxy, installToolProxy, isToolProxyReady } from "./tool-proxy.server";
import { serveTools, type TargetCall } from "./tool-socket.server";
import { createTools, type DaemonIdentity } from "./tools.server";
import { parseHostConnectionOffer } from "./host-runtime.server";
import {
  assertLocalRelayCarrierCompatibility,
  createPeerDaemonClient,
  createRelayCarrier,
  createRelayCompatibilityCache,
  formatLocalUnverifiedWarning,
  handleRelayCarrierRequest,
  relayCarrierErrorReply,
  RelayCarrierError,
  type RelayCarrierClientFactory,
  type RelayCarrierHandler,
  type RelayCarrierHostProbe,
  type SelfTestObservation,
} from "./relay-carrier.server";
import {
  readRelayStatus,
  toRelayStatusPeer,
  writeRelayStatus,
  type RelayStatus,
  type RelayStatusLocal,
  type RelayStatusPeer,
} from "./relay-status.server";
import {
  CROSS_DAEMON_PLUGIN_VERSION,
  hasCarrierProtocolOverlap,
  RELAY_CARRIER_HELLO_OPERATION,
  RELAY_CARRIER_PROTOCOL_RANGE,
  RELAY_COMPATIBILITY,
  relayCarrierHelloRequestSchema,
  relayCarrierRpc,
  relayCarrierTestHelloTrigger,
  relayCarrierTestPolicyTrigger,
  relayCarrierTestTargetTrigger,
  relayCarrierTestTrigger,
  type RelayCarrierHelloReply,
  type RelayCompatibility,
} from "../shared/relay-carrier.shared";
import { createRemoteTargetClient, targetRelayHandler, type RemoteTargetClient, type TargetExecutor, type TargetRegistry } from "./target-registry.server";
import { targetManifestSchema, targetResponseSchema } from "../shared/target-registry.shared";
import { readLocalTargetConfig, TargetConfigFileError } from "./target-config-file.server";
import { isRemoteTargetManifestValid, readRemoteTargetManifests, remoteTargetKey, remoteTargetPairFromKey, remoteTargetPairKey, writeRemoteTargetManifests, type RemoteTargetManifest } from "./remote-target-manifests.server";
import { tunnelHttpCloseRpc, tunnelHttpPullRpc, tunnelHttpRpc } from "../shared/http-tunnel.shared";
import { createHttpTunnelForwarder } from "./http-tunnel-forwarder.server";
import { createHttpTunnelListenerManager } from "./http-tunnel-listener.server";

const DELIVERY_INTERVAL_MS = 15_000;
export const REMOTE_TARGET_DISCOVERY_BUDGET_MS = 10_000;
export const REMOTE_TARGET_DISCOVERY_RETRY_COUNT = 2;
export const REMOTE_TARGET_DISCOVERY_BACKOFF_MS = [100, 500] as const;

function remoteTargetManifest(value: unknown): RemoteTargetManifest["manifest"] | undefined {
  const response = targetResponseSchema.safeParse(value);
  if (!response.success || typeof response.data.result !== "object" || response.data.result === null || !Array.isArray(Reflect.get(response.data.result, "tools"))) return undefined;
  const manifest = targetManifestSchema.safeParse({ version: response.data.manifest, tools: Reflect.get(response.data.result, "tools") });
  return manifest.success ? manifest.data : undefined;
}

async function withDiscoveryBudget<T>(promise: Promise<T>, budget: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new RelayCarrierError("timeout", "remote target discovery deadline expired", undefined, undefined, false)), budget);
  });
  try {
    return await Promise.race([promise, timeout]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

interface CrossDaemonDependencies {
  readOwnPeer(relayEnabled: boolean): Promise<Peer | null>;
  stateDir: Promise<string>;
  daemonSecretKey: Promise<Uint8Array>;
  cli: PaseoCli;
  ownDaemon(): Promise<DaemonIdentity>;
  relayHandler?: RelayCarrierHandler;
  targetExecutor?: TargetExecutor;
  targetRegistry?: TargetRegistry;
  remoteTargetClient?: RemoteTargetClient;
  pluginVersion?: string;
  compatibility?: RelayCompatibility;
  hostProbe?: RelayCarrierHostProbe;
  clientFactory?: RelayCarrierClientFactory;
  helloCacheTtlMs?: number;
  relayServerNameDigest?: (key: string) => string;
  watchTunnelConfig?: boolean;
}

async function sendVersionChangeNotification(
  server: PluginServerContext,
  title: string,
  summary: string,
): Promise<void> {
  const notifications = Reflect.get(server as object, "notifications");
  const send = typeof notifications === "object" && notifications !== null
    ? Reflect.get(notifications, "send")
    : undefined;
  if (typeof send !== "function") {
    console.info("cross-daemon: Paseo version notification unavailable");
    return;
  }
  try {
    const result: unknown = await Promise.resolve(send.call(notifications, {
      title,
      body: `cross-daemon relay check: ${summary}. Details: paseo plugin logs cross-daemon`,
      key: "cross-daemon-paseo-version",
    }));
    const status = typeof result === "object" && result !== null && typeof Reflect.get(result, "status") === "string"
      ? String(Reflect.get(result, "status"))
      : "sent";
    console.info(`cross-daemon: Paseo version notification ${status}`);
  } catch (error) {
    console.warn("cross-daemon: Paseo version notification failed", error instanceof Error ? error.message : String(error));
  }
}

type RemoteTargetBinding = { peer?: Peer; peerSelector: string; target: string; manifest: RemoteTargetManifest["manifest"] };
type RemoteTargetDiscoveryResult = { entry?: RemoteTargetManifest; terminal: boolean };
type PendingRemoteTargetDiscovery = {
  generation: number;
  controller: AbortController;
  promise: Promise<RemoteTargetDiscoveryResult>;
};

function startToolServer(
  stateDir: string,
  { peers, peerPasswords }: PasswordStores,
  { cli, ownDaemon, targetCall }: Pick<CrossDaemonDependencies, "cli" | "ownDaemon"> & { targetCall?: TargetCall },
) {
  const queue = createMessageQueue(stateDir);
  const watches = createWatchList(stateDir);
  const readPeers = () => withPeerPasswords(peers.read(), peerPasswords.read());
  const messenger = createMessenger({ queue, watches, readPeers, cli });
  const lifecycle = createAgentLifecycle({ cli, watches, startedAgents: createStartedAgents(stateDir) });
  const tools = createTools({ readPeers, cli, messenger, lifecycle, ownDaemon });
  const socketPath = join(stateDir, "tools.sock");
  const stopServing = serveTools(socketPath, tools, undefined, targetCall);
  const stopDelivering = startDeliveryWorker(messenger, DELIVERY_INTERVAL_MS);
  const proxyPath = installToolProxy(stateDir, { socketPath, tools: tools.definitions });
  const stop = () => {
    stopServing();
    stopDelivering();
  };
  return {
    launch: { command: process.execPath, proxyPath },
    toolNames: tools.definitions.map((tool) => tool.name),
    targetProxy: (target: string, targetTools: readonly unknown[], expectedManifest?: string) => installTargetProxy(stateDir, { socketPath, target, tools: targetTools, expectedManifest }),
    stop,
  };
}

export function registerCrossDaemon(
  server: PluginServerContext,
  { readOwnPeer, stateDir, daemonSecretKey, cli, ownDaemon, relayHandler, targetExecutor, targetRegistry, remoteTargetClient, pluginVersion, compatibility, hostProbe, clientFactory, helloCacheTtlMs, relayServerNameDigest, watchTunnelConfig }: CrossDaemonDependencies,
) {
  const settings = server.registerSettings(crossDaemonSettings);
  const stores = Promise.all([stateDir, daemonSecretKey]).then(([dir, key]) => openPasswordStores(dir, key));
  const compatibilityCache = createRelayCompatibilityCache(helloCacheTtlMs);
  const receiverWarnedVersions = new Set<string>();
  const warnedToolNameBudgets = new Set<string>();
  const activeCompatibility = compatibility ?? RELAY_COMPATIBILITY;
  const activePluginVersion = pluginVersion ?? CROSS_DAEMON_PLUGIN_VERSION;
  const startupTestedPeerIds = new Set<string>();
  let stopped = false;
  let statusWriteQueue: Promise<void> = Promise.resolve();
  let observationWriteQueue: Promise<void> = Promise.resolve();
  const enqueueStatusUpdate = (dir: string, update: (current: RelayStatus | undefined) => RelayStatus): Promise<void> => {
    const next = statusWriteQueue.then(() => {
      if (stopped) return;
      const current = readRelayStatus(dir);
      writeRelayStatus(dir, update(current));
    });
    statusWriteQueue = next.catch(() => {});
    return next;
  };
  const resolveLocalDaemonVersion = async (): Promise<string | null> => {
    if (process.env.PASEO_DAEMON_VERSION) return process.env.PASEO_DAEMON_VERSION;
    try {
      return (await ownDaemon()).version ?? null;
    } catch {
      return null;
    }
  };
  let startupCheckPromise: Promise<void> = Promise.resolve();
  const recordSelfTestObservation = (observation: SelfTestObservation): Promise<void> => {
    const queued = Promise.all([startupCheckPromise, observationWriteQueue]).then(async () => {
      if (stopped) return;
      const dir = await stateDir;
      if (stopped) return;
      await enqueueStatusUpdate(dir, (current) => {
        const local: RelayStatusLocal = {
          paseo: observation.local.version,
          plugin: activePluginVersion,
          probe: observation.local.probe,
          checkedAt: observation.checkedAt,
          ...(observation.local.reason ? { reason: observation.local.reason } : {}),
          ...(observation.local.warnUnverified ? { warnUnverified: true } : {}),
          ...(observation.local.warning ? { warning: observation.local.warning } : {}),
        };
        const peerEntry = toRelayStatusPeer({
          serverId: observation.peer.serverId,
          name: observation.peer.name,
          paseo: observation.outcome.paseo,
          result: observation.outcome.result,
          reason: observation.outcome.reason,
          protocol: observation.outcome.protocol,
          checkedAt: observation.checkedAt,
          warnUnverified: observation.outcome.warnUnverified,
          warning: observation.outcome.warning,
        });
        return {
          local,
          previousPaseo: current?.previousPaseo ?? null,
          peers: {
            ...(current?.peers ?? {}),
            [observation.peer.serverId]: peerEntry,
          },
        };
      });
    });
    observationWriteQueue = queued.catch(() => {});
    return queued;
  };
  const relayCarrier = createRelayCarrier({
    ...(clientFactory ? { clientFactory } : {}),
    ...(compatibility ? { compatibility } : {}),
    ...(hostProbe ? { hostProbe } : {}),
    compatibilityCache,
    pluginVersion: activePluginVersion,
    resolveDaemonVersion: resolveLocalDaemonVersion,
    onSelfTest: recordSelfTestObservation,
  });
  const httpTunnelForwarder = createHttpTunnelForwarder({
    stateDir,
    readSwitchedOnSettings: async () => switchedOnSettings(await settings.read()),
    assertLocalCompatibility: async () => {
      const localCompat = await assertLocalRelayCarrierCompatibility({
        daemonVersion: await resolveLocalDaemonVersion(),
        compatibility: activeCompatibility,
        hostProbe,
      });
      if (localCompat.warnUnverified && !receiverWarnedVersions.has(localCompat.version) && !compatibilityCache.hasWarned(`local:${localCompat.version}`)) {
        receiverWarnedVersions.add(localCompat.version);
        compatibilityCache.markWarned(`local:${localCompat.version}`, "");
        console.warn(formatLocalUnverifiedWarning(localCompat.version, activeCompatibility.verifiedPaseoVersions));
      }
    },
  });
  const httpTunnelListener = createHttpTunnelListenerManager({
    stateDir,
    readSwitchedOnSettings: async () => switchedOnSettings(await settings.read()),
    readPeers: async () => {
      const opened = await stores;
      return withPeerPasswords(opened.peers.read(), opened.peerPasswords.read());
    },
    ownDaemon,
    ...(clientFactory ? { clientFactory } : {}),
    ...(compatibility ? { compatibility } : {}),
    compatibilityCache,
    ...(hostProbe ? { hostProbe } : {}),
    resolveDaemonVersion: resolveLocalDaemonVersion,
    pluginVersion: activePluginVersion,
    ...(watchTunnelConfig !== undefined ? { watchConfig: watchTunnelConfig } : {}),
  });
  let testPeer: Peer | undefined;
  const remoteTargetBindings = new Map<string, RemoteTargetBinding>();
  const pendingRemoteTargetDiscoveries = new Map<string, PendingRemoteTargetDiscovery>();
  let invalidatedRemoteTargetKeys = new Set<string>();
  let remoteTargetGeneration = 0;
  let remoteTargetAbort = new AbortController();
  const pruneRemoteTargetCache = async (next: CrossDaemonSettings | null, generation: number) => {
    if (stopped || generation !== remoteTargetGeneration) return;
    const dir = await stateDir;
    if (stopped || generation !== remoteTargetGeneration) return;
    const selected = new Set((next?.remoteTargets ?? []).map((selection) => remoteTargetPairKey(selection.peer, selection.target)));
    const cached = readRemoteTargetManifests(dir);
    const retained = cached.filter((entry) => selected.has(remoteTargetPairKey(entry.peer, entry.target)));
    if (retained.length !== cached.length) writeRemoteTargetManifests(dir, retained);
  };
  const invalidateRemoteTargets = (next?: CrossDaemonSettings | null) => {
    invalidatedRemoteTargetKeys = new Set([...remoteTargetBindings].flatMap(([key, binding]) => {
      const selected = next?.remoteTargets.some((candidate) => remoteTargetPairKey(candidate.peer, candidate.target) === key) === true;
      return !selected || (binding.peer !== undefined && next !== null && next !== undefined && !isPeerAllowed(next, binding.peer.serverId, "outbound")) ? [key] : [];
    }));
    remoteTargetGeneration += 1;
    remoteTargetBindings.clear();
    remoteTargetAbort.abort();
    remoteTargetAbort = new AbortController();
    void pruneRemoteTargetCache(next ?? null, remoteTargetGeneration).catch((error: unknown) => console.error("cross-daemon: could not prune remote target cache", error));
  };
  const remoteTargetIsSelected = (settingsState: CrossDaemonSettings, pairKey: string, binding: { peer?: Peer; peerSelector: string; target: string }) => {
    const selection = settingsState.remoteTargets.find((candidate) => remoteTargetPairKey(candidate.peer, candidate.target) === pairKey);
    return selection !== undefined
      && selection.peer === binding.peerSelector
      && (binding.peer === undefined || isPeerAllowed(settingsState, binding.peer.serverId, "outbound"));
  };
  let targetSwitchAbort = new AbortController();
  const toolServer = Promise.all([stateDir, stores]).then(([dir, opened]) => startToolServer(dir, opened, { cli, ownDaemon,
    targetCall: async (request, _callerAgentId, callerSignal) => {
      const switchedOn = switchedOnSettings(await settings.read());
      if (switchedOn === null) {
        throw new RelayCarrierError("unavailable", "remote target forwarding is unavailable", undefined, undefined, false);
      }
      const pair = remoteTargetPairFromKey(request.request.target);
      const pairKey = pair ? remoteTargetPairKey(pair[0], pair[1]) : undefined;
      const binding = pairKey ? remoteTargetBindings.get(pairKey) : undefined;
      if (!pairKey || !binding || !isRemoteTargetManifestValid({ key: request.request.target, peer: binding.peerSelector, target: binding.target, manifest: binding.manifest })
        || !remoteTargetIsSelected(switchedOn, pairKey, binding)) {
        throw new RelayCarrierError("unknown-registration", "remote target is unknown or disabled", undefined, undefined, false);
      }
      if (request.request.expectedManifest && request.request.expectedManifest !== binding.manifest.version) {
        throw new RelayCarrierError("manifest-drift", "remote target manifest changed", undefined, undefined, false);
      }
      if (!binding.peer) throw new RelayCarrierError("unavailable", "remote target peer is unavailable", undefined, undefined, false);
      const remote = remoteTargetClient ?? createRemoteTargetClient(relayCarrier);
      const expectedManifest = binding.manifest.version;
      const callAbort = new AbortController();
      const bindingSignal = remoteTargetAbort.signal;
      const abort = () => callAbort.abort();
      callerSignal.addEventListener("abort", abort, { once: true });
      bindingSignal.addEventListener("abort", abort, { once: true });
      if (callerSignal.aborted || bindingSignal.aborted) callAbort.abort();
      try {
        return request.kind === "tools/list"
          ? await remote.listTools(binding.peer, binding.target, expectedManifest, callAbort.signal) as { manifest: string; result: unknown }
          : await remote.callTool(binding.peer, binding.target, request.request.name, request.request.arguments, expectedManifest, callAbort.signal) as { manifest: string; result: unknown };
      } finally {
        callerSignal.removeEventListener("abort", abort);
        bindingSignal.removeEventListener("abort", abort);
      }
    },
  }));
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
  const currentRemoteTargetPeer = (selection: { peer: string }, peers: Peer[]): Peer | undefined =>
    peers.find((candidate) => candidate.serverId === selection.peer || candidate.name === selection.peer);
  const isCurrentRemoteTargetSelection = async (selection: { peer: string; target: string }, generation: number): Promise<boolean> => {
    if (stopped || generation !== remoteTargetGeneration) return false;
    const switchedOn = switchedOnSettings(await settings.read());
    if (!switchedOn?.remoteTargets.some((candidate) => remoteTargetPairKey(candidate.peer, candidate.target) === remoteTargetPairKey(selection.peer, selection.target))) return false;
    const opened = await stores;
    const peer = currentRemoteTargetPeer(selection, withPeerPasswords(opened.peers.read(), opened.peerPasswords.read()));
    return peer !== undefined && isPeerAllowed(switchedOn, peer.serverId, "outbound");
  };
  const persistRemoteTargetManifest = async (entry: RemoteTargetManifest, generation: number, peer: Peer): Promise<void> => {
    if (!(await isCurrentRemoteTargetSelection(entry, generation))) return;
    const dir = await stateDir;
    if (!(await isCurrentRemoteTargetSelection(entry, generation))) return;
    const switchedOn = switchedOnSettings(await settings.read());
    if (!switchedOn) return;
    const selected = new Set(switchedOn.remoteTargets.map((selection) => remoteTargetPairKey(selection.peer, selection.target)));
    const cached = readRemoteTargetManifests(dir).filter((cachedEntry) => selected.has(remoteTargetPairKey(cachedEntry.peer, cachedEntry.target)) && cachedEntry.key !== entry.key);
    writeRemoteTargetManifests(dir, [...cached, entry]);
    remoteTargetBindings.set(remoteTargetPairKey(entry.peer, entry.target), { peer, peerSelector: entry.peer, target: entry.target, manifest: entry.manifest });
  };
  const removeRemoteTargetManifest = async (key: string, generation: number): Promise<void> => {
    if (stopped || generation !== remoteTargetGeneration) return;
    const dir = await stateDir;
    if (stopped || generation !== remoteTargetGeneration) return;
    const cached = readRemoteTargetManifests(dir);
    const retained = cached.filter((entry) => entry.key !== key);
    if (retained.length !== cached.length) writeRemoteTargetManifests(dir, retained);
  };
  const waitForDiscoveryBackoff = (delayMs: number, signal: AbortSignal): Promise<boolean> => new Promise((resolve) => {
    if (signal.aborted || stopped) { resolve(false); return; }
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve(true);
    }, delayMs);
    const abort = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", abort);
      resolve(false);
    };
    signal.addEventListener("abort", abort, { once: true });
  });
  const discoverRemoteTarget = (selection: { peer: string; target: string }, peer: Peer, generation: number): PendingRemoteTargetDiscovery => {
    const key = remoteTargetPairKey(selection.peer, selection.target);
    const existing = pendingRemoteTargetDiscoveries.get(key);
    if (existing) return existing;
    const controller = new AbortController();
    const parentSignal = remoteTargetAbort.signal;
    const abort = () => controller.abort();
    parentSignal.addEventListener("abort", abort, { once: true });
    const pending = {} as PendingRemoteTargetDiscovery;
    pending.generation = generation;
    pending.controller = controller;
    pending.promise = (async (): Promise<RemoteTargetDiscoveryResult> => {
      try {
        for (let attempt = 0; attempt <= REMOTE_TARGET_DISCOVERY_RETRY_COUNT; attempt += 1) {
          if (controller.signal.aborted || stopped) return { terminal: false };
          try {
            const remote = remoteTargetClient ?? createRemoteTargetClient(relayCarrier);
            const discovered = remoteTargetManifest(await remote.listTools(peer, selection.target, undefined, controller.signal));
            if (!discovered) throw new RelayCarrierError("unavailable", "remote target discovery reply was invalid", undefined, undefined, false);
            const entry = { key: remoteTargetKey(selection.peer, selection.target), peer: selection.peer, target: selection.target, manifest: discovered };
            await persistRemoteTargetManifest(entry, generation, peer);
            return { entry, terminal: false };
          } catch (error) {
            if (error instanceof RelayCarrierError && (error.code === "unknown-registration" || error.code === "manifest-drift")) {
              await removeRemoteTargetManifest(key, generation);
              remoteTargetBindings.delete(key);
              console.warn(`cross-daemon: remote target ${selection.target} is no longer approved`);
              return { terminal: true };
            }
            if (error instanceof RelayCarrierError && error.code === "version-mismatch") {
              console.warn(`cross-daemon: ${error.message}`);
              return { terminal: false };
            }
            if (attempt >= REMOTE_TARGET_DISCOVERY_RETRY_COUNT || !(await waitForDiscoveryBackoff(REMOTE_TARGET_DISCOVERY_BACKOFF_MS[attempt] ?? REMOTE_TARGET_DISCOVERY_BACKOFF_MS.at(-1)!, controller.signal))) return { terminal: false };
          }
        }
      } finally {
        parentSignal.removeEventListener("abort", abort);
      }
      return { terminal: false };
    })().catch((error: unknown) => {
      console.warn(`cross-daemon: remote target ${selection.target} discovery failed`, error instanceof Error ? error.message : String(error));
      return { terminal: false };
    }).finally(() => {
      if (pendingRemoteTargetDiscoveries.get(key) === pending) pendingRemoteTargetDiscoveries.delete(key);
    });
    pendingRemoteTargetDiscoveries.set(key, pending);
    return pending;
  };
  const refreshRemoteTargets = async (waitForDiscovery = true, initialStartup = false): Promise<RemoteTargetManifest[]> => {
    const switchedOn = switchedOnSettings(await settings.read());
    if (!switchedOn) {
      invalidateRemoteTargets(null);
      return [];
    }
    const dir = await stateDir;
    const generation = remoteTargetGeneration;
    const cached = readRemoteTargetManifests(dir).filter(isRemoteTargetManifestValid);
    const opened = await stores;
    const peers = withPeerPasswords(opened.peers.read(), opened.peerPasswords.read());
    const deadlineAt = waitForDiscovery ? Date.now() + REMOTE_TARGET_DISCOVERY_BUDGET_MS : 0;
    if (!remoteTargetClient && !waitForDiscovery) {
      if (initialStartup) {
        await startupCheckPromise;
        if (stopped) return [];
      }
      const startupPeers = new Map<string, Peer>();
      for (const selection of switchedOn.remoteTargets) {
        if (invalidatedRemoteTargetKeys.has(remoteTargetPairKey(selection.peer, selection.target))) continue;
        const peer = peers.find((candidate) => candidate.serverId === selection.peer || candidate.name === selection.peer);
        if (peer && isPeerAllowed(switchedOn, peer.serverId, "outbound") && !(initialStartup && startupTestedPeerIds.has(peer.serverId))) {
          startupPeers.set(peer.serverId, peer);
        }
      }
      await Promise.all([...startupPeers.values()].map(async (peer) => {
        const result = await relayCarrier.selfTest(peer).catch(() => undefined);
        if (result?.result === "fail" && result.reason) {
          console.warn(`cross-daemon: ${result.reason}`);
        }
      }));
    }
    const entries = await Promise.all(switchedOn.remoteTargets.map(async (selection) => {
      const key = remoteTargetKey(selection.peer, selection.target);
      const cachedEntry = cached.find((entry) => entry.key === key && entry.peer === selection.peer && entry.target === selection.target && isRemoteTargetManifestValid(entry));
      if (invalidatedRemoteTargetKeys.has(remoteTargetPairKey(selection.peer, selection.target))) return undefined;
      const peer = peers.find((candidate) => candidate.serverId === selection.peer || candidate.name === selection.peer);
      if (!peer) {
        if (cachedEntry) console.warn(`cross-daemon: remote target ${selection.target} is unavailable; using its cached manifest`);
        else console.warn(`cross-daemon: remote target ${selection.target} has no reachable peer or cached manifest`);
        return cachedEntry;
      }
      if (!isPeerAllowed(switchedOn, peer.serverId, "outbound")) return undefined;
      try {
        const pending = discoverRemoteTarget(selection, peer, generation);
        if (!waitForDiscovery) return cachedEntry;
        const remaining = deadlineAt - Date.now();
        if (remaining <= 0) throw new RelayCarrierError("timeout", "remote target discovery deadline expired", undefined, undefined, false);
        const result = await withDiscoveryBudget(pending.promise, remaining);
        if (!result.entry && !result.terminal && cachedEntry) console.warn(`cross-daemon: remote target ${selection.target} discovery failed; using its cached manifest`);
        if (!result.entry && !result.terminal && !cachedEntry) console.warn(`cross-daemon: remote target ${selection.target} discovery failed; no server was injected`);
        return result.entry ?? (result.terminal ? undefined : cachedEntry);
      } catch (error) {
        if (cachedEntry) {
          console.warn(`cross-daemon: remote target ${selection.target} discovery failed; using its cached manifest`);
          return cachedEntry;
        }
        console.warn(`cross-daemon: remote target ${selection.target} discovery failed; no server was injected`);
        return undefined;
      }
    }));
    if (stopped || generation !== remoteTargetGeneration) return [];
    const valid = entries.filter((entry): entry is RemoteTargetManifest => entry !== undefined);
    remoteTargetBindings.clear();
    for (const entry of valid) {
      const peer = currentRemoteTargetPeer(entry, peers);
      remoteTargetBindings.set(remoteTargetPairKey(entry.peer, entry.target), { peer, peerSelector: entry.peer, target: entry.target, manifest: entry.manifest });
    }
    if (waitForDiscovery) writeRemoteTargetManifests(dir, valid);
    return valid;
  };
  const dropPeersNotAllowed = async () => {
    const { peers } = await stores;
    const switchedOnValues = switchedOnSettings(await settings.read());
    peers.keepOnly((serverId) => switchedOnValues !== null && isPeerAllowed(switchedOnValues, serverId, "outbound"));
  };

  // This is the sole receiver entry point for the carrier. carrier.hello is always
  // registered whenever the plugin loads; target operations remain gated by the switch.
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
    if (operation !== RELAY_CARRIER_HELLO_OPERATION) {
      await refreshConfiguredTargets();
    }
    const daemon = await ownDaemon();
    try {
      const localCompat = await assertLocalRelayCarrierCompatibility({
        daemonVersion: process.env.PASEO_DAEMON_VERSION || (daemon.version ?? null),
        compatibility: activeCompatibility,
        hostProbe,
      });
      if (localCompat.warnUnverified && !receiverWarnedVersions.has(localCompat.version) && !compatibilityCache.hasWarned(`local:${localCompat.version}`)) {
        receiverWarnedVersions.add(localCompat.version);
        compatibilityCache.markWarned(`local:${localCompat.version}`, "");
        console.warn(formatLocalUnverifiedWarning(localCompat.version, activeCompatibility.verifiedPaseoVersions));
      }
    } catch (error) {
      const code = error instanceof RelayCarrierError ? error.code : "version-mismatch";
      const detail = error instanceof RelayCarrierError ? error.message : String(error);
      console.error(`cross-daemon: ${detail}`);
      return relayCarrierErrorReply(requestId, code, "relay carrier compatibility check failed");
    }
    const ensureTargetRelayEnabled = async () => {
      if (switchedOnSettings(await settings.read()) === null) {
        throw new RelayCarrierError("unavailable", "relay operation is unavailable", undefined, undefined, false);
      }
    };
    const targetHandler = targetExecutor ? targetRelayHandler(targetExecutor, ensureTargetRelayEnabled, targetSwitchAbort.signal) : undefined;
    const handleHello = (request: Parameters<RelayCarrierHandler>[0]): RelayCarrierHelloReply => {
      if (request.mutating) {
        throw new RelayCarrierError("malformed", "carrier.hello must not be mutating", undefined, undefined, false);
      }
      const parsed = relayCarrierHelloRequestSchema.safeParse(request.payload);
      if (!parsed.success) {
        throw new RelayCarrierError("malformed", "invalid carrier.hello request", undefined, undefined, false);
      }
      if (!hasCarrierProtocolOverlap(parsed.data.protocol, RELAY_CARRIER_PROTOCOL_RANGE)) {
        throw new RelayCarrierError("version-mismatch", "no shared carrier protocol", undefined, undefined, false);
      }
      return {
        nonce: parsed.data.nonce,
        serverId: daemon.serverId,
        protocol: RELAY_CARRIER_PROTOCOL_RANGE,
        plugin: pluginVersion ?? CROSS_DAEMON_PLUGIN_VERSION,
        paseo: daemon.version ?? "unknown",
        operations: [
          RELAY_CARRIER_HELLO_OPERATION,
          ...(targetHandler ? ["mcp.tools/list", "mcp.tools/call"] : []),
        ],
      };
    };
    const handler: RelayCarrierHandler = async (request, context) => {
      if (request.operation === RELAY_CARRIER_HELLO_OPERATION) {
        return handleHello(request);
      }
      if (request.operation === "mcp.tools/list" || request.operation === "mcp.tools/call") {
        if (!targetHandler) throw new RelayCarrierError("unavailable", "relay operation is unavailable", undefined, undefined, false);
        return targetHandler(request, context);
      }
      if (relayHandler) return relayHandler(request, context);
      throw new RelayCarrierError("unavailable", "relay operation is unavailable", undefined, undefined, false);
    };
    return handleRelayCarrierRequest(input, handler);
  });

  server.handle(tunnelHttpRpc, (input) => httpTunnelForwarder.handleHttp(input));
  server.handle(tunnelHttpPullRpc, (input) => httpTunnelForwarder.handlePull(input));
  server.handle(tunnelHttpCloseRpc, (input) => httpTunnelForwarder.handleClose(input));

  if (process.env.PASEO_CROSS_DAEMON_TEST_ECHO === "1") {
    server.handle(relayCarrierTestTrigger, async ({ peer, payload }) => {
      const offer = await parseHostConnectionOffer(peer.link);
      if (!offer || offer.serverId !== peer.serverId) throw new RelayCarrierError("unavailable", "test peer is not a paired relay peer");
      if (testPeer && (testPeer.serverId !== peer.serverId || testPeer.link !== peer.link || testPeer.password !== peer.password)) {
        throw new RelayCarrierError("unavailable", "test peer is not the configured paired peer");
      }
      testPeer = peerSchema.parse(testPeer ?? peer);
      return relayCarrier.call(testPeer, "echo", payload, { deadlineAt: Date.now() + 15_000, mutating: false });
    });
    server.handle(relayCarrierTestHelloTrigger, async ({ peer }) => {
      const offer = await parseHostConnectionOffer(peer.link);
      if (!offer || offer.serverId !== peer.serverId) throw new RelayCarrierError("unavailable", "test peer is not a paired relay peer");
      return relayCarrier.selfTest(peer);
    });
  }

  if (process.env.PASEO_CROSS_DAEMON_TEST_TARGETS === "1") {
    server.handle(relayCarrierTestTargetTrigger, async ({ peer, request }) => {
      const offer = await parseHostConnectionOffer(peer.link);
      if (!offer || offer.serverId !== peer.serverId) throw new RelayCarrierError("unavailable", "test peer is not a paired relay peer");
      if (request.kind === "tools/list") return createRemoteTargetClient(relayCarrier).listTools(peer, request.request.target, request.request.expectedManifest);
      return createRemoteTargetClient(relayCarrier).callTool(peer, request.request.target, request.request.name, request.request.arguments, request.request.expectedManifest);
    });
    server.handle(relayCarrierTestPolicyTrigger, async ({ peer, action }) => {
      const offer = await parseHostConnectionOffer(peer.link);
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

  const readProviderMetadata = async (paseo: PluginHandlerContext["paseo"]): Promise<ProviderMetadata> => {
    try {
      const { config } = await paseo.config.get();
      return (config.providers ?? {}) as ProviderMetadata;
    } catch {
      return {};
    }
  };
  const warnAgentInjection = (message: string) => {
    if (message.includes("tool-name limit")) {
      if (warnedToolNameBudgets.has(message)) return;
      if (warnedToolNameBudgets.size >= 512) {
        const oldest = warnedToolNameBudgets.values().next().value;
        if (oldest !== undefined) warnedToolNameBudgets.delete(oldest);
      }
      warnedToolNameBudgets.add(message);
    }
    console.warn(message);
  };
  const prepareAgentRequest = async (request: PluginBeforeRequests["agent.create"], providerMetadata: ProviderMetadata = {}): Promise<PluginBeforeRequests["agent.create"]> => {
    try {
      const { launch, toolNames, targetProxy } = await toolServer;
      const targetServers: InjectedTargetServer[] = [];
      const manifests = await refreshRemoteTargets();
      const { names, skipped } = assignRelayServerNames(manifests, relayServerNameDigest);
      for (const { entry, serverName } of skipped) {
        console.warn(`cross-daemon: remote target ${entry.target} was not injected: its server name ${serverName} matches another remote target's`);
      }
      const injectedKeys = new Set<string>();
      for (const entry of manifests) {
        const serverName = names.get(entry.key);
        if (!serverName || injectedKeys.has(entry.key)) continue;
        injectedKeys.add(entry.key);
        try {
          const proxyPath = targetProxy(entry.key, entry.manifest.tools, entry.manifest.version);
          if (!isToolProxyReady(proxyPath)) {
            console.warn(`cross-daemon: remote target ${entry.target} proxy was not ready; no server was injected`);
            continue;
          }
          targetServers.push({
            serverName,
            target: entry.target,
            command: launch.command,
            proxyPath,
            tools: entry.manifest.tools,
          });
        } catch {
          console.warn(`cross-daemon: remote target ${entry.target} proxy installation failed; no server was injected`);
        }
      }
      return { ...request, config: withCrossDaemonTools(request.config, launch, toolNames, targetServers, providerMetadata, warnAgentInjection) };
    } catch {
      return request;
    }
  };

  // A plugin fault must not stop agents being created: they start without the cross-daemon tools.
  server.before("agent.create", async ({ request }, { paseo }) => prepareAgentRequest(request, await readProviderMetadata(paseo)));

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
    compatibilityCache.clear();
    httpTunnelListener.closeAllPool();
    return { stored: next.length };
  });

  server.handle(setPeerPassword, async ({ serverId, password }) => {
    (await stores).peerPasswords.write(serverId, password);
    httpTunnelListener.invalidatePeer(serverId);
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

  const runStartupVersionCheck = async (signal: AbortSignal): Promise<void> => {
    const [dir, opened, settingsState, resolvedVersion] = await Promise.all([
      stateDir,
      stores,
      settings.read(),
      resolveLocalDaemonVersion(),
    ]);
    if (stopped || signal.aborted) return;
    const checkedAt = new Date().toISOString();
    let localStatus: RelayStatusLocal;
    try {
      const localCompat = await assertLocalRelayCarrierCompatibility({
        daemonVersion: resolvedVersion,
        compatibility: activeCompatibility,
        hostProbe,
      });
      localStatus = {
        paseo: localCompat.version,
        plugin: activePluginVersion,
        probe: "ok",
        checkedAt,
        ...(localCompat.warnUnverified
          ? {
              warnUnverified: true,
              warning: formatLocalUnverifiedWarning(localCompat.version, activeCompatibility.verifiedPaseoVersions),
            }
          : {}),
      };
    } catch (error) {
      localStatus = {
        paseo: resolvedVersion,
        plugin: activePluginVersion,
        probe: "fail",
        checkedAt,
        reason: error instanceof RelayCarrierError ? (error.reason ?? error.message) : (error instanceof Error ? error.message : String(error)),
      };
    }
    if (stopped || signal.aborted) return;
    const existing = readRelayStatus(dir);
    if (existing && existing.local.paseo === localStatus.paseo) {
      await enqueueStatusUpdate(dir, (current) => ({
        local: localStatus,
        previousPaseo: current?.previousPaseo ?? existing.previousPaseo,
        peers: current?.peers ?? existing.peers,
      }));
      return;
    }

    const switchedOnValues = switchedOnSettings(settingsState);
    const storedPeers = withPeerPasswords(opened.peers.read(), opened.peerPasswords.read());
    const outboundPeers = switchedOnValues !== null
      ? storedPeers.filter((peer) => isPeerAllowed(switchedOnValues, peer.serverId, "outbound"))
      : [];
    const testedEntries = await Promise.all(outboundPeers.map(async (peer) => {
      startupTestedPeerIds.add(peer.serverId);
      const result = await relayCarrier.selfTest(peer, { signal, skipStatusUpdate: true });
      return [
        peer.serverId,
        toRelayStatusPeer({
          serverId: peer.serverId,
          name: peer.name,
          paseo: result.paseo,
          result: result.result,
          reason: result.reason,
          protocol: result.protocol,
          checkedAt: new Date().toISOString(),
          warnUnverified: result.warnUnverified,
          warning: result.warning,
        }),
      ] as const;
    }));
    if (stopped || signal.aborted) return;

    const testedPeers: Record<string, RelayStatusPeer> = Object.fromEntries(testedEntries);
    let passed = 0;
    let failed = 0;
    let unreachable = 0;
    for (const [, peerStatus] of testedEntries) {
      if (peerStatus.result === "pass" || peerStatus.result === "pass-legacy") passed += 1;
      else if (peerStatus.result === "fail") failed += 1;
      else unreachable += 1;
    }

    await enqueueStatusUpdate(dir, () => ({
      local: localStatus,
      previousPaseo: existing?.local.paseo ?? null,
      peers: testedPeers,
    }));
    if (stopped || signal.aborted) return;

    const summary = `${passed} passed, ${failed} failed, ${unreachable} unreachable`;
    const versionLabel = localStatus.paseo ?? "unknown";
    const alertLine = existing
      ? `cross-daemon: Paseo changed from ${existing.local.paseo ?? "unknown"} to ${versionLabel}; relay self-test: ${summary}`
      : `cross-daemon: recording Paseo ${versionLabel}; relay self-test: ${summary}`;
    console.info(alertLine);
    if (localStatus.warnUnverified && localStatus.warning && localStatus.paseo && !compatibilityCache.hasWarned(`local:${localStatus.paseo}`) && !receiverWarnedVersions.has(localStatus.paseo)) {
      receiverWarnedVersions.add(localStatus.paseo);
      compatibilityCache.markWarned(`local:${localStatus.paseo}`, "");
      console.warn(localStatus.warning);
    }
    const notificationTitle = existing ? `Paseo updated to ${versionLabel}` : `Paseo ${versionLabel} recorded`;
    await sendVersionChangeNotification(server, notificationTitle, summary);
  };

  dropPeersNotAllowed().catch((error: unknown) => console.error("cross-daemon: could not drop peers at start", error));
  refreshConfiguredTargets().catch((error: unknown) => console.error("cross-daemon: could not load target registrations", error));
  httpTunnelListener.reconcile().catch((error: unknown) => console.error("cross-daemon: could not start HTTP tunnel listeners", error));
  const startupAbort = new AbortController();
  startupCheckPromise = runStartupVersionCheck(startupAbort.signal)
    .catch((error: unknown) => console.error("cross-daemon: startup relay version check failed", error));
  const unsubscribe = settings.subscribe(async (state) => {
    const switchedOn = switchedOnSettings(state);
    invalidateRemoteTargets(switchedOn);
    if (switchedOnSettings(state) === null) {
      targetSwitchAbort.abort();
      httpTunnelForwarder.stopAllActive();
    } else if (targetSwitchAbort.signal.aborted) targetSwitchAbort = new AbortController();
    await dropPeersNotAllowed();
    await httpTunnelListener.reconcile();
    void refreshRemoteTargets(false).catch((error: unknown) => console.error("cross-daemon: could not warm remote targets", error));
  });
  void refreshRemoteTargets(false, true).catch((error: unknown) => console.error("cross-daemon: could not warm remote targets", error));
  return async () => {
    stopped = true;
    startupAbort.abort();
    compatibilityCache.clear();
    invalidateRemoteTargets(null);
    unsubscribe();
    httpTunnelForwarder.dispose();
    await httpTunnelListener.dispose();
    (await toolServer).stop();
  };
}
