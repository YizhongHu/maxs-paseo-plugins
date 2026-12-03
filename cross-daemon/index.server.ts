import type { PluginServerContext } from "@getpaseo/plugin/server";
import { join } from "node:path";
import { registerCrossDaemon } from "./server/cross-daemon.server";
import { createPaseoCli } from "./server/paseo-cli.server";
import { readDaemonSecretKey } from "./server/daemon-secret-key.server";
import { loadPaseoDaemon, resolvePaseoCli } from "./server/paseo-daemon.server";
import { createTargetExecutor, createTargetRegistry, installTestTargetsFromEnvironment } from "./server/target-registry.server";
import { RelayCarrierError } from "./server/relay-carrier.server";

// Registrations and credentials stay process-local and never enter a relay envelope.
export const laptopTargetRegistry = createTargetRegistry();
installTestTargetsFromEnvironment(laptopTargetRegistry);
const laptopTargetExecutor = createTargetExecutor({ registry: laptopTargetRegistry });

export default function contribute(server: PluginServerContext) {
  const daemon = loadPaseoDaemon();
  return registerCrossDaemon(server, {
    readOwnPeer: async (relayEnabled) => (await daemon).readOwnPeer(relayEnabled),
    stateDir: daemon.then(({ home }) => join(home, "plugin-data", "cross-daemon")),
    daemonSecretKey: daemon.then(({ home }) => readDaemonSecretKey(home)),
    // Found per call, so a daemon without the CLI still runs the switch and the sync.
    cli: {
      run: async (link, args, options) => createPaseoCli(resolvePaseoCli((await daemon).home)).run(link, args, options),
      runLocal: async (args, options) => createPaseoCli(resolvePaseoCli((await daemon).home)).runLocal(args, options),
    },
    ownDaemon: async () => (await daemon).readOwnIdentity(),
    // Used only by the opt-in laptop integration harness. It gives the real
    // daemon/plugin path a deterministic echo target without adding a product
    // target registry or forwarding arbitrary plugin calls.
    relayHandler: process.env.PASEO_CROSS_DAEMON_TEST_ECHO === "1"
      ? async (request) => {
          if (request.operation !== "echo") {
            throw new RelayCarrierError("unavailable", "relay operation is unavailable", undefined, undefined, false);
          }
          const identity = await (await daemon).readOwnIdentity();
          const requestedReplySize = typeof request.payload === "object" && request.payload !== null
            && Number.isSafeInteger(Reflect.get(request.payload, "replySizeBytes"))
            ? Reflect.get(request.payload, "replySizeBytes") as number
            : undefined;
          return {
            operation: request.operation,
            payload: requestedReplySize === undefined ? request.payload : "x".repeat(requestedReplySize),
            mutating: request.mutating,
            serverId: identity.serverId,
          };
        }
      : undefined,
    targetExecutor: laptopTargetExecutor,
    targetRegistry: laptopTargetRegistry,
  });
}
