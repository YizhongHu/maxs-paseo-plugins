import { createRequire } from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

// Paseo compiles a plugin from its own folder, which has no node_modules after a git install, and it
// keeps only the plugin SDK, zod and Node builtins external. The running daemon's own packages
// (@getpaseo/client, @getpaseo/protocol, @getpaseo/server) are therefore loaded at runtime from the
// host, never imported by name. Paseo starts the plugin process from a script inside
// @getpaseo/server, so those packages resolve from process.argv[1].

type HostFunction = (...args: unknown[]) => unknown;

export function hasFunctions<Name extends string>(value: unknown, ...names: Name[]): value is Record<Name, HostFunction> {
  return typeof value === "object" && value !== null && names.every((name) => typeof Reflect.get(value, name) === "function");
}

function daemonRequire(): ReturnType<typeof createRequire> {
  return createRequire(process.argv[1] || join(process.cwd(), "package.json"));
}

async function importChecked<Name extends string>(specifier: string, path: string, names: Name[]) {
  const exports: unknown = await import(pathToFileURL(path).href);
  if (!hasFunctions(exports, ...names)) throw new Error(`${specifier} lacks ${names.join(", ")}`);
  return exports;
}

// Resolves only from the running daemon.
export async function importFromDaemon<Name extends string>(specifier: string, ...names: Name[]) {
  return importChecked(specifier, daemonRequire().resolve(specifier), names);
}

// Resolves from the running daemon first, then from the working directory (a source checkout with
// its devDependencies, as under Vitest).
export function resolveHostPackage(specifier: string): string {
  try {
    return daemonRequire().resolve(specifier);
  } catch {
    return createRequire(join(process.cwd(), "package.json")).resolve(specifier);
  }
}

export async function importHostPackage<Name extends string>(specifier: string, ...names: Name[]) {
  return importChecked(specifier, resolveHostPackage(specifier), names);
}

// The subset of @getpaseo/protocol's ConnectionOffer that cross-daemon reads.
export interface HostConnectionOffer {
  serverId: string;
  daemonPublicKeyB64: string;
  relay: { endpoint: string; useTls?: boolean };
}

// Returns null for a link without an `#offer=` fragment and throws for a malformed one, as the host does.
export async function parseHostConnectionOffer(link: string): Promise<HostConnectionOffer | null> {
  const offers = await importHostPackage("@getpaseo/protocol/connection-offer", "parseConnectionOfferFromUrl");
  return offers.parseConnectionOfferFromUrl(link) as HostConnectionOffer | null;
}

export async function buildHostRelayWebSocketUrl(params: { endpoint: string; useTls: boolean; serverId: string; role: "client" | "server" }): Promise<string> {
  const endpoints = await importHostPackage("@getpaseo/protocol/daemon-endpoints", "buildRelayWebSocketUrl");
  const url = endpoints.buildRelayWebSocketUrl(params);
  if (typeof url !== "string") throw new Error("@getpaseo/protocol/daemon-endpoints built no relay URL");
  return url;
}
