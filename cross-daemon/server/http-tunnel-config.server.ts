import { join } from "node:path";
import {
  isValidTunnelRequestPath,
  localTunnelConfigSchema,
  type HttpHeaderPair,
  type LocalTunnelConfig,
} from "../shared/http-tunnel.shared";
import { OwnerOnlyFileError, readOwnerOnlyFile } from "./owner-only-file.server";

export const TUNNEL_CONFIG_FILE = "tunnels.json";
export const TUNNEL_CONFIG_VERSION = 1 as const;

export const EMPTY_TUNNEL_CONFIG: LocalTunnelConfig = {
  version: TUNNEL_CONFIG_VERSION,
  enabled: false,
  listeners: [],
  routes: [],
};

export class HttpTunnelConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "HttpTunnelConfigError";
  }
}

export function tunnelConfigPath(stateDir: string): string {
  return join(stateDir, TUNNEL_CONFIG_FILE);
}

/**
 * Loads the owner-only HTTP tunnel configuration (`tunnels.json`) from `stateDir`.
 * Missing config disables the tunnel feature cleanly without altering cross-daemon behaviour.
 */
export function readLocalTunnelConfig(stateDir: string): LocalTunnelConfig {
  const file = tunnelConfigPath(stateDir);
  let text: string | undefined;
  try {
    text = readOwnerOnlyFile(file);
  } catch (error) {
    if (error instanceof OwnerOnlyFileError) {
      throw new HttpTunnelConfigError(error.message.replace("owner-only file", "tunnel configuration file"));
    }
    throw new HttpTunnelConfigError("tunnel configuration file is unreadable");
  }
  if (text === undefined) return EMPTY_TUNNEL_CONFIG;
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new HttpTunnelConfigError("tunnel configuration file is unreadable");
  }
  const result = localTunnelConfigSchema.safeParse(parsed);
  if (!result.success) {
    throw new HttpTunnelConfigError("tunnel configuration file is invalid");
  }
  return result.data;
}

const HOP_BY_HOP_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "trailers",
  "transfer-encoding",
  "upgrade",
]);

function connectionHeaderNames(rawHeaders: readonly string[]): Set<string> {
  const tokens = new Set<string>();
  for (let i = 0; i + 1 < rawHeaders.length; i += 2) {
    if (rawHeaders[i].toLowerCase() !== "connection") continue;
    for (const part of rawHeaders[i + 1].split(",")) {
      const name = part.trim().toLowerCase();
      if (name) tokens.add(name);
    }
  }
  return tokens;
}

const VALID_HEADER_NAME_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const INVALID_HEADER_VALUE_RE = /[^\t\x20-\x7e\x80-\xff]/;

/**
 * Preserves header ordering and case while dropping hop-by-hop framing headers.
 */
export function filterForwardHeaders(
  rawHeaders: readonly string[],
  options: { dropHost?: boolean; dropContentLength?: boolean } = {},
): HttpHeaderPair[] {
  const connectionTokens = connectionHeaderNames(rawHeaders);
  const filtered: HttpHeaderPair[] = [];
  for (let i = 0; i + 1 < rawHeaders.length; i += 2) {
    const name = rawHeaders[i];
    const value = rawHeaders[i + 1];
    const lower = name.toLowerCase();
    if (HOP_BY_HOP_HEADERS.has(lower) || connectionTokens.has(lower)) continue;
    if (options.dropHost && lower === "host") continue;
    if (options.dropContentLength && lower === "content-length") continue;
    if (!VALID_HEADER_NAME_RE.test(name) || INVALID_HEADER_VALUE_RE.test(value)) continue;
    filtered.push([name, value]);
  }
  return filtered;
}

export function filterIncomingPairHeaders(pairs: readonly HttpHeaderPair[]): HttpHeaderPair[] {
  const flat: string[] = [];
  for (const [name, value] of pairs) flat.push(name, value);
  return filterForwardHeaders(flat, { dropHost: true, dropContentLength: true });
}

/**
 * Resolves an incoming tunnel request path against an allowlisted loopback base URL
 * without permitting authority changes or path traversal above the configured base prefix.
 */
export function resolveTunnelTargetUrl(targetBaseUrl: string, requestPath: string): URL {
  if (!isValidTunnelRequestPath(requestPath)) {
    throw new Error("invalid tunnel request path");
  }
  const base = new URL(targetBaseUrl);
  const basePath = base.pathname.endsWith("/") ? base.pathname.slice(0, -1) : base.pathname;
  const normalizedPrefix = basePath === "" ? "/" : `${basePath}/`;
  const resolved = new URL(`${basePath}${requestPath}`, base.origin);
  if (resolved.origin !== base.origin) {
    throw new Error("tunnel request resolved outside target origin");
  }
  if (basePath !== "" && resolved.pathname !== basePath && !resolved.pathname.startsWith(normalizedPrefix)) {
    throw new Error("tunnel request escaped target base path");
  }
  return resolved;
}
