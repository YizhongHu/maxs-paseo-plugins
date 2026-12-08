import { createHash } from "node:crypto";

// The MCP server name an agent sees for one remote target. Providers compose each tool's full name
// from the server name and the tool name, and some cap that length (antigravity at 64), so the name
// stays short: `relay-<slug>-<hash>`. The slug is the target name cut to 12 characters, for people
// reading tool lists. The hash is the start of the same SHA-256 digest of the structured key that
// names the target's proxy file (`target-proxy-<digest[:32]>.cjs`), so a server name can be matched
// to its proxy file. Routing never reads this name: the proxy carries the structured key itself.

export const RELAY_SERVER_PREFIX = "relay-";
const SLUG_LENGTH = 12;
export const RELAY_SERVER_HASH_LENGTH = 8;
export const RELAY_SERVER_COLLISION_HASH_LENGTH = 16;

/** SHA-256 hex of a structured target key: the same input and algorithm as targetProxyFileName. */
export function relayTargetKeyDigest(key: string): string {
  return createHash("sha256").update(key, "utf8").digest("hex");
}

function relaySlug(target: string): string {
  return target.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, SLUG_LENGTH).replace(/[-_]+$/, "");
}

export function relayServerName(
  key: string,
  target: string,
  hashLength = RELAY_SERVER_HASH_LENGTH,
  digest: (key: string) => string = relayTargetKeyDigest,
): string {
  const slug = relaySlug(target);
  const hash = digest(key).slice(0, hashLength);
  return slug ? `${RELAY_SERVER_PREFIX}${slug}-${hash}` : `${RELAY_SERVER_PREFIX}${hash}`;
}

export interface RelayServerEntry {
  key: string;
  target: string;
}

export interface RelayServerAssignment<T extends RelayServerEntry> {
  names: Map<string, string>;
  skipped: { entry: T; serverName: string }[];
}

/**
 * Names every entry. Entries whose short names collide all use the longer hash; an entry whose name
 * still matches an earlier entry's is skipped, so the first in input order keeps the name.
 */
export function assignRelayServerNames<T extends RelayServerEntry>(
  entries: readonly T[],
  digest: (key: string) => string = relayTargetKeyDigest,
): RelayServerAssignment<T> {
  const short = entries.map((entry) => relayServerName(entry.key, entry.target, RELAY_SERVER_HASH_LENGTH, digest));
  const counts = new Map<string, number>();
  for (const name of short) counts.set(name, (counts.get(name) ?? 0) + 1);
  const names = new Map<string, string>();
  const taken = new Set<string>();
  const skipped: { entry: T; serverName: string }[] = [];
  entries.forEach((entry, index) => {
    const serverName = (counts.get(short[index]) ?? 0) > 1
      ? relayServerName(entry.key, entry.target, RELAY_SERVER_COLLISION_HASH_LENGTH, digest)
      : short[index];
    if (taken.has(serverName) || names.has(entry.key)) {
      skipped.push({ entry, serverName });
      return;
    }
    taken.add(serverName);
    names.set(entry.key, serverName);
  });
  return { names, skipped };
}

export interface ToolNameRule {
  prefix: string;
  separator: string;
  maxLength: number;
  /** Characters the provider accepts in a composed name; absent when it rewrites them itself. */
  charset?: RegExp;
  effect: string;
}

const AGY_RULE: ToolNameRule = {
  prefix: "mcp_",
  separator: "_",
  maxLength: 64,
  charset: /^[a-zA-Z0-9_-]+$/,
  effect: "will not be visible",
};

// Measured for claude and antigravity; codex from its source. opencode and generic ACP agents are not
// measured, so they get the tightest known rule.
export const TOOL_NAME_RULES: Readonly<Record<string, ToolNameRule>> = {
  claude: { prefix: "mcp__", separator: "__", maxLength: 128, effect: "will not be visible" },
  codex: { prefix: "mcp__", separator: "__", maxLength: 128, effect: "will be renamed by Codex" },
  antigravity: AGY_RULE,
  opencode: AGY_RULE,
  acp: AGY_RULE,
};

export interface ToolNameViolation {
  tool: string;
  composed: string;
  length: number;
  limit: number;
}

export function toolNameViolations(providerBase: string, serverName: string, tools: readonly string[]): ToolNameViolation[] {
  const rule = TOOL_NAME_RULES[providerBase];
  if (!rule) return [];
  return tools.flatMap((tool) => {
    const composed = `${rule.prefix}${serverName}${rule.separator}${tool}`;
    const tooLong = composed.length > rule.maxLength;
    const badChars = rule.charset ? !rule.charset.test(composed) : false;
    return tooLong || badChars ? [{ tool, composed, length: composed.length, limit: rule.maxLength }] : [];
  });
}

export function toolNameWarning(
  provider: string,
  providerBase: string,
  target: string,
  serverName: string,
  violations: readonly ToolNameViolation[],
): string | undefined {
  const rule = TOOL_NAME_RULES[providerBase];
  if (!rule || violations.length === 0) return undefined;
  const providerLabel = provider === providerBase ? provider : `${provider} (${providerBase})`;
  const charset = rule.charset ? " or characters [A-Za-z0-9_-]" : "";
  const list = violations.map((violation) => `${violation.tool}=${violation.length}`).join(", ");
  return `cross-daemon: remote target ${target} server ${serverName}: ${violations.length} tool(s) exceed ${providerLabel} tool-name limit ${rule.maxLength}${charset} and ${rule.effect}: ${list}`;
}
