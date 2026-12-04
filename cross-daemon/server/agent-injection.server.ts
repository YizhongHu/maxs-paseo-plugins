import type { PluginBeforeRequests } from "@getpaseo/plugin/server";
import { TOOL_SERVER_NAME } from "../shared/message-format.shared";

// Paseo compiles plugins against the SDK only, so the config type comes from there, not @getpaseo/protocol.
type AgentSessionConfig = PluginBeforeRequests["agent.create"]["config"];

export interface InjectedTargetServer {
  name: string;
  command: string;
  proxyPath: string;
  tools: readonly unknown[];
}

type ProviderCapabilities = { mcp: boolean; preapprove: boolean };

// These are full provider IDs, not substring matches. Paseo Accounts uses the same
// provider ID followed by its opaque account key; the anchored forms are kept here
// because the daemon passes those IDs to the create hook unchanged on some versions.
const ACCOUNT_PROVIDER_IDS: readonly { pattern: RegExp; capabilities: ProviderCapabilities }[] = [
  { pattern: /^claude-[A-Za-z0-9]+$/, capabilities: { mcp: true, preapprove: true } },
  { pattern: /^codex-[A-Za-z0-9]+$/, capabilities: { mcp: true, preapprove: true } },
];
const PROVIDER_CAPABILITIES = new Map<string, ProviderCapabilities>([
  ["claude", { mcp: true, preapprove: true }],
  ["codex", { mcp: true, preapprove: true }],
  ["opencode", { mcp: true, preapprove: false }],
  ["antigravity", { mcp: true, preapprove: false }],
]);

export function providerCapabilities(provider: string): ProviderCapabilities | undefined {
  const exact = PROVIDER_CAPABILITIES.get(provider);
  if (exact) return exact;
  return ACCOUNT_PROVIDER_IDS.find(({ pattern }) => pattern.test(provider))?.capabilities;
}

function isToolDefinition(value: unknown): value is { name: string; inputSchema: Record<string, unknown> } {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const record = value as Record<string, unknown>;
  return typeof record.name === "string" && record.name.length > 0
    && typeof record.inputSchema === "object" && record.inputSchema !== null && !Array.isArray(record.inputSchema);
}

export function withCrossDaemonTools(
  config: AgentSessionConfig,
  launch: { command: string; proxyPath: string },
  toolNames: readonly string[],
  targetServers: readonly InjectedTargetServer[] = [],
): AgentSessionConfig {
  const capabilities = providerCapabilities(config.provider);
  if (!capabilities?.mcp) return config;
  const mcpServers = { ...config.mcpServers };
  const withServer: AgentSessionConfig = {
    ...config,
    mcpServers,
  };
  mcpServers[TOOL_SERVER_NAME] = {
    type: "stdio",
    command: launch.command,
    args: [launch.proxyPath],
    // Paseo's desktop daemon runs under Electron, whose binary runs a script only in Node mode.
    env: { ELECTRON_RUN_AS_NODE: "1" },
  };
  const injectedTargetServers = new Set<string>();
  for (const target of targetServers) {
    if (!target.name || !target.tools.every(isToolDefinition)) continue;
    const serverName = `relay-${target.name}`;
    // Never replace an agent-supplied server with the same name.
    if (serverName in mcpServers) continue;
    mcpServers[serverName] = {
      type: "stdio",
      command: target.command,
      args: [target.proxyPath],
      env: { ELECTRON_RUN_AS_NODE: "1" },
    };
    injectedTargetServers.add(serverName);
  }
  if (!capabilities.preapprove) return withServer;
  const preapproved = config.toolPolicy?.preapproved ?? [];
  const isGranted = (tool: string) => preapproved.some((grant) => grant.server === TOOL_SERVER_NAME && grant.tool === tool);
  const grants = toolNames.filter((tool) => !isGranted(tool)).map((tool) => ({ kind: "mcp" as const, server: TOOL_SERVER_NAME, tool }));
  const targetGrants = targetServers.flatMap((target) => {
    if (!target.name || !target.tools.every(isToolDefinition)) return [];
    const server = `relay-${target.name}`;
    if (!injectedTargetServers.has(server)) return [];
    return target.tools
      .map((tool) => tool.name)
      .filter((tool) => !preapproved.some((grant) => grant.server === server && grant.tool === tool))
      .map((tool) => ({ kind: "mcp" as const, server, tool }));
  });
  return { ...withServer, toolPolicy: { ...config.toolPolicy, preapproved: [...preapproved, ...grants, ...targetGrants] } };
}
