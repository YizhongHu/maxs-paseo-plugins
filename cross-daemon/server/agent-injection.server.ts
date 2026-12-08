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
export type ProviderMetadata = Readonly<Record<string, { extends?: string }>>;

const PROVIDER_CAPABILITIES = new Map<string, ProviderCapabilities>([
  ["claude", { mcp: true, preapprove: true }],
  ["codex", { mcp: true, preapprove: true }],
  ["opencode", { mcp: true, preapprove: false }],
  ["acp", { mcp: true, preapprove: false }],
  // Paseo 0.19.1 ships antigravity as a plugin ACP provider with no `extends` in daemon metadata.
  // Its ACP adapter forwards mcpServers to the agent, but offers no permission.tool_policy, so a
  // toolPolicy would make agent creation throw ToolPolicyUnsupportedError.
  ["antigravity", { mcp: true, preapprove: false }],
]);

function resolveProviderBase(provider: string, metadata: ProviderMetadata, seen = new Set<string>()): string | undefined {
  if (PROVIDER_CAPABILITIES.has(provider)) return provider;
  if (seen.has(provider)) return undefined;
  const parent = metadata[provider]?.extends;
  if (!parent) return undefined;
  seen.add(provider);
  return resolveProviderBase(parent, metadata, seen);
}

export function providerCapabilities(provider: string, metadata: ProviderMetadata = {}): ProviderCapabilities | undefined {
  const base = resolveProviderBase(provider, metadata);
  return base ? PROVIDER_CAPABILITIES.get(base) : undefined;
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
  providerMetadata: ProviderMetadata = {},
): AgentSessionConfig {
  const capabilities = providerCapabilities(config.provider, providerMetadata);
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
