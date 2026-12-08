import type { PluginBeforeRequests } from "@getpaseo/plugin/server";
import { TOOL_SERVER_NAME } from "../shared/message-format.shared";
import { toolNameViolations, toolNameWarning } from "./relay-server-name.server";

// Paseo compiles plugins against the SDK only, so the config type comes from there, not @getpaseo/protocol.
type AgentSessionConfig = PluginBeforeRequests["agent.create"]["config"];

export interface InjectedTargetServer {
  /** The MCP server name the agent sees, from relayServerName; also the server its grants name. */
  serverName: string;
  /** The remote target's registration name, for warnings. */
  target: string;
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

export function resolveProviderBase(provider: string, metadata: ProviderMetadata, seen = new Set<string>()): string | undefined {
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
  warn: (message: string) => void = console.warn,
): AgentSessionConfig {
  const providerBase = resolveProviderBase(config.provider, providerMetadata);
  const capabilities = providerBase ? PROVIDER_CAPABILITIES.get(providerBase) : undefined;
  if (!providerBase || !capabilities?.mcp) return config;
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
  const injectedTargets: { serverName: string; tools: string[] }[] = [];
  for (const target of targetServers) {
    if (!target.serverName || !target.tools.every(isToolDefinition)) continue;
    const { serverName } = target;
    // Never replace an agent-supplied server with the same name, and grant nothing for it.
    if (serverName in mcpServers) {
      warn(`cross-daemon: remote target ${target.target} was not injected: the agent already has an MCP server named ${serverName}, which is kept and gets no relay grants`);
      continue;
    }
    mcpServers[serverName] = {
      type: "stdio",
      command: target.command,
      args: [target.proxyPath],
      env: { ELECTRON_RUN_AS_NODE: "1" },
    };
    const tools = target.tools.map((tool) => tool.name);
    injectedTargets.push({ serverName, tools });
    // The provider, not this plugin, drops or renames a tool whose full name breaks its rule; say so.
    const warning = toolNameWarning(config.provider, providerBase, target.target, serverName, toolNameViolations(providerBase, serverName, tools));
    if (warning) warn(warning);
  }
  if (!capabilities.preapprove) return withServer;
  const preapproved = config.toolPolicy?.preapproved ?? [];
  const isGranted = (tool: string) => preapproved.some((grant) => grant.server === TOOL_SERVER_NAME && grant.tool === tool);
  const grants = toolNames.filter((tool) => !isGranted(tool)).map((tool) => ({ kind: "mcp" as const, server: TOOL_SERVER_NAME, tool }));
  const targetGrants = injectedTargets.flatMap(({ serverName: server, tools }) => tools
    .filter((tool) => !preapproved.some((grant) => grant.server === server && grant.tool === tool))
    .map((tool) => ({ kind: "mcp" as const, server, tool })));
  return { ...withServer, toolPolicy: { ...config.toolPolicy, preapproved: [...preapproved, ...grants, ...targetGrants] } };
}
