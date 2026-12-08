import { describe, expect, it } from "vitest";
import { withCrossDaemonTools, type ProviderMetadata } from "./agent-injection.server";
import { relayServerName } from "./relay-server-name.server";
import { remoteTargetKey } from "./remote-target-manifests.server";
import { targetProxyFileName } from "./tool-proxy.server";

const launch = { command: "/usr/local/bin/node", proxyPath: "/home/p/.paseo/plugin-data/cross-daemon/tool-proxy.cjs" };
// The shape Paseo 0.19.1 returns from config.get(): antigravity is a built-in plugin provider with no `extends`.
const realProviders = {
  antigravity: { enabled: true },
  "claude-account": { extends: "claude", label: "Claude (account)", description: "Claude account", env: {} },
  "codex-account": { extends: "codex", label: "Codex (account)", description: "Codex account", env: {} },
  deepagents: { extends: "acp", command: ["deepagents", "--acp"], enabled: false },
} as unknown as ProviderMetadata;
const accountProviders: ProviderMetadata = realProviders;
const exampleKey = remoteTargetKey("peer-7Hq2mZp9aBc", "example-target");
const SERVER = relayServerName(exampleKey, "example-target");
const relayTarget = { serverName: SERVER, target: "example-target", command: launch.command, proxyPath: "/tmp/target-proxy.cjs", tools: [{ name: "echo", inputSchema: { type: "object" } }] };

describe("withCrossDaemonTools", () => {
  it("gives a Claude agent the cross-daemon tool server", () => {
    const config = withCrossDaemonTools({ provider: "claude", cwd: "/repo" }, launch, ["list_daemons"]);
    expect(config.mcpServers?.["cross-daemon"]).toEqual({
      type: "stdio",
      command: "/usr/local/bin/node",
      args: [launch.proxyPath],
      env: { ELECTRON_RUN_AS_NODE: "1" },
    });
  });

  it("pre-approves the tools for Claude and Codex, so an unattended agent is not stopped by a permission prompt", () => {
    for (const provider of ["claude", "codex"]) {
      const config = withCrossDaemonTools({ provider, cwd: "/repo" }, launch, ["list_daemons", "list_agents"]);
      expect(config.toolPolicy?.preapproved).toEqual([
        { kind: "mcp", server: "cross-daemon", tool: "list_daemons" },
        { kind: "mcp", server: "cross-daemon", tool: "list_agents" },
      ]);
    }
  });

  it("gives OpenCode the tools without a tool policy, which would switch off its auto-accept", () => {
    const config = withCrossDaemonTools({ provider: "opencode", cwd: "/repo" }, launch, ["list_daemons"]);
    expect(config.mcpServers?.["cross-daemon"]).toBeDefined();
    expect(config.toolPolicy).toBeUndefined();
  });

  it("leaves other providers unchanged, since Paseo refuses to create them with these tools", () => {
    for (const provider of ["copilot", "pi", "cursor", "unknown-provider"]) {
      const original = { provider, cwd: "/repo" };
      expect(withCrossDaemonTools(original, launch, ["list_daemons"])).toBe(original);
    }
  });

  it("follows daemon-resolved account and ACP provider metadata", () => {
    for (const provider of ["claude-account", "codex-account", "deepagents"]) {
      const config = withCrossDaemonTools({ provider, cwd: "/repo" }, launch, ["list_daemons"], [], accountProviders);
      expect(config.mcpServers?.["cross-daemon"]).toBeDefined();
    }
  });

  it("gives account providers the relay servers and their grants", () => {
    for (const provider of ["claude-account", "codex-account"]) {
      const config = withCrossDaemonTools({ provider, cwd: "/repo" }, launch, ["list_daemons"], [relayTarget], realProviders);
      expect(config.mcpServers?.[SERVER]).toBeDefined();
      expect(config.toolPolicy?.preapproved).toEqual([
        { kind: "mcp", server: "cross-daemon", tool: "list_daemons" },
        { kind: "mcp", server: SERVER, tool: "echo" },
      ]);
    }
  });

  it("gives antigravity the tools and relay servers without a tool policy, with real or empty metadata", () => {
    for (const metadata of [realProviders, {}]) {
      const config = withCrossDaemonTools({ provider: "antigravity", cwd: "/repo" }, launch, ["list_daemons"], [relayTarget], metadata);
      expect(config.mcpServers?.["cross-daemon"]).toBeDefined();
      expect(config.mcpServers?.[SERVER]).toEqual({
        type: "stdio",
        command: launch.command,
        args: ["/tmp/target-proxy.cjs"],
        env: { ELECTRON_RUN_AS_NODE: "1" },
      });
      expect(config.toolPolicy).toBeUndefined();
    }
  });

  it("passes an antigravity agent's own tool policy through without adding grants", () => {
    const toolPolicy = { preapproved: [{ kind: "mcp" as const, server: "github", tool: "search" }] };
    const config = withCrossDaemonTools({ provider: "antigravity", cwd: "/repo", toolPolicy }, launch, ["list_daemons"], [relayTarget], realProviders);
    expect(config.mcpServers?.[SERVER]).toBeDefined();
    expect(config.toolPolicy).toBe(toolPolicy);
  });

  it("does not overwrite an antigravity agent's server with the same registration name", () => {
    const existing = { type: "stdio" as const, command: "existing" };
    const config = withCrossDaemonTools(
      { provider: "antigravity", cwd: "/repo", mcpServers: { [SERVER]: existing } }, launch, ["list_daemons"], [relayTarget], realProviders, () => {},
    );
    expect(config.mcpServers?.[SERVER]).toBe(existing);
  });

  it("rejects a lookalike provider that is absent from daemon metadata", () => {
    for (const provider of ["codex-imaginary", "antigravity-imaginary", "Antigravity", "antigravityx"]) {
      const original = { provider, cwd: "/repo" };
      expect(withCrossDaemonTools(original, launch, ["list_daemons"], [relayTarget], accountProviders)).toBe(original);
    }
  });

  it("fails closed for account providers when daemon metadata is unavailable", () => {
    const original = { provider: "claude-account", cwd: "/repo" };
    expect(withCrossDaemonTools(original, launch, ["list_daemons"], [relayTarget], {})).toBe(original);
  });

  it("adds one server per enabled registration with exact discovered tools and approvals", () => {
    const tools = [
      { name: "lookup", description: "Read an item", inputSchema: { type: "object", properties: { id: { type: "string" } } } },
      { name: "update", inputSchema: { type: "object", required: ["value"] } },
    ];
    const config = withCrossDaemonTools(
      { provider: "claude", cwd: "/repo", mcpServers: { github: { type: "stdio", command: "gh-mcp" } } },
      launch,
      ["list_daemons"],
      [{ serverName: SERVER, target: "example-target", command: launch.command, proxyPath: "/tmp/target-proxy.cjs", tools }],
    );
    expect(config.mcpServers?.github).toEqual({ type: "stdio", command: "gh-mcp" });
    expect(config.mcpServers?.[SERVER]).toEqual({
      type: "stdio",
      command: launch.command,
      args: ["/tmp/target-proxy.cjs"],
      env: { ELECTRON_RUN_AS_NODE: "1" },
    });
    expect(config.toolPolicy?.preapproved).toContainEqual({ kind: "mcp", server: SERVER, tool: "lookup" });
    expect(config.toolPolicy?.preapproved).toContainEqual({ kind: "mcp", server: SERVER, tool: "update" });
  });

  it("does not overwrite an agent server with the same registration name", () => {
    const existing = { type: "stdio" as const, command: "existing" };
    const config = withCrossDaemonTools(
      { provider: "opencode", cwd: "/repo", mcpServers: { [SERVER]: existing } },
      launch,
      ["list_daemons"],
      [{ serverName: SERVER, target: "example-target", command: launch.command, proxyPath: "/tmp/target-proxy.cjs", tools: [{ name: "lookup", inputSchema: {} }] }],
      {},
      () => {},
    );
    expect(config.mcpServers?.[SERVER]).toBe(existing);
    expect(config.toolPolicy).toBeUndefined();
  });

  it("keeps the agent's other tool servers and approvals, without granting a tool twice", () => {
    const github = { type: "stdio" as const, command: "gh-mcp" };
    const grant = { kind: "mcp" as const, server: "github", tool: "search" };
    const ours = { kind: "mcp" as const, server: "cross-daemon", tool: "list_daemons" };
    const config = withCrossDaemonTools(
      { provider: "claude", cwd: "/repo", mcpServers: { github }, toolPolicy: { preapproved: [grant, ours] } },
      launch,
      ["list_daemons"],
    );
    expect(config.mcpServers?.github).toBe(github);
    expect(config.toolPolicy?.preapproved).toEqual([grant, ours]);
  });

  // A target shaped like a real deployment: 16 real-length tool names and a 16-character peer id.
  const TO_TOOLS = [
    "manage_project_config", "manage_plan_documents", "manage_dependencies", "query_dependencies", "get_blocked_items",
    "create_work_tree", "get_next_status", "get_next_item", "complete_tree", "manage_items", "manage_notes", "advance_item",
    "query_items", "query_notes", "get_context", "claim_item",
  ];
  const toKey = remoteTargetKey("peer-7Hq2mZp9aBc", "work-item-tracker");
  const toTarget = (tools: string[]) => ({
    serverName: relayServerName(toKey, "work-item-tracker"),
    target: "work-item-tracker",
    command: launch.command,
    proxyPath: `/state/${targetProxyFileName(toKey)}`,
    tools: tools.map((name) => ({ name, inputSchema: { type: "object" } })),
  });

  it("names the mcpServers entry and every grant with the one assigned server name", () => {
    const config = withCrossDaemonTools({ provider: "claude", cwd: "/repo" }, launch, [], [toTarget(TO_TOOLS)], {}, () => {});
    expect(Object.keys(config.mcpServers ?? {})).toEqual(["cross-daemon", "relay-work-item-tr-f1de8c51"]);
    expect(config.mcpServers?.["relay-work-item-tr-f1de8c51"]).toMatchObject({ args: [`/state/${targetProxyFileName(toKey)}`] });
    const grantServers = new Set(config.toolPolicy?.preapproved?.map((grant) => grant.server));
    expect(grantServers).toEqual(new Set(["relay-work-item-tr-f1de8c51"]));
    expect(config.toolPolicy?.preapproved).toHaveLength(16);
  });

  it("warns about no tool of a realistic target for any provider", () => {
    const providers = { "claude-tbp5e": { extends: "claude" }, deepagents: { extends: "acp" } } as ProviderMetadata;
    for (const provider of ["claude", "codex", "antigravity", "opencode", "claude-tbp5e", "deepagents"]) {
      const warnings: string[] = [];
      const config = withCrossDaemonTools({ provider, cwd: "/repo" }, launch, [], [toTarget(TO_TOOLS)], providers, (message) => warnings.push(message));
      expect(config.mcpServers?.["relay-work-item-tr-f1de8c51"]).toBeDefined();
      expect(warnings).toEqual([]);
    }
  });

  it("warns once per server about tools whose full name breaks the provider rule, and still injects every tool", () => {
    const long = "manage_plan_documents_with_an_intentionally_overlong_name_xy";
    expect(long.length).toBeGreaterThanOrEqual(60);
    const tools = [...TO_TOOLS, long];
    const antigravityWarnings: string[] = [];
    const agy = withCrossDaemonTools({ provider: "antigravity", cwd: "/repo" }, launch, [], [toTarget(tools)], {}, (message) => antigravityWarnings.push(message));
    expect(agy.mcpServers?.["relay-work-item-tr-f1de8c51"]).toBeDefined();
    expect(antigravityWarnings).toEqual([
      `cross-daemon: remote target work-item-tracker server relay-work-item-tr-f1de8c51: 1 tool(s) exceed antigravity tool-name limit 64 or characters [A-Za-z0-9_-] and will not be visible: ${long}=${4 + 27 + 1 + long.length}`,
    ]);
    const claudeWarnings: string[] = [];
    const claude = withCrossDaemonTools({ provider: "claude", cwd: "/repo" }, launch, [], [toTarget(tools)], {}, (message) => claudeWarnings.push(message));
    expect(claudeWarnings).toEqual([]);
    expect(claude.toolPolicy?.preapproved).toContainEqual({ kind: "mcp", server: "relay-work-item-tr-f1de8c51", tool: long });

    const huge = "t".repeat(100);
    const derived = { "claude-tbp5e": { extends: "claude" }, "codex-x": { extends: "codex" } } as ProviderMetadata;
    for (const [provider, label, effect] of [["claude-tbp5e", "claude-tbp5e (claude)", "will not be visible"], ["codex-x", "codex-x (codex)", "will be renamed by Codex"]]) {
      const warnings: string[] = [];
      const config = withCrossDaemonTools({ provider, cwd: "/repo" }, launch, [], [toTarget([...TO_TOOLS, huge])], derived, (message) => warnings.push(message));
      expect(warnings).toEqual([
        `cross-daemon: remote target work-item-tracker server relay-work-item-tr-f1de8c51: 1 tool(s) exceed ${label} tool-name limit 128 and ${effect}: ${huge}=${5 + 27 + 2 + 100}`,
      ]);
      expect(config.toolPolicy?.preapproved).toContainEqual({ kind: "mcp", server: "relay-work-item-tr-f1de8c51", tool: huge });
    }
  });

  it("warns when it keeps an agent's own server of the same name, and adds no grants for it", () => {
    const existing = { type: "stdio" as const, command: "existing" };
    const own = { kind: "mcp" as const, server: "github", tool: "search" };
    for (const provider of ["claude", "antigravity"]) {
      const warnings: string[] = [];
      const config = withCrossDaemonTools(
        { provider, cwd: "/repo", mcpServers: { "relay-work-item-tr-f1de8c51": existing }, toolPolicy: { preapproved: [own] } },
        launch, ["list_daemons"], [toTarget(TO_TOOLS)], {}, (message) => warnings.push(message),
      );
      expect(config.mcpServers?.["relay-work-item-tr-f1de8c51"]).toBe(existing);
      expect(config.toolPolicy?.preapproved?.filter((grant) => grant.server === "relay-work-item-tr-f1de8c51")).toEqual([]);
      expect(warnings).toEqual([
        "cross-daemon: remote target work-item-tracker was not injected: the agent already has an MCP server named relay-work-item-tr-f1de8c51, which is kept and gets no relay grants",
      ]);
    }
  });
});
