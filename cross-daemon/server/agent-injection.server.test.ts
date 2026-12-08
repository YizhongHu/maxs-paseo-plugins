import { describe, expect, it } from "vitest";
import { withCrossDaemonTools, type ProviderMetadata } from "./agent-injection.server";

const launch = { command: "/usr/local/bin/node", proxyPath: "/home/p/.paseo/plugin-data/cross-daemon/tool-proxy.cjs" };
// The shape Paseo 0.19.1 returns from config.get(): antigravity is a built-in plugin provider with no `extends`.
const realProviders = {
  antigravity: { enabled: true },
  "claude-account": { extends: "claude", label: "Claude (account)", description: "Claude account", env: {} },
  "codex-account": { extends: "codex", label: "Codex (account)", description: "Codex account", env: {} },
  deepagents: { extends: "acp", command: ["deepagents", "--acp"], enabled: false },
} as unknown as ProviderMetadata;
const accountProviders: ProviderMetadata = realProviders;
const relayTarget = { name: "example-target", command: launch.command, proxyPath: "/tmp/target-proxy.cjs", tools: [{ name: "echo", inputSchema: { type: "object" } }] };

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
      expect(config.mcpServers?.["relay-example-target"]).toBeDefined();
      expect(config.toolPolicy?.preapproved).toEqual([
        { kind: "mcp", server: "cross-daemon", tool: "list_daemons" },
        { kind: "mcp", server: "relay-example-target", tool: "echo" },
      ]);
    }
  });

  it("gives antigravity the tools and relay servers without a tool policy, with real or empty metadata", () => {
    for (const metadata of [realProviders, {}]) {
      const config = withCrossDaemonTools({ provider: "antigravity", cwd: "/repo" }, launch, ["list_daemons"], [relayTarget], metadata);
      expect(config.mcpServers?.["cross-daemon"]).toBeDefined();
      expect(config.mcpServers?.["relay-example-target"]).toEqual({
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
    expect(config.mcpServers?.["relay-example-target"]).toBeDefined();
    expect(config.toolPolicy).toBe(toolPolicy);
  });

  it("does not overwrite an antigravity agent's server with the same registration name", () => {
    const existing = { type: "stdio" as const, command: "existing" };
    const config = withCrossDaemonTools(
      { provider: "antigravity", cwd: "/repo", mcpServers: { "relay-example-target": existing } }, launch, ["list_daemons"], [relayTarget], realProviders,
    );
    expect(config.mcpServers?.["relay-example-target"]).toBe(existing);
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
      [{ name: "example-target", command: launch.command, proxyPath: "/tmp/target-proxy.cjs", tools }],
    );
    expect(config.mcpServers?.github).toEqual({ type: "stdio", command: "gh-mcp" });
    expect(config.mcpServers?.["relay-example-target"]).toEqual({
      type: "stdio",
      command: launch.command,
      args: ["/tmp/target-proxy.cjs"],
      env: { ELECTRON_RUN_AS_NODE: "1" },
    });
    expect(config.toolPolicy?.preapproved).toContainEqual({ kind: "mcp", server: "relay-example-target", tool: "lookup" });
    expect(config.toolPolicy?.preapproved).toContainEqual({ kind: "mcp", server: "relay-example-target", tool: "update" });
  });

  it("does not overwrite an agent server with the same registration name", () => {
    const existing = { type: "stdio" as const, command: "existing" };
    const config = withCrossDaemonTools(
      { provider: "opencode", cwd: "/repo", mcpServers: { "relay-example-target": existing } },
      launch,
      ["list_daemons"],
      [{ name: "example-target", command: launch.command, proxyPath: "/tmp/target-proxy.cjs", tools: [{ name: "lookup", inputSchema: {} }] }],
    );
    expect(config.mcpServers?.["relay-example-target"]).toBe(existing);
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
});
