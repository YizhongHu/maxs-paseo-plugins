import { describe, expect, it } from "vitest";
import { withCrossDaemonTools, type ProviderMetadata } from "./agent-injection.server";

const launch = { command: "/usr/local/bin/node", proxyPath: "/home/p/.paseo/plugin-data/cross-daemon/tool-proxy.cjs" };
const accountProviders: ProviderMetadata = {
  "claude-account": { extends: "claude" },
  "codex-account": { extends: "codex" },
  antigravity: { extends: "acp" },
};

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
    for (const provider of ["claude-account", "codex-account", "antigravity"]) {
      const config = withCrossDaemonTools({ provider, cwd: "/repo" }, launch, ["list_daemons"], [], accountProviders);
      expect(config.mcpServers?.["cross-daemon"]).toBeDefined();
    }
  });

  it("rejects a lookalike provider that is absent from daemon metadata", () => {
    const original = { provider: "codex-imaginary", cwd: "/repo" };
    expect(withCrossDaemonTools(original, launch, ["list_daemons"], [], accountProviders)).toBe(original);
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
