import { spawn } from "node:child_process";
import { existsSync } from "node:fs";

import { join } from "node:path";
import { createInterface } from "node:readline";
import { afterEach, describe, expect, it } from "vitest";
import { makeTempDir } from "./temp-dir.test-support";
import { installTargetProxy, installToolProxy, targetProxyFileName } from "./tool-proxy.server";
import { remoteTargetKey } from "./remote-target-manifests.server";
import { serveTools } from "./tool-socket.server";
import type { Tools } from "./tools.server";

const echoTools: Tools = {
  definitions: [{ name: "echo", description: "Echo", inputSchema: { type: "object" } }],
  async call(name, args, caller) {
    return { text: JSON.stringify({ name, args, caller }) };
  },
};

function startProxy(proxyPath: string, agentId: string) {
  const child = spawn(process.execPath, [proxyPath], { env: { ...process.env, PASEO_AGENT_ID: agentId } });
  const replies = createInterface({ input: child.stdout });
  const pending = new Map<number, (reply: any) => void>();
  replies.on("line", (line) => {
    const reply = JSON.parse(line);
    pending.get(reply.id)?.(reply);
  });
  let nextId = 1;
  const request = (method: string, params: unknown = {}) =>
    new Promise<{ result?: any; error?: { code: number; message: string } }>((resolve) => {
      const id = nextId++;
      pending.set(id, resolve);
      child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
    });
  const sendRaw = (line: string) =>
    new Promise<any>((resolve) => {
      pending.set(-1, resolve);
      replies.once("line", (reply) => resolve(JSON.parse(reply)));
      child.stdin.write(`${line}\n`);
    });
  return { child, request, sendRaw };
}

describe("tool proxy started by an agent", () => {
  const stops: (() => void)[] = [];
  afterEach(() => stops.splice(0).forEach((stop) => stop()));

  it("lists its tools and forwards calls to the plugin, naming the calling agent", async () => {
    const dir = makeTempDir("cd-");
    const socketPath = join(dir, "tools.sock");
    stops.push(serveTools(socketPath, echoTools));
    const proxy = startProxy(installToolProxy(dir, { socketPath, tools: echoTools.definitions }), "agent-7");
    stops.push(() => proxy.child.kill());

    const init = await proxy.request("initialize", { protocolVersion: "2025-06-18" });
    expect(init.result.protocolVersion).toBe("2025-06-18");
    const list = await proxy.request("tools/list");
    expect(list.result.tools.map((tool: { name: string }) => tool.name)).toEqual(["echo"]);
    const call = await proxy.request("tools/call", { name: "echo", arguments: { daemon: "mac" } });
    expect(JSON.parse(call.result.content[0].text)).toEqual({
      name: "echo",
      args: { daemon: "mac" },
      caller: { callerAgentId: "agent-7" },
    });
  });

  it("reports an error to the agent when the plugin is not running", async () => {
    const dir = makeTempDir("cd-");
    const proxy = startProxy(installToolProxy(dir, { socketPath: join(dir, "missing.sock"), tools: echoTools.definitions }), "agent-7");
    stops.push(() => proxy.child.kill());
    const list = await proxy.request("tools/list");
    expect(list.result.tools.map((tool: { name: string }) => tool.name)).toEqual(["echo"]);
    const call = await proxy.request("tools/call", { name: "echo", arguments: {} });
    expect(call.result.isError).toBe(true);
    expect(call.result.content[0].text).toContain("cross-daemon plugin is not running");
  });

  it("lists an approved registration's exact tools and forwards only those calls", async () => {
    const dir = makeTempDir("cd-");
    const socketPath = join(dir, "tools.sock");
    const tools = [
      { name: "lookup", description: "Read", inputSchema: { type: "object", properties: { id: { type: "string" } } } },
    ];
    const calls: unknown[] = [];
    stops.push(serveTools(socketPath, echoTools, {
      execute: async (request) => {
        calls.push(request);
        return request.kind === "tools/list"
          ? { manifest: "0".repeat(64), result: { tools } }
          : { manifest: "0".repeat(64), result: { content: [{ type: "text", text: "approved" }] } };
      },
      discover: async () => ({ manifest: "0".repeat(64), tools }),
    }));
    const proxy = startProxy(installTargetProxy(dir, { socketPath, target: "approved", tools, expectedManifest: "0".repeat(64) }), "agent-7");
    stops.push(() => proxy.child.kill());

    await expect(proxy.request("tools/list")).resolves.toMatchObject({ result: { tools } });
    await expect(proxy.request("tools/call", { name: "lookup", arguments: { id: "x" } }))
      .resolves.toMatchObject({ result: { content: [{ text: "approved" }] } });
    await expect(proxy.request("tools/call", { name: "not-listed", arguments: {} }))
      .resolves.toMatchObject({ error: { code: -32602 } });
    expect(calls).toHaveLength(2);
    expect(calls[0]).toMatchObject({ kind: "tools/list", request: { target: "approved", expectedManifest: "0".repeat(64) } });
    expect(calls[1]).toMatchObject({ kind: "tools/call", request: { target: "approved", name: "lookup", arguments: { id: "x" }, expectedManifest: "0".repeat(64) } });
  });

  it("uses a bounded filename for the longest valid structured target key", () => {
    const dir = makeTempDir("cd-long-target-");
    const key = remoteTargetKey("p".repeat(110), "t".repeat(70));
    const proxyPath = installTargetProxy(dir, { socketPath: join(dir, "tools.sock"), target: key, tools: [] });
    expect(proxyPath.endsWith(targetProxyFileName(key))).toBe(true);
    expect(proxyPath.split("/").pop()).toHaveLength("target-proxy-".length + 32 + ".cjs".length);
    expect(existsSync(proxyPath)).toBe(true);
  });

  it("answers a line that is not JSON with a parse error instead of dying", async () => {
    const dir = makeTempDir("cd-");
    const proxy = startProxy(installToolProxy(dir, { socketPath: join(dir, "missing.sock"), tools: [] }), "agent-7");
    stops.push(() => proxy.child.kill());
    expect(await proxy.sendRaw("not json")).toMatchObject({ id: null, error: { code: -32700 } });
    expect(await proxy.sendRaw("null")).toMatchObject({ id: null, error: { code: -32600 } });
    const ping = await proxy.request("ping");
    expect(ping.result).toEqual({});
  });

  it("rejects an oversized stdio line and remains usable", async () => {
    const dir = makeTempDir("cd-");
    const proxy = startProxy(installToolProxy(dir, { socketPath: join(dir, "missing.sock"), tools: [] }), "agent-7");
    stops.push(() => proxy.child.kill());
    const oversized = await proxy.sendRaw(JSON.stringify({ id: 99, method: "ping", params: { value: "x".repeat(256 * 1024) } }));
    expect(oversized).toMatchObject({ id: null, error: { code: -32600, message: "Request line exceeds size limit" } });
    await expect(proxy.request("ping")).resolves.toMatchObject({ result: {} });
  });

  it("caps oversized stdio replies before writing them", async () => {
    const dir = makeTempDir("cd-");
    const tools = [{ name: "large", description: "x".repeat(4 * 1024 * 1024 + 100_000), inputSchema: {} }];
    const proxy = startProxy(installToolProxy(dir, { socketPath: join(dir, "missing.sock"), tools }), "agent-7");
    stops.push(() => proxy.child.kill());
    await expect(proxy.request("tools/list")).resolves.toMatchObject({ error: { code: -32000, message: "Reply exceeds size limit" } });
  });
});
