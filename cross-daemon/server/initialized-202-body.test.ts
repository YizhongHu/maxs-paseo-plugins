// Real-protocol regression for the HTTP 202 reply to notifications/initialized, through both
// production entrypoints: the shipped `target-cli.mjs discover` command and the runtime executor
// (createTargetExecutor(...).discover with the real global fetch).
import { createServer, type IncomingHttpHeaders } from "node:http";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { describe, expect, it, onTestFinished } from "vitest";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { WebStandardStreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js";
import { createTargetExecutor, createTargetRegistry, targetManifestVersion } from "./target-registry.server";

const cli = join(import.meta.dirname, "..", "scripts", "target-cli.mjs");
const toolNames = ["alpha", "beta"];

// How the target answers the notifications/initialized POST.
// - sdk: the official SDK reply, HTTP 202 with no body.
// - null: HTTP 202 with the exact bytes Express `res.status(202).json(null)` sends.
// - object: HTTP 202 with a JSON object body, which must stay rejected.
// - oversize: HTTP 202 with JSON whitespace longer than the registration's response limit.
type InitializedReply = "sdk" | "null" | "object" | "oversize";
const OVERSIZE_LIMIT = 2048;

async function hybridTarget(reply: InitializedReply) {
  const mcp = new McpServer({ name: "synthetic-target", version: "1" });
  for (const name of toolNames) mcp.registerTool(name, { description: `synthetic ${name}`, inputSchema: {} }, async () => ({ content: [] }));
  const transport = new WebStandardStreamableHTTPServerTransport({ sessionIdGenerator: () => randomUUID(), enableJsonResponse: true });
  await mcp.connect(transport);
  const methods: string[] = [];
  const initializedReplies: Array<{ status: number; sdkBodyBytes: number }> = [];
  const server = createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(Buffer.from(chunk));
    const body = Buffer.concat(chunks);
    let method: string | undefined;
    try { method = (JSON.parse(body.toString("utf8")) as { method?: string }).method; } catch { method = undefined; }
    if (method) methods.push(method);
    const webResponse = await transport.handleRequest(new Request(`http://${request.headers.host}${request.url}`, {
      method: request.method,
      headers: request.headers as IncomingHttpHeaders as Record<string, string>,
      body: body.length === 0 ? undefined : body,
      duplex: "half",
    } as RequestInit & { duplex: "half" }));
    const sdkBody = Buffer.from(await webResponse.arrayBuffer());
    if (method === "notifications/initialized") {
      initializedReplies.push({ status: webResponse.status, sdkBodyBytes: sdkBody.length });
      if (webResponse.status === 202 && reply !== "sdk") {
        const replacement = reply === "null" ? "null" : reply === "object" ? "{}" : " ".repeat(OVERSIZE_LIMIT + 1);
        response.writeHead(202, { "content-type": "application/json; charset=utf-8", "content-length": String(Buffer.byteLength(replacement)) }).end(replacement);
        return;
      }
    }
    response.writeHead(webResponse.status, Object.fromEntries(webResponse.headers)).end(sdkBody);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("target did not bind");
  const target = {
    url: `http://127.0.0.1:${address.port}/mcp`,
    methods,
    initializedReplies,
    close: async () => { await mcp.close(); await new Promise<void>((resolve) => server.close(() => resolve())); },
  };
  onTestFinished(() => target.close());
  return target;
}

function run(args: string[]): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [cli, ...args], { stdio: ["pipe", "pipe", "pipe"] });
    const stdout: Buffer[] = [];
    const stderr: Buffer[] = [];
    child.stdout.on("data", (chunk) => stdout.push(Buffer.from(chunk)));
    child.stderr.on("data", (chunk) => stderr.push(Buffer.from(chunk)));
    child.on("close", (code) => resolve({ code: code ?? 1, stdout: Buffer.concat(stdout).toString(), stderr: Buffer.concat(stderr).toString() }));
    child.stdin.end();
  });
}

async function cliDiscover(url: string, maxResponseBytes?: number) {
  const root = mkdtempSync(join(tmpdir(), "initialized-202-"));
  onTestFinished(() => rmSync(root, { recursive: true, force: true }));
  const stateDir = join(root, "state");
  const limit = maxResponseBytes === undefined ? [] : ["--max-response-bytes", String(maxResponseBytes)];
  const registered = await run(["register", "--state-dir", stateDir, "--name", "example-target", "--url", url, ...limit]);
  expect(registered.code).toBe(0);
  return run(["discover", "--state-dir", stateDir, "--name", "example-target"]);
}

function runtimeDiscover(url: string, maxResponseBytes?: number) {
  const registry = createTargetRegistry();
  registry.register({
    name: "example-target",
    url,
    manifest: { version: targetManifestVersion([]), tools: [] },
    deadlineMs: 10_000,
    maxRequestBytes: 4096,
    maxResponseBytes: maxResponseBytes ?? 65_536,
    enabled: false,
    headers: {},
  });
  // No fetch override: the executor uses the real global fetch.
  return createTargetExecutor({ registry }).discover("example-target", undefined, { allowDisabled: true, verifyManifest: false });
}

function expectSdkSequence(methods: string[]) {
  expect(methods).toEqual(["initialize", "notifications/initialized", "tools/list"]);
}

describe("HTTP 202 reply to notifications/initialized from a real MCP server", { timeout: 30_000 }, () => {
  describe("shipped target-cli discover", () => {
    it("discovers through the official SDK server, whose 202 has no body", async () => {
      const target = await hybridTarget("sdk");
      const discovered = await cliDiscover(target.url);
      expect(discovered.stderr).toBe("");
      expect(discovered.code).toBe(0);
      const manifest = JSON.parse(discovered.stdout) as { version: string; tools: Array<{ name: string }> };
      expect(manifest.tools.map((tool) => tool.name)).toEqual(toolNames);
      expect(target.initializedReplies).toEqual([{ status: 202, sdkBodyBytes: 0 }]);
      expectSdkSequence(target.methods);
    });

    it("discovers when the 202 carries an application/json null body", async () => {
      const target = await hybridTarget("null");
      const discovered = await cliDiscover(target.url);
      expect(discovered.stderr).toBe("");
      expect(discovered.code).toBe(0);
      const manifest = JSON.parse(discovered.stdout) as { version: string; tools: Array<{ name: string }> };
      expect(manifest.tools.map((tool) => tool.name)).toEqual(toolNames);
      expect(manifest.version).toBe(targetManifestVersion(manifest.tools));
      expectSdkSequence(target.methods);
    });

    it("still rejects a 202 carrying a JSON object body", async () => {
      const target = await hybridTarget("object");
      const discovered = await cliDiscover(target.url);
      expect(discovered.code).not.toBe(0);
      expect(discovered.stdout).toBe("");
      expect(discovered.stderr.trim()).toBe("error: target discovery returned invalid MCP data");
      expect(target.methods).toEqual(["initialize", "notifications/initialized"]);
    });

    it("rejects a 202 body larger than the response limit as too large", async () => {
      const target = await hybridTarget("oversize");
      const discovered = await cliDiscover(target.url, OVERSIZE_LIMIT);
      expect(discovered.code).not.toBe(0);
      expect(discovered.stdout).toBe("");
      expect(discovered.stderr.trim()).toBe("error: target discovery response is too large");
      expect(target.methods).toEqual(["initialize", "notifications/initialized"]);
    });
  });

  describe("runtime executor discover with the real global fetch", () => {
    it("discovers through the official SDK server, whose 202 has no body", async () => {
      const target = await hybridTarget("sdk");
      const discovered = await runtimeDiscover(target.url);
      expect((discovered.tools as Array<{ name: string }>).map((tool) => tool.name)).toEqual(toolNames);
      expect(discovered.manifest).toBe(targetManifestVersion(discovered.tools));
      expect(target.initializedReplies).toEqual([{ status: 202, sdkBodyBytes: 0 }]);
      expectSdkSequence(target.methods);
    });

    it("discovers when the 202 carries an application/json null body", async () => {
      const target = await hybridTarget("null");
      const discovered = await runtimeDiscover(target.url);
      expect((discovered.tools as Array<{ name: string }>).map((tool) => tool.name)).toEqual(toolNames);
      expect(discovered.manifest).toBe(targetManifestVersion(discovered.tools));
      expectSdkSequence(target.methods);
    });

    it("still rejects a 202 carrying a JSON object body", async () => {
      const target = await hybridTarget("object");
      await expect(runtimeDiscover(target.url)).rejects.toMatchObject({ name: "TargetRegistryError", code: "unavailable" });
      expect(target.methods).toEqual(["initialize", "notifications/initialized"]);
    });

    it("rejects a 202 body larger than the response limit as oversize", async () => {
      const target = await hybridTarget("oversize");
      await expect(runtimeDiscover(target.url, OVERSIZE_LIMIT)).rejects.toMatchObject({ name: "TargetRegistryError", code: "oversize" });
      expect(target.methods).toEqual(["initialize", "notifications/initialized"]);
    });
  });

  it("gives the same manifest from both entrypoints for the null-body server", async () => {
    // One SDK transport serves one session, so each entrypoint gets its own server.
    const forCli = await hybridTarget("null");
    const forRuntime = await hybridTarget("null");
    const fromCli = JSON.parse((await cliDiscover(forCli.url)).stdout) as { version: string };
    const fromRuntime = await runtimeDiscover(forRuntime.url);
    expect(fromRuntime.manifest).toBe(fromCli.version);
  });
});
