import { createServer, type Server } from "node:http";
import { chmodSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { describe, expect, it, onTestFinished } from "vitest";
import { readLocalTargetConfig } from "./target-config-file.server";
import { createPasswordSealer } from "./password-sealer.server";
import { createTargetHeaderStore } from "./target-header-store.server";
import {
  TARGET_REGISTRY_DEFAULT_RESPONSE_BYTES,
  TARGET_REGISTRY_LOOPBACK_HOSTS,
  TARGET_REGISTRY_MAX_DEADLINE_MS,
  TARGET_REGISTRY_MAX_NAME_LENGTH,
  TARGET_REGISTRY_MAX_REQUEST_BYTES,
  TARGET_REGISTRY_MAX_RESPONSE_BYTES,
  TARGET_REGISTRY_MAX_TARGETS,
  TARGET_REGISTRY_MCP_PROTOCOL_VERSION,
  TARGET_REGISTRY_SEAL_PURPOSE,
  isLoopbackHttpUrl,
  targetRegistrationConfigSchema,
} from "../shared/target-registry.shared";
import contract from "../shared/target-registry-contract.json";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { WebStandardStreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js";

const cli = join(import.meta.dirname, "..", "scripts", "target-cli.mjs");

function state() {
  const root = mkdtempSync(join(tmpdir(), "target-cli-"));
  const stateDir = join(root, "state");
  const keyFile = join(root, "daemon-keypair.json");
  const key = randomBytes(32);
  writeFileSync(keyFile, JSON.stringify({ v: 2, secretKeyB64: key.toString("base64") }), { mode: 0o600 });
  onTestFinished(() => import("node:fs").then(({ rmSync }) => rmSync(root, { recursive: true, force: true })));
  return { root, stateDir, keyFile, key };
}

function run(args: string[], input?: string, env: NodeJS.ProcessEnv = {}): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [cli, ...args], { stdio: ["pipe", "pipe", "pipe"], env: { ...process.env, ...env } });
    const stdout: Buffer[] = [];
    const stderr: Buffer[] = [];
    child.stdout.on("data", (chunk) => stdout.push(Buffer.from(chunk)));
    child.stderr.on("data", (chunk) => stderr.push(Buffer.from(chunk)));
    child.on("close", (code) => resolve({ code: code ?? 1, stdout: Buffer.concat(stdout).toString(), stderr: Buffer.concat(stderr).toString() }));
    if (input !== undefined) child.stdin.end(input);
    else child.stdin.end();
  });
}

function start(args: string[], env: NodeJS.ProcessEnv = {}) {
  const child = spawn(process.execPath, [cli, ...args], { stdio: ["pipe", "pipe", "pipe"], env: { ...process.env, ...env } });
  const stdout: Buffer[] = [];
  const stderr: Buffer[] = [];
  child.stdout.on("data", (chunk) => stdout.push(Buffer.from(chunk)));
  child.stderr.on("data", (chunk) => stderr.push(Buffer.from(chunk)));
  const done = new Promise<{ code: number; stdout: string; stderr: string }>((resolve) => child.on("close", (code) => resolve({ code: code ?? 1, stdout: Buffer.concat(stdout).toString(), stderr: Buffer.concat(stderr).toString() })));
  child.stdin.end();
  return { child, done };
}

function barrierEnv(fn: string, when: string, flag: string, release: string, before = false): NodeJS.ProcessEnv {
  const pause = `once=true; fs.writeFileSync(${JSON.stringify(flag)}, "1"); while(!fs.existsSync(${JSON.stringify(release)})) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,5);`;
  const code = `import fs from "node:fs"; import { syncBuiltinESMExports } from "node:module"; const real=fs.${fn}; const when=(${when}); let once=false; fs.${fn}=(...args)=>{ ${before ? `if(!once&&when(args,undefined)){${pause}}` : ""} const result=real(...args); ${before ? "" : `if(!once&&when(args,result)){${pause}}`} return result; }; syncBuiltinESMExports();`;
  return { NODE_OPTIONS: `--import data:text/javascript,${encodeURIComponent(code)}` };
}

function casBarrierEnv(flag: string, release: string): NodeJS.ProcessEnv {
  const code = `import fs from "node:fs"; import { syncBuiltinESMExports } from "node:module"; const real=fs.readFileSync; let reads=0; fs.readFileSync=(...args)=>{ const result=real(...args); if(typeof args[0]==="number"&&String(result).includes('"targets"')&&++reads===1){ fs.writeFileSync(${JSON.stringify(flag)}, "1"); while(!fs.existsSync(${JSON.stringify(release)})) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,5); } return result; }; syncBuiltinESMExports();`;
  return { NODE_OPTIONS: `--import data:text/javascript,${encodeURIComponent(code)}` };
}

async function waitForFile(file: string, attempts = 800) {
  for (let attempt = 0; attempt < attempts && !existsSync(file); attempt += 1) await new Promise((resolve) => setTimeout(resolve, 10));
  return existsSync(file);
}

async function fakeTarget(options: { authorization?: string } = {}) {
  let tools: unknown[] = [{ name: "alpha", description: "synthetic", inputSchema: { type: "object" } }];
  let requestCount = 0;
  const server: Server = createServer(async (request, response) => {
    if (request.url?.includes("redirect")) {
      response.writeHead(302, { location: "http://127.0.0.1:1/mcp" }).end();
      return;
    }
    const chunks: Buffer[] = [];
    requestCount += 1;
    if (options.authorization !== undefined && request.headers.authorization !== options.authorization) {
      response.writeHead(401).end();
      return;
    }
    for await (const chunk of request) chunks.push(Buffer.from(chunk));
    let body: { id?: string; method?: string };
    try { body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as { id?: string; method?: string }; } catch { response.writeHead(400).end(); return; }
    response.setHeader("content-type", "application/json");
    response.setHeader("mcp-session-id", "synthetic-session");
    const result = body.method === "initialize"
      ? { protocolVersion: "2025-06-18", capabilities: {} }
      : body.method === "tools/list" ? { tools }
        : undefined;
    if (body.method === "notifications/initialized") { response.writeHead(202).end(); return; }
    response.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("fake target did not bind");
  return {
    url: `http://127.0.0.1:${address.port}/mcp`,
    setTools(next: unknown[]) { tools = next; },
    requestCount: () => requestCount,
    close: () => new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve())),
  };
}

function common(s: ReturnType<typeof state>) { return ["--state-dir", s.stateDir]; }

async function sdkTarget(enableJsonResponse: boolean) {
  const mcp = new McpServer({ name: "synthetic-target", version: "1" });
  mcp.registerTool("alpha", { description: "synthetic", inputSchema: {} }, async () => ({ content: [] }));
  const transport = new WebStandardStreamableHTTPServerTransport({ sessionIdGenerator: () => randomUUID(), enableJsonResponse });
  await mcp.connect(transport);
  const protocolVersions: string[] = [];
  const server = createServer(async (request, response) => {
    protocolVersions.push(String(request.headers["mcp-protocol-version"] ?? ""));
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(Buffer.from(chunk));
    const body = Buffer.concat(chunks);
    const webRequest = new Request(`http://${request.headers.host}${request.url}`, {
      method: request.method,
      headers: request.headers as Record<string, string>,
      body: body.length === 0 ? undefined : body,
      duplex: "half",
    } as RequestInit & { duplex: "half" });
    const webResponse = await transport.handleRequest(webRequest);
    response.writeHead(webResponse.status, Object.fromEntries(webResponse.headers));
    if (!webResponse.body) { response.end(); return; }
    const reader = webResponse.body.getReader();
    try {
      while (true) {
        const next = await reader.read();
        if (next.done) break;
        response.write(Buffer.from(next.value));
      }
    } finally {
      reader.releaseLock();
      response.end();
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("SDK target did not bind");
  return {
    url: `http://127.0.0.1:${address.port}/mcp`,
    protocolVersions,
    close: async () => { await mcp.close(); await new Promise<void>((resolve) => server.close(() => resolve())); },
  };
}

describe("shipped target registration command", { timeout: 30_000 }, () => {
  it("registers, discovers, pins exact approval, enables, and round-trips through the loader", async () => {
    const s = state();
    const target = await fakeTarget();
    onTestFinished(() => target.close());
    expect((await run(["register", ...common(s), "--name", "alpha", "--url", target.url])).code).toBe(0);
    const discovered = await run(["discover", ...common(s), "--name", "alpha"]);
    expect(discovered.code).toBe(0);
    const manifestFile = join(s.root, "manifest.json");
    writeFileSync(manifestFile, discovered.stdout);
    const approved = await run(["approve", ...common(s), "--name", "alpha", "--manifest-file", manifestFile]);
    expect(approved.code).toBe(0);
    expect((await run(["enable", ...common(s), "--name", "alpha"])).code).toBe(0);
    const loaded = readLocalTargetConfig(s.stateDir);
    expect(loaded.targets[0]).toMatchObject({ name: "alpha", url: target.url, enabled: true, manifest: JSON.parse(discovered.stdout) });
    expect(lstatSync(join(s.stateDir, "targets.json")).mode & 0o777).toBe(0o600);
  });

  it("fails closed on non-loopback URLs, then accepts an allowed loopback URL", async () => {
    const s = state();
    const bad = await run(["register", ...common(s), "--name", "bad", "--url", "http://127.1:1234/mcp"]);
    expect(bad.code).not.toBe(0);
    expect(`${bad.stdout}${bad.stderr}`).not.toContain("127.1");
    const good = await run(["register", ...common(s), "--name", "good", "--url", "http://127.0.0.1:1234/mcp"]);
    expect(good.code).toBe(0);
    expect(readLocalTargetConfig(s.stateDir).targets.map((target) => target.name)).toEqual(["good"]);
  });

  it("keeps the shipped command contract in parity with the plugin schema and sealer", async () => {
    expect({
      protocolVersion: 1,
      mcpProtocolVersion: TARGET_REGISTRY_MCP_PROTOCOL_VERSION,
      maxNameLength: TARGET_REGISTRY_MAX_NAME_LENGTH,
      namePattern: contract.namePattern,
      maxReferenceLength: contract.maxReferenceLength,
      referencePattern: contract.referencePattern,
      maxDeadlineMs: TARGET_REGISTRY_MAX_DEADLINE_MS,
      maxRequestBytes: TARGET_REGISTRY_MAX_REQUEST_BYTES,
      defaultResponseBytes: TARGET_REGISTRY_DEFAULT_RESPONSE_BYTES,
      maxResponseBytes: TARGET_REGISTRY_MAX_RESPONSE_BYTES,
      maxTargets: TARGET_REGISTRY_MAX_TARGETS,
      loopbackHosts: TARGET_REGISTRY_LOOPBACK_HOSTS,
      sealPurpose: TARGET_REGISTRY_SEAL_PURPOSE,
      oversizeHint: contract.oversizeHint,
    }).toEqual(contract);
    const s = state();
    const urls = [
      "http://localhost:1/mcp",
      "https://127.0.0.1:2/mcp",
      "http://[::1]:3/mcp",
      "http://127.1:4/mcp",
      "http://0.0.0.0:5/mcp",
      "http://user:pass@127.0.0.1:6/mcp",
      "http://127.0.0.1.example:7/mcp",
    ];
    for (const [index, url] of urls.entries()) {
      const expected = targetRegistrationConfigSchema.safeParse({ name: `url-${index}`, url, enabled: false }).success;
      const actual = (await run(["register", ...common(s), "--name", `url-${index}`, "--url", url])).code === 0;
      expect(actual, url).toBe(expected);
    }
    expect(readLocalTargetConfig(s.stateDir).targets).toHaveLength(3);
  });

  it("keeps tricky URL parser decisions identical between the CLI and plugin", async () => {
    const rows = [
      ["http://127.0.0.1\\@evil.example/mcp", false],
      ["http://127.0.0.1%40evil.example/mcp", false],
      ["http://127.0.0.1%2eexample/mcp", false],
      ["http://127.0.0.1./mcp", false],
      ["http://localhost./mcp", false],
      ["http://LOCALHOST:9/mcp", true],
      ["http://0x7f000001/mcp", false],
      ["http://2130706433/mcp", false],
      ["http://0177.0.0.1/mcp", false],
      ["http://[::ffff:127.0.0.1]/mcp", false],
      ["http://127.0.0.1:80@evil.example/mcp", false],
      ["http://127.0.0.1:80\\evil.example/mcp", false],
    ] as const;
    for (const [index, [url, expected]] of rows.entries()) {
      const s = state();
      expect(isLoopbackHttpUrl(url), url).toBe(expected);
      const actual = (await run(["register", ...common(s), "--name", `url-${index}`, "--url", url])).code === 0;
      expect(actual, url).toBe(expected);
    }
  });

  it("refuses HTTP redirects at the discovery boundary", async () => {
    const s = state();
    const target = await fakeTarget();
    onTestFinished(() => target.close());
    expect((await run(["register", ...common(s), "--name", "redirect", "--url", `${target.url}?redirect=1`])).code).toBe(0);
    const result = await run(["discover", ...common(s), "--name", "redirect"]);
    expect(result.code).not.toBe(0);
    expect(`${result.stdout}${result.stderr}`).not.toContain("127.0.0.1:1");
  });

  it("rejects manifest drift between discovery and approval, then pins the fresh manifest", async () => {
    const s = state();
    const target = await fakeTarget();
    onTestFinished(() => target.close());
    expect((await run(["register", ...common(s), "--name", "alpha", "--url", target.url])).code).toBe(0);
    const first = await run(["discover", ...common(s), "--name", "alpha"]);
    target.setTools([{ name: "beta", inputSchema: { type: "object" } }]);
    const shown = join(s.root, "shown.json");
    writeFileSync(shown, first.stdout);
    const stale = await run(["approve", ...common(s), "--name", "alpha", "--manifest-file", shown]);
    expect(stale.code).not.toBe(0);
    expect(stale.stderr).toContain("manifest changed");
    expect(readLocalTargetConfig(s.stateDir).targets[0].manifest).toBeNull();
    const current = await run(["discover", ...common(s), "--name", "alpha"]);
    const currentFile = join(s.root, "current.json");
    writeFileSync(currentFile, current.stdout);
    expect((await run(["approve", ...common(s), "--name", "alpha", "--manifest-file", currentFile])).code).toBe(0);
  });

  it("refuses unsafe permissions and symlink replacement, then succeeds after repair", async () => {
    const s = state();
    const args = ["register", ...common(s), "--name", "alpha", "--url", "http://127.0.0.1:1234/mcp"];
    expect((await run(args)).code).toBe(0);
    const file = join(s.stateDir, "targets.json");
    chmodSync(file, 0o644);
    expect((await run(["disable", ...common(s), "--name", "alpha"])).code).not.toBe(0);
    chmodSync(file, 0o600);
    expect((await run(["disable", ...common(s), "--name", "alpha"])).code).toBe(0);
    const replacement = join(s.root, "replacement.json");
    const original = readFileSync(file);
    writeFileSync(replacement, original, { mode: 0o600 });
    unlinkSync(file);
    symlinkSync(replacement, file);
    const refused = await run(["disable", ...common(s), "--name", "alpha"]);
    expect(refused.code).not.toBe(0);
    expect(readFileSync(replacement)).toEqual(original);
    unlinkSync(file);
    writeFileSync(file, original, { mode: 0o600 });
    expect((await run(["disable", ...common(s), "--name", "alpha"])).code).toBe(0);
    expect(existsSync(file)).toBe(true);
  });

  it("accepts secrets only through stdin, never echoes them, and deletes references", async () => {
    const s = state();
    const secret = "SYNTHETIC-SECRET-DO-NOT-ECHO";
    expect((await run(["register", ...common(s), "--name", "alpha", "--url", "http://127.0.0.1:1234/mcp"])).code).toBe(0);
    const set = await run(["header", "set", ...common(s), "--key-file", s.keyFile, "--name", "alpha", "--ref", "token", "--header", "authorization", "--value-stdin"], `${secret}\n`);
    expect(set.code).toBe(0);
    const files = readFileSync(join(s.stateDir, "targets.json"), "utf8") + readFileSync(join(s.stateDir, "target-headers.json"), "utf8") + set.stdout + set.stderr;
    expect(files).not.toContain(secret);
    expect(readLocalTargetConfig(s.stateDir).targets[0].headerRefs).toEqual({ authorization: "token" });
    expect(createTargetHeaderStore(s.stateDir, createPasswordSealer(s.key)).read("alpha")).toEqual({ token: secret });
    const deleted = await run(["header", "delete", ...common(s), "--key-file", s.keyFile, "--name", "alpha", "--ref", "token"]);
    expect(deleted.code).toBe(0);
    expect(readLocalTargetConfig(s.stateDir).targets[0].headerRefs).toEqual({});
    expect(createTargetHeaderStore(s.stateDir, createPasswordSealer(s.key)).read("alpha")).toEqual({});
  });

  it("deletes a sealed value written by the plugin store, proving both directions share the format", async () => {
    const s = state();
    expect((await run(["register", ...common(s), "--name", "alpha", "--url", "http://127.0.0.1:1234/mcp"])).code).toBe(0);
    expect((await run(["header", "set", ...common(s), "--key-file", s.keyFile, "--name", "alpha", "--ref", "token", "--header", "authorization", "--value-stdin"], "first\n")).code).toBe(0);
    createTargetHeaderStore(s.stateDir, createPasswordSealer(s.key)).write("alpha", "token", "plugin-written");
    expect(createTargetHeaderStore(s.stateDir, createPasswordSealer(s.key)).read("alpha")).toEqual({ token: "plugin-written" });
    expect((await run(["header", "delete", ...common(s), "--key-file", s.keyFile, "--name", "alpha", "--ref", "token"])).code).toBe(0);
    expect(createTargetHeaderStore(s.stateDir, createPasswordSealer(s.key)).read("alpha")).toEqual({});
  });

  it("serializes concurrent registrations without losing updates", async () => {
    const s = state();
    const results = await Promise.all(Array.from({ length: 12 }, (_, index) => run(["register", ...common(s), "--name", `target-${index}`, "--url", "http://127.0.0.1:1234/mcp"])));
    expect(results.every((result) => result.code === 0), results.map((result) => `${result.code}:${result.stderr.trim()}`).join(" | ")).toBe(true);
    expect(readLocalTargetConfig(s.stateDir).targets.map((target) => target.name).sort()).toEqual(Array.from({ length: 12 }, (_, index) => `target-${index}`).sort());
    expect((await import("node:fs")).readdirSync(s.stateDir).filter((name) => name.endsWith(".tmp") || name === ".target-config.lock")).toEqual([]);
  });

  it("authenticates discovery and approval before contacting the target", async () => {
    const s = state();
    const target = await fakeTarget({ authorization: "Bearer synthetic" });
    onTestFinished(() => target.close());
    expect((await run(["register", ...common(s), "--name", "alpha", "--url", target.url])).code).toBe(0);
    expect((await run(["header", "set", ...common(s), "--key-file", s.keyFile, "--name", "alpha", "--ref", "token", "--header", "authorization", "--value-stdin"], "Bearer synthetic\n")).code).toBe(0);
    const headerFile = join(s.stateDir, "target-headers.json");
    const originalHeaders = JSON.parse(readFileSync(headerFile, "utf8"));
    const missing = await run(["discover", ...common(s), "--name", "alpha"]);
    expect(missing.code).not.toBe(0);
    expect(target.requestCount()).toBe(0);
    const wrongKey = join(s.root, "wrong-key.json");
    writeFileSync(wrongKey, JSON.stringify({ v: 2, secretKeyB64: randomBytes(32).toString("base64") }), { mode: 0o600 });
    const wrong = await run(["discover", ...common(s), "--key-file", wrongKey, "--name", "alpha"]);
    expect(wrong.code).not.toBe(0);
    expect(target.requestCount()).toBe(0);
    const sealed = JSON.parse(readFileSync(headerFile, "utf8"));
    sealed.alpha.token.tag = "invalid";
    writeFileSync(headerFile, JSON.stringify(sealed), { mode: 0o600 });
    const invalid = await run(["discover", ...common(s), "--key-file", s.keyFile, "--name", "alpha"]);
    expect(invalid.code).not.toBe(0);
    expect(target.requestCount()).toBe(0);
    writeFileSync(headerFile, JSON.stringify(originalHeaders), { mode: 0o600 });
    const discovered = await run(["discover", ...common(s), "--key-file", s.keyFile, "--name", "alpha"]);
    expect(discovered.code).toBe(0);
    const manifest = join(s.root, "manifest.json");
    writeFileSync(manifest, discovered.stdout);
    const approveMissing = await run(["approve", ...common(s), "--name", "alpha", "--manifest-file", manifest]);
    expect(approveMissing.code).not.toBe(0);
    expect(target.requestCount()).toBe(3);
    expect((await run(["approve", ...common(s), "--key-file", s.keyFile, "--name", "alpha", "--manifest-file", manifest])).code).toBe(0);
  });

  it.each([true, false])( "discovers through the SDK JSON and framed SSE transports", async (enableJsonResponse) => {
    const s = state();
    const target = await sdkTarget(enableJsonResponse);
    onTestFinished(() => target.close());
    expect((await run(["register", ...common(s), "--name", "sdk", "--url", target.url])).code).toBe(0);
    const discovered = await run(["discover", ...common(s), "--name", "sdk"]);
    expect(discovered.code).toBe(0);
    expect(JSON.parse(discovered.stdout).tools).toHaveLength(1);
    expect(target.protocolVersions).toContain("2025-06-18");
  });

  it("uses shared limits and own-property-safe target/header maps", async () => {
    const s = state();
    const url = "http://127.0.0.1:1234/mcp";
    expect((await run(["register", ...common(s), "--name", "n".repeat(128), "--url", url])).code).toBe(0);
    expect((await run(["register", ...common(s), "--name", "n".repeat(129), "--url", url])).code).not.toBe(0);
    for (const name of ["__proto__", "constructor", "prototype"]) {
      expect((await run(["register", ...common(s), "--name", name, "--url", url])).code).toBe(0);
      expect((await run(["header", "set", ...common(s), "--key-file", s.keyFile, "--name", name, "--ref", "r".repeat(128), "--header", "authorization", "--value-stdin"], "synthetic\n")).code).toBe(0);
      expect((await run(["header", "set", ...common(s), "--key-file", s.keyFile, "--name", name, "--ref", "r".repeat(129), "--header", "x", "--value-stdin"], "synthetic\n")).code).not.toBe(0);
    }
    const config = readLocalTargetConfig(s.stateDir);
    expect(config.targets.map((target) => target.name)).toEqual(["n".repeat(128), "__proto__", "constructor", "prototype"]);
    const stored = JSON.parse(readFileSync(join(s.stateDir, "target-headers.json"), "utf8"));
    for (const name of ["__proto__", "constructor", "prototype"]) expect(Object.prototype.hasOwnProperty.call(stored, name)).toBe(true);
  });

  it("does not chmod a pathname after the atomic rename", async () => {
    const s = state();
    const victim = join(s.root, "victim.json");
    writeFileSync(victim, "UNCHANGED", { mode: 0o644 });
    const preload = `import fs from "node:fs"; import { syncBuiltinESMExports } from "node:module"; const real = fs.renameSync; fs.renameSync = (from, to) => { real(from, to); fs.unlinkSync(to); fs.symlinkSync(${JSON.stringify(victim)}, to); }; syncBuiltinESMExports();`;
    const result = await run(["register", ...common(s), "--name", "alpha", "--url", "http://127.0.0.1:1234/mcp"], undefined, { NODE_OPTIONS: `--import data:text/javascript,${encodeURIComponent(preload)}` });
    expect(result.code).toBe(0);
    expect(lstatSync(victim).mode & 0o777).toBe(0o644);
  });

  it("recovers a crashed lock without unlinking a live writer", async () => {
    const s = state();
    const hanging = createServer(() => {});
    await new Promise<void>((resolve) => hanging.listen(0, "127.0.0.1", resolve));
    const address = hanging.address();
    if (!address || typeof address === "string") throw new Error("hanging target did not bind");
    expect((await run(["register", ...common(s), "--name", "alpha", "--url", `http://127.0.0.1:${address.port}/mcp`])).code).toBe(0);
    const first = start(["discover", ...common(s), "--name", "alpha", "--deadline-ms", "120000"]);
    for (let attempt = 0; attempt < 100 && !existsSync(join(s.stateDir, ".target-config.lock")); attempt += 1) await new Promise((resolve) => setTimeout(resolve, 10));
    expect(existsSync(join(s.stateDir, ".target-config.lock"))).toBe(true);
    const second = start(["register", ...common(s), "--name", "beta", "--url", "http://127.0.0.1:1234/mcp"]);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(second.child.exitCode).toBeNull();
    first.child.kill("SIGKILL");
    await first.done;
    expect((await second.done).code).not.toBe(0);
    expect((await run(["unlock", ...common(s)])).code).toBe(0);
    expect((await run(["register", ...common(s), "--name", "beta", "--url", "http://127.0.0.1:1234/mcp"])).code).toBe(0);
    expect(readLocalTargetConfig(s.stateDir).targets.map((target) => target.name)).toEqual(["alpha", "beta"]);
    await new Promise<void>((resolve) => hanging.close(() => resolve()));
  });

  it("keeps waiting when a holder releases during dead-PID inspection", async () => {
    const s = state();
    const lockRead = "(a,r)=>typeof a[0]===\"number\"&&/^\\d*\\n?$/.test(String(r))";
    const first = start(["register", ...common(s), "--name", "alpha", "--url", "http://127.0.0.1:1234/mcp"], barrierEnv("fsyncSync", "()=>true", join(s.root, "first-locked"), join(s.root, "release-first")));
    expect(await waitForFile(join(s.root, "first-locked"))).toBe(true);
    const second = start(["register", ...common(s), "--name", "beta", "--url", "http://127.0.0.1:1234/mcp"], barrierEnv("readFileSync", lockRead, join(s.root, "second-read"), join(s.root, "release-second")));
    expect(await waitForFile(join(s.root, "second-read"))).toBe(true);
    writeFileSync(join(s.root, "release-first"), "1");
    expect((await first.done).code).toBe(0);
    writeFileSync(join(s.root, "release-second"), "1");
    expect((await second.done).code).toBe(0);
    expect(readLocalTargetConfig(s.stateDir).targets.map((target) => target.name).sort()).toEqual(["alpha", "beta"]);
  });

  it("does not let unlock claim a successor lock", async () => {
    const s = state();
    const lock = join(s.stateDir, ".target-config.lock");
    const lockRead = "(a,r)=>typeof a[0]===\"number\"&&/^\\d*\\n?$/.test(String(r))";
    const first = start(["register", ...common(s), "--name", "alpha", "--url", "http://127.0.0.1:1234/mcp"], barrierEnv("fsyncSync", "()=>true", join(s.root, "first-locked"), join(s.root, "release-first")));
    expect(await waitForFile(join(s.root, "first-locked"))).toBe(true);
    const unlocker = start(["unlock", ...common(s)], barrierEnv("readFileSync", lockRead, join(s.root, "unlock-read"), join(s.root, "release-unlock")));
    expect(await waitForFile(join(s.root, "unlock-read"))).toBe(true);
    writeFileSync(join(s.root, "release-first"), "1");
    expect((await first.done).code).toBe(0);
    const second = start(["register", ...common(s), "--name", "beta", "--url", "http://127.0.0.1:1234/mcp"], barrierEnv("renameSync", "a=>String(a[1]).endsWith('targets.json')", join(s.root, "second-pre-rename"), join(s.root, "release-second"), true));
    expect(await waitForFile(join(s.root, "second-pre-rename"))).toBe(true);
    expect(readFileSync(lock, "utf8")).toBe(`${second.child.pid}\n`);
    writeFileSync(join(s.root, "release-unlock"), "1");
    const unlockResult = await unlocker.done;
    expect(unlockResult.code).not.toBe(0);
    expect(unlockResult.stderr).toContain("state lock changed; retry");
    expect(readFileSync(lock, "utf8")).toBe(`${second.child.pid}\n`);
    const third = start(["register", ...common(s), "--name", "gamma", "--url", "http://127.0.0.1:1234/mcp"]);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(third.child.exitCode).toBeNull();
    writeFileSync(join(s.root, "release-second"), "1");
    expect((await second.done).code).toBe(0);
    expect((await third.done).code).toBe(0);
    expect(readLocalTargetConfig(s.stateDir).targets.map((target) => target.name).sort()).toEqual(["alpha", "beta", "gamma"]);
  });

  it("aborts when the on-disk snapshot changes before rename", async () => {
    const s = state();
    expect((await run(["register", ...common(s), "--name", "alpha", "--url", "http://127.0.0.1:1234/mcp"])).code).toBe(0);
    const config = join(s.stateDir, "targets.json");
    const before = readFileSync(config, "utf8");
    const second = start(["register", ...common(s), "--name", "beta", "--url", "http://127.0.0.1:1234/mcp"], casBarrierEnv(join(s.root, "cas-read"), join(s.root, "release")));
    expect(await waitForFile(join(s.root, "cas-read"))).toBe(true);
    writeFileSync(config, `${before}\n`);
    writeFileSync(join(s.root, "release"), "1");
    const result = await second.done;
    expect(result.code).toBe(1);
    expect(result.stderr).toContain("local state changed; retry the command");
    expect(readFileSync(config, "utf8")).toBe(`${before}\n`);
    expect((await import("node:fs")).readdirSync(s.stateDir).filter((name) => name.endsWith(".tmp") || name === ".target-config.lock")).toEqual([]);
  });

  it("clears malformed lock entries without following symlinks", async () => {
    for (const content of ["", "not-a-pid\n"]) {
      const s = state();
      mkdirSync(s.stateDir, { recursive: true, mode: 0o700 });
      writeFileSync(join(s.stateDir, ".target-config.lock"), content, { mode: 0o600 });
      const result = await run(["unlock", ...common(s)]);
      expect(result.code).toBe(0);
      expect(JSON.parse(result.stdout).unlocked).toBe(true);
      expect(existsSync(join(s.stateDir, ".target-config.lock"))).toBe(false);
    }
    const s = state();
    mkdirSync(s.stateDir, { recursive: true, mode: 0o700 });
    const victim = join(s.root, "victim");
    writeFileSync(victim, "keep\n", { mode: 0o600 });
    symlinkSync(victim, join(s.stateDir, ".target-config.lock"));
    const result = await run(["unlock", ...common(s)]);
    expect(result.code).toBe(0);
    expect(JSON.parse(result.stdout).unlocked).toBe(true);
    expect(readFileSync(victim, "utf8")).toBe("keep\n");
  });

  it("reports relay status exit codes, stdout JSON, missing status, and owner-only checks", async () => {
    const s = state();
    mkdirSync(s.stateDir, { recursive: true, mode: 0o700 });

    const missing = await run(["status", ...common(s)]);
    expect(missing.code).toBe(1);
    expect(missing.stdout).toBe("");
    expect(missing.stderr).toContain("no relay status recorded yet");

    const statusFile = join(s.stateDir, "relay-status.json");
    const okStatus = {
      local: { paseo: "0.20.2", plugin: "0.11.0-relay.10", probe: "ok", checkedAt: "2026-12-08T00:00:00.000Z" },
      previousPaseo: "0.19.1",
      peers: {
        srv_ok: { name: "ok-peer", paseo: "0.19.1", result: "pass", protocol: { min: 1, max: 1 }, checkedAt: "2026-12-08T00:00:00.000Z" },
      },
    };
    writeFileSync(statusFile, JSON.stringify(okStatus, null, 2), { mode: 0o600 });
    const ok = await run(["status", ...common(s)]);
    expect(ok.code).toBe(0);
    expect(JSON.parse(ok.stdout)).toEqual(okStatus);

    const legacyAndUnreachable = {
      ...okStatus,
      peers: {
        srv_legacy: { name: "legacy-peer", paseo: "0.19.1", result: "pass-legacy", protocol: null, checkedAt: "2026-12-08T00:00:00.000Z" },
        srv_down: { name: "down-peer", paseo: null, result: "unreachable", reason: "ECONNREFUSED", protocol: null, checkedAt: "2026-12-08T00:00:00.000Z" },
      },
    };
    writeFileSync(statusFile, JSON.stringify(legacyAndUnreachable, null, 2), { mode: 0o600 });
    const nonFail = await run(["status", ...common(s)]);
    expect(nonFail.code).toBe(0);
    expect(JSON.parse(nonFail.stdout)).toEqual(legacyAndUnreachable);

    const peerFail = {
      ...okStatus,
      peers: {
        srv_bad: { name: "bad-peer", paseo: "0.18.0", result: "fail", reason: "older than minimum", protocol: null, checkedAt: "2026-12-08T00:00:00.000Z" },
      },
    };
    writeFileSync(statusFile, JSON.stringify(peerFail, null, 2), { mode: 0o600 });
    const failedPeer = await run(["status", ...common(s)]);
    expect(failedPeer.code).toBe(1);
    expect(JSON.parse(failedPeer.stdout)).toEqual(peerFail);

    const probeFail = {
      local: { paseo: "0.18.0", plugin: "0.11.0-relay.10", probe: "fail", reason: "older than minimum", checkedAt: "2026-12-08T00:00:00.000Z" },
      previousPaseo: null,
      peers: {},
    };
    writeFileSync(statusFile, JSON.stringify(probeFail, null, 2), { mode: 0o600 });
    const failedProbe = await run(["status", ...common(s)]);
    expect(failedProbe.code).toBe(1);
    expect(JSON.parse(failedProbe.stdout)).toEqual(probeFail);

    for (const invalidResult of ["unknown", "ok", "", null, 123]) {
      const unknownPeer = {
        ...okStatus,
        peers: {
          srv_bad: { name: "unknown-peer", paseo: "0.20.2", result: invalidResult, protocol: null, checkedAt: "2026-12-08T00:00:00.000Z" },
        },
      };
      writeFileSync(statusFile, JSON.stringify(unknownPeer, null, 2), { mode: 0o600 });
      const res = await run(["status", ...common(s)]);
      expect(res.code).toBe(1);
      expect(JSON.parse(res.stdout)).toEqual(unknownPeer);
    }

    const nonObjectPeer = {
      ...okStatus,
      peers: { srv_bad: "pass" },
    };
    writeFileSync(statusFile, JSON.stringify(nonObjectPeer, null, 2), { mode: 0o600 });
    const badShapeRes = await run(["status", ...common(s)]);
    expect(badShapeRes.code).toBe(1);
    expect(JSON.parse(badShapeRes.stdout)).toEqual(nonObjectPeer);

    chmodSync(statusFile, 0o644);
    const unsafePerm = await run(["status", ...common(s)]);
    expect(unsafePerm.code).toBe(1);
    expect(unsafePerm.stdout).toBe("");

    chmodSync(statusFile, 0o600);
    const replacement = join(s.root, "replacement-status.json");
    writeFileSync(replacement, JSON.stringify(okStatus), { mode: 0o600 });
    unlinkSync(statusFile);
    symlinkSync(replacement, statusFile);
    const symlinked = await run(["status", ...common(s)]);
    expect(symlinked.code).toBe(1);
    expect(symlinked.stdout).toBe("");
  });
});
