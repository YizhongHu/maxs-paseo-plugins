import { createServer, type Server } from "node:http";
import { chmodSync, existsSync, lstatSync, mkdtempSync, readFileSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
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

function run(args: string[], input?: string): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [cli, ...args], { stdio: ["pipe", "pipe", "pipe"] });
    const stdout: Buffer[] = [];
    const stderr: Buffer[] = [];
    child.stdout.on("data", (chunk) => stdout.push(Buffer.from(chunk)));
    child.stderr.on("data", (chunk) => stderr.push(Buffer.from(chunk)));
    child.on("close", (code) => resolve({ code: code ?? 1, stdout: Buffer.concat(stdout).toString(), stderr: Buffer.concat(stderr).toString() }));
    if (input !== undefined) child.stdin.end(input);
    else child.stdin.end();
  });
}

async function fakeTarget() {
  let tools: unknown[] = [{ name: "alpha", description: "synthetic", inputSchema: { type: "object" } }];
  const server: Server = createServer(async (request, response) => {
    if (request.url?.includes("redirect")) {
      response.writeHead(302, { location: "http://127.0.0.1:1/mcp" }).end();
      return;
    }
    const chunks: Buffer[] = [];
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
    close: () => new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve())),
  };
}

function common(s: ReturnType<typeof state>) { return ["--state-dir", s.stateDir]; }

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
    const refused = await run(["enable", ...common(s), "--name", "alpha"]);
    expect(refused.code).not.toBe(0);
    expect(readFileSync(replacement)).toEqual(original);
    unlinkSync(file);
    writeFileSync(file, original, { mode: 0o600 });
    expect((await run(["enable", ...common(s), "--name", "alpha"])).code).not.toBe(0);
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
    expect(results.every((result) => result.code === 0)).toBe(true);
    expect(readLocalTargetConfig(s.stateDir).targets.map((target) => target.name).sort()).toEqual(Array.from({ length: 12 }, (_, index) => `target-${index}`).sort());
    expect((await import("node:fs")).readdirSync(s.stateDir).filter((name) => name.endsWith(".tmp") || name === ".target-config.lock")).toEqual([]);
  });
});
