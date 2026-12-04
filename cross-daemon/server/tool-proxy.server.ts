import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { OWNER_ONLY_DIR } from "./private-json.server";
import type { ToolDefinition } from "./tools.server";

const PROXY_FILE = "tool-proxy.cjs";

export function targetProxyFileName(structuredKey: string): string {
  const digest = createHash("sha256").update(structuredKey, "utf8").digest("hex").slice(0, 32);
  return `target-proxy-${digest}.cjs`;
}

export function isToolProxyReady(proxyPath: string): boolean {
  try {
    return statSync(proxyPath).isFile() && statSync(proxyPath).size > 0;
  } catch {
    return false;
  }
}

export async function waitForToolProxyReady(proxyPath: string, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!isToolProxyReady(proxyPath)) {
    if (Date.now() >= deadline) throw new Error(`tool proxy was not ready: ${proxyPath}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

// The MCP server an agent's provider launches. It lists its tools itself and forwards each call to the
// plugin over a local socket, so the tools' logic, and the message queue, live in the long-running
// plugin process. The daemon evaluates plugin code in memory, so this function is written out as a
// standalone script and must not reference anything outside itself.
function toolProxyMain(settings: { socketPath: string; tools: unknown[]; target?: string; expectedManifest?: string }): void {
  const net: typeof import("node:net") = require("node:net");
  const callerAgentId = process.env.PASEO_AGENT_ID ?? null;
  const maxLineBytes = 256 * 1024;
  const maxReplyBytes = 4 * 1024 * 1024 + 64 * 1024;
  // Above a send's worst case: three CLI calls of up to 90 s each, plus waiting for another send.
  const pluginTimeoutMs = 360_000;

  const askPlugin = (request: object) =>
    new Promise<Record<string, unknown>>((resolve) => {
      let reply = "";
      let replyBytes = 0;
      let settled = false;
      const socket = net.createConnection(settings.socketPath);
      socket.setEncoding("utf8");
      socket.setTimeout(pluginTimeoutMs, () => {
        if (settled) return;
        settled = true;
        socket.destroy();
        resolve({ error: `The cross-daemon plugin did not answer within ${pluginTimeoutMs / 1000} s. A message may still be delivered; check before sending again.` });
      });
      socket.on("data", (chunk: string) => {
        if (settled) return;
        replyBytes += Buffer.byteLength(chunk, "utf8");
        if (replyBytes > maxReplyBytes) {
          settled = true;
          socket.destroy();
          resolve({ error: "The cross-daemon plugin reply exceeds the size limit" });
          return;
        }
        reply += chunk;
      });
      socket.on("end", () => {
        if (settled) return;
        settled = true;
        try {
          resolve(JSON.parse(reply));
        } catch {
          resolve({ error: `Unreadable reply from the cross-daemon plugin: ${reply.slice(0, 200)}` });
        }
      });
      socket.on("error", (error: Error) => {
        if (settled) return;
        settled = true;
        resolve({ error: `The cross-daemon plugin is not running: ${error.message}` });
      });
      socket.end(JSON.stringify(request));
    });

  const isRecord = (value: unknown): value is Record<string, unknown> => typeof value === "object" && value !== null;
  const send = (message: object) => {
    const encoded = JSON.stringify(message);
    if (Buffer.byteLength(encoded, "utf8") <= maxReplyBytes) {
      process.stdout.write(`${encoded}\n`);
      return;
    }
    const id = isRecord(message) ? message.id ?? null : null;
    process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", id, error: { code: -32000, message: "Reply exceeds size limit" } })}\n`);
  };
  const fail = (id: unknown, code: number, message: string) => send({ jsonrpc: "2.0", id, error: { code, message } });

  const processLine = async (line: string) => {
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      fail(null, -32700, "Parse error");
      return;
    }
    if (!isRecord(parsed)) {
      fail(null, -32600, "Invalid request");
      return;
    }
    const message = parsed;
    const params = isRecord(message.params) ? message.params : {};
    if (message.id === undefined) return;
    const reply = (result: object) => send({ jsonrpc: "2.0", id: message.id, result });

    if (message.method === "initialize") {
      reply({
        protocolVersion: typeof params.protocolVersion === "string" ? params.protocolVersion : "2025-06-18",
        capabilities: { tools: {} },
        serverInfo: { name: "cross-daemon", version: "1" },
      });
    } else if (message.method === "ping") {
      reply({});
    } else if (message.method === "tools/list") {
      if (settings.target) {
        const answer = await askPlugin({
          type: "target-list",
          target: settings.target,
          ...(settings.expectedManifest ? { expectedManifest: settings.expectedManifest } : {}),
          callerAgentId,
        });
        if (isRecord(answer.result)) reply(answer.result);
        else reply({ content: [{ type: "text", text: String(answer.error ?? "The target did not return an MCP result") }], isError: true });
      } else {
        reply({ tools: settings.tools });
      }
    } else if (message.method === "tools/call") {
      if (settings.target) {
        const tool = settings.tools.find((candidate) => isRecord(candidate) && candidate.name === params.name);
        if (!tool) {
          fail(message.id, -32602, "Unknown tool");
          return;
        }
        const answer = await askPlugin({
          type: "target-call",
          target: settings.target,
          name: params.name,
          arguments: params.arguments ?? {},
          ...(settings.expectedManifest ? { expectedManifest: settings.expectedManifest } : {}),
          callerAgentId,
        });
        if (isRecord(answer.result)) reply(answer.result);
        else reply({ content: [{ type: "text", text: String(answer.error ?? "The target did not return an MCP result") }], isError: true });
        return;
      }
      const answer = await askPlugin({
        type: "call",
        name: params.name,
        arguments: params.arguments ?? {},
        callerAgentId,
      });
      const text = typeof answer.text === "string" ? answer.text : String(answer.error ?? "No reply");
      reply({ content: [{ type: "text", text }], isError: answer.isError === true || answer.error !== undefined });
    } else {
      fail(message.id, -32601, `Method not found: ${String(message.method)}`);
    }
  };

  let line = "";
  let lineBytes = 0;
  let lineTooLarge = false;
  process.stdin.setEncoding("utf8");
  process.stdin.on("data", (chunk: string) => {
    let start = 0;
    while (start < chunk.length) {
      const newline = chunk.indexOf("\n", start);
      const piece = newline < 0 ? chunk.slice(start) : chunk.slice(start, newline);
      const pieceBytes = Buffer.byteLength(piece, "utf8");
      if (!lineTooLarge) {
        if (lineBytes + pieceBytes > maxLineBytes) lineTooLarge = true;
        else {
          line += piece;
          lineBytes += pieceBytes;
        }
      }
      if (newline < 0) break;
      if (lineTooLarge) fail(null, -32600, "Request line exceeds size limit");
      else void processLine(line);
      line = "";
      lineBytes = 0;
      lineTooLarge = false;
      start = newline + 1;
    }
  });
}

// Agents keep the path in their saved config, so it stays the same across plugin updates; the
// content is refreshed at every plugin start.
export function installToolProxy(stateDir: string, settings: { socketPath: string; tools: readonly ToolDefinition[] }): string {
  const proxyPath = join(stateDir, PROXY_FILE);
  const source = `(${toolProxyMain.toString()})(${JSON.stringify(settings)});\n`;
  try {
    if (existsSync(proxyPath) && readFileSync(proxyPath, "utf8") === source && isToolProxyReady(proxyPath)) return proxyPath;
  } catch {
    // Recreate a proxy that disappeared or became unreadable during startup.
  }
  mkdirSync(stateDir, { recursive: true, mode: OWNER_ONLY_DIR });
  const staging = `${proxyPath}.${process.pid}.tmp`;
  writeFileSync(staging, source);
  renameSync(staging, proxyPath);
  if (!isToolProxyReady(proxyPath)) throw new Error("tool proxy was not ready after installation");
  return proxyPath;
}

export function installTargetProxy(
  stateDir: string,
  settings: { socketPath: string; target: string; tools: readonly unknown[]; expectedManifest?: string },
): string {
  const proxyPath = join(stateDir, targetProxyFileName(settings.target));
  const source = `(${toolProxyMain.toString()})(${JSON.stringify({ ...settings, tools: [...settings.tools] })});\n`;
  try {
    if (existsSync(proxyPath) && readFileSync(proxyPath, "utf8") === source && isToolProxyReady(proxyPath)) return proxyPath;
  } catch {
    // Recreate a proxy that disappeared or became unreadable during startup.
  }
  mkdirSync(stateDir, { recursive: true, mode: OWNER_ONLY_DIR });
  const staging = `${proxyPath}.${process.pid}.tmp`;
  writeFileSync(staging, source);
  renameSync(staging, proxyPath);
  if (!isToolProxyReady(proxyPath)) throw new Error("target proxy was not ready after installation");
  return proxyPath;
}
