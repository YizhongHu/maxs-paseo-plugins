import { chmodSync, mkdirSync, rmSync } from "node:fs";
import { createServer, type Socket } from "node:net";
import { dirname } from "node:path";
import { z } from "zod";
import { OWNER_ONLY_DIR, OWNER_ONLY_FILE } from "./private-json.server";
import type { Tools } from "./tools.server";
import type { TargetExecutor } from "./target-registry.server";
import type { TargetRequest } from "../shared/target-registry.shared";

export const TOOL_SOCKET_MAX_BODY_BYTES = 256 * 1024;
export const TOOL_SOCKET_MAX_REPLY_BYTES = 4 * 1024 * 1024 + 64 * 1024;
export const TOOL_SOCKET_READ_TIMEOUT_MS = 30_000;
export const TOOL_SOCKET_CONNECTION_LIFETIME_MS = 120_000;

export interface ToolSocketOptions {
  maxBodyBytes?: number;
  maxReplyBytes?: number;
  readTimeoutMs?: number;
  connectionLifetimeMs?: number;
}

const toolCallSchema = z.object({
  type: z.literal("call"),
  name: z.string(),
  arguments: z.unknown(),
  callerAgentId: z.string().nullable(),
});

const targetCallSchema = z.object({
  type: z.literal("target-call"),
  target: z.string().min(1),
  name: z.string().min(1),
  arguments: z.unknown(),
  expectedManifest: z.string().regex(/^[0-9a-f]{64}$/).optional(),
  callerAgentId: z.string().nullable(),
});
const targetListSchema = z.object({
  type: z.literal("target-list"),
  target: z.string().min(1),
  expectedManifest: z.string().regex(/^[0-9a-f]{64}$/).optional(),
  callerAgentId: z.string().nullable(),
});
const targetSocketRequestSchema = z.discriminatedUnion("type", [targetCallSchema, targetListSchema]);

export type TargetCall = (request: TargetRequest, callerAgentId: string | null, signal: AbortSignal) => Promise<{ manifest: string; result: unknown }>;

async function answer(tools: Tools, targetExecutor: TargetExecutor | undefined, targetCall: TargetCall | undefined, body: string, signal: AbortSignal): Promise<unknown> {
  const parsed = JSON.parse(body) as unknown;
  const targetRequest = targetSocketRequestSchema.safeParse(parsed);
  if (targetRequest.success) {
    if (!targetExecutor && !targetCall) return { error: "Target forwarding is unavailable" };
    try {
      const request = targetRequest.data.type === "target-list"
        ? { kind: "tools/list" as const, request: { target: targetRequest.data.target, ...(targetRequest.data.expectedManifest ? { expectedManifest: targetRequest.data.expectedManifest } : {}) } }
        : { kind: "tools/call" as const, request: { target: targetRequest.data.target, name: targetRequest.data.name, arguments: targetRequest.data.arguments, ...(targetRequest.data.expectedManifest ? { expectedManifest: targetRequest.data.expectedManifest } : {}) } };
      const result = targetCall
        ? await targetCall(request, targetRequest.data.callerAgentId, signal)
        : await targetExecutor!.execute(request);
      return { manifest: result.manifest, result: result.result };
    } catch (error) {
      return { error: error instanceof Error ? error.message : "Target forwarding failed" };
    }
  }
  const request = toolCallSchema.safeParse(parsed);
  if (!request.success) return { error: `Malformed tool request: ${z.prettifyError(request.error)}` };
  try {
    return await tools.call(request.data.name, request.data.arguments ?? {}, { callerAgentId: request.data.callerAgentId });
  } catch (error) {
    return { text: `cross-daemon tool ${request.data.name} failed: ${String(error)}`, isError: true };
  }
}

function encodeReply(reply: unknown, maxReplyBytes: number): string {
  const encoded = JSON.stringify(reply);
  if (Buffer.byteLength(encoded, "utf8") <= maxReplyBytes) return encoded;
  return JSON.stringify({ error: "Tool reply exceeds size limit" });
}

// One request per connection: the tool proxy writes a JSON request and half-closes; the reply is
// the whole response stream.
export function serveTools(socketPath: string, tools: Tools, targetExecutor?: TargetExecutor, targetCall?: TargetCall, options: ToolSocketOptions = {}): () => void {
  const maxBodyBytes = options.maxBodyBytes ?? TOOL_SOCKET_MAX_BODY_BYTES;
  const maxReplyBytes = options.maxReplyBytes ?? TOOL_SOCKET_MAX_REPLY_BYTES;
  const readTimeoutMs = options.readTimeoutMs ?? TOOL_SOCKET_READ_TIMEOUT_MS;
  const connectionLifetimeMs = options.connectionLifetimeMs ?? TOOL_SOCKET_CONNECTION_LIFETIME_MS;
  const sockets = new Set<Socket>();
  mkdirSync(dirname(socketPath), { recursive: true, mode: OWNER_ONLY_DIR });
  rmSync(socketPath, { force: true });
  const server = createServer({ allowHalfOpen: true }, (socket) => {
    sockets.add(socket);
    let body = "";
    let bodyBytes = 0;
    let rejected = false;
    let replied = false;
    const requestAbort = new AbortController();
    let lifetimeTimer: ReturnType<typeof setTimeout> | undefined;
    let destroyTimer: ReturnType<typeof setTimeout> | undefined;
    const reject = (message: string) => {
      if (rejected) return;
      rejected = true;
      replied = true;
      requestAbort.abort();
      socket.end(encodeReply({ error: message }, maxReplyBytes), () => socket.destroy());
      destroyTimer = setTimeout(() => socket.destroy(), 100);
    };
    socket.setEncoding("utf8");
    socket.setTimeout(readTimeoutMs, () => {
      reject("Tool request timed out");
    });
    lifetimeTimer = setTimeout(() => reject("Tool request lifetime exceeded"), connectionLifetimeMs);
    socket.on("data", (chunk) => {
      if (rejected || replied) return;
      const chunkBytes = Buffer.byteLength(chunk, "utf8");
      if (bodyBytes + chunkBytes > maxBodyBytes) {
        reject("Tool request exceeds size limit");
        return;
      }
      bodyBytes += chunkBytes;
      body += chunk;
    });
    socket.on("end", () => {
      if (rejected || replied) return;
      replied = true;
      socket.setTimeout(0);
      answer(tools, targetExecutor, targetCall, body, requestAbort.signal)
        .catch((error: unknown) => ({ error: `Unreadable tool request: ${String(error)}` }))
        .then((reply) => {
          if (lifetimeTimer) clearTimeout(lifetimeTimer);
          if (!rejected) socket.end(encodeReply(reply, maxReplyBytes));
        });
    });
    socket.on("error", (error) => console.warn("cross-daemon: tool connection failed", error));
    socket.on("close", () => {
      if (lifetimeTimer) clearTimeout(lifetimeTimer);
      if (destroyTimer) clearTimeout(destroyTimer);
      requestAbort.abort();
      sockets.delete(socket);
    });
  });
  server.on("error", (error) => console.error("cross-daemon: the tool socket failed", error));
  server.listen(socketPath, () => chmodSync(socketPath, OWNER_ONLY_FILE));
  return () => {
    for (const socket of sockets) socket.destroy();
    sockets.clear();
    server.close();
    rmSync(socketPath, { force: true });
  };
}
