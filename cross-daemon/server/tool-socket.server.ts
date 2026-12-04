import { chmodSync, mkdirSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { dirname } from "node:path";
import { z } from "zod";
import { OWNER_ONLY_DIR, OWNER_ONLY_FILE } from "./private-json.server";
import type { Tools } from "./tools.server";
import type { TargetExecutor } from "./target-registry.server";
import type { TargetRequest } from "../shared/target-registry.shared";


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

export type TargetCall = (request: TargetRequest, callerAgentId: string | null) => Promise<{ manifest: string; result: unknown }>;

async function answer(tools: Tools, targetExecutor: TargetExecutor | undefined, targetCall: TargetCall | undefined, body: string): Promise<unknown> {
  const parsed = JSON.parse(body) as unknown;
  const targetRequest = targetSocketRequestSchema.safeParse(parsed);
  if (targetRequest.success) {
    if (!targetExecutor && !targetCall) return { error: "Target forwarding is unavailable" };
    try {
      const request = targetRequest.data.type === "target-list"
        ? { kind: "tools/list" as const, request: { target: targetRequest.data.target, ...(targetRequest.data.expectedManifest ? { expectedManifest: targetRequest.data.expectedManifest } : {}) } }
        : { kind: "tools/call" as const, request: { target: targetRequest.data.target, name: targetRequest.data.name, arguments: targetRequest.data.arguments, ...(targetRequest.data.expectedManifest ? { expectedManifest: targetRequest.data.expectedManifest } : {}) } };
      const result = targetCall
        ? await targetCall(request, targetRequest.data.callerAgentId)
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

// One request per connection: the tool proxy writes a JSON request and half-closes; the reply is
// the whole response stream.
export function serveTools(socketPath: string, tools: Tools, targetExecutor?: TargetExecutor, targetCall?: TargetCall): () => void {
  mkdirSync(dirname(socketPath), { recursive: true, mode: OWNER_ONLY_DIR });
  rmSync(socketPath, { force: true });
  const server = createServer({ allowHalfOpen: true }, (socket) => {
    let body = "";
    socket.setEncoding("utf8");
    socket.on("data", (chunk) => {
      body += chunk;
    });
    socket.on("end", () => {
      answer(tools, targetExecutor, targetCall, body)
        .catch((error: unknown) => ({ error: `Unreadable tool request: ${String(error)}` }))
        .then((reply) => socket.end(JSON.stringify(reply)));
    });
    socket.on("error", (error) => console.warn("cross-daemon: tool connection failed", error));
  });
  server.on("error", (error) => console.error("cross-daemon: the tool socket failed", error));
  server.listen(socketPath, () => chmodSync(socketPath, OWNER_ONLY_FILE));
  return () => {
    server.close();
    rmSync(socketPath, { force: true });
  };
}
