import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";
import { remoteTargetPeerNameSchema } from "./cross-daemon.shared";
import { isLoopbackHttpUrl } from "./target-registry.shared";

export const HTTP_TUNNEL_PROTOCOL_VERSION = 1 as const;
export const HTTP_TUNNEL_MAX_LISTENERS = 16;
export const HTTP_TUNNEL_MAX_ROUTES = 16;
export const HTTP_TUNNEL_DEFAULT_DEADLINE_MS = 60_000;
// Streaming responses can span multiple pull RPCs up to 120 s; single non-promoted RPCs are
// bounded by @getpaseo/client's 60 s DEFAULT_SESSION_RPC_TIMEOUT_MS.
export const HTTP_TUNNEL_MAX_DEADLINE_MS = 120_000;
export const HTTP_TUNNEL_DEFAULT_CONNECT_TIMEOUT_MS = 10_000;
// Eight MiB accommodates >= 4 MiB HTTP payloads comfortably below the 32 MiB relay frame ceiling.
export const HTTP_TUNNEL_DEFAULT_MAX_REQUEST_BYTES = 8 * 1024 * 1024;
export const HTTP_TUNNEL_DEFAULT_MAX_RESPONSE_BYTES = 8 * 1024 * 1024;
export const HTTP_TUNNEL_MAX_BODY_BYTES = 16 * 1024 * 1024;
export const HTTP_TUNNEL_DEFAULT_STREAM_WAIT_MS = 15_000;
export const HTTP_TUNNEL_MAX_STREAM_WAIT_MS = 30_000;
export const HTTP_TUNNEL_DEFAULT_STREAM_IDLE_TIMEOUT_MS = 45_000;

export const tunnelNameSchema = z.string().min(1).max(128).regex(/^[A-Za-z0-9._-]+$/);

// Restrict listeners to explicit loopback addresses so wildcard bindings (0.0.0.0 / ::) are impossible.
export const tunnelListenHostSchema = z.enum(["127.0.0.1", "::1"]).default("127.0.0.1");
export type TunnelListenHost = z.infer<typeof tunnelListenHostSchema>;

export function isLoopbackTargetBaseUrl(value: string): boolean {
  if (!isLoopbackHttpUrl(value)) return false;
  try {
    const parsed = new URL(value);
    return parsed.search === "" && parsed.hash === "";
  } catch {
    return false;
  }
}

export function isValidTunnelRequestPath(path: string): boolean {
  if (!path.startsWith("/") || path.startsWith("//")) return false;
  return !/[\x00-\x1f\x7f\\]/.test(path);
}

export const tunnelListenerConfigSchema = z.object({
  name: tunnelNameSchema,
  enabled: z.boolean().default(true),
  listenHost: tunnelListenHostSchema,
  listenPort: z.number().int().min(1).max(65535),
  peer: remoteTargetPeerNameSchema,
  target: tunnelNameSchema,
  deadlineMs: z.number().int().positive().max(HTTP_TUNNEL_MAX_DEADLINE_MS).default(HTTP_TUNNEL_DEFAULT_DEADLINE_MS),
  connectTimeoutMs: z.number().int().positive().max(HTTP_TUNNEL_MAX_DEADLINE_MS).default(HTTP_TUNNEL_DEFAULT_CONNECT_TIMEOUT_MS),
  maxRequestBytes: z.number().int().positive().max(HTTP_TUNNEL_MAX_BODY_BYTES).default(HTTP_TUNNEL_DEFAULT_MAX_REQUEST_BYTES),
  maxResponseBytes: z.number().int().positive().max(HTTP_TUNNEL_MAX_BODY_BYTES).default(HTTP_TUNNEL_DEFAULT_MAX_RESPONSE_BYTES),
}).strict();
export type TunnelListenerConfig = z.output<typeof tunnelListenerConfigSchema>;

export const tunnelRouteConfigSchema = z.object({
  name: tunnelNameSchema,
  enabled: z.boolean().default(true),
  targetUrl: z.string().url().refine(isLoopbackTargetBaseUrl, "tunnel targetUrl must be a loopback HTTP(S) URL without query or hash"),
  allowedPeers: z.array(remoteTargetPeerNameSchema).min(1).max(64),
  deadlineMs: z.number().int().positive().max(HTTP_TUNNEL_MAX_DEADLINE_MS).default(HTTP_TUNNEL_DEFAULT_DEADLINE_MS),
  maxRequestBytes: z.number().int().positive().max(HTTP_TUNNEL_MAX_BODY_BYTES).default(HTTP_TUNNEL_DEFAULT_MAX_REQUEST_BYTES),
  maxResponseBytes: z.number().int().positive().max(HTTP_TUNNEL_MAX_BODY_BYTES).default(HTTP_TUNNEL_DEFAULT_MAX_RESPONSE_BYTES),
}).strict();
export type TunnelRouteConfig = z.output<typeof tunnelRouteConfigSchema>;

export const localTunnelConfigSchema = z.object({
  version: z.literal(1),
  enabled: z.boolean().default(false),
  listeners: z.array(tunnelListenerConfigSchema).max(HTTP_TUNNEL_MAX_LISTENERS).default([]),
  routes: z.array(tunnelRouteConfigSchema).max(HTTP_TUNNEL_MAX_ROUTES).default([]),
}).strict().superRefine((config, context) => {
  const listenerNames = new Set<string>();
  const endpoints = new Set<string>();
  for (const [index, listener] of config.listeners.entries()) {
    if (listenerNames.has(listener.name)) {
      context.addIssue({ code: "custom", path: ["listeners", index, "name"], message: `duplicate tunnel listener name "${listener.name}"` });
    }
    listenerNames.add(listener.name);
    if (listener.enabled) {
      const endpoint = `${listener.listenHost}:${listener.listenPort}`;
      if (endpoints.has(endpoint)) {
        context.addIssue({ code: "custom", path: ["listeners", index, "listenPort"], message: `duplicate enabled listener endpoint ${endpoint}` });
      }
      endpoints.add(endpoint);
    }
  }
  const routeNames = new Set<string>();
  for (const [index, route] of config.routes.entries()) {
    if (routeNames.has(route.name)) {
      context.addIssue({ code: "custom", path: ["routes", index, "name"], message: `duplicate tunnel route name "${route.name}"` });
    }
    routeNames.add(route.name);
  }
});
export type LocalTunnelConfig = z.output<typeof localTunnelConfigSchema>;

const VALID_HEADER_NAME_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const INVALID_HEADER_VALUE_RE = /[^\t\x20-\x7e\x80-\xff]/;

export const httpHeaderPairSchema = z.tuple([
  z.string().min(1).max(256).refine((name) => VALID_HEADER_NAME_RE.test(name), "invalid header name"),
  z.string().max(65_536).refine((value) => !INVALID_HEADER_VALUE_RE.test(value), "invalid header value"),
]);
export type HttpHeaderPair = z.infer<typeof httpHeaderPairSchema>;

const uuidSchema = z.string().regex(/^[0-9a-f-]{36}$/i, "requestId must be a UUID");
const streamIdSchema = z.string().regex(/^[0-9a-f-]{36}$/i, "streamId must be a UUID");
const base64Schema = z.string().regex(/^[A-Za-z0-9+/]*={0,2}$/, "bodyBase64 must be valid base64");

export const tunnelErrorCodeSchema = z.enum([
  "malformed",
  "version-mismatch",
  "unavailable",
  "forbidden",
  "not-found",
  "oversize",
  "timeout",
  "upstream-error",
]);
export type TunnelErrorCode = z.infer<typeof tunnelErrorCodeSchema>;

export const tunnelHttpInputSchema = z.object({
  protocolVersion: z.number().int().positive(),
  requestId: uuidSchema,
  callerServerId: remoteTargetPeerNameSchema,
  target: tunnelNameSchema,
  method: z.string().min(1).max(16).regex(/^[A-Z]+$/).refine((m) => m !== "CONNECT", "CONNECT method is not supported"),
  path: z.string().min(1).max(8192).refine(isValidTunnelRequestPath, "invalid tunnel request path"),
  headers: z.array(httpHeaderPairSchema).max(256),
  bodyBase64: base64Schema,
  deadlineMs: z.number().int().positive().max(HTTP_TUNNEL_MAX_DEADLINE_MS),
  maxResponseBytes: z.number().int().positive().max(HTTP_TUNNEL_MAX_BODY_BYTES),
}).strict();
export type TunnelHttpInput = z.infer<typeof tunnelHttpInputSchema>;

export const tunnelHttpOutputSchema = z.discriminatedUnion("kind", [
  z.object({
    kind: z.literal("complete"),
    requestId: uuidSchema,
    status: z.number().int().min(100).max(599),
    headers: z.array(httpHeaderPairSchema),
    bodyBase64: base64Schema,
  }).strict(),
  z.object({
    kind: z.literal("stream"),
    requestId: uuidSchema,
    streamId: streamIdSchema,
    status: z.number().int().min(100).max(599),
    headers: z.array(httpHeaderPairSchema),
    chunkBase64: base64Schema,
    done: z.boolean(),
  }).strict(),
  z.object({
    kind: z.literal("error"),
    requestId: uuidSchema,
    status: z.number().int().min(400).max(599),
    code: tunnelErrorCodeSchema,
    message: z.string().min(1).max(512),
  }).strict(),
]);
export type TunnelHttpOutput = z.infer<typeof tunnelHttpOutputSchema>;

export const tunnelHttpRpc = defineRpc({
  name: "cross-daemon.tunnel-http",
  input: tunnelHttpInputSchema,
  output: tunnelHttpOutputSchema,
});

export const tunnelHttpPullInputSchema = z.object({
  protocolVersion: z.number().int().positive(),
  requestId: uuidSchema,
  callerServerId: remoteTargetPeerNameSchema,
  streamId: streamIdSchema,
  waitMs: z.number().int().nonnegative().max(HTTP_TUNNEL_MAX_STREAM_WAIT_MS),
}).strict();
export type TunnelHttpPullInput = z.infer<typeof tunnelHttpPullInputSchema>;

export const tunnelHttpPullOutputSchema = z.discriminatedUnion("kind", [
  z.object({
    kind: z.literal("chunk"),
    requestId: uuidSchema,
    chunkBase64: base64Schema,
    done: z.boolean(),
  }).strict(),
  z.object({
    kind: z.literal("error"),
    requestId: uuidSchema,
    status: z.number().int().min(400).max(599),
    code: tunnelErrorCodeSchema,
    message: z.string().min(1).max(512),
  }).strict(),
]);
export type TunnelHttpPullOutput = z.infer<typeof tunnelHttpPullOutputSchema>;

export const tunnelHttpPullRpc = defineRpc({
  name: "cross-daemon.tunnel-http-pull",
  input: tunnelHttpPullInputSchema,
  output: tunnelHttpPullOutputSchema,
});

export const tunnelHttpCloseInputSchema = z.object({
  protocolVersion: z.number().int().positive(),
  callerServerId: remoteTargetPeerNameSchema,
  streamId: streamIdSchema,
}).strict();

export const tunnelHttpCloseOutputSchema = z.object({
  closed: z.boolean(),
}).strict();

export const tunnelHttpCloseRpc = defineRpc({
  name: "cross-daemon.tunnel-http-close",
  input: tunnelHttpCloseInputSchema,
  output: tunnelHttpCloseOutputSchema,
});
