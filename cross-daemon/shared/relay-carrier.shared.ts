import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";
import { peerSchema } from "./cross-daemon.shared";
import { targetCallRequestSchema, targetListRequestSchema } from "./target-registry.shared";

export const RELAY_CARRIER_PROTOCOL_VERSION = 1 as const;
export const RELAY_CARRIER_CLIENT_VERSION = "0.18.2" as const;
export const RELAY_CARRIER_DAEMON_VERSION = "0.18.2" as const;
export const RELAY_CARRIER_MAX_REQUEST_BYTES = 256 * 1024;
// Four MiB payloads pass with headroom; the eight MiB measurement remains the typed boundary case.
export const RELAY_CARRIER_MAX_RESPONSE_BYTES = 4 * 1024 * 1024 + 64 * 1024;
export const RELAY_CARRIER_OVERSIZE_HINT = "reply too large: page or filter (keys/limit/includeBody=false)";
// Keep the receiver timer well below Node's signed 32-bit setTimeout limit.
export const RELAY_CARRIER_MAX_DEADLINE_MS = 120_000;

export const relayCarrierErrorCodes = [
  "malformed",
  "oversize",
  "version-mismatch",
  "unavailable",
  "timeout",
  "outcome-unknown",
  "handler-error",
  "manifest-drift",
  "unknown-registration",
] as const;

const requestId = z.string().regex(/^[0-9a-f-]{36}$/i, "requestId must be a UUID");

export const relayCarrierRequestSchema = z.object({
  // Keep this field numeric here so the receiver can return a typed version-mismatch
  // reply instead of turning a newer envelope into an indistinguishable malformed one.
  protocolVersion: z.number().int().positive(),
  requestId,
  operation: z.string().min(1).max(128),
  // Relative budget avoids comparing clocks belonging to different daemons.
  deadlineMs: z.number().int().nonnegative().max(RELAY_CARRIER_MAX_DEADLINE_MS),
  mutating: z.boolean(),
  payload: z.unknown(),
});

const relayCarrierErrorSchema = z.object({
  code: z.enum(relayCarrierErrorCodes),
  message: z.string().min(1).max(512),
  executionStarted: z.boolean(),
});

export const relayCarrierReplySchema = z.discriminatedUnion("status", [
  z.object({
    status: z.literal("ok"),
    protocolVersion: z.literal(RELAY_CARRIER_PROTOCOL_VERSION),
    requestId,
    payload: z.unknown(),
  }),
  z.object({
    status: z.literal("error"),
    protocolVersion: z.literal(RELAY_CARRIER_PROTOCOL_VERSION),
    requestId,
    error: relayCarrierErrorSchema,
  }),
]);

export type RelayCarrierRequest = z.infer<typeof relayCarrierRequestSchema>;
export type RelayCarrierReply = z.infer<typeof relayCarrierReplySchema>;

export const relayCarrierRpc = defineRpc({
  name: "cross-daemon.relay",
  input: relayCarrierRequestSchema,
  output: relayCarrierReplySchema,
});

export const relayCarrierTestTrigger = defineRpc({
  name: "cross-daemon.test-relay-trigger",
  input: z.object({
    peer: peerSchema,
    payload: z.unknown(),
  }).strict(),
  output: z.unknown(),
});

// Narrow, opt-in real-daemon target qualification hook. It has fixed target names and only
// exposes the two MCP operations needed by the laptop integration test.
export const relayCarrierTestTargetTrigger = defineRpc({
  name: "cross-daemon.test-target-trigger",
  input: z.object({
    peer: peerSchema,
    request: z.discriminatedUnion("kind", [
      z.object({ kind: z.literal("tools/list"), request: targetListRequestSchema.extend({ target: z.enum(["test-alpha", "test-beta", "test-disabled"]) }) }),
      z.object({ kind: z.literal("tools/call"), request: targetCallRequestSchema.extend({ target: z.enum(["test-alpha", "test-beta", "test-disabled"]) }) }),
    ]),
  }).strict(),
  output: z.unknown(),
});

export const relayCarrierTestPolicyTrigger = defineRpc({
  name: "cross-daemon.test-target-policy",
  input: z.object({ peer: peerSchema, action: z.enum(["create", "change", "enable"]) }).strict(),
  output: z.unknown(),
});

// Narrow, opt-in injection qualification hook. It reuses the production agent.create
// preparation path and is enabled only in isolated integration daemons.
export const relayCarrierTestInjectionTrigger = defineRpc({
  name: "cross-daemon.test-injection-trigger",
  input: z.object({
    peer: peerSchema,
    target: z.literal("test-alpha"),
    provider: z.string().min(1),
  }).strict(),
  output: z.object({
    server: z.record(z.string(), z.json()).nullable(),
    tools: z.array(z.json()),
  }),
});

