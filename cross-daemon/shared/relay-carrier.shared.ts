import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";
import { peerSchema } from "./cross-daemon.shared";
import compatibilityJson from "./relay-compatibility.json";
import { targetCallRequestSchema, targetListRequestSchema } from "./target-registry.shared";

export const CROSS_DAEMON_PLUGIN_VERSION = "0.11.0-relay.7" as const;
export const RELAY_CARRIER_MAX_REQUEST_BYTES = 256 * 1024;
// Four MiB payloads pass with headroom; the eight MiB measurement remains the typed boundary case.
export const RELAY_CARRIER_MAX_RESPONSE_BYTES = 4 * 1024 * 1024 + 64 * 1024;
export const RELAY_CARRIER_OVERSIZE_HINT = "reply too large: page or filter (keys/limit/includeBody=false)";
// Keep the receiver timer well below Node's signed 32-bit setTimeout limit.
export const RELAY_CARRIER_MAX_DEADLINE_MS = 120_000;

export const relayCarrierProtocolRangeSchema = z.object({
  min: z.number().int().positive(),
  max: z.number().int().positive(),
}).refine((range) => range.min <= range.max, "carrier protocol min must be <= max");
export type RelayCarrierProtocolRange = z.infer<typeof relayCarrierProtocolRangeSchema>;

export const relayCompatibilityPolicySchema = z.enum(["exact", "capability", "allow-list"]);
export type RelayCompatibilityPolicy = z.infer<typeof relayCompatibilityPolicySchema>;

export const relayCompatibilitySchema = z.object({
  schema: z.literal(1),
  policy: relayCompatibilityPolicySchema,
  minPaseoVersion: z.string().min(1),
  verifiedPaseoVersions: z.array(z.string().min(1)).min(1),
  carrierProtocol: relayCarrierProtocolRangeSchema,
  selfTest: z.object({
    operation: z.literal("carrier.hello"),
    deadlineMs: z.number().int().positive().max(RELAY_CARRIER_MAX_DEADLINE_MS),
  }),
}).superRefine((value, context) => {
  if (value.policy === "exact" && value.verifiedPaseoVersions.length !== 1) {
    context.addIssue({
      code: "custom",
      path: ["verifiedPaseoVersions"],
      message: 'policy "exact" requires verifiedPaseoVersions to have exactly one entry',
    });
  }
});
export type RelayCompatibility = z.infer<typeof relayCompatibilitySchema>;

export const RELAY_COMPATIBILITY: RelayCompatibility = relayCompatibilitySchema.parse(compatibilityJson);

function soleVerifiedExactVersion(compatibility: RelayCompatibility): string {
  if (compatibility.policy !== "exact" || compatibility.verifiedPaseoVersions.length !== 1) {
    throw new Error('exact relay carrier pin requires policy="exact" with a single verifiedPaseoVersions entry');
  }
  return compatibility.verifiedPaseoVersions[0];
}

export const RELAY_CARRIER_PROTOCOL_VERSION = RELAY_COMPATIBILITY.carrierProtocol.max as 1;
export const RELAY_CARRIER_CLIENT_VERSION = soleVerifiedExactVersion(RELAY_COMPATIBILITY);
export const RELAY_CARRIER_DAEMON_VERSION = soleVerifiedExactVersion(RELAY_COMPATIBILITY);
export const RELAY_CARRIER_PROTOCOL_RANGE = RELAY_COMPATIBILITY.carrierProtocol;
export const RELAY_CARRIER_HELLO_OPERATION = RELAY_COMPATIBILITY.selfTest.operation;
export const RELAY_CARRIER_HELLO_DEADLINE_MS = RELAY_COMPATIBILITY.selfTest.deadlineMs;

export function hasCarrierProtocolOverlap(a: RelayCarrierProtocolRange, b: RelayCarrierProtocolRange): boolean {
  return Math.max(a.min, b.min) <= Math.min(a.max, b.max);
}

export function negotiateCarrierProtocol(a: RelayCarrierProtocolRange, b: RelayCarrierProtocolRange): number | null {
  const overlapMax = Math.min(a.max, b.max);
  return Math.max(a.min, b.min) <= overlapMax ? overlapMax : null;
}

const helloNonceSchema = z.string().regex(/^[0-9a-f]{32}$/, "nonce must be 32 lowercase hex characters");

export const relayCarrierHelloRequestSchema = z.object({
  nonce: helloNonceSchema,
  protocol: relayCarrierProtocolRangeSchema,
});
export type RelayCarrierHelloRequest = z.infer<typeof relayCarrierHelloRequestSchema>;

export const relayCarrierHelloReplySchema = z.object({
  nonce: helloNonceSchema,
  serverId: z.string().min(1),
  protocol: relayCarrierProtocolRangeSchema,
  plugin: z.string().min(1),
  paseo: z.string().min(1),
  operations: z.array(z.string().min(1)),
});
export type RelayCarrierHelloReply = z.infer<typeof relayCarrierHelloReplySchema>;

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

export const relayCarrierTestHelloTrigger = defineRpc({
  name: "cross-daemon.test-hello-trigger",
  input: z.object({
    peer: peerSchema,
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

