import { z } from "zod";

export const TARGET_REGISTRY_PROTOCOL_VERSION = 1 as const;
export const TARGET_REGISTRY_MAX_NAME_LENGTH = 128;
export const TARGET_REGISTRY_MAX_DEADLINE_MS = 120_000;
export const TARGET_REGISTRY_MAX_REQUEST_BYTES = 256 * 1024;
export const TARGET_REGISTRY_MAX_RESPONSE_BYTES = 256 * 1024;

export const targetNameSchema = z.string().min(1).max(TARGET_REGISTRY_MAX_NAME_LENGTH).regex(/^[A-Za-z0-9._-]+$/);
export const targetManifestSchema = z.object({
  version: z.string().regex(/^[0-9a-f]{64}$/),
  tools: z.array(z.unknown()),
});

export const targetRegistrationSchema = z.object({
  name: targetNameSchema,
  url: z.string().url(),
  manifest: targetManifestSchema,
  deadlineMs: z.number().int().positive().max(TARGET_REGISTRY_MAX_DEADLINE_MS).default(30_000),
  maxRequestBytes: z.number().int().positive().max(TARGET_REGISTRY_MAX_REQUEST_BYTES).default(TARGET_REGISTRY_MAX_REQUEST_BYTES),
  maxResponseBytes: z.number().int().positive().max(TARGET_REGISTRY_MAX_RESPONSE_BYTES).default(TARGET_REGISTRY_MAX_RESPONSE_BYTES),
  enabled: z.boolean().default(true),
  // Kept in the laptop-local registry and never included in a relay payload.
  headers: z.record(z.string(), z.string()).default({}),
});
export type TargetRegistration = z.output<typeof targetRegistrationSchema>;

export const targetListRequestSchema = z.object({
  target: targetNameSchema,
  expectedManifest: z.string().regex(/^[0-9a-f]{64}$/).optional(),
}).strict();

export const targetCallRequestSchema = z.object({
  target: targetNameSchema,
  name: z.string().min(1).max(256),
  arguments: z.unknown().default({}),
  expectedManifest: z.string().regex(/^[0-9a-f]{64}$/).optional(),
}).strict();

export const targetRequestSchema = z.discriminatedUnion("kind", [
  z.object({ kind: z.literal("tools/list"), request: targetListRequestSchema }),
  z.object({ kind: z.literal("tools/call"), request: targetCallRequestSchema }),
]);
export type TargetRequest = z.infer<typeof targetRequestSchema>;

export const targetErrorCodes = ["unavailable", "timeout", "outcome-unknown", "manifest-drift", "oversize", "unknown-registration"] as const;
export type TargetErrorCode = (typeof targetErrorCodes)[number];

export const targetResponseSchema = z.object({
  manifest: z.string().regex(/^[0-9a-f]{64}$/),
  result: z.unknown(),
});

export function targetOperation(kind: TargetRequest["kind"]): string {
  return `mcp.${kind}`;
}
