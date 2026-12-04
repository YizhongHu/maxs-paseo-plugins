import { z } from "zod";

export const TARGET_REGISTRY_PROTOCOL_VERSION = 1 as const;
export const TARGET_REGISTRY_MAX_NAME_LENGTH = 128;
export const TARGET_REGISTRY_MAX_DEADLINE_MS = 120_000;
export const TARGET_REGISTRY_MAX_REQUEST_BYTES = 256 * 1024;
export const TARGET_REGISTRY_DEFAULT_RESPONSE_BYTES = 256 * 1024;
export const TARGET_REGISTRY_MAX_RESPONSE_BYTES = 4 * 1024 * 1024;
export const TARGET_REGISTRY_OVERSIZE_HINT = "reply too large: page or filter (keys/limit/includeBody=false)";

export const targetNameSchema = z.string().min(1).max(TARGET_REGISTRY_MAX_NAME_LENGTH).regex(/^[A-Za-z0-9._-]+$/);
export const targetHeaderReferenceSchema = z.string().min(1).max(128).regex(/^[A-Za-z0-9._-]+$/);
export const targetManifestSchema = z.object({
  version: z.string().regex(/^[0-9a-f]{64}$/),
  tools: z.array(z.json()),
});

const loopbackHttpUrlSchema = z.string().url().refine((value) => {
  try {
    const url = new URL(value);
    return (url.protocol === "http:" || url.protocol === "https:")
      && ["localhost", "127.0.0.1", "[::1]", "::1"].includes(url.hostname);
  } catch {
    return false;
  }
}, "target URL must be loopback HTTP");

export const targetRegistrationConfigSchema = z.object({
  name: targetNameSchema,
  url: loopbackHttpUrlSchema,
  deadlineMs: z.number().int().positive().max(TARGET_REGISTRY_MAX_DEADLINE_MS).default(30_000),
  maxRequestBytes: z.number().int().positive().max(TARGET_REGISTRY_MAX_REQUEST_BYTES).default(TARGET_REGISTRY_MAX_REQUEST_BYTES),
  maxResponseBytes: z.number().int().positive().max(TARGET_REGISTRY_MAX_RESPONSE_BYTES).default(TARGET_REGISTRY_DEFAULT_RESPONSE_BYTES),
  // A null manifest is an unapproved registration. It can be discovered locally but is never executable.
  manifest: targetManifestSchema.nullable().default(null),
  enabled: z.boolean().default(false),
  // Header names and opaque local references are safe to persist in settings. Values live in the sealed store.
  headerRefs: z.record(z.string().min(1).max(128), targetHeaderReferenceSchema).default({}),
}).strict().superRefine((registration, context) => {
  if (registration.enabled && registration.manifest === null) {
    context.addIssue({ code: "custom", path: ["manifest"], message: "an enabled target must have an approved manifest" });
  }
});
export type TargetRegistrationConfig = z.output<typeof targetRegistrationConfigSchema>;

// This documentation-friendly example is deliberately disabled and is not contacted by default.
export const disabledLocalMcpExample: TargetRegistrationConfig = targetRegistrationConfigSchema.parse({
  name: "example-target",
  url: "http://127.0.0.1:43123/mcp",
  enabled: false,
});

export const targetRegistrationSchema = z.object({
  name: targetNameSchema,
  url: z.string().url(),
  manifest: targetManifestSchema,
  deadlineMs: z.number().int().positive().max(TARGET_REGISTRY_MAX_DEADLINE_MS).default(30_000),
  maxRequestBytes: z.number().int().positive().max(TARGET_REGISTRY_MAX_REQUEST_BYTES).default(TARGET_REGISTRY_MAX_REQUEST_BYTES),
  maxResponseBytes: z.number().int().positive().max(TARGET_REGISTRY_MAX_RESPONSE_BYTES).default(TARGET_REGISTRY_DEFAULT_RESPONSE_BYTES),
  enabled: z.boolean().default(true),
  // Kept in the local registry and never included in a relay payload.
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
