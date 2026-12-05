import { z } from "zod";
import contract from "./target-registry-contract.json";

export const TARGET_REGISTRY_PROTOCOL_VERSION = contract.protocolVersion as 1;
export const TARGET_REGISTRY_MAX_NAME_LENGTH = contract.maxNameLength;
export const TARGET_REGISTRY_NAME_PATTERN = contract.namePattern;
export const TARGET_REGISTRY_MAX_REFERENCE_LENGTH = contract.maxReferenceLength;
export const TARGET_REGISTRY_REFERENCE_PATTERN = contract.referencePattern;
export const TARGET_REGISTRY_MAX_DEADLINE_MS = contract.maxDeadlineMs;
export const TARGET_REGISTRY_MAX_REQUEST_BYTES = contract.maxRequestBytes;
export const TARGET_REGISTRY_DEFAULT_RESPONSE_BYTES = contract.defaultResponseBytes;
export const TARGET_REGISTRY_MAX_RESPONSE_BYTES = contract.maxResponseBytes;
export const TARGET_REGISTRY_MAX_TARGETS = contract.maxTargets;
export const TARGET_REGISTRY_LOOPBACK_HOSTS = contract.loopbackHosts;
export const TARGET_REGISTRY_OVERSIZE_HINT = contract.oversizeHint;
export const TARGET_REGISTRY_SEAL_PURPOSE = contract.sealPurpose;
export const TARGET_REGISTRY_MCP_PROTOCOL_VERSION = contract.mcpProtocolVersion;

export const targetNameSchema = z.string().min(1).max(TARGET_REGISTRY_MAX_NAME_LENGTH).regex(new RegExp(TARGET_REGISTRY_NAME_PATTERN));
export const targetHeaderReferenceSchema = z.string().min(1).max(TARGET_REGISTRY_MAX_REFERENCE_LENGTH).regex(new RegExp(TARGET_REGISTRY_REFERENCE_PATTERN));
export const targetManifestSchema = z.object({
  version: z.string().regex(/^[0-9a-f]{64}$/),
  tools: z.array(z.json()),
});

export function isLoopbackHttpUrl(value: string): boolean {
  try {
    const url = new URL(value);
    const authority = /^[a-z][a-z\d+.-]*:\/\/([^/?#]*)/i.exec(value)?.[1];
    if (!authority || authority.includes("@")) return false;
    if (/[\\%\u0000-\u0020]/.test(authority)) return false;
    const rawHost = authority.startsWith("[") ? authority.slice(0, authority.indexOf("]") + 1).toLowerCase() : authority.split(":", 1)[0].toLowerCase();
    return (url.protocol === "http:" || url.protocol === "https:")
      && TARGET_REGISTRY_LOOPBACK_HOSTS.includes(rawHost);
  } catch {
    return false;
  }
}

const loopbackHttpUrlSchema = z.string().url().refine(isLoopbackHttpUrl, "target URL must be loopback HTTP");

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
