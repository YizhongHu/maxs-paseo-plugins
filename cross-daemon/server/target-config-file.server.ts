import { join } from "node:path";
import { z } from "zod";
import { TARGET_REGISTRY_MAX_TARGETS, targetRegistrationConfigSchema } from "../shared/target-registry.shared";
import { OwnerOnlyFileError, readOwnerOnlyFile } from "./owner-only-file.server";

export const TARGET_CONFIG_FILE = "targets.json";
export const TARGET_CONFIG_VERSION = 1 as const;

export const localTargetConfigSchema = z.object({
  version: z.literal(TARGET_CONFIG_VERSION),
  targets: z.array(targetRegistrationConfigSchema).max(TARGET_REGISTRY_MAX_TARGETS),
}).strict();
export type LocalTargetConfig = z.output<typeof localTargetConfigSchema>;

export class TargetConfigFileError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TargetConfigFileError";
  }
}

export function targetConfigPath(stateDir: string): string {
  return join(stateDir, TARGET_CONFIG_FILE);
}

export function readLocalTargetConfig(stateDir: string): LocalTargetConfig {
  const file = targetConfigPath(stateDir);
  let text: string | undefined;
  try {
    text = readOwnerOnlyFile(file);
  } catch (error) {
    if (error instanceof OwnerOnlyFileError) throw new TargetConfigFileError(error.message.replace("owner-only file", "target configuration file"));
    throw new TargetConfigFileError("target configuration file is unreadable");
  }
  if (text === undefined) return { version: TARGET_CONFIG_VERSION, targets: [] };
  let parsed: unknown;
  try { parsed = JSON.parse(text); } catch { throw new TargetConfigFileError("target configuration file is unreadable"); }
  const result = localTargetConfigSchema.safeParse(parsed);
  if (!result.success) throw new TargetConfigFileError("target configuration file is invalid");
  return result.data;
}
