import { existsSync, lstatSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { z } from "zod";
import { targetRegistrationConfigSchema } from "../shared/target-registry.shared";

export const TARGET_CONFIG_FILE = "targets.json";
export const TARGET_CONFIG_VERSION = 1 as const;

export const localTargetConfigSchema = z.object({
  version: z.literal(TARGET_CONFIG_VERSION),
  targets: z.array(targetRegistrationConfigSchema).max(32),
}).strict();
export type LocalTargetConfig = z.output<typeof localTargetConfigSchema>;

export class TargetConfigFileError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TargetConfigFileError";
  }
}

function ownerOnly(file: string): void {
  const stat = lstatSync(file);
  if (!stat.isFile() || (stat.mode & 0o777) !== 0o600) throw new TargetConfigFileError("target configuration file permissions are invalid");
  if (typeof process.getuid === "function" && stat.uid !== process.getuid()) throw new TargetConfigFileError("target configuration file owner is invalid");
}

export function targetConfigPath(stateDir: string): string {
  return join(stateDir, TARGET_CONFIG_FILE);
}

export function readLocalTargetConfig(stateDir: string): LocalTargetConfig {
  const file = targetConfigPath(stateDir);
  if (!existsSync(file)) return { version: TARGET_CONFIG_VERSION, targets: [] };
  ownerOnly(file);
  let parsed: unknown;
  try {
    parsed = JSON.parse(readFileSync(file, "utf8"));
  } catch {
    throw new TargetConfigFileError("target configuration file is unreadable");
  }
  const result = localTargetConfigSchema.safeParse(parsed);
  if (!result.success) throw new TargetConfigFileError("target configuration file is invalid");
  return result.data;
}
