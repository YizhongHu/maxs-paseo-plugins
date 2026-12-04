import { join } from "node:path";
import { z } from "zod";
import { targetManifestSchema, targetNameSchema } from "../shared/target-registry.shared";
import { readPrivateJson, writePrivateJson } from "./private-json.server";

export const REMOTE_TARGET_MANIFESTS_FILE = "remote-target-manifests.json";

const remoteTargetManifestEntrySchema = z.object({
  key: z.string().min(1).max(512),
  peer: z.string().min(1).max(256),
  target: targetNameSchema,
  manifest: targetManifestSchema,
}).strict();

const remoteTargetManifestFileSchema = z.object({
  version: z.literal(1),
  entries: z.array(remoteTargetManifestEntrySchema).max(32),
}).strict();

export type RemoteTargetManifest = z.infer<typeof remoteTargetManifestEntrySchema>;

export function remoteTargetManifestsPath(stateDir: string): string {
  return join(stateDir, REMOTE_TARGET_MANIFESTS_FILE);
}

export function readRemoteTargetManifests(stateDir: string): RemoteTargetManifest[] {
  return readPrivateJson(remoteTargetManifestsPath(stateDir), remoteTargetManifestFileSchema, { version: 1, entries: [] }).entries;
}

export function writeRemoteTargetManifests(stateDir: string, entries: readonly RemoteTargetManifest[]): void {
  writePrivateJson(remoteTargetManifestsPath(stateDir), { version: 1, entries });
}
