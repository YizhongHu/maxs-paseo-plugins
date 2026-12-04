import { lstatSync } from "node:fs";
import { join } from "node:path";
import { z } from "zod";
import { targetManifestSchema, targetNameSchema } from "../shared/target-registry.shared";
import { targetManifestVersion } from "./target-registry.server";
import { OWNER_ONLY_FILE, readPrivateJson, writePrivateJson } from "./private-json.server";

export const REMOTE_TARGET_MANIFESTS_FILE = "remote-target-manifests.json";

const remoteTargetManifestEntrySchema = z.object({
  key: z.string().min(1).max(768),
  peer: z.string().min(1).max(256),
  target: targetNameSchema,
  manifest: targetManifestSchema,
}).strict();

const remoteTargetManifestFileSchema = z.object({
  version: z.literal(1),
  entries: z.array(remoteTargetManifestEntrySchema).max(32),
}).strict();

export type RemoteTargetManifest = z.infer<typeof remoteTargetManifestEntrySchema>;

// Encode the tuple as one structured value so separators and sanitization cannot alias it.
export function remoteTargetKey(peer: string, target: string): string {
  return `remote-${Buffer.from(JSON.stringify([peer, target]), "utf8").toString("base64url")}`;
}

export function isRemoteTargetManifestValid(entry: RemoteTargetManifest): boolean {
  return entry.key === remoteTargetKey(entry.peer, entry.target)
    && entry.manifest.version === targetManifestVersion(entry.manifest.tools);
}

export function remoteTargetManifestsPath(stateDir: string): string {
  return join(stateDir, REMOTE_TARGET_MANIFESTS_FILE);
}

export function readRemoteTargetManifests(stateDir: string): RemoteTargetManifest[] {
  const file = remoteTargetManifestsPath(stateDir);
  try {
    const stat = lstatSync(file);
    if (!stat.isFile() || (stat.mode & 0o777) !== OWNER_ONLY_FILE) {
      console.warn(`cross-daemon: ignoring remote target cache with unsafe permissions`);
      return [];
    }
  } catch {
    return [];
  }
  return readPrivateJson(file, remoteTargetManifestFileSchema, { version: 1, entries: [] }).entries.filter(isRemoteTargetManifestValid);
}

export function writeRemoteTargetManifests(stateDir: string, entries: readonly RemoteTargetManifest[]): void {
  writePrivateJson(remoteTargetManifestsPath(stateDir), { version: 1, entries: entries.filter(isRemoteTargetManifestValid) });
}
