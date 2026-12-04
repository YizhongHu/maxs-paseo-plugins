import fs, { chmodSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { makeTempDir } from "./temp-dir.test-support";
import { readLocalTargetConfig, targetConfigPath, TARGET_CONFIG_VERSION, TargetConfigFileError } from "./target-config-file.server";

const valid = { version: TARGET_CONFIG_VERSION, targets: [] };

describe("owner-only target configuration", () => {
  it("treats a missing file as an empty local configuration", () => {
    expect(readLocalTargetConfig(makeTempDir("target-config-"))).toEqual(valid);
  });

  it("requires a regular owner-only file", () => {
    const dir = makeTempDir("target-config-");
    const file = targetConfigPath(dir);
    writeFileSync(file, JSON.stringify(valid), { mode: 0o600 });
    expect(readLocalTargetConfig(dir)).toEqual(valid);
    chmodSync(file, 0o644);
    expect(() => readLocalTargetConfig(dir)).toThrowError(TargetConfigFileError);
  });

  it("rejects a symlink even when its replacement is otherwise valid JSON", () => {
    const dir = makeTempDir("target-config-");
    const replacement = join(dir, "replacement.json");
    const file = targetConfigPath(dir);
    writeFileSync(replacement, JSON.stringify(valid), { mode: 0o644 });
    symlinkSync(replacement, file);
    expect(() => readLocalTargetConfig(dir)).toThrowError(TargetConfigFileError);
  });

  it("reads the opened inode when the pathname is swapped during the read", () => {
    const dir = makeTempDir("target-config-");
    const replacement = join(dir, "replacement.json");
    const file = targetConfigPath(dir);
    const replacementTarget = { name: "example-target", url: "http://127.0.0.1:43124/mcp", enabled: false };
    writeFileSync(file, JSON.stringify(valid), { mode: 0o600 });
    writeFileSync(replacement, JSON.stringify({ version: TARGET_CONFIG_VERSION, targets: [replacementTarget] }), { mode: 0o644 });
    const originalRead = fs.readFileSync;
    fs.readFileSync = ((descriptor: number | string, ...args: unknown[]) => {
      unlinkSync(file);
      symlinkSync(replacement, file);
      return originalRead(descriptor as never, ...(args as never[]));
    }) as typeof fs.readFileSync;
    syncBuiltinESMExports();
    try {
      expect(readLocalTargetConfig(dir)).toEqual(valid);
    } finally {
      fs.readFileSync = originalRead;
      syncBuiltinESMExports();
    }
  });

  it("rejects malformed local configuration without exposing its contents", () => {
    const dir = makeTempDir("target-config-");
    const file = join(dir, "targets.json");
    writeFileSync(file, JSON.stringify({ version: TARGET_CONFIG_VERSION, targets: [{ url: "not-a-loopback-target" }] }), { mode: 0o600 });
    expect(() => readLocalTargetConfig(dir)).toThrowError(TargetConfigFileError);
  });

  it("rejects fields outside the documented format", () => {
    const dir = makeTempDir("target-config-");
    const file = targetConfigPath(dir);
    writeFileSync(file, JSON.stringify({ ...valid, unexpected: true }), { mode: 0o600 });
    expect(() => readLocalTargetConfig(dir)).toThrowError(TargetConfigFileError);
  });
});
