import { chmodSync, writeFileSync } from "node:fs";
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
