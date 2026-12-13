import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  createJsonFinishSubscriptionObserver,
  resolvePaseoHome,
} from "./subscription-store.server";

describe("resolvePaseoHome", () => {
  it("defaults to ~/.paseo and expands ~ and PASEO_HOME", () => {
    expect(resolvePaseoHome({})).toBe(path.join(os.homedir(), ".paseo"));
    expect(resolvePaseoHome({ PASEO_HOME: "" })).toBe(path.join(os.homedir(), ".paseo"));
    expect(resolvePaseoHome({ PASEO_HOME: "~" })).toBe(os.homedir());
    expect(resolvePaseoHome({ PASEO_HOME: "~/custom-paseo" })).toBe(
      path.join(os.homedir(), "custom-paseo"),
    );
    expect(resolvePaseoHome({ PASEO_HOME: "/tmp/paseo-home-test" })).toBe(
      path.resolve("/tmp/paseo-home-test"),
    );
  });
});

describe("createJsonFinishSubscriptionObserver", () => {
  const dirs: string[] = [];

  function makeTempDir(): string {
    const dir = realpathSync(mkdtempSync(path.join(os.tmpdir(), "beacon-sub-store-")));
    dirs.push(dir);
    return dir;
  }

  afterEach(() => {
    for (const dir of dirs.splice(0)) {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("reads valid local subscriptions, filters remote serverId entries, and ignores extra fields", async () => {
    const dir = makeTempDir();
    const filePath = path.join(dir, "finish-subscriptions.json");
    writeFileSync(
      filePath,
      JSON.stringify([
        {
          id: "sub-1",
          callerAgentId: "parent-1",
          childAgentId: "child-1",
          requireParentOwnership: true,
          futureField: { nested: 123 },
        },
        {
          id: "sub-2",
          callerAgentId: "parent-2",
          childAgentId: "child-2",
          messageId: "msg-1",
        },
        {
          id: "sub-remote",
          callerAgentId: "parent-1",
          childAgentId: "remote-child",
          serverId: "remote-host-1",
        },
        null,
        { id: "bad-entry", callerAgentId: 42, childAgentId: "child-3" },
      ]),
    );

    const warnings: string[] = [];
    const observer = createJsonFinishSubscriptionObserver({
      filePath,
      logger: { warn: (msg) => warnings.push(msg) },
    });

    await expect(observer.readLocalSubscriptions()).resolves.toEqual([
      { callerAgentId: "parent-1", childAgentId: "child-1" },
      { callerAgentId: "parent-2", childAgentId: "child-2" },
    ]);
    expect(warnings).toEqual([]);
  });

  it("fails closed quietly when finish-subscriptions.json is missing", async () => {
    const dir = makeTempDir();
    const warnings: string[] = [];
    const observer = createJsonFinishSubscriptionObserver({
      env: { PASEO_HOME: dir },
      logger: { warn: (msg) => warnings.push(msg) },
    });

    await expect(observer.readLocalSubscriptions()).resolves.toEqual([]);
    await expect(observer.readLocalSubscriptions()).resolves.toEqual([]);
    expect(warnings).toEqual([]);
  });

  it("fails closed and warns once on unreadable path, invalid JSON, or non-array shape", async () => {
    const dir = makeTempDir();

    // Unreadable path (directory at finish-subscriptions.json -> EISDIR)
    const dirTarget = path.join(dir, "sub-dir");
    mkdirSync(dirTarget);
    const readWarnings: string[] = [];
    const unreadableObserver = createJsonFinishSubscriptionObserver({
      filePath: dirTarget,
      logger: { warn: (msg) => readWarnings.push(msg) },
    });
    await expect(unreadableObserver.readLocalSubscriptions()).resolves.toEqual([]);
    await expect(unreadableObserver.readLocalSubscriptions()).resolves.toEqual([]);
    expect(readWarnings).toHaveLength(1);
    expect(readWarnings[0]).toContain("unable to read");

    // Corrupt JSON
    const corruptFile = path.join(dir, "corrupt.json");
    writeFileSync(corruptFile, "{not valid json");
    const parseWarnings: string[] = [];
    const corruptObserver = createJsonFinishSubscriptionObserver({
      filePath: corruptFile,
      logger: { warn: (msg) => parseWarnings.push(msg) },
    });
    await expect(corruptObserver.readLocalSubscriptions()).resolves.toEqual([]);
    await expect(corruptObserver.readLocalSubscriptions()).resolves.toEqual([]);
    expect(parseWarnings).toHaveLength(1);
    expect(parseWarnings[0]).toContain("invalid JSON");

    // Non-array JSON
    const objectFile = path.join(dir, "object.json");
    writeFileSync(objectFile, JSON.stringify({ not: "an array" }));
    const shapeWarnings: string[] = [];
    const objectObserver = createJsonFinishSubscriptionObserver({
      filePath: objectFile,
      logger: { warn: (msg) => shapeWarnings.push(msg) },
    });
    await expect(objectObserver.readLocalSubscriptions()).resolves.toEqual([]);
    await expect(objectObserver.readLocalSubscriptions()).resolves.toEqual([]);
    expect(shapeWarnings).toHaveLength(1);
    expect(shapeWarnings[0]).toContain("expected array");
  });
});
