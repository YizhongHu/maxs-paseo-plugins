import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { expect, it } from "vitest";
import { sources } from "../shared/settings.shared";
import { qualityFixture } from "../shared/quality.test-support";
import { readQualitySnapshot } from "../shared/quality.shared";
import { readQuality } from "./quality.server";
import { makeTempDir } from "./temp-dir.test-support";

it("leaves the optional quality feed unconfigured on existing hosts", async () => {
  expect(sources.schema.parse({ stateRoot: "~/runs" }).qualityPath).toBe("");
  expect(await readQuality("")).toEqual({ status: "unconfigured", snapshot: null, error: null });
});

it("preserves cohort, dates, exclusions and counts across real disk and the RPC schema", async () => {
  const path = join(makeTempDir("quality-"), "quality.json");
  await writeFile(path, JSON.stringify(qualityFixture()));
  const { snapshot } = readQualitySnapshot.output.parse(await readQuality(path));
  expect(snapshot?.replay.data).toMatchObject({ total: 30, marked: 22, eligible: 18, unsupported: 4, unexaminable: 8,
    caught: { numerator: 2, denominator: 8 }, examined: { numerator: 8, denominator: 18 } });
  expect(snapshot?.scorecard).toMatchObject({ observedThrough: "2026-11-30", cohort: "synthetic selected cases",
    data: { humanComments: { numerator: 13, denominator: 12 } } });
  expect(snapshot?.trial.data).toMatchObject({ observations: 0, usefulRate: null });
  expect(snapshot?.generatedAt).toBe("2026-12-01T12:00:00Z");
});

it("rejects measurements attached to unavailable evidence", async () => {
  const path = join(makeTempDir("quality-"), "quality.json");
  const snapshot = qualityFixture();
  snapshot.replay.status = "missing";
  await writeFile(path, JSON.stringify(snapshot));
  expect(await readQuality(path)).toMatchObject({ status: "invalid", snapshot: null });
});

it("accepts an unknown trial review date without inventing one", async () => {
  const path = join(makeTempDir("quality-"), "quality.json");
  const fixture = qualityFixture();
  await writeFile(path, JSON.stringify({ ...fixture, trial: { ...fixture.trial, status: "partial", data: { ...fixture.trial.data, reviewDate: null } } }));
  expect(await readQuality(path)).toMatchObject({ status: "ready", snapshot: { trial: { data: { reviewDate: null } } } });
});

it("does not expose source text when a snapshot is malformed", async () => {
  const path = join(makeTempDir("quality-"), "quality.json");
  await writeFile(path, "private case text that is not JSON");
  const result = await readQuality(path);
  expect(result.status).toBe("invalid");
  expect(result.error).not.toContain("private");
});

it("rejects impossible rates while allowing comments per PR above one", async () => {
  const path = join(makeTempDir("quality-"), "quality.json");
  const fixture = qualityFixture();
  await writeFile(path, JSON.stringify({ ...fixture, replay: { ...fixture.replay, data: { ...fixture.replay.data, caught: { numerator: 5, denominator: 0 } } } }));
  expect(await readQuality(path)).toMatchObject({ status: "invalid" });
  await writeFile(path, JSON.stringify({ ...fixture, replay: { ...fixture.replay, data: { ...fixture.replay.data, caught: { numerator: 9, denominator: 8 } } } }));
  expect(await readQuality(path)).toMatchObject({ status: "invalid" });
});

it("rejects an error marked ready and strips undeclared private fields", async () => {
  const path = join(makeTempDir("quality-"), "quality.json");
  const fixture = qualityFixture();
  await writeFile(path, JSON.stringify({ ...fixture, trial: { ...fixture.trial, error: "unavailable" } }));
  expect(await readQuality(path)).toMatchObject({ status: "invalid" });
  await writeFile(path, JSON.stringify({ ...fixture, replay: { ...fixture.replay, data: { ...fixture.replay.data, caseText: "private" } } }));
  expect(await readQuality(path)).toEqual({ status: "ready", snapshot: fixture, error: null });
});

it("distinguishes an absent file from an invalid snapshot without inventing counts", async () => {
  const path = join(makeTempDir("quality-"), "quality.json");
  expect(await readQuality(path)).toMatchObject({ status: "missing", snapshot: null });
  await writeFile(path, "{broken");
  expect(await readQuality(path)).toMatchObject({ status: "invalid", snapshot: null });
  await writeFile(path, JSON.stringify({ schemaVersion: 99 }));
  expect(await readQuality(path)).toMatchObject({ status: "invalid", snapshot: null });
});
