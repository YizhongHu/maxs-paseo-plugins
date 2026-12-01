import { expect, it } from "vitest";
import { qualitySnapshot } from "../shared/quality.shared";
import { qualityFixture } from "../shared/quality.test-support";
import { qualitySummary, snapshotAge, ratioLabel } from "./quality.client";

it("opens on the reviewed weakness and keeps examined separate from eligible", () => {
  const summary = qualitySummary(qualitySnapshot.parse(qualityFixture()));
  expect(summary.priority).toContain("design");
  expect(summary.priority).toContain("7 / 13");
  expect(summary.replay).toContain("2 / 8");
  expect(summary.coverage).toContain("8 / 18");
  expect(summary.trial).toContain("0 observations");
});

it("does not invent a priority or turn missing evidence into zero", () => {
  const snapshot = qualitySnapshot.parse(qualityFixture());
  snapshot.scorecard.data = null;
  snapshot.scorecard.status = "missing";
  snapshot.replay.data = null;
  snapshot.trial.data = null;
  const summary = qualitySummary(snapshot);
  expect(summary.priority).toBe("No established priority");
  expect(summary.replay).toBe("Replay evidence unavailable");
  expect(summary.trial).toBe("Trial evidence unavailable");
  expect(ratioLabel(null)).toBe("Not measured");
  expect(ratioLabel({ numerator: 0, denominator: 0 })).toBe("0 / 0 (no observations)");
});

it("keeps the export warning even within 24 hours and flags older snapshots", () => {
  const generatedAt = "2026-12-01T12:00:00Z";
  expect(snapshotAge(generatedAt, Date.parse("2026-12-01T13:00:00Z"))).toContain("Later source changes may not be included");
  expect(snapshotAge(generatedAt, Date.parse("2026-12-02T12:00:01Z"))).toContain("over 24 hours old");
});
