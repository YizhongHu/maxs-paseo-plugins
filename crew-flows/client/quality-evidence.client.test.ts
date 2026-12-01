import { expect, it } from "vitest";
import { decisionEvidence } from "./quality.client";

const decision = {
  time: "2026-11-25T12:00:00Z", role: "clean-code", decision: "adopt" as const,
  baselineSha256: "a".repeat(64), candidateSha256: "b".repeat(64),
  baselineCaught: { numerator: 0, denominator: 2 }, candidateCaught: { numerator: 2, denominator: 2 },
};

it("labels an adopted candidate as historical when the active prompt changed", () => {
  const result = decisionEvidence(decision, "c".repeat(64));
  expect(result).toContain("0 / 2");
  expect(result).toContain("2 / 2");
  expect(result).toContain("differs from the role at export");
  expect(result).toContain("2026-11-25");
});

it("matching identity does not turn an adoption decision into live improvement", () => {
  expect(decisionEvidence(decision, decision.candidateSha256)).toContain("matches the role at export");
  expect(decisionEvidence(decision, decision.candidateSha256)).toContain("target replays");
  expect(decisionEvidence(decision, undefined)).toContain("role identity unavailable");
});
