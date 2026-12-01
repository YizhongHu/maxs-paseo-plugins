export function qualityFixture() {
  const evidence = { status: "ready", observedThrough: "2026-11-30", source: "synthetic source",
    sourceSha256: "a".repeat(64), cohort: "synthetic selected cases", error: null };
  return {
    schemaVersion: 1, generatedAt: "2026-12-01T12:00:00Z",
    replay: { ...evidence, status: "partial", data: {
      caseSet: "synthetic", total: 30, marked: 22, unexaminable: 8, unsupported: 4, eligible: 18,
      examined: { numerator: 8, denominator: 18 }, caught: { numerator: 2, denominator: 8 },
      roles: [{ role: "predict", briefSha256: "b".repeat(64), examined: { numerator: 8, denominator: 16 }, caught: { numerator: 2, denominator: 8 } }],
    } },
    decisions: { ...evidence, data: { items: [] } },
    trial: { ...evidence, observedThrough: null, data: {
      observations: 0, reviewDate: "2026-12-21", usefulRate: null, unwantedRate: null, extraTurnRate: null,
    } },
    scorecard: { ...evidence, data: {
      humanComments: { numerator: 13, denominator: 12 }, unreviewedOpenZeroComment: 3,
      classes: [{ name: "design", count: 7 }, { name: "other", count: 6 }],
      priority: { class: "design", count: { numerator: 7, denominator: 13 }, repeatedOn: 2, links: ["https://example.com/review"] },
    } },
  };
}
