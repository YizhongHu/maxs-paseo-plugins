import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

const count = z.number().int().nonnegative();
const hash = z.string().regex(/^[a-f0-9]{64}$/);
const ratio = z.object({ numerator: count, denominator: count });
const coverage = ratio.refine(({ numerator, denominator }) => numerator <= denominator);
const rate = coverage.refine(({ denominator }) => denominator > 0);
const evidence = {
  status: z.enum(["ready", "partial", "missing", "invalid"]),
  observedThrough: z.iso.date().nullable(), source: z.string().min(1),
  sourceSha256: hash.nullable(), cohort: z.string().min(1), error: z.string().nullable(),
};
function section<T extends z.ZodType>(data: T) {
  return z.object({ ...evidence, data: data.nullable() });
}
export const qualitySnapshot = z.object({
  schemaVersion: z.literal(1), generatedAt: z.iso.datetime(),
  replay: section(z.object({
    caseSet: z.string().min(1), total: count, marked: count, unexaminable: count, unsupported: count, eligible: count,
    examined: coverage, caught: rate.nullable(),
    roles: z.array(z.object({ role: z.string(), briefSha256: hash, examined: coverage, caught: rate.nullable() })),
  })),
  decisions: section(z.object({ items: z.array(z.object({
    time: z.iso.datetime(), role: z.string(), decision: z.enum(["adopt", "reject", "inconclusive"]),
    baselineSha256: hash, candidateSha256: hash, baselineCaught: rate.nullable(), candidateCaught: rate.nullable(),
  })) })),
  trial: section(z.object({
    observations: count, reviewDate: z.iso.date().nullable(), usefulRate: rate.nullable(), unwantedRate: rate.nullable(), extraTurnRate: rate.nullable(),
  })),
  scorecard: section(z.object({
    humanComments: ratio, unreviewedOpenZeroComment: count,
    classes: z.array(z.object({ name: z.string(), count })),
    priority: z.object({ class: z.string(), count: rate, repeatedOn: count.nullable(),
      links: z.array(z.url({ protocol: /^https?$/ })) }).nullable(),
  })),
}).superRefine((snapshot, context) => {
  for (const key of ["replay", "decisions", "trial", "scorecard"] as const) {
    const sectionEvidence = snapshot[key];
    const unavailable = sectionEvidence.status === "missing" || sectionEvidence.status === "invalid";
    const inconsistent = unavailable ? sectionEvidence.data !== null || !sectionEvidence.error
      : sectionEvidence.data === null || (sectionEvidence.status === "ready" && sectionEvidence.error !== null);
    if (inconsistent) context.addIssue({ code: "custom", path: [key], message: "Evidence status does not match its measurements" });
  }
});
export const readQualitySnapshot = defineRpc({
  name: "quality.read", input: z.object({}),
  output: z.object({ status: z.enum(["ready", "unconfigured", "missing", "invalid", "error"]),
    snapshot: qualitySnapshot.nullable(), error: z.string().nullable() }),
});
export type QualitySnapshot = z.infer<typeof qualitySnapshot>;
export type QualityRead = z.infer<typeof readQualitySnapshot.output>;
