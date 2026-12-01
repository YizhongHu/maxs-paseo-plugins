import type { QualitySnapshot } from "../shared/quality.shared";

export function qualitySummary(snapshot: QualitySnapshot) {
  const { replay, scorecard, trial } = snapshot;
  const priority = scorecard.data?.priority;
  return {
    priority: priority ? `${priority.class}: ${ratioLabel(priority.count)} human comments` : "No established priority",
    replay: replay.data ? `${ratioLabel(replay.data.caught)} cases caught / examined` : "Replay evidence unavailable",
    coverage: replay.data ? `${ratioLabel(replay.data.examined)} examined / eligible cases` : "Coverage unavailable",
    trial: trial.data ? `${trial.data.observations} observations` : "Trial evidence unavailable",
  };
}
export function snapshotAge(generatedAt: string, now: number) {
  const old = now - Date.parse(generatedAt) > 86_400_000;
  return `${old ? "Snapshot over 24 hours old. " : ""}At export ${generatedAt}. Later source changes may not be included.`;
}
export function ratioLabel(ratio: { numerator: number; denominator: number } | null) {
  return ratio ? `${ratio.numerator} / ${ratio.denominator}${ratio.denominator ? "" : " (no observations)"}` : "Not measured";
}
