import { type PluginSurfaceProps, useRpc } from "@getpaseo/plugin/client";
import { useQuery } from "@tanstack/react-query";
import { ScrollView, Text, View } from "react-native";
import { readQualitySnapshot, type QualitySnapshot } from "../shared/quality.shared";
import { ActionButton } from "./agent-actions.client";
import { qualitySummary, ratioLabel, snapshotAge } from "./quality.client";
import { Card, Notice, SectionTitle } from "./ui.client";
import { QualityEvidence } from "./quality-evidence.client";

function QualitySource({ theme, evidence }: Pick<PluginSurfaceProps, "theme"> & { evidence: QualitySnapshot["replay"] | QualitySnapshot["scorecard"] | QualitySnapshot["trial"] | QualitySnapshot["decisions"] }) {
  return <View style={{ gap: 4 }}>
    <Text selectable style={{ color: theme.colors.foregroundMuted, fontSize: 12 }}>{evidence.status} · Covers {evidence.observedThrough ?? "no recorded date"} · {evidence.cohort}</Text>
    <Text selectable style={{ color: theme.colors.foregroundMuted, fontSize: 12 }}>Source: {evidence.source}</Text>
    {evidence.error ? <Notice theme={theme} tone="danger">{evidence.error}</Notice> : null}
  </View>;
}

export function QualityTab({ theme, layout }: PluginSurfaceProps) {
  const read = useRpc(readQualitySnapshot);
  const query = useQuery({ queryKey: ["crew-flows", "quality"], refetchInterval: 60_000, retry: false, queryFn: async () => {
    const result = await read({});
    if (result.error) throw new Error(`${result.status}: ${result.error}`);
    return result;
  } });
  const snapshot = query.data?.snapshot;
  const summary = snapshot ? qualitySummary(snapshot) : null;
  const text = { color: theme.colors.foreground, fontSize: 15 };
  const metricStyle = { flexGrow: 1, flexBasis: layout.compact ? undefined : 0, minWidth: layout.compact ? 0 : 220 };
  return <ScrollView style={{ flex: 1 }} contentContainerStyle={{ padding: layout.compact ? 16 : 24, gap: 14 }}>
    <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 }}>
      <SectionTitle theme={theme}>Process quality</SectionTitle>
      <ActionButton theme={theme} label="Refresh snapshot" disabled={query.isFetching} onPress={() => void query.refetch()} />
    </View>
    {query.isPending ? <Notice theme={theme} tone="neutral">Reading quality snapshot…</Notice> : null}
    {query.isError ? <Notice theme={theme} tone="danger">{snapshot ? `Showing the last good export from ${snapshot.generatedAt}. ` : "No previous export available. "}{query.error.message}</Notice> : null}
    {query.data?.status === "unconfigured" ? <Notice theme={theme} tone="neutral">Quality feed not configured. Set the snapshot file in this host's Crew & Flows settings.</Notice> : null}
    {snapshot && summary ? <>
      <Notice theme={theme} tone="warning">{snapshotAge(snapshot.generatedAt, Date.now())}</Notice>
      <Card theme={theme} selected>
        <SectionTitle theme={theme}>Weakest observed part</SectionTitle>
        <Text style={{ ...text, fontSize: 22, fontWeight: "600" }}>{summary.priority}</Text>
        <Text style={text}>Reviewed priority, not a statistical stage ranking.</Text>
        <QualitySource theme={theme} evidence={snapshot.scorecard} />
      </Card>
      <View style={{ flexDirection: layout.compact ? "column" : "row", flexWrap: "wrap", gap: 14 }}>
      <Card theme={theme} style={metricStyle}>
        <SectionTitle theme={theme}>Human review</SectionTitle>
        <Text style={text}>{ratioLabel(snapshot.scorecard.data?.humanComments ?? null)} comments / delivered PRs</Text>
        {snapshot.scorecard.data ? <Text style={text}>{snapshot.scorecard.data.unreviewedOpenZeroComment} zero-comment PRs still open and unreviewed. Provisional result.</Text> : null}
        <QualitySource theme={theme} evidence={snapshot.scorecard} />
      </Card>
      <Card theme={theme} style={metricStyle}>
        <SectionTitle theme={theme}>Prompt replay at export</SectionTitle>
        <Text style={text}>{summary.replay}</Text><Text style={text}>{summary.coverage}</Text>
        <QualitySource theme={theme} evidence={snapshot.replay} />
      </Card>
      <Card theme={theme} style={metricStyle}>
        <SectionTitle theme={theme}>Requirement check trial</SectionTitle>
        <Text style={text}>{summary.trial}</Text>
        {snapshot.trial.data ? <Text style={text}>Review date: {snapshot.trial.data.reviewDate ?? "not recorded"}. Usefulness: {ratioLabel(snapshot.trial.data.usefulRate)}.</Text> : null}
        <QualitySource theme={theme} evidence={snapshot.trial} />
      </Card>
      </View>
      <Notice theme={theme} tone="neutral">Improvement in live work is not established. Replay decisions are historical evidence, not a live before/after result.</Notice>
      <QualityEvidence theme={theme} snapshot={snapshot} />
    </> : null}
  </ScrollView>;
}
