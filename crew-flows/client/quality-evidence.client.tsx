import type { PluginSurfaceProps } from "@getpaseo/plugin/client";
import { ExternalLink } from "@getpaseo/plugin/client/ui";
import { Text, View } from "react-native";
import type { QualitySnapshot } from "../shared/quality.shared";
import { decisionEvidence, ratioLabel } from "./quality.client";
import { Card, Disclosure, Notice, SectionTitle } from "./ui.client";

export function QualityEvidence({ theme, snapshot }: Pick<PluginSurfaceProps, "theme"> & { snapshot: QualitySnapshot }) {
  const { replay, decisions, trial, scorecard } = snapshot;
  const text = { color: theme.colors.foreground, fontSize: 13 };
  const muted = { color: theme.colors.foregroundMuted, fontSize: 12 };
  return <Card theme={theme}>
    <Disclosure theme={theme} title="Evidence and coverage">
      <SectionTitle theme={theme}>Human comment classes</SectionTitle>
      {!scorecard.data ? <Notice theme={theme} tone="warning">Human comment evidence unavailable: {scorecard.status}. {scorecard.error}</Notice> : null}
      {scorecard.data?.classes.map((item) => <Text key={item.name} style={text}>{item.name}: {item.count} / {scorecard.data?.humanComments.numerator} human comments</Text>)}
      {scorecard.data?.priority?.repeatedOn != null ? <Text style={text}>Same miss on {scorecard.data.priority.repeatedOn} PRs in the reviewed attribution.</Text> : null}
      {scorecard.data?.priority?.links.map((href, index) => <ExternalLink key={`${index}-${href}`} href={href}><Text style={{ ...text, color: theme.colors.accent }}>Reviewed source {index + 1}</Text></ExternalLink>)}
      <SectionTitle theme={theme}>Selected saved cases, not all delivered work</SectionTitle>
      {replay.data ? <>
        <Text style={text}>{replay.data.marked} / {replay.data.total} marked examinable; {replay.data.eligible} / {replay.data.marked} supported by this report.</Text>
        <Text style={text}>{replay.data.unexaminable} / {replay.data.total} missing examinability; {replay.data.unsupported} / {replay.data.marked} unsupported marked cases.</Text>
        <Text selectable style={muted}>Case set: {replay.data.caseSet}</Text>
        {replay.data.roles.map((role) => <View key={role.role} style={{ gap: 3 }}>
          <Text style={text}>{role.role}: {ratioLabel(role.examined)} examined / eligible; {ratioLabel(role.caught)} caught / examined.</Text>
          <Text selectable style={muted}>Role SHA-256: {role.briefSha256}</Text>
        </View>)}
      </> : <Notice theme={theme} tone="warning">Replay evidence unavailable: {replay.status}. {replay.error}</Notice>}
      <SectionTitle theme={theme}>Recorded decisions, not independent candidates</SectionTitle>
      {decisions.data?.items.map((decision, index) => <View key={`${decision.time}-${index}`} style={{ gap: 3 }}>
        <Text style={text}>{decisionEvidence(decision, replay.data?.roles.find((role) => role.role === decision.role)?.briefSha256)}</Text>
        <Text selectable style={muted}>Baseline: {decision.baselineSha256}{"\n"}Candidate: {decision.candidateSha256}</Text>
      </View>)}
      {decisions.data?.items.length === 0 ? <Text style={text}>No recorded decisions.</Text> : null}
      <Text style={muted}>{decisions.status} · Covers {decisions.observedThrough ?? "no recorded date"} · {decisions.cohort}</Text>
      {decisions.error ? <Notice theme={theme} tone="warning">{decisions.error}</Notice> : null}
      <SectionTitle theme={theme}>Trial observations</SectionTitle>
      {trial.data ? <Text style={text}>Useful: {ratioLabel(trial.data.usefulRate)}. Unwanted scope: {ratioLabel(trial.data.unwantedRate)}. Extra turn: {ratioLabel(trial.data.extraTurnRate)}.</Text> : <Notice theme={theme} tone="warning">Trial evidence unavailable: {trial.status}. {trial.error}</Notice>}
      <SectionTitle theme={theme}>Source identity at export</SectionTitle>
      {Object.entries({ scorecard, replay, decisions, trial }).map(([name, source]) => <Text selectable key={name} style={muted}>{name} · {source.status}{"\n"}{source.source}{"\n"}Covers {source.observedThrough ?? "no recorded date"} · {source.cohort}{"\n"}SHA-256: {source.sourceSha256 ?? "unavailable"}</Text>)}
    </Disclosure>
  </Card>;
}
