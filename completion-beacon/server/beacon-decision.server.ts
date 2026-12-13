import type { PluginTurnOutcome } from "@getpaseo/plugin/server";
import type { AgentTimelineItem, ToolCallDetail, ToolCallTimelineItem } from "@getpaseo/protocol/agent-types";
import type { QueuedMessageSender } from "@getpaseo/protocol/messages";
import {
  BEACON_MESSAGE_ID_PREFIX,
  BEACON_TAG,
  type BeaconSettingsValues,
  FINISH_NOTICE_GRACE_MS,
  MAX_OUTCOME_DETAIL_CHARS,
  TURN_START_CLOCK_SKEW_MS,
} from "../shared/beacon.shared";

export interface TimelineEntryLike {
  item: AgentTimelineItem;
  turnId?: string;
  timestamp: string;
}

export interface QueueItemLike {
  id: string;
  enqueuedAt: string;
  held: boolean;
  sender: QueuedMessageSender;
}

export interface TurnEntrySelection {
  entries: TimelineEntryLike[];
  supersededByNewerTurn: boolean;
  effectiveTurnStartMs: number | null;
}

export interface TrailingSendCheck {
  hasTrailingSend: boolean;
  lastSendTimestampMs: number | null;
  lastNonSendToolTimestampMs: number | null;
}

const DAEMON_FINISH_TOOL_NAMES = new Set(["agent_finished", "agent_errored", "agent_closed"]);

const INCOMING_DELIVERY_TOOL_NAMES = new Set([
  "agent_message",
  "agent_finished",
  "agent_errored",
  "agent_closed",
  "agent_needs_permission",
  "heartbeat",
  "change_request_update",
]);

/** Matches Paseo's `send_agent_prompt` tool naming across providers and MCP namespaces. */
export function isSendAgentPromptToolName(name: string): boolean {
  const normalized = name.trim().toLowerCase();
  if (normalized === "send_agent_prompt") return true;
  if (normalized === "paseo_send_agent_prompt" || normalized === "mcp_paseo_send_agent_prompt") {
    return true;
  }
  return normalized.endsWith("__send_agent_prompt") || normalized.endsWith(".send_agent_prompt");
}

function parseTimestampMs(timestamp: string | null | undefined): number | null {
  if (!timestamp) return null;
  const parsed = Date.parse(timestamp);
  return Number.isFinite(parsed) ? parsed : null;
}

function earliestEntryTimestampMs(entries: readonly TimelineEntryLike[]): number | null {
  let earliest: number | null = null;
  for (const entry of entries) {
    const ts = parseTimestampMs(entry.timestamp);
    if (ts !== null && (earliest === null || ts < earliest)) {
      earliest = ts;
    }
  }
  return earliest;
}

function extractTargetAgentId(detail: ToolCallDetail): string | undefined {
  if (detail.type !== "unknown") return undefined;
  const input = detail.input;
  if (typeof input !== "object" || input === null || Array.isArray(input)) return undefined;
  const agentId = (input as Record<string, unknown>).agentId;
  return typeof agentId === "string" && agentId.length > 0 ? agentId : undefined;
}

/**
 * Selects timeline entries belonging to the settled turn and detects if a newer turn
 * has already replaced the tail.
 */
export function selectChildTurnEntries(
  entries: readonly TimelineEntryLike[],
  turnId: string | null,
  turnStartMs: number | null,
): TurnEntrySelection {
  if (turnId !== null) {
    const matched = entries.filter((entry) => entry.turnId === turnId);
    const supersededByNewerTurn =
      matched.length === 0 &&
      entries.some((entry) => entry.turnId !== undefined && entry.turnId !== turnId);
    return {
      entries: matched,
      supersededByNewerTurn,
      effectiveTurnStartMs: turnStartMs ?? earliestEntryTimestampMs(matched),
    };
  }

  const matched =
    turnStartMs === null
      ? [...entries]
      : entries.filter((entry) => {
          const ts = parseTimestampMs(entry.timestamp);
          return ts === null || ts >= turnStartMs - TURN_START_CLOCK_SKEW_MS;
        });

  return {
    entries: matched,
    supersededByNewerTurn: false,
    effectiveTurnStartMs: turnStartMs ?? earliestEntryTimestampMs(matched),
  };
}

/**
 * Mirrors Paseo's `reportTracker`: checks whether the child sent to `parentId` via
 * `send_agent_prompt` and performed no subsequent non-send tool calls in that turn.
 */
export function hasTrailingSendToParent(
  turnEntries: readonly TimelineEntryLike[],
  parentId: string,
): TrailingSendCheck {
  let hasTrailingSend = false;
  let lastSendTimestampMs: number | null = null;
  let lastNonSendToolTimestampMs: number | null = null;

  for (const entry of turnEntries) {
    if (entry.item.type !== "tool_call") continue;
    const ts = parseTimestampMs(entry.timestamp);

    if (isSendAgentPromptToolName(entry.item.name)) {
      const targetAgentId = extractTargetAgentId(entry.item.detail);
      const targetsParent = targetAgentId === undefined || targetAgentId === parentId;
      const delivered = entry.item.status !== "failed" && entry.item.status !== "canceled";
      if (targetsParent && delivered) {
        hasTrailingSend = true;
        if (ts !== null) lastSendTimestampMs = ts;
      }
      continue;
    }

    hasTrailingSend = false;
    if (ts !== null) lastNonSendToolTimestampMs = ts;
  }

  return {
    hasTrailingSend,
    lastSendTimestampMs,
    lastNonSendToolTimestampMs,
  };
}

function isIncomingDeliveryItem(item: AgentTimelineItem): boolean {
  if (item.type === "user_message") return true;
  if (item.type !== "tool_call") return false;
  if (INCOMING_DELIVERY_TOOL_NAMES.has(item.name)) return true;
  return (
    item.callId.startsWith("paseo-agent-message:") ||
    item.callId.startsWith("paseo-system:") ||
    item.callId.startsWith("paseo-change-request:")
  );
}

/** Checks whether a timeline item represents a `[completion-beacon]` delivery. */
export function isBeaconMessageItem(item: AgentTimelineItem): boolean {
  if (item.type === "user_message") {
    return item.text.trimStart().startsWith(BEACON_TAG);
  }
  if (item.type !== "tool_call") return false;
  if (item.callId.startsWith(`paseo-agent-message:${BEACON_MESSAGE_ID_PREFIX}`)) {
    return true;
  }
  if (item.name === "agent_message") {
    if (item.agentMessage?.text.trimStart().startsWith(BEACON_TAG)) return true;
    if (item.detail.type === "plain_text" && item.detail.text?.trimStart().startsWith(BEACON_TAG)) {
      return true;
    }
  }
  return false;
}

/**
 * Returns true when all leading delivery triggers of the turn are `[completion-beacon]`
 * notices, preventing cascading grandparent <- parent <- child beacon chains.
 */
export function isTurnTriggeredByBeacon(turnEntries: readonly TimelineEntryLike[]): boolean {
  const leadingTriggers: TimelineEntryLike[] = [];
  for (const entry of turnEntries) {
    if (!isIncomingDeliveryItem(entry.item)) break;
    leadingTriggers.push(entry);
  }
  if (leadingTriggers.length === 0) return false;
  return leadingTriggers.every((entry) => isBeaconMessageItem(entry.item));
}

/** Computes cutoff timestamps for deduping daemon finish notices and peer agent messages. */
export function computeCoverageCutoffs(params: {
  turnEndMs: number;
  effectiveTurnStartMs: number | null;
  lastNonSendToolTimestampMs: number | null;
}): { notificationCutoffMs: number; messageCutoffMs: number } {
  const graceWindowStart = params.turnEndMs - FINISH_NOTICE_GRACE_MS;
  const notificationCutoffMs =
    params.effectiveTurnStartMs !== null
      ? Math.max(params.effectiveTurnStartMs - TURN_START_CLOCK_SKEW_MS, graceWindowStart)
      : graceWindowStart;

  const messageCutoffMs =
    params.lastNonSendToolTimestampMs ??
    (params.effectiveTurnStartMs !== null
      ? params.effectiveTurnStartMs - TURN_START_CLOCK_SKEW_MS
      : graceWindowStart);

  return { notificationCutoffMs, messageCutoffMs };
}

export type QueueCoverageKind = "daemon_notification" | "agent_message";

export interface QueueCoverageResult {
  covered: boolean;
  kind?: QueueCoverageKind;
}

export type SubscriptionGateDecision =
  | { allowed: true; observeOnly: false; reason: "label-on" | "latched" }
  | { allowed: true; observeOnly: true; reason: "remote-observe-only" }
  | { allowed: false; reason: "label-off" | "label-only-unopted" | "not-subscribed" };

/**
 * Evaluates the fail-closed subscription gate and label precedence.
 * Explicit `"off"` suppresses; `"on"` opts in; otherwise `"subscribed"` mode
 * requires a latched `(parentId, childId)` subscription (or remote `observeOnly`).
 */
export function evaluateSubscriptionGate(params: {
  subscriptionGate: BeaconSettingsValues["subscriptionGate"];
  labelValue: string | undefined;
  isLatched: boolean;
  isRemoteParent: boolean;
  remoteParentDelivery: boolean;
}): SubscriptionGateDecision {
  if (params.labelValue === "off") {
    return { allowed: false, reason: "label-off" };
  }
  if (params.labelValue === "on") {
    return { allowed: true, observeOnly: false, reason: "label-on" };
  }
  if (params.subscriptionGate === "label-only") {
    return { allowed: false, reason: "label-only-unopted" };
  }
  if (params.isLatched) {
    return { allowed: true, observeOnly: false, reason: "latched" };
  }
  if (params.isRemoteParent && params.remoteParentDelivery) {
    return { allowed: true, observeOnly: true, reason: "remote-observe-only" };
  }
  return { allowed: false, reason: "not-subscribed" };
}

/** Checks whether `parent.queue` already holds an undelivered notice or message from `childId`. */
export function findParentQueueCoverage(
  items: readonly QueueItemLike[],
  childId: string,
  notificationCutoffMs: number,
  messageCutoffMs: number,
): QueueCoverageResult {
  for (const item of items) {
    if (item.id.startsWith(BEACON_MESSAGE_ID_PREFIX)) continue;
    const enqueuedMs = parseTimestampMs(item.enqueuedAt);
    if (enqueuedMs === null) continue;

    if (item.sender.kind === "agent_notification" && item.sender.agentId === childId) {
      if (item.sender.event !== "permission-required" && enqueuedMs >= notificationCutoffMs) {
        return { covered: true, kind: "daemon_notification" };
      }
      continue;
    }

    if (item.sender.kind === "agent_message" && item.sender.agentId === childId) {
      if (enqueuedMs >= messageCutoffMs) {
        return { covered: true, kind: "agent_message" };
      }
    }
  }
  return { covered: false };
}

/** Checks whether `parent.queue` already holds an undelivered notice or message from `childId`. */
export function hasParentQueueCoverage(
  items: readonly QueueItemLike[],
  childId: string,
  notificationCutoffMs: number,
  messageCutoffMs: number,
): boolean {
  return findParentQueueCoverage(items, childId, notificationCutoffMs, messageCutoffMs).covered;
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function matchesNotificationChild(item: ToolCallTimelineItem, childId: string): boolean {
  if (item.agentMessage?.sender.id === childId) return true;
  if (item.detail.type !== "plain_text") return false;
  if (item.detail.label === childId) return true;
  if (typeof item.detail.text !== "string") return false;
  const escaped = escapeRegExp(childId);
  const pattern = new RegExp(`(?:^|\\b)(?:Agent|child agent) ${escaped}(?=[\\s(.\\n]|$)`);
  return pattern.test(item.detail.text);
}

export type TimelineCoverageKind = "daemon_notification" | "agent_message" | "self_beacon";

export interface TimelineCoverageResult {
  covered: boolean;
  callId?: string;
  kind?: TimelineCoverageKind;
}

/**
 * Checks whether `parent.timeline` already received a daemon finish notice or child message,
 * ignoring `consumedNoticeCallIds` that already deduped an earlier settled turn.
 */
export function findParentTimelineCoverage(
  entries: readonly TimelineEntryLike[],
  childId: string,
  turnId: string | null,
  notificationCutoffMs: number,
  messageCutoffMs: number,
  consumedNoticeCallIds?: ReadonlySet<string>,
): TimelineCoverageResult {
  const currentTurnBeaconCallId =
    turnId !== null ? `paseo-agent-message:${BEACON_MESSAGE_ID_PREFIX}${childId}:${turnId}` : null;

  for (const entry of entries) {
    if (entry.item.type !== "tool_call") continue;
    const item = entry.item;

    if (item.callId.startsWith(`paseo-agent-message:${BEACON_MESSAGE_ID_PREFIX}`)) {
      if (currentTurnBeaconCallId !== null && item.callId === currentTurnBeaconCallId) {
        return { covered: true, kind: "self_beacon" };
      }
      continue;
    }

    if (consumedNoticeCallIds?.has(item.callId)) {
      continue;
    }

    const entryMs = parseTimestampMs(entry.timestamp);
    if (entryMs === null) continue;

    if (DAEMON_FINISH_TOOL_NAMES.has(item.name)) {
      if (matchesNotificationChild(item, childId) && entryMs >= notificationCutoffMs) {
        return { covered: true, callId: item.callId, kind: "daemon_notification" };
      }
      continue;
    }

    if (item.name === "agent_message" && item.agentMessage?.sender.id === childId) {
      if (item.agentMessage.event === "message") {
        if (entryMs >= messageCutoffMs) {
          return { covered: true, callId: item.callId, kind: "agent_message" };
        }
      } else if (
        item.agentMessage.event !== "permission-required" &&
        entryMs >= notificationCutoffMs
      ) {
        return { covered: true, callId: item.callId, kind: "daemon_notification" };
      }
    }
  }

  return { covered: false };
}

/** Checks whether `parent.timeline` already received a daemon finish notice or child message. */
export function hasParentTimelineCoverage(
  entries: readonly TimelineEntryLike[],
  childId: string,
  turnId: string | null,
  notificationCutoffMs: number,
  messageCutoffMs: number,
  consumedNoticeCallIds?: ReadonlySet<string>,
): boolean {
  return findParentTimelineCoverage(
    entries,
    childId,
    turnId,
    notificationCutoffMs,
    messageCutoffMs,
    consumedNoticeCallIds,
  ).covered;
}

/**
 * Returns true if the parent timeline shows non-beacon incoming activity strictly after `sinceMs`,
 * used to reset the consecutive-beacon guard when normal conversation resumes.
 */
export function hasNonBeaconParentActivitySince(
  entries: readonly TimelineEntryLike[],
  sinceMs: number,
): boolean {
  for (const entry of entries) {
    const entryMs = parseTimestampMs(entry.timestamp);
    if (entryMs === null || entryMs <= sinceMs) continue;
    if (isIncomingDeliveryItem(entry.item) && !isBeaconMessageItem(entry.item)) {
      return true;
    }
  }
  return false;
}

function truncateWithNotice(
  text: string,
  maxChars: number,
  formatSuffix: (omitted: number) => string,
): string {
  if (text.length <= maxChars) return text;
  return `${text.slice(0, maxChars)}${formatSuffix(text.length - maxChars)}`;
}

/** Extracts and truncates the last non-empty assistant message from the child's turn. */
export function extractLastAssistantMessage(
  turnEntries: readonly TimelineEntryLike[],
  maxChars: number,
): string | null {
  for (let i = turnEntries.length - 1; i >= 0; i -= 1) {
    const item = turnEntries[i]?.item;
    if (item?.type !== "assistant_message") continue;
    const trimmed = item.text.trim();
    if (!trimmed) continue;
    return truncateWithNotice(
      trimmed,
      maxChars,
      (omitted) => `\n[truncated ${omitted} chars; use get_agent_activity for the full response]`,
    );
  }
  return null;
}

/** Builds a deterministic messageId so Paseo dedupes queued/dispatching beacons for the same turn. */
export function buildBeaconMessageId(
  childId: string,
  turnId: string | null,
  turnEndMs: number,
): string {
  return `${BEACON_MESSAGE_ID_PREFIX}${childId}:${turnId ?? String(turnEndMs)}`;
}

/** Formats the `[completion-beacon]` body delivered to the parent's queue. */
export function formatBeaconBody(params: {
  childId: string;
  childTitle: string | null;
  outcome: PluginTurnOutcome;
  turnId: string | null;
  lastAssistantMessage: string | null;
}): string {
  const titlePart = params.childTitle ? ` (${params.childTitle})` : "";
  const outcomeVerb =
    params.outcome.kind === "completed"
      ? "finished"
      : params.outcome.kind === "failed"
        ? "errored"
        : "was canceled";

  const sections = [
    `${BEACON_TAG} Agent ${params.childId}${titlePart} ${outcomeVerb} without a daemon finish notice.`,
  ];

  if (params.outcome.kind === "failed" && params.outcome.error.message) {
    const boundedError = truncateWithNotice(
      params.outcome.error.message,
      MAX_OUTCOME_DETAIL_CHARS,
      (omitted) => `... [truncated ${omitted} chars]`,
    );
    const codePart = params.outcome.error.code ? ` (${params.outcome.error.code})` : "";
    sections.push(`Error: ${boundedError}${codePart}`);
  } else if (params.outcome.kind === "canceled" && params.outcome.reason) {
    const boundedReason = truncateWithNotice(
      params.outcome.reason,
      MAX_OUTCOME_DETAIL_CHARS,
      (omitted) => `... [truncated ${omitted} chars]`,
    );
    sections.push(`Reason: ${boundedReason}`);
  }

  if (params.turnId) {
    sections.push(`Turn: ${params.turnId}`);
  }

  if (params.lastAssistantMessage) {
    sections.push(`<agent-response>\n${params.lastAssistantMessage}\n</agent-response>`);
  }

  return sections.join("\n\n");
}
