import {
  DEFAULT_CONSECUTIVE_BEACON_CAP,
  PARENT_AGENT_ID_LABEL,
  PARENT_SERVER_ID_LABEL,
} from "../shared/beacon.shared";
import { hasNonBeaconParentActivitySince, type TimelineEntryLike } from "./beacon-decision.server";

export interface AncestorNode {
  id: string;
  labels: Readonly<Record<string, string>>;
  serverId?: string | null;
}

export type AncestorCheckResult =
  | { allowed: true }
  | { allowed: false; reason: "cycle" | "max-depth" };

/**
 * Walks the `paseo.parent-agent-id` chain upward from `parent` to reject self-parenting,
 * ancestor cycles back to `childId` (or repeated ancestors), and chains exceeding `maxParentDepth`.
 */
export async function checkAncestorChain(params: {
  childId: string;
  parent: AncestorNode;
  maxParentDepth: number;
  fetchAgent: (agentId: string, serverId: string | null) => Promise<AncestorNode | null>;
}): Promise<AncestorCheckResult> {
  const { childId, parent, maxParentDepth, fetchAgent } = params;
  if (parent.id === childId) {
    return { allowed: false, reason: "cycle" };
  }

  const visited = new Set<string>([childId, parent.id]);
  let current: AncestorNode = parent;

  for (let depth = 1; depth < maxParentDepth; depth += 1) {
    const nextParentId = current.labels[PARENT_AGENT_ID_LABEL];
    if (!nextParentId) return { allowed: true };
    if (visited.has(nextParentId)) {
      return { allowed: false, reason: "cycle" };
    }
    visited.add(nextParentId);

    const nextServerId = current.labels[PARENT_SERVER_ID_LABEL] ?? current.serverId ?? null;
    const nextNode = await fetchAgent(nextParentId, nextServerId);
    if (!nextNode) {
      return { allowed: true };
    }
    current = nextNode;
  }

  if (current.labels[PARENT_AGENT_ID_LABEL]) {
    return { allowed: false, reason: "max-depth" };
  }
  return { allowed: true };
}

interface PairGuardState {
  parentKey: string;
  childId: string;
  lastSentAtMs: number;
  consecutiveBeacons: number;
}

export type PairGuardDecision =
  | { allowed: true }
  | { allowed: false; reason: "cooldown" | "consecutive-cap" };

/**
 * Enforces per-(parent, child) cooldowns and consecutive-beacon caps so rapid
 * ping-pong or unattended parent turns cannot loop indefinitely.
 */
export class PairGuardTracker {
  private readonly pairs = new Map<string, PairGuardState>();
  private readonly consecutiveCap: number;

  constructor(consecutiveCap: number = DEFAULT_CONSECUTIVE_BEACON_CAP) {
    this.consecutiveCap = consecutiveCap;
  }

  private key(parentKey: string, childId: string): string {
    return `${parentKey}\0${childId}`;
  }

  canSend(params: {
    parentKey: string;
    childId: string;
    nowMs: number;
    pairCooldownMs: number;
    parentTimelineEntries: readonly TimelineEntryLike[];
    parentLastUserMessageAt?: string | null;
  }): PairGuardDecision {
    const state = this.pairs.get(this.key(params.parentKey, params.childId));
    if (!state) return { allowed: true };

    if (params.pairCooldownMs > 0 && params.nowMs - state.lastSentAtMs < params.pairCooldownMs) {
      return { allowed: false, reason: "cooldown" };
    }

    const lastUserMs = params.parentLastUserMessageAt
      ? Date.parse(params.parentLastUserMessageAt)
      : NaN;
    if (
      (Number.isFinite(lastUserMs) && lastUserMs > state.lastSentAtMs) ||
      hasNonBeaconParentActivitySince(params.parentTimelineEntries, state.lastSentAtMs)
    ) {
      state.consecutiveBeacons = 0;
    }

    if (state.consecutiveBeacons >= this.consecutiveCap) {
      return { allowed: false, reason: "consecutive-cap" };
    }

    return { allowed: true };
  }

  recordSent(parentKey: string, childId: string, nowMs: number): void {
    const mapKey = this.key(parentKey, childId);
    const existing = this.pairs.get(mapKey);
    if (existing) {
      existing.lastSentAtMs = nowMs;
      existing.consecutiveBeacons += 1;
      return;
    }
    this.pairs.set(mapKey, {
      parentKey,
      childId,
      lastSentAtMs: nowMs,
      consecutiveBeacons: 1,
    });
  }

  /** Resets consecutive count for all pairs targeting `parentKey` when the parent does non-beacon work. */
  noteNonBeaconParentTurn(parentKey: string): void {
    for (const state of this.pairs.values()) {
      if (state.parentKey === parentKey) {
        state.consecutiveBeacons = 0;
      }
    }
  }

  dropAgent(agentId: string): void {
    for (const [mapKey, state] of this.pairs.entries()) {
      if (
        state.childId === agentId ||
        state.parentKey === agentId ||
        state.parentKey.endsWith(`:${agentId}`)
      ) {
        this.pairs.delete(mapKey);
      }
    }
  }

  clear(): void {
    this.pairs.clear();
  }
}
