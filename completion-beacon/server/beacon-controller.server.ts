import type { PluginHookContext, PluginHookPayload } from "@getpaseo/plugin/server";
import {
  type BeaconSettingsValues,
  DEFAULT_BEACON_SETTINGS,
  PARENT_AGENT_ID_LABEL,
  PARENT_SERVER_ID_LABEL,
  PARENT_TIMELINE_DEDUPE_LIMIT,
} from "../shared/beacon.shared";
import {
  buildBeaconMessageId,
  computeCoverageCutoffs,
  extractLastAssistantMessage,
  formatBeaconBody,
  hasParentQueueCoverage,
  hasParentTimelineCoverage,
  hasTrailingSendToParent,
  isTurnTriggeredByBeacon,
  selectChildTurnEntries,
} from "./beacon-decision.server";
import { type AncestorNode, checkAncestorChain, PairGuardTracker } from "./beacon-guards.server";

export type PluginPaseoApi = PluginHookContext["paseo"];

export interface BeaconLogger {
  info(message: string): void;
  warn(message: string): void;
  error(message: string, error?: unknown): void;
}

interface PendingSettle {
  timer: ReturnType<typeof setTimeout>;
  controller: AbortController;
}

interface TurnStartRecord {
  turnId: string | null;
  startedAtMs: number;
}

export interface BeaconControllerOptions {
  getSettings?: () => Promise<BeaconSettingsValues> | BeaconSettingsValues;
  logger?: BeaconLogger;
  now?: () => number;
}

const DEFAULT_LOGGER: BeaconLogger = {
  info: (message) => console.log(message),
  warn: (message) => console.warn(message),
  error: (message, error) => console.error(message, error),
};

/**
 * Owns lifecycle hook state, settle-window timers, dedupe probes, and parent beacon delivery.
 */
export class BeaconController {
  private readonly getSettings: () => Promise<BeaconSettingsValues> | BeaconSettingsValues;
  private readonly logger: BeaconLogger;
  private readonly now: () => number;
  private readonly turnStarts = new Map<string, TurnStartRecord>();
  private readonly pendingSettles = new Map<string, PendingSettle>();
  private readonly agentGenerations = new Map<string, number>();
  private readonly pairGuards = new PairGuardTracker();
  private disposed = false;

  constructor(options: BeaconControllerOptions = {}) {
    this.getSettings = options.getSettings ?? (() => DEFAULT_BEACON_SETTINGS);
    this.logger = options.logger ?? DEFAULT_LOGGER;
    this.now = options.now ?? Date.now;
  }

  private bumpGeneration(agentId: string): number {
    const next = (this.agentGenerations.get(agentId) ?? 0) + 1;
    this.agentGenerations.set(agentId, next);
    return next;
  }

  private cancelPending(agentId: string): void {
    const pending = this.pendingSettles.get(agentId);
    if (!pending) return;
    clearTimeout(pending.timer);
    pending.controller.abort();
    this.pendingSettles.delete(agentId);
  }

  async onTurnBefore(payload: PluginHookPayload<"agent.turn.before">): Promise<void> {
    if (this.disposed) return;
    const agentId = payload.agent.id;
    this.bumpGeneration(agentId);
    this.cancelPending(agentId);
    this.turnStarts.set(agentId, {
      turnId: payload.turnId,
      startedAtMs: this.now(),
    });
  }

  async onArchiveAfter(payload: PluginHookPayload<"agent.archive.after">): Promise<void> {
    if (this.disposed) return;
    const agentId = payload.agent.id;
    this.bumpGeneration(agentId);
    this.cancelPending(agentId);
    this.turnStarts.delete(agentId);
    this.pairGuards.dropAgent(agentId);
  }

  async onTurnAfter(
    payload: PluginHookPayload<"agent.turn.after">,
    context: PluginHookContext,
  ): Promise<void> {
    if (this.disposed) return;
    const childId = payload.agent.id;
    const generation = this.bumpGeneration(childId);
    this.cancelPending(childId);

    const turnStart = this.turnStarts.get(childId);
    const turnStartMs =
      turnStart &&
      (turnStart.turnId === null || payload.turnId === null || turnStart.turnId === payload.turnId)
        ? turnStart.startedAtMs
        : null;
    this.turnStarts.delete(childId);

    if (!payload.agent.parentAgentId) {
      return;
    }

    const settings = await this.getSettings();
    if (this.disposed || this.agentGenerations.get(childId) !== generation) {
      return;
    }
    if (!settings.enabled || !settings.notifyOnOutcomes.includes(payload.outcome.kind)) {
      return;
    }

    const turnEndMs = this.now();
    const controller = new AbortController();
    const onContextAbort = () => controller.abort();
    if (context.signal.aborted) {
      controller.abort();
      return;
    }
    context.signal.addEventListener("abort", onContextAbort, { once: true });

    const pending: PendingSettle = {
      controller,
      timer: setTimeout(() => {
        void this.runSettleProbe({
          childId,
          turnId: payload.turnId,
          outcome: payload.outcome,
          turnStartMs,
          turnEndMs,
          settings,
          localPaseo: context.paseo,
          pending,
          onContextAbort,
          contextSignal: context.signal,
        });
      }, settings.settleDelayMs),
    };
    this.pendingSettles.set(childId, pending);
  }

  private async runSettleProbe(params: {
    childId: string;
    turnId: string | null;
    outcome: PluginHookPayload<"agent.turn.after">["outcome"];
    turnStartMs: number | null;
    turnEndMs: number;
    settings: BeaconSettingsValues;
    localPaseo: PluginPaseoApi;
    pending: PendingSettle;
    onContextAbort: () => void;
    contextSignal: AbortSignal;
  }): Promise<void> {
    const { childId, pending, settings, localPaseo } = params;
    const remoteClients = new Map<string, PluginPaseoApi>();

    const isCancelled = () => this.disposed || pending.controller.signal.aborted;

    try {
      if (isCancelled()) return;

      const childHandle = localPaseo.agents.ref(childId);
      const childSnap = await childHandle.refresh();
      if (isCancelled()) return;

      if (!childSnap) {
        this.logger.info(`completion-beacon: child ${childId} missing; skipped`);
        return;
      }

      const child = childSnap.agent;
      if (child.archivedAt != null) {
        this.logger.info(`completion-beacon: child ${childId} archived; skipped`);
        return;
      }
      if (child.status === "running" || child.status === "initializing" || child.activeTurn != null) {
        this.logger.info(`completion-beacon: child ${childId} active (${child.status}); skipped`);
        return;
      }
      if (child.labels[settings.optOutLabelKey] === "off") {
        this.logger.info(`completion-beacon: child ${childId} opted out via label; skipped`);
        return;
      }

      const parentId = child.labels[PARENT_AGENT_ID_LABEL];
      if (!parentId) {
        this.logger.info(`completion-beacon: child ${childId} has no parent label; skipped`);
        return;
      }

      const childQueue = await childHandle.queue.list();
      if (isCancelled()) return;
      if (childQueue.items.some((item) => !item.held)) {
        this.logger.info(`completion-beacon: child ${childId} has queued messages; skipped`);
        return;
      }

      if (child.backgroundWork !== undefined) {
        try {
          const bgItems = await childHandle.backgroundWork.list();
          if (isCancelled()) return;
          if (bgItems.length > 0) {
            this.logger.info(`completion-beacon: child ${childId} has active background work; skipped`);
            return;
          }
        } catch {
          if ((child.backgroundWork.runningCount ?? child.backgroundWork.count) > 0) {
            this.logger.info(`completion-beacon: child ${childId} backgroundWork non-zero; skipped`);
            return;
          }
        }
      }

      const parentServerId = child.labels[PARENT_SERVER_ID_LABEL] ?? null;
      let targetApi: PluginPaseoApi = localPaseo;
      let selfServerId: string | null = null;
      let isRemote = false;

      if (parentServerId) {
        const hostDir = await localPaseo.hosts.list();
        if (isCancelled()) return;
        selfServerId = hostDir.self.serverId;
        if (parentServerId !== selfServerId) {
          if (!settings.remoteParentDelivery) {
            this.logger.info(`completion-beacon: remote delivery disabled for ${childId}; skipped`);
            return;
          }
          const targetHost = hostDir.hosts.find(
            (host) => host.serverId === parentServerId && host.enabled && host.status === "online",
          );
          if (!targetHost) {
            this.logger.warn(
              `completion-beacon: remote parent host ${parentServerId} unavailable; skipped`,
            );
            return;
          }
          targetApi = await localPaseo.hosts.client(parentServerId);
          remoteClients.set(parentServerId, targetApi);
          isRemote = true;
          if (isCancelled()) return;
        }
      }

      const parentHandle = targetApi.agents.ref(parentId);
      const parentSnap = await parentHandle.refresh();
      if (isCancelled()) return;

      if (!parentSnap || parentSnap.agent.archivedAt != null) {
        this.logger.info(`completion-beacon: parent ${parentId} archived or missing; skipped`);
        return;
      }

      const ancestorCheck = await checkAncestorChain({
        childId,
        parent: {
          id: parentSnap.agent.id,
          labels: parentSnap.agent.labels,
          serverId: isRemote ? parentServerId : selfServerId,
        },
        maxParentDepth: settings.maxParentDepth,
        fetchAgent: async (agentId, serverId) => {
          const api = await this.resolveApiForServer({
            serverId,
            selfServerId,
            localPaseo,
            remoteClients,
          });
          if (!api || isCancelled()) return null;
          const snap = await api.agents.ref(agentId).refresh();
          if (!snap) return null;
          return {
            id: snap.agent.id,
            labels: snap.agent.labels,
            serverId,
          } satisfies AncestorNode;
        },
      });
      if (isCancelled()) return;

      if (!ancestorCheck.allowed) {
        this.logger.warn(
          `completion-beacon: skipped ${childId} -> ${parentId} (${ancestorCheck.reason})`,
        );
        return;
      }

      const childTimeline = await childHandle.timeline.refetch({
        direction: "tail",
        limit: 1,
        wholeTurns: true,
        projection: "projected",
      });
      if (isCancelled()) return;

      const selection = selectChildTurnEntries(
        childTimeline.entries,
        params.turnId,
        params.turnStartMs,
      );
      if (selection.supersededByNewerTurn) {
        this.logger.info(`completion-beacon: child ${childId} started newer turn; skipped`);
        return;
      }

      if (!settings.propagateBeaconTurns && isTurnTriggeredByBeacon(selection.entries)) {
        this.logger.info(`completion-beacon: skipped beacon-triggered turn for ${childId}`);
        return;
      }

      const sendCheck = hasTrailingSendToParent(selection.entries, parentId);
      if (sendCheck.hasTrailingSend) {
        this.logger.info(
          `completion-beacon: child ${childId} sent trailing send_agent_prompt; skipped`,
        );
        return;
      }

      const [parentQueue, parentTimeline] = await Promise.all([
        parentHandle.queue.list(),
        parentHandle.timeline.refetch({
          direction: "tail",
          limit: PARENT_TIMELINE_DEDUPE_LIMIT,
          projection: "projected",
        }),
      ]);
      if (isCancelled()) return;

      const { notificationCutoffMs, messageCutoffMs } = computeCoverageCutoffs({
        turnEndMs: params.turnEndMs,
        effectiveTurnStartMs: selection.effectiveTurnStartMs,
        lastNonSendToolTimestampMs: sendCheck.lastNonSendToolTimestampMs,
      });

      if (
        hasParentQueueCoverage(
          parentQueue.items,
          childId,
          notificationCutoffMs,
          messageCutoffMs,
        )
      ) {
        this.logger.info(`completion-beacon: deduped ${childId} via parent queue`);
        return;
      }

      if (
        hasParentTimelineCoverage(
          parentTimeline.entries,
          childId,
          params.turnId,
          notificationCutoffMs,
          messageCutoffMs,
        )
      ) {
        this.logger.info(`completion-beacon: deduped ${childId} via parent timeline`);
        return;
      }

      const parentKey = isRemote && parentServerId ? `${parentServerId}:${parentId}` : parentId;
      const nowMs = this.now();
      const guardDecision = this.pairGuards.canSend({
        parentKey,
        childId,
        nowMs,
        pairCooldownMs: settings.pairCooldownMs,
        parentTimelineEntries: parentTimeline.entries,
        parentLastUserMessageAt: parentSnap.agent.lastUserMessageAt,
      });
      if (!guardDecision.allowed) {
        this.logger.warn(
          `completion-beacon: skipped ${childId} -> ${parentId} (${guardDecision.reason})`,
        );
        return;
      }

      const lastAssistantMessage = extractLastAssistantMessage(
        selection.entries,
        settings.maxResponseChars,
      );
      const body = formatBeaconBody({
        childId,
        childTitle: child.title,
        outcome: params.outcome,
        turnId: params.turnId,
        lastAssistantMessage,
      });
      const messageId = buildBeaconMessageId(childId, params.turnId, params.turnEndMs);

      await parentHandle.send(body, {
        sourceAgentId: childId,
        ...(isRemote && selfServerId ? { sourceAgentServerId: selfServerId } : {}),
        activeTurnBehavior: "queue",
        messageId,
      });
      this.pairGuards.recordSent(parentKey, childId, nowMs);
      this.logger.info(`completion-beacon: queued beacon ${messageId} -> parent ${parentId}`);
    } catch (error: unknown) {
      if (!isCancelled()) {
        this.logger.error(`completion-beacon: failed settle probe for ${childId}`, error);
      }
    } finally {
      params.contextSignal.removeEventListener("abort", params.onContextAbort);
      if (this.pendingSettles.get(childId) === pending) {
        this.pendingSettles.delete(childId);
      }
      if (remoteClients.size > 0) {
        await Promise.allSettled([...remoteClients.values()].map((client) => client.dispose()));
      }
    }
  }

  private async resolveApiForServer(params: {
    serverId: string | null;
    selfServerId: string | null;
    localPaseo: PluginPaseoApi;
    remoteClients: Map<string, PluginPaseoApi>;
  }): Promise<PluginPaseoApi | null> {
    const { serverId, selfServerId, localPaseo, remoteClients } = params;
    if (!serverId || (selfServerId && serverId === selfServerId)) {
      return localPaseo;
    }
    const existing = remoteClients.get(serverId);
    if (existing) return existing;
    try {
      const hostDir = await localPaseo.hosts.list();
      if (serverId === hostDir.self.serverId) {
        return localPaseo;
      }
      const online = hostDir.hosts.some(
        (host) => host.serverId === serverId && host.enabled && host.status === "online",
      );
      if (!online) return null;
      const client = await localPaseo.hosts.client(serverId);
      remoteClients.set(serverId, client);
      return client;
    } catch {
      return null;
    }
  }

  dispose(): void {
    this.disposed = true;
    for (const pending of this.pendingSettles.values()) {
      clearTimeout(pending.timer);
      pending.controller.abort();
    }
    this.pendingSettles.clear();
    this.turnStarts.clear();
    this.agentGenerations.clear();
    this.pairGuards.clear();
  }
}
