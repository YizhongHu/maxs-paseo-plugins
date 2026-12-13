import type { PluginHookContext, PluginHookPayload } from "@getpaseo/plugin/server";
import {
  type BeaconSettingsValues,
  DEFAULT_BEACON_SETTINGS,
  MAX_CONSUMED_NOTICES_PER_CHILD,
  PARENT_AGENT_ID_LABEL,
  PARENT_SERVER_ID_LABEL,
  PARENT_TIMELINE_DEDUPE_LIMIT,
  SUBSCRIBED_PARENT_METADATA_KEY,
} from "../shared/beacon.shared";
import {
  buildBeaconMessageId,
  computeCoverageCutoffs,
  evaluateSubscriptionGate,
  extractLastAssistantMessage,
  findParentQueueCoverage,
  findParentTimelineCoverage,
  formatBeaconBody,
  hasTrailingSendToParent,
  isTurnTriggeredByBeacon,
  selectChildTurnEntries,
} from "./beacon-decision.server";
import { type AncestorNode, checkAncestorChain, PairGuardTracker } from "./beacon-guards.server";
import type { SubscriptionObserver } from "./subscription-store.server";

export type PluginPaseoApi = PluginHookContext["paseo"];

export interface BeaconLogger {
  info(message: string): void;
  warn(message: string): void;
  error(message: string, error?: unknown): void;
}

interface PendingSettle {
  timer: ReturnType<typeof setTimeout>;
  controller: AbortController;
  detachAbortListener: () => void;
  parentId: string | null;
  isRemoteParent: boolean | null;
}

interface TurnStartRecord {
  turnId: string | null;
  startedAtMs: number;
}

export interface BeaconControllerOptions {
  getSettings?: () => Promise<BeaconSettingsValues> | BeaconSettingsValues;
  subscriptionObserver?: SubscriptionObserver;
  logger?: BeaconLogger;
  now?: () => number;
}

const DEFAULT_LOGGER: BeaconLogger = {
  info: (message) => console.log(message),
  warn: (message) => console.warn(message),
  error: (message, error) => console.error(message, error),
};

const EMPTY_SUBSCRIPTION_OBSERVER: SubscriptionObserver = {
  readLocalSubscriptions: async () => [],
};

/**
 * Owns lifecycle hook state, settle-window timers, dedupe probes, and parent beacon delivery.
 */
export class BeaconController {
  private readonly getSettings: () => Promise<BeaconSettingsValues> | BeaconSettingsValues;
  private readonly subscriptionObserver: SubscriptionObserver;
  private readonly logger: BeaconLogger;
  private readonly now: () => number;
  private readonly turnStarts = new Map<string, TurnStartRecord>();
  private readonly pendingSettles = new Map<string, PendingSettle>();
  private readonly agentGenerations = new Map<string, number>();
  private readonly consumedNoticeCallIds = new Map<string, Set<string>>();
  private readonly subscribedParents = new Map<string, Set<string>>();
  private readonly persistedMetadataParents = new Map<string, string>();
  private readonly pairGuards = new PairGuardTracker();
  private disposed = false;

  constructor(options: BeaconControllerOptions = {}) {
    this.getSettings = options.getSettings ?? (() => DEFAULT_BEACON_SETTINGS);
    this.subscriptionObserver = options.subscriptionObserver ?? EMPTY_SUBSCRIPTION_OBSERVER;
    this.logger = options.logger ?? DEFAULT_LOGGER;
    this.now = options.now ?? Date.now;
  }

  /** Seeds in-memory subscription latches from currently active local watches on disk. */
  async seedSubscriptions(): Promise<void> {
    if (this.disposed) return;
    try {
      const settings = await this.getSettings();
      if (this.disposed || settings.subscriptionGate !== "subscribed") return;
      const records = await this.subscriptionObserver.readLocalSubscriptions();
      if (this.disposed) return;
      for (const record of records) {
        this.addSubscribedParent(record.childAgentId, record.callerAgentId);
      }
    } catch (error: unknown) {
      if (!this.disposed) {
        this.logger.warn(
          `completion-beacon: failed to seed subscriptions (${
            error instanceof Error ? error.message : String(error)
          })`,
        );
      }
    }
  }

  private addSubscribedParent(childId: string, parentId: string): void {
    let parents = this.subscribedParents.get(childId);
    if (!parents) {
      parents = new Set<string>();
      this.subscribedParents.set(childId, parents);
    }
    parents.add(parentId);
  }

  private isLatchedForParent(
    childId: string,
    parentId: string,
    metadata?: Readonly<Record<string, unknown>> | null,
  ): boolean {
    if (this.subscribedParents.get(childId)?.has(parentId)) {
      return true;
    }
    if (metadata?.[SUBSCRIBED_PARENT_METADATA_KEY] === parentId) {
      this.addSubscribedParent(childId, parentId);
      this.persistedMetadataParents.set(childId, parentId);
      return true;
    }
    return false;
  }

  private persistMetadataLatch(
    childId: string,
    parentId: string,
    localPaseo: PluginPaseoApi | undefined,
    existingMetadata?: Readonly<Record<string, unknown>> | null,
  ): void {
    if (!localPaseo || this.disposed) return;
    if (existingMetadata?.[SUBSCRIBED_PARENT_METADATA_KEY] === parentId) {
      this.persistedMetadataParents.set(childId, parentId);
      return;
    }
    if (this.persistedMetadataParents.get(childId) === parentId) {
      return;
    }
    this.persistedMetadataParents.set(childId, parentId);
    void localPaseo.agents
      .ref(childId)
      .setMetadata({ [SUBSCRIBED_PARENT_METADATA_KEY]: parentId })
      .catch((error: unknown) => {
        if (this.persistedMetadataParents.get(childId) === parentId) {
          this.persistedMetadataParents.delete(childId);
        }
        if (!this.disposed) {
          this.logger.warn(
            `completion-beacon: failed to persist subscription metadata for ${childId}: ${
              error instanceof Error ? error.message : String(error)
            }`,
          );
        }
      });
  }

  private latchSubscription(
    childId: string,
    parentId: string,
    localPaseo?: PluginPaseoApi,
    existingMetadata?: Readonly<Record<string, unknown>> | null,
  ): void {
    this.addSubscribedParent(childId, parentId);
    this.persistMetadataLatch(childId, parentId, localPaseo, existingMetadata);
  }

  private async observeLocalSubscription(
    childId: string,
    parentId: string,
    localPaseo: PluginPaseoApi | undefined,
    settings: BeaconSettingsValues,
    existingMetadata?: Readonly<Record<string, unknown>> | null,
  ): Promise<boolean> {
    if (settings.subscriptionGate !== "subscribed") {
      return false;
    }
    if (this.isLatchedForParent(childId, parentId, existingMetadata)) {
      this.persistMetadataLatch(childId, parentId, localPaseo, existingMetadata);
      return true;
    }
    const records = await this.subscriptionObserver.readLocalSubscriptions();
    if (this.disposed) return false;
    const matched = records.some(
      (record) => record.callerAgentId === parentId && record.childAgentId === childId,
    );
    if (!matched) {
      return false;
    }
    this.latchSubscription(childId, parentId, localPaseo, existingMetadata);
    return true;
  }

  private bumpGeneration(agentId: string): number {
    const next = (this.agentGenerations.get(agentId) ?? 0) + 1;
    this.agentGenerations.set(agentId, next);
    return next;
  }

  private recordConsumedNotice(childId: string, callId: string): void {
    let set = this.consumedNoticeCallIds.get(childId);
    if (!set) {
      set = new Set<string>();
      this.consumedNoticeCallIds.set(childId, set);
    }
    set.add(callId);
    if (set.size > MAX_CONSUMED_NOTICES_PER_CHILD) {
      const oldest = set.values().next().value;
      if (oldest !== undefined) set.delete(oldest);
    }
  }

  private cancelPendingEntry(childId: string, pending: PendingSettle): void {
    clearTimeout(pending.timer);
    pending.detachAbortListener();
    pending.controller.abort();
    if (this.pendingSettles.get(childId) === pending) {
      this.pendingSettles.delete(childId);
    }
  }

  private cancelPending(agentId: string): void {
    const pending = this.pendingSettles.get(agentId);
    if (pending) this.cancelPendingEntry(agentId, pending);
  }

  private cancelPendingForLocalParent(parentId: string): void {
    for (const [childId, pending] of [...this.pendingSettles.entries()]) {
      if (pending.parentId === parentId && pending.isRemoteParent !== true) {
        this.cancelPendingEntry(childId, pending);
      }
    }
  }

  private cancelAllPending(): void {
    for (const [childId, pending] of [...this.pendingSettles.entries()]) {
      this.cancelPendingEntry(childId, pending);
    }
  }

  /** Cancels pending settle probes immediately when the plugin kill switch turns off. */
  onSettingsChanged(settings: BeaconSettingsValues): void {
    if (this.disposed) return;
    if (!settings.enabled) {
      this.cancelAllPending();
    }
  }

  async onTurnBefore(
    payload: PluginHookPayload<"agent.turn.before">,
    context?: PluginHookContext,
  ): Promise<void> {
    if (this.disposed) return;
    const agentId = payload.agent.id;
    this.cancelPending(agentId);
    const parentId = payload.agent.parentAgentId;
    if (!parentId) {
      this.agentGenerations.delete(agentId);
      this.turnStarts.delete(agentId);
      return;
    }
    this.bumpGeneration(agentId);
    this.turnStarts.set(agentId, {
      turnId: payload.turnId,
      startedAtMs: this.now(),
    });

    if (!this.isLatchedForParent(agentId, parentId, payload.agent.metadata)) {
      const settings = await this.getSettings();
      if (this.disposed || !this.agentGenerations.has(agentId)) {
        return;
      }
      await this.observeLocalSubscription(
        agentId,
        parentId,
        context?.paseo,
        settings,
        payload.agent.metadata,
      );
    } else {
      this.persistMetadataLatch(agentId, parentId, context?.paseo, payload.agent.metadata);
    }
  }

  async onArchiveAfter(payload: PluginHookPayload<"agent.archive.after">): Promise<void> {
    if (this.disposed) return;
    const agentId = payload.agent.id;
    this.agentGenerations.delete(agentId);
    this.cancelPending(agentId);
    this.cancelPendingForLocalParent(agentId);
    this.turnStarts.delete(agentId);
    this.consumedNoticeCallIds.delete(agentId);
    this.subscribedParents.delete(agentId);
    this.persistedMetadataParents.delete(agentId);
    this.pairGuards.dropAgent(agentId);
  }

  async onTurnAfter(
    payload: PluginHookPayload<"agent.turn.after">,
    context: PluginHookContext,
  ): Promise<void> {
    if (this.disposed) return;
    const childId = payload.agent.id;
    this.cancelPending(childId);

    const turnStart = this.turnStarts.get(childId);
    const turnStartMs =
      turnStart &&
      (turnStart.turnId === null || payload.turnId === null || turnStart.turnId === payload.turnId)
        ? turnStart.startedAtMs
        : null;
    this.turnStarts.delete(childId);

    const parentId = payload.agent.parentAgentId;
    if (!parentId) {
      this.agentGenerations.delete(childId);
      return;
    }

    const generation = this.bumpGeneration(childId);
    const isStale = () =>
      this.disposed || this.agentGenerations.get(childId) !== generation || context.signal.aborted;

    const settings = await this.getSettings();
    if (isStale()) return;
    if (!settings.enabled || !settings.notifyOnOutcomes.includes(payload.outcome.kind)) {
      return;
    }

    const turnEndMs = this.now();
    let latched =
      settings.subscriptionGate === "subscribed" &&
      (await this.observeLocalSubscription(
        childId,
        parentId,
        context.paseo,
        settings,
        payload.agent.metadata,
      ));
    if (isStale()) return;

    let observeOnly = false;
    if (!latched) {
      const childSnap = await context.paseo.agents.ref(childId).refresh();
      if (isStale()) return;
      if (!childSnap || childSnap.agent.archivedAt != null) {
        return;
      }

      const child = childSnap.agent;
      const snapParentId = child.labels[PARENT_AGENT_ID_LABEL];
      if (!snapParentId) {
        return;
      }
      const labelValue = child.labels[settings.optOutLabelKey];
      latched =
        settings.subscriptionGate === "subscribed" &&
        this.isLatchedForParent(childId, snapParentId, child.metadata);
      if (latched) {
        this.persistMetadataLatch(childId, snapParentId, context.paseo, child.metadata);
      }

      let isRemoteParent = false;
      if (
        !latched &&
        labelValue !== "on" &&
        labelValue !== "off" &&
        settings.subscriptionGate === "subscribed" &&
        settings.remoteParentDelivery
      ) {
        const parentServerId = child.labels[PARENT_SERVER_ID_LABEL] ?? null;
        if (parentServerId) {
          const hostDir = await context.paseo.hosts.list();
          if (isStale()) return;
          isRemoteParent = parentServerId !== hostDir.self.serverId;
        }
      }

      const gate = evaluateSubscriptionGate({
        subscriptionGate: settings.subscriptionGate,
        labelValue,
        isLatched: latched,
        isRemoteParent,
        remoteParentDelivery: settings.remoteParentDelivery,
      });
      if (!gate.allowed) {
        this.logger.info(
          `completion-beacon: child ${childId} ${
            gate.reason === "label-off"
              ? "opted out via label"
              : gate.reason === "label-only-unopted"
                ? "has no opt-in label"
                : "not subscribed"
          }; skipped`,
        );
        return;
      }
      observeOnly = gate.observeOnly;
    }

    const controller = new AbortController();
    const onContextAbort = () => controller.abort();
    context.signal.addEventListener("abort", onContextAbort, { once: true });

    const pending: PendingSettle = {
      controller,
      detachAbortListener: () => context.signal.removeEventListener("abort", onContextAbort),
      parentId,
      isRemoteParent: null,
      timer: setTimeout(() => {
        void this.runSettleProbe({
          childId,
          turnId: payload.turnId,
          outcome: payload.outcome,
          turnStartMs,
          turnEndMs,
          observeOnly,
          localPaseo: context.paseo,
          pending,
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
    observeOnly: boolean;
    localPaseo: PluginPaseoApi;
    pending: PendingSettle;
  }): Promise<void> {
    const { childId, pending, localPaseo } = params;
    const remoteClients = new Map<string, PluginPaseoApi>();

    const isCancelled = () => this.disposed || pending.controller.signal.aborted;

    try {
      if (isCancelled()) return;

      const settings = await this.getSettings();
      if (isCancelled()) return;
      if (!settings.enabled || !settings.notifyOnOutcomes.includes(params.outcome.kind)) {
        this.logger.info(`completion-beacon: disabled or outcome filtered for ${childId}; skipped`);
        return;
      }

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
      const labelValue = child.labels[settings.optOutLabelKey];
      if (labelValue === "off") {
        this.logger.info(`completion-beacon: child ${childId} opted out via label; skipped`);
        return;
      }

      const parentId = child.labels[PARENT_AGENT_ID_LABEL];
      if (!parentId) {
        this.logger.info(`completion-beacon: child ${childId} has no parent label; skipped`);
        return;
      }
      pending.parentId = parentId;

      const latched =
        settings.subscriptionGate === "subscribed" &&
        this.isLatchedForParent(childId, parentId, child.metadata);
      if (latched) {
        this.persistMetadataLatch(childId, parentId, localPaseo, child.metadata);
      }

      const preliminaryGate = evaluateSubscriptionGate({
        subscriptionGate: settings.subscriptionGate,
        labelValue,
        isLatched: latched,
        isRemoteParent: params.observeOnly,
        remoteParentDelivery: settings.remoteParentDelivery,
      });
      if (!preliminaryGate.allowed) {
        this.logger.info(`completion-beacon: child ${childId} not subscribed; skipped`);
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

      type HostListResult = Awaited<ReturnType<PluginPaseoApi["hosts"]["list"]>>;
      let cachedHostDir: HostListResult | null = null;
      const getHostDir = async (): Promise<HostListResult> => {
        if (!cachedHostDir) {
          cachedHostDir = await localPaseo.hosts.list();
        }
        return cachedHostDir;
      };

      const parentServerId = child.labels[PARENT_SERVER_ID_LABEL] ?? null;
      let targetApi: PluginPaseoApi = localPaseo;
      let selfServerId: string | null = null;
      let isRemote = false;

      if (parentServerId) {
        const hostDir = await getHostDir();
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
      pending.isRemoteParent = isRemote;

      const finalGate = evaluateSubscriptionGate({
        subscriptionGate: settings.subscriptionGate,
        labelValue,
        isLatched: latched,
        isRemoteParent: isRemote,
        remoteParentDelivery: settings.remoteParentDelivery,
      });
      if (!finalGate.allowed) {
        this.logger.info(`completion-beacon: child ${childId} not subscribed; skipped`);
        return;
      }
      const observeOnly = finalGate.observeOnly;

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
            getHostDir,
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

      const { notificationCutoffMs, messageCutoffMs } = computeCoverageCutoffs({
        turnEndMs: params.turnEndMs,
        effectiveTurnStartMs: selection.effectiveTurnStartMs,
        lastNonSendToolTimestampMs: sendCheck.lastNonSendToolTimestampMs,
      });

      // Read parent.queue before parent.timeline: Paseo writes timeline first and removes queue second
      // (`recordDelivered(...).then(() => store.remove(...))`), so sequential reads prevent both from missing.
      const parentQueue = await parentHandle.queue.list();
      if (isCancelled()) return;

      const queueCoverage = findParentQueueCoverage(
        parentQueue.items,
        childId,
        notificationCutoffMs,
        messageCutoffMs,
      );
      if (queueCoverage.covered) {
        if (
          queueCoverage.kind === "daemon_notification" &&
          settings.subscriptionGate === "subscribed"
        ) {
          this.latchSubscription(childId, parentId, localPaseo, child.metadata);
        }
        this.logger.info(`completion-beacon: deduped ${childId} via parent queue`);
        return;
      }

      const parentTimeline = await parentHandle.timeline.refetch({
        direction: "tail",
        limit: PARENT_TIMELINE_DEDUPE_LIMIT,
        projection: "projected",
      });
      if (isCancelled()) return;

      if (parentTimeline.agent?.archivedAt != null) {
        this.logger.info(`completion-beacon: parent ${parentId} archived; skipped`);
        return;
      }

      const timelineCoverage = findParentTimelineCoverage(
        parentTimeline.entries,
        childId,
        params.turnId,
        notificationCutoffMs,
        messageCutoffMs,
        this.consumedNoticeCallIds.get(childId),
      );
      if (timelineCoverage.covered) {
        if (timelineCoverage.callId) {
          this.recordConsumedNotice(childId, timelineCoverage.callId);
        }
        if (
          timelineCoverage.kind === "daemon_notification" &&
          settings.subscriptionGate === "subscribed"
        ) {
          this.latchSubscription(childId, parentId, localPaseo, child.metadata);
        }
        this.logger.info(`completion-beacon: deduped ${childId} via parent timeline`);
        return;
      }

      if (observeOnly) {
        this.logger.info(`completion-beacon: observe-only probe finished for ${childId}; skipped`);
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

      // Re-check parent archival immediately before send because Paseo defaults `unarchive: true`.
      const freshParentSnap = await parentHandle.refresh();
      if (isCancelled()) return;
      if (!freshParentSnap || freshParentSnap.agent.archivedAt != null) {
        this.logger.info(
          `completion-beacon: parent ${parentId} archived or missing before send; skipped`,
        );
        return;
      }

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
      pending.detachAbortListener();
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
    getHostDir: () => Promise<Awaited<ReturnType<PluginPaseoApi["hosts"]["list"]>>>;
  }): Promise<PluginPaseoApi | null> {
    const { serverId, selfServerId, localPaseo, remoteClients, getHostDir } = params;
    if (!serverId || (selfServerId && serverId === selfServerId)) {
      return localPaseo;
    }
    const existing = remoteClients.get(serverId);
    if (existing) return existing;
    try {
      const hostDir = await getHostDir();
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
    this.cancelAllPending();
    this.turnStarts.clear();
    this.agentGenerations.clear();
    this.consumedNoticeCallIds.clear();
    this.subscribedParents.clear();
    this.persistedMetadataParents.clear();
    this.pairGuards.clear();
  }
}
