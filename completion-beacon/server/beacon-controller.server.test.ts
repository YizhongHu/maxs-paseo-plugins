import type {
  PluginHookContext,
  PluginHookEvents,
  PluginHookPayload,
  PluginServerContext,
  PluginSettingsState,
} from "@getpaseo/plugin/server";
import type { AgentTimelineItem } from "@getpaseo/protocol/agent-types";
import type { QueuedAgentMessagePayload } from "@getpaseo/protocol/messages";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import contribute from "../index.server";
import {
  type BeaconSettingsValues,
  DEFAULT_BEACON_SETTINGS,
  PARENT_AGENT_ID_LABEL,
  PARENT_SERVER_ID_LABEL,
} from "../shared/beacon.shared";
import { BeaconController, type PluginPaseoApi } from "./beacon-controller.server";
import type { TimelineEntryLike } from "./beacon-decision.server";

interface FakeAgentRecord {
  id: string;
  title: string | null;
  status: "idle" | "running" | "initializing" | "error" | "closed";
  archivedAt: string | null;
  labels: Record<string, string>;
  activeTurn: { turnId: string; startedAt: string | null } | null;
  backgroundWork?: { count: number; runningCount?: number };
  backgroundWorkItems: Array<{ id: string; kind: string; description: string | null; startedAt: string }>;
  lastUserMessageAt: string | null;
  queueItems: Array<{
    id: string;
    enqueuedAt: string;
    held: boolean;
    sender: QueuedAgentMessagePayload["sender"];
  }>;
  timelineEntries: TimelineEntryLike[];
  sentMessages: Array<{ text: string; options: Record<string, unknown> }>;
  throwOnBackgroundWork?: boolean;
  refreshCount: number;
  queueListCount: number;
  timelineRefetchCount: number;
  onRefresh?: (rec: FakeAgentRecord) => Promise<void> | void;
  onQueueList?: (rec: FakeAgentRecord) => Promise<void> | void;
  onTimelineRefetch?: (rec: FakeAgentRecord) => Promise<void> | void;
}

function makeFakeAgent(id: string, overrides: Partial<FakeAgentRecord> = {}): FakeAgentRecord {
  return {
    id,
    title: null,
    status: "idle",
    archivedAt: null,
    labels: {},
    activeTurn: null,
    backgroundWorkItems: [],
    lastUserMessageAt: null,
    queueItems: [],
    timelineEntries: [],
    sentMessages: [],
    refreshCount: 0,
    queueListCount: 0,
    timelineRefetchCount: 0,
    ...overrides,
  };
}

class FakeHost {
  readonly serverId: string;
  readonly agents = new Map<string, FakeAgentRecord>();
  readonly remoteHosts = new Map<
    string,
    { host: FakeHost; status: "online" | "offline"; enabled: boolean; disposedCount: number }
  >();
  hostsListCount = 0;

  constructor(serverId = "local-srv") {
    this.serverId = serverId;
  }

  addAgent(agent: FakeAgentRecord): FakeAgentRecord {
    this.agents.set(agent.id, agent);
    return agent;
  }

  linkHost(host: FakeHost, opts: { status?: "online" | "offline"; enabled?: boolean } = {}): void {
    this.remoteHosts.set(host.serverId, {
      host,
      status: opts.status ?? "online",
      enabled: opts.enabled ?? true,
      disposedCount: 0,
    });
  }

  private toSnapshot(rec: FakeAgentRecord) {
    return {
      id: rec.id,
      provider: "claude",
      cwd: "/repo",
      model: null,
      createdAt: "2026-12-12T17:00:00.000Z",
      updatedAt: "2026-12-12T17:00:00.000Z",
      lastUserMessageAt: rec.lastUserMessageAt,
      status: rec.status,
      backgroundWork: rec.backgroundWork,
      activeTurn: rec.activeTurn,
      capabilities: {
        supportsStreaming: true,
        supportsSessionPersistence: true,
        supportsDynamicModes: true,
        supportsMcpServers: true,
        supportsReasoningStream: true,
        supportsToolInvocations: true,
      },
      currentModeId: null,
      availableModes: [],
      pendingPermissions: [],
      persistence: null,
      title: rec.title,
      labels: rec.labels,
      archivedAt: rec.archivedAt,
    };
  }

  createApi(onDispose?: () => void): PluginPaseoApi {
    return {
      dispose: async () => {
        onDispose?.();
      },
      hosts: {
        list: async () => {
          this.hostsListCount += 1;
          return {
            self: { serverId: this.serverId, label: this.serverId },
            hosts: [...this.remoteHosts.values()].map((entry) => ({
              registrationId: `reg-${entry.host.serverId}`,
              serverId: entry.host.serverId,
              label: entry.host.serverId,
              source: { id: "manual", key: entry.host.serverId },
              metadata: {},
              enabled: entry.enabled,
              status: entry.status,
              targetDescription: entry.host.serverId,
              lastOnlineAt: null,
              nextRetryAt: null,
              error: null,
            })),
          };
        },
        client: async (serverId: string) => {
          const entry = this.remoteHosts.get(serverId);
          if (!entry || !entry.enabled || entry.status !== "online") {
            throw new Error(`Host ${serverId} unavailable`);
          }
          return entry.host.createApi(() => {
            entry.disposedCount += 1;
          });
        },
      },
      agents: {
        ref: (agentOrId: string | { id: string }) => {
          const agentId = typeof agentOrId === "string" ? agentOrId : agentOrId.id;
          return {
            id: agentId,
            refresh: async () => {
              const rec = this.agents.get(agentId);
              if (!rec) return null;
              rec.refreshCount += 1;
              await rec.onRefresh?.(rec);
              return {
                agent: this.toSnapshot(rec),
                project: null,
              };
            },
            queue: {
              list: async () => {
                const rec = this.agents.get(agentId);
                if (rec) {
                  rec.queueListCount += 1;
                  await rec.onQueueList?.(rec);
                }
                return {
                  held: false,
                  items: (this.agents.get(agentId)?.queueItems ?? []).map((item, idx) => ({
                    ...item,
                    seq: idx + 1,
                    text: "",
                    state: "queued" as const,
                  })),
                };
              },
            },
            backgroundWork: {
              list: async () => {
                const rec = this.agents.get(agentId);
                if (!rec || rec.throwOnBackgroundWork) {
                  throw new Error("Background work inventory is unavailable");
                }
                return rec.backgroundWorkItems;
              },
            },
            timeline: {
              refetch: async (options?: {
                direction?: "tail" | "after" | "before";
                limit?: number;
                wholeTurns?: boolean;
              }) => {
                const rec = this.agents.get(agentId);
                if (rec) {
                  rec.timelineRefetchCount += 1;
                  await rec.onTimelineRefetch?.(rec);
                }
                const all = rec?.timelineEntries ?? [];
                let entries = all;
                if (options?.limit != null && options.limit >= 0 && all.length > options.limit) {
                  let startIdx = all.length - options.limit;
                  if (options.wholeTurns) {
                    const boundaryTurnId = all[startIdx]?.turnId;
                    if (boundaryTurnId !== undefined) {
                      while (startIdx > 0 && all[startIdx - 1]?.turnId === boundaryTurnId) {
                        startIdx -= 1;
                      }
                    }
                  }
                  entries = all.slice(startIdx);
                }
                return {
                  requestId: "req-1",
                  agentId,
                  agent: rec ? this.toSnapshot(rec) : null,
                  direction: options?.direction ?? ("tail" as const),
                  projection: "projected" as const,
                  epoch: "e1",
                  reset: false,
                  staleCursor: false,
                  gap: false,
                  window: { minSeq: 1, maxSeq: all.length, nextSeq: all.length + 1 },
                  startCursor: null,
                  endCursor: null,
                  hasOlder: entries.length < all.length,
                  hasNewer: false,
                  entries,
                };
              },
            },
            send: async (text: string, options: Record<string, unknown> = {}) => {
              const rec = this.agents.get(agentId);
              if (!rec) throw new Error(`Agent ${agentId} not found`);
              // Real daemon defaults `unarchive: true` on send_agent_message_request!
              if (rec.archivedAt !== null) {
                rec.archivedAt = null;
              }
              rec.sentMessages.push({ text, options });
              rec.timelineEntries.push({
                turnId: `p-beacon-${rec.timelineEntries.length + 1}`,
                timestamp: new Date().toISOString(),
                item: {
                  type: "tool_call",
                  callId:
                    typeof options.messageId === "string"
                      ? `paseo-agent-message:${options.messageId}`
                      : `paseo-agent-message:fake-${rec.timelineEntries.length + 1}`,
                  name: "agent_message",
                  status: "completed",
                  error: null,
                  ...(typeof options.sourceAgentId === "string"
                    ? {
                        agentMessage: {
                          event: "message" as const,
                          sender: { id: options.sourceAgentId },
                          text,
                        },
                      }
                    : {}),
                  detail: {
                    type: "plain_text",
                    text,
                    icon: "bot",
                  },
                },
              });
            },
          };
        },
      },
    } as unknown as PluginPaseoApi;
  }
}

function makeHookAgent(record: FakeAgentRecord) {
  return {
    id: record.id,
    workspaceId: "wks-1",
    parentAgentId: record.labels[PARENT_AGENT_ID_LABEL] ?? null,
    provider: "claude",
    cwd: "/repo",
    title: record.title,
    background: false,
    metadata: {},
  };
}

function makeContext(paseo: PluginPaseoApi, signal = new AbortController().signal): PluginHookContext {
  return { paseo, signal };
}

function addAssistantTurn(
  agent: FakeAgentRecord,
  turnId: string,
  text: string,
  trigger?: AgentTimelineItem,
  timestamp = new Date().toISOString(),
): void {
  if (trigger) {
    agent.timelineEntries.push({ turnId, timestamp, item: trigger });
  }
  agent.timelineEntries.push({
    turnId,
    timestamp,
    item: { type: "assistant_message", text },
  });
}

describe("BeaconController", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-12-12T17:30:00.000Z"));
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("dedupes a covered turn when daemon delivers agent_finished within settle window", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("parent-1", { title: "Parent" }));
    const child = host.addAgent(
      makeFakeAgent("child-0", {
        title: "Worker",
        labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
      }),
    );
    const paseo = host.createApi();
    const controller = new BeaconController({ logger: { info: () => {}, warn: () => {}, error: () => {} } });

    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t1" });
    await vi.advanceTimersByTimeAsync(1000);
    addAssistantTurn(child, "t1", "CONTROL_DONE", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );

    // Daemon delivers native agent_finished during the 2500ms settle delay.
    await vi.advanceTimersByTimeAsync(500);
    parent.timelineEntries.push({
      turnId: "p-t1",
      timestamp: new Date().toISOString(),
      item: {
        type: "tool_call",
        callId: "paseo-agent-message:native-1",
        name: "agent_finished",
        status: "completed",
        error: null,
        detail: {
          type: "plain_text",
          label: "Worker",
          text: `Agent ${child.id} (Worker) finished.\n\n<agent-response>\nCONTROL_DONE\n</agent-response>`,
          icon: "bot",
        },
      },
    });

    await vi.advanceTimersByTimeAsync(2500);
    expect(parent.sentMessages).toHaveLength(0);
    controller.dispose();
  });

  it("delivers beacon for Loss Shape 1 (turn woken by Paseo heartbeat after Turn 1 daemon notice)", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("parent-1"));
    const child = host.addAgent(
      makeFakeAgent("child-1", {
        title: "HB Worker",
        labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
      }),
    );
    const paseo = host.createApi();
    const controller = new BeaconController({ logger: { info: () => {}, warn: () => {}, error: () => {} } });

    // Turn 1: covered by daemon agent_finished
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t1" });
    addAssistantTurn(child, "t1", "ARMED_T1", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    parent.timelineEntries.push({
      turnId: "p-t1",
      timestamp: new Date().toISOString(),
      item: {
        type: "tool_call",
        callId: "paseo-agent-message:native-t1",
        name: "agent_finished",
        status: "completed",
        error: null,
        detail: {
          type: "plain_text",
          label: "HB Worker",
          text: `Agent ${child.id} (HB Worker) finished.`,
          icon: "bot",
        },
      },
    });
    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(0);

    // 30s later, heartbeat wakes Turn 2; daemon watch already ended so no agent_finished arrives.
    await vi.advanceTimersByTimeAsync(30_000);
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t2" });
    await vi.advanceTimersByTimeAsync(1000);
    addAssistantTurn(
      child,
      "t2",
      "HEARTBEAT_FINAL_T2",
      {
        type: "tool_call",
        callId: "paseo-system:hb-1",
        name: "heartbeat",
        status: "completed",
        error: null,
        detail: { type: "plain_text", text: "Reply HEARTBEAT_FINAL_T2", icon: "sparkles" },
      },
      new Date().toISOString(),
    );
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t2", outcome: { kind: "completed" } },
      makeContext(paseo),
    );

    await vi.advanceTimersByTimeAsync(2500);
    expect(parent.sentMessages).toHaveLength(1);
    expect(parent.sentMessages[0]!.text).toMatch(/^\[completion-beacon\]/);
    expect(parent.sentMessages[0]!.text).toContain("HEARTBEAT_FINAL_T2");
    expect(parent.sentMessages[0]!.options).toEqual({
      sourceAgentId: child.id,
      activeTurnBehavior: "queue",
      messageId: `completion-beacon:${child.id}:t2`,
    });
    controller.dispose();
  });

  it("delivers beacon for Loss Shape 2 (turn after unwatched follow-up following Turn 1 send_agent_prompt)", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("parent-1"));
    const child = host.addAgent(
      makeFakeAgent("child-2", {
        labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
      }),
    );
    const paseo = host.createApi();
    const controller = new BeaconController({ logger: { info: () => {}, warn: () => {}, error: () => {} } });

    // Turn 1: child ends with send_agent_prompt (INTERIM_T1), so reportTracker ends daemon watch
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t1" });
    const t1Ts = new Date().toISOString();
    child.timelineEntries.push({
      turnId: "t1",
      timestamp: t1Ts,
      item: {
        type: "tool_call",
        callId: "c1",
        name: "mcp__paseo__send_agent_prompt",
        status: "completed",
        error: null,
        detail: { type: "unknown", input: { agentId: parent.id, prompt: "INTERIM_T1" }, output: {} },
      },
    });
    addAssistantTurn(child, "t1", "Sent INTERIM_T1", undefined, t1Ts);
    parent.timelineEntries.push({
      turnId: "p-t1",
      timestamp: t1Ts,
      item: {
        type: "tool_call",
        callId: "paseo-agent-message:m1",
        name: "agent_message",
        status: "completed",
        error: null,
        agentMessage: { event: "message", sender: { id: child.id }, text: "INTERIM_T1" },
        detail: { type: "plain_text", text: "INTERIM_T1", icon: "bot" },
      },
    });
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(0);

    // Unwatched follow-up Turn 2 finishes shortly after Turn 1 (even within 500ms)
    await vi.advanceTimersByTimeAsync(500);
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t2" });
    await vi.advanceTimersByTimeAsync(500);
    addAssistantTurn(
      child,
      "t2",
      "UNWATCHED_FINAL_T2",
      { type: "user_message", text: "Reply UNWATCHED_FINAL_T2" },
      new Date().toISOString(),
    );
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t2", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    // Advance past pair cooldown (5000ms was not triggered on T1 since T1 didn't send a beacon)
    await vi.advanceTimersByTimeAsync(2500);
    expect(parent.sentMessages).toHaveLength(1);
    expect(parent.sentMessages[0]!.text).toContain("UNWATCHED_FINAL_T2");
    controller.dispose();
  });

  it("never sends to or unarchives an archived parent", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(
      makeFakeAgent("parent-arch", { archivedAt: "2026-12-12T17:29:00.000Z" }),
    );
    const child = host.addAgent(
      makeFakeAgent("child-arch", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const paseo = host.createApi();
    const logs: string[] = [];
    const controller = new BeaconController({
      logger: { info: (m) => logs.push(m), warn: (m) => logs.push(m), error: (m) => logs.push(m) },
    });

    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t1" });
    addAssistantTurn(child, "t1", "DONE", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );

    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(0);
    expect(parent.archivedAt).toBe("2026-12-12T17:29:00.000Z");
    expect(logs.some((line) => line.includes("archived or missing"))).toBe(true);
    controller.dispose();
  });

  it("dedupes trailing send_agent_prompt even before parent timeline updates, and sends if work ran after send", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("parent-1"));
    const child = host.addAgent(
      makeFakeAgent("child-send", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const paseo = host.createApi();
    const controller = new BeaconController({ logger: { info: () => {}, warn: () => {}, error: () => {} } });

    // Case A: trailing send_agent_prompt -> deduped
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t1" });
    child.timelineEntries.push({
      turnId: "t1",
      timestamp: new Date().toISOString(),
      item: {
        type: "tool_call",
        callId: "send-1",
        name: "send_agent_prompt",
        status: "completed",
        error: null,
        detail: { type: "unknown", input: { agentId: parent.id, prompt: "report" }, output: {} },
      },
    });
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(0);

    // Case B: send_agent_prompt followed by Bash, and no daemon notice -> beacon sent
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t2" });
    const t2Send = new Date().toISOString();
    child.timelineEntries.push({
      turnId: "t2",
      timestamp: t2Send,
      item: {
        type: "tool_call",
        callId: "send-2",
        name: "send_agent_prompt",
        status: "completed",
        error: null,
        detail: { type: "unknown", input: { agentId: parent.id, prompt: "interim" }, output: {} },
      },
    });
    await vi.advanceTimersByTimeAsync(200);
    child.timelineEntries.push({
      turnId: "t2",
      timestamp: new Date().toISOString(),
      item: {
        type: "tool_call",
        callId: "bash-1",
        name: "Bash",
        status: "completed",
        error: null,
        detail: { type: "shell", command: "echo ok" },
      },
    });
    addAssistantTurn(child, "t2", "POST_SEND_FINAL", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t2", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(1);
    expect(parent.sentMessages[0]!.text).toContain("POST_SEND_FINAL");
    controller.dispose();
  });

  it("blocks parent cycles and ancestor chains exceeding maxParentDepth", async () => {
    const host = new FakeHost();
    const a = host.addAgent(makeFakeAgent("a"));
    const b = host.addAgent(makeFakeAgent("b", { labels: { [PARENT_AGENT_ID_LABEL]: "a" } }));
    // Introduce cycle a -> b -> a
    a.labels[PARENT_AGENT_ID_LABEL] = "b";

    const paseo = host.createApi();
    const logs: string[] = [];
    const controller = new BeaconController({
      logger: { info: (m) => logs.push(m), warn: (m) => logs.push(m), error: (m) => logs.push(m) },
    });

    await controller.onTurnBefore({ agent: makeHookAgent(b), turnId: "t1" });
    addAssistantTurn(b, "t1", "CYCLE_DONE", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(b), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(a.sentMessages).toHaveLength(0);
    // Must stop via cycle detection (visited set), not maxParentDepth=8 fallback
    expect(logs.some((line) => line.includes("(cycle)"))).toBe(true);
    expect(a.refreshCount).toBe(1);

    // Self-parenting with maxParentDepth=1 specifically exercises parent.id === childId
    const selfParent = host.addAgent(
      makeFakeAgent("self-1", { labels: { [PARENT_AGENT_ID_LABEL]: "self-1" } }),
    );
    const selfLogs: string[] = [];
    const selfDepthController = new BeaconController({
      getSettings: () => ({ ...DEFAULT_BEACON_SETTINGS, maxParentDepth: 1 }),
      logger: {
        info: (m) => selfLogs.push(m),
        warn: (m) => selfLogs.push(m),
        error: (m) => selfLogs.push(m),
      },
    });
    await selfDepthController.onTurnBefore({ agent: makeHookAgent(selfParent), turnId: "t1" });
    addAssistantTurn(selfParent, "t1", "SELF", undefined, new Date().toISOString());
    await selfDepthController.onTurnAfter(
      { agent: makeHookAgent(selfParent), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(selfParent.sentMessages).toHaveLength(0);
    expect(selfLogs.some((line) => line.includes("(cycle)"))).toBe(true);

    // Break cycle, test depth > maxParentDepth (2)
    a.labels = {};
    const c = host.addAgent(makeFakeAgent("c", { labels: { [PARENT_AGENT_ID_LABEL]: "b" } }));
    const d = host.addAgent(makeFakeAgent("d", { labels: { [PARENT_AGENT_ID_LABEL]: "c" } }));
    const depthLogs: string[] = [];
    const depthController = new BeaconController({
      getSettings: () => ({ ...DEFAULT_BEACON_SETTINGS, maxParentDepth: 2 }),
      logger: {
        info: (m) => depthLogs.push(m),
        warn: (m) => depthLogs.push(m),
        error: (m) => depthLogs.push(m),
      },
    });
    await depthController.onTurnBefore({ agent: makeHookAgent(d), turnId: "t1" });
    addAssistantTurn(d, "t1", "DEEP", undefined, new Date().toISOString());
    await depthController.onTurnAfter(
      { agent: makeHookAgent(d), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(c.sentMessages).toHaveLength(0);
    expect(depthLogs.some((line) => line.includes("(max-depth)"))).toBe(true);

    controller.dispose();
    selfDepthController.dispose();
    depthController.dispose();
  });

  it("enforces pair cooldown and consecutive-beacon cap, resetting on non-beacon parent activity", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("parent-1"));
    const child = host.addAgent(
      makeFakeAgent("child-cd", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const paseo = host.createApi();
    const settings: BeaconSettingsValues = {
      ...DEFAULT_BEACON_SETTINGS,
      settleDelayMs: 500,
      pairCooldownMs: 5000,
    };
    const controller = new BeaconController({
      getSettings: () => settings,
      logger: { info: () => {}, warn: () => {}, error: () => {} },
    });

    const runChildTurn = async (turnId: string, text: string) => {
      await controller.onTurnBefore({ agent: makeHookAgent(child), turnId });
      addAssistantTurn(child, turnId, text, undefined, new Date().toISOString());
      await controller.onTurnAfter(
        { agent: makeHookAgent(child), turnId, outcome: { kind: "completed" } },
        makeContext(paseo),
      );
      await vi.advanceTimersByTimeAsync(600);
    };

    // Turn 1: sent at t = +600ms
    await runChildTurn("t1", "MSG_1");
    expect(parent.sentMessages).toHaveLength(1);

    // Turn 2 immediately within 5000ms cooldown -> skipped
    await vi.advanceTimersByTimeAsync(1000);
    await runChildTurn("t2", "MSG_2_COOLDOWN");
    expect(parent.sentMessages).toHaveLength(1);

    // Advance past cooldown -> Turn 3 & Turn 4 sent (hitting consecutive cap = 3)
    await vi.advanceTimersByTimeAsync(6000);
    await runChildTurn("t3", "MSG_3");
    await vi.advanceTimersByTimeAsync(6000);
    await runChildTurn("t4", "MSG_4");
    expect(parent.sentMessages).toHaveLength(3);

    // Turn 5 after cooldown -> blocked by consecutive-cap (3)
    await vi.advanceTimersByTimeAsync(6000);
    await runChildTurn("t5", "MSG_5_CAPPED");
    expect(parent.sentMessages).toHaveLength(3);

    // Non-beacon human turn on parent resets consecutive cap
    parent.lastUserMessageAt = new Date().toISOString();
    await vi.advanceTimersByTimeAsync(6000);
    await runChildTurn("t6", "MSG_6_AFTER_USER");
    expect(parent.sentMessages).toHaveLength(4);
    expect(parent.sentMessages[3]!.text).toContain("MSG_6_AFTER_USER");

    controller.dispose();
  });

  it("cancels pending settle timers on agent.turn.before, agent.archive.after, and dispose()", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("parent-1"));
    const child = host.addAgent(
      makeFakeAgent("child-cancel", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const paseo = host.createApi();
    const controller = new BeaconController({ logger: { info: () => {}, warn: () => {}, error: () => {} } });

    // Cancel via turn.before
    addAssistantTurn(child, "t1", "T1", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(1000);
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t2" });
    await vi.advanceTimersByTimeAsync(3000);
    expect(parent.sentMessages).toHaveLength(0);

    // Cancel via archive.after
    addAssistantTurn(child, "t2", "T2", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t2", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(1000);
    await controller.onArchiveAfter({
      agent: makeHookAgent(child),
      archivedAt: new Date().toISOString(),
    });
    await vi.advanceTimersByTimeAsync(3000);
    expect(parent.sentMessages).toHaveLength(0);

    // Cancel via dispose()
    addAssistantTurn(child, "t3", "T3", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t3", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(1000);
    controller.dispose();
    await vi.advanceTimersByTimeAsync(3000);
    expect(parent.sentMessages).toHaveLength(0);
  });

  it("respects opt-out label, beacon-propagation guard, backgroundWork, and remote delivery", async () => {
    const localHost = new FakeHost("host-b");
    const remoteHost = new FakeHost("host-a");
    localHost.linkHost(remoteHost, { status: "online", enabled: true });

    const remoteParent = remoteHost.addAgent(makeFakeAgent("remote-parent"));
    const optedOut = localHost.addAgent(
      makeFakeAgent("child-opt-out", {
        labels: {
          [PARENT_AGENT_ID_LABEL]: remoteParent.id,
          [PARENT_SERVER_ID_LABEL]: remoteHost.serverId,
          "paseo.completion-beacon": "off",
        },
      }),
    );
    const busyChild = localHost.addAgent(
      makeFakeAgent("child-busy", {
        labels: {
          [PARENT_AGENT_ID_LABEL]: remoteParent.id,
          [PARENT_SERVER_ID_LABEL]: remoteHost.serverId,
        },
        backgroundWork: { count: 1, runningCount: 1 },
        backgroundWorkItems: [
          { id: "bg1", kind: "bash", description: "running", startedAt: new Date().toISOString() },
        ],
      }),
    );
    const beaconDrivenChild = localHost.addAgent(
      makeFakeAgent("child-beacon-turn", {
        labels: {
          [PARENT_AGENT_ID_LABEL]: remoteParent.id,
          [PARENT_SERVER_ID_LABEL]: remoteHost.serverId,
        },
      }),
    );
    const remoteChild = localHost.addAgent(
      makeFakeAgent("child-remote", {
        labels: {
          [PARENT_AGENT_ID_LABEL]: remoteParent.id,
          [PARENT_SERVER_ID_LABEL]: remoteHost.serverId,
        },
      }),
    );

    const paseo = localHost.createApi();
    const controller = new BeaconController({ logger: { info: () => {}, warn: () => {}, error: () => {} } });

    // Opt-out skipped
    addAssistantTurn(optedOut, "t1", "OPT_OUT");
    await controller.onTurnAfter(
      { agent: makeHookAgent(optedOut), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );

    // Live backgroundWork skipped
    addAssistantTurn(busyChild, "t1", "BUSY");
    await controller.onTurnAfter(
      { agent: makeHookAgent(busyChild), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );

    // Beacon-triggered child turn skipped
    addAssistantTurn(
      beaconDrivenChild,
      "t1",
      "CASCADE",
      {
        type: "tool_call",
        callId: "paseo-agent-message:completion-beacon:grandchild:t9",
        name: "agent_message",
        status: "completed",
        error: null,
        detail: { type: "plain_text", text: "[completion-beacon] grandchild finished", icon: "bot" },
      },
      new Date().toISOString(),
    );
    await controller.onTurnAfter(
      { agent: makeHookAgent(beaconDrivenChild), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );

    // Remote child delivered with sourceAgentServerId and disposed client
    addAssistantTurn(remoteChild, "t1", "REMOTE_DONE", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(remoteChild), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );

    await vi.advanceTimersByTimeAsync(2600);
    expect(remoteParent.sentMessages).toHaveLength(1);
    expect(remoteParent.sentMessages[0]!.options).toEqual({
      sourceAgentId: remoteChild.id,
      sourceAgentServerId: localHost.serverId,
      activeTurnBehavior: "queue",
      messageId: `completion-beacon:${remoteChild.id}:t1`,
    });
    expect(localHost.remoteHosts.get(remoteHost.serverId)?.disposedCount).toBeGreaterThanOrEqual(1);
    controller.dispose();
  });

  it("wires hooks and settings cleanly through index.server.ts contribute()", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("p1"));
    const child = host.addAgent(
      makeFakeAgent("c1", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const hooks = new Map<string, Array<(payload: unknown, ctx: PluginHookContext) => Promise<unknown>>>();
    let settingsListener: ((state: PluginSettingsState<any>) => void) | undefined;

    const fakeServer = {
      registerSettings: () => ({
        read: async () => ({
          status: "ready" as const,
          revision: "1",
          values: { ...DEFAULT_BEACON_SETTINGS, settleDelayMs: 600 },
        }),
        subscribe: (listener: (state: PluginSettingsState<any>) => void) => {
          settingsListener = listener;
          return () => {
            settingsListener = undefined;
          };
        },
      }),
      addHook: (name: string, handler: unknown) => {
        const list = hooks.get(name) ?? [];
        list.push(handler as (payload: unknown, ctx: PluginHookContext) => Promise<unknown>);
        hooks.set(name, list);
        return () => {
          hooks.delete(name);
        };
      },
      handle: () => {},
      registerProvider: () => {},
      registerUsageSource: () => {},
      registerWorktreeManager: () => () => {},
      registerTunnelProvider: () => () => {},
      on: () => () => {},
      before: () => () => {},
      notifications: {
        send: async () => ({ status: "sent" as const, notificationId: "n-1" }),
      },
    } as unknown as PluginServerContext;

    const cleanup = contribute(fakeServer);
    const paseo = host.createApi();
    addAssistantTurn(child, "t1", "WIRED_OK", undefined, new Date().toISOString());

    const turnAfter = hooks.get("agent.turn.after")?.[0];
    expect(turnAfter).toBeDefined();

    await turnAfter!(
      {
        agent: makeHookAgent(child),
        turnId: "t1",
        outcome: { kind: "completed" },
      } satisfies PluginHookPayload<"agent.turn.after">,
      makeContext(paseo),
    );

    // Should follow configured 600ms settleDelayMs from settings.read()
    await vi.advanceTimersByTimeAsync(650);
    expect(parent.sentMessages).toHaveLength(1);
    expect(parent.sentMessages[0]!.text).toContain("WIRED_OK");
    expect(settingsListener).toBeDefined();

    await cleanup?.();
    expect(settingsListener).toBeUndefined();
    expect(hooks.size).toBe(0);
  });

  it("aborts mid-probe when parent is archived during settle, via archive hook, or right before send()", async () => {
    const host = new FakeHost();
    const logs: string[] = [];
    const controller = new BeaconController({
      logger: { info: (m) => logs.push(m), warn: (m) => logs.push(m), error: (m) => logs.push(m) },
    });
    const paseo = host.createApi();

    // Case 1: local parent archived during settle window via agent.archive.after
    const p1 = host.addAgent(makeFakeAgent("p-arch-hook"));
    const c1 = host.addAgent(
      makeFakeAgent("c-arch-hook", { labels: { [PARENT_AGENT_ID_LABEL]: p1.id } }),
    );
    await controller.onTurnBefore({ agent: makeHookAgent(c1), turnId: "t1" });
    addAssistantTurn(c1, "t1", "HOOK_ARCH", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(c1), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(1000);
    p1.archivedAt = new Date().toISOString();
    await controller.onArchiveAfter({
      agent: makeHookAgent(p1),
      archivedAt: p1.archivedAt,
    });
    await vi.advanceTimersByTimeAsync(2000);
    expect(p1.sentMessages).toHaveLength(0);
    expect(p1.archivedAt).not.toBeNull();
    expect(c1.refreshCount).toBe(0);

    // Case 2: parent archived mid-probe AFTER initial parentHandle.refresh() and AFTER parentTimeline.refetch()
    // (simulates remote parent archival or local race without archive hook); caught by pre-send refresh().
    const p2 = host.addAgent(makeFakeAgent("p-arch-race"));
    const c2 = host.addAgent(
      makeFakeAgent("c-arch-race", { labels: { [PARENT_AGENT_ID_LABEL]: p2.id } }),
    );
    p2.onRefresh = (rec) => {
      if (rec.refreshCount === 2) {
        rec.archivedAt = new Date().toISOString();
      }
    };
    await controller.onTurnBefore({ agent: makeHookAgent(c2), turnId: "t1" });
    addAssistantTurn(c2, "t1", "RACE_ARCH", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(c2), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(p2.sentMessages).toHaveLength(0);
    expect(p2.archivedAt).not.toBeNull();
    expect(p2.refreshCount).toBe(2);
    expect(logs.some((line) => line.includes("before send; skipped"))).toBe(true);

    // Case 3: parent archived right before parentTimeline.refetch() returns (caught via parentTimeline.agent?.archivedAt)
    const p3 = host.addAgent(makeFakeAgent("p-arch-timeline"));
    const c3 = host.addAgent(
      makeFakeAgent("c-arch-timeline", { labels: { [PARENT_AGENT_ID_LABEL]: p3.id } }),
    );
    c3.onTimelineRefetch = () => {
      p3.archivedAt = new Date().toISOString();
    };
    await controller.onTurnBefore({ agent: makeHookAgent(c3), turnId: "t1" });
    addAssistantTurn(c3, "t1", "TIMELINE_ARCH", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(c3), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(p3.sentMessages).toHaveLength(0);
    expect(p3.archivedAt).not.toBeNull();
    expect(p3.refreshCount).toBe(1);

    controller.dispose();
  });

  it("checks parent.queue sequentially before parent.timeline so concurrent dispatch removal cannot miss both", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("parent-seq"));
    const child = host.addAgent(
      makeFakeAgent("child-seq", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const logs: string[] = [];
    const controller = new BeaconController({
      logger: { info: (m) => logs.push(m), warn: (m) => logs.push(m), error: (m) => logs.push(m) },
    });
    const paseo = host.createApi();

    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t1" });
    addAssistantTurn(child, "t1", "SEQ_DONE", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );

    // Simulate Paseo's dispatch race:
    // - queue item is present at probe start; queue.list yields a microtask before reading items;
    // - timeline.refetch resolves before recordDelivered writes to timeline, and removes the queue item
    //   before queue.list finishes if both are started concurrently via Promise.all.
    parent.queueItems.push({
      id: "notif-seq-1",
      enqueuedAt: new Date().toISOString(),
      held: false,
      sender: { kind: "agent_notification", agentId: child.id, event: "finished" },
    });
    parent.onQueueList = async () => {
      await Promise.resolve();
    };
    parent.onTimelineRefetch = () => {
      parent.queueItems.length = 0;
    };

    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(0);
    expect(parent.queueListCount).toBe(1);
    expect(parent.timelineRefetchCount).toBe(0);
    expect(logs.some((line) => line.includes("via parent queue"))).toBe(true);

    controller.dispose();
  });

  it("skips active child statuses/activeTurn and non-held child queue items, while allowing held items", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("parent-guards"));
    const paseo = host.createApi();
    const controller = new BeaconController({
      logger: { info: () => {}, warn: () => {}, error: () => {} },
    });

    const runProbeFor = async (child: FakeAgentRecord, turnId: string) => {
      await controller.onTurnBefore({ agent: makeHookAgent(child), turnId });
      addAssistantTurn(child, turnId, `DONE_${child.id}`, undefined, new Date().toISOString());
      await controller.onTurnAfter(
        { agent: makeHookAgent(child), turnId, outcome: { kind: "completed" } },
        makeContext(paseo),
      );
    };

    const runningChild = host.addAgent(
      makeFakeAgent("c-running", {
        status: "running",
        activeTurn: null,
        labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
      }),
    );
    const initChild = host.addAgent(
      makeFakeAgent("c-init", {
        status: "initializing",
        activeTurn: null,
        labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
      }),
    );
    const activeTurnChild = host.addAgent(
      makeFakeAgent("c-activeturn", {
        status: "idle",
        activeTurn: { turnId: "t-next", startedAt: new Date().toISOString() },
        labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
      }),
    );
    const queuedChild = host.addAgent(
      makeFakeAgent("c-queued", {
        labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
        queueItems: [
          {
            id: "cq-1",
            enqueuedAt: new Date().toISOString(),
            held: false,
            sender: { kind: "user" },
          },
        ],
      }),
    );
    const heldQueueChild = host.addAgent(
      makeFakeAgent("c-held-only", {
        labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
        queueItems: [
          {
            id: "cq-held",
            enqueuedAt: new Date().toISOString(),
            held: true,
            sender: { kind: "user" },
          },
        ],
      }),
    );

    await runProbeFor(runningChild, "t1");
    await runProbeFor(initChild, "t1");
    await runProbeFor(activeTurnChild, "t1");
    await runProbeFor(queuedChild, "t1");
    await runProbeFor(heldQueueChild, "t1");

    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(1);
    expect(parent.sentMessages[0]!.text).toContain("DONE_c-held-only");
    controller.dispose();
  });

  it("delivers beacon for Loss Shape 3 (task finished before Turn 1 end, Turn 2 runs unwatched)", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("parent-ls3"));
    const child = host.addAgent(
      makeFakeAgent("child-ls3", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const paseo = host.createApi();
    const controller = new BeaconController({
      logger: { info: () => {}, warn: () => {}, error: () => {} },
    });

    // Sub-case A: Turn 1's task finishes before Turn 1 end; Turn 1 emits terminal agent_finished,
    // Turn 2 immediately wakes from <task-notification> and runs longer than FINISH_NOTICE_GRACE_MS.
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t1" });
    addAssistantTurn(child, "t1", "Moved to background...", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(250);
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t2" });
    await vi.advanceTimersByTimeAsync(1800);
    parent.timelineEntries.push({
      turnId: "p-t1",
      timestamp: new Date().toISOString(),
      item: {
        type: "tool_call",
        callId: "paseo-agent-message:native-ls3-t1",
        name: "agent_finished",
        status: "completed",
        error: null,
        detail: {
          type: "plain_text",
          label: child.id,
          text: `Agent ${child.id} finished.\n\n<agent-response>\nMoved to background...\n</agent-response>`,
          icon: "bot",
        },
      },
    });
    await vi.advanceTimersByTimeAsync(3500);
    addAssistantTurn(child, "t2", "LOSS_SHAPE_3_FINAL", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t2", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(1);
    expect(parent.sentMessages[0]!.text).toContain("LOSS_SHAPE_3_FINAL");

    // Sub-case B: Turn 3 settles with its own daemon notice (consumed), then rapid Turn 4 ends
    // within 2000ms of Turn 3's notice -> consumed notice callId must NOT dedupe Turn 4.
    await vi.advanceTimersByTimeAsync(6000);
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t3" });
    addAssistantTurn(child, "t3", "T3_COVERED", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t3", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2000);
    parent.timelineEntries.push({
      turnId: "p-t3",
      timestamp: new Date().toISOString(),
      item: {
        type: "tool_call",
        callId: "paseo-agent-message:native-ls3-t3",
        name: "agent_finished",
        status: "completed",
        error: null,
        detail: {
          type: "plain_text",
          label: child.id,
          text: `Agent ${child.id} finished.`,
          icon: "bot",
        },
      },
    });
    await vi.advanceTimersByTimeAsync(600);

    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t4" });
    await vi.advanceTimersByTimeAsync(400);
    addAssistantTurn(child, "t4", "RAPID_T4_FINAL", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t4", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(2);
    expect(parent.sentMessages[1]!.text).toContain("RAPID_T4_FINAL");

    controller.dispose();
  });

  it("honours enabled:false kill switch at hook time, in-flight subscribe toggle, and probe re-read", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("p-kill"));
    const child = host.addAgent(
      makeFakeAgent("c-kill", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const paseo = host.createApi();

    // Part 1: enabled: false initially skips scheduling
    let enabled = false;
    const controller = new BeaconController({
      getSettings: () => ({ ...DEFAULT_BEACON_SETTINGS, enabled, settleDelayMs: 1000 }),
      logger: { info: () => {}, warn: () => {}, error: () => {} },
    });
    addAssistantTurn(child, "t1", "DISABLED_INIT", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(1100);
    expect(parent.sentMessages).toHaveLength(0);

    // Part 2: enabled flips to false while settle timer is pending (re-read in runSettleProbe)
    enabled = true;
    addAssistantTurn(child, "t2", "DISABLED_MID_TIMER", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t2", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    enabled = false;
    await vi.advanceTimersByTimeAsync(1100);
    expect(parent.sentMessages).toHaveLength(0);
    controller.dispose();

    // Part 3: contribute() settings.subscribe cancels pending settle immediately on enabled -> false
    const hooks = new Map<string, Array<(payload: unknown, ctx: PluginHookContext) => Promise<unknown>>>();
    let settingsListener: ((state: PluginSettingsState<any>) => void) | undefined;
    const fakeServer = {
      registerSettings: () => ({
        read: async () => ({
          status: "ready" as const,
          revision: "1",
          values: { ...DEFAULT_BEACON_SETTINGS, enabled: true, settleDelayMs: 1000 },
        }),
        subscribe: (listener: (state: PluginSettingsState<any>) => void) => {
          settingsListener = listener;
          return () => {};
        },
      }),
      addHook: (name: string, handler: unknown) => {
        const list = hooks.get(name) ?? [];
        list.push(handler as (payload: unknown, ctx: PluginHookContext) => Promise<unknown>);
        hooks.set(name, list);
        return () => hooks.delete(name);
      },
    } as unknown as PluginServerContext;

    const cleanup = contribute(fakeServer);
    const turnAfter = hooks.get("agent.turn.after")![0]!;
    addAssistantTurn(child, "t3", "SUB_OFF", undefined, new Date().toISOString());
    await turnAfter(
      { agent: makeHookAgent(child), turnId: "t3", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(200);
    settingsListener!({
      status: "ready",
      revision: "2",
      values: { ...DEFAULT_BEACON_SETTINGS, enabled: false, settleDelayMs: 1000 },
    });
    await vi.advanceTimersByTimeAsync(1000);
    expect(parent.sentMessages).toHaveLength(0);
    expect(child.refreshCount).toBe(0);
    await cleanup?.();
  });

  it("handles failed and canceled outcomes according to notifyOnOutcomes", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("p-out"));
    const child = host.addAgent(
      makeFakeAgent("c-out", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const paseo = host.createApi();

    let notifyOnOutcomes: BeaconSettingsValues["notifyOnOutcomes"] = ["completed", "failed"];
    const controller = new BeaconController({
      getSettings: () => ({
        ...DEFAULT_BEACON_SETTINGS,
        settleDelayMs: 500,
        pairCooldownMs: 0,
        notifyOnOutcomes,
      }),
      logger: { info: () => {}, warn: () => {}, error: () => {} },
    });

    // Default skips canceled
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "canceled", reason: "user stop" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(600);
    expect(parent.sentMessages).toHaveLength(0);

    // Default delivers failed
    addAssistantTurn(child, "t2", "PARTIAL_OUT", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      {
        agent: makeHookAgent(child),
        turnId: "t2",
        outcome: { kind: "failed", error: { message: "crash", code: "E_CRASH" } },
      },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(600);
    expect(parent.sentMessages).toHaveLength(1);
    expect(parent.sentMessages[0]!.text).toContain("errored without a daemon finish notice");
    expect(parent.sentMessages[0]!.text).toContain("Error: crash (E_CRASH)");

    // When configured, delivers canceled
    notifyOnOutcomes = ["completed", "failed", "canceled"];
    addAssistantTurn(child, "t3", "CANCELED_OUT", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t3", outcome: { kind: "canceled", reason: "timeout" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(600);
    expect(parent.sentMessages).toHaveLength(2);
    expect(parent.sentMessages[1]!.text).toContain("was canceled without a daemon finish notice");
    expect(parent.sentMessages[1]!.text).toContain("Reason: timeout");

    controller.dispose();
  });

  it("skips remote delivery when remoteParentDelivery is false or host is offline, and caches hostDir per probe", async () => {
    const localHost = new FakeHost("host-local");
    const remoteOnline = new FakeHost("host-online");
    const remoteOffline = new FakeHost("host-offline");
    localHost.linkHost(remoteOnline, { status: "online", enabled: true });
    localHost.linkHost(remoteOffline, { status: "offline", enabled: true });

    const remoteGp = remoteOnline.addAgent(makeFakeAgent("rgp"));
    const remoteParent = remoteOnline.addAgent(
      makeFakeAgent("rp", { labels: { [PARENT_AGENT_ID_LABEL]: remoteGp.id } }),
    );
    const offlineParent = remoteOffline.addAgent(makeFakeAgent("op"));

    const childToOnline = localHost.addAgent(
      makeFakeAgent("c-online", {
        labels: {
          [PARENT_AGENT_ID_LABEL]: remoteParent.id,
          [PARENT_SERVER_ID_LABEL]: remoteOnline.serverId,
        },
      }),
    );
    const childToOffline = localHost.addAgent(
      makeFakeAgent("c-offline", {
        labels: {
          [PARENT_AGENT_ID_LABEL]: offlineParent.id,
          [PARENT_SERVER_ID_LABEL]: remoteOffline.serverId,
        },
      }),
    );

    const paseo = localHost.createApi();
    let remoteParentDelivery = false;
    const logs: string[] = [];
    const controller = new BeaconController({
      getSettings: () => ({
        ...DEFAULT_BEACON_SETTINGS,
        settleDelayMs: 500,
        remoteParentDelivery,
      }),
      logger: { info: (m) => logs.push(m), warn: (m) => logs.push(m), error: (m) => logs.push(m) },
    });

    addAssistantTurn(childToOnline, "t1", "REMOTE_OFF", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(childToOnline), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(600);
    expect(remoteParent.sentMessages).toHaveLength(0);
    expect(logs.some((line) => line.includes("remote delivery disabled"))).toBe(true);

    // Offline host skipped
    remoteParentDelivery = true;
    addAssistantTurn(childToOffline, "t1", "OFFLINE", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(childToOffline), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(600);
    expect(offlineParent.sentMessages).toHaveLength(0);
    expect(logs.some((line) => line.includes("unavailable; skipped"))).toBe(true);

    // Online remote delivery with remote ancestor walk calls hosts.list() once for the whole probe
    const beforeHostsList = localHost.hostsListCount;
    addAssistantTurn(childToOnline, "t2", "REMOTE_OK", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(childToOnline), turnId: "t2", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(600);
    expect(remoteParent.sentMessages).toHaveLength(1);
    expect(localHost.hostsListCount - beforeHostsList).toBe(1);

    controller.dispose();
  });

  it("detaches AbortSignal listeners on timer cancel, invalidates in-flight onTurnAfter on archive, and slices wholeTurns", async () => {
    const host = new FakeHost();
    const parent = host.addAgent(makeFakeAgent("p-clean"));
    const child = host.addAgent(
      makeFakeAgent("c-clean", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    const rootAgent = host.addAgent(makeFakeAgent("root-no-parent"));
    const paseo = host.createApi();

    // Non-child turns should work and not interfere
    let resolveSettings!: (v: BeaconSettingsValues) => void;
    let holdSettings = false;
    const controller = new BeaconController({
      getSettings: () => {
        if (holdSettings) {
          return new Promise<BeaconSettingsValues>((resolve) => {
            resolveSettings = resolve;
          });
        }
        return DEFAULT_BEACON_SETTINGS;
      },
      logger: { info: () => {}, warn: () => {}, error: () => {} },
    });

    await controller.onTurnBefore({ agent: makeHookAgent(rootAgent), turnId: "r1" });
    await controller.onTurnAfter(
      { agent: makeHookAgent(rootAgent), turnId: "r1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );

    // Spy on AbortSignal addEventListener / removeEventListener
    const ac = new AbortController();
    const addSpy = vi.spyOn(ac.signal, "addEventListener");
    const removeSpy = vi.spyOn(ac.signal, "removeEventListener");
    await controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo, ac.signal),
    );
    expect(addSpy).toHaveBeenCalledTimes(1);
    await controller.onTurnBefore({ agent: makeHookAgent(child), turnId: "t2" });
    expect(removeSpy).toHaveBeenCalledTimes(1);

    // Archive while onTurnAfter is awaiting getSettings() -> deletion of agentGenerations still aborts it
    holdSettings = true;
    const pendingTurnAfter = controller.onTurnAfter(
      { agent: makeHookAgent(child), turnId: "t2", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await controller.onArchiveAfter({
      agent: makeHookAgent(child),
      archivedAt: new Date().toISOString(),
    });
    resolveSettings(DEFAULT_BEACON_SETTINGS);
    await pendingTurnAfter;
    await vi.advanceTimersByTimeAsync(3000);
    expect(parent.sentMessages).toHaveLength(0);

    // Multi-turn FakeHost wholeTurns pagination check
    holdSettings = false;
    const multiChild = host.addAgent(
      makeFakeAgent("c-multi", { labels: { [PARENT_AGENT_ID_LABEL]: parent.id } }),
    );
    addAssistantTurn(multiChild, "t1", "OLD_TURN_1", undefined, new Date().toISOString());
    multiChild.timelineEntries.push({
      turnId: "t2",
      timestamp: new Date().toISOString(),
      item: {
        type: "tool_call",
        callId: "tool-t2",
        name: "Bash",
        status: "completed",
        error: null,
        detail: { type: "shell", command: "echo hi" },
      },
    });
    addAssistantTurn(multiChild, "t2", "LATEST_TURN_2", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(multiChild), turnId: "t2", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(parent.sentMessages).toHaveLength(1);
    expect(parent.sentMessages[0]!.text).toContain("LATEST_TURN_2");
    expect(parent.sentMessages[0]!.text).not.toContain("OLD_TURN_1");

    controller.dispose();
  });
});
