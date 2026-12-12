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

  createApi(onDispose?: () => void): PluginPaseoApi {
    return {
      dispose: async () => {
        onDispose?.();
      },
      hosts: {
        list: async () => ({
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
        }),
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
              return {
                agent: {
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
                },
                project: null,
              };
            },
            queue: {
              list: async () => ({
                held: false,
                items: (this.agents.get(agentId)?.queueItems ?? []).map((item, idx) => ({
                  ...item,
                  seq: idx + 1,
                  text: "",
                  state: "queued" as const,
                })),
              }),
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
              refetch: async () => ({
                requestId: "req-1",
                agentId,
                agent: null,
                direction: "tail" as const,
                projection: "projected" as const,
                epoch: "e1",
                reset: false,
                staleCursor: false,
                gap: false,
                window: { minSeq: 1, maxSeq: 10, nextSeq: 11 },
                startCursor: null,
                endCursor: null,
                hasOlder: false,
                hasNewer: false,
                entries: this.agents.get(agentId)?.timelineEntries ?? [],
              }),
            },
            send: async (text: string, options: Record<string, unknown> = {}) => {
              const rec = this.agents.get(agentId);
              if (!rec) throw new Error(`Agent ${agentId} not found`);
              // Real daemon defaults `unarchive: true` on send_agent_message_request!
              if (rec.archivedAt !== null) {
                rec.archivedAt = null;
              }
              rec.sentMessages.push({ text, options });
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
    const controller = new BeaconController({ logger: { info: () => {}, warn: () => {}, error: () => {} } });

    await controller.onTurnBefore({ agent: makeHookAgent(b), turnId: "t1" });
    addAssistantTurn(b, "t1", "CYCLE_DONE", undefined, new Date().toISOString());
    await controller.onTurnAfter(
      { agent: makeHookAgent(b), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(a.sentMessages).toHaveLength(0);

    // Break cycle, test depth > maxParentDepth (2)
    a.labels = {};
    const c = host.addAgent(makeFakeAgent("c", { labels: { [PARENT_AGENT_ID_LABEL]: "b" } }));
    const d = host.addAgent(makeFakeAgent("d", { labels: { [PARENT_AGENT_ID_LABEL]: "c" } }));
    const depthController = new BeaconController({
      getSettings: () => ({ ...DEFAULT_BEACON_SETTINGS, maxParentDepth: 2 }),
      logger: { info: () => {}, warn: () => {}, error: () => {} },
    });
    await depthController.onTurnBefore({ agent: makeHookAgent(d), turnId: "t1" });
    addAssistantTurn(d, "t1", "DEEP", undefined, new Date().toISOString());
    await depthController.onTurnAfter(
      { agent: makeHookAgent(d), turnId: "t1", outcome: { kind: "completed" } },
      makeContext(paseo),
    );
    await vi.advanceTimersByTimeAsync(2600);
    expect(c.sentMessages).toHaveLength(0);

    controller.dispose();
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
});
