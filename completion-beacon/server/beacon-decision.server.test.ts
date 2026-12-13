import { describe, expect, it } from "vitest";
import { MAX_OUTCOME_DETAIL_CHARS } from "../shared/beacon.shared";
import {
  buildBeaconMessageId,
  computeCoverageCutoffs,
  evaluateSubscriptionGate,
  extractLastAssistantMessage,
  findParentQueueCoverage,
  findParentTimelineCoverage,
  formatBeaconBody,
  hasNonBeaconParentActivitySince,
  hasParentQueueCoverage,
  hasParentTimelineCoverage,
  hasTrailingSendToParent,
  isBeaconMessageItem,
  isSendAgentPromptToolName,
  isTurnTriggeredByBeacon,
  selectChildTurnEntries,
  type QueueItemLike,
  type TimelineEntryLike,
} from "./beacon-decision.server";

describe("isSendAgentPromptToolName", () => {
  it("matches Paseo send_agent_prompt variants across providers", () => {
    expect(isSendAgentPromptToolName("send_agent_prompt")).toBe(true);
    expect(isSendAgentPromptToolName("paseo_send_agent_prompt")).toBe(true);
    expect(isSendAgentPromptToolName("mcp_paseo_send_agent_prompt")).toBe(true);
    expect(isSendAgentPromptToolName("mcp__paseo__send_agent_prompt")).toBe(true);
    expect(isSendAgentPromptToolName("paseo.send_agent_prompt")).toBe(true);
    expect(isSendAgentPromptToolName("mcp__cross-daemon__send_agent_prompt")).toBe(true);
  });

  it("rejects unrelated tools", () => {
    expect(isSendAgentPromptToolName("Bash")).toBe(false);
    expect(isSendAgentPromptToolName("send_message")).toBe(false);
  });
});

describe("hasTrailingSendToParent", () => {
  const parentId = "parent-1";

  it("detects a trailing completed send_agent_prompt to parent", () => {
    const entries: TimelineEntryLike[] = [
      {
        timestamp: "2026-12-12T17:00:01.000Z",
        item: {
          type: "tool_call",
          callId: "c1",
          name: "Read",
          status: "completed",
          error: null,
          detail: { type: "read", filePath: "/a.ts" },
        },
      },
      {
        timestamp: "2026-12-12T17:00:02.000Z",
        item: {
          type: "tool_call",
          callId: "c2",
          name: "mcp__paseo__send_agent_prompt",
          status: "completed",
          error: null,
          detail: { type: "unknown", input: { agentId: parentId, prompt: "done" }, output: {} },
        },
      },
    ];
    expect(hasTrailingSendToParent(entries, parentId)).toEqual({
      hasTrailingSend: true,
      lastSendTimestampMs: Date.parse("2026-12-12T17:00:02.000Z"),
      lastNonSendToolTimestampMs: Date.parse("2026-12-12T17:00:01.000Z"),
    });
  });

  it("clears trailing send when a non-send tool runs afterwards", () => {
    const entries: TimelineEntryLike[] = [
      {
        timestamp: "2026-12-12T17:00:01.000Z",
        item: {
          type: "tool_call",
          callId: "c1",
          name: "mcp__paseo__send_agent_prompt",
          status: "completed",
          error: null,
          detail: { type: "unknown", input: { agentId: parentId, prompt: "interim" }, output: {} },
        },
      },
      {
        timestamp: "2026-12-12T17:00:03.000Z",
        item: {
          type: "tool_call",
          callId: "c2",
          name: "Bash",
          status: "completed",
          error: null,
          detail: { type: "shell", command: "npm test" },
        },
      },
    ];
    expect(hasTrailingSendToParent(entries, parentId)).toEqual({
      hasTrailingSend: false,
      lastSendTimestampMs: Date.parse("2026-12-12T17:00:01.000Z"),
      lastNonSendToolTimestampMs: Date.parse("2026-12-12T17:00:03.000Z"),
    });
  });

  it("ignores send_agent_prompt targeting another agent or failed calls", () => {
    const entries: TimelineEntryLike[] = [
      {
        timestamp: "2026-12-12T17:00:01.000Z",
        item: {
          type: "tool_call",
          callId: "c1",
          name: "send_agent_prompt",
          status: "completed",
          error: null,
          detail: { type: "unknown", input: { agentId: "other-agent", prompt: "hi" }, output: {} },
        },
      },
      {
        timestamp: "2026-12-12T17:00:02.000Z",
        item: {
          type: "tool_call",
          callId: "c2",
          name: "send_agent_prompt",
          status: "failed",
          error: "boom",
          detail: { type: "unknown", input: { agentId: parentId, prompt: "hi" }, output: null },
        },
      },
    ];
    expect(hasTrailingSendToParent(entries, parentId).hasTrailingSend).toBe(false);
  });
});

describe("isTurnTriggeredByBeacon", () => {
  it("returns true when leading delivery items are all completion beacons", () => {
    const entries: TimelineEntryLike[] = [
      {
        timestamp: "2026-12-12T17:00:00.000Z",
        item: {
          type: "tool_call",
          callId: "paseo-agent-message:completion-beacon:child-1:turn-1",
          name: "agent_message",
          status: "completed",
          error: null,
          agentMessage: {
            event: "message",
            sender: { id: "child-1" },
            text: "[completion-beacon] Agent child-1 finished.",
          },
          detail: {
            type: "plain_text",
            text: "[completion-beacon] Agent child-1 finished.",
            icon: "bot",
          },
        },
      },
      {
        timestamp: "2026-12-12T17:00:01.000Z",
        item: { type: "assistant_message", text: "Acknowledged." },
      },
    ];
    expect(isBeaconMessageItem(entries[0]!.item)).toBe(true);
    expect(isTurnTriggeredByBeacon(entries)).toBe(true);
  });

  it("returns false when a human prompt coalesces with a beacon", () => {
    const entries: TimelineEntryLike[] = [
      {
        timestamp: "2026-12-12T17:00:00.000Z",
        item: { type: "user_message", text: "Check status too." },
      },
      {
        timestamp: "2026-12-12T17:00:00.000Z",
        item: {
          type: "tool_call",
          callId: "paseo-agent-message:completion-beacon:child-1:turn-1",
          name: "agent_message",
          status: "completed",
          error: null,
          detail: { type: "plain_text", text: "[completion-beacon] done", icon: "bot" },
        },
      },
    ];
    expect(isTurnTriggeredByBeacon(entries)).toBe(false);
  });
});

describe("coverage dedupe helpers", () => {
  const childId = "child-uuid-123";
  const turnEndMs = Date.parse("2026-12-12T17:05:00.000Z");

  it("detects daemon finish notification in parent queue and ignores permission-required", () => {
    const { notificationCutoffMs, messageCutoffMs } = computeCoverageCutoffs({
      turnEndMs,
      effectiveTurnStartMs: turnEndMs - 5000,
      lastNonSendToolTimestampMs: null,
    });

    const permissionOnly: QueueItemLike[] = [
      {
        id: "q1",
        enqueuedAt: "2026-12-12T17:05:00.100Z",
        held: false,
        sender: { kind: "agent_notification", agentId: childId, event: "permission-required" },
      },
    ];
    expect(
      hasParentQueueCoverage(permissionOnly, childId, notificationCutoffMs, messageCutoffMs),
    ).toBe(false);

    const finished: QueueItemLike[] = [
      {
        id: "q2",
        enqueuedAt: "2026-12-12T17:05:00.200Z",
        held: false,
        sender: { kind: "agent_notification", agentId: childId, event: "finished" },
      },
    ];
    expect(hasParentQueueCoverage(finished, childId, notificationCutoffMs, messageCutoffMs)).toBe(
      true,
    );
  });

  it("matches daemon agent_finished on parent timeline even when child has a custom title", () => {
    const { notificationCutoffMs, messageCutoffMs } = computeCoverageCutoffs({
      turnEndMs,
      effectiveTurnStartMs: turnEndMs - 5000,
      lastNonSendToolTimestampMs: null,
    });

    const timeline: TimelineEntryLike[] = [
      {
        timestamp: "2026-12-12T17:05:00.250Z",
        item: {
          type: "tool_call",
          callId: "paseo-agent-message:msg-1",
          name: "agent_finished",
          status: "completed",
          error: null,
          detail: {
            type: "plain_text",
            label: "Worker Title",
            text: `Agent ${childId} (Worker Title) finished.\n\n<agent-response>\nOK\n</agent-response>`,
            icon: "bot",
          },
        },
      },
    ];

    expect(
      hasParentTimelineCoverage(timeline, childId, "turn-2", notificationCutoffMs, messageCutoffMs),
    ).toBe(true);
    expect(
      hasParentTimelineCoverage(
        timeline,
        "other-child",
        "turn-2",
        notificationCutoffMs,
        messageCutoffMs,
      ),
    ).toBe(false);
  });

  it("ignores stale prior-turn notifications and detects non-beacon parent activity", () => {
    const { notificationCutoffMs, messageCutoffMs } = computeCoverageCutoffs({
      turnEndMs,
      effectiveTurnStartMs: turnEndMs - 1000,
      lastNonSendToolTimestampMs: null,
    });

    const stale: TimelineEntryLike[] = [
      {
        timestamp: "2026-12-12T17:04:50.000Z",
        item: {
          type: "tool_call",
          callId: "paseo-agent-message:old-1",
          name: "agent_finished",
          status: "completed",
          error: null,
          detail: {
            type: "plain_text",
            label: childId,
            text: `Agent ${childId} finished.`,
            icon: "bot",
          },
        },
      },
    ];

    expect(
      hasParentTimelineCoverage(stale, childId, "turn-2", notificationCutoffMs, messageCutoffMs),
    ).toBe(false);

    expect(
      hasNonBeaconParentActivitySince(
        [
          {
            timestamp: "2026-12-12T17:05:05.000Z",
            item: { type: "user_message", text: "Thanks, proceed" },
          },
        ],
        turnEndMs,
      ),
    ).toBe(true);
  });

  it("ignores already-consumed daemon notice callIds on subsequent turns", () => {
    const timeline: TimelineEntryLike[] = [
      {
        timestamp: "2026-12-12T17:05:00.250Z",
        item: {
          type: "tool_call",
          callId: "paseo-agent-message:native-t1",
          name: "agent_finished",
          status: "completed",
          error: null,
          detail: {
            type: "plain_text",
            label: childId,
            text: `Agent ${childId} finished.`,
            icon: "bot",
          },
        },
      },
    ];
    const first = findParentTimelineCoverage(
      timeline,
      childId,
      "turn-1",
      turnEndMs - 2000,
      turnEndMs - 2000,
    );
    expect(first).toEqual({
      covered: true,
      callId: "paseo-agent-message:native-t1",
      kind: "daemon_notification",
    });

    const second = findParentTimelineCoverage(
      timeline,
      childId,
      "turn-2",
      turnEndMs - 2000,
      turnEndMs - 2000,
      new Set([first.callId!]),
    );
    expect(second).toEqual({ covered: false });
  });

  it("distinguishes daemon_notification from plain agent_message and self_beacon in queue and timeline coverage", () => {
    const { notificationCutoffMs, messageCutoffMs } = computeCoverageCutoffs({
      turnEndMs,
      effectiveTurnStartMs: turnEndMs - 5000,
      lastNonSendToolTimestampMs: null,
    });

    expect(
      findParentQueueCoverage(
        [
          {
            id: "q-msg",
            enqueuedAt: "2026-12-12T17:05:00.100Z",
            held: false,
            sender: { kind: "agent_message", agentId: childId },
          },
        ],
        childId,
        notificationCutoffMs,
        messageCutoffMs,
      ),
    ).toEqual({ covered: true, kind: "agent_message" });

    expect(
      findParentQueueCoverage(
        [
          {
            id: "q-notif",
            enqueuedAt: "2026-12-12T17:05:00.100Z",
            held: false,
            sender: { kind: "agent_notification", agentId: childId, event: "finished" },
          },
        ],
        childId,
        notificationCutoffMs,
        messageCutoffMs,
      ),
    ).toEqual({ covered: true, kind: "daemon_notification" });

    expect(
      findParentTimelineCoverage(
        [
          {
            timestamp: "2026-12-12T17:05:00.100Z",
            item: {
              type: "tool_call",
              callId: "paseo-agent-message:plain-1",
              name: "agent_message",
              status: "completed",
              error: null,
              agentMessage: { event: "message", sender: { id: childId }, text: "hi" },
              detail: { type: "plain_text", text: "hi", icon: "bot" },
            },
          },
        ],
        childId,
        "turn-1",
        notificationCutoffMs,
        messageCutoffMs,
      ),
    ).toEqual({
      covered: true,
      callId: "paseo-agent-message:plain-1",
      kind: "agent_message",
    });

    expect(
      findParentTimelineCoverage(
        [
          {
            timestamp: "2026-12-12T17:05:00.100Z",
            item: {
              type: "tool_call",
              callId: "paseo-agent-message:notif-1",
              name: "agent_message",
              status: "completed",
              error: null,
              agentMessage: { event: "finished", sender: { id: childId }, text: "done" },
              detail: { type: "plain_text", text: "done", icon: "bot" },
            },
          },
        ],
        childId,
        "turn-1",
        notificationCutoffMs,
        messageCutoffMs,
      ),
    ).toEqual({
      covered: true,
      callId: "paseo-agent-message:notif-1",
      kind: "daemon_notification",
    });

    expect(
      findParentTimelineCoverage(
        [
          {
            timestamp: "2026-12-12T17:05:00.100Z",
            item: {
              type: "tool_call",
              callId: `paseo-agent-message:completion-beacon:${childId}:turn-1`,
              name: "agent_message",
              status: "completed",
              error: null,
              detail: { type: "plain_text", text: "[completion-beacon] done", icon: "bot" },
            },
          },
        ],
        childId,
        "turn-1",
        notificationCutoffMs,
        messageCutoffMs,
      ),
    ).toEqual({ covered: true, kind: "self_beacon" });
  });
});

describe("evaluateSubscriptionGate", () => {
  it("enforces fail-closed default, label overrides, label-only mode, and remote observeOnly", () => {
    expect(
      evaluateSubscriptionGate({
        subscriptionGate: "subscribed",
        labelValue: "off",
        isLatched: true,
        isRemoteParent: false,
        remoteParentDelivery: true,
      }),
    ).toEqual({ allowed: false, reason: "label-off" });

    expect(
      evaluateSubscriptionGate({
        subscriptionGate: "label-only",
        labelValue: "on",
        isLatched: false,
        isRemoteParent: false,
        remoteParentDelivery: true,
      }),
    ).toEqual({ allowed: true, observeOnly: false, reason: "label-on" });

    expect(
      evaluateSubscriptionGate({
        subscriptionGate: "label-only",
        labelValue: undefined,
        isLatched: true,
        isRemoteParent: false,
        remoteParentDelivery: true,
      }),
    ).toEqual({ allowed: false, reason: "label-only-unopted" });

    expect(
      evaluateSubscriptionGate({
        subscriptionGate: "subscribed",
        labelValue: undefined,
        isLatched: false,
        isRemoteParent: false,
        remoteParentDelivery: true,
      }),
    ).toEqual({ allowed: false, reason: "not-subscribed" });

    expect(
      evaluateSubscriptionGate({
        subscriptionGate: "subscribed",
        labelValue: undefined,
        isLatched: true,
        isRemoteParent: false,
        remoteParentDelivery: true,
      }),
    ).toEqual({ allowed: true, observeOnly: false, reason: "latched" });

    expect(
      evaluateSubscriptionGate({
        subscriptionGate: "subscribed",
        labelValue: undefined,
        isLatched: false,
        isRemoteParent: true,
        remoteParentDelivery: true,
      }),
    ).toEqual({ allowed: true, observeOnly: true, reason: "remote-observe-only" });

    expect(
      evaluateSubscriptionGate({
        subscriptionGate: "subscribed",
        labelValue: undefined,
        isLatched: false,
        isRemoteParent: true,
        remoteParentDelivery: false,
      }),
    ).toEqual({ allowed: false, reason: "not-subscribed" });
  });
});

describe("turn selection, extraction, and formatting", () => {
  it("detects when a newer turn superseded the settled turn", () => {
    const selection = selectChildTurnEntries(
      [
        {
          turnId: "turn-2",
          timestamp: "2026-12-12T17:00:05.000Z",
          item: { type: "assistant_message", text: "New turn" },
        },
      ],
      "turn-1",
      null,
    );
    expect(selection.supersededByNewerTurn).toBe(true);
    expect(selection.entries).toHaveLength(0);
  });

  it("extracts and truncates last assistant message and formats body", () => {
    const msg = extractLastAssistantMessage(
      [
        {
          timestamp: "2026-12-12T17:00:01.000Z",
          item: { type: "assistant_message", text: "  first  " },
        },
        {
          timestamp: "2026-12-12T17:00:02.000Z",
          item: { type: "assistant_message", text: "abcdef" },
        },
        {
          timestamp: "2026-12-12T17:00:03.000Z",
          item: { type: "assistant_message", text: "   " },
        },
      ],
      4,
    );
    expect(msg).toBe("abcd\n[truncated 2 chars; use get_agent_activity for the full response]");

    const body = formatBeaconBody({
      childId: "c1",
      childTitle: "Worker",
      outcome: { kind: "failed", error: { message: "boom", code: "E_FAIL" } },
      turnId: "t1",
      lastAssistantMessage: msg,
    });
    expect(body).toMatch(/^\[completion-beacon\] Agent c1 \(Worker\) errored/);
    expect(body).toContain("Error: boom (E_FAIL)");
    expect(body).toContain("<agent-response>");
    expect(buildBeaconMessageId("c1", "t1", 123)).toBe("completion-beacon:c1:t1");
    expect(buildBeaconMessageId("c1", null, 123)).toBe("completion-beacon:c1:123");

    const huge = "x".repeat(MAX_OUTCOME_DETAIL_CHARS + 250);
    const boundedFailed = formatBeaconBody({
      childId: "c1",
      childTitle: null,
      outcome: { kind: "failed", error: { message: huge } },
      turnId: "t2",
      lastAssistantMessage: null,
    });
    expect(boundedFailed).toContain("... [truncated 250 chars]");
    expect(boundedFailed.length).toBeLessThan(MAX_OUTCOME_DETAIL_CHARS + 200);

    const boundedCanceled = formatBeaconBody({
      childId: "c1",
      childTitle: null,
      outcome: { kind: "canceled", reason: huge },
      turnId: "t3",
      lastAssistantMessage: null,
    });
    expect(boundedCanceled).toContain("... [truncated 250 chars]");
    expect(boundedCanceled.length).toBeLessThan(MAX_OUTCOME_DETAIL_CHARS + 200);
  });
});
