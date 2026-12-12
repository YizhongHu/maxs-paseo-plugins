import { describe, expect, it, vi } from "vitest";
import { PARENT_AGENT_ID_LABEL } from "../shared/beacon.shared";
import { checkAncestorChain, PairGuardTracker } from "./beacon-guards.server";

describe("checkAncestorChain", () => {
  it("blocks self-parenting immediately without fetching ancestors", async () => {
    const fetchAgent = vi.fn(async () => null);
    const result = await checkAncestorChain({
      childId: "a",
      parent: { id: "a", labels: {} },
      maxParentDepth: 8,
      fetchAgent,
    });
    expect(result).toEqual({ allowed: false, reason: "cycle" });
    expect(fetchAgent).not.toHaveBeenCalled();
  });

  it("detects ancestor cycles via visited set before hitting maxParentDepth", async () => {
    const fetchAgent = vi.fn(async (id: string) => {
      if (id === "gp") {
        return { id: "gp", labels: { [PARENT_AGENT_ID_LABEL]: "p" }, serverId: null };
      }
      return null;
    });
    const result = await checkAncestorChain({
      childId: "c",
      parent: { id: "p", labels: { [PARENT_AGENT_ID_LABEL]: "gp" } },
      maxParentDepth: 8,
      fetchAgent,
    });
    expect(result).toEqual({ allowed: false, reason: "cycle" });
    expect(fetchAgent).toHaveBeenCalledTimes(1);
  });

  it("rejects non-cyclic ancestor chains deeper than maxParentDepth", async () => {
    const nodes: Record<string, { id: string; labels: Record<string, string> }> = {
      gp: { id: "gp", labels: { [PARENT_AGENT_ID_LABEL]: "ggp" } },
      ggp: { id: "ggp", labels: {} },
    };
    const result = await checkAncestorChain({
      childId: "c",
      parent: { id: "p", labels: { [PARENT_AGENT_ID_LABEL]: "gp" } },
      maxParentDepth: 2,
      fetchAgent: async (id) => nodes[id] ?? null,
    });
    expect(result).toEqual({ allowed: false, reason: "max-depth" });
  });
});

describe("PairGuardTracker", () => {
  it("enforces cooldown, consecutive cap, reset on parent activity, and dropAgent", () => {
    const tracker = new PairGuardTracker(2);
    expect(
      tracker.canSend({
        parentKey: "p1",
        childId: "c1",
        nowMs: 1000,
        pairCooldownMs: 5000,
        parentTimelineEntries: [],
      }),
    ).toEqual({ allowed: true });

    tracker.recordSent("p1", "c1", 1000);
    expect(
      tracker.canSend({
        parentKey: "p1",
        childId: "c1",
        nowMs: 3000,
        pairCooldownMs: 5000,
        parentTimelineEntries: [],
      }),
    ).toEqual({ allowed: false, reason: "cooldown" });

    tracker.recordSent("p1", "c1", 7000);
    expect(
      tracker.canSend({
        parentKey: "p1",
        childId: "c1",
        nowMs: 13000,
        pairCooldownMs: 5000,
        parentTimelineEntries: [],
      }),
    ).toEqual({ allowed: false, reason: "consecutive-cap" });

    expect(
      tracker.canSend({
        parentKey: "p1",
        childId: "c1",
        nowMs: 13000,
        pairCooldownMs: 5000,
        parentTimelineEntries: [],
        parentLastUserMessageAt: new Date(8000).toISOString(),
      }),
    ).toEqual({ allowed: true });

    tracker.dropAgent("p1");
    expect(
      tracker.canSend({
        parentKey: "p1",
        childId: "c1",
        nowMs: 13000,
        pairCooldownMs: 5000,
        parentTimelineEntries: [],
      }),
    ).toEqual({ allowed: true });
  });
});
