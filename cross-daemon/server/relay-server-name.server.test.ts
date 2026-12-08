import { describe, expect, it } from "vitest";
import {
  assignRelayServerNames,
  relayServerName,
  relayTargetKeyDigest,
  TOOL_NAME_RULES,
  toolNameViolations,
  toolNameWarning,
} from "./relay-server-name.server";
import { remoteTargetKey } from "./remote-target-manifests.server";
import { targetProxyFileName } from "./tool-proxy.server";

// A target shaped like a real deployment: a 16-character peer id and 16 real-length tool names.
const TO_PEER = "peer-7Hq2mZp9aBc";
const TO_TOOLS = [
  "manage_project_config", "manage_plan_documents", "manage_dependencies", "query_dependencies", "get_blocked_items",
  "create_work_tree", "get_next_status", "get_next_item", "complete_tree", "manage_items", "manage_notes", "advance_item",
  "query_items", "query_notes", "get_context", "claim_item",
];
const AGY_NAME = /^[a-zA-Z0-9_-]{1,64}$/;
const NAME_CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-";

function randomName(length: number, seed: number): string {
  let value = seed;
  let out = "";
  for (let index = 0; index < length; index += 1) {
    value = (value * 1103515245 + 12345) % 2147483648;
    out += NAME_CHARS[value % NAME_CHARS.length];
  }
  return out;
}

describe("relayServerName", () => {
  it("names a realistic peer and target relay-work-item-tr-f1de8c51", () => {
    const key = remoteTargetKey(TO_PEER, "work-item-tracker");
    expect(relayServerName(key, "work-item-tracker")).toBe("relay-work-item-tr-f1de8c51");
  });

  it("uses the start of the digest that names the target's proxy file", () => {
    for (const [peer, target] of [[TO_PEER, "work-item-tracker"], ["tower", "example-target"], ["a.b", "c.d"]]) {
      const key = remoteTargetKey(peer, target);
      const hash = relayServerName(key, target).split("-").at(-1);
      expect(targetProxyFileName(key)).toBe(`target-proxy-${relayTargetKeyDigest(key).slice(0, 32)}.cjs`);
      expect(targetProxyFileName(key).startsWith(`target-proxy-${hash}`)).toBe(true);
    }
  });

  it("stays within 27 agy-legal characters for the longest selectors", () => {
    for (let seed = 1; seed <= 50; seed += 1) {
      const peer = randomName(256, seed);
      const target = randomName(128, seed + 1000);
      const name = relayServerName(remoteTargetKey(peer, target), target);
      expect(name.length).toBeLessThanOrEqual(27);
      expect(name).toMatch(AGY_NAME);
      expect(name).toMatch(/^relay-[A-Za-z0-9_-]*[A-Za-z0-9]-[0-9a-f]{8}$|^relay-[0-9a-f]{8}$/);
    }
  });

  it("sanitizes the slug, trims its trailing separators and handles an empty slug", () => {
    const hash = (key: string) => relayTargetKeyDigest(key).slice(0, 8);
    const dotted = remoteTargetKey("tower", "a.b.c");
    expect(relayServerName(dotted, "a.b.c")).toBe(`relay-a_b_c-${hash(dotted)}`);
    const trailing = remoteTargetKey("tower", "task-orches-_x");
    expect(relayServerName(trailing, "task-orches-_x")).toBe(`relay-task-orches-${hash(trailing)}`);
    const empty = remoteTargetKey("tower", "...");
    expect(relayServerName(empty, "...")).toBe(`relay-${hash(empty)}`);
  });

  it("is deterministic and tells peers apart for the same target", () => {
    const one = remoteTargetKey("peer-7Hq2mZp9aBc", "work-item-tracker");
    const two = remoteTargetKey("peer-K3s84nQ9zvf", "work-item-tracker");
    expect(relayServerName(one, "work-item-tracker")).toBe(relayServerName(one, "work-item-tracker"));
    expect(relayServerName(one, "work-item-tracker")).not.toBe(relayServerName(two, "work-item-tracker"));
  });
});

describe("assignRelayServerNames", () => {
  const entries = [
    { key: remoteTargetKey(TO_PEER, "work-item-tracker"), target: "work-item-tracker" },
    { key: remoteTargetKey("peer-K3s84nQ9zvf", "work-item-tracker"), target: "work-item-tracker" },
  ];

  it("gives distinct pairs their short names", () => {
    const { names, skipped } = assignRelayServerNames(entries);
    expect(names.get(entries[0].key)).toBe("relay-work-item-tr-f1de8c51");
    expect(names.get(entries[1].key)).toMatch(/^relay-work-item-tr-[0-9a-f]{8}$/);
    expect(skipped).toEqual([]);
  });

  it("gives a colliding pair the 16-character hash", () => {
    // Same first 8 hex digits, different after.
    const digest = (key: string) => (key === entries[0].key ? "aaaaaaaa11111111" : "aaaaaaaa22222222").padEnd(64, "0");
    const { names, skipped } = assignRelayServerNames(entries, digest);
    expect(names.get(entries[0].key)).toBe("relay-work-item-tr-aaaaaaaa11111111");
    expect(names.get(entries[1].key)).toBe("relay-work-item-tr-aaaaaaaa22222222");
    expect([...names.values()].every((name) => name.length <= 35 && AGY_NAME.test(name))).toBe(true);
    expect(skipped).toEqual([]);
  });

  it("keeps the first and skips the rest when the 16-character hash still collides", () => {
    const third = { key: remoteTargetKey("tower", "other"), target: "other" };
    const digest = (key: string) => (key === third.key ? "b".repeat(64) : "c".repeat(64));
    const { names, skipped } = assignRelayServerNames([...entries, third], digest);
    expect(names.get(entries[0].key)).toBe(`relay-work-item-tr-${"c".repeat(16)}`);
    expect(names.has(entries[1].key)).toBe(false);
    expect(names.get(third.key)).toBe(`relay-other-${"b".repeat(8)}`);
    expect(skipped).toEqual([{ entry: entries[1], serverName: `relay-work-item-tr-${"c".repeat(16)}` }]);
  });
});

describe("tool-name budgets", () => {
  const server = "relay-work-item-tr-f1de8c51";

  it("fits every tool of a realistic target for every provider", () => {
    for (const base of Object.keys(TOOL_NAME_RULES)) {
      expect(toolNameViolations(base, server, TO_TOOLS)).toEqual([]);
    }
    expect(Object.keys(TOOL_NAME_RULES).sort()).toEqual(["acp", "antigravity", "claude", "codex", "opencode"]);
  });

  it("reports the tools that today's base64 server name pushes over the antigravity limit", () => {
    const oldName = `relay-${remoteTargetKey(TO_PEER, "work-item-tracker")}`;
    expect(oldName).toHaveLength(60);
    expect(toolNameViolations("antigravity", oldName, TO_TOOLS)).toHaveLength(16);
    expect(toolNameViolations("claude", oldName, TO_TOOLS)).toEqual([]);
  });

  it("applies each provider's prefix, separator, limit and charset", () => {
    const tool66 = "x".repeat(33);
    expect(toolNameViolations("antigravity", server, [tool66])).toEqual([
      { tool: tool66, composed: `mcp_${server}_${tool66}`, length: 65, limit: 64 },
    ]);
    expect(toolNameViolations("antigravity", server, ["x".repeat(32)])).toEqual([]);
    expect(toolNameViolations("opencode", server, [tool66])).toHaveLength(1);
    expect(toolNameViolations("acp", server, [tool66])).toHaveLength(1);
    expect(toolNameViolations("claude", server, [tool66])).toEqual([]);
    expect(toolNameViolations("antigravity", server, ["get.item"])).toEqual([
      { tool: "get.item", composed: `mcp_${server}_get.item`, length: 40, limit: 64 },
    ]);
    expect(toolNameViolations("claude", server, ["get.item"])).toEqual([]);
    const tool100 = "y".repeat(100);
    for (const base of ["claude", "codex"]) {
      expect(toolNameViolations(base, server, [tool100])).toEqual([
        { tool: tool100, composed: `mcp__${server}__${tool100}`, length: 134, limit: 128 },
      ]);
      expect(toolNameViolations(base, server, ["y".repeat(94)])).toEqual([]);
    }
    expect(toolNameViolations("unknown", server, [tool100])).toEqual([]);
  });

  it("writes one warning naming target, server, count, provider, limit and each tool's length", () => {
    const tools = ["x".repeat(33), "z".repeat(40)];
    const message = toolNameWarning("antigravity", "antigravity", "work-item-tracker", server, toolNameViolations("antigravity", server, tools));
    expect(message).toBe(`cross-daemon: remote target work-item-tracker server ${server}: 2 tool(s) exceed antigravity tool-name limit 64 or characters [A-Za-z0-9_-] and will not be visible: ${"x".repeat(33)}=65, ${"z".repeat(40)}=72`);
    expect(toolNameWarning("claude", "claude", "work-item-tracker", server, [])).toBeUndefined();
  });
});
