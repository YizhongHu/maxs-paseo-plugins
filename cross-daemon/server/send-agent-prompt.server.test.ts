
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Peer } from "../shared/cross-daemon.shared";
import { createAgentLifecycle } from "./agent-lifecycle.server";
import { createMessageQueue } from "./message-queue.server";
import { createMessenger } from "./messenger.server";
import type { PaseoCli } from "./paseo-cli.server";
import { createStartedAgents } from "./started-agents.server";
import { makeTempDir } from "./temp-dir.test-support";
import { createTools } from "./tools.server";
import { createWatchList } from "./watch-list.server";

const mac: Peer = { serverId: "srv_mac", name: "mac", link: "https://app.paseo.sh/#offer=bWFj" };
const self = { name: "tower", serverId: "srv_tower" };

// A fake remote daemon: agents with a status, and a record of the prompts `paseo send` delivered.
function fakeRemote(statuses: Record<string, string | Error>) {
  const delivered: { agentId: string; text: string; behavior?: string; sourceAgentId?: string | null; args: string[] }[] = [];
  let sendResponses: Record<string, string | Error> = {};
  let nextSendError: Error | null = null;
  const cli: PaseoCli = {
    async run(_link, args, options) {
      const [command, agentId] = args;
      const status = statuses[agentId];
      if (status instanceof Error) throw status;
      if (status === undefined) throw new Error(`Agent not found: ${agentId}`);
      if (command === "inspect") return JSON.stringify({ Id: agentId, Status: status, UpdatedAt: "2020-01-01T00:00:00.000Z" });
      if (command === "send") {
        if (nextSendError) {
          const err = nextSendError;
          nextSendError = null;
          throw err;
        }
        const behaviorIdx = args.indexOf("--behavior");
        const behavior = behaviorIdx >= 0 ? args[behaviorIdx + 1] : undefined;
        const custom = sendResponses[agentId];
        if (custom instanceof Error) throw custom;
        delivered.push({ agentId, text: options?.promptText ?? "", behavior, sourceAgentId: options?.sourceAgentId, args: [...args] });
        statuses[agentId] = "running";
        return custom ?? "{}";
      }
      throw new Error(`unexpected command ${command}`);
    },
    async runLocal() {
      throw new Error("no local calls expected");
    },
  };
  return {
    cli,
    delivered,
    statuses,
    setSendResponse: (agentId: string, response: string | Error) => {
      sendResponses[agentId] = response;
    },
    failNextSend: (err: Error) => {
      nextSendError = err;
    },
  };
}

function setup(statuses: Record<string, string | Error>) {
  const remote = fakeRemote(statuses);
  const dir = makeTempDir("cd-queue-");
  const queue = createMessageQueue(dir);
  const watches = createWatchList(dir);
  const messenger = createMessenger({ queue, watches, readPeers: () => [mac], cli: remote.cli });
  const tools = createTools({
    readPeers: () => [mac],
    cli: remote.cli,
    messenger,
    lifecycle: createAgentLifecycle({ cli: remote.cli, watches, startedAgents: createStartedAgents(dir) }),
    ownDaemon: async () => self,
  });
  const send = (
    agentId: string,
    prompt: string,
    extra: { activeTurnBehavior?: string; notifyOnFinish?: boolean } = {},
    callerAgentId: string | null = "caller-1",
  ) =>
    tools.call(
      "send_agent_prompt",
      { daemon: "mac", agentId, prompt, activeTurnBehavior: "queue", notifyOnFinish: false, ...extra },
      { callerAgentId },
    );
  const deliver = () => messenger.runRound();
  return { ...remote, queue, watches, tools, send, deliver };
}

afterEach(() => vi.restoreAllMocks());

describe("send_agent_prompt", () => {
  it("sends at once to an idle agent, saying who sent it and how to reply", async () => {
    const { send, delivered } = setup({ a1: "idle" });
    const result = await send("a1", "Please rebase onto main.");
    expect(result).toEqual({ text: "Sent to agent a1 on mac." });
    expect(delivered).toHaveLength(1);
    expect(delivered[0].text).toContain('from agent caller-1 on daemon "tower" (srv_tower)');
    expect(delivered[0].text).toContain("Please rebase onto main.");
    expect(delivered[0].text).toContain('daemon "srv_tower" and agentId "caller-1"');
  });

  it("queues for a working agent, and tells the sender it is working and the message is queued", async () => {
    const { send, delivered, queue } = setup({ a1: "running" });
    const result = await send("a1", "Please rebase onto main.");
    expect(result).toEqual({
      text: "Agent a1 on mac is working. Your message is queued and will be delivered when it is idle.",
    });
    expect(delivered).toEqual([]);
    expect(queue.list()).toHaveLength(1);
  });

  it("treats a starting agent as working", async () => {
    const { send, delivered } = setup({ a1: "initializing" });
    await send("a1", "hello");
    expect(delivered).toEqual([]);
  });

  it("queues behind earlier messages to the same agent even once it is idle, keeping their order", async () => {
    const { send, queue, statuses } = setup({ a1: "running" });
    await send("a1", "first");
    statuses.a1 = "idle";
    const result = await send("a1", "second");
    expect(result.text).toContain("queued");
    expect(queue.list().map((message) => message.text.includes("first"))).toEqual([true, false]);
  });

  it("reports an agent that does not exist instead of queueing for it", async () => {
    const { send, queue } = setup({});
    const result = await send("nope", "hello");
    expect(result).toEqual({ text: "paseo on mac failed: Agent not found: nope", isError: true });
    expect(queue.list()).toEqual([]);
  });
});

describe("queued message delivery", () => {
  it("delivers a queued message once the agent is idle", async () => {
    const { send, deliver, delivered, statuses, queue } = setup({ a1: "running" });
    await send("a1", "Please rebase onto main.");
    statuses.a1 = "idle";
    await deliver();
    expect(delivered.map((message) => message.text.includes("Please rebase onto main."))).toEqual([true]);
    expect(queue.list()).toEqual([]);
  });

  it("keeps the message while the agent is still working", async () => {
    const { send, deliver, delivered, queue } = setup({ a1: "running" });
    await send("a1", "hello");
    await deliver();
    expect(delivered).toEqual([]);
    expect(queue.list()).toHaveLength(1);
  });

  it("delivers one message per agent at a time, so the second waits for the first to be handled", async () => {
    const { send, deliver, delivered, statuses, queue } = setup({ a1: "running" });
    await send("a1", "first");
    await send("a1", "second");
    statuses.a1 = "idle";
    await deliver();
    expect(delivered).toHaveLength(1);
    expect(queue.list()).toHaveLength(1);
  });

  it("keeps the message and retries later when the daemon cannot be reached", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { send, deliver, statuses, queue } = setup({ a1: "running" });
    await send("a1", "hello");
    statuses.a1 = new Error("relay connection timed out");
    await deliver();
    expect(queue.list()).toHaveLength(1);
  });

  it("drops the message when the agent no longer exists", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { send, deliver, statuses, queue } = setup({ a1: "running" });
    await send("a1", "hello");
    delete statuses.a1;
    await deliver();
    expect(queue.list().filter((message) => message.agentId === "a1")).toEqual([]);
  });

  it("drops the message when the CLI reports the agent is gone in its own words", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { send, deliver, statuses, queue } = setup({ a1: "running" });
    await send("a1", "hello");
    statuses.a1 = new Error("Error: No agent found matching: a1\nUse `paseo ls` to list available agents");
    await deliver();
    expect(queue.list().filter((message) => message.agentId === "a1")).toEqual([]);
  });

  it("keeps queued messages across a plugin restart", async () => {
    const dir = makeTempDir("cd-queue-");
    createMessageQueue(dir).add({ peerServerId: "srv_mac", agentId: "a1", text: "hello", callerAgentId: null }, new Date());
    expect(createMessageQueue(dir).list()).toHaveLength(1);
  });
});

describe("three-tier activeTurnBehavior (queue, steer, interrupt)", () => {
  it("declares activeTurnBehavior as required in the tool schema with urgency evaluation guidance", () => {
    const { tools } = setup({ a1: "idle" });
    const def = tools.definitions.find((tool) => tool.name === "send_agent_prompt");
    expect(def).toBeDefined();
    expect(def?.inputSchema.required).toEqual(expect.arrayContaining(["daemon", "agentId", "prompt", "activeTurnBehavior"]));
    expect(def?.description).toContain("[routine]");
    expect(def?.description).toContain("[urgent]");
    expect(def?.description).toContain("[stop]");
  });

  it("refuses calls that omit activeTurnBehavior with a clear error naming all three tiers", async () => {
    const { tools, delivered, queue } = setup({ a1: "idle" });
    const result = await tools.call(
      "send_agent_prompt",
      { daemon: "mac", agentId: "a1", prompt: "hello", notifyOnFinish: false },
      { callerAgentId: "caller-1" },
    );
    expect(result.isError).toBe(true);
    expect(result.text).toContain("Invalid input for send_agent_prompt");
    expect(result.text).toContain('"queue"');
    expect(result.text).toContain('"steer"');
    expect(result.text).toContain('"interrupt"');
    expect(delivered).toEqual([]);
    expect(queue.list()).toEqual([]);
  });

  it("passes --behavior queue and callerAgentId on queue sends", async () => {
    const { send, delivered } = setup({ a1: "idle" });
    await send("a1", "Routine check.");
    expect(delivered).toHaveLength(1);
    expect(delivered[0].behavior).toBe("queue");
    expect(delivered[0].sourceAgentId).toBe("caller-1");
    expect(delivered[0].args).toContain("--json");
  });

  it("rejects unknown activeTurnBehavior values naming all three tiers", async () => {
    const { send, delivered } = setup({ a1: "idle" });
    const result = await send("a1", "hello", { activeTurnBehavior: "urgent" });
    expect(result.isError).toBe(true);
    expect(result.text).toContain("Invalid input for send_agent_prompt");
    expect(result.text).toContain('"queue"');
    expect(result.text).toContain('"steer"');
    expect(result.text).toContain('"interrupt"');
    expect(delivered).toEqual([]);
  });

  it("steers a working agent immediately with --behavior steer and surfaces CLI guidance", async () => {
    const { send, delivered, queue, setSendResponse } = setup({ a1: "running" });
    setSendResponse(
      "a1",
      JSON.stringify({
        agentId: "a1",
        status: "queued",
        activeTurnBehavior: "steer",
        message: "Steering the running turn",
      }),
    );
    const result = await send("a1", "Change direction now.", { activeTurnBehavior: "steer" });
    expect(result).toEqual({
      text: "Sent steer to agent a1 on mac: Steering the running turn.",
    });
    expect(delivered).toHaveLength(1);
    expect(delivered[0].behavior).toBe("steer");
    expect(delivered[0].sourceAgentId).toBe("caller-1");
    expect(queue.list()).toEqual([]);
  });

  it("sends at once with --behavior steer when the agent is idle", async () => {
    const { send, delivered } = setup({ a1: "idle" });
    const result = await send("a1", "Start now.", { activeTurnBehavior: "steer" });
    expect(result).toEqual({ text: "Sent to agent a1 on mac." });
    expect(delivered).toHaveLength(1);
    expect(delivered[0].behavior).toBe("steer");
  });

  it("interrupts a working agent immediately with --behavior interrupt", async () => {
    const { send, delivered, queue } = setup({ a1: "running" });
    const result = await send("a1", "Stop immediately.", { activeTurnBehavior: "interrupt" });
    expect(result).toEqual({ text: "Interrupted agent a1 on mac." });
    expect(delivered).toHaveLength(1);
    expect(delivered[0].behavior).toBe("interrupt");
    expect(delivered[0].sourceAgentId).toBe("caller-1");
    expect(queue.list()).toEqual([]);
  });

  it("flushes earlier locally queued messages ahead of a steer or interrupt in FIFO order", async () => {
    const { send, delivered, queue } = setup({ a1: "running" });
    await send("a1", "first-queued");
    await send("a1", "second-queued");
    expect(queue.list()).toHaveLength(2);

    const result = await send("a1", "urgent-steer", { activeTurnBehavior: "steer" });
    expect(result).toEqual({
      text: "Sent steer to agent a1 on mac (carried 2 earlier queued messages ahead of it).",
    });
    expect(queue.list()).toEqual([]);
    expect(delivered.map((entry) => entry.behavior)).toEqual(["queue", "queue", "steer"]);
    expect(delivered[0].text).toContain("first-queued");
    expect(delivered[1].text).toContain("second-queued");
    expect(delivered[2].text).toContain("urgent-steer");
  });

  it("aborts steer without breaking order if flushing an earlier queued message fails transiently", async () => {
    const { send, delivered, queue, failNextSend } = setup({ a1: "running" });
    await send("a1", "first-queued");
    failNextSend(new Error("relay connection timed out"));

    const result = await send("a1", "urgent-steer", { activeTurnBehavior: "steer" });
    expect(result.isError).toBe(true);
    expect(result.text).toContain("Could not reach mac");
    expect(delivered).toEqual([]);
    expect(queue.list()).toHaveLength(1);
    expect(queue.list()[0].inFlight).toBe(false);
  });

  it("fails immediately without queueing when peer is unreachable for steer or interrupt", async () => {
    const { send, queue } = setup({ a1: new Error("cannot connect to relay") });
    const steerRes = await send("a1", "urgent", { activeTurnBehavior: "steer" });
    const interruptRes = await send("a1", "stop", { activeTurnBehavior: "interrupt" });
    expect(steerRes.isError).toBe(true);
    expect(interruptRes.isError).toBe(true);
    expect(queue.list()).toEqual([]);
  });
});
