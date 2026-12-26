import { randomBytes } from "node:crypto";
import { z } from "zod";
import type { Peer } from "../shared/cross-daemon.shared";
import type { MessageQueue, QueuedMessage } from "./message-queue.server";
import { inspectAgent } from "./agent-state.server";
import { type Daemon, type PaseoCli, runOn } from "./paseo-cli.server";
import type { Watch, WatchList } from "./watch-list.server";

export const ACTIVE_TURN_BEHAVIOR_ERROR =
  'activeTurnBehavior is required and must be one of "queue", "steer", or "interrupt"';
export const activeTurnBehaviorSchema = z.enum(["queue", "steer", "interrupt"], {
  error: ACTIVE_TURN_BEHAVIOR_ERROR,
});
export type ActiveTurnBehavior = z.infer<typeof activeTurnBehaviorSchema>;

const cliSendResponseSchema = z.object({
  status: z.string().optional(),
  activeTurnBehavior: activeTurnBehaviorSchema.optional(),
  message: z.string().optional(),
});
type CliSendResponse = z.infer<typeof cliSendResponseSchema>;

function parseCliSendResponse(raw: string): CliSendResponse | null {
  try {
    const parsed = cliSendResponseSchema.safeParse(JSON.parse(raw));
    return parsed.success ? parsed.data : null;
  } catch {
    return null;
  }
}

const MAX_MESSAGE_AGE_MS = 24 * 60 * 60 * 1000;
const MAX_WAITING_PER_AGENT = 20;
const PERMANENT_FAILURE = /agent not found|no agent found|ambiguous|is archived/i;
// The CLI stopped by the plugin's own timeout: the daemon may already have taken the message.
export const CUT_OFF = /^paseo timed out/;

// Keeps pairing links out of anything an agent or a log sees.
export function describeError(error: unknown, daemon: Daemon): string {
  const reason = error instanceof Error ? error.message : String(error);
  return daemon ? reason.replaceAll(daemon.link, `<link to ${daemon.name}>`) : reason;
}

export class MaybeDeliveredError extends Error {}

export interface SendRequest {
  peer: Peer;
  agentRef: string;
  text: string;
  callerAgentId: string | null;
  notifyOnFinish: boolean;
  activeTurnBehavior: ActiveTurnBehavior;
}

export type SendOutcome =
  | { kind: "sent"; agentId: string; behavior: ActiveTurnBehavior }
  | { kind: "queued"; agentId: string; behavior: ActiveTurnBehavior }
  | { kind: "queued-behind"; agentId: string; behavior: ActiveTurnBehavior }
  | { kind: "steered"; agentId: string; behavior: ActiveTurnBehavior; carriedCount: number; guidance?: string }
  | { kind: "interrupted"; agentId: string; behavior: ActiveTurnBehavior; carriedCount: number; guidance?: string };

interface MessengerDependencies {
  queue: MessageQueue;
  watches: WatchList;
  readPeers(): Peer[];
  cli: PaseoCli;
  now?: () => number;
}

export function composeFinishNotice(peer: Peer, agentId: string, lastMessage: string): string {
  const marker = randomBytes(4).toString("hex");
  return [
    `[cross-daemon notice ${marker}] Agent ${agentId} on daemon "${peer.name}" (${peer.serverId}) finished the task you sent it. ` +
      `Its last message is between the two ${marker} lines.`,
    `----- ${marker} begin -----`,
    lastMessage || "(none)",
    `----- ${marker} end -----`,
  ].join("\n");
}

export function composeNotDelivered(agentId: string, where: string, reason: string): string {
  return `[cross-daemon notice] Your message to agent ${agentId} on ${where} was not delivered: ${reason}`;
}

export function createMessenger({ queue, watches, readPeers, cli, now = Date.now }: MessengerDependencies) {
  const agentLocks = new Map<string, Promise<unknown>>();

  // One check-then-send at a time per agent, shared by the tool and the delivery rounds, so two
  // messages can never both find an agent idle and the second interrupt the first.
  async function withAgentLock<T>(daemon: Daemon, agentId: string, action: () => Promise<T>): Promise<T> {
    const key = `${daemon?.serverId ?? "local"}/${agentId}`;
    const previous = agentLocks.get(key) ?? Promise.resolve();
    const run = previous.catch(() => {}).then(action);
    agentLocks.set(key, run);
    try {
      return await run;
    } finally {
      if (agentLocks.get(key) === run) agentLocks.delete(key);
    }
  }

  async function deliver(
    daemon: Daemon,
    agentId: string,
    text: string,
    options: { behavior: ActiveTurnBehavior; sourceAgentId?: string | null },
  ): Promise<CliSendResponse | null> {
    try {
      const raw = await runOn(
        cli,
        daemon,
        ["send", agentId, "--no-wait", "--behavior", options.behavior, "--json"],
        { promptText: text, sourceAgentId: options.sourceAgentId },
      );
      return parseCliSendResponse(raw);
    } catch (error) {
      if (CUT_OFF.test(describeError(error, daemon))) {
        throw new MaybeDeliveredError(`The send timed out, so the message may have been delivered to agent ${agentId}.`);
      }
      throw error;
    }
  }

  function tellSender(callerAgentId: string | null, text: string): void {
    if (callerAgentId) queue.add({ peerServerId: null, agentId: callerAgentId, text, callerAgentId: null }, new Date(now()));
  }

  function watchIfAsked(
    peer: Peer,
    agentId: string,
    callerAgentId: string | null,
    notify: boolean,
    updatedAt: string,
    sawBusy = false,
  ) {
    if (notify && callerAgentId) {
      watches.add({ peerServerId: peer.serverId, agentId, callerAgentId, updatedAtBeforeSend: updatedAt, sawBusy }, new Date(now()));
    }
  }

  async function flushPendingToRemoteQueue(peer: Peer, agentId: string, updatedAt: string, busy: boolean): Promise<number> {
    const pending = queue.list().filter((message) => message.peerServerId === peer.serverId && message.agentId === agentId);
    let carriedCount = 0;
    for (const message of pending) {
      if (message.inFlight) {
        dropMessage(message, peer.name, "its send was cut off by a restart, so it may have been delivered. Check before sending again.");
        continue;
      }
      if (now() - Date.parse(message.queuedAt) > MAX_MESSAGE_AGE_MS) {
        dropMessage(message, peer.name, "it waited more than 24 hours for the agent to become idle.");
        continue;
      }
      queue.setInFlight(message.id, true);
      try {
        await deliver(peer, agentId, message.text, { behavior: "queue", sourceAgentId: message.callerAgentId });
        queue.remove(message.id);
        watchIfAsked(peer, agentId, message.callerAgentId, message.notifyOnFinish, updatedAt, busy);
        carriedCount += 1;
      } catch (error) {
        const reason = describeError(error, peer);
        if (error instanceof MaybeDeliveredError || PERMANENT_FAILURE.test(reason)) {
          dropMessage(message, peer.name, reason);
        } else {
          queue.setInFlight(message.id, false);
        }
        throw error;
      }
    }
    return carriedCount;
  }

  async function send(request: SendRequest): Promise<SendOutcome> {
    const { peer, text, callerAgentId, notifyOnFinish } = request;
    const parsedBehavior = activeTurnBehaviorSchema.safeParse(request.activeTurnBehavior);
    if (!parsedBehavior.success) {
      throw new Error(`${ACTIVE_TURN_BEHAVIOR_ERROR}.`);
    }
    const behavior: ActiveTurnBehavior = parsedBehavior.data;
    // Outside the lock this only resolves a prefix to the full ID: the reading may be stale by the
    // time the lock is held, so the agent is read again inside it.
    const { id: agentId } = await inspectAgent(cli, peer, request.agentRef);
    return withAgentLock(peer, agentId, async () => {
      if (behavior !== "queue") {
        const state = await inspectAgent(cli, peer, agentId);
        const carriedCount = await flushPendingToRemoteQueue(peer, agentId, state.updatedAt, state.busy);
        const cliResponse = await deliver(peer, agentId, text, { behavior, sourceAgentId: callerAgentId });
        const guidance = cliResponse?.message?.trim() || undefined;
        if (!state.busy && carriedCount === 0 && cliResponse?.status !== "queued") {
          watchIfAsked(peer, agentId, callerAgentId, notifyOnFinish, state.updatedAt, false);
          return { kind: "sent", agentId, behavior };
        }
        watchIfAsked(peer, agentId, callerAgentId, notifyOnFinish, state.updatedAt, true);
        return { kind: behavior === "steer" ? "steered" : "interrupted", agentId, behavior, carriedCount, guidance };
      }

      const waiting = queue.countPendingFor(peer.serverId, agentId);
      if (waiting >= MAX_WAITING_PER_AGENT) {
        throw new Error(`${MAX_WAITING_PER_AGENT} messages are already waiting for agent ${agentId}. Try again once it has read them.`);
      }
      const queueIt = () => queue.add({ peerServerId: peer.serverId, agentId, text, callerAgentId, notifyOnFinish }, new Date(now()));
      if (waiting > 0) {
        queueIt();
        return { kind: "queued-behind", agentId, behavior };
      }
      const state = await inspectAgent(cli, peer, agentId);
      if (state.busy) {
        queueIt();
        return { kind: "queued", agentId, behavior };
      }
      const cliResponse = await deliver(peer, agentId, text, { behavior: "queue", sourceAgentId: callerAgentId });
      const remotelyQueued = cliResponse?.status === "queued";
      watchIfAsked(peer, agentId, callerAgentId, notifyOnFinish, state.updatedAt, remotelyQueued);
      return { kind: remotelyQueued ? "queued" : "sent", agentId, behavior };
    });
  }

  function dropMessage(message: QueuedMessage, where: string, reason: string): void {
    console.warn(`cross-daemon: dropped a message to agent ${message.agentId} on ${where}: ${reason}`);
    queue.remove(message.id);
    tellSender(message.callerAgentId, composeNotDelivered(message.agentId, where, reason));
  }

  async function deliverQueued(message: QueuedMessage): Promise<void> {
    const daemon = message.peerServerId === null ? null : readPeers().find((peer) => peer.serverId === message.peerServerId);
    const where = daemon === null ? "this daemon" : (daemon?.name ?? message.peerServerId ?? "?");
    if (message.inFlight) {
      dropMessage(message, where, "its send was cut off by a restart, so it may have been delivered. Check before sending again.");
      return;
    }
    if (now() - Date.parse(message.queuedAt) > MAX_MESSAGE_AGE_MS) {
      dropMessage(message, where, "it waited more than 24 hours for the agent to become idle.");
      return;
    }
    // A daemon that is switched off, or not synced yet, keeps its messages until they expire.
    if (daemon === undefined) return;
    await withAgentLock(daemon, message.agentId, async () => {
      const current = queue.list().find((entry) => entry.id === message.id);
      if (!current || current.inFlight) return;
      try {
        const before = await inspectAgent(cli, daemon, message.agentId);
        if (before.busy) return;
        queue.setInFlight(message.id, true);
        const cliResponse = await deliver(daemon, message.agentId, message.text, {
          behavior: "queue",
          sourceAgentId: message.callerAgentId,
        });
        queue.remove(message.id);
        if (daemon) {
          watchIfAsked(
            daemon,
            message.agentId,
            message.callerAgentId,
            message.notifyOnFinish,
            before.updatedAt,
            cliResponse?.status === "queued",
          );
        }
      } catch (error) {
        const reason = describeError(error, daemon);
        if (error instanceof MaybeDeliveredError || PERMANENT_FAILURE.test(reason)) {
          dropMessage(message, where, reason);
          return;
        }
        console.warn(`cross-daemon: will retry a message to agent ${message.agentId} on ${where}: ${reason}`);
        queue.setInFlight(message.id, false);
      }
    });
  }

  async function checkWatch(watch: Watch): Promise<void> {
    if (now() - Date.parse(watch.watchedAt) > MAX_MESSAGE_AGE_MS) {
      watches.remove(watch.id);
      tellSender(watch.callerAgentId, `[cross-daemon notice] Gave up after 24 hours: did not see agent ${watch.agentId} finish.`);
      return;
    }
    const peer = readPeers().find((candidate) => candidate.serverId === watch.peerServerId);
    if (!peer) return;
    try {
      const state = await inspectAgent(cli, peer, watch.agentId);
      if (state.busy) {
        if (!watch.sawBusy) watches.markBusy(watch.id);
        return;
      }
      if (!watch.sawBusy && state.updatedAt === watch.updatedAtBeforeSend) return;
      const lastMessage = await cli.run(peer, ["logs", watch.agentId, "--filter", "text", "--tail", "1"]);
      tellSender(watch.callerAgentId, composeFinishNotice(peer, watch.agentId, lastMessage));
      watches.remove(watch.id);
    } catch (error) {
      const reason = describeError(error, peer);
      console.warn(`cross-daemon: could not check agent ${watch.agentId} on ${peer.name}: ${reason}`);
      if (PERMANENT_FAILURE.test(reason)) watches.remove(watch.id);
    }
  }

  // Watches first, so a finish notice can go out in the same round. Only the oldest message per
  // agent is tried: once it is delivered the agent is busy, and the next one waits.
  async function runRound(): Promise<void> {
    try {
      await Promise.allSettled(watches.list().map(checkWatch));
      const oldestPerAgent = new Map<string, QueuedMessage>();
      for (const message of queue.list()) {
        const key = `${message.peerServerId ?? "local"}/${message.agentId}`;
        if (!oldestPerAgent.has(key)) oldestPerAgent.set(key, message);
      }
      await Promise.allSettled([...oldestPerAgent.values()].map(deliverQueued));
    } catch (error) {
      console.error("cross-daemon: a delivery round failed", error);
    }
  }

  return { send, runRound };
}
export type Messenger = ReturnType<typeof createMessenger>;

export function startDeliveryWorker(messenger: Messenger, intervalMs: number): () => void {
  let running = false;
  const timer = setInterval(() => {
    if (running) return;
    running = true;
    messenger.runRound().finally(() => {
      running = false;
    });
  }, intervalMs);
  return () => clearInterval(timer);
}
