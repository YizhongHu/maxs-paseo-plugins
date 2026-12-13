import { readFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { FINISH_SUBSCRIPTIONS_FILENAME } from "../shared/beacon.shared";

export interface LocalFinishSubscription {
  callerAgentId: string;
  childAgentId: string;
}

export interface SubscriptionObserver {
  readLocalSubscriptions(): Promise<readonly LocalFinishSubscription[]>;
}

export interface SubscriptionObserverLogger {
  warn(message: string): void;
}

export interface JsonFinishSubscriptionObserverOptions {
  filePath?: string;
  env?: NodeJS.ProcessEnv;
  logger?: SubscriptionObserverLogger;
}

function expandHomeDir(input: string): string {
  if (input.startsWith("~/")) {
    return path.join(os.homedir(), input.slice(2));
  }
  if (input === "~") {
    return os.homedir();
  }
  return input;
}

/** Resolves Paseo's home directory from `PASEO_HOME`, defaulting to `~/.paseo`. */
export function resolvePaseoHome(env: NodeJS.ProcessEnv = process.env): string {
  const raw = env.PASEO_HOME && env.PASEO_HOME.length > 0 ? env.PASEO_HOME : "~/.paseo";
  return path.resolve(expandHomeDir(raw));
}

function isErrnoCode(error: unknown, code: string): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    (error as { code?: unknown }).code === code
  );
}

function parseLocalSubscriptions(
  parsed: unknown,
): { ok: true; records: LocalFinishSubscription[] } | { ok: false } {
  if (!Array.isArray(parsed)) {
    return { ok: false };
  }

  const records: LocalFinishSubscription[] = [];
  for (const entry of parsed) {
    if (typeof entry !== "object" || entry === null || Array.isArray(entry)) continue;
    const record = entry as Record<string, unknown>;
    if (typeof record.callerAgentId !== "string" || record.callerAgentId.length === 0) continue;
    if (typeof record.childAgentId !== "string" || record.childAgentId.length === 0) continue;
    // Entries with a non-empty serverId track remote-host children from a local parent.
    if (typeof record.serverId === "string" && record.serverId.length > 0) continue;
    records.push({
      callerAgentId: record.callerAgentId,
      childAgentId: record.childAgentId,
    });
  }
  return { ok: true, records };
}

/**
 * Reads local finish-subscription intent from `<paseoHome>/finish-subscriptions.json`,
 * failing closed (`[]`) on missing, unreadable, or malformed files.
 */
export function createJsonFinishSubscriptionObserver(
  options: JsonFinishSubscriptionObserverOptions = {},
): SubscriptionObserver {
  const filePath =
    options.filePath ?? path.join(resolvePaseoHome(options.env), FINISH_SUBSCRIPTIONS_FILENAME);
  const logger = options.logger ?? { warn: (message: string) => console.warn(message) };
  const warnedKeys = new Set<string>();

  const warnOnce = (key: string, message: string) => {
    if (warnedKeys.has(key)) return;
    warnedKeys.add(key);
    logger.warn(message);
  };

  return {
    async readLocalSubscriptions(): Promise<readonly LocalFinishSubscription[]> {
      let raw: string;
      try {
        raw = await readFile(filePath, "utf8");
      } catch (error: unknown) {
        if (isErrnoCode(error, "ENOENT")) {
          return [];
        }
        warnOnce(
          "read-error",
          `completion-beacon: unable to read ${FINISH_SUBSCRIPTIONS_FILENAME}; failing closed (${
            error instanceof Error ? error.message : String(error)
          })`,
        );
        return [];
      }

      let parsed: unknown;
      try {
        parsed = JSON.parse(raw);
      } catch (error: unknown) {
        warnOnce(
          "parse-error",
          `completion-beacon: invalid JSON in ${FINISH_SUBSCRIPTIONS_FILENAME}; failing closed (${
            error instanceof Error ? error.message : String(error)
          })`,
        );
        return [];
      }

      const result = parseLocalSubscriptions(parsed);
      if (!result.ok) {
        warnOnce(
          "shape-error",
          `completion-beacon: expected array in ${FINISH_SUBSCRIPTIONS_FILENAME}; failing closed`,
        );
        return [];
      }
      return result.records;
    },
  };
}
