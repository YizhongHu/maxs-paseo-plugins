import { existsSync } from "node:fs";
import { join } from "node:path";
import { z } from "zod";
import { relayCarrierProtocolRangeSchema, type RelayCarrierProtocolRange } from "../shared/relay-carrier.shared";
import { readPrivateJson, writePrivateJson } from "./private-json.server";

export const RELAY_STATUS_FILE = "relay-status.json";

export const relayStatusProbeSchema = z.enum(["ok", "fail"]);
export type RelayStatusProbe = z.infer<typeof relayStatusProbeSchema>;

export const relayStatusPeerResultSchema = z.enum(["pass", "pass-legacy", "fail", "unreachable"]);
export type RelayStatusPeerResult = z.infer<typeof relayStatusPeerResultSchema>;

export const relayStatusLocalSchema = z.object({
  paseo: z.string().nullable(),
  plugin: z.string().min(1),
  probe: relayStatusProbeSchema,
  checkedAt: z.string().min(1),
  reason: z.string().optional(),
  warnUnverified: z.boolean().optional(),
  warning: z.string().optional(),
});
export type RelayStatusLocal = z.infer<typeof relayStatusLocalSchema>;

export const relayStatusPeerSchema = z.object({
  name: z.string().min(1),
  paseo: z.string().nullable(),
  result: relayStatusPeerResultSchema,
  reason: z.string().optional(),
  protocol: relayCarrierProtocolRangeSchema.nullable(),
  checkedAt: z.string().min(1),
  warnUnverified: z.boolean().optional(),
  warning: z.string().optional(),
});
export type RelayStatusPeer = z.infer<typeof relayStatusPeerSchema>;

export const relayStatusSchema = z.object({
  local: relayStatusLocalSchema,
  previousPaseo: z.string().nullable(),
  peers: z.record(z.string(), relayStatusPeerSchema),
});
export type RelayStatus = z.infer<typeof relayStatusSchema>;

export interface RelayStatusSelfTestRecord {
  serverId: string;
  name: string;
  paseo: string | null;
  result: RelayStatusPeerResult;
  reason?: string;
  protocol: RelayCarrierProtocolRange | null;
  checkedAt: string;
  warnUnverified?: boolean;
  warning?: string;
}

export function relayStatusPath(stateDir: string): string {
  return join(stateDir, RELAY_STATUS_FILE);
}

const optionalRelayStatusSchema = relayStatusSchema as z.ZodType<RelayStatus | undefined>;

export function readRelayStatus(stateDir: string): RelayStatus | undefined {
  const file = relayStatusPath(stateDir);
  if (!existsSync(file)) return undefined;
  return readPrivateJson(file, optionalRelayStatusSchema, undefined);
}

export function writeRelayStatus(stateDir: string, status: RelayStatus): RelayStatus {
  const parsed = relayStatusSchema.parse(status);
  writePrivateJson(relayStatusPath(stateDir), parsed);
  return parsed;
}

export function toRelayStatusPeer(record: RelayStatusSelfTestRecord): RelayStatusPeer {
  return {
    name: record.name,
    paseo: record.paseo,
    result: record.result,
    ...(record.reason ? { reason: record.reason } : {}),
    protocol: record.protocol,
    checkedAt: record.checkedAt,
    ...(record.warnUnverified ? { warnUnverified: true } : {}),
    ...(record.warning ? { warning: record.warning } : {}),
  };
}
