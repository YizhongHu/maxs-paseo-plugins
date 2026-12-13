import { defineSettings } from "@getpaseo/plugin";
import { z } from "zod";

export const BEACON_TAG = "[completion-beacon]";
export const BEACON_MESSAGE_ID_PREFIX = "completion-beacon:";
export const PARENT_AGENT_ID_LABEL = "paseo.parent-agent-id";
export const PARENT_SERVER_ID_LABEL = "paseo.parent-server-id";
export const SUBSCRIBED_PARENT_METADATA_KEY = "completion-beacon.subscribedParentId";
export const FINISH_SUBSCRIPTIONS_FILENAME = "finish-subscriptions.json";
export const DEFAULT_CONSECUTIVE_BEACON_CAP = 3;
export const FINISH_NOTICE_GRACE_MS = 2000;
export const TURN_START_CLOCK_SKEW_MS = 500;
export const PARENT_TIMELINE_DEDUPE_LIMIT = 30;
export const MAX_OUTCOME_DETAIL_CHARS = 1000;
export const MAX_CONSUMED_NOTICES_PER_CHILD = 32;

export const beaconSettingsSchema = z.object({
  enabled: z.boolean().default(true),
  subscriptionGate: z.enum(["subscribed", "label-only"]).default("subscribed"),
  settleDelayMs: z.number().int().min(500).max(15000).default(2500),
  notifyOnOutcomes: z
    .array(z.enum(["completed", "failed", "canceled"]))
    .default(["completed", "failed"]),
  // Label value "off" always disables beacons; "on" explicitly opts in.
  optOutLabelKey: z.string().min(1).default("paseo.completion-beacon"),
  propagateBeaconTurns: z.boolean().default(false),
  maxParentDepth: z.number().int().min(1).max(16).default(8),
  pairCooldownMs: z.number().int().min(0).max(60000).default(5000),
  maxResponseChars: z.number().int().min(200).max(16000).default(4000),
  remoteParentDelivery: z.boolean().default(true),
});

export type BeaconSettingsValues = z.infer<typeof beaconSettingsSchema>;

export const DEFAULT_BEACON_SETTINGS: BeaconSettingsValues = beaconSettingsSchema.parse({});

export const beaconSettings = defineSettings({
  id: "completion-beacon",
  scope: "host",
  version: 1,
  schema: beaconSettingsSchema,
});
