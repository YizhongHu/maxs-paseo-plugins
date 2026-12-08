import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import {
  CROSS_DAEMON_PLUGIN_VERSION,
  hasCarrierProtocolOverlap,
  negotiateCarrierProtocol,
  RELAY_CARRIER_CLIENT_VERSION,
  RELAY_CARRIER_DAEMON_VERSION,
  RELAY_CARRIER_HELLO_DEADLINE_MS,
  RELAY_CARRIER_HELLO_OPERATION,
  RELAY_CARRIER_PROTOCOL_RANGE,
  RELAY_CARRIER_PROTOCOL_VERSION,
  RELAY_COMPATIBILITY,
  relayCarrierHelloReplySchema,
  relayCarrierHelloRequestSchema,
  relayCompatibilitySchema,
} from "./relay-carrier.shared";

describe("relay-compatibility contract and hello schemas", () => {
  it("parses relay-compatibility.json and derives matching shared constants", () => {
    const raw = JSON.parse(readFileSync(resolve(import.meta.dirname, "relay-compatibility.json"), "utf8")) as unknown;
    const parsed = relayCompatibilitySchema.parse(raw);
    expect(parsed).toEqual({
      schema: 1,
      policy: "exact",
      minPaseoVersion: "0.19.1",
      verifiedPaseoVersions: ["0.19.1"],
      carrierProtocol: { min: 1, max: 1 },
      selfTest: { operation: "carrier.hello", deadlineMs: 10_000 },
    });
    expect(RELAY_COMPATIBILITY).toEqual(parsed);
    expect(RELAY_CARRIER_CLIENT_VERSION).toBe(parsed.verifiedPaseoVersions[0]);
    expect(RELAY_CARRIER_DAEMON_VERSION).toBe(parsed.verifiedPaseoVersions[0]);
    expect(RELAY_CARRIER_PROTOCOL_RANGE).toEqual(parsed.carrierProtocol);
    expect(RELAY_CARRIER_PROTOCOL_VERSION).toBe(parsed.carrierProtocol.max);
    expect(RELAY_CARRIER_HELLO_OPERATION).toBe(parsed.selfTest.operation);
    expect(RELAY_CARRIER_HELLO_DEADLINE_MS).toBe(parsed.selfTest.deadlineMs);

    const pkg = JSON.parse(readFileSync(resolve(import.meta.dirname, "../package.json"), "utf8")) as { version: string };
    expect(CROSS_DAEMON_PLUGIN_VERSION).toBe(pkg.version);
  });

  it("round-trips valid carrier.hello request and reply schemas and rejects invalid shapes", () => {
    const nonce = "0123456789abcdef0123456789abcdef";
    const req = relayCarrierHelloRequestSchema.parse({ nonce, protocol: { min: 1, max: 2 } });
    expect(req).toEqual({ nonce, protocol: { min: 1, max: 2 } });

    const reply = relayCarrierHelloReplySchema.parse({
      nonce,
      serverId: "srv_peer",
      protocol: { min: 1, max: 1 },
      plugin: "0.11.0-relay.7",
      paseo: "0.19.1",
      operations: ["carrier.hello", "mcp.tools/list", "mcp.tools/call"],
    });
    expect(reply.operations).toEqual(["carrier.hello", "mcp.tools/list", "mcp.tools/call"]);

    expect(relayCarrierHelloRequestSchema.safeParse({ nonce: "short", protocol: { min: 1, max: 1 } }).success).toBe(false);
    expect(relayCarrierHelloRequestSchema.safeParse({ nonce, protocol: { min: 2, max: 1 } }).success).toBe(false);
    expect(relayCarrierHelloReplySchema.safeParse({ nonce, serverId: "", protocol: { min: 1, max: 1 }, plugin: "x", paseo: "0.19.1", operations: [] }).success).toBe(false);
  });

  it("computes carrier protocol range overlap", () => {
    expect(hasCarrierProtocolOverlap({ min: 1, max: 1 }, { min: 1, max: 2 })).toBe(true);
    expect(hasCarrierProtocolOverlap({ min: 1, max: 2 }, { min: 2, max: 3 })).toBe(true);
    expect(hasCarrierProtocolOverlap({ min: 1, max: 1 }, { min: 2, max: 2 })).toBe(false);
    expect(negotiateCarrierProtocol({ min: 1, max: 3 }, { min: 2, max: 4 })).toBe(3);
    expect(negotiateCarrierProtocol({ min: 1, max: 1 }, { min: 2, max: 3 })).toBeNull();
  });
});
