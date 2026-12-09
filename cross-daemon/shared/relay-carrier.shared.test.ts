import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import {
  compareVersions,
  CROSS_DAEMON_PLUGIN_VERSION,
  evaluatePaseoVersion,
  hasCarrierProtocolOverlap,
  isVersionAtLeast,
  negotiateCarrierProtocol,
  parseSemver,
  RELAY_CARRIER_HELLO_DEADLINE_MS,
  RELAY_CARRIER_HELLO_OPERATION,
  RELAY_CARRIER_PROTOCOL_RANGE,
  RELAY_CARRIER_PROTOCOL_VERSION,
  RELAY_COMPATIBILITY,
  relayCarrierHelloReplySchema,
  relayCarrierHelloRequestSchema,
  relayCompatibilitySchema,
  type RelayCompatibility,
} from "./relay-carrier.shared";

describe("relay-compatibility contract and hello schemas", () => {
  it("parses relay-compatibility.json and derives matching shared constants", () => {
    const raw = JSON.parse(readFileSync(resolve(import.meta.dirname, "relay-compatibility.json"), "utf8")) as unknown;
    const parsed = relayCompatibilitySchema.parse(raw);
    expect(parsed).toEqual({
      schema: 1,
      policy: "capability",
      minPaseoVersion: "0.19.1",
      verifiedPaseoVersions: ["0.19.1", "0.20.2"],
      carrierProtocol: { min: 1, max: 1 },
      selfTest: { operation: "carrier.hello", deadlineMs: 10_000 },
    });
    expect(RELAY_COMPATIBILITY).toEqual(parsed);
    expect(RELAY_CARRIER_PROTOCOL_RANGE).toEqual(parsed.carrierProtocol);
    // Wire envelope v1 literal stays decoupled from carrierProtocol.max.
    expect(RELAY_CARRIER_PROTOCOL_VERSION).toBe(1);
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
      plugin: "0.11.0-relay.8",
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

  it("orders semver releases and prereleases and rejects unparseable versions", () => {
    expect(parseSemver("0.19.1")).toEqual({ major: 0, minor: 19, patch: 1, prerelease: [] });
    expect(parseSemver("0.20.2-canary.1")).toEqual({ major: 0, minor: 20, patch: 2, prerelease: ["canary", "1"] });
    for (const invalid of ["", "unknown", "not-a-version", "0.19", "v0.19.1", "0.19.1.2", "01.19.1"]) {
      expect(parseSemver(invalid)).toBeNull();
      expect(isVersionAtLeast(invalid, "0.19.1")).toBe(false);
    }
    expect(compareVersions("0.19.1-canary.1", "0.19.1")).toBeLessThan(0);
    expect(compareVersions("0.19.1-beta.2", "0.19.1")).toBeLessThan(0);
    expect(compareVersions("0.19.1-beta.2", "0.19.1-beta.10")).toBeLessThan(0);
    expect(compareVersions("0.19.1-1", "0.19.1-beta")).toBeLessThan(0);
    expect(compareVersions("0.20.0-canary.1", "0.19.1")).toBeGreaterThan(0);
    expect(compareVersions("0.20.2", "0.19.1")).toBeGreaterThan(0);
    expect(compareVersions("0.19.1", "0.19.1")).toBe(0);
    expect(isVersionAtLeast("0.19.1-beta.1", "0.19.1")).toBe(false);
    expect(isVersionAtLeast("0.20.0-canary.1", "0.19.1")).toBe(true);
  });

  it("evaluates capability, allow-list, and exact compatibility policies", () => {
    const capability: RelayCompatibility = {
      schema: 1,
      policy: "capability",
      minPaseoVersion: "0.19.1",
      verifiedPaseoVersions: ["0.19.1", "0.20.2"],
      carrierProtocol: { min: 1, max: 1 },
      selfTest: { operation: "carrier.hello", deadlineMs: 10_000 },
    };
    expect(evaluatePaseoVersion("0.20.2", "this daemon", capability)).toEqual({ ok: true, version: "0.20.2", warnUnverified: false });
    expect(evaluatePaseoVersion("0.21.0", { peerName: "p1" }, capability)).toEqual({ ok: true, version: "0.21.0", warnUnverified: true });
    expect(evaluatePaseoVersion("0.19.1-canary.1", "this daemon", capability)).toEqual({
      ok: false,
      reason: "this daemon runs Paseo 0.19.1-canary.1, older than the minimum 0.19.1",
    });

    const allowList: RelayCompatibility = { ...capability, policy: "allow-list", verifiedPaseoVersions: ["0.19.1"] };
    expect(evaluatePaseoVersion("0.20.2", "this daemon", allowList)).toEqual({
      ok: false,
      reason: "Paseo 0.20.2 on this daemon is not on the verified list (0.19.1)",
    });
    expect(evaluatePaseoVersion("0.20.2", { peerName: "p1" }, allowList)).toEqual({
      ok: false,
      reason: "Paseo 0.20.2 on peer p1 is not on the verified list (0.19.1)",
    });
  });
});
