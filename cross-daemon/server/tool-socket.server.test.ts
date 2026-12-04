import { createConnection } from "node:net";

import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { makeTempDir } from "./temp-dir.test-support";
import { serveTools } from "./tool-socket.server";

describe("serveTools", () => {
  const stops: (() => void)[] = [];
  afterEach(() => stops.splice(0).forEach((stop) => stop()));

  it("starts on a fresh install, when the plugin's state folder does not exist yet", async () => {
    const socketPath = join(makeTempDir("cd-"), "not-yet", "tools.sock");
    stops.push(
      serveTools(socketPath, {
        definitions: [],
        call: async () => ({ text: "pong" }),
      }),
    );
    const reply = await new Promise<string>((resolve, reject) => {
      let body = "";
      const connect = () => {
        const socket = createConnection(socketPath);
        socket.setEncoding("utf8");
        socket.on("data", (chunk) => (body += chunk));
        socket.on("end", () => resolve(body));
        socket.on("error", reject);
        socket.end(JSON.stringify({ type: "call", name: "ping", arguments: {}, callerAgentId: null }));
      };
      setTimeout(connect, 50);
    });
    expect(JSON.parse(reply)).toEqual({ text: "pong" });
  });

  it("rejects an over-cap body before parsing, then accepts a valid request", async () => {
    const socketPath = join(makeTempDir("cd-"), "tools.sock");
    stops.push(serveTools(socketPath, {
      definitions: [],
      call: async () => ({ text: "pong" }),
    }, undefined, undefined, { maxBodyBytes: 128 }));
    const oversized = await new Promise<string>((resolve, reject) => {
      const socket = createConnection(socketPath);
      let body = "";
      socket.setEncoding("utf8");
      socket.on("data", (chunk) => (body += chunk));
      socket.on("end", () => resolve(body));
      socket.on("error", reject);
      socket.end("x".repeat(129));
    });
    expect(JSON.parse(oversized)).toEqual({ error: "Tool request exceeds size limit" });

    const valid = await new Promise<string>((resolve, reject) => {
      const socket = createConnection(socketPath);
      let body = "";
      socket.setEncoding("utf8");
      socket.on("data", (chunk) => (body += chunk));
      socket.on("end", () => resolve(body));
      socket.on("error", reject);
      socket.end(JSON.stringify({ type: "call", name: "ping", arguments: {}, callerAgentId: null }));
    });
    expect(JSON.parse(valid)).toEqual({ text: "pong" });
  });

  it("times out a stalled client and destroys it on dispose", async () => {
    const socketPath = join(makeTempDir("cd-"), "tools.sock");
    const stop = serveTools(socketPath, { definitions: [], call: async () => ({ text: "pong" }) }, undefined, undefined, { readTimeoutMs: 20 });
    let stopped = false;
    const dispose = () => { if (!stopped) { stopped = true; stop(); } };
    stops.push(dispose);
    const stalled = createConnection(socketPath);
    const timeoutReply = await new Promise<string>((resolve, reject) => {
      let body = "";
      stalled.setEncoding("utf8");
      stalled.on("data", (chunk) => (body += chunk));
      stalled.on("end", () => resolve(body));
      stalled.on("error", reject);
    });
    expect(JSON.parse(timeoutReply)).toEqual({ error: "Tool request timed out" });

    const disposed = createConnection(socketPath);
    disposed.on("error", () => {});
    const closed = new Promise<void>((resolve) => disposed.once("close", () => resolve()));
    dispose();
    await closed;
  });

  it("enforces an absolute lifetime for a trickling half-open client", async () => {
    const socketPath = join(makeTempDir("cd-"), "tools.sock");
    stops.push(serveTools(socketPath, { definitions: [], call: async () => ({ text: "pong" }) }, undefined, undefined, {
      readTimeoutMs: 1_000,
      connectionLifetimeMs: 40,
    }));
    const reply = await new Promise<string>((resolve, reject) => {
      const socket = createConnection(socketPath);
      let body = "";
      let trickle: ReturnType<typeof setInterval> | undefined;
      let settled = false;
      const finish = (error?: Error) => {
        if (settled) return;
        settled = true;
        if (trickle) clearInterval(trickle);
        if (error) reject(error);
        else resolve(body);
      };
      socket.setEncoding("utf8");
      socket.on("data", (chunk) => (body += chunk));
      socket.on("end", () => finish());
      socket.on("close", () => finish(body ? undefined : new Error("socket closed without a reply")));
      socket.on("error", (error) => { if (!body) finish(error); });
      trickle = setInterval(() => socket.write('{"type":"call",'), 5);
    });
    expect(JSON.parse(reply)).toEqual({ error: "Tool request lifetime exceeded" });
  });
});
