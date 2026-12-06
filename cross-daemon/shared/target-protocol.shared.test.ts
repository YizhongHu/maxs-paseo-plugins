import { describe, expect, it } from "vitest";
import { readMcpReply, type McpResponse } from "./target-protocol.shared.mjs";

const encode = (text: string) => new TextEncoder().encode(text);
const bytesOf = (...parts: Array<string | number[]>) => {
  const pieces = parts.map((part) => typeof part === "string" ? encode(part) : Uint8Array.from(part));
  const out = new Uint8Array(pieces.reduce((sum, piece) => sum + piece.byteLength, 0));
  let offset = 0;
  for (const piece of pieces) { out.set(piece, offset); offset += piece.byteLength; }
  return out;
};

class InvalidReply extends Error { constructor() { super("invalid MCP data"); } }
class OversizeReply extends Error { constructor() { super("response too large"); } }

function bufferedResponse(bytes: Uint8Array, status = 202): McpResponse {
  return { status, body: null, arrayBuffer: async () => bytes.slice().buffer };
}

function streamedResponse(chunks: Uint8Array[], options: { status?: number; neverClose?: boolean; onCancel?: () => void; errorAfter?: boolean; pulled?: { count: number } } = {}): McpResponse {
  let index = 0;
  const body = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (options.pulled) options.pulled.count += 1;
      if (index < chunks.length) controller.enqueue(chunks[index++]);
      else if (options.errorAfter) controller.error(new Error("stream broke"));
      else if (!options.neverClose) controller.close();
    },
    cancel() { options.onCancel?.(); },
  });
  return { status: options.status ?? 202, body, arrayBuffer: async () => { throw new Error("streamed body must be read through the reader"); } };
}

function split(bytes: Uint8Array): Uint8Array[] {
  if (bytes.byteLength < 2) return [bytes];
  const middle = Math.floor(bytes.byteLength / 2);
  return [bytes.slice(0, middle), bytes.slice(middle)];
}

function byteByByte(bytes: Uint8Array): Uint8Array[] {
  return Array.from(bytes, (byte) => Uint8Array.of(byte));
}

const variants: Array<[string, (bytes: Uint8Array) => McpResponse]> = [
  ["body-less arrayBuffer", (bytes) => bufferedResponse(bytes)],
  ["ReadableStream, one chunk", (bytes) => streamedResponse(bytes.byteLength ? [bytes] : [])],
  ["ReadableStream, split in two chunks", (bytes) => streamedResponse(bytes.byteLength ? split(bytes) : [])],
  ["ReadableStream, one byte per chunk", (bytes) => streamedResponse(byteByByte(bytes))],
];

function readInitialized(response: McpResponse, extra: { maxBytes?: number; signal?: AbortSignal; deadlineAt?: number } = {}) {
  return readMcpReply(response, {
    method: "notifications/initialized",
    contentType: "application/json",
    maxBytes: extra.maxBytes ?? 4096,
    signal: extra.signal,
    deadlineAt: extra.deadlineAt,
    invalid: () => new InvalidReply(),
    oversize: () => new OversizeReply(),
  });
}

const accepted: Array<[string, Uint8Array]> = [
  ["a 0-byte body", bytesOf("")],
  ["JSON whitespace only", bytesOf(" \r\n\t ")],
  ["null", bytesOf("null")],
  ["null with a trailing newline", bytesOf("null\n")],
  ["null wrapped in JSON whitespace", bytesOf(" null\r\n")],
];

const rejected: Array<[string, Uint8Array]> = [
  ["an empty object", bytesOf("{}")],
  ["an empty array", bytesOf("[]")],
  ["false", bytesOf("false")],
  ["0", bytesOf("0")],
  ["true", bytesOf("true")],
  ["an empty JSON string", bytesOf('""')],
  ["the JSON string \"null\"", bytesOf('"null"')],
  ["truncated null", bytesOf("nul")],
  ["two nulls", bytesOf("null null")],
  ["a JSON-RPC envelope", bytesOf('{"jsonrpc":"2.0","result":null}')],
  ["a UTF-8 BOM before null", bytesOf([0xef, 0xbb, 0xbf], "null")],
  ["a UTF-8 BOM alone", bytesOf([0xef, 0xbb, 0xbf])],
  ["a no-break space before null", bytesOf(" null")],
  ["a no-break space alone", bytesOf(" ")],
  ["a vertical tab and form feed", bytesOf("\u000b\u000c")],
  ["an SSE frame carrying null", bytesOf("data: null\n\n")],
  ["non-UTF-8 bytes", bytesOf([0xff, 0xfe, 0xfd])],
  ["null followed by a non-UTF-8 byte", bytesOf("null", [0xff])],
  ["an overlong UTF-8 encoding of a space", bytesOf([0xc0, 0xa0])],
  ["a NUL byte after null", bytesOf("null", [0x00])],
];

describe("readMcpReply: HTTP 202 reply to notifications/initialized", () => {
  describe.each(variants)("%s", (_label, make) => {
    it.each(accepted)("accepts %s", async (_name, bytes) => {
      await expect(readInitialized(make(bytes))).resolves.toEqual({ kind: "empty" });
    });

    it.each(rejected)("rejects %s as invalid", async (_name, bytes) => {
      await expect(readInitialized(make(bytes))).rejects.toBeInstanceOf(InvalidReply);
    });

    it("accepts null that exactly fills maxBytes", async () => {
      await expect(readInitialized(make(bytesOf("null")), { maxBytes: 4 })).resolves.toEqual({ kind: "empty" });
    });

    it("rejects a body larger than maxBytes as oversize, even when it is otherwise acceptable", async () => {
      await expect(readInitialized(make(bytesOf("null")), { maxBytes: 3 })).rejects.toBeInstanceOf(OversizeReply);
      await expect(readInitialized(make(bytesOf("         ")), { maxBytes: 8 })).rejects.toBeInstanceOf(OversizeReply);
    });

    it("rejects a body larger than maxBytes as oversize when it is also invalid", async () => {
      await expect(readInitialized(make(bytesOf("{\"a\":1}")), { maxBytes: 3 })).rejects.toBeInstanceOf(OversizeReply);
    });
  });

  it("splits null as nu + ll across chunks and still accepts it", async () => {
    await expect(readInitialized(streamedResponse([encode("nu"), encode("ll")]))).resolves.toEqual({ kind: "empty" });
    await expect(readInitialized(streamedResponse([encode(" nu"), encode(""), encode("ll\r\n")]))).resolves.toEqual({ kind: "empty" });
  });

  it("rejects a BOM split across chunks before null", async () => {
    await expect(readInitialized(streamedResponse([Uint8Array.of(0xef), Uint8Array.of(0xbb, 0xbf), encode("null")]))).rejects.toBeInstanceOf(InvalidReply);
  });

  it("stops reading and cancels the stream as soon as the body passes maxBytes", async () => {
    let cancelled = false;
    const pulled = { count: 0 };
    const response = streamedResponse([encode("    "), encode("    "), encode("    ")], { neverClose: true, onCancel: () => { cancelled = true; }, pulled });
    await expect(readInitialized(response, { maxBytes: 6 })).rejects.toBeInstanceOf(OversizeReply);
    expect(cancelled).toBe(true);
    expect(pulled.count).toBeLessThanOrEqual(3);
  });

  it("fails when the signal is already aborted, without accepting the body", async () => {
    const controller = new AbortController();
    controller.abort();
    let cancelled = false;
    await expect(readInitialized(streamedResponse([encode("null")], { onCancel: () => { cancelled = true; } }), { signal: controller.signal })).rejects.toThrow("target request aborted");
    expect(cancelled).toBe(true);
  });

  it("fails when the signal aborts while the body is still streaming", async () => {
    const controller = new AbortController();
    let cancelled = false;
    const pending = readInitialized(streamedResponse([encode("nu")], { neverClose: true, onCancel: () => { cancelled = true; } }), { signal: controller.signal });
    setTimeout(() => controller.abort(), 20);
    await expect(pending).rejects.toThrow("target request aborted");
    expect(cancelled).toBe(true);
  });

  it("fails when the deadline has already passed", async () => {
    await expect(readInitialized(streamedResponse([encode("null")]), { deadlineAt: Date.now() - 1 })).rejects.toThrow("target request aborted");
  });

  it("fails when the deadline passes while the body is still streaming", async () => {
    let cancelled = false;
    const pending = readInitialized(streamedResponse([encode("nu")], { neverClose: true, onCancel: () => { cancelled = true; } }), { deadlineAt: Date.now() + 30 });
    await expect(pending).rejects.toThrow("target request aborted");
    expect(cancelled).toBe(true);
  });

  it("fails when the stream errors part way through", async () => {
    await expect(readInitialized(streamedResponse([encode("nu")], { errorAfter: true }))).rejects.toThrow("stream broke");
  });

  it("fails when reading a body-less response is aborted", async () => {
    const response: McpResponse = { status: 202, body: null, arrayBuffer: async () => { throw new DOMException("aborted", "AbortError"); } };
    await expect(readInitialized(response)).rejects.toMatchObject({ name: "AbortError" });
  });

  it("does not apply to other methods: an HTTP 202 reply to tools/list is still rejected", async () => {
    for (const bytes of [bytesOf(""), bytesOf("null")]) {
      for (const response of [bufferedResponse(bytes), streamedResponse(bytes.byteLength ? [bytes] : [])]) {
        await expect(readMcpReply(response, {
          method: "tools/list",
          expectedId: "request-1",
          contentType: "application/json",
          maxBytes: 4096,
          invalid: () => new InvalidReply(),
          oversize: () => new OversizeReply(),
        })).rejects.toBeInstanceOf(InvalidReply);
      }
    }
  });

  it("does not apply to other statuses: an HTTP 200 null reply to notifications/initialized is still rejected", async () => {
    for (const response of [bufferedResponse(bytesOf("null"), 200), streamedResponse([bytesOf("null")], { status: 200 })]) {
      await expect(readInitialized(response)).rejects.toBeInstanceOf(InvalidReply);
    }
  });
});
