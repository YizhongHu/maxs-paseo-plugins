const MAX_SSE_EVENTS = 1024;

function isRecord(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseRpcEnvelope(value, expectedId) {
  if (!isRecord(value) || value.jsonrpc !== "2.0") return undefined;
  if (expectedId !== undefined && value.id !== expectedId) return undefined;
  if (expectedId === undefined && value.id !== undefined) return undefined;
  const hasResult = Object.prototype.hasOwnProperty.call(value, "result");
  const hasError = Object.prototype.hasOwnProperty.call(value, "error");
  if (hasResult === hasError) return undefined;
  if (hasError) {
    if (!isRecord(value.error) || typeof value.error.code !== "number" || typeof value.error.message !== "string") return undefined;
    return { kind: "reply", result: undefined, definiteError: true };
  }
  return { kind: "reply", result: value.result };
}

function parseSseEvent(frame) {
  const data = frame.split(/\r?\n/)
    .filter((line) => line.startsWith("data:"))
    .map((line) => line.slice(5).replace(/^ /, ""))
    .join("\n");
  if (!data || data === "[DONE]") return undefined;
  try { return JSON.parse(data); } catch { return undefined; }
}

// Some MCP servers answer the notifications/initialized POST with HTTP 202 and a body such as
// `null` (for example Express `res.status(202).json(null)`). Accept only an empty body, a body of
// JSON whitespace, or a body that is exactly the JSON value null; reject everything else.
const JSON_WHITESPACE_ONLY = /^[ \t\n\r]*$/;

function isAcceptedInitializedBody(bytes) {
  if (bytes.byteLength === 0) return true;
  let text;
  // fatal rejects malformed UTF-8; ignoreBOM keeps a leading U+FEFF so it is rejected below rather
  // than silently stripped.
  try { text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes); } catch { return false; }
  if (text.charCodeAt(0) === 0xfeff) return false;
  if (JSON_WHITESPACE_ONLY.test(text)) return true;
  try { return JSON.parse(text) === null; } catch { return false; }
}

async function defaultReadChunk(reader, signal, deadlineAt) {
  if (signal?.aborted || (deadlineAt !== undefined && deadlineAt <= Date.now())) throw new Error("target request aborted");
  let timer;
  let onAbort;
  try {
    const abort = new Promise((_, reject) => {
      onAbort = () => reject(new Error("target request aborted"));
      signal?.addEventListener("abort", onAbort, { once: true });
      if (deadlineAt !== undefined) timer = setTimeout(() => reject(new Error("target request aborted")), Math.max(0, deadlineAt - Date.now()));
    });
    return await Promise.race([reader.read(), abort]);
  } finally {
    if (timer) clearTimeout(timer);
    if (onAbort) signal?.removeEventListener("abort", onAbort);
  }
}

export async function readMcpReply(response, { contentType, expectedId, method, maxBytes, readChunk = defaultReadChunk, signal, deadlineAt, invalid, oversize }) {
  const failInvalid = () => { throw invalid(); };
  const failOversize = () => { throw oversize(); };
  if (response.status === 202 && method === "notifications/initialized") {
    if (!response.body) {
      const raw = await response.arrayBuffer();
      if (raw.byteLength > maxBytes) failOversize();
      if (!isAcceptedInitializedBody(new Uint8Array(raw))) failInvalid();
    } else {
      const reader = response.body.getReader();
      const chunks = [];
      let totalBytes = 0;
      let done = false;
      try {
        while (true) {
          const next = await readChunk(reader, signal, deadlineAt);
          if (next.done) { done = true; break; }
          totalBytes += next.value.byteLength;
          if (totalBytes > maxBytes) failOversize();
          chunks.push(next.value);
        }
      } finally {
        if (!done) await reader.cancel().catch(() => {});
      }
      const bytes = new Uint8Array(totalBytes);
      let offset = 0;
      for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength; }
      if (!isAcceptedInitializedBody(bytes)) failInvalid();
    }
    return { kind: "empty" };
  }
  const isSse = contentType?.toLowerCase().includes("text/event-stream") === true;
  if (!response.body) {
    const raw = await response.arrayBuffer();
    if (raw.byteLength > maxBytes) failOversize();
    let value;
    try { value = JSON.parse(new TextDecoder().decode(raw)); } catch { failInvalid(); }
    const parsed = parseRpcEnvelope(value, expectedId);
    if (!parsed) failInvalid();
    return parsed;
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let totalBytes = 0;
  let text = "";
  let eventCount = 0;
  let done = false;
  try {
    while (true) {
      const next = await readChunk(reader, signal, deadlineAt);
      if (next.done) { done = true; break; }
      totalBytes += next.value.byteLength;
      if (totalBytes > maxBytes) failOversize();
      text += decoder.decode(next.value, { stream: true });
      if (!isSse) continue;
      while (true) {
        const separator = text.match(/\r?\n\r?\n/);
        if (!separator || separator.index === undefined) break;
        const frame = text.slice(0, separator.index);
        text = text.slice(separator.index + separator[0].length);
        eventCount += 1;
        if (eventCount > MAX_SSE_EVENTS) failOversize();
        const value = parseSseEvent(frame);
        if (value === undefined) continue;
        const parsed = parseRpcEnvelope(value, expectedId);
        if (parsed) return parsed;
      }
    }
    if (isSse) {
      if (text.trim()) {
        eventCount += 1;
        if (eventCount > MAX_SSE_EVENTS) failOversize();
        const value = parseSseEvent(text);
        const parsed = value === undefined ? undefined : parseRpcEnvelope(value, expectedId);
        if (parsed) return parsed;
      }
      failInvalid();
    }
    let value;
    try { value = JSON.parse(text); } catch { failInvalid(); }
    const parsed = parseRpcEnvelope(value, expectedId);
    if (!parsed) failInvalid();
    return parsed;
  } finally {
    if (!done) await reader.cancel().catch(() => {});
  }
}
