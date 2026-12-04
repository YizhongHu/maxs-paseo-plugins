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
      if (raw.byteLength > maxBytes || raw.byteLength !== 0) failInvalid();
    } else {
      const reader = response.body.getReader();
      let totalBytes = 0;
      let done = false;
      try {
        while (true) {
          const next = await readChunk(reader, signal, deadlineAt);
          if (next.done) { done = true; break; }
          totalBytes += next.value.byteLength;
          if (totalBytes > maxBytes || totalBytes !== 0) failInvalid();
        }
      } finally {
        if (!done) await reader.cancel().catch(() => {});
      }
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
