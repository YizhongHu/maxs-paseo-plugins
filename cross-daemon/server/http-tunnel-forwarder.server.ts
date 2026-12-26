import { randomUUID } from "node:crypto";
import { request as httpRequest, type ClientRequest, type IncomingMessage, type OutgoingHttpHeaders } from "node:http";
import { request as httpsRequest } from "node:https";
import {
  HTTP_TUNNEL_DEFAULT_STREAM_IDLE_TIMEOUT_MS,
  HTTP_TUNNEL_MAX_STREAM_WAIT_MS,
  HTTP_TUNNEL_PROTOCOL_VERSION,
  tunnelHttpCloseInputSchema,
  tunnelHttpInputSchema,
  tunnelHttpPullInputSchema,
  type HttpHeaderPair,
  type LocalTunnelConfig,
  type TunnelErrorCode,
  type TunnelHttpOutput,
  type TunnelHttpPullOutput,
} from "../shared/http-tunnel.shared";
import { isPeerAllowed } from "../shared/peer-access.shared";
import type { CrossDaemonSettings } from "../shared/cross-daemon.shared";
import {
  filterForwardHeaders,
  filterIncomingPairHeaders,
  HttpTunnelConfigError,
  readLocalTunnelConfig,
  resolveTunnelTargetUrl,
} from "./http-tunnel-config.server";

const DEFAULT_STREAM_COALESCE_MS = 30;
const DEFAULT_NON_SSE_STREAM_THRESHOLD_MS = 250;
const STREAM_IMMEDIATE_THRESHOLD_BYTES = 256 * 1024;
const DEFAULT_STREAM_BUFFER_LIMIT_BYTES = 4 * 1024 * 1024;
const MAX_ACTIVE_STREAMS = 256;

export interface HttpTunnelForwarderOptions {
  stateDir: Promise<string>;
  readSwitchedOnSettings(): Promise<CrossDaemonSettings | null>;
  assertLocalCompatibility?: () => Promise<void>;
  readConfig?: (stateDir: string) => LocalTunnelConfig;
  streamCoalesceMs?: number;
  nonSseStreamThresholdMs?: number;
  streamIdleTimeoutMs?: number;
  streamBufferLimitBytes?: number;
  now?: () => number;
}

interface ActiveStream {
  streamId: string;
  callerServerId: string;
  routeName: string;
  isSse: boolean;
  deadlineAt: number;
  totalBytes: number;
  maxResponseBytes: number;
  upstreamReq: ClientRequest;
  upstreamRes: IncomingMessage;
  chunks: Buffer[];
  queuedBytes: number;
  ended: boolean;
  errorStatus: number | null;
  errorCode: TunnelErrorCode | null;
  errorMessage: string | null;
  waiter: { resolve: () => void } | null;
  idleTimer: ReturnType<typeof setTimeout> | null;
  dataIdleTimer: ReturnType<typeof setTimeout> | null;
  deadlineTimer: ReturnType<typeof setTimeout> | null;
  closed: boolean;
}

function decodedBase64ByteLength(b64: string): number {
  if (b64.length === 0) return 0;
  let padding = 0;
  if (b64.endsWith("==")) padding = 2;
  else if (b64.endsWith("=")) padding = 1;
  return Math.floor((b64.length * 3) / 4) - padding;
}

function pairsToOutgoingHeaders(pairs: readonly HttpHeaderPair[], bodyLength: number, method: string): OutgoingHttpHeaders {
  const headers = Object.create(null) as Record<string, string | string[]>;
  for (const [name, value] of pairs) {
    const existing = headers[name];
    if (existing === undefined) headers[name] = value;
    else if (Array.isArray(existing)) existing.push(value);
    else headers[name] = [existing, value];
  }
  if (bodyLength > 0 || method === "POST" || method === "PUT" || method === "PATCH") {
    headers["content-length"] = String(bodyLength);
  }
  return headers as OutgoingHttpHeaders;
}

function errorReply(requestId: string, status: number, code: TunnelErrorCode, message: string): TunnelHttpOutput {
  return { kind: "error", requestId, status, code, message };
}

function pullErrorReply(requestId: string, status: number, code: TunnelErrorCode, message: string): TunnelHttpPullOutput {
  return { kind: "error", requestId, status, code, message };
}

export function createHttpTunnelForwarder(options: HttpTunnelForwarderOptions) {
  const loadConfig = options.readConfig ?? readLocalTunnelConfig;
  const streamCoalesceMs = options.streamCoalesceMs ?? DEFAULT_STREAM_COALESCE_MS;
  const nonSseStreamThresholdMs = options.nonSseStreamThresholdMs ?? DEFAULT_NON_SSE_STREAM_THRESHOLD_MS;
  const streamIdleTimeoutMs = options.streamIdleTimeoutMs ?? HTTP_TUNNEL_DEFAULT_STREAM_IDLE_TIMEOUT_MS;
  const streamBufferLimitBytes = options.streamBufferLimitBytes ?? DEFAULT_STREAM_BUFFER_LIMIT_BYTES;
  const now = options.now ?? Date.now;

  const activeStreams = new Map<string, ActiveStream>();
  const inflightRequests = new Set<() => void>();
  let disposed = false;

  const wakeStream = (stream: ActiveStream) => {
    const waiter = stream.waiter;
    if (!waiter) return;
    stream.waiter = null;
    waiter.resolve();
  };

  const cleanupStream = (stream: ActiveStream) => {
    if (stream.closed) return;
    stream.closed = true;
    if (stream.idleTimer) {
      clearTimeout(stream.idleTimer);
      stream.idleTimer = null;
    }
    if (stream.dataIdleTimer) {
      clearTimeout(stream.dataIdleTimer);
      stream.dataIdleTimer = null;
    }
    if (stream.deadlineTimer) {
      clearTimeout(stream.deadlineTimer);
      stream.deadlineTimer = null;
    }
    activeStreams.delete(stream.streamId);
    stream.upstreamReq.destroy();
    wakeStream(stream);
  };

  const failStream = (
    stream: ActiveStream,
    status: number,
    code: TunnelErrorCode,
    message: string,
    discardChunks = false,
  ) => {
    if (stream.closed || stream.ended || stream.errorMessage) return;
    stream.errorStatus = status;
    stream.errorCode = code;
    stream.errorMessage = message;
    stream.ended = true;
    if (discardChunks) {
      stream.chunks.length = 0;
      stream.queuedBytes = 0;
    }
    if (stream.dataIdleTimer) {
      clearTimeout(stream.dataIdleTimer);
      stream.dataIdleTimer = null;
    }
    if (stream.deadlineTimer) {
      clearTimeout(stream.deadlineTimer);
      stream.deadlineTimer = null;
    }
    stream.upstreamReq.destroy();
    wakeStream(stream);
  };

  const resetStreamIdleTimer = (stream: ActiveStream) => {
    if (stream.idleTimer) clearTimeout(stream.idleTimer);
    stream.idleTimer = setTimeout(() => {
      cleanupStream(stream);
    }, streamIdleTimeoutMs);
  };

  const resetStreamDataIdleTimer = (stream: ActiveStream) => {
    if (stream.dataIdleTimer) clearTimeout(stream.dataIdleTimer);
    stream.dataIdleTimer = setTimeout(() => {
      failStream(stream, 504, "timeout", "Tunnel target stream timed out");
    }, streamIdleTimeoutMs);
  };

  const authorizeRoute = async (
    callerServerId: string,
    routeName: string,
  ): Promise<
    | { ok: true; route: LocalTunnelConfig["routes"][number] }
    | { ok: false; status: number; code: TunnelErrorCode; message: string }
  > => {
    if (disposed) return { ok: false, status: 503, code: "unavailable", message: "HTTP tunnel is stopped" };
    if (options.assertLocalCompatibility) {
      try {
        await options.assertLocalCompatibility();
      } catch {
        return { ok: false, status: 503, code: "version-mismatch", message: "Relay carrier compatibility check failed" };
      }
    }
    const switchedOn = await options.readSwitchedOnSettings();
    if (!switchedOn) {
      return { ok: false, status: 503, code: "unavailable", message: "Cross-daemon is switched off" };
    }
    let config: LocalTunnelConfig;
    try {
      config = loadConfig(await options.stateDir);
    } catch (error) {
      if (error instanceof HttpTunnelConfigError) {
        console.error(`cross-daemon: ${error.message}`);
      }
      return { ok: false, status: 503, code: "unavailable", message: "HTTP tunnel configuration is unavailable" };
    }
    if (!config.enabled) {
      return { ok: false, status: 503, code: "unavailable", message: "HTTP tunnel is disabled" };
    }
    const route = config.routes.find((candidate) => candidate.name === routeName);
    if (!route || !route.enabled) {
      return { ok: false, status: 404, code: "not-found", message: "Tunnel route is unknown or disabled" };
    }
    if (!route.allowedPeers.includes(callerServerId) || !isPeerAllowed(switchedOn, callerServerId, "inbound")) {
      return { ok: false, status: 403, code: "forbidden", message: "Caller peer is not authorized for this tunnel route" };
    }
    return { ok: true, route };
  };

  async function handleHttp(rawInput: unknown): Promise<TunnelHttpOutput> {
    const parsed = tunnelHttpInputSchema.safeParse(rawInput);
    const fallbackRequestId =
      typeof rawInput === "object" && rawInput !== null && typeof Reflect.get(rawInput, "requestId") === "string"
        ? (Reflect.get(rawInput, "requestId") as string)
        : "00000000-0000-4000-8000-000000000000";
    if (!parsed.success) {
      return errorReply(fallbackRequestId, 400, "malformed", "Invalid tunnel HTTP request");
    }
    const input = parsed.data;
    if (input.protocolVersion !== HTTP_TUNNEL_PROTOCOL_VERSION) {
      return errorReply(input.requestId, 400, "version-mismatch", "Unsupported tunnel protocol version");
    }

    const auth = await authorizeRoute(input.callerServerId, input.target);
    if (!auth.ok) return errorReply(input.requestId, auth.status, auth.code, auth.message);
    const { route } = auth;

    if (decodedBase64ByteLength(input.bodyBase64) > route.maxRequestBytes) {
      return errorReply(input.requestId, 413, "oversize", "Tunnel request body exceeds route limit");
    }
    const body = Buffer.from(input.bodyBase64, "base64");
    if (body.byteLength > route.maxRequestBytes) {
      return errorReply(input.requestId, 413, "oversize", "Tunnel request body exceeds route limit");
    }

    let targetUrl: URL;
    try {
      targetUrl = resolveTunnelTargetUrl(route.targetUrl, input.path);
    } catch {
      return errorReply(input.requestId, 400, "malformed", "Invalid tunnel request path");
    }

    const effectiveDeadlineMs = Math.min(input.deadlineMs, route.deadlineMs);
    const deadlineAt = now() + effectiveDeadlineMs;
    const effectiveMaxResponseBytes = Math.min(input.maxResponseBytes, route.maxResponseBytes);
    const outgoingHeaders = pairsToOutgoingHeaders(filterIncomingPairHeaders(input.headers), body.byteLength, input.method);
    const doRequest = targetUrl.protocol === "https:" ? httpsRequest : httpRequest;

    return new Promise<TunnelHttpOutput>((resolve) => {
      let settled = false;
      let promotedStream: ActiveStream | null = null;
      let upstreamReq: ClientRequest | null = null;
      let promoteTimer: ReturnType<typeof setTimeout> | null = null;
      const chunks: Buffer[] = [];
      let totalBytes = 0;
      let responseEnded = false;

      const clearTimers = () => {
        clearTimeout(deadlineTimer);
        if (promoteTimer) {
          clearTimeout(promoteTimer);
          promoteTimer = null;
        }
      };

      const finishOnce = (reply: TunnelHttpOutput) => {
        if (settled) return;
        settled = true;
        inflightRequests.delete(abortInflight);
        clearTimers();
        resolve(reply);
      };

      const abortInflight = () => {
        if (!settled) {
          upstreamReq?.destroy();
          finishOnce(errorReply(input.requestId, 503, "unavailable", "Tunnel request aborted"));
        }
      };
      inflightRequests.add(abortInflight);

      const deadlineTimer = setTimeout(() => {
        if (settled || promotedStream) return;
        upstreamReq?.destroy();
        finishOnce(errorReply(input.requestId, 504, "timeout", "Tunnel target request timed out"));
      }, effectiveDeadlineMs);

      try {
        upstreamReq = doRequest(
          targetUrl,
          {
            method: input.method,
            headers: outgoingHeaders,
          },
          (res) => {
            const status = res.statusCode ?? 502;
            const contentType = String(res.headers["content-type"] ?? "").toLowerCase();
            const isSse = contentType.includes("text/event-stream");
            const isBodylessStatus = status === 204 || status === 304 || input.method === "HEAD";

            const promoteToStream = () => {
              if (settled || promotedStream || responseEnded || !upstreamReq) return;
              if (activeStreams.size >= MAX_ACTIVE_STREAMS) {
                upstreamReq.destroy();
                finishOnce(errorReply(input.requestId, 503, "unavailable", "Too many active tunnel streams"));
                return;
              }
              const streamId = randomUUID();
              const initial = chunks.length > 0 ? Buffer.concat(chunks, totalBytes) : Buffer.alloc(0);
              chunks.length = 0;
              const stream: ActiveStream = {
                streamId,
                callerServerId: input.callerServerId,
                routeName: route.name,
                isSse,
                deadlineAt,
                totalBytes,
                maxResponseBytes: effectiveMaxResponseBytes,
                upstreamReq,
                upstreamRes: res,
                chunks: [],
                queuedBytes: 0,
                ended: false,
                errorStatus: null,
                errorCode: null,
                errorMessage: null,
                waiter: null,
                idleTimer: null,
                dataIdleTimer: null,
                deadlineTimer: null,
                closed: false,
              };
              activeStreams.set(streamId, stream);
              promotedStream = stream;
              resetStreamIdleTimer(stream);
              resetStreamDataIdleTimer(stream);
              if (!isSse) {
                const remainingBudgetMs = Math.max(1, deadlineAt - now());
                stream.deadlineTimer = setTimeout(() => {
                  failStream(stream, 504, "timeout", "Tunnel target request timed out", true);
                }, remainingBudgetMs);
              }
              finishOnce({
                kind: "stream",
                requestId: input.requestId,
                streamId,
                status,
                headers: filterForwardHeaders(res.rawHeaders, { dropContentLength: true }),
                chunkBase64: initial.toString("base64"),
                done: false,
              });
            };

            res.on("data", (chunk: Buffer) => {
              if (promotedStream) {
                if (promotedStream.ended || promotedStream.closed) return;
                resetStreamDataIdleTimer(promotedStream);
                promotedStream.totalBytes += chunk.byteLength;
                if (!promotedStream.isSse && promotedStream.totalBytes > promotedStream.maxResponseBytes) {
                  failStream(promotedStream, 502, "oversize", "Target response exceeds size limit", true);
                  return;
                }
                promotedStream.chunks.push(chunk);
                promotedStream.queuedBytes += chunk.byteLength;
                if (promotedStream.queuedBytes >= streamBufferLimitBytes) {
                  res.pause();
                }
                wakeStream(promotedStream);
                return;
              }
              if (settled) return;
              totalBytes += chunk.byteLength;
              if (totalBytes > effectiveMaxResponseBytes) {
                upstreamReq?.destroy();
                finishOnce(errorReply(input.requestId, 502, "oversize", "Target response exceeds size limit"));
                return;
              }
              chunks.push(chunk);
              if (isSse && totalBytes >= STREAM_IMMEDIATE_THRESHOLD_BYTES) {
                promoteToStream();
              }
            });

            res.on("end", () => {
              responseEnded = true;
              if (promotedStream) {
                if (promotedStream.dataIdleTimer) {
                  clearTimeout(promotedStream.dataIdleTimer);
                  promotedStream.dataIdleTimer = null;
                }
                if (promotedStream.deadlineTimer) {
                  clearTimeout(promotedStream.deadlineTimer);
                  promotedStream.deadlineTimer = null;
                }
                promotedStream.ended = true;
                wakeStream(promotedStream);
                return;
              }
              if (settled) return;
              const bodyBuf = chunks.length > 0 ? Buffer.concat(chunks, totalBytes) : Buffer.alloc(0);
              const filteredHeaders = filterForwardHeaders(res.rawHeaders, {
                dropContentLength: !isBodylessStatus,
              });
              finishOnce({
                kind: "complete",
                requestId: input.requestId,
                status,
                headers: filteredHeaders,
                bodyBase64: bodyBuf.toString("base64"),
              });
            });

            res.on("error", () => {
              if (promotedStream) {
                failStream(promotedStream, 502, "upstream-error", "Upstream response stream failed");
                return;
              }
              finishOnce(errorReply(input.requestId, 502, "upstream-error", "Target response stream failed"));
            });

            res.on("close", () => {
              if (responseEnded) return;
              if (promotedStream) {
                failStream(promotedStream, 502, "upstream-error", "Upstream response stream closed unexpectedly");
                return;
              }
              finishOnce(errorReply(input.requestId, 502, "upstream-error", "Target response closed unexpectedly"));
            });

            if (!isBodylessStatus) {
              if (isSse) {
                promoteTimer = setTimeout(() => {
                  promoteToStream();
                }, Math.min(streamCoalesceMs, Math.max(1, effectiveDeadlineMs - 1)));
              } else if (nonSseStreamThresholdMs < effectiveDeadlineMs) {
                promoteTimer = setTimeout(() => {
                  if (chunks.length > 0) {
                    promoteToStream();
                  }
                }, nonSseStreamThresholdMs);
              }
            }
          },
        );

        upstreamReq.on("error", () => {
          if (promotedStream) {
            failStream(promotedStream, 502, "upstream-error", "Target connection failed");
            return;
          }
          finishOnce(errorReply(input.requestId, 502, "upstream-error", "Target unreachable"));
        });

        if (body.byteLength > 0) upstreamReq.write(body);
        upstreamReq.end();
      } catch {
        upstreamReq?.destroy();
        finishOnce(errorReply(input.requestId, 400, "malformed", "Invalid tunnel HTTP headers"));
      }
    });
  }

  async function handlePull(rawInput: unknown): Promise<TunnelHttpPullOutput> {
    const parsed = tunnelHttpPullInputSchema.safeParse(rawInput);
    const fallbackRequestId =
      typeof rawInput === "object" && rawInput !== null && typeof Reflect.get(rawInput, "requestId") === "string"
        ? (Reflect.get(rawInput, "requestId") as string)
        : "00000000-0000-4000-8000-000000000000";
    if (!parsed.success) {
      return pullErrorReply(fallbackRequestId, 400, "malformed", "Invalid tunnel stream pull request");
    }
    const input = parsed.data;
    if (input.protocolVersion !== HTTP_TUNNEL_PROTOCOL_VERSION) {
      return pullErrorReply(input.requestId, 400, "version-mismatch", "Unsupported tunnel protocol version");
    }
    const stream = activeStreams.get(input.streamId);
    if (!stream || stream.closed) {
      return pullErrorReply(input.requestId, 404, "not-found", "Tunnel stream not found or closed");
    }
    if (stream.callerServerId !== input.callerServerId) {
      return pullErrorReply(input.requestId, 403, "forbidden", "Caller peer does not own this tunnel stream");
    }

    const auth = await authorizeRoute(input.callerServerId, stream.routeName);
    if (!auth.ok) {
      cleanupStream(stream);
      return pullErrorReply(input.requestId, auth.status, auth.code, auth.message);
    }

    resetStreamIdleTimer(stream);

    const drainChunks = (): TunnelHttpPullOutput | null => {
      if (stream.errorMessage && (stream.errorCode === "oversize" || stream.errorCode === "timeout")) {
        const status = stream.errorStatus ?? 502;
        const code = stream.errorCode;
        const message = stream.errorMessage;
        cleanupStream(stream);
        return pullErrorReply(input.requestId, status, code, message);
      }
      if (stream.chunks.length > 0) {
        const combined = Buffer.concat(stream.chunks, stream.queuedBytes);
        stream.chunks.length = 0;
        stream.queuedBytes = 0;
        if (!stream.ended && !stream.closed) {
          stream.upstreamRes.resume();
        }
        const done = stream.ended && !stream.errorMessage;
        if (stream.ended && !stream.errorMessage) {
          cleanupStream(stream);
        }
        return {
          kind: "chunk",
          requestId: input.requestId,
          chunkBase64: combined.toString("base64"),
          done,
        };
      }
      if (stream.errorMessage) {
        const status = stream.errorStatus ?? 502;
        const code = stream.errorCode ?? "upstream-error";
        const message = stream.errorMessage;
        cleanupStream(stream);
        return pullErrorReply(input.requestId, status, code, message);
      }
      if (stream.ended) {
        cleanupStream(stream);
        return {
          kind: "chunk",
          requestId: input.requestId,
          chunkBase64: "",
          done: true,
        };
      }
      return null;
    };

    const immediate = drainChunks();
    if (immediate) return immediate;

    let waitMs = Math.min(input.waitMs, HTTP_TUNNEL_MAX_STREAM_WAIT_MS);
    if (!stream.isSse) {
      const remaining = Math.max(0, stream.deadlineAt - now());
      waitMs = Math.min(waitMs, remaining + 5);
    }
    if (waitMs > 0 && !stream.closed) {
      await new Promise<void>((resolve) => {
        if (stream.waiter) {
          const prev = stream.waiter;
          stream.waiter = null;
          prev.resolve();
        }
        const timer = setTimeout(() => {
          if (stream.waiter?.resolve === finishWait) stream.waiter = null;
          resolve();
        }, waitMs);
        const finishWait = () => {
          clearTimeout(timer);
          resolve();
        };
        stream.waiter = { resolve: finishWait };
      });
    }

    if (!stream.isSse && !stream.closed && !stream.ended && now() >= stream.deadlineAt) {
      failStream(stream, 504, "timeout", "Tunnel target request timed out", true);
    }

    if (disposed || (stream.closed && !stream.ended && stream.chunks.length === 0 && !stream.errorMessage)) {
      return pullErrorReply(input.requestId, 503, "unavailable", "Tunnel stream closed");
    }

    const ready = drainChunks();
    if (ready) return ready;

    return {
      kind: "chunk",
      requestId: input.requestId,
      chunkBase64: "",
      done: false,
    };
  }

  function handleClose(rawInput: unknown): { closed: boolean } {
    const parsed = tunnelHttpCloseInputSchema.safeParse(rawInput);
    if (!parsed.success || parsed.data.protocolVersion !== HTTP_TUNNEL_PROTOCOL_VERSION) {
      return { closed: false };
    }
    const stream = activeStreams.get(parsed.data.streamId);
    if (!stream || stream.callerServerId !== parsed.data.callerServerId) {
      return { closed: false };
    }
    cleanupStream(stream);
    return { closed: true };
  }

  function stopAllActive(): void {
    for (const abort of [...inflightRequests]) abort();
    for (const stream of [...activeStreams.values()]) cleanupStream(stream);
  }

  function dispose(): void {
    disposed = true;
    stopAllActive();
  }

  return {
    handleHttp,
    handlePull,
    handleClose,
    stopAllActive,
    dispose,
    activeStreamCount: () => activeStreams.size,
  };
}
