export interface McpReply {
  kind: "empty" | "reply";
  result?: unknown;
  definiteError?: boolean;
}

export interface McpResponse {
  status?: number;
  body?: ReadableStream<Uint8Array> | null;
  arrayBuffer(): Promise<ArrayBuffer>;
}

export function readMcpReply(
  response: McpResponse,
  options: {
    contentType?: string;
    expectedId?: string;
    method: string;
    maxBytes: number;
    signal?: AbortSignal;
    deadlineAt?: number;
    readChunk?: (reader: ReadableStreamDefaultReader<Uint8Array>, signal?: AbortSignal, deadlineAt?: number) => Promise<ReadableStreamReadResult<Uint8Array>>;
    invalid: () => Error;
    oversize: () => Error;
  },
): Promise<McpReply>;
