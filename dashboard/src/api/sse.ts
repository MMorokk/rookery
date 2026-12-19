import type { EventRecord } from "./types";

export type SseConnectionState =
  "connecting" | "live" | "reconnecting" | "unauthorized" | "disconnected";

export interface SseFrame {
  id?: string;
  event?: string;
  data: string;
  retry?: number;
}

/**
 * Incremental WHATWG Server-Sent Events parser.
 * Handles LF, CRLF, multi-line `data:` fields, `id:`, `event:`, `retry:`, and `:` comments.
 */
export class SseParser {
  private buffer = "";
  private currentId: string | undefined;
  private currentEvent: string | undefined;
  private dataLines: string[] = [];
  private retry: number | undefined;

  feed(chunk: string): SseFrame[] {
    this.buffer += chunk;
    const frames: SseFrame[] = [];
    let newlineIndex = this.findLineBreak(this.buffer);

    while (newlineIndex !== -1) {
      let line = this.buffer.slice(0, newlineIndex);
      if (this.buffer[newlineIndex] === "\r" && this.buffer[newlineIndex + 1] === "\n") {
        this.buffer = this.buffer.slice(newlineIndex + 2);
      } else {
        this.buffer = this.buffer.slice(newlineIndex + 1);
      }
      if (line.endsWith("\r")) {
        line = line.slice(0, -1);
      }

      if (line === "") {
        const frame = this.flush();
        if (frame) frames.push(frame);
      } else if (!line.startsWith(":")) {
        this.parseField(line);
      }

      newlineIndex = this.findLineBreak(this.buffer);
    }

    return frames;
  }

  private findLineBreak(text: string): number {
    for (let i = 0; i < text.length; i += 1) {
      const ch = text[i];
      if (ch === "\n" || ch === "\r") {
        // If trailing CR at end of chunk, wait for next chunk in case CRLF spans chunks.
        if (ch === "\r" && i === text.length - 1) return -1;
        return i;
      }
    }
    return -1;
  }

  private parseField(line: string): void {
    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }

    switch (field) {
      case "data":
        this.dataLines.push(value);
        break;
      case "id":
        if (!value.includes("\0")) {
          this.currentId = value;
        }
        break;
      case "event":
        this.currentEvent = value;
        break;
      case "retry": {
        if (/^\d+$/.test(value)) {
          this.retry = Number.parseInt(value, 10);
        }
        break;
      }
      default:
        break;
    }
  }

  private flush(): SseFrame | null {
    if (this.dataLines.length === 0) {
      this.currentEvent = undefined;
      return null;
    }
    const frame: SseFrame = {
      id: this.currentId,
      event: this.currentEvent,
      data: this.dataLines.join("\n"),
      retry: this.retry,
    };
    this.dataLines = [];
    this.currentEvent = undefined;
    this.retry = undefined;
    return frame;
  }
}

export interface EventStreamOptions {
  /** Base URL (default: "" for same-origin). */
  baseUrl?: string;
  /** Optional run filter (`GET /v1/events?run=...`). */
  runId?: string | null;
  /** Initial Last-Event-ID sequence cursor. */
  lastEventId?: number | null;
  /** Custom fetch implementation (for testing). */
  fetchImpl?: typeof fetch;
  /** Initial reconnect delay in ms (default: 1000). */
  initialRetryMs?: number;
  /** Max reconnect delay in ms (default: 15000). */
  maxRetryMs?: number;
  onEvent: (event: EventRecord) => void;
  onStateChange?: (state: SseConnectionState, lastEventId: number | null) => void;
  onUnauthorized?: () => void;
  onParseError?: (raw: string, error: unknown) => void;
}

/**
 * Same-origin SSE client for `GET /v1/events`.
 *
 * Uses `fetch` + `ReadableStream` rather than raw `EventSource` so that:
 * 1. HTTP 401 session expiry is detected immediately instead of silently looping.
 * 2. `Last-Event-ID` is always sent explicitly on reconnect/resume.
 * 3. Auth relies strictly on the same-origin HttpOnly cookie (never URL secrets).
 */
export class EventStreamClient {
  private readonly baseUrl: string;
  private readonly runId: string | null;
  private readonly fetchImpl: typeof fetch;
  private readonly initialRetryMs: number;
  private readonly maxRetryMs: number;
  private readonly onEvent: (event: EventRecord) => void;
  private readonly onStateChange?: (state: SseConnectionState, lastEventId: number | null) => void;
  private readonly onUnauthorized?: () => void;
  private readonly onParseError?: (raw: string, error: unknown) => void;

  private lastEventId: number | null;
  private controller: AbortController | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private stopped = false;
  private retryDelayMs: number;

  constructor(options: EventStreamOptions) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.runId = options.runId ?? null;
    this.fetchImpl = options.fetchImpl ?? ((input, init) => fetch(input, init));
    this.initialRetryMs = options.initialRetryMs ?? 1000;
    this.maxRetryMs = options.maxRetryMs ?? 15_000;
    this.retryDelayMs = this.initialRetryMs;
    this.lastEventId = options.lastEventId ?? null;
    this.onEvent = options.onEvent;
    this.onStateChange = options.onStateChange;
    this.onUnauthorized = options.onUnauthorized;
    this.onParseError = options.onParseError;
  }

  start(): void {
    this.stopped = false;
    void this.connect();
  }

  stop(): void {
    this.stopped = true;
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.controller) {
      this.controller.abort();
      this.controller = null;
    }
    this.onStateChange?.("disconnected", this.lastEventId);
  }

  getLastEventId(): number | null {
    return this.lastEventId;
  }

  private buildUrl(): string {
    const path = this.runId ? `/v1/events?run=${encodeURIComponent(this.runId)}` : "/v1/events";
    return `${this.baseUrl}${path}`;
  }

  private async connect(): Promise<void> {
    if (this.stopped) return;
    this.controller = new AbortController();
    const isReconnect = this.lastEventId !== null;
    this.onStateChange?.(isReconnect ? "reconnecting" : "connecting", this.lastEventId);

    const headers: Record<string, string> = {
      Accept: "text/event-stream",
    };
    if (this.lastEventId !== null) {
      headers["Last-Event-ID"] = String(this.lastEventId);
    }

    try {
      const response = await this.fetchImpl(this.buildUrl(), {
        method: "GET",
        credentials: "same-origin",
        cache: "no-store",
        headers,
        signal: this.controller.signal,
      });

      if (response.status === 401) {
        this.stopped = true;
        this.onStateChange?.("unauthorized", this.lastEventId);
        this.onUnauthorized?.();
        return;
      }

      if (!response.ok || !response.body) {
        this.scheduleReconnect();
        return;
      }

      this.retryDelayMs = this.initialRetryMs;
      this.onStateChange?.("live", this.lastEventId);

      const reader = response.body.getReader();
      const decoder = new TextDecoder("utf-8");
      const parser = new SseParser();

      while (!this.stopped) {
        const { done, value } = await reader.read();
        if (done) break;
        const chunk = decoder.decode(value, { stream: true });
        for (const frame of parser.feed(chunk)) {
          if (frame.retry !== undefined) {
            this.retryDelayMs = Math.min(Math.max(frame.retry, 250), this.maxRetryMs);
          }
          if (frame.id !== undefined && /^\d+$/.test(frame.id)) {
            this.lastEventId = Number.parseInt(frame.id, 10);
          }
          try {
            const parsed = JSON.parse(frame.data) as EventRecord;
            if (typeof parsed.sequence === "number") {
              this.lastEventId = Math.max(this.lastEventId ?? 0, parsed.sequence);
            }
            this.onEvent(parsed);
          } catch (err) {
            this.onParseError?.(frame.data, err);
          }
        }
      }

      if (!this.stopped) {
        this.scheduleReconnect();
      }
    } catch {
      if (!this.stopped) {
        this.scheduleReconnect();
      }
    }
  }

  private scheduleReconnect(): void {
    if (this.stopped) return;
    this.onStateChange?.("reconnecting", this.lastEventId);
    const delay = this.retryDelayMs;
    this.retryDelayMs = Math.min(this.retryDelayMs * 2, this.maxRetryMs);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.connect();
    }, delay);
  }
}
