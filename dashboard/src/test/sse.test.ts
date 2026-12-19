import { describe, expect, it, vi } from "vitest";
import { EventStreamClient, SseParser } from "../api/sse";
import { mockEvents } from "./fixtures";

function streamFromChunks(chunks: string[]): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder();
  let index = 0;
  return new ReadableStream({
    pull(controller) {
      if (index < chunks.length) {
        controller.enqueue(encoder.encode(chunks[index]!));
        index += 1;
      } else {
        controller.close();
      }
    },
  });
}

describe("SseParser", () => {
  it("parses chunked frames, multi-line data, retry hints, and ignores comments", () => {
    const parser = new SseParser();
    const frames1 = parser.feed(': heartbeat\nretry: 2500\nid: 42\ndata: {"a":');
    expect(frames1).toHaveLength(0);

    const frames2 = parser.feed("1}\r\ndata: line2\r\n\r\n");
    expect(frames2).toHaveLength(1);
    expect(frames2[0]).toEqual({
      id: "42",
      event: undefined,
      data: '{"a":1}\nline2',
      retry: 2500,
    });
  });
});

describe("EventStreamClient", () => {
  it("streams events, updates Last-Event-ID, and sends Last-Event-ID on reconnect", async () => {
    const received: number[] = [];
    const seenHeaders: Array<Record<string, string>> = [];

    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (_url, init) => {
      const headers = (init?.headers ?? {}) as Record<string, string>;
      seenHeaders.push({ ...headers });
      if (seenHeaders.length === 1) {
        const body = streamFromChunks([`id: 10\ndata: ${JSON.stringify(mockEvents[0])}\n\n`]);
        return new Response(body, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }
      const body = streamFromChunks([`id: 11\ndata: ${JSON.stringify(mockEvents[1])}\n\n`]);
      return new Response(body, {
        status: 200,
        headers: { "Content-Type": "text/event-stream" },
      });
    });

    const client = new EventStreamClient({
      runId: "run-123",
      fetchImpl: fetchMock,
      initialRetryMs: 10,
      maxRetryMs: 20,
      onEvent: (ev) => {
        received.push(ev.sequence);
        if (received.length === 2) {
          client.stop();
        }
      },
    });

    client.start();

    await vi.waitFor(() => expect(received).toEqual([10, 11]), { timeout: 1000 });

    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(fetchMock.mock.calls[0]![0]).toBe("/v1/events?run=run-123");
    expect(fetchMock.mock.calls[0]![1]?.credentials).toBe("same-origin");
    expect(seenHeaders[0]!["Last-Event-ID"]).toBeUndefined();
    expect(seenHeaders[1]!["Last-Event-ID"]).toBe("10");
    expect(client.getLastEventId()).toBe(11);
  });

  it("stops immediately and notifies onUnauthorized on HTTP 401", async () => {
    const onUnauthorized = vi.fn();
    const states: string[] = [];
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status: 401 }));

    const client = new EventStreamClient({
      fetchImpl: fetchMock,
      initialRetryMs: 10,
      onEvent: vi.fn(),
      onStateChange: (s) => states.push(s),
      onUnauthorized,
    });

    client.start();

    await vi.waitFor(() => expect(onUnauthorized).toHaveBeenCalledTimes(1));
    expect(states).toContain("unauthorized");
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });
});
