import { describe, expect, it, vi } from "vitest";
import { ApiClientError, OperatorApiClient } from "../api/client";
import { computeLineDiff, formatMoney } from "../api/format";

describe("OperatorApiClient", () => {
  it("invokes onUnauthorized on 401 for protected endpoints", async () => {
    const onUnauthorized = vi.fn();
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ code: "unauthorized", message: "Missing session cookie" }), {
        status: 401,
        headers: { "Content-Type": "application/json" },
      }),
    );
    const client = new OperatorApiClient({ fetchImpl: fetchMock, onUnauthorized });

    await expect(client.listRuns()).rejects.toBeInstanceOf(ApiClientError);
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
  });

  it("encodes path parameters and sends same-origin credentials", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(
        JSON.stringify({ profile: "a/b", status: { state: "unverified" }, identity: null }),
        {
          status: 200,
          headers: { "Content-Type": "application/json" },
        },
      ),
    );
    const client = new OperatorApiClient({ fetchImpl: fetchMock });

    await client.verifyProfile("a/b");
    expect(fetchMock).toHaveBeenCalledWith(
      "/v1/profiles/a%2Fb/verify",
      expect.objectContaining({
        method: "POST",
        credentials: "same-origin",
      }),
    );
  });
});

describe("formatting helpers", () => {
  it("formats micro-unit money accurately", () => {
    expect(formatMoney({ currency: "USD", micros: 1_500_000 })).toBe("USD 1.50");
    expect(formatMoney({ currency: "USD", micros: 12_500 })).toBe("USD 0.0125");
  });

  it("computes deterministic line diffs", () => {
    const diff = computeLineDiff(["a", "b", "c"], ["a", "x", "c", "d"]);
    expect(diff).toEqual([
      { kind: "same", text: "a" },
      { kind: "removed", text: "b" },
      { kind: "added", text: "x" },
      { kind: "same", text: "c" },
      { kind: "added", text: "d" },
    ]);
  });
});
