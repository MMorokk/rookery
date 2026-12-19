import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { OperatorApiClient } from "../api/client";
import { AuthBootstrap } from "../components/AuthBootstrap";

describe("AuthBootstrap", () => {
  afterEach(() => {
    window.history.replaceState(null, "", "/");
  });

  it("posts the single-use code in the JSON body (never URL) and clears the input", async () => {
    const user = userEvent.setup();
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );
    const onAuthenticated = vi.fn();
    const client = new OperatorApiClient({ fetchImpl: fetchMock });

    render(<AuthBootstrap client={client} onAuthenticated={onAuthenticated} />);

    const input = screen.getByLabelText("Bootstrap code");
    await user.type(input, "one-time-code-xyz");
    await user.click(screen.getByRole("button", { name: "Start operator session" }));

    await waitFor(() => expect(onAuthenticated).toHaveBeenCalledTimes(1));

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0]!;
    expect(url).toBe("/v1/auth/bootstrap");
    expect(String(url)).not.toContain("one-time-code-xyz");
    expect(init?.method).toBe("POST");
    expect(init?.credentials).toBe("same-origin");
    expect(init?.body).toBe(JSON.stringify({ code: "one-time-code-xyz" }));
    expect((input as HTMLInputElement).value).toBe("");
  });

  it("rejects and scrubs secrets passed via URL query string or fragment", () => {
    window.history.replaceState(null, "", "/?code=leaked-secret&keep=1#token=bad");
    const fetchMock = vi.fn<typeof fetch>();
    const client = new OperatorApiClient({ fetchImpl: fetchMock });

    render(<AuthBootstrap client={client} onAuthenticated={vi.fn()} />);

    expect(screen.getByRole("alert")).toHaveTextContent(/never accepted in query strings/i);
    expect(window.location.search).toBe("?keep=1");
    expect(window.location.hash).toBe("");
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("displays daemon error messages on rejected/expired bootstrap codes", async () => {
    const user = userEvent.setup();
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(JSON.stringify({ code: "unauthorized", message: "Bootstrap code expired" }), {
        status: 401,
        headers: { "Content-Type": "application/json" },
      }),
    );
    const onUnauthorized = vi.fn();
    const client = new OperatorApiClient({ fetchImpl: fetchMock, onUnauthorized });

    render(<AuthBootstrap client={client} onAuthenticated={vi.fn()} />);

    await user.type(screen.getByLabelText("Bootstrap code"), "expired-code");
    await user.click(screen.getByRole("button", { name: "Start operator session" }));

    expect(await screen.findByRole("alert")).toHaveTextContent("Bootstrap code expired");
    // 401 on bootstrap itself must not recurse into onUnauthorized.
    expect(onUnauthorized).not.toHaveBeenCalled();
  });
});
