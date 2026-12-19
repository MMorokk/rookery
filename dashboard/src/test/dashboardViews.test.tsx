import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { App } from "../App";
import {
  APPROVAL_ID,
  PLAN_ID,
  QUESTION_ID,
  RUN_ID,
  TASK_IMPL_ID,
  WORKER_DEV_ID,
  XSS_PAYLOAD,
  mockDaemonStatus,
  mockDecisions,
  mockDoctor,
  mockEvents,
  mockModels,
  mockPendingApproval,
  mockPlanView,
  mockProfiles,
  mockRoutes,
  mockRoutingExplanation,
  mockRun,
  mockRunStatus,
  mockRunUsage,
  mockSimResponse,
} from "./fixtures";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function createMockDaemonFetch(options?: { startAuthenticated?: boolean }) {
  let authenticated = options?.startAuthenticated ?? true;
  let runState = mockRun.state;
  const approvals = [structuredClone(mockPendingApproval)];
  const planView = structuredClone(mockPlanView);
  const requests: Array<{ method: string; url: string; body?: unknown }> = [];

  const fetchImpl = vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
    const url = String(input);
    const method = (init?.method ?? "GET").toUpperCase();
    const parsedBody =
      typeof init?.body === "string" && init.body.length > 0 ? JSON.parse(init.body) : undefined;
    requests.push({ method, url, body: parsedBody });

    if (method === "POST" && url === "/v1/auth/bootstrap") {
      if ((parsedBody as { code?: string })?.code === "valid-bootstrap-code") {
        authenticated = true;
        return jsonResponse({ ok: true });
      }
      return jsonResponse({ code: "unauthorized", message: "Invalid code" }, 401);
    }

    if (!authenticated) {
      return jsonResponse({ code: "unauthorized", message: "Session required" }, 401);
    }

    if (url.startsWith("/v1/events")) {
      const encoder = new TextEncoder();
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(encoder.encode(`id: 10\ndata: ${JSON.stringify(mockEvents[0])}\n\n`));
          controller.enqueue(encoder.encode(`id: 11\ndata: ${JSON.stringify(mockEvents[1])}\n\n`));
          // Keep stream open until aborted.
        },
      });
      return new Response(stream, {
        status: 200,
        headers: { "Content-Type": "text/event-stream" },
      });
    }

    if (method === "GET" && url === "/v1/daemon/status") {
      return jsonResponse(mockDaemonStatus);
    }
    if (method === "GET" && url === "/v1/doctor") {
      return jsonResponse(mockDoctor);
    }
    if (method === "GET" && url.startsWith("/v1/runs?")) {
      return jsonResponse({ runs: [{ ...mockRun, state: runState }] });
    }
    if (method === "GET" && url === `/v1/runs/${RUN_ID}`) {
      return jsonResponse({
        ...mockRunStatus,
        run: { ...mockRun, state: runState },
        pending_approvals: approvals.filter((a) => a.state === "pending"),
      });
    }
    if (method === "POST" && url === `/v1/runs/${RUN_ID}/pause`) {
      runState = "paused";
      return jsonResponse({
        run: { ...mockRun, state: runState },
        message: "Run paused by operator",
      });
    }
    if (method === "POST" && url === `/v1/runs/${RUN_ID}/agents/${WORKER_DEV_ID}/messages`) {
      return jsonResponse({
        message_id: "msg-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e99",
        state: "pending",
        inserted: true,
      });
    }
    if (method === "GET" && url.startsWith(`/v1/runs/${RUN_ID}/logs`)) {
      return jsonResponse({ events: mockEvents, next_after: 11 });
    }
    if (method === "GET" && url === `/v1/runs/${RUN_ID}/usage`) {
      return jsonResponse(mockRunUsage);
    }
    if (method === "GET" && url === `/v1/runs/${RUN_ID}/decisions`) {
      return jsonResponse({ decisions: mockDecisions });
    }
    if (method === "GET" && url === `/v1/runs/${RUN_ID}/tasks/${TASK_IMPL_ID}/routing`) {
      return jsonResponse(mockRoutingExplanation);
    }
    if (method === "POST" && url === "/v1/routing/simulate") {
      return jsonResponse(mockSimResponse);
    }
    if (method === "GET" && url === `/v1/plans/${PLAN_ID}`) {
      return jsonResponse(planView);
    }
    if (method === "POST" && url === `/v1/plans/${PLAN_ID}/questions/${QUESTION_ID}/answer`) {
      const q = planView.questions[0]!;
      q.answer = {
        text: (parsedBody as { answer: string }).answer,
        answered_by: { type: "operator" },
        answered_at: "2026-12-18T00:16:00.000Z",
      };
      planView.blocked_reason = null;
      return jsonResponse({ question_id: QUESTION_ID, question: q });
    }
    if (method === "POST" && url === `/v1/plans/${PLAN_ID}/approve`) {
      planView.plan.state = "approved";
      return jsonResponse({
        approval_id: "approval-plan-2",
        approval: {
          id: "approval-plan-2",
          run_id: RUN_ID,
          subject: {
            kind: "plan_revision",
            plan_id: PLAN_ID,
            revision: 2,
            digest: planView.revisions[1]!.digest,
          },
          state: "granted",
          requested_at: "2026-12-18T00:16:10.000Z",
          resolved_by: { type: "operator" },
          resolved_at: "2026-12-18T00:16:10.000Z",
          reason: null,
        },
      });
    }
    if (method === "GET" && url.startsWith("/v1/approvals")) {
      return jsonResponse({ approvals });
    }
    if (method === "POST" && url === `/v1/approvals/${APPROVAL_ID}/resolve`) {
      approvals[0]!.state =
        (parsedBody as { decision: string }).decision === "grant" ? "granted" : "denied";
      approvals[0]!.resolved_by = { type: "operator" };
      approvals[0]!.resolved_at = "2026-12-18T00:16:30.000Z";
      return jsonResponse({ approval_id: APPROVAL_ID, approval: approvals[0] });
    }
    if (method === "GET" && url === "/v1/profiles") {
      return jsonResponse({ profiles: mockProfiles });
    }
    if (method === "POST" && url === "/v1/profiles/codex-lab/verify") {
      return jsonResponse({
        profile: "codex-lab",
        status: {
          state: "verified",
          at: "2026-12-18T00:17:00.000Z",
          evidence: "codex-cli 0.50 ok",
        },
        identity: null,
      });
    }
    if (method === "GET" && url === "/v1/models") {
      return jsonResponse({ models: mockModels });
    }
    if (method === "GET" && url.startsWith("/v1/catalog/routes")) {
      return jsonResponse({ routes: mockRoutes });
    }

    return jsonResponse({ code: "not_found", message: `Unhandled ${method} ${url}` }, 404);
  });

  return { fetchImpl, requests };
}

describe("Operator dashboard views and controls", () => {
  it("gates unauthenticated users behind AuthBootstrap and loads dashboard after code exchange", async () => {
    const user = userEvent.setup();
    const { fetchImpl } = createMockDaemonFetch({ startAuthenticated: false });

    render(<App fetchImpl={fetchImpl} disableSse />);

    expect(
      await screen.findByRole("heading", { name: "One-time operator sign-in" }),
    ).toBeInTheDocument();

    await user.type(screen.getByLabelText("Bootstrap code"), "valid-bootstrap-code");
    await user.click(screen.getByRole("button", { name: "Start operator session" }));

    expect(await screen.findByText(/Workers & Observed Identities/i)).toBeInTheDocument();
    expect(screen.getByText("local-ollama")).toBeInTheDocument();
  });

  it("renders untrusted goal safely, pauses a run, and sends an operator message", async () => {
    const user = userEvent.setup();
    const { fetchImpl, requests } = createMockDaemonFetch();

    const { container } = render(<App fetchImpl={fetchImpl} disableSse />);

    expect(await screen.findByText(/Workers & Observed Identities/i)).toBeInTheDocument();
    // Untrusted XSS payload in run goal must render literally with zero injected tags.
    expect(container.querySelector("img")).toBeNull();
    expect(container.querySelector("script")).toBeNull();
    expect(container.textContent).toContain(XSS_PAYLOAD);

    await user.click(screen.getByRole("button", { name: "Pause" }));
    expect(await screen.findByText("Run paused by operator")).toBeInTheDocument();

    await user.type(
      screen.getByPlaceholderText("Write a message to the selected worker..."),
      "Check i64::MIN test coverage",
    );
    await user.click(screen.getByRole("button", { name: "Send Message" }));

    expect(await screen.findByText(/Accepted/)).toBeInTheDocument();
    const msgReq = requests.find(
      (r) => r.method === "POST" && r.url.endsWith(`/agents/${WORKER_DEV_ID}/messages`),
    );
    expect(msgReq).toBeDefined();
    expect((msgReq!.body as { body: string; idempotency_key: string }).body).toBe(
      "Check i64::MIN test coverage",
    );
    expect((msgReq!.body as { idempotency_key: string }).idempotency_key).toMatch(/^web-msg-/);
  });

  it("supports plan revision diff, reviewer debate, clarification answer and revision approval", async () => {
    const user = userEvent.setup();
    const { fetchImpl, requests } = createMockDaemonFetch();

    render(<App fetchImpl={fetchImpl} disableSse />);
    expect(await screen.findByText(/Workers & Observed Identities/i)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Plan & Debate" }));

    expect(
      await screen.findByText("Revised plan using unsigned_abs() for i64::MIN safety"),
    ).toBeInTheDocument();
    expect(screen.getByLabelText("Plan revision diff")).toBeInTheDocument();
    expect(screen.getByText(/Adopted unsigned_abs\(\) in revision 2\./)).toBeInTheDocument();

    await user.type(screen.getByLabelText(`Answer for ${QUESTION_ID}`), "-$1.23");
    await user.click(screen.getByRole("button", { name: "Submit Answer" }));
    expect(await screen.findByText(/Recorded answer for question/)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Approve Rev 2" }));
    expect(await screen.findByText(/Approved revision 2/)).toBeInTheDocument();

    const approveReq = requests.find(
      (r) => r.method === "POST" && r.url === `/v1/plans/${PLAN_ID}/approve`,
    );
    expect(approveReq?.body).toEqual({ revision: 2 });
  });

  it("resolves pending approvals and displays pending code review tasks", async () => {
    const user = userEvent.setup();
    const { fetchImpl, requests } = createMockDaemonFetch();

    render(<App fetchImpl={fetchImpl} disableSse />);
    expect(await screen.findByText(/Workers & Observed Identities/i)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Approvals/ }));

    expect(await screen.findByText(/Run cargo test in isolated checkout/)).toBeInTheDocument();
    expect(screen.getByText(/Review edge cases/)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Grant" }));
    expect(await screen.findByText(/resolved as granted/i)).toBeInTheDocument();

    const resolveReq = requests.find(
      (r) => r.method === "POST" && r.url === `/v1/approvals/${APPROVAL_ID}/resolve`,
    );
    expect(resolveReq?.body).toEqual({ decision: "grant", reason: null });
  });

  it("inspects routing explanations, runs simulator, and renders usage without fake dollars", async () => {
    const user = userEvent.setup();
    const { fetchImpl } = createMockDaemonFetch();

    render(<App fetchImpl={fetchImpl} disableSse />);
    expect(await screen.findByText(/Workers & Observed Identities/i)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Routing & Budget" }));

    expect(
      await screen.findByText("Lowest-cost qualified route meeting economy floor"),
    ).toBeInTheDocument();
    expect(screen.getByText("Metered spend limit is zero")).toBeInTheDocument();
    expect(screen.getByText("N/A (subscription)")).toBeInTheDocument();

    await user.type(
      screen.getByPlaceholderText(/Update README documentation/),
      "Update README documentation",
    );
    await user.click(screen.getByRole("button", { name: "Simulate Routing" }));

    expect(
      await screen.findByText(/Simple documentation task routed to verified local economy model/),
    ).toBeInTheDocument();
  });

  it("shows inventory, live SSE events safely, and diagnostics checks", async () => {
    const user = userEvent.setup();
    const { fetchImpl, requests } = createMockDaemonFetch();

    const { container } = render(<App fetchImpl={fetchImpl} />);
    expect(await screen.findByText(/Workers & Observed Identities/i)).toBeInTheDocument();

    // Inventory tab
    await user.click(screen.getByRole("button", { name: "Inventory" }));
    expect(await screen.findByText("codex-lab")).toBeInTheDocument();
    const verifyButtons = screen.getAllByRole("button", { name: "Verify" });
    await user.click(verifyButtons[1]!); // codex-lab verify
    expect(await screen.findByText(/Profile codex-lab: verified/i)).toBeInTheDocument();

    await user.click(screen.getByLabelText("Cybersecurity-eligible routes only"));
    await waitFor(() =>
      expect(requests.some((r) => r.url === "/v1/catalog/routes?purpose=cybersecurity")).toBe(true),
    );

    // Messages & Events tab (SSE live stream delivers XSS payload safely)
    await user.click(screen.getByRole("button", { name: "Messages & Events" }));
    expect(await screen.findByText(/Blocked claude-api-premium/)).toBeInTheDocument();
    expect(container.querySelector("img")).toBeNull();
    expect(container.querySelector("script")).toBeNull();

    // Diagnostics tab
    const nav = screen.getByRole("navigation", { name: "Dashboard sections" });
    await user.click(within(nav).getByRole("button", { name: "Diagnostics" }));
    expect(await screen.findByText("daemon.lock")).toBeInTheDocument();
    expect(screen.getByText("endpoint.ollama")).toBeInTheDocument();
  });
});
