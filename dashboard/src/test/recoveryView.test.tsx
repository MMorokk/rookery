import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { OperatorApiClient } from "../api/client";
import type { PoolList, RoutesHealth, RunRecovery } from "../api/types";
import { RecoveryView } from "../components/RecoveryView";

const RUN = "run-01a29cad-99c1-7136-bb49-146af21d5a06";
const CAPACITY_TASK = "task-01a29cad-99c2-7319-a186-5b8f668b73b7";
const DEADLINE_TASK = "task-01a29cad-99c2-7319-a186-5b8f668b73b8";

const recovery: RunRecovery = {
  run_id: RUN,
  summary: "waiting-user",
  deadline: "2026-12-22T10:00:00Z",
  failovers: 2,
  coordinator_generation: 1,
  review_waits: [],
  recoveries: [
    {
      task_id: CAPACITY_TASK,
      title: "implement the change",
      task_state: { state: "waiting", reason: "quota" },
      generation: 2,
      state: { waiting: { wake_at: "2026-12-22T09:30:00Z", reason: "capacity" } },
      from_route: "claude-a",
      to_route: null,
      tier: "provider",
      incident: "quota_exhausted",
      evidence: "quota exhausted",
      wake_at: "2026-12-22T09:30:00Z",
      wake: "estimated",
      blocked_reason: "no capacity: every qualified route is exhausted",
      resumable: true,
    },
    {
      task_id: DEADLINE_TASK,
      title: "write the tests",
      task_state: { state: "waiting", reason: "quota" },
      generation: 1,
      state: { waiting: { wake_at: null, reason: "deadline" } },
      from_route: "codex-c",
      to_route: null,
      tier: "provider",
      incident: "quota_exhausted",
      evidence: "plan limit reached",
      wake_at: null,
      wake: "unknown",
      blocked_reason: "run deadline passed: extend it with --extend-minutes",
      resumable: true,
    },
  ],
};

const health: RoutesHealth = {
  routes: [
    {
      route: "claude-a",
      profile: "claude-a",
      provider: "claude",
      harness: "claude-code",
      account: "acct-a",
      model: "m",
      billing: "subscription",
      state: "exhausted",
      until: "2026-12-22T09:30:00Z",
      reset: "unknown",
      evidence: "quota exhausted",
      cap_bp: 5000,
      used_bp: null,
      unenforced: true,
      cap_unenforceable: false,
      pool: "claude-main",
      proxy: { state: "unverified", reason: "live gate unverified for claude-code" },
    },
  ],
};

const pools: PoolList = {
  pools: [
    {
      name: "claude-main",
      provider: "claude",
      switch_threshold_bp: 9800,
      in_session: true,
      terms_acknowledged: true,
      tier1_active: false,
      tier1_reason: "claude-code is not verified for the account proxy",
      members: [],
    },
  ],
};

function mockClient() {
  const requests: Array<{ method: string; url: string }> = [];
  const fetchImpl = vi.fn<typeof fetch>().mockImplementation(async (input, init) => {
    const url = String(input);
    const method = (init?.method ?? "GET").toUpperCase();
    requests.push({ method, url });
    const body =
      url === "/v1/routes/health"
        ? health
        : url === "/v1/pools"
          ? pools
          : url === `/v1/runs/${RUN}/recovery`
            ? recovery
            : url === `/v1/runs/${RUN}/tasks/${CAPACITY_TASK}/recovery/resume`
              ? {
                  outcome: { kind: "waiting", wake_at: null, reason: "capacity" },
                  message: "waiting: capacity",
                }
              : { code: "not_found", message: url };
    return new Response(JSON.stringify(body), {
      status: "code" in body ? 404 : 200,
      headers: { "Content-Type": "application/json" },
    });
  });
  return { client: new OperatorApiClient({ fetchImpl }), requests };
}

describe("RecoveryView", () => {
  it("RecoveryView renders blocked reason and wake time", async () => {
    const { client, requests } = mockClient();
    render(<RecoveryView client={client} runId={RUN} />);

    const capacityRow = (await screen.findByText("implement the change")).closest("tr")!;
    expect(
      within(capacityRow).getByText("no capacity: every qualified route is exhausted"),
    ).toBeInTheDocument();
    // A predicted wake is labelled estimated.
    expect(within(capacityRow).getByText("2026-12-22 09:30:00Z (estimated)")).toBeInTheDocument();

    const deadlineRow = screen.getByText("write the tests").closest("tr")!;
    expect(
      within(deadlineRow).getByText("run deadline passed: extend it with --extend-minutes"),
    ).toBeInTheDocument();
    // No wake time: shown as unknown, never invented.
    expect(within(deadlineRow).getByText("unknown")).toBeInTheDocument();
    // Parked recoveries resume only through the CLI (revalidation options).
    expect(within(deadlineRow).queryByRole("button")).toBeNull();
    expect(within(deadlineRow).getByText(/rookery recovery resume/)).toBeInTheDocument();

    expect(screen.getByText("waiting-user")).toBeInTheDocument();
    expect(screen.getByText(/unenforced: usage unknown/)).toBeInTheDocument();
    expect(screen.getByText(/live gate unverified for claude-code/)).toBeInTheDocument();
    expect(screen.getByText(/not verified for the account proxy/)).toBeInTheDocument();

    // The capacity-blocked task has the one action.
    await userEvent.click(within(capacityRow).getByRole("button", { name: "Resume now" }));
    await waitFor(() =>
      expect(
        requests.some(
          (r) =>
            r.method === "POST" &&
            r.url === `/v1/runs/${RUN}/tasks/${CAPACITY_TASK}/recovery/resume`,
        ),
      ).toBe(true),
    );
    // Pools are never written.
    expect(requests.some((r) => r.url.startsWith("/v1/pools") && r.method !== "GET")).toBe(false);
  });
});
