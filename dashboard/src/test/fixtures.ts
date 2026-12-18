import type {
  Approval,
  DaemonStatus,
  Decision,
  DoctorReport,
  EventRecord,
  LocalModelView,
  PlanView,
  Profile,
  RouteEntry,
  RoutingExplanation,
  Run,
  RunStatus,
  RunUsage,
  SimulateRoutingResponse,
} from "../api/types";

export const RUN_ID = "run-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e6f";
export const PLAN_ID = "plan-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e70";
export const WORKER_DEV_ID = "agent-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e71";
export const WORKER_REV_ID = "agent-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e72";
export const TASK_IMPL_ID = "task-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e73";
export const TASK_REV_ID = "task-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e74";
export const APPROVAL_ID = "approval-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e75";
export const QUESTION_ID = "question-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e76";

export const XSS_PAYLOAD = `<img src=x onerror="window.__pwned=1"><script>alert("xss")</script>`;

export const mockDaemonStatus: DaemonStatus = {
  version: "0.1.0",
  api_version: "v1",
  pid: 4242,
  started_at: "2026-12-18T00:00:00.000Z",
  bind: "127.0.0.1:7420",
  active_runs: 1,
  active_workers: 2,
};

export const mockRun: Run = {
  id: RUN_ID,
  project: "demo",
  team: "adaptive",
  mode: "standard",
  goal: `Implement format_cents safely — untrusted note: ${XSS_PAYLOAD}`,
  plan_id: PLAN_ID,
  plan_review: "on",
  scope: null,
  base_commit: "a".repeat(40),
  state: "running",
  created_at: "2026-12-18T00:10:00.000Z",
  updated_at: "2026-12-18T00:15:00.000Z",
};

export const mockPendingApproval: Approval = {
  id: APPROVAL_ID,
  run_id: RUN_ID,
  subject: {
    kind: "provider_request",
    worker_id: WORKER_DEV_ID,
    request_id: "preq-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e80",
    action: "Run cargo test in isolated checkout",
  },
  state: "pending",
  requested_at: "2026-12-18T00:14:00.000Z",
  resolved_by: null,
  resolved_at: null,
  reason: null,
};

export const mockRunStatus: RunStatus = {
  run: mockRun,
  tasks: [
    {
      id: TASK_IMPL_ID,
      run_id: RUN_ID,
      plan_task: "impl-1",
      title: "Implement format_cents",
      description: "Format integer cents as USD string",
      acceptance: ["Handles negative values", "Unit tests pass"],
      complexity: "simple",
      risk: "low",
      family: "implementation",
      required_capabilities: ["read", "edit"],
      depends_on: [],
      state: { state: "running" },
      assigned_worker: WORKER_DEV_ID,
      route: "qwen-local-economy",
      attempts: 1,
      escalations: 0,
      created_at: "2026-12-18T00:11:00.000Z",
      updated_at: "2026-12-18T00:14:00.000Z",
    },
    {
      id: TASK_REV_ID,
      run_id: RUN_ID,
      plan_task: "review-1",
      title: "Review edge cases",
      description: "Check overflow and formatting edge cases",
      acceptance: ["No panics on i64::MIN"],
      complexity: "moderate",
      risk: "medium",
      family: "review",
      required_capabilities: ["read", "review"],
      depends_on: [TASK_IMPL_ID],
      state: { state: "pending_review" },
      assigned_worker: WORKER_REV_ID,
      route: "codex-standard",
      attempts: 1,
      escalations: 0,
      created_at: "2026-12-18T00:12:00.000Z",
      updated_at: "2026-12-18T00:15:00.000Z",
    },
  ],
  workers: [
    {
      id: WORKER_DEV_ID,
      run_id: RUN_ID,
      role: "implementation",
      role_kind: "developer",
      profile: "qwen-lab",
      route: "qwen-local-economy",
      provider: "local",
      harness: "qwen-code",
      task_id: TASK_IMPL_ID,
      state: "busy",
      session_id: "sess-qwen-1",
      workspace: "ws-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e90",
      process: "proc-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e91",
      restarts: 0,
      observed_identity: {
        account_label: "local-ollama",
        model: "qwen3.5:9b",
        billing_mode: "local",
        observed_at: "2026-12-18T00:11:05.000Z",
      },
      last_activity: "2026-12-18T00:15:00.000Z",
      created_at: "2026-12-18T00:11:00.000Z",
      updated_at: "2026-12-18T00:15:00.000Z",
    },
    {
      id: WORKER_REV_ID,
      run_id: RUN_ID,
      role: "reviewer",
      role_kind: "reviewer",
      profile: "codex-lab",
      route: "codex-standard",
      provider: "codex",
      harness: "codex",
      task_id: TASK_REV_ID,
      state: "idle",
      session_id: "thread-codex-1",
      workspace: "ws-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e92",
      process: "proc-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e93",
      restarts: 0,
      observed_identity: {
        account_label: "codex-lab@example.test",
        model: "gpt-5-codex",
        billing_mode: "subscription",
        observed_at: "2026-12-18T00:12:05.000Z",
      },
      last_activity: "2026-12-18T00:14:30.000Z",
      created_at: "2026-12-18T00:12:00.000Z",
      updated_at: "2026-12-18T00:14:30.000Z",
    },
  ],
  pending_approvals: [mockPendingApproval],
  open_questions: [],
};

export const mockPlanView: PlanView = {
  plan: {
    id: PLAN_ID,
    project: "demo",
    team: "adaptive",
    state: "waiting_clarification",
    current_revision: 2,
    review_rounds: 1,
    created_at: "2026-12-18T00:05:00.000Z",
    updated_at: "2026-12-18T00:09:00.000Z",
  },
  revisions: [
    {
      plan_id: PLAN_ID,
      revision: 1,
      basis: {
        goal: "Implement format_cents",
        constraints: ["No unsafe code"],
        base_commit: "a".repeat(40),
        policy_version: "sha256:" + "1".repeat(64),
        review_mode: "on",
        scope: null,
      },
      content: {
        summary: "Initial draft without i64::MIN handling",
        tasks: [
          {
            key: "impl-1",
            title: "Implement format_cents",
            description: "Format cents to dollars",
            deliverables: ["src/lib.rs"],
            acceptance_checks: ["cargo test"],
            depends_on: [],
            complexity: "simple",
            risk: "low",
            family: "implementation",
            required_capabilities: ["read", "edit"],
            file_boundaries: ["src/lib.rs"],
          },
        ],
        assumptions: ["USD only"],
        risks: ["Overflow on abs()"],
        alternatives: [],
        required_reviews: ["independent"],
        verification: ["cargo test"],
        rollback: ["git revert"],
        estimated_workload: "small",
      },
      digest: "sha256:" + "a".repeat(64),
      digest_schema: 1,
      author: { type: "worker", id: WORKER_DEV_ID },
      created_at: "2026-12-18T00:05:00.000Z",
    },
    {
      plan_id: PLAN_ID,
      revision: 2,
      basis: {
        goal: "Implement format_cents",
        constraints: ["No unsafe code", "Handle i64::MIN safely"],
        base_commit: "a".repeat(40),
        policy_version: "sha256:" + "1".repeat(64),
        review_mode: "on",
        scope: null,
      },
      content: {
        summary: "Revised plan using unsigned_abs() for i64::MIN safety",
        tasks: [
          {
            key: "impl-1",
            title: "Implement format_cents",
            description: "Format cents using unsigned_abs() to prevent overflow",
            deliverables: ["src/lib.rs"],
            acceptance_checks: ["cargo test", "i64::MIN test passes"],
            depends_on: [],
            complexity: "simple",
            risk: "low",
            family: "implementation",
            required_capabilities: ["read", "edit"],
            file_boundaries: ["src/lib.rs"],
          },
        ],
        assumptions: ["USD only"],
        risks: [],
        alternatives: ["i128 widening"],
        required_reviews: ["independent"],
        verification: ["cargo test"],
        rollback: ["git revert"],
        estimated_workload: "small",
      },
      digest: "sha256:" + "b".repeat(64),
      digest_schema: 1,
      author: { type: "worker", id: WORKER_DEV_ID },
      created_at: "2026-12-18T00:08:00.000Z",
    },
  ],
  findings: [
    {
      id: "finding-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e77",
      plan_id: PLAN_ID,
      revision: 1,
      severity: "blocking",
      section_or_task: "impl-1",
      evidence: "Calling .abs() on i64::MIN panics in debug builds",
      suggested_change: "Use i64::unsigned_abs() before dividing by 100",
      disposition: { disposition: "accepted" },
      response: "Adopted unsigned_abs() in revision 2.",
      created_at: "2026-12-18T00:06:00.000Z",
    },
  ],
  questions: [
    {
      id: QUESTION_ID,
      plan_id: PLAN_ID,
      revision: 2,
      question: "Should negative amounts render as -$1.23 or ($1.23)?",
      why_needed: "Output format affects downstream snapshot tests.",
      options: ["-$1.23 (leading minus)", "($1.23) (accounting style)"],
      recommended_default: "-$1.23",
      blocking: true,
      answer: null,
      created_at: "2026-12-18T00:08:30.000Z",
    },
  ],
  decisions: [],
  approvals: [],
  blocked_reason: "1 blocking clarification question unanswered",
};

export const mockDecisions: Decision[] = [
  {
    id: "decision-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e78",
    run_id: RUN_ID,
    plan_id: PLAN_ID,
    subject: { kind: "routing", task_id: TASK_IMPL_ID },
    summary: "Selected qwen-local-economy as least-cost qualified local route",
    decided_by: { type: "daemon" },
    decided_at: "2026-12-18T00:11:00.000Z",
  },
];

export const mockRoutingExplanation: RoutingExplanation = {
  task_id: TASK_IMPL_ID,
  decisions: [
    {
      run_id: RUN_ID,
      task_id: TASK_IMPL_ID,
      policy_version: "sha256:" + "1".repeat(64),
      selected: "qwen-local-economy",
      reason: "Lowest-cost qualified route meeting economy floor",
      candidates: [
        {
          route: "qwen-local-economy",
          tier: "economy",
          eligible: true,
          rejected_reason: null,
          estimated_cost: null,
          relative_cost: 10,
        },
        {
          route: "codex-standard",
          tier: "standard",
          eligible: true,
          rejected_reason: "More expensive than qwen-local-economy",
          estimated_cost: null,
          relative_cost: 50,
        },
        {
          route: "claude-api-premium",
          tier: "premium",
          eligible: false,
          rejected_reason: "Metered spend limit is zero",
          estimated_cost: { currency: "USD", micros: 120_000 },
          relative_cost: 100,
        },
      ],
      escalated_from: null,
      pinned: false,
      decided_at: "2026-12-18T00:11:00.000Z",
    },
  ],
};

export const mockSimResponse: SimulateRoutingResponse = {
  results: [
    {
      task: "Update README documentation",
      complexity: "simple",
      risk: "low",
      selected: "qwen-local-economy",
      reason: "Simple documentation task routed to verified local economy model",
      candidates: [],
    },
  ],
};

export const mockRunUsage: RunUsage = {
  run_id: RUN_ID,
  records: [
    {
      run_id: RUN_ID,
      task_id: TASK_IMPL_ID,
      worker_id: WORKER_DEV_ID,
      route: "qwen-local-economy",
      billing_mode: "local",
      input_tokens: 1200,
      output_tokens: 450,
      spend: null,
      wall_ms: 4200,
      local_compute_ms: 3900,
      plan_review: false,
      recorded_at: "2026-12-18T00:13:00.000Z",
    },
    {
      run_id: RUN_ID,
      task_id: TASK_REV_ID,
      worker_id: WORKER_REV_ID,
      route: "codex-standard",
      billing_mode: "subscription",
      input_tokens: null,
      output_tokens: null,
      spend: null,
      wall_ms: 6100,
      local_compute_ms: null,
      plan_review: true,
      recorded_at: "2026-12-18T00:14:00.000Z",
    },
  ],
  reservations: [
    {
      id: "rsv-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e79",
      run_id: RUN_ID,
      task_id: TASK_IMPL_ID,
      route: "qwen-local-economy",
      kind: { kind: "inference_slot", pool: "qwen-small" },
      state: "held",
      created_at: "2026-12-18T00:11:00.000Z",
      updated_at: "2026-12-18T00:11:00.000Z",
    },
  ],
};

export const mockProfiles: Profile[] = [
  {
    name: "qwen-lab",
    provider: "local",
    harness: "qwen-code",
    runtime: "native-local",
    account_ref: null,
    local_model: "qwen-small",
    default_route: "qwen-local-economy",
    verification: {
      state: "verified",
      at: "2026-12-18T00:01:00.000Z",
      evidence: "ollama 0.9.0 healthy",
    },
    observed_identity: {
      account_label: "local-ollama",
      model: "qwen3.5:9b",
      billing_mode: "local",
      observed_at: "2026-12-18T00:01:00.000Z",
    },
    created_at: "2026-12-18T00:00:00.000Z",
    updated_at: "2026-12-18T00:01:00.000Z",
  },
  {
    name: "codex-lab",
    provider: "codex",
    harness: "codex",
    runtime: "oci-codex",
    account_ref: "acct-codex-1",
    local_model: null,
    default_route: "codex-standard",
    verification: { state: "unverified" },
    observed_identity: null,
    created_at: "2026-12-18T00:00:00.000Z",
    updated_at: "2026-12-18T00:00:00.000Z",
  },
];

export const mockModels: LocalModelView[] = [
  {
    name: "qwen-small",
    profiles: ["qwen-lab"],
    backend: "ollama",
    model: "qwen3.5:9b",
    endpoint: "http://127.0.0.1:11434",
    max_concurrent: 1,
    max_context_tokens: 32768,
    capabilities: ["read", "edit", "message", "mcp_tools"],
  },
];

export const mockRoutes: RouteEntry[] = [
  {
    id: "qwen-local-economy",
    profile: "qwen-lab",
    provider: "local",
    harness: "qwen-code",
    model: { kind: "local", model_ref: "qwen-small" },
    tier: "economy",
    task_family_tiers: {},
    billing_mode: "local",
    capabilities: ["read", "edit", "message", "mcp_tools"],
    context_limit: 32768,
    cost: {
      api_price: null,
      quota: null,
      local_compute: { est_seconds_per_turn: 6, est_watts: 120 },
      relative_cost: 10,
    },
    measured: {
      success_permille: 910,
      tool_reliability_permille: 950,
      samples: 20,
      last_validated: "2026-12-18T00:00:00.000Z",
    },
    verification: {
      state: "verified",
      at: "2026-12-18T00:01:00.000Z",
      evidence: "probe ok",
    },
    allowed_projects: [],
    local_inference_only: true,
  },
];

export const mockDoctor: DoctorReport = {
  checks: [
    {
      name: "daemon.lock",
      status: "ok",
      detail: "Exclusive state-dir lock held by pid 4242",
      remedy: null,
    },
    {
      name: "endpoint.ollama",
      status: "warn",
      detail: "Model warm-up took 4.2s",
      remedy: "Preload qwen3.5:9b to reduce first-turn latency",
    },
  ],
};

export const mockEvents: EventRecord[] = [
  {
    sequence: 10,
    run_id: RUN_ID,
    at: "2026-12-18T00:14:10.000Z",
    actor: { type: "worker", id: WORKER_DEV_ID },
    kind: {
      type: "worker_output",
      worker_id: WORKER_DEV_ID,
      stream: "assistant",
      text: `Output check: ${XSS_PAYLOAD}`,
    },
  },
  {
    sequence: 11,
    run_id: RUN_ID,
    at: "2026-12-18T00:14:20.000Z",
    actor: { type: "daemon" },
    kind: {
      type: "policy_denied",
      code: "metered_spend_disabled",
      message: "Blocked claude-api-premium because metered spend limit is 0",
    },
  },
];
