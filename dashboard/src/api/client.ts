import type {
  Ack,
  AnswerQuestionRequest,
  AnswerQuestionResponse,
  ApiErrorBody,
  ApprovalList,
  ApprovalState,
  ApprovalView,
  ApprovePlanRequest,
  BootstrapRequest,
  CleanupResponse,
  DaemonStatus,
  DecisionList,
  DoctorReport,
  ErrorCode,
  LogsResponse,
  MessageAccepted,
  ModelList,
  OperatorMessageRequest,
  PlanView,
  ProfileList,
  ResolveApprovalRequest,
  RouteList,
  RoutingExplanation,
  RunControlResponse,
  RunList,
  RunState,
  RunStatus,
  RunUsage,
  SimulateRoutingRequest,
  SimulateRoutingResponse,
  StopMode,
  VerifyProfileResponse,
  VerifyRouteResponse,
  RoutesHealth,
  PoolList,
  RunRecovery,
  RecoveryActionResponse,
} from "./types";

export class ApiClientError extends Error {
  readonly status: number;
  readonly code: ErrorCode | "network_error";
  readonly details?: unknown;

  constructor(
    status: number,
    code: ErrorCode | "network_error",
    message: string,
    details?: unknown,
  ) {
    super(message);
    this.name = "ApiClientError";
    this.status = status;
    this.code = code;
    this.details = details;
  }

  get isUnauthorized(): boolean {
    return this.status === 401 || this.code === "unauthorized";
  }
}

export interface OperatorApiClientOptions {
  /** Base prefix (default: "" for same-origin loopback daemon). */
  baseUrl?: string;
  fetchImpl?: typeof fetch;
  onUnauthorized?: () => void;
}

function encodeSeg(seg: string): string {
  return encodeURIComponent(seg);
}

/**
 * Same-origin client for the rookery Operator API v1.
 *
 * Security invariants (spec 6.4, docs/contracts/operator-api.md):
 * - Always uses `credentials: "same-origin"` so auth relies on the HttpOnly
 *   SameSite=Strict session cookie established by POST /v1/auth/bootstrap.
 * - Never sends tokens or bootstrap codes in URLs or query parameters.
 * - Never reads or persists secrets in localStorage/sessionStorage.
 */
export class OperatorApiClient {
  private readonly baseUrl: string;
  private readonly fetchImpl: typeof fetch;
  private readonly onUnauthorized?: () => void;

  constructor(options: OperatorApiClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.fetchImpl = options.fetchImpl ?? ((input, init) => fetch(input, init));
    this.onUnauthorized = options.onUnauthorized;
  }

  private async request<T>(
    method: "GET" | "POST" | "DELETE",
    path: string,
    body?: unknown,
    signal?: AbortSignal,
  ): Promise<T> {
    const headers: Record<string, string> = {
      Accept: "application/json",
    };
    let encodedBody: string | undefined;
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
      encodedBody = JSON.stringify(body);
    }

    let response: Response;
    try {
      response = await this.fetchImpl(`${this.baseUrl}${path}`, {
        method,
        credentials: "same-origin",
        cache: "no-store",
        headers,
        body: encodedBody,
        signal,
      });
    } catch (err) {
      throw new ApiClientError(
        0,
        "network_error",
        err instanceof Error ? err.message : "Unable to reach rookery daemon",
      );
    }

    if (!response.ok) {
      let parsed: ApiErrorBody | null = null;
      try {
        parsed = (await response.json()) as ApiErrorBody;
      } catch {
        parsed = null;
      }
      const code = parsed?.code ?? (response.status === 401 ? "unauthorized" : "internal");
      const message = parsed?.message ?? `Request failed (${response.status})`;
      const apiErr = new ApiClientError(response.status, code, message, parsed?.details);
      if (apiErr.isUnauthorized && path !== "/v1/auth/bootstrap") {
        this.onUnauthorized?.();
      }
      throw apiErr;
    }

    if (response.status === 204) {
      return undefined as T;
    }
    const text = await response.text();
    if (!text) {
      return { ok: true } as T;
    }
    return JSON.parse(text) as T;
  }

  // ---- Auth bootstrap ------------------------------------------------------

  bootstrap(code: string): Promise<Ack> {
    const trimmed = code.trim();
    const payload: BootstrapRequest = { code: trimmed };
    return this.request<Ack>("POST", "/v1/auth/bootstrap", payload);
  }

  // ---- Daemon & Diagnostics ------------------------------------------------

  getDaemonStatus(signal?: AbortSignal): Promise<DaemonStatus> {
    return this.request<DaemonStatus>("GET", "/v1/daemon/status", undefined, signal);
  }

  getDoctor(signal?: AbortSignal): Promise<DoctorReport> {
    return this.request<DoctorReport>("GET", "/v1/doctor", undefined, signal);
  }

  // ---- Runs ----------------------------------------------------------------

  listRuns(params?: { project?: string; state?: RunState; limit?: number }): Promise<RunList> {
    const qs = new URLSearchParams();
    if (params?.project) qs.set("project", params.project);
    if (params?.state) qs.set("state", params.state);
    if (params?.limit !== undefined) qs.set("limit", String(params.limit));
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return this.request<RunList>("GET", `/v1/runs${suffix}`);
  }

  getRunStatus(runId: string): Promise<RunStatus> {
    return this.request<RunStatus>("GET", `/v1/runs/${encodeSeg(runId)}`);
  }

  pauseRun(runId: string): Promise<RunControlResponse> {
    return this.request<RunControlResponse>("POST", `/v1/runs/${encodeSeg(runId)}/pause`, {});
  }

  resumeRun(runId: string): Promise<RunControlResponse> {
    return this.request<RunControlResponse>("POST", `/v1/runs/${encodeSeg(runId)}/resume`, {});
  }

  stopRun(runId: string, mode: StopMode): Promise<RunControlResponse> {
    return this.request<RunControlResponse>("POST", `/v1/runs/${encodeSeg(runId)}/stop`, {
      mode,
    });
  }

  cleanupRun(runId: string): Promise<CleanupResponse> {
    return this.request<CleanupResponse>("POST", `/v1/runs/${encodeSeg(runId)}/cleanup`, {});
  }

  getRunLogs(
    runId: string,
    params?: { agent?: string; after?: number; limit?: number },
  ): Promise<LogsResponse> {
    const qs = new URLSearchParams();
    if (params?.agent) qs.set("agent", params.agent);
    if (params?.after !== undefined) qs.set("after", String(params.after));
    if (params?.limit !== undefined) qs.set("limit", String(params.limit));
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return this.request<LogsResponse>("GET", `/v1/runs/${encodeSeg(runId)}/logs${suffix}`);
  }

  getRunUsage(runId: string): Promise<RunUsage> {
    return this.request<RunUsage>("GET", `/v1/runs/${encodeSeg(runId)}/usage`);
  }

  getRunDecisions(runId: string): Promise<DecisionList> {
    return this.request<DecisionList>("GET", `/v1/runs/${encodeSeg(runId)}/decisions`);
  }

  sendOperatorMessage(
    runId: string,
    agentId: string,
    req: OperatorMessageRequest,
  ): Promise<MessageAccepted> {
    return this.request<MessageAccepted>(
      "POST",
      `/v1/runs/${encodeSeg(runId)}/agents/${encodeSeg(agentId)}/messages`,
      req,
    );
  }

  // ---- Routing -------------------------------------------------------------

  getTaskRouting(runId: string, taskId: string): Promise<RoutingExplanation> {
    return this.request<RoutingExplanation>(
      "GET",
      `/v1/runs/${encodeSeg(runId)}/tasks/${encodeSeg(taskId)}/routing`,
    );
  }

  simulateRouting(req: SimulateRoutingRequest): Promise<SimulateRoutingResponse> {
    return this.request<SimulateRoutingResponse>("POST", "/v1/routing/simulate", req);
  }

  // ---- Plans ---------------------------------------------------------------

  getPlan(planId: string): Promise<PlanView> {
    return this.request<PlanView>("GET", `/v1/plans/${encodeSeg(planId)}`);
  }

  requestPlanReview(planId: string): Promise<PlanView> {
    return this.request<PlanView>("POST", `/v1/plans/${encodeSeg(planId)}/review`, {});
  }

  answerPlanQuestion(
    planId: string,
    questionId: string,
    answer: string,
  ): Promise<AnswerQuestionResponse> {
    const payload: AnswerQuestionRequest = { answer };
    return this.request<AnswerQuestionResponse>(
      "POST",
      `/v1/plans/${encodeSeg(planId)}/questions/${encodeSeg(questionId)}/answer`,
      payload,
    );
  }

  approvePlanRevision(planId: string, revision: number): Promise<ApprovalView> {
    const payload: ApprovePlanRequest = { revision };
    return this.request<ApprovalView>("POST", `/v1/plans/${encodeSeg(planId)}/approve`, payload);
  }

  // ---- Approvals -----------------------------------------------------------

  listApprovals(params?: { state?: ApprovalState; run?: string }): Promise<ApprovalList> {
    const qs = new URLSearchParams();
    if (params?.state) qs.set("state", params.state);
    if (params?.run) qs.set("run", params.run);
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return this.request<ApprovalList>("GET", `/v1/approvals${suffix}`);
  }

  resolveApproval(approvalId: string, req: ResolveApprovalRequest): Promise<ApprovalView> {
    return this.request<ApprovalView>(
      "POST",
      `/v1/approvals/${encodeSeg(approvalId)}/resolve`,
      req,
    );
  }

  // ---- Profiles, Local Models & Catalog ------------------------------------

  listProfiles(): Promise<ProfileList> {
    return this.request<ProfileList>("GET", "/v1/profiles");
  }

  verifyProfile(name: string): Promise<VerifyProfileResponse> {
    return this.request<VerifyProfileResponse>(
      "POST",
      `/v1/profiles/${encodeSeg(name)}/verify`,
      {},
    );
  }

  listModels(): Promise<ModelList> {
    return this.request<ModelList>("GET", "/v1/models");
  }

  runModelsDoctor(profile: string): Promise<DoctorReport> {
    return this.request<DoctorReport>("POST", "/v1/models/doctor", { profile });
  }

  listCatalogRoutes(purpose?: string): Promise<RouteList> {
    const suffix = purpose ? `?purpose=${encodeURIComponent(purpose)}` : "";
    return this.request<RouteList>("GET", `/v1/catalog/routes${suffix}`);
  }

  verifyCatalogRoute(routeId: string): Promise<VerifyRouteResponse> {
    return this.request<VerifyRouteResponse>(
      "POST",
      `/v1/catalog/routes/${encodeSeg(routeId)}/verify`,
      {},
    );
  }

  // ---- Resilience (Task 12): read-only views plus one resume action ------

  getRoutesHealth(): Promise<RoutesHealth> {
    return this.request<RoutesHealth>("GET", "/v1/routes/health");
  }

  /** Read-only: pools are configured in the trusted machine config only. */
  getPools(): Promise<PoolList> {
    return this.request<PoolList>("GET", "/v1/pools");
  }

  getRunRecovery(runId: string): Promise<RunRecovery> {
    return this.request<RunRecovery>("GET", `/v1/runs/${encodeSeg(runId)}/recovery`);
  }

  /** Resume a capacity-blocked recovery now (re-evaluated by the daemon). */
  resumeRecovery(runId: string, taskId: string): Promise<RecoveryActionResponse> {
    return this.request<RecoveryActionResponse>(
      "POST",
      `/v1/runs/${encodeSeg(runId)}/tasks/${encodeSeg(taskId)}/recovery/resume`,
      {},
    );
  }
}

/** Generate an idempotency key for operator messages. */
export function newIdempotencyKey(prefix = "web"): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `${prefix}-${crypto.randomUUID()}`;
  }
  return `${prefix}-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}
