import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ApiClientError, OperatorApiClient } from "./api/client";
import { shortId } from "./api/format";
import { EventStreamClient, type SseConnectionState } from "./api/sse";
import type {
  Approval,
  ApprovalState,
  DaemonStatus,
  Decision,
  DoctorReport,
  EventRecord,
  LocalModelView,
  Profile,
  RouteEntry,
  Run,
  RunStatus,
  RunUsage,
} from "./api/types";
import { ApprovalsView } from "./components/ApprovalsView";
import { AuthBootstrap } from "./components/AuthBootstrap";
import { DiagnosticsView } from "./components/DiagnosticsView";
import { EventsView } from "./components/EventsView";
import { InventoryView } from "./components/InventoryView";
import { PlanViewPanel } from "./components/PlanView";
import { RecoveryView } from "./components/RecoveryView";
import { RoutingView } from "./components/RoutingView";
import { RunsView } from "./components/RunsView";
import { SafeText } from "./components/SafeText";
import { StatusBadge } from "./components/StatusBadge";

export type DashboardTab =
  "runs" | "plan" | "approvals" | "routing" | "recovery" | "inventory" | "events" | "diagnostics";

const MAX_EVENTS = 500;

function mergeEvents(existing: EventRecord[], incoming: EventRecord[]): EventRecord[] {
  if (incoming.length === 0) return existing;
  const bySeq = new Map<number, EventRecord>();
  for (const ev of existing) bySeq.set(ev.sequence, ev);
  for (const ev of incoming) bySeq.set(ev.sequence, ev);
  const sorted = Array.from(bySeq.values()).sort((a, b) => b.sequence - a.sequence);
  return sorted.slice(0, MAX_EVENTS);
}

const STATE_CHANGING_EVENTS = new Set([
  "run_created",
  "run_state_changed",
  "task_created",
  "task_state_changed",
  "worker_spawned",
  "worker_state_changed",
  "plan_revision_created",
  "plan_state_changed",
  "review_finding_recorded",
  "clarification_requested",
  "clarification_answered",
  "approval_requested",
  "approval_resolved",
  "route_selected",
  "route_escalated",
  "reservation_changed",
]);

export interface AppProps {
  /** Optional injected fetch implementation for deterministic tests. */
  fetchImpl?: typeof fetch;
  /** Disable SSE auto-connect if needed in isolated unit tests. */
  disableSse?: boolean;
}

type AuthState = "checking" | "unauthenticated" | "authenticated" | "offline";

export function App({ fetchImpl, disableSse = false }: AppProps) {
  const [authState, setAuthState] = useState<AuthState>("checking");
  const [authNotice, setAuthNotice] = useState<string | null>(null);
  const [offlineError, setOfflineError] = useState<string | null>(null);

  const [activeTab, setActiveTab] = useState<DashboardTab>("runs");
  const [daemonStatus, setDaemonStatus] = useState<DaemonStatus | null>(null);
  const [runs, setRuns] = useState<Run[]>([]);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [runStatus, setRunStatus] = useState<RunStatus | null>(null);
  const [loadingRun, setLoadingRun] = useState(false);

  const [activePlanId, setActivePlanId] = useState<string | null>(null);
  const [selectedTaskId, setSelectedTaskId] = useState<string | null>(null);
  const [runUsage, setRunUsage] = useState<RunUsage | null>(null);
  const [runDecisions, setRunDecisions] = useState<Decision[]>([]);

  const [approvals, setApprovals] = useState<Approval[]>([]);
  const [approvalStateFilter, setApprovalStateFilter] = useState<ApprovalState | "all">("pending");

  const [profiles, setProfiles] = useState<Profile[]>([]);
  const [models, setModels] = useState<LocalModelView[]>([]);
  const [routes, setRoutes] = useState<RouteEntry[]>([]);
  const [cybersecurityOnly, setCybersecurityOnly] = useState(false);

  const [doctorReport, setDoctorReport] = useState<DoctorReport | null>(null);
  const [events, setEvents] = useState<EventRecord[]>([]);
  const [workerLogFilter, setWorkerLogFilter] = useState("");
  const [sseState, setSseState] = useState<SseConnectionState>("disconnected");
  const [lastEventId, setLastEventId] = useState<number | null>(null);
  const [sseNonce, setSseNonce] = useState(0);

  const [bannerError, setBannerError] = useState<string | null>(null);

  const handleUnauthorized = useCallback(() => {
    setAuthState("unauthenticated");
    setAuthNotice("Operator session expired or missing. Exchange a fresh bootstrap code.");
  }, []);

  const client = useMemo(
    () =>
      new OperatorApiClient({
        fetchImpl,
        onUnauthorized: handleUnauthorized,
      }),
    [fetchImpl, handleUnauthorized],
  );

  const probeSession = useCallback(async () => {
    setAuthState("checking");
    setOfflineError(null);
    try {
      const status = await client.getDaemonStatus();
      setDaemonStatus(status);
      setAuthNotice(null);
      setAuthState("authenticated");
    } catch (err) {
      if (err instanceof ApiClientError && err.isUnauthorized) {
        setAuthState("unauthenticated");
      } else {
        setAuthState("offline");
        setOfflineError(
          err instanceof Error ? err.message : "Unable to reach local rookery daemon.",
        );
      }
    }
  }, [client]);

  useEffect(() => {
    void probeSession();
  }, [probeSession]);

  const loadRunsAndGlobal = useCallback(async () => {
    try {
      const [status, runList] = await Promise.all([
        client.getDaemonStatus(),
        client.listRuns({ limit: 50 }),
      ]);
      setDaemonStatus(status);
      setRuns(runList.runs);
      setSelectedRunId((prev) => {
        if (prev && runList.runs.some((r) => r.id === prev)) return prev;
        return runList.runs[0]?.id ?? null;
      });
      setBannerError(null);
    } catch (err) {
      if (!(err instanceof ApiClientError && err.isUnauthorized)) {
        setBannerError(err instanceof Error ? err.message : "Failed to load runs.");
      }
    }
  }, [client]);

  const loadSelectedRun = useCallback(
    async (runId: string | null) => {
      if (!runId) {
        setRunStatus(null);
        setRunUsage(null);
        setRunDecisions([]);
        return;
      }
      setLoadingRun(true);
      try {
        const [status, usage, decisions, logs] = await Promise.all([
          client.getRunStatus(runId),
          client.getRunUsage(runId).catch(() => null),
          client.getRunDecisions(runId).catch(() => ({ decisions: [] })),
          client.getRunLogs(runId, { limit: 100 }).catch(() => ({ events: [], next_after: 0 })),
        ]);
        setRunStatus(status);
        setRunUsage(usage);
        setRunDecisions(decisions.decisions);
        setEvents((prev) => mergeEvents(prev, logs.events));
        if (status.run.plan_id) {
          setActivePlanId(status.run.plan_id);
        }
        setBannerError(null);
      } catch (err) {
        if (!(err instanceof ApiClientError && err.isUnauthorized)) {
          setBannerError(err instanceof Error ? err.message : "Failed to load run details.");
        }
      } finally {
        setLoadingRun(false);
      }
    },
    [client],
  );

  const loadApprovals = useCallback(async () => {
    try {
      const res = await client.listApprovals({
        state: approvalStateFilter === "all" ? undefined : approvalStateFilter,
        run: selectedRunId ?? undefined,
      });
      setApprovals(res.approvals);
    } catch {
      // Non-fatal; global error handler handles 401.
    }
  }, [client, approvalStateFilter, selectedRunId]);

  const loadInventory = useCallback(async () => {
    try {
      const [p, m, r] = await Promise.all([
        client.listProfiles(),
        client.listModels(),
        client.listCatalogRoutes(cybersecurityOnly ? "cybersecurity" : undefined),
      ]);
      setProfiles(p.profiles);
      setModels(m.models);
      setRoutes(r.routes);
    } catch {
      // Non-fatal; 401 handled by client callback.
    }
  }, [client, cybersecurityOnly]);

  const loadDoctor = useCallback(async () => {
    try {
      const report = await client.getDoctor();
      setDoctorReport(report);
    } catch {
      // Non-fatal.
    }
  }, [client]);

  useEffect(() => {
    if (authState !== "authenticated") return;
    void loadRunsAndGlobal();
    void loadInventory();
    void loadDoctor();
  }, [authState, loadRunsAndGlobal, loadInventory, loadDoctor]);

  useEffect(() => {
    if (authState !== "authenticated") return;
    void loadSelectedRun(selectedRunId);
  }, [authState, selectedRunId, loadSelectedRun]);

  useEffect(() => {
    if (authState !== "authenticated") return;
    void loadApprovals();
  }, [authState, loadApprovals]);

  // Live SSE subscription with automatic Last-Event-ID resume and debounced state refresh.
  const refreshTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const selectedRunRef = useRef<string | null>(selectedRunId);
  selectedRunRef.current = selectedRunId;

  useEffect(() => {
    if (authState !== "authenticated" || disableSse) return;
    const stream = new EventStreamClient({
      runId: selectedRunId,
      fetchImpl,
      onEvent: (ev) => {
        setEvents((prev) => mergeEvents(prev, [ev]));
        setLastEventId((prev) => Math.max(prev ?? 0, ev.sequence));
        if (STATE_CHANGING_EVENTS.has(ev.kind.type)) {
          if (refreshTimerRef.current) clearTimeout(refreshTimerRef.current);
          refreshTimerRef.current = setTimeout(() => {
            void loadRunsAndGlobal();
            void loadSelectedRun(selectedRunRef.current);
            void loadApprovals();
          }, 250);
        }
      },
      onStateChange: (state, cursor) => {
        setSseState(state);
        if (cursor !== null) setLastEventId(cursor);
      },
      onUnauthorized: handleUnauthorized,
    });
    stream.start();
    return () => {
      stream.stop();
      if (refreshTimerRef.current) {
        clearTimeout(refreshTimerRef.current);
        refreshTimerRef.current = null;
      }
    };
  }, [
    authState,
    disableSse,
    fetchImpl,
    selectedRunId,
    sseNonce,
    handleUnauthorized,
    loadRunsAndGlobal,
    loadSelectedRun,
    loadApprovals,
  ]);

  if (authState === "checking") {
    return (
      <main className="auth-shell">
        <section className="auth-card">
          <h1>Connecting to rookery daemon...</h1>
          <p className="muted">Verifying loopback operator session.</p>
        </section>
      </main>
    );
  }

  if (authState === "offline") {
    return (
      <main className="auth-shell">
        <section className="auth-card" role="alert">
          <h1>Daemon unavailable</h1>
          <p className="muted">
            Could not reach the local rookery daemon. Start it with{" "}
            <code>rookery daemon start</code> or <code>rookery dashboard --web</code>.
          </p>
          {offlineError && (
            <div className="alert alert-danger">
              <SafeText text={offlineError} />
            </div>
          )}
          <div className="action-bar">
            <button type="button" className="btn btn-primary" onClick={() => void probeSession()}>
              Retry Connection
            </button>
            <button type="button" className="btn" onClick={() => setAuthState("unauthenticated")}>
              Enter Bootstrap Code
            </button>
          </div>
        </section>
      </main>
    );
  }

  if (authState === "unauthenticated") {
    return (
      <AuthBootstrap
        client={client}
        notice={authNotice}
        onAuthenticated={() => {
          setAuthNotice(null);
          void probeSession();
        }}
      />
    );
  }

  const pendingApprovalsCount =
    runStatus?.pending_approvals.length ?? approvals.filter((a) => a.state === "pending").length;
  const pendingReviewTasks =
    runStatus?.tasks.filter((t) => t.state.state === "pending_review") ?? [];

  const navItems: Array<{ id: DashboardTab; label: string; badge?: number }> = [
    { id: "runs", label: "Runs & Workers" },
    { id: "plan", label: "Plan & Debate" },
    { id: "approvals", label: "Approvals", badge: pendingApprovalsCount },
    { id: "routing", label: "Routing & Budget" },
    { id: "recovery", label: "Recovery & Health" },
    { id: "inventory", label: "Inventory" },
    { id: "events", label: "Messages & Events" },
    { id: "diagnostics", label: "Diagnostics" },
  ];

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="topbar-left">
          <span className="brand-dot" aria-hidden="true" />
          <strong className="brand-name">rookery</strong>
          <span className="muted small">
            v{daemonStatus?.version ?? "—"} · {daemonStatus?.bind ?? "loopback"} · pid{" "}
            {daemonStatus?.pid ?? "—"}
          </span>
        </div>
        <div className="topbar-right">
          <span className="small muted">
            runs: <strong>{daemonStatus?.active_runs ?? 0}</strong> · workers:{" "}
            <strong>{daemonStatus?.active_workers ?? 0}</strong>
          </span>
          <StatusBadge value={sseState} label={`sse: ${sseState}`} />
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => {
              void loadRunsAndGlobal();
              void loadSelectedRun(selectedRunId);
              void loadApprovals();
            }}
          >
            Refresh
          </button>
        </div>
      </header>

      <div className="workspace-grid">
        <aside className="sidebar" aria-label="Runs and navigation">
          <nav className="nav-list" aria-label="Dashboard sections">
            {navItems.map((item) => (
              <button
                key={item.id}
                type="button"
                className={`nav-btn ${activeTab === item.id ? "nav-btn-active" : ""}`}
                onClick={() => setActiveTab(item.id)}
                aria-current={activeTab === item.id ? "page" : undefined}
              >
                <span>{item.label}</span>
                {item.badge !== undefined && item.badge > 0 && (
                  <span className="nav-count">{item.badge}</span>
                )}
              </button>
            ))}
          </nav>

          <div className="sidebar-section">
            <div className="sidebar-heading">Runs ({runs.length})</div>
            {runs.length === 0 ? (
              <p className="muted small">No runs recorded.</p>
            ) : (
              <ul className="run-list">
                {runs.map((r) => (
                  <li key={r.id}>
                    <button
                      type="button"
                      className={`run-item ${selectedRunId === r.id ? "run-item-active" : ""}`}
                      onClick={() => {
                        setSelectedRunId(r.id);
                        setEvents([]);
                        setWorkerLogFilter("");
                      }}
                    >
                      <div className="run-item-top">
                        <code>{shortId(r.id, 15)}</code>
                        <StatusBadge value={r.state} />
                      </div>
                      <div className="muted small">
                        {r.project} · {r.team}
                      </div>
                    </button>
                  </li>
                ))}
              </ul>
            )}
          </div>
        </aside>

        <main className="main-content">
          {bannerError && (
            <div className="alert alert-danger" role="alert">
              <SafeText text={bannerError} />
            </div>
          )}

          {activeTab === "runs" && (
            <RunsView
              client={client}
              runStatus={runStatus}
              loading={loadingRun}
              onRefresh={() => {
                void loadRunsAndGlobal();
                void loadSelectedRun(selectedRunId);
                void loadApprovals();
              }}
              onInspectTaskRouting={(taskId) => {
                setSelectedTaskId(taskId);
                setActiveTab("routing");
              }}
              onInspectWorkerLogs={(workerId) => {
                setWorkerLogFilter(workerId);
                setActiveTab("events");
              }}
              onOpenPlan={(planId) => {
                setActivePlanId(planId);
                setActiveTab("plan");
              }}
            />
          )}

          {activeTab === "plan" && (
            <PlanViewPanel
              client={client}
              planId={activePlanId ?? runStatus?.run.plan_id ?? null}
              runDecisions={runDecisions}
              onPlanIdChange={setActivePlanId}
              onMutated={() => {
                void loadSelectedRun(selectedRunId);
                void loadApprovals();
              }}
            />
          )}

          {activeTab === "approvals" && (
            <ApprovalsView
              client={client}
              approvals={approvals}
              pendingReviewTasks={pendingReviewTasks}
              baseCommit={runStatus?.run.base_commit ?? null}
              stateFilter={approvalStateFilter}
              onStateFilterChange={setApprovalStateFilter}
              onResolved={() => {
                void loadApprovals();
                void loadSelectedRun(selectedRunId);
              }}
            />
          )}

          {activeTab === "routing" && (
            <RoutingView
              client={client}
              runId={selectedRunId}
              project={runStatus?.run.project ?? ""}
              team={runStatus?.run.team ?? ""}
              tasks={runStatus?.tasks ?? []}
              selectedTaskId={selectedTaskId}
              usage={runUsage}
              onSelectTask={setSelectedTaskId}
            />
          )}

          {activeTab === "recovery" && <RecoveryView client={client} runId={selectedRunId} />}

          {activeTab === "inventory" && (
            <InventoryView
              client={client}
              profiles={profiles}
              models={models}
              routes={routes}
              cybersecurityOnly={cybersecurityOnly}
              onCybersecurityOnlyChange={setCybersecurityOnly}
              onRefresh={() => void loadInventory()}
            />
          )}

          {activeTab === "events" && (
            <EventsView
              client={client}
              runId={selectedRunId}
              workers={runStatus?.workers ?? []}
              events={events}
              sseState={sseState}
              lastEventId={lastEventId}
              workerFilter={workerLogFilter}
              onWorkerFilterChange={setWorkerLogFilter}
              onReconnectSse={() => setSseNonce((n) => n + 1)}
            />
          )}

          {activeTab === "diagnostics" && (
            <DiagnosticsView
              daemonStatus={daemonStatus}
              doctorReport={doctorReport}
              sseState={sseState}
              lastEventId={lastEventId}
              events={events}
              onRefreshDoctor={() => void loadDoctor()}
              onReconnectSse={() => setSseNonce((n) => n + 1)}
            />
          )}
        </main>
      </div>
    </div>
  );
}
