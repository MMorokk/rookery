import { useCallback, useEffect, useState } from "react";
import { ApiClientError, type OperatorApiClient } from "../api/client";
import { formatTimestamp } from "../api/format";
import type {
  PoolList,
  RecoveryState,
  RecoveryView as RecoveryRow,
  ResetLabel,
  RouteHealth,
  RoutesHealth,
  RunRecovery,
} from "../api/types";
import { SafeText } from "./SafeText";
import { StatusBadge } from "./StatusBadge";

export interface RecoveryViewProps {
  client: OperatorApiClient;
  runId: string | null;
}

/** A time with how it is known: "estimated" when predicted, "unknown" without one. */
export function formatWake(at: string | null, label: ResetLabel): string {
  if (label === "unknown") {
    return at ? `unknown (next capacity check ${formatTimestamp(at)})` : "unknown";
  }
  if (!at) return "unknown";
  return `${formatTimestamp(at)} (${label})`;
}

function stateName(state: RecoveryState): string {
  if (typeof state === "string") return state;
  if ("waiting" in state) return `waiting: ${state.waiting.reason}`;
  return "needs review";
}

/** Only a capacity wait is resumed from the dashboard (the daemon re-evaluates it now). */
function isCapacityBlocked(row: RecoveryRow): boolean {
  return (
    typeof row.state === "object" &&
    "waiting" in row.state &&
    row.state.waiting.reason === "capacity"
  );
}

function percent(bp: number | null): string {
  return bp === null ? "unknown" : `${(bp / 100).toFixed(1)}%`;
}

function capText(r: RouteHealth): string {
  if (r.cap_bp === null) return "—";
  const flags = [];
  if (r.unenforced) flags.push("unenforced: usage unknown");
  if (r.cap_unenforceable) flags.push("usage unknown: route held back");
  return `${percent(r.cap_bp)} (used ${percent(r.used_bp)})${flags.length ? ` — ${flags.join("; ")}` : ""}`;
}

/**
 * Recovery, route health and pools, read-only. The only action is "Resume
 * now" for a capacity-blocked task; parked recoveries (deadline, review)
 * need `rookery recovery resume` with its revalidation options. Pools are
 * shown, never changed.
 */
export function RecoveryView({ client, runId }: RecoveryViewProps) {
  const [recovery, setRecovery] = useState<RunRecovery | null>(null);
  const [health, setHealth] = useState<RoutesHealth | null>(null);
  const [pools, setPools] = useState<PoolList | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busyTask, setBusyTask] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const load = useCallback(async () => {
    setError(null);
    try {
      const [h, p, r] = await Promise.all([
        client.getRoutesHealth(),
        client.getPools(),
        runId ? client.getRunRecovery(runId) : Promise.resolve(null),
      ]);
      setHealth(h);
      setPools(p);
      setRecovery(r);
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to load recovery state.");
    }
  }, [client, runId]);

  useEffect(() => {
    void load();
  }, [load]);

  async function resume(taskId: string) {
    if (!runId) return;
    setBusyTask(taskId);
    setNotice(null);
    try {
      const res = await client.resumeRecovery(runId, taskId);
      setNotice(res.message);
      await load();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Resume failed.");
    } finally {
      setBusyTask(null);
    }
  }

  return (
    <div className="stack-lg">
      {error && (
        <div className="alert alert-danger" role="alert">
          <SafeText text={error} />
        </div>
      )}
      {notice && (
        <div className="alert" role="status">
          <SafeText text={notice} />
        </div>
      )}

      <section className="panel" aria-labelledby="recovery-heading">
        <div className="panel-header">
          <h2 id="recovery-heading">Recovery</h2>
          {recovery && <StatusBadge value={recovery.summary} />}
        </div>
        {!runId && <p className="muted">Select a run to see its recoveries.</p>}
        {recovery && (
          <div className="stack">
            <p className="muted small">
              Deadline {formatTimestamp(recovery.deadline)} · failovers {recovery.failovers} ·
              coordinator generation {recovery.coordinator_generation}
            </p>
            {recovery.recoveries.length === 0 && recovery.review_waits.length === 0 && (
              <p className="muted">No open recovery.</p>
            )}
            {recovery.recoveries.length > 0 && (
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Task</th>
                      <th>State</th>
                      <th>From → to</th>
                      <th>Blocked because</th>
                      <th>Wakes</th>
                      <th />
                    </tr>
                  </thead>
                  <tbody>
                    {recovery.recoveries.map((row) => (
                      <tr key={row.task_id}>
                        <td>
                          <SafeText text={row.title} />
                        </td>
                        <td>
                          {stateName(row.state)} (gen {row.generation})
                        </td>
                        <td>
                          {row.from_route} → {row.to_route ?? "—"}
                        </td>
                        <td>
                          <SafeText text={row.blocked_reason} fallback="—" />
                        </td>
                        <td>{formatWake(row.wake_at, row.wake)}</td>
                        <td>
                          {isCapacityBlocked(row) ? (
                            <button
                              type="button"
                              className="btn"
                              disabled={busyTask === row.task_id}
                              onClick={() => void resume(row.task_id)}
                            >
                              Resume now
                            </button>
                          ) : row.resumable ? (
                            <code className="small">
                              rookery recovery resume {recovery.run_id} {row.task_id}
                            </code>
                          ) : null}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
            {recovery.review_waits.map((w) => (
              <p key={w.task_id} className="small">
                Review wait {w.task_id}
                {w.commit ? ` at ${w.commit}` : ""}: <SafeText text={w.reason} />
              </p>
            ))}
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="route-health-heading">
        <div className="panel-header">
          <h2 id="route-health-heading">Route health</h2>
        </div>
        {health && (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Route</th>
                  <th>Account</th>
                  <th>State</th>
                  <th>Reset</th>
                  <th>Cap</th>
                  <th>Account proxy</th>
                </tr>
              </thead>
              <tbody>
                {health.routes.map((r) => (
                  <tr key={r.route}>
                    <td>{r.route}</td>
                    <td>
                      {r.account ?? "—"}
                      {r.pool ? ` (pool ${r.pool})` : ""}
                    </td>
                    <td>
                      <StatusBadge value={r.state} />
                    </td>
                    <td>{formatWake(r.until, r.reset)}</td>
                    <td>{capText(r)}</td>
                    <td>
                      {r.proxy ? (
                        <>
                          {r.proxy.state}: <SafeText text={r.proxy.reason} />
                        </>
                      ) : (
                        "—"
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="pools-heading">
        <div className="panel-header">
          <h2 id="pools-heading">Account pools (read-only)</h2>
        </div>
        {pools && pools.pools.length === 0 && <p className="muted">No account pools configured.</p>}
        {pools?.pools.map((p) => (
          <article key={p.name} className="subcard">
            <p>
              <strong>{p.name}</strong> provider={p.provider} switch at{" "}
              {percent(p.switch_threshold_bp)} · tier 1 (in-session):{" "}
              {p.tier1_active ? "active" : "off"} — <SafeText text={p.tier1_reason} />
            </p>
            <ol>
              {p.members.map((m) => (
                <li key={m.profile}>
                  {m.profile} account={m.account ?? "—"} used={percent(m.used_bp)} state=
                  {m.state} reset={formatWake(m.until, m.reset)}
                </li>
              ))}
            </ol>
          </article>
        ))}
      </section>
    </div>
  );
}
