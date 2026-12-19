import { formatTimestamp, summarizeEventKind } from "../api/format";
import type { SseConnectionState } from "../api/sse";
import type { DaemonStatus, DoctorReport, EventRecord } from "../api/types";
import { SafeText } from "./SafeText";
import { StatusBadge } from "./StatusBadge";

export interface DiagnosticsViewProps {
  daemonStatus: DaemonStatus | null;
  doctorReport: DoctorReport | null;
  sseState: SseConnectionState;
  lastEventId: number | null;
  events: EventRecord[];
  onRefreshDoctor: () => void;
  onReconnectSse: () => void;
}

export function DiagnosticsView({
  daemonStatus,
  doctorReport,
  sseState,
  lastEventId,
  events,
  onRefreshDoctor,
  onReconnectSse,
}: DiagnosticsViewProps) {
  const diagnosticEvents = events.filter(
    (e) => e.kind.type === "diagnostic" || e.kind.type === "policy_denied",
  );

  return (
    <div className="stack-lg">
      <section className="panel" aria-labelledby="daemon-diag-heading">
        <div className="panel-header">
          <h2 id="daemon-diag-heading">Daemon & Transport Health</h2>
          <div className="action-bar">
            <button type="button" className="btn btn-sm" onClick={onRefreshDoctor}>
              Run Doctor Checks
            </button>
            <button type="button" className="btn btn-sm" onClick={onReconnectSse}>
              Reconnect SSE
            </button>
          </div>
        </div>

        <div className="kpi-grid">
          <div className="kpi">
            <span className="kpi-label">Daemon Version</span>
            <span className="kpi-value">{daemonStatus?.version ?? "—"}</span>
          </div>
          <div className="kpi">
            <span className="kpi-label">Loopback Bind</span>
            <span className="kpi-value small-mono">{daemonStatus?.bind ?? "—"}</span>
          </div>
          <div className="kpi">
            <span className="kpi-label">PID / Started</span>
            <span className="kpi-value small-mono">
              {daemonStatus ? `${daemonStatus.pid}` : "—"}
            </span>
            <span className="muted small">{formatTimestamp(daemonStatus?.started_at)}</span>
          </div>
          <div className="kpi">
            <span className="kpi-label">SSE Stream</span>
            <span className="kpi-value">
              <StatusBadge value={sseState} />
            </span>
            <span className="muted small">Last-Event-ID: {lastEventId ?? "none"}</span>
          </div>
        </div>
      </section>

      <section className="panel" aria-labelledby="doctor-checks-heading">
        <h3 id="doctor-checks-heading">Doctor Checks ({doctorReport?.checks.length ?? 0})</h3>
        {!doctorReport ? (
          <p className="muted">No doctor report loaded yet.</p>
        ) : doctorReport.checks.length === 0 ? (
          <p className="muted">Doctor returned no checks.</p>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Status</th>
                  <th>Check</th>
                  <th>Redacted Detail</th>
                  <th>Remedy</th>
                </tr>
              </thead>
              <tbody>
                {doctorReport.checks.map((c) => (
                  <tr key={c.name}>
                    <td>
                      <StatusBadge value={c.status} />
                    </td>
                    <td>
                      <code>{c.name}</code>
                    </td>
                    <td>
                      <SafeText text={c.detail} />
                    </td>
                    <td className="small muted">
                      <SafeText text={c.remedy} fallback="—" />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="sanitized-errors-heading">
        <h3 id="sanitized-errors-heading">
          Sanitized Diagnostics & Policy Denials ({diagnosticEvents.length})
        </h3>
        {diagnosticEvents.length === 0 ? (
          <p className="muted">No diagnostic or policy denial events observed.</p>
        ) : (
          <div className="event-feed">
            {diagnosticEvents.map((ev) => (
              <div key={ev.sequence} className="event-row">
                <div className="event-meta">
                  <span className="event-seq">#{ev.sequence}</span>
                  <span className="muted small">{formatTimestamp(ev.at)}</span>
                  <StatusBadge value={ev.kind.type} />
                </div>
                <SafeText text={summarizeEventKind(ev.kind)} as="pre" className="event-body" />
              </div>
            ))}
          </div>
        )}
      </section>
    </div>
  );
}
