import { useState } from "react";
import { ApiClientError, type OperatorApiClient } from "../api/client";
import { formatModelSelector, formatMoney, formatVerification } from "../api/format";
import type { DoctorReport, LocalModelView, Profile, RouteEntry } from "../api/types";
import { SafeText } from "./SafeText";
import { StatusBadge } from "./StatusBadge";

export interface InventoryViewProps {
  client: OperatorApiClient;
  profiles: Profile[];
  models: LocalModelView[];
  routes: RouteEntry[];
  cybersecurityOnly: boolean;
  onCybersecurityOnlyChange: (value: boolean) => void;
  onRefresh: () => void;
}

export function InventoryView({
  client,
  profiles,
  models,
  routes,
  cybersecurityOnly,
  onCybersecurityOnlyChange,
  onRefresh,
}: InventoryViewProps) {
  const [busyKey, setBusyKey] = useState<string | null>(null);
  const [feedback, setFeedback] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [modelDoctor, setModelDoctor] = useState<{
    profile: string;
    report: DoctorReport;
  } | null>(null);

  async function handleVerifyProfile(name: string) {
    setBusyKey(`profile:${name}`);
    setError(null);
    setFeedback(null);
    try {
      const res = await client.verifyProfile(name);
      setFeedback(`Profile ${res.profile}: ${formatVerification(res.status)}`);
      onRefresh();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Profile verification failed.");
    } finally {
      setBusyKey(null);
    }
  }

  async function handleVerifyRoute(routeId: string) {
    setBusyKey(`route:${routeId}`);
    setError(null);
    setFeedback(null);
    try {
      const res = await client.verifyCatalogRoute(routeId);
      setFeedback(`Route ${res.route}: ${formatVerification(res.status)}`);
      onRefresh();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Route verification failed.");
    } finally {
      setBusyKey(null);
    }
  }

  async function handleModelDoctor(profile: string) {
    setBusyKey(`doctor:${profile}`);
    setError(null);
    setFeedback(null);
    try {
      const report = await client.runModelsDoctor(profile);
      setModelDoctor({ profile, report });
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Models doctor failed.");
    } finally {
      setBusyKey(null);
    }
  }

  return (
    <div className="stack-lg">
      {feedback && (
        <div className="alert alert-ok" role="status">
          <SafeText text={feedback} />
        </div>
      )}
      {error && (
        <div className="alert alert-danger" role="alert">
          <SafeText text={error} />
        </div>
      )}

      <section className="panel" aria-labelledby="profiles-heading">
        <h2 id="profiles-heading">Account Profiles ({profiles.length})</h2>
        <p className="muted small">
          Non-secret metadata only. Credentials remain inside each profile&apos;s isolated runtime
          and are never accessible from the browser.
        </p>

        {profiles.length === 0 ? (
          <p className="muted">No profiles configured yet.</p>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Profile</th>
                  <th>Provider / Harness</th>
                  <th>Runtime</th>
                  <th>Binding</th>
                  <th>Observed Identity</th>
                  <th>Verification</th>
                  <th>Action</th>
                </tr>
              </thead>
              <tbody>
                {profiles.map((p) => (
                  <tr key={p.name}>
                    <td className="strong">{p.name}</td>
                    <td>
                      {p.provider} / {p.harness}
                    </td>
                    <td>
                      <code>{p.runtime}</code>
                    </td>
                    <td className="small">
                      {p.account_ref ? `account:${p.account_ref}` : null}
                      {p.local_model ? `local:${p.local_model}` : null}
                      {!p.account_ref && !p.local_model ? "—" : null}
                    </td>
                    <td className="small">
                      {p.observed_identity ? (
                        <div>
                          <SafeText text={p.observed_identity.account_label} fallback="unlabeled" />
                          <div className="muted">
                            <SafeText text={p.observed_identity.model} fallback="model unknown" />
                          </div>
                        </div>
                      ) : (
                        <span className="muted">none</span>
                      )}
                    </td>
                    <td>
                      <StatusBadge value={p.verification.state} />
                      <div className="muted small">
                        <SafeText text={formatVerification(p.verification)} />
                      </div>
                    </td>
                    <td>
                      <button
                        type="button"
                        className="btn btn-sm"
                        disabled={busyKey !== null}
                        onClick={() => handleVerifyProfile(p.name)}
                      >
                        Verify
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="local-models-heading">
        <h3 id="local-models-heading">Local Inference Models ({models.length})</h3>
        {models.length === 0 ? (
          <p className="muted">No local inference models registered.</p>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Name</th>
                  <th>Backend / Tag</th>
                  <th>Private Endpoint</th>
                  <th>Concurrency / Context</th>
                  <th>Bound Profiles</th>
                  <th>Doctor</th>
                </tr>
              </thead>
              <tbody>
                {models.map((m) => (
                  <tr key={m.name}>
                    <td className="strong">{m.name}</td>
                    <td>
                      <StatusBadge value="local" label={m.backend} /> <code>{m.model}</code>
                    </td>
                    <td>
                      <code>{m.endpoint}</code>
                    </td>
                    <td>
                      {m.max_concurrent} slot(s) · {m.max_context_tokens.toLocaleString()} tok
                    </td>
                    <td>{m.profiles.join(", ") || "—"}</td>
                    <td>
                      {m.profiles[0] && (
                        <button
                          type="button"
                          className="btn btn-sm"
                          disabled={busyKey !== null}
                          onClick={() => handleModelDoctor(m.profiles[0]!)}
                        >
                          Check
                        </button>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {modelDoctor && (
          <div className="subcard">
            <h4>Models Doctor — {modelDoctor.profile}</h4>
            <ul className="plain-list">
              {modelDoctor.report.checks.map((c) => (
                <li key={c.name}>
                  <StatusBadge value={c.status} /> <code>{c.name}</code>:{" "}
                  <SafeText text={c.detail} />
                </li>
              ))}
            </ul>
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="catalog-heading">
        <div className="panel-header">
          <h3 id="catalog-heading">Model Route Catalog ({routes.length})</h3>
          <label className="checkbox-field">
            <input
              type="checkbox"
              checked={cybersecurityOnly}
              onChange={(e) => onCybersecurityOnlyChange(e.target.checked)}
            />
            <span>Cybersecurity-eligible routes only</span>
          </label>
        </div>

        {routes.length === 0 ? (
          <p className="muted">No catalog routes returned.</p>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Route</th>
                  <th>Profile / Model</th>
                  <th>Tier & Billing</th>
                  <th>Cost / Quota</th>
                  <th>Measured Quality</th>
                  <th>Verification</th>
                  <th>Action</th>
                </tr>
              </thead>
              <tbody>
                {routes.map((r) => (
                  <tr key={r.id}>
                    <td>
                      <div className="strong">{r.id}</div>
                      {r.local_inference_only && (
                        <StatusBadge value="local-only" label="local-only" />
                      )}
                    </td>
                    <td>
                      <div>{r.profile}</div>
                      <code className="small">{formatModelSelector(r.model)}</code>
                    </td>
                    <td>
                      <StatusBadge value={r.tier} /> <StatusBadge value={r.billing_mode} />
                    </td>
                    <td className="small">
                      {r.cost.api_price ? (
                        <div>
                          in{" "}
                          {formatMoney({
                            currency: r.cost.api_price.currency,
                            micros: r.cost.api_price.input_micros_per_mtok,
                          })}
                          /Mtok · out{" "}
                          {formatMoney({
                            currency: r.cost.api_price.currency,
                            micros: r.cost.api_price.output_micros_per_mtok,
                          })}
                          /Mtok
                        </div>
                      ) : r.cost.quota ? (
                        <div>
                          quota: {r.cost.quota.remaining ?? "Unknown"} {r.cost.quota.unit}
                        </div>
                      ) : r.cost.local_compute ? (
                        <div>~{r.cost.local_compute.est_seconds_per_turn ?? "?"}s/turn</div>
                      ) : (
                        <span className="muted">Unknown</span>
                      )}
                    </td>
                    <td className="small">
                      {r.measured ? (
                        <div>
                          {(r.measured.success_permille / 10).toFixed(1)}% ok ·{" "}
                          {(r.measured.tool_reliability_permille / 10).toFixed(1)}% tools (n=
                          {r.measured.samples})
                        </div>
                      ) : (
                        <span className="muted">uncalibrated</span>
                      )}
                    </td>
                    <td>
                      <StatusBadge value={r.verification.state} />
                    </td>
                    <td>
                      <button
                        type="button"
                        className="btn btn-sm"
                        disabled={busyKey !== null}
                        onClick={() => handleVerifyRoute(r.id)}
                      >
                        Verify
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}
