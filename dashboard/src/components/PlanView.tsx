import { useEffect, useState, type FormEvent } from "react";
import { ApiClientError, type OperatorApiClient } from "../api/client";
import {
  computeLineDiff,
  formatActor,
  formatDisposition,
  formatTimestamp,
  serializePlanRevisionForDiff,
  shortId,
} from "../api/format";
import type { Decision, PlanView } from "../api/types";
import { SafeText } from "./SafeText";
import { StatusBadge } from "./StatusBadge";

export interface PlanViewPanelProps {
  client: OperatorApiClient;
  planId: string | null;
  runDecisions: Decision[];
  onPlanIdChange: (planId: string) => void;
  onMutated: () => void;
}

export function PlanViewPanel({
  client,
  planId,
  runDecisions,
  onPlanIdChange,
  onMutated,
}: PlanViewPanelProps) {
  const [lookupInput, setLookupInput] = useState(planId ?? "");
  const [planView, setPlanView] = useState<PlanView | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [feedback, setFeedback] = useState<string | null>(null);
  const [selectedRev, setSelectedRev] = useState<number | null>(null);
  const [diffBaseRev, setDiffBaseRev] = useState<number | null>(null);
  const [answerDrafts, setAnswerDrafts] = useState<Record<string, string>>({});
  const [busyAction, setBusyAction] = useState<string | null>(null);

  useEffect(() => {
    setLookupInput(planId ?? "");
  }, [planId]);

  useEffect(() => {
    if (!planId) {
      setPlanView(null);
      return;
    }
    let cancelled = false;
    setLoading(true);
    setError(null);
    client
      .getPlan(planId)
      .then((view) => {
        if (cancelled) return;
        setPlanView(view);
        const revs = view.revisions;
        const latest = revs[revs.length - 1]?.revision ?? null;
        const prev = revs.length > 1 ? revs[revs.length - 2]!.revision : null;
        setSelectedRev(latest);
        setDiffBaseRev(prev);
      })
      .catch((err) => {
        if (cancelled) return;
        setError(err instanceof ApiClientError ? err.message : "Failed to load plan.");
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [client, planId]);

  function handleLookupSubmit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const trimmed = lookupInput.trim();
    if (trimmed) onPlanIdChange(trimmed);
  }

  async function reloadPlan(id: string) {
    const view = await client.getPlan(id);
    setPlanView(view);
    const revs = view.revisions;
    if (revs.length > 0) {
      setSelectedRev(revs[revs.length - 1]!.revision);
      setDiffBaseRev(revs.length > 1 ? revs[revs.length - 2]!.revision : null);
    }
  }

  async function handleRequestReview() {
    if (!planView) return;
    setBusyAction("review");
    setError(null);
    setFeedback(null);
    try {
      const updated = await client.requestPlanReview(planView.plan.id);
      setPlanView(updated);
      setFeedback("Independent plan review requested.");
      onMutated();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to request review.");
    } finally {
      setBusyAction(null);
    }
  }

  async function handleApproveCurrentRevision() {
    if (!planView) return;
    const current = planView.revisions.find((r) => r.revision === planView.plan.current_revision);
    if (!current) return;
    setBusyAction("approve");
    setError(null);
    setFeedback(null);
    try {
      const res = await client.approvePlanRevision(planView.plan.id, current.revision);
      setFeedback(
        `Approved revision ${current.revision} (approval ${shortId(res.approval_id, 18)}).`,
      );
      await reloadPlan(planView.plan.id);
      onMutated();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to approve plan revision.");
    } finally {
      setBusyAction(null);
    }
  }

  async function handleAnswerQuestion(questionId: string) {
    if (!planView) return;
    const answerText = (answerDrafts[questionId] ?? "").trim();
    if (!answerText) return;
    setBusyAction(`answer-${questionId}`);
    setError(null);
    setFeedback(null);
    try {
      await client.answerPlanQuestion(planView.plan.id, questionId, answerText);
      setAnswerDrafts((prev) => ({ ...prev, [questionId]: "" }));
      setFeedback(`Recorded answer for question ${shortId(questionId, 18)}.`);
      await reloadPlan(planView.plan.id);
      onMutated();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to submit answer.");
    } finally {
      setBusyAction(null);
    }
  }

  const activeRevision =
    planView?.revisions.find((r) => r.revision === selectedRev) ??
    planView?.revisions[planView.revisions.length - 1] ??
    null;

  const baseRevision =
    diffBaseRev !== null
      ? (planView?.revisions.find((r) => r.revision === diffBaseRev) ?? null)
      : null;

  const diffLines =
    activeRevision && baseRevision && baseRevision.revision !== activeRevision.revision
      ? computeLineDiff(
          serializePlanRevisionForDiff(baseRevision),
          serializePlanRevisionForDiff(activeRevision),
        )
      : null;

  const combinedDecisions = planView
    ? [
        ...planView.decisions,
        ...runDecisions.filter((d) => !planView.decisions.some((pd) => pd.id === d.id)),
      ]
    : runDecisions;

  return (
    <div className="stack-lg">
      <section className="panel" aria-labelledby="plan-lookup-heading">
        <div className="panel-header">
          <h2 id="plan-lookup-heading">Goal, Plan & Independent Review</h2>
          <form onSubmit={handleLookupSubmit} className="inline-form">
            <input
              type="text"
              value={lookupInput}
              onChange={(e) => setLookupInput(e.target.value)}
              placeholder="plan-..."
              aria-label="Plan ID"
            />
            <button type="submit" className="btn">
              Load Plan
            </button>
          </form>
        </div>

        {error && (
          <div className="alert alert-danger" role="alert">
            <SafeText text={error} />
          </div>
        )}
        {feedback && (
          <div className="alert alert-ok" role="status">
            <SafeText text={feedback} />
          </div>
        )}

        {loading && <p className="muted">Loading plan...</p>}

        {!loading && !planView && (
          <p className="muted">
            The selected run has no attached plan. Enter a plan ID above or create one with{" "}
            <code>rookery plan create</code>.
          </p>
        )}

        {planView && (
          <div className="stack">
            <div className="panel-header">
              <div className="meta-row">
                <code>{planView.plan.id}</code>
                <StatusBadge value={planView.plan.state} />
                <span className="muted">
                  current rev <strong>{planView.plan.current_revision}</strong>
                </span>
                <span className="muted">review rounds: {planView.plan.review_rounds}</span>
              </div>
              <div className="action-bar">
                <button
                  type="button"
                  className="btn"
                  disabled={busyAction !== null}
                  onClick={handleRequestReview}
                >
                  Request Review
                </button>
                <button
                  type="button"
                  className="btn btn-primary"
                  disabled={busyAction !== null || planView.plan.current_revision === 0}
                  onClick={handleApproveCurrentRevision}
                >
                  Approve Rev {planView.plan.current_revision}
                </button>
              </div>
            </div>

            {planView.blocked_reason && (
              <div className="alert alert-warn" role="status">
                <strong>Writers blocked:</strong> <SafeText text={planView.blocked_reason} />
              </div>
            )}

            {planView.revisions.length > 0 && (
              <div className="form-row">
                <label className="field">
                  <span>Inspect revision</span>
                  <select
                    value={selectedRev ?? ""}
                    onChange={(e) => setSelectedRev(Number(e.target.value))}
                  >
                    {planView.revisions.map((rev) => (
                      <option key={rev.revision} value={rev.revision}>
                        Revision {rev.revision} ({shortId(rev.digest, 18)}) —{" "}
                        {formatActor(rev.author)}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="field">
                  <span>Diff against revision</span>
                  <select
                    value={diffBaseRev ?? ""}
                    onChange={(e) => setDiffBaseRev(e.target.value ? Number(e.target.value) : null)}
                  >
                    <option value="">(no diff)</option>
                    {planView.revisions.map((rev) => (
                      <option key={rev.revision} value={rev.revision}>
                        Revision {rev.revision}
                      </option>
                    ))}
                  </select>
                </label>
              </div>
            )}
          </div>
        )}
      </section>

      {activeRevision && (
        <section className="panel" aria-labelledby="plan-revision-heading">
          <h3 id="plan-revision-heading">
            Revision {activeRevision.revision} · <code>{activeRevision.digest}</code>
          </h3>
          <div className="meta-row muted small">
            <span>author: {formatActor(activeRevision.author)}</span>
            <span>review mode: {activeRevision.basis.review_mode}</span>
            <span>policy: {shortId(activeRevision.basis.policy_version, 18)}</span>
            <span>created: {formatTimestamp(activeRevision.created_at)}</span>
          </div>

          <div className="goal-box">
            <div className="label">Goal</div>
            <SafeText text={activeRevision.basis.goal} as="pre" className="safe-pre" />
          </div>

          <div className="goal-box">
            <div className="label">Summary</div>
            <SafeText text={activeRevision.content.summary} as="pre" className="safe-pre" />
          </div>

          <h4>Planned Task DAG ({activeRevision.content.tasks.length})</h4>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Key</th>
                  <th>Title & Description</th>
                  <th>Complexity / Risk</th>
                  <th>Dependencies</th>
                  <th>Deliverables / Acceptance</th>
                </tr>
              </thead>
              <tbody>
                {activeRevision.content.tasks.map((t) => (
                  <tr key={t.key}>
                    <td>
                      <code>{t.key}</code>
                    </td>
                    <td>
                      <div className="strong">
                        <SafeText text={t.title} />
                      </div>
                      <SafeText text={t.description} as="p" className="muted small" />
                    </td>
                    <td>
                      <StatusBadge value={t.complexity} /> <StatusBadge value={t.risk} />
                    </td>
                    <td>{t.depends_on.length > 0 ? t.depends_on.join(", ") : "—"}</td>
                    <td className="small">
                      <SafeText
                        text={[...t.deliverables, ...t.acceptance_checks].join(" · ")}
                        fallback="—"
                      />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          {diffLines && (
            <div className="stack">
              <h4>
                Diff: Revision {baseRevision!.revision} → Revision {activeRevision.revision}
              </h4>
              <div className="diff-box" aria-label="Plan revision diff">
                {diffLines.map((line, idx) => (
                  <div key={idx} className={`diff-line diff-${line.kind}`}>
                    <span className="diff-gutter">
                      {line.kind === "added" ? "+" : line.kind === "removed" ? "-" : " "}
                    </span>
                    <SafeText text={line.text} as="code" />
                  </div>
                ))}
              </div>
            </div>
          )}
        </section>
      )}

      {planView && (
        <>
          <section className="panel" aria-labelledby="findings-heading">
            <h3 id="findings-heading">
              Independent Reviewer Findings & Debate ({planView.findings.length})
            </h3>
            {planView.findings.length === 0 ? (
              <p className="muted">No reviewer findings recorded yet.</p>
            ) : (
              <div className="stack">
                {planView.findings.map((f) => (
                  <article key={f.id} className="subcard">
                    <div className="meta-row">
                      <StatusBadge value={f.severity} />
                      <StatusBadge
                        value={f.disposition.disposition}
                        label={formatDisposition(f.disposition)}
                      />
                      <span className="muted small">
                        rev {f.revision} · section: <code>{f.section_or_task}</code>
                      </span>
                    </div>
                    <div className="stack-xs">
                      <div>
                        <strong>Evidence:</strong> <SafeText text={f.evidence} />
                      </div>
                      <div>
                        <strong>Suggested change:</strong> <SafeText text={f.suggested_change} />
                      </div>
                      {f.response && (
                        <div className="debate-reply">
                          <strong>Lead counterargument / response:</strong>{" "}
                          <SafeText text={f.response} />
                        </div>
                      )}
                    </div>
                  </article>
                ))}
              </div>
            )}
          </section>

          <section className="panel" aria-labelledby="questions-heading">
            <h3 id="questions-heading">Clarification Questions ({planView.questions.length})</h3>
            {planView.questions.length === 0 ? (
              <p className="muted">No clarification questions raised.</p>
            ) : (
              <div className="stack">
                {planView.questions.map((q) => (
                  <article key={q.id} className="subcard">
                    <div className="meta-row">
                      {q.blocking && <StatusBadge value="blocking" label="blocking" />}
                      <StatusBadge
                        value={q.answer ? "ok" : "warn"}
                        label={q.answer ? "answered" : "awaiting answer"}
                      />
                      <span className="muted small">
                        rev {q.revision} · <code>{shortId(q.id, 18)}</code>
                      </span>
                    </div>
                    <p className="strong">
                      <SafeText text={q.question} />
                    </p>
                    <p className="muted small">
                      Why needed: <SafeText text={q.why_needed} />
                    </p>
                    {q.options.length > 0 && (
                      <ul className="plain-list small">
                        {q.options.map((opt, idx) => (
                          <li key={idx}>
                            <SafeText text={opt} />
                          </li>
                        ))}
                      </ul>
                    )}
                    {q.recommended_default && (
                      <p className="muted small">
                        Recommended default: <SafeText text={q.recommended_default} />
                      </p>
                    )}

                    {q.answer ? (
                      <div className="alert alert-ok">
                        <strong>Answer ({formatActor(q.answer.answered_by)}):</strong>{" "}
                        <SafeText text={q.answer.text} />{" "}
                        <span className="muted small">
                          ({formatTimestamp(q.answer.answered_at)})
                        </span>
                      </div>
                    ) : (
                      <div className="inline-form">
                        <input
                          type="text"
                          value={answerDrafts[q.id] ?? ""}
                          onChange={(e) =>
                            setAnswerDrafts((prev) => ({ ...prev, [q.id]: e.target.value }))
                          }
                          placeholder={q.recommended_default ?? "Type operator answer..."}
                          aria-label={`Answer for ${q.id}`}
                        />
                        <button
                          type="button"
                          className="btn btn-primary"
                          disabled={busyAction !== null || !(answerDrafts[q.id] ?? "").trim()}
                          onClick={() => handleAnswerQuestion(q.id)}
                        >
                          Submit Answer
                        </button>
                      </div>
                    )}
                  </article>
                ))}
              </div>
            )}
          </section>
        </>
      )}

      <section className="panel" aria-labelledby="decisions-heading">
        <h3 id="decisions-heading">Recorded Decisions ({combinedDecisions.length})</h3>
        {combinedDecisions.length === 0 ? (
          <p className="muted">No decisions recorded yet.</p>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Subject</th>
                  <th>Summary</th>
                  <th>Decided By</th>
                  <th>When</th>
                </tr>
              </thead>
              <tbody>
                {combinedDecisions.map((d) => (
                  <tr key={d.id}>
                    <td>
                      <StatusBadge value={d.subject.kind} />
                    </td>
                    <td>
                      <SafeText text={d.summary} />
                    </td>
                    <td>{formatActor(d.decided_by)}</td>
                    <td className="nowrap muted small">{formatTimestamp(d.decided_at)}</td>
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
