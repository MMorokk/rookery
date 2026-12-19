import type {
  Actor,
  ApprovalSubject,
  EventKind,
  FindingDisposition,
  ModelSelector,
  Money,
  PlanRevision,
  ReservationKind,
  TaskState,
  VerificationStatus,
} from "./types";

export function formatMoney(money: Money): string {
  const whole = Math.floor(money.micros / 1_000_000);
  const frac = money.micros % 1_000_000;
  // Show at least 2 decimal places, up to 4 if non-zero micro cents.
  const fourDec = Math.round(frac / 100)
    .toString()
    .padStart(4, "0");
  const trimmed = fourDec.endsWith("00") ? fourDec.slice(0, 2) : fourDec;
  return `${money.currency} ${whole}.${trimmed}`;
}

export function formatTimestamp(ts: string | null | undefined): string {
  if (!ts) return "—";
  const parsed = Date.parse(ts);
  if (Number.isNaN(parsed)) return ts;
  return new Date(parsed)
    .toISOString()
    .replace("T", " ")
    .replace(/\.\d{3}Z$/, "Z");
}

export function shortId(id: string | null | undefined, max = 16): string {
  if (!id) return "—";
  if (id.length <= max) return id;
  return `${id.slice(0, max - 3)}...`;
}

export function formatActor(actor: Actor | null | undefined): string {
  if (!actor) return "—";
  switch (actor.type) {
    case "operator":
      return "operator";
    case "daemon":
      return "daemon";
    case "worker":
      return shortId(actor.id, 18);
  }
}

export function formatTaskState(state: TaskState): string {
  if (state.state === "waiting") {
    return `waiting (${state.reason.replace(/_/g, " ")})`;
  }
  return state.state.replace(/_/g, " ");
}

export function formatModelSelector(selector: ModelSelector): string {
  return selector.kind === "provider" ? selector.model_id : `local:${selector.model_ref}`;
}

export function formatVerification(v: VerificationStatus): string {
  switch (v.state) {
    case "unverified":
      return "unverified";
    case "verified":
      return `verified (${v.evidence})`;
    case "failed":
      return `failed (${v.reason})`;
    case "stale":
      return `stale since ${formatTimestamp(v.since)}`;
  }
}

export function formatDisposition(d: FindingDisposition): string {
  if (d.disposition === "rejected") {
    return `rejected: ${d.reason}`;
  }
  return d.disposition.replace(/_/g, " ");
}

export function formatReservationKind(kind: ReservationKind): string {
  switch (kind.kind) {
    case "worker_slot":
      return "worker slot";
    case "inference_slot":
      return `inference slot (${kind.pool})`;
    case "spend":
      return `spend (${formatMoney(kind.amount)})`;
    case "quota":
      return `quota (${kind.units} ${kind.unit})`;
  }
}

export function formatApprovalSubject(subject: ApprovalSubject): string {
  switch (subject.kind) {
    case "plan_revision":
      return `Plan ${shortId(subject.plan_id, 18)} rev ${subject.revision} (${shortId(subject.digest, 19)})`;
    case "scope_revision":
      return `Scope ${shortId(subject.scope_id, 18)} rev ${subject.revision} (${shortId(subject.digest, 19)})`;
    case "provider_request":
      return `Worker ${shortId(subject.worker_id, 18)} [${shortId(subject.request_id, 14)}]: ${subject.action}`;
    case "operation":
      return `Operation ${subject.operation}: ${subject.detail}`;
  }
}

export function summarizeEventKind(kind: EventKind): string {
  switch (kind.type) {
    case "run_created":
      return `Run created for project ${kind.project} (team ${kind.team})`;
    case "run_state_changed":
      return `Run ${kind.from} -> ${kind.to}${kind.reason ? `: ${kind.reason}` : ""}`;
    case "task_created":
      return `Task ${shortId(kind.task_id as string, 16)}: ${kind.title}`;
    case "task_state_changed":
      return `Task ${shortId(kind.task_id as string, 16)}: ${formatTaskState(kind.from as TaskState)} -> ${formatTaskState(kind.to as TaskState)}${kind.reason ? ` (${kind.reason})` : ""}`;
    case "worker_spawned":
      return `Worker ${shortId(kind.worker_id as string, 16)} spawned on ${kind.profile}${kind.route ? ` via ${kind.route}` : ""}`;
    case "worker_state_changed":
      return `Worker ${shortId(kind.worker_id as string, 16)}: ${kind.from} -> ${kind.to}`;
    case "worker_output":
      return `[${kind.stream}] ${shortId(kind.worker_id as string, 16)}: ${kind.text}`;
    case "message_queued":
      return `Message ${shortId(kind.message_id as string, 16)} from ${formatActor(kind.sender as Actor)} -> ${shortId(kind.recipient as string, 16)}`;
    case "message_state_changed":
      return `Message ${shortId(kind.message_id as string, 16)} -> ${kind.to}`;
    case "plan_revision_created":
      return `Plan ${shortId(kind.plan_id as string, 16)} rev ${kind.revision} (${shortId(kind.digest as string, 18)})`;
    case "plan_state_changed":
      return `Plan ${shortId(kind.plan_id as string, 16)}: ${kind.from} -> ${kind.to}`;
    case "review_finding_recorded":
      return `Finding ${shortId(kind.finding_id as string, 16)} recorded on plan ${shortId(kind.plan_id as string, 16)}`;
    case "clarification_requested":
      return `Clarification ${shortId(kind.question_id as string, 16)} requested`;
    case "clarification_answered":
      return `Clarification ${shortId(kind.question_id as string, 16)} answered`;
    case "approval_requested":
      return `Approval ${shortId(kind.approval_id as string, 16)}: ${kind.summary}`;
    case "approval_resolved":
      return `Approval ${shortId(kind.approval_id as string, 16)} -> ${kind.state}`;
    case "route_selected":
      return `Route ${kind.route} selected for ${shortId(kind.task_id as string, 16)}: ${kind.reason}`;
    case "route_escalated":
      return `Route escalated for ${shortId(kind.task_id as string, 16)}: ${kind.from} -> ${kind.to} (${kind.reason})`;
    case "reservation_changed":
      return `Reservation ${shortId(kind.reservation_id as string, 16)} -> ${kind.state}`;
    case "policy_denied":
      return `Policy denied (${kind.code}): ${kind.message}`;
    case "diagnostic":
      return `[${String(kind.level).toUpperCase()}] ${kind.message}`;
    default:
      return `${kind.type}: ${JSON.stringify(kind)}`;
  }
}

export interface DiffLine {
  kind: "same" | "added" | "removed";
  text: string;
}

export function serializePlanRevisionForDiff(rev: PlanRevision): string[] {
  const lines: string[] = [
    `# Revision ${rev.revision} (${rev.digest})`,
    `Goal: ${rev.basis.goal}`,
    `Review mode: ${rev.basis.review_mode}`,
    `Base commit: ${rev.basis.base_commit ?? "none"}`,
    `Summary: ${rev.content.summary}`,
  ];
  if (rev.basis.constraints.length > 0) {
    lines.push("Constraints:");
    for (const c of rev.basis.constraints) lines.push(`  - ${c}`);
  }
  lines.push("Tasks:");
  for (const t of rev.content.tasks) {
    lines.push(`  [${t.key}] ${t.title} (${t.complexity}/${t.risk})`);
    lines.push(`    Description: ${t.description}`);
    if (t.depends_on.length > 0) {
      lines.push(`    Depends on: ${t.depends_on.join(", ")}`);
    }
    if (t.deliverables.length > 0) {
      lines.push(`    Deliverables: ${t.deliverables.join("; ")}`);
    }
    if (t.acceptance_checks.length > 0) {
      lines.push(`    Acceptance: ${t.acceptance_checks.join("; ")}`);
    }
  }
  if (rev.content.risks.length > 0) {
    lines.push("Risks:");
    for (const r of rev.content.risks) lines.push(`  - ${r}`);
  }
  if (rev.content.verification.length > 0) {
    lines.push("Verification:");
    for (const v of rev.content.verification) lines.push(`  - ${v}`);
  }
  return lines;
}

/** Deterministic LCS line diff between two plain-text line arrays. */
export function computeLineDiff(before: string[], after: string[]): DiffLine[] {
  const m = before.length;
  const n = after.length;
  const dp: number[][] = Array.from({ length: m + 1 }, () => Array<number>(n + 1).fill(0));
  for (let i = m - 1; i >= 0; i -= 1) {
    for (let j = n - 1; j >= 0; j -= 1) {
      if (before[i] === after[j]) {
        dp[i]![j] = dp[i + 1]![j + 1]! + 1;
      } else {
        dp[i]![j] = Math.max(dp[i + 1]![j]!, dp[i]![j + 1]!);
      }
    }
  }
  const result: DiffLine[] = [];
  let i = 0;
  let j = 0;
  while (i < m && j < n) {
    if (before[i] === after[j]) {
      result.push({ kind: "same", text: before[i]! });
      i += 1;
      j += 1;
    } else if (dp[i + 1]![j]! >= dp[i]![j + 1]!) {
      result.push({ kind: "removed", text: before[i]! });
      i += 1;
    } else {
      result.push({ kind: "added", text: after[j]! });
      j += 1;
    }
  }
  while (i < m) {
    result.push({ kind: "removed", text: before[i]! });
    i += 1;
  }
  while (j < n) {
    result.push({ kind: "added", text: after[j]! });
    j += 1;
  }
  return result;
}
