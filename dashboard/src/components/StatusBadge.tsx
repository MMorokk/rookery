export type BadgeTone = "neutral" | "info" | "ok" | "warn" | "danger";

const TONE_BY_STATE: Record<string, BadgeTone> = {
  // Runs
  running: "info",
  planning: "info",
  completed: "ok",
  paused: "warn",
  pending: "neutral",
  stopping: "warn",
  interrupted: "warn",
  failed: "danger",
  canceled: "neutral",
  // Workers
  starting: "info",
  idle: "ok",
  busy: "info",
  exited: "neutral",
  lost: "danger",
  // Tasks
  queued: "neutral",
  assigned: "info",
  waiting: "warn",
  pending_review: "warn",
  complete: "ok",
  // Approvals / verification / checks
  granted: "ok",
  approved: "ok",
  verified: "ok",
  ok: "ok",
  live: "ok",
  denied: "danger",
  revoked: "danger",
  fail: "danger",
  unauthorized: "danger",
  blocking: "danger",
  critical: "danger",
  high: "warn",
  warn: "warn",
  stale: "warn",
  reconnecting: "warn",
  connecting: "info",
  unverified: "neutral",
  skipped: "neutral",
  non_blocking: "info",
  // Messages
  delivered: "info",
  acked: "ok",
  // Plans
  draft: "neutral",
  review_pending: "warn",
  reviewing: "info",
  waiting_clarification: "warn",
  revised: "info",
  ready: "ok",
  executing: "info",
  superseded: "neutral",
  // Reservations
  held: "info",
  consumed: "ok",
  released: "neutral",
  // Billing / modes
  local: "ok",
  local_only: "ok",
  "local-only": "ok",
  subscription: "info",
  api: "warn",
  cybersecurity: "warn",
  standard: "neutral",
};

export interface StatusBadgeProps {
  value: string;
  label?: string;
  tone?: BadgeTone;
}

export function StatusBadge({ value, label, tone }: StatusBadgeProps) {
  const resolvedTone = tone ?? TONE_BY_STATE[value] ?? "neutral";
  return (
    <span className={`badge badge-${resolvedTone}`} data-state={value}>
      {label ?? value.replace(/_/g, " ")}
    </span>
  );
}
