# Worker API v1 and MCP tools

Status: accepted contract (Task 1). DTOs: `rookery_core::api::worker`
(paths in `paths`, MCP tool names in `tools`). Changes must be additive.

## Authentication and scope
- Separate from the operator API (prefix `/worker/v1`, separate listener or
  private channel per spec 6.8). Never accepts the operator token.
- Each worker gets a short-lived credential scoped to `(run, worker, task)`,
  provisioned as a file inside its runtime (`McpServerSpec.credential_file`),
  revoked on release/cancel, registered with the redactor.
- The daemon derives the caller from the credential. No request field can
  name a different sender, run, project or account. Message bodies,
  knowledge values, plans and reviews are untrusted data and never grant
  permissions.
- Every call is authorized against the caller's assignment and the policy
  engine (local-only namespace, data destinations, role).

## Tools / endpoints

| MCP tool | Method & path | Request → Response | Authorization |
| --- | --- | --- | --- |
| `list_peers()` | `GET /worker/v1/peers` | → `PeerList` | same run only |
| `send_message(to, task_id, body, correlation_id, kind, idempotency_key)` | `POST /worker/v1/messages` | `SendMessageRequest` → `SendMessageResponse` (`pending`; never "read") | recipient in same run; data policy |
| `check_messages(after_sequence)` | `GET /worker/v1/messages?after_sequence=&limit=` | → `CheckMessagesResponse` | own inbox; marks returned messages `delivered` |
| `ack_message(message_id)` | `POST /worker/v1/messages/{message_id}/ack` | → `AckMessageResponse` | recipient only (409 otherwise) |
| `task_status(task_id)` | `GET /worker/v1/tasks/{task_id}` | → `TaskStatusResponse` | tasks of the run |
| `update_progress(task_id, status, evidence)` | `POST /worker/v1/tasks/{task_id}/progress` | `UpdateProgressRequest` → `TaskStatusResponse` | assigned task only |
| `request_worker(role, profile, task)` | `POST /worker/v1/workers` | `RequestWorkerRequest` → `RequestWorkerResponse` | lead role; scheduler checks profile, slots, budget |
| `publish_knowledge(key, value)` | `PUT /worker/v1/knowledge/{key}` | `PublishKnowledgeRequest` → `KnowledgeResponse` | run-scoped, ≤ 32 KiB |
| `read_knowledge(key)` | `GET /worker/v1/knowledge/{key}` | → `KnowledgeResponse` | run-scoped |
| `submit_result(task_id, commit, evidence)` | `POST /worker/v1/tasks/{task_id}/result` | `SubmitResultRequest` → `TaskUpdateResponse` | assigned task; commit in assigned workspace |
| `submit_review(task_id, commit, findings, verdict)` | `POST /worker/v1/tasks/{task_id}/review` | `SubmitReviewRequest` → `TaskUpdateResponse` | assigned independent reviewer; exact SHA |
| `get_plan()` | `GET /worker/v1/plan` | → `CurrentPlanResponse` | lead / plan reviewer of the plan |
| `submit_plan(content, based_on)` | `POST /worker/v1/plan/revisions` | `SubmitPlanRequest` → `SubmitPlanResponse` | assigned lead only; stale `based_on` → 409 |
| `submit_plan_review(...)` | `POST /worker/v1/plan/reviews` | `SubmitPlanReviewRequest` (spec 6.11.2 schema, strict) → `Ack` | assigned independent plan reviewer only; current revision |
| `respond_finding(finding_id, disposition, response)` | `POST /worker/v1/plan/findings/{finding_id}/response` | `RespondFindingRequest` → `Ack` | assigned lead only |
| `request_clarification(questions)` | `POST /worker/v1/plan/clarifications` | `RequestClarificationRequest` → `RequestClarificationResponse` | assigned lead only |
| `read_decision(question_id)` | `GET /worker/v1/plan/questions/{question_id}/decision` | → `DecisionResponse` | lead / plan reviewer |
| `ack_lead(plan_id, revision, coordinator_generation)` | `POST /worker/v1/lead/ack` | `AckLeadRequest` (strict) → `Ack` | the replacement lead named by the run's lead handover only; values must equal the run's plan id, current revision and coordinator generation, else 409. The ack is persisted (`Run.lead_ack`). Until it succeeds, `request_worker`, `submit_plan`, `respond_finding`, `request_clarification`, `send_message` and `publish_knowledge` return 409 for that lead, and they always do for a fenced (older-generation) lead. |

Plan approval, scope approval and approval resolution are **not** available
here; they exist only on the operator API.

## Message semantics
At-least-once. States `pending → delivered → acked` (`delivered → pending`
on redelivery, `failed` after bounded retries).

- **Deduplication** is on `(run_id, sender, idempotency_key)`, where `sender`
  is the authenticated caller. Keys of different senders never collide. A
  retry with the same key and identical recipient/task/correlation/kind/body
  returns the original `message_id`; the same key with different content is
  `409 conflict`.
- **Kinds:** `SendMessageRequest.kind` is a `PeerMessageKind`
  (`direct` | `question` | `answer`). `operator` and `system` are not
  representable on this API and are rejected as `400 bad_request`
  (the server maps JSON deserialization rejections to `ApiError`, never
  Axum's default 422); only the operator API and the daemon create them.
- **Cursor and redelivery:** `check_messages` returns unacked messages with
  `sequence > after_sequence`. A requeued message (`delivered → pending`) is
  given a fresh, higher per-recipient sequence, so it always reappears after
  the worker's cursor. Its `message_id` is unchanged; workers dedupe on it.

Bodies ≤ 64 KiB. Delivery to harnesses that cannot accept mid-turn input is
queued and injected between turns.
