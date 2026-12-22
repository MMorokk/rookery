//! MCP stdio server (`rookery mcp serve --transport stdio`) implemented via `rmcp`.
//!
//! Exposes every tool in [`rookery_core::api::worker::tools`] and routes calls
//! either:
//! - Over authenticated HTTP to the daemon's Worker API using the short-lived
//!   worker credential file (`ROOKERY_CREDENTIAL_FILE`, never argv), over
//!   `ROOKERY_WORKER_URL` (loopback HTTP) or `ROOKERY_BROKER_SOCKET` (private
//!   Unix domain socket for isolated OCI/VM runtimes); or
//! - Directly into an in-process [`WorkerBroker`] for deterministic tests.

use std::{borrow::Cow, path::PathBuf, sync::Arc};

use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
        JsonObject, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig,
        Tool,
    },
    service::{RequestContext, RoleServer, ServiceExt},
    ErrorData as McpError, ServerHandler,
};
use rookery_core::{
    api::worker::{
        paths, tools, AckLeadRequest, CheckMessagesQuery, PublishKnowledgeRequest,
        RequestClarificationRequest, RequestWorkerRequest, RespondFindingRequest,
        SendMessageRequest, SubmitPlanRequest, SubmitPlanReviewRequest, SubmitResultRequest,
        SubmitReviewRequest, UpdateProgressRequest,
    },
    ids::{FindingId, MessageId, QuestionId, TaskId},
    redact::{redact, register_secret, unregister_secret},
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{auth::WorkerScope, broker::WorkerBroker, error::ServerError};

/// Environment variable pointing to the `0600` short-lived worker credential file.
pub const ENV_CREDENTIAL_FILE: &str = "ROOKERY_CREDENTIAL_FILE";
/// Environment variable pointing to the loopback Worker API base URL (native).
pub const ENV_WORKER_URL: &str = "ROOKERY_WORKER_URL";
/// Environment variable pointing to the private Unix socket broker (OCI/VM).
pub const ENV_BROKER_SOCKET: &str = "ROOKERY_BROKER_SOCKET";

/// Transport backend for [`RookeryMcpServer`].
#[derive(Clone)]
pub enum McpBackend {
    /// Forward calls over loopback HTTP using the worker bearer credential.
    Http {
        base_url: String,
        token: Arc<TokenGuard>,
        client: reqwest::Client,
    },
    /// Forward calls over a private Unix domain socket (`broker.sock`).
    #[cfg(unix)]
    UnixSocket {
        socket_path: PathBuf,
        token: Arc<TokenGuard>,
    },
    /// Direct in-process dispatch into [`WorkerBroker`] with an authenticated [`WorkerScope`].
    Direct {
        broker: Box<WorkerBroker>,
        scope: Box<WorkerScope>,
    },
}

/// RAII wrapper keeping the worker token registered with the redactor.
pub struct TokenGuard(String);

impl TokenGuard {
    pub fn new(token: String) -> Self {
        register_secret(&token);
        Self(token)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl Drop for TokenGuard {
    fn drop(&mut self) {
        unregister_secret(&self.0);
    }
}

/// `rmcp` MCP server exposing the rookery worker peer and planning tools.
#[derive(Clone)]
pub struct RookeryMcpServer {
    backend: McpBackend,
}

impl RookeryMcpServer {
    /// Construct an in-process MCP server directly backed by [`WorkerBroker`].
    pub fn direct(broker: WorkerBroker, scope: WorkerScope) -> Self {
        Self {
            backend: McpBackend::Direct {
                broker: Box::new(broker),
                scope: Box::new(scope),
            },
        }
    }

    /// Construct an HTTP-forwarding MCP server targeting a loopback worker API.
    pub fn http(base_url: String, token: String) -> Result<Self, ServerError> {
        let url = url::Url::parse(&base_url)
            .map_err(|_| ServerError::invalid_config("invalid worker API address"))?;
        if url.scheme() != "http"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.path() != "/"
            || !matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
                && !matches!(url.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback())
        {
            return Err(ServerError::invalid_config(
                "worker API must be a loopback HTTP address",
            ));
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| ServerError::internal(format!("failed to create HTTP client: {e}")))?;
        Ok(Self {
            backend: McpBackend::Http {
                base_url: url.origin().ascii_serialization(),
                token: Arc::new(TokenGuard::new(token)),
                client,
            },
        })
    }

    /// Construct a Unix-socket-forwarding MCP server for isolated OCI/VM workers.
    #[cfg(unix)]
    pub fn unix_socket(socket_path: PathBuf, token: String) -> Self {
        Self {
            backend: McpBackend::UnixSocket {
                socket_path,
                token: Arc::new(TokenGuard::new(token)),
            },
        }
    }

    /// Load worker credential from `ROOKERY_CREDENTIAL_FILE` and target from
    /// `ROOKERY_BROKER_SOCKET` or `ROOKERY_WORKER_URL`.
    pub async fn from_env() -> Result<Self, ServerError> {
        let cred_path = std::env::var(ENV_CREDENTIAL_FILE)
            .map_err(|_| ServerError::unauthorized(format!("{ENV_CREDENTIAL_FILE} is not set")))?;
        let meta = tokio::fs::symlink_metadata(&cred_path)
            .await
            .map_err(|_| ServerError::unauthorized("worker credential unavailable"))?;
        if !meta.is_file() || meta.len() > 4096 {
            return Err(ServerError::unauthorized("invalid worker credential file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o077 != 0 {
                return Err(ServerError::unauthorized(
                    "worker credential file must be private",
                ));
            }
        }
        let token = tokio::fs::read_to_string(&cred_path)
            .await
            .map_err(|_| ServerError::unauthorized("worker credential unavailable"))?
            .trim()
            .to_owned();
        if token.is_empty() {
            return Err(ServerError::unauthorized("worker credential file is empty"));
        }
        #[cfg(unix)]
        if let Ok(sock) = std::env::var(ENV_BROKER_SOCKET) {
            if !sock.trim().is_empty() {
                return Ok(Self::unix_socket(PathBuf::from(sock), token));
            }
        }
        let base_url = std::env::var(ENV_WORKER_URL).map_err(|_| {
            ServerError::invalid_config(format!(
                "neither {ENV_BROKER_SOCKET} nor {ENV_WORKER_URL} is set"
            ))
        })?;
        Self::http(base_url, token)
    }

    /// Run this MCP server over stdin/stdout until EOF (`rookery mcp serve --transport stdio`).
    pub async fn serve_stdio(self) -> Result<(), ServerError> {
        let transport = rmcp::transport::stdio();
        let running = self
            .serve(transport)
            .await
            .map_err(|e| ServerError::internal(format!("MCP stdio init failed: {e}")))?;
        running
            .waiting()
            .await
            .map_err(|e| ServerError::internal(format!("MCP stdio wait failed: {e}")))?;
        Ok(())
    }

    /// Return the static MCP tool catalog (all 17 worker tools).
    pub fn tool_definitions() -> Vec<Tool> {
        vec![
            make_tool(
                tools::LIST_PEERS,
                "List peers authorized within the caller's current run.",
                json!({ "type": "object", "properties": {}, "additionalProperties": false }),
            ),
            make_tool(
                tools::SEND_MESSAGE,
                "Enqueue a durable peer message to another worker in the same run.",
                json!({
                    "type": "object",
                    "required": ["to", "body"],
                    "properties": {
                        "to": { "type": "string" },
                        "task_id": { "type": ["string", "null"] },
                        "body": { "type": "string" },
                        "correlation_id": { "type": ["string", "null"] },
                        "kind": { "type": ["string", "null"], "enum": ["direct", "question", "answer", null] },
                        "idempotency_key": { "type": ["string", "null"] }
                    }
                }),
            ),
            make_tool(
                tools::CHECK_MESSAGES,
                "Read unacknowledged messages in the caller's inbox after a sequence cursor.",
                json!({
                    "type": "object",
                    "properties": {
                        "after_sequence": { "type": "integer", "minimum": 0 },
                        "limit": { "type": ["integer", "null"], "minimum": 1 }
                    }
                }),
            ),
            make_tool(
                tools::ACK_MESSAGE,
                "Acknowledge explicit consumption of a delivered inbox message.",
                json!({
                    "type": "object",
                    "required": ["message_id"],
                    "properties": { "message_id": { "type": "string" } }
                }),
            ),
            make_tool(
                tools::TASK_STATUS,
                "Inspect the status of a task in the caller's run.",
                json!({
                    "type": "object",
                    "required": ["task_id"],
                    "properties": { "task_id": { "type": "string" } }
                }),
            ),
            make_tool(
                tools::UPDATE_PROGRESS,
                "Report progress on the caller's assigned task.",
                json!({
                    "type": "object",
                    "required": ["task_id", "status", "evidence"],
                    "properties": {
                        "task_id": { "type": "string" },
                        "status": { "type": "string", "enum": ["working", "blocked", "waiting_peer"] },
                        "evidence": { "type": "string" }
                    }
                }),
            ),
            make_tool(
                tools::REQUEST_WORKER,
                "Lead-only: request a bounded dynamic worker validated by policy and budget.",
                json!({
                    "type": "object",
                    "required": ["role", "task", "reason"],
                    "properties": {
                        "role": { "type": "string" },
                        "profile": { "type": ["string", "null"] },
                        "task": { "type": "string" },
                        "reason": { "type": "string" }
                    }
                }),
            ),
            make_tool(
                tools::PUBLISH_KNOWLEDGE,
                "Store bounded run-scoped shared knowledge (<= 32 KiB).",
                json!({
                    "type": "object",
                    "required": ["key", "value"],
                    "properties": {
                        "key": { "type": "string" },
                        "value": { "type": "string" }
                    }
                }),
            ),
            make_tool(
                tools::READ_KNOWLEDGE,
                "Read run-scoped shared knowledge by key.",
                json!({
                    "type": "object",
                    "required": ["key"],
                    "properties": { "key": { "type": "string" } }
                }),
            ),
            make_tool(
                tools::SUBMIT_RESULT,
                "Submit an assigned task's commit SHA and evidence for independent review.",
                json!({
                    "type": "object",
                    "required": ["task_id", "commit", "evidence"],
                    "properties": {
                        "task_id": { "type": "string" },
                        "commit": { "type": "string" },
                        "evidence": { "type": "string" }
                    }
                }),
            ),
            make_tool(
                tools::SUBMIT_REVIEW,
                "Reviewer-only: record an independent code review on an exact commit SHA.",
                json!({
                    "type": "object",
                    "required": ["task_id", "commit", "findings", "verdict"],
                    "properties": {
                        "task_id": { "type": "string" },
                        "commit": { "type": "string" },
                        "findings": { "type": "array" },
                        "verdict": { "type": "string", "enum": ["approve", "revise", "reject"] }
                    }
                }),
            ),
            make_tool(
                tools::GET_PLAN,
                "Read the current plan and latest revision (lead or plan reviewer only).",
                json!({ "type": "object", "properties": {}, "additionalProperties": false }),
            ),
            make_tool(
                tools::ACK_LEAD,
                "Replacement-lead-only: acknowledge the plan id, revision and coordinator generation from the handover before any other coordination call.",
                json!({
                    "type": "object",
                    "required": ["revision", "coordinator_generation"],
                    "properties": {
                        "plan_id": { "type": ["string", "null"] },
                        "revision": { "type": "integer", "minimum": 0 },
                        "coordinator_generation": { "type": "integer", "minimum": 1 }
                    },
                    "additionalProperties": false
                }),
            ),
            make_tool(
                tools::SUBMIT_PLAN,
                "Lead-only: submit a new plan revision based on the current revision.",
                json!({
                    "type": "object",
                    "required": ["content", "based_on"],
                    "properties": {
                        "content": { "type": "object" },
                        "based_on": { "type": "integer", "minimum": 0 }
                    }
                }),
            ),
            make_tool(
                tools::SUBMIT_PLAN_REVIEW,
                "Plan-reviewer-only: submit structured findings, clarifications, and verdict.",
                json!({
                    "type": "object",
                    "required": ["revision", "verdict"],
                    "properties": {
                        "revision": { "type": "integer", "minimum": 1 },
                        "verdict": { "type": "string", "enum": ["approve", "revise", "reject"] },
                        "findings": { "type": "array" },
                        "clarifications": { "type": "array" },
                        "alternatives": { "type": "array" }
                    }
                }),
            ),
            make_tool(
                tools::RESPOND_FINDING,
                "Lead-only: record a disposition and response to a plan-review finding.",
                json!({
                    "type": "object",
                    "required": ["finding_id", "disposition", "response"],
                    "properties": {
                        "finding_id": { "type": "string" },
                        "disposition": { "type": "object" },
                        "response": { "type": "string" }
                    }
                }),
            ),
            make_tool(
                tools::REQUEST_CLARIFICATION,
                "Lead-only: surface grouped clarification questions to the operator.",
                json!({
                    "type": "object",
                    "required": ["questions"],
                    "properties": { "questions": { "type": "array" } }
                }),
            ),
            make_tool(
                tools::READ_DECISION,
                "Read the operator's persisted decision for a clarification question.",
                json!({
                    "type": "object",
                    "required": ["question_id"],
                    "properties": { "question_id": { "type": "string" } }
                }),
            ),
        ]
    }

    /// Execute one MCP tool invocation and return JSON output or an error.
    pub async fn dispatch_tool(
        &self,
        name: &str,
        args: Option<JsonObject>,
    ) -> Result<Value, ServerError> {
        let value = Value::Object(args.unwrap_or_default());
        match &self.backend {
            McpBackend::Direct { broker, scope } => {
                dispatch_direct(broker, scope, name, value).await
            }
            McpBackend::Http {
                base_url,
                token,
                client,
            } => dispatch_http(client, base_url, token.expose(), name, value).await,
            #[cfg(unix)]
            McpBackend::UnixSocket { socket_path, token } => {
                dispatch_unix(socket_path, token.expose(), name, value).await
            }
        }
    }
}

impl ServerHandler for RookeryMcpServer {
    fn get_info(&self) -> ServerConfig {
        let caps = ServerCapabilities::builder().enable_tools().build();
        let mut info = ServerConfig::new(caps);
        info.server_info = Implementation::new("rookery-mcp", env!("CARGO_PKG_VERSION"));
        info.instructions = Some(
            "Scoped rookery worker MCP server. All actions are authorized by the daemon against the caller's short-lived capability."
                .into(),
        );
        info
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(Self::tool_definitions()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        match self.dispatch_tool(&request.name, request.arguments).await {
            Ok(val) => {
                let text = serde_json::to_string(&val).unwrap_or_else(|_| "{}".into());
                Ok(CallToolResult::success(vec![ContentBlock::text(text)]).into())
            }
            Err(err) => {
                let err_json = json!({
                    "code": err.code,
                    "message": redact(&err.message).into_owned(),
                    "details": err.details,
                });
                Ok(CallToolResult::error(vec![ContentBlock::text(err_json.to_string())]).into())
            }
        }
    }
}

fn make_tool(name: &'static str, description: &'static str, schema: Value) -> Tool {
    let map = schema.as_object().cloned().unwrap_or_default();
    Tool::new(
        Cow::Borrowed(name),
        Cow::Borrowed(description),
        Arc::new(map),
    )
}

fn parse_args<T: serde::de::DeserializeOwned>(v: Value) -> Result<T, ServerError> {
    serde_json::from_value(v)
        .map_err(|e| ServerError::bad_request(format!("invalid tool arguments: {e}")))
}

fn to_value<T: serde::Serialize>(v: T) -> Result<Value, ServerError> {
    serde_json::to_value(v).map_err(|e| ServerError::internal(e.to_string()))
}

#[derive(Deserialize)]
struct MessageIdArg {
    message_id: MessageId,
}
#[derive(Deserialize)]
struct TaskIdArg {
    task_id: TaskId,
}
#[derive(Deserialize)]
struct UpdateProgressArgs {
    task_id: TaskId,
    #[serde(flatten)]
    body: UpdateProgressRequest,
}
#[derive(Deserialize)]
struct PublishKnowledgeArgs {
    key: String,
    value: String,
}
#[derive(Deserialize)]
struct KeyArg {
    key: String,
}
#[derive(Deserialize)]
struct SubmitResultArgs {
    task_id: TaskId,
    #[serde(flatten)]
    body: SubmitResultRequest,
}
#[derive(Deserialize)]
struct SubmitReviewArgs {
    task_id: TaskId,
    #[serde(flatten)]
    body: SubmitReviewRequest,
}
#[derive(Deserialize)]
struct RespondFindingArgs {
    finding_id: FindingId,
    #[serde(flatten)]
    body: RespondFindingRequest,
}
#[derive(Deserialize)]
struct QuestionIdArg {
    question_id: QuestionId,
}

async fn dispatch_direct(
    broker: &WorkerBroker,
    scope: &WorkerScope,
    name: &str,
    value: Value,
) -> Result<Value, ServerError> {
    if scope.role_kind == rookery_core::domain::worker::RoleKind::PlanReviewer
        && !matches!(name, tools::GET_PLAN | tools::SUBMIT_PLAN_REVIEW)
    {
        return Err(ServerError::forbidden(
            "plan reviewer tool is outside the assignment",
        ));
    }
    match name {
        tools::LIST_PEERS => to_value(broker.list_peers(scope).await?),
        tools::SEND_MESSAGE => {
            let req: SendMessageRequest = parse_args(value)?;
            to_value(broker.send_message(scope, req).await?)
        }
        tools::CHECK_MESSAGES => {
            let q: CheckMessagesQuery = parse_args(value)?;
            to_value(broker.check_messages(scope, q).await?)
        }
        tools::ACK_MESSAGE => {
            let a: MessageIdArg = parse_args(value)?;
            to_value(broker.ack_message(scope, a.message_id).await?)
        }
        tools::TASK_STATUS => {
            let a: TaskIdArg = parse_args(value)?;
            to_value(broker.task_status(scope, a.task_id).await?)
        }
        tools::UPDATE_PROGRESS => {
            let a: UpdateProgressArgs = parse_args(value)?;
            to_value(broker.update_progress(scope, a.task_id, a.body).await?)
        }
        tools::REQUEST_WORKER => {
            let req: RequestWorkerRequest = parse_args(value)?;
            to_value(broker.request_worker(scope, req).await?)
        }
        tools::PUBLISH_KNOWLEDGE => {
            let a: PublishKnowledgeArgs = parse_args(value)?;
            to_value(
                broker
                    .publish_knowledge(scope, a.key, PublishKnowledgeRequest { value: a.value })
                    .await?,
            )
        }
        tools::READ_KNOWLEDGE => {
            let a: KeyArg = parse_args(value)?;
            to_value(broker.read_knowledge(scope, &a.key).await?)
        }
        tools::SUBMIT_RESULT => {
            let a: SubmitResultArgs = parse_args(value)?;
            to_value(broker.submit_result(scope, a.task_id, a.body).await?)
        }
        tools::SUBMIT_REVIEW => {
            let a: SubmitReviewArgs = parse_args(value)?;
            to_value(broker.submit_review(scope, a.task_id, a.body).await?)
        }
        tools::GET_PLAN => to_value(broker.get_plan(scope).await?),
        tools::ACK_LEAD => {
            let req: AckLeadRequest = parse_args(value)?;
            to_value(broker.ack_lead(scope, req).await?)
        }
        tools::SUBMIT_PLAN => {
            let req: SubmitPlanRequest = parse_args(value)?;
            to_value(broker.submit_plan(scope, req).await?)
        }
        tools::SUBMIT_PLAN_REVIEW => {
            let req: SubmitPlanReviewRequest = parse_args(value)?;
            to_value(broker.submit_plan_review(scope, req).await?)
        }
        tools::RESPOND_FINDING => {
            let a: RespondFindingArgs = parse_args(value)?;
            to_value(broker.respond_finding(scope, a.finding_id, a.body).await?)
        }
        tools::REQUEST_CLARIFICATION => {
            let req: RequestClarificationRequest = parse_args(value)?;
            to_value(broker.request_clarification(scope, req).await?)
        }
        tools::READ_DECISION => {
            let a: QuestionIdArg = parse_args(value)?;
            to_value(broker.read_decision(scope, a.question_id).await?)
        }
        _ => Err(ServerError::not_found(format!("unknown MCP tool `{name}`"))),
    }
}

enum HttpMethod {
    Get,
    Post,
    Put,
}

fn map_tool_to_http(
    name: &str,
    value: Value,
) -> Result<(HttpMethod, String, Option<Value>), ServerError> {
    match name {
        tools::LIST_PEERS => Ok((HttpMethod::Get, "/worker/v1/peers".into(), None)),
        tools::SEND_MESSAGE => {
            let req: SendMessageRequest = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                "/worker/v1/messages".into(),
                Some(to_value(req)?),
            ))
        }
        tools::CHECK_MESSAGES => {
            let q: CheckMessagesQuery = parse_args(value)?;
            let mut path = format!("/worker/v1/messages?after_sequence={}", q.after_sequence);
            if let Some(limit) = q.limit {
                path.push_str(&format!("&limit={limit}"));
            }
            Ok((HttpMethod::Get, path, None))
        }
        tools::ACK_MESSAGE => {
            let a: MessageIdArg = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                format!("/worker/v1/messages/{}/ack", a.message_id),
                Some(json!({})),
            ))
        }
        tools::TASK_STATUS => {
            let a: TaskIdArg = parse_args(value)?;
            Ok((
                HttpMethod::Get,
                format!("/worker/v1/tasks/{}", a.task_id),
                None,
            ))
        }
        tools::UPDATE_PROGRESS => {
            let a: UpdateProgressArgs = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                format!("/worker/v1/tasks/{}/progress", a.task_id),
                Some(to_value(a.body)?),
            ))
        }
        tools::REQUEST_WORKER => {
            let req: RequestWorkerRequest = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                "/worker/v1/workers".into(),
                Some(to_value(req)?),
            ))
        }
        tools::PUBLISH_KNOWLEDGE => {
            let a: PublishKnowledgeArgs = parse_args(value)?;
            Ok((
                HttpMethod::Put,
                format!("/worker/v1/knowledge/{}", a.key),
                Some(to_value(PublishKnowledgeRequest { value: a.value })?),
            ))
        }
        tools::READ_KNOWLEDGE => {
            let a: KeyArg = parse_args(value)?;
            Ok((
                HttpMethod::Get,
                format!("/worker/v1/knowledge/{}", a.key),
                None,
            ))
        }
        tools::SUBMIT_RESULT => {
            let a: SubmitResultArgs = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                format!("/worker/v1/tasks/{}/result", a.task_id),
                Some(to_value(a.body)?),
            ))
        }
        tools::SUBMIT_REVIEW => {
            let a: SubmitReviewArgs = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                format!("/worker/v1/tasks/{}/review", a.task_id),
                Some(to_value(a.body)?),
            ))
        }
        tools::GET_PLAN => Ok((HttpMethod::Get, "/worker/v1/plan".into(), None)),
        tools::ACK_LEAD => {
            let req: AckLeadRequest = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                paths::LEAD_ACK.into(),
                Some(to_value(req)?),
            ))
        }
        tools::SUBMIT_PLAN => {
            let req: SubmitPlanRequest = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                "/worker/v1/plan/revisions".into(),
                Some(to_value(req)?),
            ))
        }
        tools::SUBMIT_PLAN_REVIEW => {
            let req: SubmitPlanReviewRequest = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                "/worker/v1/plan/reviews".into(),
                Some(to_value(req)?),
            ))
        }
        tools::RESPOND_FINDING => {
            let a: RespondFindingArgs = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                format!("/worker/v1/plan/findings/{}/response", a.finding_id),
                Some(to_value(a.body)?),
            ))
        }
        tools::REQUEST_CLARIFICATION => {
            let req: RequestClarificationRequest = parse_args(value)?;
            Ok((
                HttpMethod::Post,
                "/worker/v1/plan/clarifications".into(),
                Some(to_value(req)?),
            ))
        }
        tools::READ_DECISION => {
            let a: QuestionIdArg = parse_args(value)?;
            Ok((
                HttpMethod::Get,
                format!("/worker/v1/plan/questions/{}/decision", a.question_id),
                None,
            ))
        }
        _ => Err(ServerError::not_found(format!("unknown MCP tool `{name}`"))),
    }
}

async fn dispatch_http(
    client: &reqwest::Client,
    base_url: &str,
    token: &str,
    name: &str,
    value: Value,
) -> Result<Value, ServerError> {
    let (method, path, body) = map_tool_to_http(name, value)?;
    let url = format!("{base_url}{path}");
    let mut req = match method {
        HttpMethod::Get => client.get(&url),
        HttpMethod::Post => client.post(&url),
        HttpMethod::Put => client.put(&url),
    };
    req = req.header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"));
    if let Some(payload) = body {
        req = req.json(&payload);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| ServerError::dependency_unavailable(format!("worker API unreachable: {e}")))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| ServerError::internal(format!("failed to read worker API response: {e}")))?;
    if !status.is_success() {
        if let Ok(api_err) = serde_json::from_str::<rookery_core::api::ApiError>(&text) {
            return Err(ServerError {
                code: api_err.code,
                message: api_err.message,
                details: api_err.details,
            });
        }
        return Err(ServerError::internal(format!(
            "worker API returned HTTP {status}: {text}"
        )));
    }
    serde_json::from_str(&text)
        .map_err(|e| ServerError::internal(format!("invalid JSON from worker API: {e}")))
}

#[cfg(unix)]
async fn dispatch_unix(
    socket_path: &std::path::Path,
    token: &str,
    name: &str,
    value: Value,
) -> Result<Value, ServerError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (method, path, body) = map_tool_to_http(name, value)?;
    let mut stream = tokio::net::UnixStream::connect(socket_path)
        .await
        .map_err(|e| ServerError::dependency_unavailable(format!("broker socket error: {e}")))?;

    let method_str = match method {
        HttpMethod::Get => "GET",
        HttpMethod::Post => "POST",
        HttpMethod::Put => "PUT",
    };
    let payload_bytes = match body {
        Some(v) => serde_json::to_vec(&v).map_err(|e| ServerError::internal(e.to_string()))?,
        None => Vec::new(),
    };
    let mut req_head = format!(
        "{method_str} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n"
    );
    if !payload_bytes.is_empty() {
        req_head.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            payload_bytes.len()
        ));
    }
    req_head.push_str("\r\n");

    stream
        .write_all(req_head.as_bytes())
        .await
        .map_err(|e| ServerError::dependency_unavailable(format!("broker write failed: {e}")))?;
    if !payload_bytes.is_empty() {
        stream.write_all(&payload_bytes).await.map_err(|e| {
            ServerError::dependency_unavailable(format!("broker body write failed: {e}"))
        })?;
    }
    stream
        .flush()
        .await
        .map_err(|e| ServerError::dependency_unavailable(format!("broker flush failed: {e}")))?;

    let mut raw = Vec::new();
    stream
        .take(2 * 1024 * 1024)
        .read_to_end(&mut raw)
        .await
        .map_err(|e| ServerError::internal(format!("broker read failed: {e}")))?;

    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| ServerError::internal("malformed HTTP response from broker"))?;
    let head = String::from_utf8_lossy(&raw[..sep]);
    let status_code: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    let body_bytes = &raw[sep + 4..];
    let text = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        decode_chunked_body(body_bytes)?
    } else {
        String::from_utf8_lossy(body_bytes).into_owned()
    };

    if !(200..300).contains(&status_code) {
        if let Ok(api_err) = serde_json::from_str::<rookery_core::api::ApiError>(&text) {
            return Err(ServerError {
                code: api_err.code,
                message: api_err.message,
                details: api_err.details,
            });
        }
        return Err(ServerError::internal(format!(
            "broker returned HTTP {status_code}: {text}"
        )));
    }
    serde_json::from_str(&text)
        .map_err(|e| ServerError::internal(format!("invalid JSON from broker: {e}")))
}

#[cfg(unix)]
fn decode_chunked_body(mut bytes: &[u8]) -> Result<String, ServerError> {
    let mut out = Vec::new();
    while let Some(pos) = bytes.windows(2).position(|w| w == b"\r\n") {
        let size_str = std::str::from_utf8(&bytes[..pos])
            .map_err(|_| ServerError::internal("invalid chunk size encoding"))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(size_str, 16)
            .map_err(|_| ServerError::internal("invalid chunk hex size"))?;
        bytes = &bytes[pos + 2..];
        if size == 0 {
            break;
        }
        if bytes.len() < size {
            return Err(ServerError::internal("truncated chunked broker response"));
        }
        out.extend_from_slice(&bytes[..size]);
        bytes = &bytes[size..];
        if bytes.starts_with(b"\r\n") {
            bytes = &bytes[2..];
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}
