//! Narrowly scoped Worker API v1 (`/worker/v1/*`).
//!
//! Runs on a separate listener (either a dedicated loopback port or per-worker
//! Unix domain sockets bound via `rookery_runtime::Manager::bind_broker`).
//! Never accepts the operator bearer token or browser session cookies.
//! Plan approval, scope approval, and approval resolution are NOT exposed here.

use std::sync::Arc;

use axum::{
    extract::{DefaultBodyLimit, Extension, Request, State},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use rookery_core::{
    api::{
        worker::{
            paths, AckLeadRequest, AckMessageResponse, CheckMessagesQuery, CheckMessagesResponse,
            CurrentPlanResponse, DecisionResponse, KnowledgeResponse, PeerList,
            PublishKnowledgeRequest, RequestClarificationRequest, RequestClarificationResponse,
            RequestWorkerRequest, RequestWorkerResponse, RespondFindingRequest, SendMessageRequest,
            SendMessageResponse, SubmitPlanRequest, SubmitPlanResponse, SubmitPlanReviewRequest,
            SubmitResultRequest, SubmitReviewRequest, TaskStatusResponse, TaskUpdateResponse,
            UpdateProgressRequest,
        },
        Ack, MAX_REQUEST_BYTES,
    },
    ids::{FindingId, MessageId, QuestionId, TaskId, WorkerId},
};

use crate::{
    auth::{security_middleware, WorkerScope},
    broker::WorkerBroker,
    error::{ApiJson, ApiPath, ApiQuery, ServerError},
    state::DaemonState,
};

#[derive(Clone)]
struct WorkerApiState {
    daemon: DaemonState,
    broker: WorkerBroker,
    /// When serving on a per-worker Unix domain socket (`broker.sock`), pin
    /// authentication strictly to that single worker ID so a leaked token from
    /// another worker cannot even traverse this channel.
    pinned_worker: Option<WorkerId>,
}

/// Build the Worker API Axum router (served on a separate loopback listener or
/// per-worker Unix domain socket).
pub fn router(state: DaemonState) -> Router {
    router_with_pin(state, None)
}

/// Build a Worker API router pinned to a single worker's private Unix socket.
pub fn router_for_worker(state: DaemonState, worker_id: WorkerId) -> Router {
    router_with_pin(state, Some(worker_id))
}

fn router_with_pin(daemon: DaemonState, pinned_worker: Option<WorkerId>) -> Router {
    let api_state = WorkerApiState {
        broker: WorkerBroker::new(daemon.clone()),
        daemon,
        pinned_worker,
    };

    let authed = Router::new()
        .route(paths::PEERS, get(list_peers))
        .route(paths::MESSAGES, get(check_messages).post(send_message))
        .route(paths::MESSAGE_ACK, post(ack_message))
        .route(paths::TASK, get(task_status))
        .route(paths::TASK_PROGRESS, post(update_progress))
        .route(paths::TASK_RESULT, post(submit_result))
        .route(paths::TASK_REVIEW, post(submit_review))
        .route(paths::WORKERS, post(request_worker))
        .route(paths::KNOWLEDGE, get(read_knowledge).put(publish_knowledge))
        .route(paths::PLAN, get(get_plan))
        .route(paths::PLAN_REVISIONS, post(submit_plan))
        .route(paths::PLAN_REVIEWS, post(submit_plan_review))
        .route(paths::LEAD_ACK, post(ack_lead))
        .route(paths::PLAN_FINDING_RESPONSE, post(respond_finding))
        .route(paths::PLAN_CLARIFICATIONS, post(request_clarification))
        .route(paths::PLAN_DECISION, get(read_decision))
        .layer(middleware::from_fn_with_state(
            api_state.clone(),
            worker_auth_middleware,
        ));

    Router::new()
        .merge(authed)
        .fallback(worker_not_found)
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
        .layer(middleware::from_fn(security_middleware))
        .with_state(api_state)
}

/// Serve a pinned worker API over a private Unix domain socket listener
/// (created via `rookery_runtime::Manager::bind_broker`).
#[cfg(unix)]
pub fn spawn_unix_broker(
    daemon: DaemonState,
    worker_id: WorkerId,
    listener: Arc<tokio::net::UnixListener>,
) -> tokio::task::JoinHandle<()> {
    let app = router_for_worker(daemon, worker_id);
    tokio::spawn(async move {
        let _ = axum::serve(ArcUnixListener(listener), app).await;
    })
}

#[cfg(unix)]
struct ArcUnixListener(Arc<tokio::net::UnixListener>);

#[cfg(unix)]
impl axum::serve::Listener for ArcUnixListener {
    type Io = tokio::net::UnixStream;
    type Addr = tokio::net::unix::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok(tup) => return tup,
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

async fn worker_auth_middleware(
    State(state): State<WorkerApiState>,
    mut req: Request,
    next: Next,
) -> Response {
    let scope = match state
        .daemon
        .auth
        .verify_worker_request(req.headers(), req.uri().query())
        .await
    {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    if let Some(pinned) = state.pinned_worker {
        if scope.worker_id != pinned {
            return ServerError::forbidden(
                "worker credential does not match this private broker channel",
            )
            .into_response();
        }
    }
    if scope.role_kind == rookery_core::domain::worker::RoleKind::PlanReviewer
        && !matches!(req.uri().path(), paths::PLAN | paths::PLAN_REVIEWS)
    {
        return ServerError::forbidden(
            "plan reviewers can only read and review their assigned revision",
        )
        .into_response();
    }
    req.extensions_mut().insert(scope);
    next.run(req).await
}

async fn worker_not_found() -> ServerError {
    ServerError::not_found("unknown worker API endpoint")
}

async fn list_peers(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
) -> Result<Json<PeerList>, ServerError> {
    state.broker.list_peers(&caller).await.map(Json)
}

async fn send_message(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiJson(req): ApiJson<SendMessageRequest>,
) -> Result<Json<SendMessageResponse>, ServerError> {
    state.broker.send_message(&caller, req).await.map(Json)
}

async fn check_messages(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiQuery(query): ApiQuery<CheckMessagesQuery>,
) -> Result<Json<CheckMessagesResponse>, ServerError> {
    state.broker.check_messages(&caller, query).await.map(Json)
}

async fn ack_message(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiPath(message_id): ApiPath<MessageId>,
) -> Result<Json<AckMessageResponse>, ServerError> {
    state
        .broker
        .ack_message(&caller, message_id)
        .await
        .map(Json)
}

async fn task_status(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiPath(task_id): ApiPath<TaskId>,
) -> Result<Json<TaskStatusResponse>, ServerError> {
    state.broker.task_status(&caller, task_id).await.map(Json)
}

async fn update_progress(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiPath(task_id): ApiPath<TaskId>,
    ApiJson(req): ApiJson<UpdateProgressRequest>,
) -> Result<Json<TaskStatusResponse>, ServerError> {
    state
        .broker
        .update_progress(&caller, task_id, req)
        .await
        .map(Json)
}

async fn submit_result(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiPath(task_id): ApiPath<TaskId>,
    ApiJson(req): ApiJson<SubmitResultRequest>,
) -> Result<Json<TaskUpdateResponse>, ServerError> {
    state
        .broker
        .submit_result(&caller, task_id, req)
        .await
        .map(Json)
}

async fn submit_review(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiPath(task_id): ApiPath<TaskId>,
    ApiJson(req): ApiJson<SubmitReviewRequest>,
) -> Result<Json<TaskUpdateResponse>, ServerError> {
    state
        .broker
        .submit_review(&caller, task_id, req)
        .await
        .map(Json)
}

async fn request_worker(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiJson(req): ApiJson<RequestWorkerRequest>,
) -> Result<Json<RequestWorkerResponse>, ServerError> {
    state.broker.request_worker(&caller, req).await.map(Json)
}

async fn publish_knowledge(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiPath(key): ApiPath<String>,
    ApiJson(req): ApiJson<PublishKnowledgeRequest>,
) -> Result<Json<KnowledgeResponse>, ServerError> {
    state
        .broker
        .publish_knowledge(&caller, key, req)
        .await
        .map(Json)
}

async fn read_knowledge(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiPath(key): ApiPath<String>,
) -> Result<Json<KnowledgeResponse>, ServerError> {
    state.broker.read_knowledge(&caller, &key).await.map(Json)
}

async fn get_plan(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
) -> Result<Json<CurrentPlanResponse>, ServerError> {
    state.broker.get_plan(&caller).await.map(Json)
}

async fn submit_plan(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiJson(req): ApiJson<SubmitPlanRequest>,
) -> Result<Json<SubmitPlanResponse>, ServerError> {
    state.broker.submit_plan(&caller, req).await.map(Json)
}

async fn ack_lead(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiJson(req): ApiJson<AckLeadRequest>,
) -> Result<Json<Ack>, ServerError> {
    state.broker.ack_lead(&caller, req).await.map(Json)
}

async fn submit_plan_review(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiJson(req): ApiJson<SubmitPlanReviewRequest>,
) -> Result<Json<Ack>, ServerError> {
    state
        .broker
        .submit_plan_review(&caller, req)
        .await
        .map(Json)
}

async fn respond_finding(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiPath(finding_id): ApiPath<FindingId>,
    ApiJson(req): ApiJson<RespondFindingRequest>,
) -> Result<Json<Ack>, ServerError> {
    state
        .broker
        .respond_finding(&caller, finding_id, req)
        .await
        .map(Json)
}

async fn request_clarification(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiJson(req): ApiJson<RequestClarificationRequest>,
) -> Result<Json<RequestClarificationResponse>, ServerError> {
    state
        .broker
        .request_clarification(&caller, req)
        .await
        .map(Json)
}

async fn read_decision(
    State(state): State<WorkerApiState>,
    Extension(caller): Extension<WorkerScope>,
    ApiPath(question_id): ApiPath<QuestionId>,
) -> Result<Json<DecisionResponse>, ServerError> {
    state
        .broker
        .read_decision(&caller, question_id)
        .await
        .map(Json)
}
