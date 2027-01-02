//! The `/v1` HTTP API (`docs/API.md`): routing, request validation and authorization.
//! Rules live in `ops`; handlers check who may act, validate input, then run one
//! transaction.

use axum::extract::rejection::RawPathParamsRejection;
use axum::extract::{
    FromRequest, FromRequestParts, MatchedPath, Path, RawPathParams, Request, State,
};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post, put};
use axum::{Json, Router};
use board_proto::{
    AGENT_HEADER, AddNote, AdminUpdateDevice, Agent, AgentId, AgentState, AgentStateUpdate,
    AnswerAsk, ApiError, ApprovedAskAnswer, ApprovedBoardChange, ApprovedDeviceDrain,
    ApprovedDeviceUpdate, ApprovedProposalAccept, ApprovedTaskDrop, ApprovedTaskExpedite,
    ApprovedTaskTake, ApprovedUsageReserve, Ask, AskStatus, Board, BoardSlug, CancelRunRequest,
    CancelRunResponse, CancelSecretPrompt, ClaimCoordinator, ClaimTask, ClientError, CreateAsk,
    CreateBoard, CreateDevice, CreateFeedback, CreateLeases, CreateRun, CreateSecretPrompt,
    CreateTask, CreatedAsk, DEVICE_RPC_TIMEOUT_SECS_MAX, DeleteUsageBucketResponse, DeviceEntry,
    DeviceHeartbeat, DeviceInfo, DeviceName, DeviceRpcCall, DeviceRpcReply, DeviceRpcRequest,
    DeviceRpcResponse, DeviceToken, DispatchClaimRequest, DispatchClaimResponse, DoneTask,
    ErrorCode, ErrorLog, EventType, FeedbackResult, Handoff, HealthOverview, HealthRefreshFailure,
    HealthRefreshResponse, HostHealthAck, HostHealthReport, HostSchedulesAck, Judge, Lease,
    LeaseResult, MarkSeen, Note, PostHostSchedules, PushRunEvents, PutHandoff, PutSchedulerPolicy,
    PutUsageBucket, PutUsageBucketReserve, RUN_EVENTS_LIMIT_DEFAULT, RUN_EVENTS_LIMIT_MAX,
    RankTasks, RankedTasks, RegisterAgent, RegisterJudge, ReportUsage, ResolveFeedback, Run,
    RunEventRecord, RunFilter, RunId, Said, ScheduleCategory, ScheduleHistoryResponse,
    ScheduleListResponse, ScheduleSource, ScheduleState, SchedulerEvaluation,
    SchedulerEvaluationsResponse, SchedulerHoldsResponse, SchedulerPolicy, SchedulerPolicyResponse,
    SchedulerStats, SecretPromptView, SecretWaitResponse, SeenCursor, Snapshot, SnapshotFormat,
    SnapshotKind, Stats, SteerRunRequest, SteerRunResponse, StickyWake, SubmitSecretPrompt,
    SurfaceTaskRequest, SurfaceTaskResponse, Task, TaskAction, TaskDetail, TaskId, Timestamp,
    TouchResult, Touches, UpdateBoard, UpdateRun, UpdateTask, Updates, Usage, UsageBucket,
    UsageReserve,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tower_http::compression::CompressionLayer;

use crate::auth::{
    ApprovedCaller, Caller, DeviceTokenKind, authenticate_parts, check_known_agent_id,
};
use crate::device_rpc;
use crate::error::{Error, Result, forbidden, invalid, not_found, refused};
use crate::ops::tasks::{TaskFilter, parse_task_id};
use crate::ops::{
    agents, asks, autotune, boards, devices, dispatch, feedback, health, judges, leases, policy,
    runs, stats, tasks, updates, usage,
};
use crate::secret_broker;
use crate::state::AppState;
use crate::store::{find_handoff, get_agent, get_ask, get_board, list_boards, task_detail};
use crate::{events, snapshot, web};

/// A JSON body whose rejection is an [`ApiError`](board_proto::ApiError).
pub(crate) struct Body<T>(pub T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for Body<T> {
    type Rejection = Error;

    async fn from_request(req: Request, state: &S) -> Result<Self> {
        let Json(value) = Json::<T>::from_request(req, state).await?;
        Ok(Self(value))
    }
}

/// Query parameters whose rejection is an [`ApiError`](board_proto::ApiError).
pub(crate) struct Q<T>(pub T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequestParts<S> for Q<T> {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self> {
        let axum::extract::Query(value) =
            axum::extract::Query::<T>::from_request_parts(parts, state).await?;
        Ok(Self(value))
    }
}

fn parse_path<T: std::str::FromStr<Err = board_proto::InvalidId>>(raw: &str) -> Result<T> {
    raw.parse()
        .map_err(|e: board_proto::InvalidId| not_found(e.to_string(), "check the id in the path"))
}

fn parse_agent_path(raw: &str) -> Result<AgentId> {
    let id: AgentId = parse_path(raw)?;
    id.check_known_source()
        .map_err(|e| not_found(e.to_string(), "check the id in the path"))?;
    Ok(id)
}

pub(crate) fn router(state: AppState) -> Router {
    let v1 = Router::new()
        .route("/agents", post(register_agent).get(list_agents))
        .route("/agents/{id}", get(show_agent))
        .route("/agents/{id}/state", post(agent_state))
        .route("/agents/{id}/handoff", get(show_handoff).put(put_handoff))
        .route("/agents/{id}/said", get(list_said))
        .route("/updates", get(show_updates))
        .route("/updates/seen", put(mark_seen))
        .route("/boards", get(list_boards_h).post(create_board))
        .route(
            "/boards/{slug}",
            get(show_board).patch(update_board).delete(delete_board),
        )
        .route("/boards/{slug}/join", post(join_board))
        .route("/boards/{slug}/approved", post(approved_board_change))
        .route("/boards/{slug}/rank", post(rank_tasks))
        .route(
            "/boards/{slug}/coordinator",
            post(claim_coordinator).delete(release_coordinator),
        )
        .route(
            "/boards/{slug}/judges",
            get(list_judges).post(register_judge),
        )
        .route("/boards/{slug}/judges/{agent}", delete(end_judge))
        .route("/stats", get(show_stats))
        .route("/stats/scheduler", get(show_scheduler_stats))
        .route(
            "/scheduler/policy",
            get(show_scheduler_policy).put(put_scheduler_policy),
        )
        .route("/scheduler/evaluations", get(list_scheduler_evaluations))
        .route("/scheduler/evaluations/run", post(run_scheduler_evaluation))
        .route("/scheduler/holds", get(list_scheduler_holds))
        .route("/usage", get(show_usage).put(report_usage))
        .route("/usage/reserve", get(show_reserve).put(set_reserve))
        .route("/usage/approved", post(approved_usage_reserve))
        .route("/usage/buckets", get(list_usage_buckets))
        .route(
            "/usage/{provider}/{account}",
            put(put_usage_bucket).delete(delete_usage_bucket),
        )
        .route(
            "/usage/{provider}/{account}/reserve",
            put(put_usage_bucket_reserve),
        )
        .route(
            "/usage/{provider}/{account}/approved",
            post(approved_usage_bucket_reserve),
        )
        .route("/devices", get(list_device_entries))
        .route("/devices/{name}/heartbeat", put(device_heartbeat))
        .route("/devices/{name}/rpc", post(call_device_rpc))
        .route("/devices/{name}/rpc/poll", get(poll_device_rpc))
        .route("/devices/{name}/rpc/{id}/reply", post(reply_device_rpc))
        .route("/devices/{name}/wakes", get(list_device_wakes))
        .route("/wakes/{id}/ack", post(ack_wake))
        .route("/dispatch/claim", post(dispatch_claim))
        .route("/runs", get(list_runs).post(create_run))
        .route("/runs/{id}", get(show_run).patch(update_run))
        .route(
            "/runs/{id}/events",
            get(show_run_events).post(push_run_events),
        )
        .route("/runs/{id}/steer", post(steer_run))
        .route("/runs/{id}/cancel", post(cancel_run))
        .route("/errors", get(show_errors).post(report_error))
        .route("/tasks", get(list_tasks).post(create_task))
        .route("/tasks/{id}", get(show_task).patch(update_task))
        .route("/tasks/{id}/claim", post(claim_task))
        .route("/tasks/{id}/release", post(release_task))
        .route("/tasks/{id}/take", post(take_task))
        .route("/tasks/{id}/approved-take", post(approved_take_task))
        .route("/tasks/{id}/approved-accept", post(approved_accept_task))
        .route(
            "/tasks/{id}/approved-expedite",
            post(approved_expedite_task),
        )
        .route("/tasks/{id}/approved-drop", post(approved_drop_task))
        .route("/tasks/{id}/surface", post(surface_task))
        .route("/tasks/{id}/done", post(done_task))
        .route("/tasks/{id}/notes", post(add_note))
        .route("/leases", get(list_leases).post(create_leases))
        .route("/leases/{id}", delete(release_lease))
        .route("/touches", post(touches))
        .route("/feedback", post(create_feedback))
        .route("/feedback/{id}/resolve", post(resolve_feedback))
        .route("/asks", get(list_asks).post(create_ask))
        .route("/asks/{id}", get(show_ask))
        .route("/asks/{id}/answer", post(answer_ask))
        .route("/asks/{id}/approved", post(approved_ask_answer))
        .route("/asks/{id}/withdraw", post(withdraw_ask))
        .route("/secrets", get(list_secrets).post(create_secret))
        .route("/secrets/{id}", get(show_secret))
        .route("/secrets/{id}/wait", get(wait_secret))
        .route("/secrets/{id}/detach", post(detach_secret))
        .route("/secrets/{id}/submit", post(submit_secret))
        .route("/secrets/{id}/decline", post(decline_secret))
        .route("/secrets/{id}/cancel", post(cancel_secret))
        .route("/snapshot", get(show_snapshot))
        .route("/events", get(show_events))
        .route("/hosts/{host}/health", post(post_host_health))
        .route("/hosts/{host}/schedules", post(post_host_schedules))
        .route("/health/overview", get(show_health_overview))
        .route("/health/refresh", post(refresh_health))
        .route("/schedules", get(list_schedules_h))
        .route("/schedules/{job_key}/history", get(show_schedule_history))
        .route("/admin/devices", get(list_devices).post(create_device))
        .route(
            "/admin/devices/{name}",
            patch(admin_update_device).delete(revoke_device),
        )
        .route(
            "/admin/devices/{name}/approved-drain",
            post(approved_drain_device),
        )
        .route(
            "/admin/devices/{name}/approved-update",
            post(approved_update_device),
        )
        .fallback(unknown_api)
        .layer(middleware::from_fn_with_state(state.clone(), record_errors));
    Router::new()
        .route("/healthz", get(health))
        .nest(board_proto::API_PREFIX, v1)
        .fallback(web::serve)
        .layer(CompressionLayer::new())
        .layer(middleware::map_response_with_state(
            state.clone(),
            build_headers,
        ))
        .with_state(state)
}

/// Names this build on every answer, so clients can warn when they and the server differ.
async fn build_headers(State(state): State<AppState>, mut resp: Response) -> Response {
    let headers = resp.headers_mut();
    for (name, value) in state.build_headers() {
        headers.insert(name.clone(), value.clone());
    }
    resp
}

async fn unknown_api() -> Error {
    not_found(
        "no such endpoint",
        "check the method and path against docs/API.md",
    )
}

/// Whether `matched` (a `/v1` route template) names a target task id in `{id}`.
/// Other `{id}` routes name agents, runs, asks, leases, wakes or RPC calls and stay `None`.
fn is_task_id_route(matched: &str) -> bool {
    matched == "/v1/tasks/{id}"
        || matched.starts_with("/v1/tasks/{id}/")
        || matched == "/v1/feedback/{id}/resolve"
}

/// Records every error answered to an agent's request (one that sends `X-Board-Agent`),
/// except expected ones (`ops::feedback::is_expected`), for the feedback signals
/// (`ops::feedback::record_error`). Expected errors are skipped before the credentials are
/// checked, so they cost no read or write. Recording never changes the answer; a failure
/// to record is logged.
async fn record_errors(
    State(state): State<AppState>,
    params: std::result::Result<RawPathParams, RawPathParamsRejection>,
    req: Request,
    next: Next,
) -> Response {
    let named_agent = req.headers().contains_key(AGENT_HEADER);
    let headers = named_agent.then(|| req.headers().clone());
    let matched = req
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    let route = format!("{} {}", req.method(), matched.unwrap_or("(no route)"));
    let task = if named_agent && matched.is_some_and(is_task_id_route) {
        params.ok().and_then(|p| {
            p.iter()
                .find_map(|(k, v)| (k == "id").then(|| v.to_owned()))
        })
    } else {
        None
    };
    let response = next.run(req).await;
    if response.status() != StatusCode::SERVICE_UNAVAILABLE
        && let Some(headers) = headers
        && let Some(error) = response.extensions().get::<ApiError>()
        && !feedback::is_expected(error.code, &route, &error.message)
        // Only authenticated callers: a request without a valid token never writes.
        && let Some(agent) = authenticated_agent(&state, headers).await
    {
        let seen = feedback::ApiErrorSeen {
            agent,
            code: error.code,
            route,
            message: error.message.clone(),
            source: feedback::ErrorSource::Server,
            task,
        };
        if let Err(error) = state
            .write(move |cx| feedback::record_error(cx, seen))
            .await
        {
            tracing::warn!(%error, "recording an API error for the feedback signals failed");
        }
    }
    response
}

/// The agent a request speaks for, once its credentials check out as for a handler.
async fn authenticated_agent(state: &AppState, headers: HeaderMap) -> Option<AgentId> {
    let mut request = Request::new(());
    *request.headers_mut() = headers;
    let (mut parts, ()) = request.into_parts();
    let caller = authenticate_parts(&mut parts, state, true).await.ok()?;
    caller.agent().ok().cloned()
}

async fn health(State(state): State<AppState>) -> Result<Json<serde_json::Value>> {
    let commit = state.commit().to_owned();
    let (seq, schema) = state
        .read(|cx| {
            let schema: i64 = cx
                .db
                .pragma_query_value(None, "user_version", |r| r.get(0))?;
            Ok((cx.max_seq()?, schema))
        })
        .await?;
    Ok(Json(serde_json::json!({
        "ok": true,
        "seq": seq,
        "version": board_proto::VERSION,
        "commit": commit,
        "schema_version": schema,
        "features": board_proto::SERVER_FEATURES.split(',').collect::<Vec<_>>(),
    })))
}

// ---------------------------------------------------------------------------------------
// Agents

async fn register_agent(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<RegisterAgent>,
) -> Result<Json<Agent>> {
    caller.act_as(&req.id)?;
    caller.act_for_device(&req.device)?;
    let reg = agents::validate_register(req)?;
    let allow_device_move = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| agents::register(cx, reg, allow_device_move))
            .await?,
    ))
}

#[derive(Deserialize)]
struct AgentsQuery {
    board: Option<BoardSlug>,
    state: Option<AgentState>,
    has_paused_until: Option<bool>,
}

async fn list_agents(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<AgentsQuery>,
) -> Result<Json<Vec<Agent>>> {
    Ok(Json(
        state
            .read(move |cx| agents::list(cx, q.board.as_ref(), q.state, q.has_paused_until))
            .await?,
    ))
}

async fn show_agent(
    State(state): State<AppState>,
    _caller: Caller,
    Path(id): Path<String>,
) -> Result<Json<Agent>> {
    let id = parse_agent_path(&id)?;
    Ok(Json(state.read(move |cx| get_agent(cx, &id)).await?))
}

async fn agent_state(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(update): Body<AgentStateUpdate>,
) -> Result<Json<Agent>> {
    let id = parse_agent_path(&id)?;
    caller.act_as(&id)?;
    agents::validate_state(&update)?;
    Ok(Json(
        state
            .write(move |cx| agents::set_state(cx, &id, update))
            .await?,
    ))
}

async fn show_handoff(
    State(state): State<AppState>,
    _caller: Caller,
    Path(id): Path<String>,
) -> Result<Json<Handoff>> {
    let id = parse_agent_path(&id)?;
    let handoff = state
        .read(move |cx| {
            get_agent(cx, &id)?;
            find_handoff(cx, &id)?.ok_or_else(|| {
                not_found(
                    format!("{id} has no handoff"),
                    "write one with handoff_set (PUT /v1/agents/{id}/handoff)",
                )
            })
        })
        .await?;
    Ok(Json(handoff))
}

async fn put_handoff(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<PutHandoff>,
) -> Result<Json<Handoff>> {
    let id = parse_agent_path(&id)?;
    caller.act_as(&id)?;
    let s = state.settings();
    agents::validate_handoff(&req, s.handoff_now_max(), s.handoff_field_chars)?;
    Ok(Json(
        state
            .write(move |cx| agents::put_handoff(cx, &id, req))
            .await?,
    ))
}

// ---------------------------------------------------------------------------------------
// Boards

async fn list_boards_h(State(state): State<AppState>, _caller: Caller) -> Result<Json<Vec<Board>>> {
    Ok(Json(state.read(list_boards).await?))
}

async fn create_board(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<CreateBoard>,
) -> Result<Json<Board>> {
    let req = boards::validate_create(req, state.settings())?;
    let actor = caller.actor();
    Ok(Json(
        state
            .write(move |cx| boards::create(cx, &actor, req))
            .await?,
    ))
}

async fn show_board(
    State(state): State<AppState>,
    _caller: Caller,
    Path(slug): Path<String>,
) -> Result<Json<Board>> {
    let slug: BoardSlug = parse_path(&slug)?;
    Ok(Json(state.read(move |cx| get_board(cx, &slug)).await?))
}

async fn update_board(
    State(state): State<AppState>,
    caller: Caller,
    Path(slug): Path<String>,
    Body(req): Body<UpdateBoard>,
) -> Result<Json<Board>> {
    let slug: BoardSlug = parse_path(&slug)?;
    let req = boards::validate_update(req, state.settings())?;
    let actor = caller.actor();
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| boards::update(cx, &actor, &slug, req, by_user))
            .await?,
    ))
}

/// Applies a change to the settings only the user may raise, which the user approved in
/// their own words. It takes an approver or user login: an agent runs it on a device that
/// holds one (`board approved board update`), and the event names the agent, the device
/// and the words.
async fn approved_board_change(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Path(slug): Path<String>,
    Body(req): Body<ApprovedBoardChange>,
) -> Result<Json<Board>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved board change",
            "run `board approved board update` where the user home holds a login with a \
             token created with --approver (or --user), or ask the user with the change \
             attached (ask_user with change)",
        ));
    }
    let slug: BoardSlug = parse_path(&slug)?;
    boards::validate_approved(&req)?;
    boards::validate_change(&req.change, state.settings())?;
    // The event must name who used the user's login: a registered agent, never nobody.
    let agent = caller.agent()?.clone();
    let device = caller.device().cloned();
    Ok(Json(
        state
            .write(move |cx| {
                get_agent(cx, &agent)?;
                let approval = boards::Approval::Said {
                    said: &req.said,
                    device: device.as_ref(),
                };
                boards::update_approved(cx, agent.as_str(), &slug, &req.change, approval)
            })
            .await?,
    ))
}

/// User only: deleting cannot be undone.
async fn delete_board(
    State(state): State<AppState>,
    caller: Caller,
    Path(slug): Path<String>,
) -> Result<StatusCode> {
    caller.require_user()?;
    let slug: BoardSlug = parse_path(&slug)?;
    let actor = caller.actor();
    state
        .write(move |cx| boards::delete(cx, &actor, &slug))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn join_board(
    State(state): State<AppState>,
    caller: Caller,
    Path(slug): Path<String>,
    Body(req): Body<board_proto::JoinBoard>,
) -> Result<Json<Board>> {
    let slug: BoardSlug = parse_path(&slug)?;
    caller.act_as(&req.agent)?;
    Ok(Json(
        state
            .write(move |cx| boards::join(cx, &slug, &req.agent))
            .await?,
    ))
}

async fn claim_coordinator(
    State(state): State<AppState>,
    caller: Caller,
    Path(slug): Path<String>,
    Body(req): Body<ClaimCoordinator>,
) -> Result<Json<Board>> {
    let slug: BoardSlug = parse_path(&slug)?;
    if let Some(agent) = &req.agent {
        caller.act_as(agent)?;
    }
    caller.act_for_device(&req.device)?;
    let actor = caller.actor();
    Ok(Json(
        state
            .write(move |cx| boards::claim_coordinator(cx, &actor, &slug, req))
            .await?,
    ))
}

/// The board's coordinator registers a judge; the agent comes from `X-Board-Agent`.
async fn register_judge(
    State(state): State<AppState>,
    caller: Caller,
    Path(slug): Path<String>,
    Body(req): Body<RegisterJudge>,
) -> Result<Json<Judge>> {
    let slug: BoardSlug = parse_path(&slug)?;
    let agent = caller.agent()?.clone();
    let req = judges::validate_register(req)?;
    Ok(Json(
        state
            .write(move |cx| judges::register(cx, &agent, &slug, req))
            .await?,
    ))
}

async fn list_judges(
    State(state): State<AppState>,
    _caller: Caller,
    Path(slug): Path<String>,
) -> Result<Json<Vec<Judge>>> {
    let slug: BoardSlug = parse_path(&slug)?;
    Ok(Json(state.read(move |cx| judges::list(cx, &slug)).await?))
}

/// Ends a judge registration on `slug`; only the board's coordinator, the agent that
/// registered the judge, or the user may. Idempotent when already ended or absent.
async fn end_judge(
    State(state): State<AppState>,
    caller: Caller,
    Path((slug, agent)): Path<(String, String)>,
) -> Result<StatusCode> {
    let slug: BoardSlug = parse_path(&slug)?;
    let agent = parse_agent_path(&agent)?;
    let caller_agent = caller.agent.clone();
    let is_user = caller.is_user();
    let actor = caller.actor();
    state
        .write(move |cx| judges::end(cx, caller_agent.as_ref(), is_user, &actor, &slug, &agent))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn release_coordinator(
    State(state): State<AppState>,
    caller: Caller,
    Path(slug): Path<String>,
) -> Result<Json<Board>> {
    let slug: BoardSlug = parse_path(&slug)?;
    let actor = caller.actor();
    let device = caller.device().cloned();
    let is_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| {
                boards::release_coordinator(cx, &actor, &slug, device.as_ref(), is_user)
            })
            .await?,
    ))
}

#[derive(Deserialize)]
struct StatsQuery {
    days: Option<u32>,
}

#[derive(Deserialize)]
struct SaidQuery {
    limit: Option<usize>,
}

async fn list_said(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Q(q): Q<SaidQuery>,
) -> Result<Json<Vec<Said>>> {
    caller.require_user()?;
    let id = parse_agent_path(&id)?;
    let limit = q.limit.unwrap_or(updates::SAID_LIST_DEFAULT);
    if !(1..=updates::SAID_KEPT).contains(&limit) {
        return Err(invalid(
            format!("limit {limit} is out of range"),
            format!("send a limit from 1 to {}", updates::SAID_KEPT),
        ));
    }
    Ok(Json(
        state
            .read(move |cx| updates::list_said(cx, &id, limit))
            .await?,
    ))
}

#[derive(Deserialize)]
struct UpdatesQuery {
    since: Option<Timestamp>,
    board: Option<BoardSlug>,
}

async fn show_updates(
    State(state): State<AppState>,
    caller: Caller,
    Q(q): Q<UpdatesQuery>,
) -> Result<Json<Updates>> {
    caller.require_user()?;
    Ok(Json(
        state
            .read(move |cx| updates::updates(cx, q.since, q.board.as_ref()))
            .await?,
    ))
}

async fn mark_seen(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<MarkSeen>,
) -> Result<Json<SeenCursor>> {
    caller.require_user()?;
    Ok(Json(
        state.write(move |cx| updates::mark_seen(cx, req)).await?,
    ))
}

async fn show_stats(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<StatsQuery>,
) -> Result<Json<Stats>> {
    let days = stats::validate_days(q.days)?;
    Ok(Json(state.read(move |cx| stats::stats(cx, days)).await?))
}

#[derive(Deserialize)]
struct SchedulerStatsQuery {
    days: Option<u32>,
    board: Option<BoardSlug>,
    policy_version: Option<String>,
}

async fn show_scheduler_stats(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<SchedulerStatsQuery>,
) -> Result<Json<SchedulerStats>> {
    let days = stats::validate_days(q.days)?;
    let policy_version = q
        .policy_version
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| devices::check_token("policy_version", s, 64))
        .transpose()?;
    Ok(Json(
        state
            .read(move |cx| {
                stats::scheduler_stats(cx, days, q.board.as_ref(), policy_version.as_deref())
            })
            .await?,
    ))
}

#[derive(Deserialize)]
struct PolicyQuery {
    #[serde(default)]
    history: bool,
}

async fn show_scheduler_policy(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<PolicyQuery>,
) -> Result<Json<SchedulerPolicyResponse>> {
    Ok(Json(
        state.read(move |cx| policy::get(cx, q.history)).await?,
    ))
}

async fn put_scheduler_policy(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<PutSchedulerPolicy>,
) -> Result<Json<SchedulerPolicy>> {
    let req = policy::validate_put(req)?;
    let actor = run_actor(&caller);
    let by_user = caller.is_user();
    let caller_agent = caller.agent.clone();
    Ok(Json(
        state
            .write(move |cx| policy::put(cx, &actor, by_user, caller_agent.as_ref(), req))
            .await?,
    ))
}

#[derive(Deserialize)]
struct EvaluationsQuery {
    limit: Option<u32>,
}

async fn list_scheduler_evaluations(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<EvaluationsQuery>,
) -> Result<Json<SchedulerEvaluationsResponse>> {
    let limit = autotune::validate_limit(q.limit)?;
    Ok(Json(
        state
            .read(move |cx| autotune::list_evaluations(cx, limit))
            .await?,
    ))
}

async fn run_scheduler_evaluation(
    State(state): State<AppState>,
    caller: Caller,
) -> Result<Json<SchedulerEvaluation>> {
    caller.require_user()?;
    let actor = caller.actor();
    Ok(Json(autotune::run_now_async(&state, actor).await?))
}

async fn list_scheduler_holds(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<stats::SchedulerHoldsQuery>,
) -> Result<Json<SchedulerHoldsResponse>> {
    Ok(Json(
        state
            .read(move |cx| {
                let filter = stats::SchedulerHoldsFilter::new(cx, q)?;
                stats::scheduler_holds(cx, &filter)
            })
            .await?,
    ))
}

/// `GET /v1/usage`: the newest account usage a device reported, or `null`.
async fn show_usage(State(state): State<AppState>, _caller: Caller) -> Result<Json<Option<Usage>>> {
    Ok(Json(state.read(usage::latest).await?))
}

/// `PUT /v1/usage`: a device daemon reports the account usage it read. Device tokens only,
/// since the reading is recorded as the calling device's.
async fn report_usage(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<ReportUsage>,
) -> Result<Json<Usage>> {
    let device = caller.device().cloned().ok_or_else(|| {
        crate::error::forbidden(
            "only a device token reports usage",
            "the board daemon reports it; run it on a device with a device token",
        )
    })?;
    Ok(Json(
        state
            .write(move |cx| {
                let req = usage::validate_report(req, cx.now)?;
                usage::report(cx, &device, req)
            })
            .await?,
    ))
}

/// `GET /v1/usage/reserve`: the weekly percent kept for the user, or `null` (pace off).
async fn show_reserve(
    State(state): State<AppState>,
    _caller: Caller,
) -> Result<Json<UsageReserve>> {
    Ok(Json(state.read(usage::reserve).await?))
}

/// `PUT /v1/usage/reserve`: anyone raises the reserve or turns it on; only the user lowers
/// it or turns it off.
async fn set_reserve(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<UsageReserve>,
) -> Result<Json<UsageReserve>> {
    let req = usage::validate_reserve(req)?;
    let actor = caller.actor();
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| usage::set_reserve(cx, &actor, req, by_user, None))
            .await?,
    ))
}

/// `POST /v1/usage/approved`: applies a usage reserve change the user approved in their own
/// words (`board approved usage --reserve ... --said ...`). Takes an approver or user login
/// and a registered agent; the event records the agent, the device and the quoted words.
async fn approved_usage_reserve(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Body(req): Body<ApprovedUsageReserve>,
) -> Result<Json<UsageReserve>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved usage reserve change",
            "run `board approved usage --reserve <n|off> --said \"<their words>\"` where the \
             user home holds a login with a token created with --approver (or --user), or \
             ask the user (ask_user)",
        ));
    }
    let validated = usage::validate_approved_reserve(&req)?;
    // The event must name who used the user's login: a registered agent, never nobody.
    let agent = caller.agent()?.clone();
    let device = caller.device().cloned();
    Ok(Json(
        state
            .write(move |cx| {
                get_agent(cx, &agent)?;
                let approval = usage::ReserveApproval {
                    said: &req.said,
                    device: device.as_ref(),
                };
                usage::set_reserve(cx, agent.as_str(), validated, true, Some(approval))
            })
            .await?,
    ))
}

/// `GET /v1/usage/buckets`: lists all per-(provider, account) usage buckets.
async fn list_usage_buckets(
    State(state): State<AppState>,
    _caller: Caller,
) -> Result<Json<Vec<UsageBucket>>> {
    Ok(Json(state.read(usage::list_buckets).await?))
}

/// `PUT /v1/usage/{provider}/{account}`: a device daemon reports usage windows for one
/// `(provider, account)` bucket. Device tokens only.
async fn put_usage_bucket(
    State(state): State<AppState>,
    caller: Caller,
    Path((provider, account)): Path<(String, String)>,
    Body(req): Body<PutUsageBucket>,
) -> Result<Json<UsageBucket>> {
    let device = caller.device().cloned().ok_or_else(|| {
        crate::error::forbidden(
            "only a device token reports usage",
            "the board daemon reports it; run it on a device with a device token",
        )
    })?;
    let provider = usage::validate_bucket_key("provider", &provider)?;
    let account = usage::validate_bucket_key("account", &account)?;
    Ok(Json(
        state
            .write(move |cx| {
                let req = usage::validate_bucket_report(req, cx.now)?;
                usage::report_bucket(cx, &provider, &account, &device, req)
            })
            .await?,
    ))
}

/// `DELETE /v1/usage/{provider}/{account}`: deletes a retired `(provider, account)` usage
/// bucket along with its anchors and samples, recording a Trail Rule `usage_bucket_deleted`
/// event. User tokens and Tailscale user sessions only.
async fn delete_usage_bucket(
    State(state): State<AppState>,
    caller: Caller,
    Path((provider, account)): Path<(String, String)>,
) -> Result<Json<DeleteUsageBucketResponse>> {
    caller.require_user()?;
    let provider = usage::validate_bucket_key("provider", &provider)?;
    let account = usage::validate_bucket_key("account", &account)?;
    let actor = caller.actor();
    Ok(Json(
        state
            .write(move |cx| usage::delete_bucket(cx, &provider, &account, &actor))
            .await?,
    ))
}

/// `PUT /v1/usage/{provider}/{account}/reserve`: sets the weekly reserve for one bucket;
/// lowering it or turning it off is user-only.
async fn put_usage_bucket_reserve(
    State(state): State<AppState>,
    caller: Caller,
    Path((provider, account)): Path<(String, String)>,
    Body(req): Body<PutUsageBucketReserve>,
) -> Result<Json<UsageBucket>> {
    let provider = usage::validate_bucket_key("provider", &provider)?;
    let account = usage::validate_bucket_key("account", &account)?;
    let req = usage::validate_bucket_reserve(req)?;
    let actor = caller.actor();
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| {
                usage::set_bucket_reserve(cx, &actor, &provider, &account, req, by_user, None)
            })
            .await?,
    ))
}

/// `POST /v1/usage/{provider}/{account}/approved`: applies a usage reserve change for one
/// `(provider, account)` bucket that the user approved in their own words
/// (`board approved usage --reserve ... --said ...`). Takes an approver or user login and a
/// registered agent; the event records the agent, the device and the quoted words.
async fn approved_usage_bucket_reserve(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Path((provider, account)): Path<(String, String)>,
    Body(req): Body<ApprovedUsageReserve>,
) -> Result<Json<UsageBucket>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved usage reserve change",
            "run `board approved usage --reserve <n|off> --said \"<their words>\"` (with \
             --provider/--account for a specific bucket) where the user home holds a login \
             with a token created with --approver (or --user), or ask the user (ask_user)",
        ));
    }
    let provider = usage::validate_bucket_key("provider", &provider)?;
    let account = usage::validate_bucket_key("account", &account)?;
    let validated = usage::validate_approved_reserve(&req)?;
    // The event must name who used the user's login: a registered agent, never nobody.
    let agent = caller.agent()?.clone();
    let device = caller.device().cloned();
    Ok(Json(
        state
            .write(move |cx| {
                get_agent(cx, &agent)?;
                let approval = usage::ReserveApproval {
                    said: &req.said,
                    device: device.as_ref(),
                };
                usage::set_bucket_reserve(
                    cx,
                    agent.as_str(),
                    &provider,
                    &account,
                    validated,
                    true,
                    Some(approval),
                )
            })
            .await?,
    ))
}

async fn show_errors(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<feedback::ErrorsQuery>,
) -> Result<Json<ErrorLog>> {
    Ok(Json(
        state
            .read(move |cx| feedback::errors(cx, &feedback::ErrorsFilter::new(cx, q)?))
            .await?,
    ))
}

/// `POST /v1/errors`: records a refusal the calling agent's client made before sending,
/// with the server's own errors (source `client`), so signals count it.
async fn report_error(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<ClientError>,
) -> Result<StatusCode> {
    let seen = feedback::validate_client_error(req, caller.agent()?.clone())?;
    state
        .write(move |cx| feedback::record_error(cx, seen))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

// ---------------------------------------------------------------------------------------
// Tasks

#[derive(Deserialize)]
struct TasksQuery {
    board: Option<BoardSlug>,
    status: Option<String>,
    owner: Option<AgentId>,
    ready: Option<bool>,
    proposal: Option<bool>,
    mine: Option<bool>,
    parent: Option<TaskId>,
    live: Option<bool>,
    closed: Option<bool>,
    icebox: Option<bool>,
    q: Option<String>,
    any_word: Option<bool>,
    since: Option<String>,
    after: Option<TaskId>,
    limit: Option<usize>,
}

async fn list_tasks(
    State(state): State<AppState>,
    caller: Caller,
    Q(q): Q<TasksQuery>,
) -> Result<Json<Vec<Task>>> {
    if let Some(owner) = &q.owner {
        check_known_agent_id("owner", owner)?;
    }
    let owner = if q.mine == Some(true) {
        let me = caller.agent()?.clone();
        if q.owner.as_ref().is_some_and(|o| *o != me) {
            return Err(invalid(
                "mine=true and owner name different agents",
                "send either mine=true or owner=<agent id>",
            ));
        }
        Some(me)
    } else {
        q.owner
    };
    let search = tasks::search_words(q.q.as_deref())?;
    let any_word = q.any_word.unwrap_or(false);
    if any_word && search.words.is_empty() {
        return Err(invalid(
            "any_word=true requires a non-empty q search",
            "send q=<words> with any_word=true, or omit any_word",
        ));
    }
    let (statuses, ready) = tasks::parse_status_filter(q.status.as_deref(), q.ready)?;
    let filter = TaskFilter {
        board: q.board,
        statuses,
        owner,
        ready,
        proposal: q.proposal,
        parent: q.parent,
        live: q.live,
        closed: q.closed,
        icebox: q.icebox,
        words: search.words,
        dropped_words: search.dropped_words,
        any_word,
        since: tasks::parse_since(q.since.as_deref())?,
        after: q.after,
        limit: q
            .limit
            .unwrap_or(board_proto::TASKS_LIMIT_DEFAULT as usize)
            .clamp(1, board_proto::TASKS_LIMIT_MAX as usize),
    };
    Ok(Json(state.read(move |cx| tasks::list(cx, filter)).await?))
}

async fn create_task(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<CreateTask>,
) -> Result<Json<Task>> {
    caller.act_as(&req.agent)?;
    let req = tasks::validate_create(req, state.settings())?;
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| tasks::create(cx, req, by_user))
            .await?,
    ))
}

async fn show_task(
    State(state): State<AppState>,
    _caller: Caller,
    Path(id): Path<String>,
) -> Result<Json<TaskDetail>> {
    let id = parse_task_id(&id)?;
    Ok(Json(state.read(move |cx| task_detail(cx, &id)).await?))
}

async fn update_task(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<UpdateTask>,
) -> Result<Json<Task>> {
    let id = parse_task_id(&id)?;
    let actor_agent = caller.resolve_task_actor(req.agent.as_ref())?;
    let req = tasks::validate_update(req, state.settings())?;
    let by_user = caller.is_user();
    let task_id = id.clone();
    let actor_for_refusal = actor_agent.clone();
    let req_owner = req.owner.clone();
    let result = state
        .write(move |cx| tasks::update(cx, &task_id, actor_agent.as_ref(), req, by_user))
        .await;
    if let Err(error) = &result
        && error.code() == Some(ErrorCode::ClaimRefused)
    {
        let cause = error.to_string();
        state
            .write(move |cx| {
                let agent = match actor_for_refusal {
                    Some(agent) => agent.as_str().to_owned(),
                    None => match req_owner.as_ref() {
                        Some(raw) => crate::store::agent_by_id_or_handle(cx, raw)
                            .map(|a| a.as_str().to_owned())
                            .unwrap_or_else(|_| raw.as_str().to_owned()),
                        None => tasks::task_owner_or_user(cx, &id),
                    },
                };
                tasks::record_refusal(cx, &id, &agent, &cause, "refused")
            })
            .await?;
    }
    Ok(Json(result?))
}

async fn rank_tasks(
    State(state): State<AppState>,
    caller: Caller,
    Path(slug): Path<String>,
    Body(req): Body<RankTasks>,
) -> Result<Json<RankedTasks>> {
    let slug: BoardSlug = parse_path(&slug)?;
    let actor_agent = caller.resolve_task_actor(req.agent.as_ref())?;
    tasks::validate_rank(&req)?;
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| tasks::rank(cx, &slug, actor_agent.as_ref(), req, by_user))
            .await?,
    ))
}

async fn claim_task(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<ClaimTask>,
) -> Result<Json<Task>> {
    let id = parse_task_id(&id)?;
    caller.act_as(&req.agent)?;
    let (task, agent) = (id.clone(), req.agent.clone());
    let accept = req.accept;
    let verdict = req.verdict.clone();
    let override_limit = req.override_limit;
    let by_user = caller.is_user();
    let result = state
        .write(move |cx| {
            tasks::claim(
                cx,
                &task,
                &agent,
                accept,
                verdict.as_deref(),
                override_limit,
                by_user,
            )
        })
        .await;
    if let Err(error) = &result
        && error.code() == Some(ErrorCode::ClaimRefused)
    {
        let cause = error.to_string();
        state
            .write(move |cx| tasks::record_refusal(cx, &id, req.agent.as_str(), &cause, "refused"))
            .await?;
    }
    Ok(Json(result?))
}

async fn release_task(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<TaskAction>,
) -> Result<Json<Task>> {
    let id = parse_task_id(&id)?;
    caller.act_as(&req.agent)?;
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| tasks::release(cx, &id, &req.agent, by_user))
            .await?,
    ))
}

async fn take_task(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<TaskAction>,
) -> Result<Json<Task>> {
    let id = parse_task_id(&id)?;
    caller.act_as(&req.agent)?;
    let by_user = caller.is_user();
    let (task_id, agent) = (id.clone(), req.agent.clone());
    let result = state
        .write(move |cx| tasks::take(cx, &task_id, &agent, by_user))
        .await;
    if let Err(error) = &result
        && error.code() == Some(ErrorCode::ClaimRefused)
    {
        let cause = error.to_string();
        state
            .write(move |cx| {
                tasks::record_refusal(cx, &id, req.agent.as_str(), &cause, "take_refused")
            })
            .await?;
    }
    Ok(Json(result?))
}

/// `POST /v1/tasks/{id}/approved-take`: takes a task into `doing` for the calling agent
/// when the user explicitly approved the takeover in their own words (`board approved take`).
async fn approved_take_task(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Path(id): Path<String>,
    Body(req): Body<ApprovedTaskTake>,
) -> Result<Json<Task>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved task takeover",
            "run `board approved take <id> --said \"<their words>\"` where the user home holds \
             a login with a token created with --approver (or --user)",
        ));
    }
    let id = parse_task_id(&id)?;
    tasks::validate_approved_take(&req)?;
    let agent = caller.agent()?.clone();
    let device = caller.device().cloned();
    let (task_id, agent_for_tx) = (id.clone(), agent.clone());
    let result = state
        .write(move |cx| {
            get_agent(cx, &agent_for_tx)?;
            tasks::approved_take(cx, &task_id, &agent_for_tx, &req.said, device.as_ref())
        })
        .await;
    if let Err(error) = &result
        && error.code() == Some(ErrorCode::ClaimRefused)
    {
        let cause = error.to_string();
        state
            .write(move |cx| tasks::record_refusal(cx, &id, agent.as_str(), &cause, "take_refused"))
            .await?;
    }
    Ok(Json(result?))
}

/// `POST /v1/tasks/{id}/approved-accept`: accepts/promotes a pending proposal (and optionally
/// sets priority, ranks to top, or claims it) when the user explicitly approved it in their
/// own words (`board approved accept`).
async fn approved_accept_task(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Path(id): Path<String>,
    Body(req): Body<ApprovedProposalAccept>,
) -> Result<Json<Task>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved proposal accept",
            "run `board approved accept <id> --said \"<their words>\"` where the user home \
             holds a login with a token created with --approver (or --user)",
        ));
    }
    let id = parse_task_id(&id)?;
    tasks::validate_approved_accept(&req)?;
    let agent = caller.agent()?.clone();
    let device = caller.device().cloned();
    let (task_id, agent_for_tx) = (id.clone(), agent.clone());
    let result = state
        .write(move |cx| {
            get_agent(cx, &agent_for_tx)?;
            tasks::approved_accept(cx, &task_id, &agent_for_tx, &req, device.as_ref())
        })
        .await;
    if let Err(error) = &result
        && error.code() == Some(ErrorCode::ClaimRefused)
    {
        let cause = error.to_string();
        state
            .write(move |cx| tasks::record_refusal(cx, &id, agent.as_str(), &cause, "refused"))
            .await?;
    }
    Ok(Json(result?))
}

/// `POST /v1/tasks/{id}/approved-expedite`: sets or clears `expedited` on a task when the
/// user explicitly approved it in their own words (`board approved expedite`).
async fn approved_expedite_task(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Path(id): Path<String>,
    Body(req): Body<ApprovedTaskExpedite>,
) -> Result<Json<Task>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved task expedite",
            "run `board approved expedite <id> --said \"<their words>\"` where the user home \
             holds a login with a token created with --approver (or --user)",
        ));
    }
    let id = parse_task_id(&id)?;
    tasks::validate_approved_expedite(&req)?;
    let agent = caller.agent()?.clone();
    let device = caller.device().cloned();
    let task = state
        .write(move |cx| {
            get_agent(cx, &agent)?;
            tasks::approved_expedite(cx, &id, &agent, &req, device.as_ref())
        })
        .await?;
    Ok(Json(task))
}

/// `POST /v1/tasks/{id}/approved-drop`: moves a task (including `origin=user` tasks) to
/// `dropped` when the user explicitly approved dropping it in their own words
/// (`board approved drop`).
async fn approved_drop_task(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Path(id): Path<String>,
    Body(req): Body<ApprovedTaskDrop>,
) -> Result<Json<Task>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved task drop",
            "run `board approved drop <id> --said \"<their words>\"` (add `--reason \"<why>\"`) \
             where the user home holds a login with a token created with --approver (or --user), \
             or ask the user with --drop (ask_user with task_change={\"drop\": true}; CLI: \
             board ask --task <id> --drop)",
        ));
    }
    let id = parse_task_id(&id)?;
    let req = tasks::validate_approved_drop(req, state.settings())?;
    let agent = caller.agent()?.clone();
    let device = caller.device().cloned();
    let task = state
        .write(move |cx| {
            get_agent(cx, &agent)?;
            tasks::approved_drop(cx, &id, &agent, &req, device.as_ref())
        })
        .await?;
    Ok(Json(task))
}

fn is_surface_fallback_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("no interactive host")
        || lower.contains("unknown project")
        || lower.contains("unknown device rpc method")
        || lower.contains("did not answer rpc")
}

/// `POST /v1/tasks/{id}/surface`: surface a task into an interactive host cockpit session on
/// an online device (`task.surface` device RPC) and atomically transfer ownership to it.
///
/// Authorized for browser/CLI user callers (targeting any online device) or a device's own
/// token targeting itself (`req.device == Some(own)`), either with `X-Board-Agent: dispatch:<own>`
/// (daemon auto-surface) or without `X-Board-Agent` (local CLI self-surfacing, attributed to
/// `device:<own>` and scoped so non-user tokens cannot cancel another device's active managed
/// runs or hijack a live `doing` task on another device).
async fn surface_task(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<SurfaceTaskRequest>,
) -> Result<Json<SurfaceTaskResponse>> {
    let id = parse_task_id(&id)?;
    let own_device_self = caller.device().is_some_and(|own| {
        req.device.as_ref() == Some(own)
            && (caller.agent.is_none()
                || caller
                    .agent
                    .as_ref()
                    .and_then(AgentId::dispatch_device)
                    .as_ref()
                    == Some(own))
    });
    if !caller.is_user() && !own_device_self {
        caller.require_user()?;
    }

    let actor = caller.actor();
    let non_user_device = if caller.is_user() {
        None
    } else {
        caller.device().cloned()
    };
    let _surface_guard = state.try_begin_surface(&id, actor.clone(), req.device.clone())?;
    let explicit_device = req.device.clone();
    let ask_id = req.ask_id;
    let id_for_read = id.clone();
    let non_user_device_for_read = non_user_device.clone();
    let prepared = state
        .read(move |cx| {
            tasks::prepare_surface(
                cx,
                &id_for_read,
                explicit_device.as_ref(),
                ask_id,
                non_user_device_for_read.as_ref(),
            )
        })
        .await?;

    let mut last_error: Option<String> = None;
    let mut launched: Option<(DeviceName, serde_json::Value)> = None;
    let allow_fallback = req.device.is_none();

    for device in &prepared.candidates {
        let rpc_req = device_rpc::validate_request(DeviceRpcRequest {
            method: "task.surface".to_owned(),
            params: prepared.rpc_params.clone(),
            timeout_secs: Some(DEVICE_RPC_TIMEOUT_SECS_MAX),
        })?;
        let resp = state
            .device_rpc()
            .call(device, rpc_req, state.stopped())
            .await?;
        if resp.ok {
            launched = Some((
                device.clone(),
                resp.result.unwrap_or(serde_json::Value::Null),
            ));
            break;
        }
        let err_msg = resp
            .error
            .unwrap_or_else(|| format!("device {device} RPC task.surface failed"));
        if allow_fallback && is_surface_fallback_error(&err_msg) {
            last_error = Some(format!("{device}: {err_msg}"));
            continue;
        }
        return Err(crate::error::refused(
            err_msg,
            format!(
                "ensure `board watch` with an interactive host is running on {device}, or pass \
                 a different `--device`"
            ),
        ));
    }

    let Some((device, val)) = launched else {
        let detail = last_error.unwrap_or_else(|| {
            format!("no online device could surface {id} into an interactive host")
        });
        return Err(crate::error::refused(
            detail,
            "ensure an online device has `[interactive_host]` enabled and the task's repo configured in `config.toml`, then retry",
        ));
    };

    let host_kind = val["host_kind"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_owned();
    let native_id_key = val["native_id_key"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("session_id")
        .to_owned();
    let session_id = val["session_id"]
        .as_str()
        .or_else(|| val["thread_id"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            Error::Internal(format!(
                "device {device} task.surface response missing session_id"
            ))
        })?
        .to_owned();
    let agent_id_raw = val["agent_id"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("{host_kind}:{session_id}"));
    let agent_id: AgentId = agent_id_raw.parse().map_err(|e| {
        Error::Internal(format!(
            "device {device} task.surface returned invalid agent_id {agent_id_raw:?}: {e}"
        ))
    })?;
    agent_id.check_known_source().map_err(|e| {
        Error::Internal(format!(
            "device {device} task.surface returned invalid agent_id {agent_id_raw:?}: {e}"
        ))
    })?;

    let opt_str = |key: &str| {
        val[key]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let runtime = opt_str("runtime")
        .and_then(|s| {
            serde_json::from_value::<board_proto::Runtime>(serde_json::Value::String(
                s.to_ascii_lowercase(),
            ))
            .ok()
        })
        .filter(|rt| *rt != board_proto::Runtime::Unknown);
    let outcome = tasks::SurfaceLaunchOutcome {
        device,
        host_kind,
        native_id_key,
        session_id,
        agent_id,
        runtime,
        deep_link: opt_str("deep_link"),
        project: opt_str("project"),
        worktree: opt_str("worktree").or_else(|| opt_str("cwd")),
        worktree_id: opt_str("worktree_id"),
        branch: opt_str("branch"),
        transcript_path: opt_str("transcript_path"),
        title: opt_str("title"),
        repo: prepared.repo,
        ask_id: prepared.focused_ask_id,
        expected_owner: prepared.expected_owner,
    };
    let resp = state
        .write(move |cx| tasks::commit_surface(cx, &id, &actor, non_user_device.as_ref(), outcome))
        .await?;
    Ok(Json(resp))
}

async fn done_task(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<DoneTask>,
) -> Result<Json<Task>> {
    let id = parse_task_id(&id)?;
    caller.act_as(&req.agent)?;
    tasks::validate_done(&req, &id)?;
    Ok(Json(
        state.write(move |cx| tasks::done(cx, &id, req)).await?,
    ))
}

async fn add_note(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<AddNote>,
) -> Result<Json<Note>> {
    let id = parse_task_id(&id)?;
    caller.act_as(&req.agent)?;
    tasks::validate_note(&req, state.settings())?;
    Ok(Json(
        state.write(move |cx| tasks::add_note(cx, &id, req)).await?,
    ))
}

// ---------------------------------------------------------------------------------------
// Leases and touches

#[derive(Deserialize)]
struct LeasesQuery {
    board: Option<BoardSlug>,
    repo: Option<String>,
    mine: Option<bool>,
    agent: Option<AgentId>,
    task: Option<TaskId>,
}

async fn list_leases(
    State(state): State<AppState>,
    caller: Caller,
    Q(q): Q<LeasesQuery>,
) -> Result<Json<Vec<Lease>>> {
    if let Some(agent) = &q.agent {
        check_known_agent_id("agent", agent)?;
    }
    let agent = if q.mine == Some(true) {
        let me = caller.agent()?.clone();
        if q.agent.as_ref().is_some_and(|a| *a != me) {
            return Err(invalid(
                "mine=true and agent name different agents",
                "send either mine=true or agent=<agent id>",
            ));
        }
        Some(me)
    } else {
        q.agent
    };
    let repo = q
        .repo
        .as_deref()
        .map(crate::text::normalize_repo)
        .transpose()?;
    let filter = leases::LeaseFilter {
        board: q.board,
        repo,
        agent,
        task: q.task,
    };
    Ok(Json(state.read(move |cx| leases::list(cx, &filter)).await?))
}

async fn create_leases(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<CreateLeases>,
) -> Result<Json<LeaseResult>> {
    caller.act_as(&req.agent)?;
    let valid = leases::validate_create(req)?;
    Ok(Json(
        state.write(move |cx| leases::create(cx, valid)).await?,
    ))
}

async fn release_lease(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<i64>,
) -> Result<StatusCode> {
    let agent = caller.agent()?.clone();
    state
        .write(move |cx| leases::release(cx, id, &agent))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn touches(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<Touches>,
) -> Result<Json<TouchResult>> {
    caller.act_as(&req.agent)?;
    let req = leases::validate_touches(req)?;
    Ok(Json(state.write(move |cx| leases::touch(cx, req)).await?))
}

// ---------------------------------------------------------------------------------------
// Feedback

async fn create_feedback(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<CreateFeedback>,
) -> Result<Json<FeedbackResult>> {
    let reporter = caller.agent()?.clone();
    let report = feedback::validate_create(req, state.settings(), reporter)?;
    Ok(Json(
        state.write(move |cx| feedback::report(cx, report)).await?,
    ))
}

async fn resolve_feedback(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<ResolveFeedback>,
) -> Result<Json<Task>> {
    let id = parse_task_id(&id)?;
    let by_user = caller.is_user();
    let agent = if by_user {
        caller.agent.clone()
    } else {
        Some(caller.agent()?.clone())
    };
    feedback::validate_resolve(&req)?;
    Ok(Json(
        state
            .write(move |cx| feedback::resolve(cx, &id, req, agent, by_user))
            .await?,
    ))
}

// ---------------------------------------------------------------------------------------
// Asks

#[derive(Deserialize)]
struct AsksQuery {
    status: Option<AskStatus>,
    board: Option<BoardSlug>,
    limit: Option<u32>,
}

async fn list_asks(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<AsksQuery>,
) -> Result<Json<Vec<Ask>>> {
    Ok(Json(
        state
            .read(move |cx| {
                // A limit of 0 reads as 1, as for tasks. No upper bound: without a limit
                // the list holds every ask anyway.
                asks::list(cx, q.status, q.board.as_ref(), q.limit.map(|n| n.max(1)))
            })
            .await?,
    ))
}

async fn show_ask(
    State(state): State<AppState>,
    _caller: Caller,
    Path(id): Path<i64>,
) -> Result<Json<Ask>> {
    Ok(Json(state.read(move |cx| get_ask(cx, id)).await?))
}

async fn create_ask(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<CreateAsk>,
) -> Result<Json<CreatedAsk>> {
    caller.act_as(&req.agent)?;
    asks::validate_create(&req, state.settings())?;
    Ok(Json(state.write(move |cx| asks::create(cx, req)).await?))
}

async fn answer_ask(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<i64>,
    Body(req): Body<AnswerAsk>,
) -> Result<Json<Ask>> {
    caller.require_user()?;
    asks::validate_answer(&req, state.settings())?;
    let via = caller.answered_via();
    Ok(Json(
        state
            .write(move |cx| asks::answer(cx, id, &req.answer, via))
            .await?,
    ))
}

/// `POST /v1/asks/{id}/approved`: answers an open ask that the user answered or approved in
/// their own words in an interactive session (`board approved answer`).
async fn approved_ask_answer(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Path(id): Path<i64>,
    Body(req): Body<ApprovedAskAnswer>,
) -> Result<Json<Ask>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved ask answer",
            "run `board approved answer <id> \"<answer>\" --said \"<their words>\"` where the \
             user home holds a login with a token created with --approver (or --user), or let \
             the user answer on the web or Telegram",
        ));
    }
    asks::validate_approved_answer(&req, state.settings())?;
    let agent = caller.agent()?.clone();
    let device = caller.device().cloned();
    let via = caller.answered_via();
    Ok(Json(
        state
            .write(move |cx| {
                get_agent(cx, &agent)?;
                asks::answer_approved(cx, id, &agent, &req.answer, via, &req.said, device.as_ref())
            })
            .await?,
    ))
}

async fn withdraw_ask(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<i64>,
    Body(req): Body<TaskAction>,
) -> Result<Json<Ask>> {
    caller.act_as(&req.agent)?;
    Ok(Json(
        state
            .write(move |cx| asks::withdraw(cx, id, &req.agent))
            .await?,
    ))
}

// ---------------------------------------------------------------------------------------
// Snapshots and events

#[derive(Deserialize)]
struct SnapshotQuery {
    agent: Option<AgentId>,
    kind: Option<SnapshotKind>,
    since: Option<i64>,
    format: Option<SnapshotFormat>,
    board: Option<BoardSlug>,
}

async fn show_snapshot(
    State(state): State<AppState>,
    caller: Caller,
    Q(q): Q<SnapshotQuery>,
) -> Result<Json<Snapshot>> {
    if let Some(agent) = &q.agent {
        check_known_agent_id("agent", agent)?;
    }
    let agent = match (q.agent, &caller.agent) {
        (Some(agent), Some(_)) => {
            caller.act_as(&agent)?;
            agent
        }
        (None, Some(header)) => header.clone(),
        (Some(agent), None) if caller.is_user() => agent,
        (_, None) => {
            return Err(invalid(
                "X-Board-Agent is missing",
                "send the header X-Board-Agent: <your agent id>",
            ));
        }
    };
    // Only the agent itself moves its cursor; the user may look without disturbing it.
    let advance = caller.agent.as_ref() == Some(&agent);
    let req = snapshot::Request {
        agent,
        kind: q.kind.unwrap_or(SnapshotKind::Full),
        since: q.since,
        format: q.format.unwrap_or_default(),
        board: q.board,
    };
    let snapshot = if advance {
        // Rendered on a read connection, so snapshots of many agents render at once and
        // the writer is held only to move the cursor.
        state
            .read_then_write(move |cx| snapshot::snapshot(cx, req), snapshot::advance)
            .await?
    } else {
        state
            .read(move |cx| Ok(snapshot::snapshot(cx, req)?.snapshot))
            .await?
    };
    Ok(Json(snapshot))
}

#[derive(Deserialize)]
struct EventsQuery {
    since: Option<String>,
    before: Option<String>,
    board: Option<BoardSlug>,
    #[serde(rename = "type")]
    event_type: Option<String>,
    limit: Option<u32>,
    #[serde(default)]
    latest: bool,
}

fn parse_before(raw: Option<&str>) -> Result<Option<i64>> {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let parsed = if raw.bytes().all(|b| b.is_ascii_digit()) {
        raw.parse::<i64>().ok()
    } else {
        None
    };
    parsed.map(Some).ok_or_else(|| {
        invalid(
            "before must be a non-negative event sequence number",
            "send before=<seq> (an event's seq) for JSON pages, or omit before",
        )
    })
}

fn parse_event_types(raw: Option<&str>) -> Result<Vec<EventType>> {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(Vec::new());
    };
    let mut types = Vec::new();
    for part in raw.split(',') {
        let name = part.trim();
        if name.is_empty() {
            return Err(invalid(
                "empty event type in type filter",
                "send comma-separated event types such as type=board_updated,task_done (see board log --help)",
            ));
        }
        let parsed: EventType =
            serde_json::from_value(serde_json::Value::String(name.to_owned())).map_err(|_| {
                invalid(
                    format!("unknown event type {name:?}"),
                    "send valid event types (for example board_updated, task_done, ask_created; see board log --help or docs/API.md)",
                )
            })?;
        if parsed == EventType::Unknown {
            return Err(invalid(
                format!("unknown event type {name:?}"),
                "send valid event types (for example board_updated, task_done, ask_created; see board log --help or docs/API.md)",
            ));
        }
        if !types.contains(&parsed) {
            types.push(parsed);
        }
    }
    Ok(types)
}

async fn show_events(
    State(state): State<AppState>,
    _caller: Caller,
    headers: HeaderMap,
    Q(q): Q<EventsQuery>,
) -> Result<Response> {
    let types = parse_event_types(q.event_type.as_deref())?;
    let since = tasks::parse_since(q.since.as_deref())?;
    let before = parse_before(q.before.as_deref())?;
    let wants_stream = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/event-stream"));
    if wants_stream {
        if q.latest {
            return Err(invalid(
                "latest is not supported on text/event-stream",
                "omit latest for SSE streaming, or omit Accept: text/event-stream for a JSON page",
            ));
        }
        if before.is_some() {
            return Err(invalid(
                "before is not supported on text/event-stream",
                "omit before for SSE streaming, or omit Accept: text/event-stream for a JSON page",
            ));
        }
        let resume = headers
            .get("last-event-id")
            .map(|v| {
                v.to_str()
                    .ok()
                    .and_then(|s| s.trim().parse::<i64>().ok())
                    .ok_or_else(|| {
                        invalid(
                            "Last-Event-ID is not an event sequence number",
                            "send the id of the last event received, or leave it out",
                        )
                    })
            })
            .transpose()?;
        let since_seq = match (resume, since) {
            (Some(seq), _) => seq,
            (None, None) => 0,
            (None, Some(tasks::Since::Seq(seq))) => seq,
            (None, Some(tasks::Since::At(_))) => {
                return Err(invalid(
                    "event stream since must be an event sequence number",
                    "send since=<seq> or Last-Event-ID=<seq> for text/event-stream, or omit Accept: text/event-stream for a JSON page",
                ));
            }
        };
        return Ok(events::stream(state, since_seq, q.board, types).into_response());
    }
    let limit = q
        .limit
        .unwrap_or(events::DEFAULT_LIMIT)
        .clamp(1, events::MAX_LIMIT);
    let latest = q.latest;
    let page = state
        .read(move |cx| {
            events::page_query(cx, since, before, q.board.as_ref(), &types, limit, latest)
        })
        .await?;
    Ok(Json(page).into_response())
}

// ---------------------------------------------------------------------------------------
// Devices (fleet registry & heartbeats)

async fn list_device_entries(
    State(state): State<AppState>,
    _caller: Caller,
) -> Result<Json<Vec<DeviceEntry>>> {
    Ok(Json(state.read(devices::list_entries).await?))
}

async fn device_heartbeat(
    State(state): State<AppState>,
    caller: Caller,
    Path(name): Path<String>,
    Body(req): Body<DeviceHeartbeat>,
) -> Result<Json<DeviceEntry>> {
    let name: DeviceName = parse_path(&name)?;
    caller.act_for_device(&name)?;
    let req = devices::validate_heartbeat(req)?;
    Ok(Json(
        state
            .write(move |cx| devices::heartbeat(cx, &name, req))
            .await?,
    ))
}

/// Checks that `caller` is strictly `device`'s own daemon (device bearer token for `device`,
/// and no ordinary worker `X-Board-Agent` header). Rejects browser users, other device
/// tokens (even `--user` tokens belonging to another device), and worker agents.
fn require_device_rpc_worker(caller: &Caller, device: &DeviceName) -> Result<()> {
    match caller.device() {
        Some(own) if own == device => {}
        Some(own) => {
            return Err(forbidden(
                format!("this token belongs to device {own}, not {device}"),
                format!("only device {device}'s own daemon may poll or reply to its RPCs"),
            ));
        }
        None => {
            return Err(forbidden(
                "only a device token may poll or reply to device RPCs",
                format!("authenticate with device {device}'s bearer token"),
            ));
        }
    }
    if let Some(agent) = &caller.agent
        && agent.dispatch_device().as_ref() != Some(device)
    {
        return Err(forbidden(
            format!("agent {agent} cannot poll or reply to RPCs for device {device}"),
            format!(
                "only device {device}'s daemon (no X-Board-Agent or dispatch:{device}) may \
                 handle its RPCs"
            ),
        ));
    }
    Ok(())
}

async fn call_device_rpc(
    State(state): State<AppState>,
    caller: Caller,
    Path(name): Path<String>,
    Body(req): Body<DeviceRpcRequest>,
) -> Result<Json<DeviceRpcResponse>> {
    caller.require_user()?;
    let name: DeviceName = parse_path(&name)?;
    let req = device_rpc::validate_request(req)?;
    let check_name = name.clone();
    state
        .read(move |cx| devices::get_active_entry(cx, &check_name))
        .await?;
    let resp = state.device_rpc().call(&name, req, state.stopped()).await?;
    Ok(Json(resp))
}

#[derive(Deserialize)]
struct DeviceRpcPollQuery {
    wait_secs: Option<u64>,
}

async fn poll_device_rpc(
    State(state): State<AppState>,
    caller: Caller,
    Path(name): Path<String>,
    Q(q): Q<DeviceRpcPollQuery>,
) -> Result<Json<Vec<DeviceRpcCall>>> {
    let name: DeviceName = parse_path(&name)?;
    require_device_rpc_worker(&caller, &name)?;
    let wait_secs = device_rpc::validate_poll_wait(q.wait_secs)?;
    let calls = state
        .device_rpc()
        .poll(&name, wait_secs, state.stopped())
        .await;
    Ok(Json(calls))
}

async fn reply_device_rpc(
    State(state): State<AppState>,
    caller: Caller,
    Path((name, id)): Path<(String, String)>,
    Body(reply): Body<DeviceRpcReply>,
) -> Result<StatusCode> {
    let name: DeviceName = parse_path(&name)?;
    require_device_rpc_worker(&caller, &name)?;
    let id = devices::check_token("id", &id, 64)?;
    let reply = device_rpc::validate_reply(reply)?;
    state.device_rpc().reply(&name, &id, reply)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_device_wakes(
    State(state): State<AppState>,
    caller: Caller,
    Path(name): Path<String>,
) -> Result<Json<Vec<StickyWake>>> {
    let name: DeviceName = parse_path(&name)?;
    caller.act_for_device(&name)?;
    require_managed_run_caller(&caller, &name)?;
    Ok(Json(
        state
            .read(move |cx| runs::list_device_wakes(cx, &name))
            .await?,
    ))
}

async fn ack_wake(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<i64>,
) -> Result<Json<StickyWake>> {
    let device = caller.device().cloned();
    let agent = caller.agent.clone();
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| runs::ack_wake(cx, id, device.as_ref(), agent.as_ref(), by_user))
            .await?,
    ))
}

// ---------------------------------------------------------------------------------------
// Dispatch (atomic pull scheduler)

async fn dispatch_claim(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<DispatchClaimRequest>,
) -> Result<Json<DispatchClaimResponse>> {
    caller.act_for_device(&req.device)?;
    require_managed_run_caller(&caller, &req.device)?;
    let req = dispatch::validate_claim(req)?;
    let actor = run_actor(&caller);
    Ok(Json(
        state
            .read_then_write(
                move |cx| dispatch::prepare_claim(cx, req),
                move |cx, prepared| dispatch::commit_claim(cx, &actor, prepared),
            )
            .await?,
    ))
}

// ---------------------------------------------------------------------------------------
// Runs

fn run_actor(caller: &Caller) -> String {
    if let Some(agent) = &caller.agent {
        return agent.to_string();
    }
    if !caller.is_user()
        && let Some(device) = caller.device()
    {
        return device.to_string();
    }
    "user".to_owned()
}

/// Checks that `caller` may create or mutate a `managed` run on `device`: the user, a
/// device daemon without `X-Board-Agent`, or that device's own `dispatch:<device>` agent.
/// Ordinary worker sessions (`X-Board-Agent: t3:...`, etc.) may only manage `interactive`
/// runs, so they cannot escalate themselves to managed judge/merger rights.
fn require_managed_run_caller(caller: &Caller, device: &DeviceName) -> Result<()> {
    if caller.is_user() {
        return Ok(());
    }
    if let Some(agent) = &caller.agent
        && agent.dispatch_device().as_ref() != Some(device)
    {
        return Err(forbidden(
            format!("agent {agent} cannot create or update managed runs on device {device}"),
            format!(
                "only the user or device {device}'s daemon (dispatch:{device}) may manage \
                 managed runs; interactive sessions use origin=interactive"
            ),
        ));
    }
    Ok(())
}

async fn create_run(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<CreateRun>,
) -> Result<Json<Run>> {
    caller.act_for_device(&req.device)?;
    let req = runs::validate_create(req)?;
    if req.origin == board_proto::RunOrigin::Managed {
        require_managed_run_caller(&caller, &req.device)?;
    }
    let actor = run_actor(&caller);
    Ok(Json(
        state.write(move |cx| runs::create(cx, &actor, req)).await?,
    ))
}

async fn list_runs(
    State(state): State<AppState>,
    _caller: Caller,
    Q(filter): Q<RunFilter>,
) -> Result<Json<Vec<Run>>> {
    let filter = runs::validate_filter(filter)?;
    Ok(Json(state.read(move |cx| runs::list(cx, filter)).await?))
}

async fn show_run(
    State(state): State<AppState>,
    _caller: Caller,
    Path(id): Path<String>,
) -> Result<Json<Run>> {
    let id: RunId = parse_path(&id)?;
    Ok(Json(state.read(move |cx| runs::get(cx, &id)).await?))
}

async fn update_run(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<UpdateRun>,
) -> Result<Json<Run>> {
    let id: RunId = parse_path(&id)?;
    let req = runs::validate_update(req)?;
    let actor = run_actor(&caller);
    let device = caller.device().cloned();
    let caller_agent = caller.agent.clone();
    let by_user = caller.is_user();
    match state
        .write(move |cx| {
            runs::update(
                cx,
                &id,
                &actor,
                device.as_ref(),
                caller_agent.as_ref(),
                by_user,
                req,
            )
        })
        .await?
    {
        runs::UpdateOutcome::Updated(run) => Ok(Json(*run)),
        runs::UpdateOutcome::Rejected(err) => Err(err),
    }
}

async fn push_run_events(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<PushRunEvents>,
) -> Result<Json<Vec<RunEventRecord>>> {
    let id: RunId = parse_path(&id)?;
    let req = runs::validate_push_events(req)?;
    let device = caller.device().cloned();
    let caller_agent = caller.agent.clone();
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| {
                runs::push_events(
                    cx,
                    &id,
                    device.as_ref(),
                    caller_agent.as_ref(),
                    by_user,
                    req,
                )
            })
            .await?,
    ))
}

#[derive(Deserialize)]
struct RunEventsQuery {
    after_seq: Option<i64>,
    limit: Option<u32>,
}

async fn show_run_events(
    State(state): State<AppState>,
    _caller: Caller,
    Path(id): Path<String>,
    headers: HeaderMap,
    Q(q): Q<RunEventsQuery>,
) -> Result<Response> {
    let id: RunId = parse_path(&id)?;
    let wants_stream = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/event-stream"));
    if wants_stream {
        let resume = headers
            .get("last-event-id")
            .map(|v| {
                v.to_str()
                    .ok()
                    .and_then(|s| s.trim().parse::<i64>().ok())
                    .ok_or_else(|| {
                        invalid(
                            "Last-Event-ID is not a run event sequence number",
                            "send the seq of the last run event received, or leave it out",
                        )
                    })
            })
            .transpose()?;
        let id_check = id.clone();
        state.read(move |cx| runs::get(cx, &id_check)).await?;
        let after_seq = resume.or(q.after_seq).unwrap_or(0);
        return Ok(events::run_stream(state, id, after_seq).into_response());
    }
    let after_seq = q.after_seq;
    let limit = q
        .limit
        .unwrap_or(RUN_EVENTS_LIMIT_DEFAULT)
        .clamp(1, RUN_EVENTS_LIMIT_MAX);
    let events = state
        .read(move |cx| {
            runs::get(cx, &id)?;
            runs::list_events(cx, &id, after_seq, limit)
        })
        .await?;
    Ok(Json(events).into_response())
}

async fn steer_run(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<SteerRunRequest>,
) -> Result<Json<SteerRunResponse>> {
    let id: RunId = parse_path(&id)?;
    let req = runs::validate_steer(req)?;
    let actor = run_actor(&caller);
    let device = caller.device().cloned();
    let caller_agent = caller.agent.clone();
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| {
                runs::steer(
                    cx,
                    &id,
                    &actor,
                    device.as_ref(),
                    caller_agent.as_ref(),
                    by_user,
                    req,
                )
            })
            .await?,
    ))
}

async fn cancel_run(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<CancelRunRequest>,
) -> Result<Json<CancelRunResponse>> {
    let id: RunId = parse_path(&id)?;
    let req = runs::validate_cancel(req)?;
    let actor = run_actor(&caller);
    let device = caller.device().cloned();
    let caller_agent = caller.agent.clone();
    let by_user = caller.is_user();
    Ok(Json(
        state
            .write(move |cx| {
                runs::cancel(
                    cx,
                    &id,
                    &actor,
                    device.as_ref(),
                    caller_agent.as_ref(),
                    by_user,
                    req,
                )
            })
            .await?,
    ))
}

// ---------------------------------------------------------------------------------------
// System health & scheduled jobs

async fn post_host_health(
    State(state): State<AppState>,
    caller: Caller,
    Path(host): Path<String>,
    Body(req): Body<HostHealthReport>,
) -> Result<Json<HostHealthAck>> {
    let host: DeviceName = parse_path(&host)?;
    caller.act_for_device(&host)?;
    let req = health::validate_health_report(req)?;
    let actor = caller
        .device()
        .map(|d| d.as_str().to_owned())
        .unwrap_or_else(|| caller.actor());
    Ok(Json(
        state
            .write(move |cx| health::upsert_host_health(cx, &actor, &host, req))
            .await?,
    ))
}

async fn post_host_schedules(
    State(state): State<AppState>,
    caller: Caller,
    Path(host): Path<String>,
    Body(req): Body<PostHostSchedules>,
) -> Result<Json<HostSchedulesAck>> {
    let host: DeviceName = parse_path(&host)?;
    caller.act_for_device(&host)?;
    let req = health::validate_schedules_report(req)?;
    let actor = caller
        .device()
        .map(|d| d.as_str().to_owned())
        .unwrap_or_else(|| caller.actor());
    Ok(Json(
        state
            .write(move |cx| health::upsert_host_schedules(cx, &actor, &host, req))
            .await?,
    ))
}

#[derive(Deserialize)]
struct HealthOverviewQuery {
    days: Option<u32>,
}

async fn show_health_overview(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<HealthOverviewQuery>,
) -> Result<Json<HealthOverview>> {
    let days = stats::validate_days(q.days)?;
    let commit = state.commit().to_owned();
    let started = state.started();
    let db_path = state.db_path().to_path_buf();
    Ok(Json(
        state
            .read(move |cx| health::health_overview(cx, days, &commit, started, &db_path))
            .await?,
    ))
}

async fn refresh_health(
    State(state): State<AppState>,
    caller: Caller,
) -> Result<Json<HealthRefreshResponse>> {
    caller.require_user()?;
    let online_devices: Vec<DeviceName> = state
        .read(|cx| {
            Ok(devices::list_entries(cx)?
                .into_iter()
                .filter(|d| {
                    d.status == board_proto::DeviceStatus::Online
                        && d.status_source == board_proto::DeviceStatusSource::Heartbeat
                })
                .map(|d| d.name)
                .collect())
        })
        .await?;
    let mut handles = Vec::with_capacity(online_devices.len());
    for device in online_devices {
        let st = state.clone();
        handles.push(tokio::spawn(async move {
            let req = device_rpc::ValidatedRpcRequest {
                method: "host.report_now".to_owned(),
                params: serde_json::json!({}),
                timeout_secs: 8,
            };
            let res = st.device_rpc().call(&device, req, st.stopped()).await;
            (device, res)
        }));
    }
    let mut triggered = Vec::new();
    let mut failed = Vec::new();
    for handle in handles {
        if let Ok((device, res)) = handle.await {
            match res {
                Ok(resp) if resp.ok => triggered.push(device),
                Ok(resp) => failed.push(HealthRefreshFailure {
                    device,
                    error: resp
                        .error
                        .unwrap_or_else(|| "device reported error".to_owned()),
                }),
                Err(err) => failed.push(HealthRefreshFailure {
                    device,
                    error: err.to_string(),
                }),
            }
        }
    }
    Ok(Json(HealthRefreshResponse { triggered, failed }))
}

#[derive(Deserialize)]
struct SchedulesQuery {
    host: Option<String>,
    source: Option<ScheduleSource>,
    category: Option<ScheduleCategory>,
    status: Option<ScheduleState>,
    include_os: Option<String>,
    q: Option<String>,
}

fn parse_bool_query(raw: Option<&str>) -> bool {
    matches!(
        raw.map(str::trim),
        Some("1" | "true" | "TRUE" | "yes" | "YES")
    )
}

async fn list_schedules_h(
    State(state): State<AppState>,
    _caller: Caller,
    Q(q): Q<SchedulesQuery>,
) -> Result<Json<ScheduleListResponse>> {
    let host = q
        .host
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            s.parse::<DeviceName>()
                .map_err(|e| invalid(e.to_string(), "send a valid host slug"))
        })
        .transpose()?;
    if q.source == Some(ScheduleSource::Unknown) {
        return Err(invalid(
            "unknown schedule source filter",
            "send source as launchd, systemd, t3, cron, github, board, or other",
        ));
    }
    if q.category == Some(ScheduleCategory::Unknown) {
        return Err(invalid(
            "unknown schedule category filter",
            "send a valid category filter",
        ));
    }
    if q.status == Some(ScheduleState::Unknown) {
        return Err(invalid(
            "unknown schedule status filter",
            "send status as ok, running, failing, overdue, never_run, or disabled",
        ));
    }
    let filter = health::ScheduleFilter {
        host,
        source: q.source,
        category: q.category,
        status: q.status,
        include_os: parse_bool_query(q.include_os.as_deref()),
        q: q.q,
    };
    Ok(Json(
        state
            .read(move |cx| health::list_schedules(cx, &filter))
            .await?,
    ))
}

async fn show_schedule_history(
    State(state): State<AppState>,
    _caller: Caller,
    Path(job_key): Path<String>,
) -> Result<Json<ScheduleHistoryResponse>> {
    Ok(Json(
        state
            .read(move |cx| health::schedule_history(cx, &job_key))
            .await?,
    ))
}

// ---------------------------------------------------------------------------------------
// Administration

async fn create_device(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<CreateDevice>,
) -> Result<Json<DeviceToken>> {
    caller.require_user()?;
    let kind = if req.approver {
        DeviceTokenKind::Approver
    } else {
        DeviceTokenKind::Device
    };
    Ok(Json(
        state
            .write(move |cx| devices::create(cx, &req.name, kind))
            .await?,
    ))
}

async fn list_devices(
    State(state): State<AppState>,
    caller: Caller,
) -> Result<Json<Vec<DeviceInfo>>> {
    caller.require_user()?;
    Ok(Json(state.read(devices::list).await?))
}

async fn admin_update_device(
    State(state): State<AppState>,
    caller: Caller,
    Path(name): Path<String>,
    Body(req): Body<AdminUpdateDevice>,
) -> Result<Json<DeviceEntry>> {
    caller.require_user()?;
    let name: DeviceName = parse_path(&name)?;
    let req = devices::validate_admin_update(req)?;
    let actor = caller.actor();
    Ok(Json(
        state
            .write(move |cx| devices::admin_update(cx, &actor, &name, req))
            .await?,
    ))
}

/// `POST /v1/admin/devices/{name}/approved-drain`: sets or clears `drain` on a device when
/// the user explicitly approved it in their own words (`board approved device-drain`).
async fn approved_drain_device(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Path(name): Path<String>,
    Body(req): Body<ApprovedDeviceDrain>,
) -> Result<Json<DeviceEntry>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved device drain change",
            "run `board approved device-drain <name> --drain true|false --said \"<their words>\"` \
             where the user home holds a login with a token created with --approver (or --user)",
        ));
    }
    let name: DeviceName = parse_path(&name)?;
    devices::validate_approved_drain(&req)?;
    let agent = caller.agent()?.clone();
    let approver_device = caller.device().cloned();
    let entry = state
        .write(move |cx| {
            get_agent(cx, &agent)?;
            devices::approved_drain(cx, &name, &agent, &req, approver_device.as_ref())
        })
        .await?;
    Ok(Json(entry))
}

/// `POST /v1/admin/devices/{name}/approved-update`: updates a device's plane governance
/// metadata when the user explicitly approved it in their own words
/// (`board approved device-update`).
async fn approved_update_device(
    State(state): State<AppState>,
    ApprovedCaller(caller): ApprovedCaller,
    Path(name): Path<String>,
    Body(req): Body<ApprovedDeviceUpdate>,
) -> Result<Json<DeviceEntry>> {
    if !caller.can_approve() {
        return Err(forbidden(
            "only an approver or user login may apply an approved device update",
            "run `board approved device-update <name> --preference <n> --said \"<their words>\"` \
             where the user home holds a login with a token created with --approver (or --user)",
        ));
    }
    let name: DeviceName = parse_path(&name)?;
    let req = devices::validate_approved_update(req)?;
    let agent = caller.agent()?.clone();
    let approver_device = caller.device().cloned();
    let entry = state
        .write(move |cx| {
            get_agent(cx, &agent)?;
            devices::approved_update(cx, &name, &agent, req, approver_device.as_ref())
        })
        .await?;
    Ok(Json(entry))
}

async fn revoke_device(
    State(state): State<AppState>,
    caller: Caller,
    Path(name): Path<String>,
) -> Result<StatusCode> {
    caller.require_user()?;
    let name: DeviceName = parse_path(&name)?;
    let actor = caller.actor();
    state
        .write(move |cx| devices::revoke(cx, &actor, &name))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

// ---------------------------------------------------------------------------------------
// Ephemeral secret prompts (strictly in-memory, zero SQLite persistence)

fn require_secret_owner_or_user(
    caller: &Caller,
    owner_device: &DeviceName,
    owner_agent: Option<&AgentId>,
) -> Result<()> {
    if caller.is_user() {
        return Ok(());
    }
    match caller.device() {
        Some(own) if own == owner_device => {}
        Some(own) => {
            return Err(forbidden(
                format!("this token belongs to device {own}, not {owner_device}"),
                "access secret requests only from the originating device or a user session",
            ));
        }
        None => {
            return Err(forbidden(
                "only the user or originating device may access this secret request",
                "authenticate as the user or originating device",
            ));
        }
    }
    if let (Some(expected), Some(actual)) = (owner_agent, caller.agent.as_ref())
        && actual != expected
        && actual.dispatch_device().as_ref() != Some(owner_device)
    {
        return Err(forbidden(
            format!("agent {actual} cannot access secret request owned by {expected}"),
            format!("send X-Board-Agent: {expected} or act from the device daemon"),
        ));
    }
    Ok(())
}

async fn create_secret(
    State(state): State<AppState>,
    caller: Caller,
    Body(req): Body<CreateSecretPrompt>,
) -> Result<Json<SecretPromptView>> {
    caller.act_for_device(&req.device)?;
    if let Some(agent) = req.agent.as_ref() {
        caller.act_as(agent)?;
    }
    let mut validated = secret_broker::validate_create(req)?;
    let resolve_agent = validated.agent.clone();
    let resolve_task = validated.task_id.clone();
    let requested_park = validated.park_task_on_detach;
    let (resolved_task, should_park) = state
        .read(move |cx| {
            tasks::resolve_secret_task_context(
                cx,
                resolve_agent.as_ref(),
                resolve_task.as_ref(),
                requested_park,
            )
        })
        .await?;
    validated.task_id = resolved_task;
    validated.park_task_on_detach = should_park;
    let view = state
        .secret_broker()
        .create(validated, state.now(), state.public_url())?;
    Ok(Json(view))
}

async fn list_secrets(
    State(state): State<AppState>,
    caller: Caller,
) -> Result<Json<Vec<SecretPromptView>>> {
    caller.require_user()?;
    Ok(Json(
        state
            .secret_broker()
            .list_pending(state.now(), state.public_url()),
    ))
}

async fn show_secret(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
) -> Result<Json<SecretPromptView>> {
    let id = board_proto::validate_secret_request_id(&id)
        .map_err(|msg| not_found(msg, "check the secret request id in the path"))?;
    let (view, owner_device, owner_agent) =
        state
            .secret_broker()
            .get(&id, state.now(), state.public_url())?;
    require_secret_owner_or_user(&caller, &owner_device, owner_agent.as_ref())?;
    Ok(Json(view))
}

#[derive(Deserialize)]
struct SecretWaitQuery {
    wait_secs: Option<u64>,
}

async fn wait_secret(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Q(q): Q<SecretWaitQuery>,
) -> Result<Json<SecretWaitResponse>> {
    let id = board_proto::validate_secret_request_id(&id)
        .map_err(|msg| not_found(msg, "check the secret request id in the path"))?;
    let wait_secs = secret_broker::validate_wait_secs(q.wait_secs)?;
    let (_, owner_device, owner_agent) =
        state
            .secret_broker()
            .get(&id, state.now(), state.public_url())?;
    require_secret_owner_or_user(&caller, &owner_device, owner_agent.as_ref())?;
    let resp = state
        .secret_broker()
        .wait(&id, wait_secs, || state.now(), state.stopped())
        .await?;
    Ok(Json(resp))
}

async fn detach_secret(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
) -> Result<Json<SecretWaitResponse>> {
    let id = board_proto::validate_secret_request_id(&id)
        .map_err(|msg| not_found(msg, "check the secret request id in the path"))?;
    let (_, owner_device, owner_agent) =
        state
            .secret_broker()
            .get(&id, state.now(), state.public_url())?;
    require_secret_owner_or_user(&caller, &owner_device, owner_agent.as_ref())?;
    let mut resp = state
        .secret_broker()
        .detach(
            &id,
            secret_broker::DETACH_SETTLE_TIMEOUT,
            || state.now(),
            state.stopped(),
        )
        .await?;

    if resp.status == board_proto::SecretPromptStatus::Pending
        && let Some(meta) = state
            .secret_broker()
            .detach_task_meta(&id, state.public_url())
    {
        let agent_for_check = meta.agent.clone();
        let explicit_task = meta.task_id.clone();
        let requested_park = meta.park_task_on_detach;
        let (resolved_task, should_park) = state
            .read(move |cx| {
                tasks::resolve_secret_task_context(
                    cx,
                    agent_for_check.as_ref(),
                    explicit_task.as_ref(),
                    requested_park,
                )
            })
            .await?;

        if should_park {
            let park_id = id.clone();
            let park_device = meta.device.clone();
            let park_agent = meta.agent.clone();
            let park_label = meta.label.clone();
            let park_url = meta.web_url.clone();
            let parked = state
                .write(move |cx| {
                    tasks::park_task_for_secret(
                        cx,
                        resolved_task.as_ref(),
                        park_agent.as_ref(),
                        &park_device,
                        &park_id,
                        &park_label,
                        park_url.as_deref(),
                    )
                })
                .await?;
            if let Some(task_id) = parked {
                if let Some(terminal) =
                    state
                        .secret_broker()
                        .record_parked_task(&id, task_id.clone(), state.now())
                {
                    let resolution = match terminal.status {
                        board_proto::SecretPromptStatus::Saved => {
                            tasks::SecretTaskResolution::Saved {
                                file: terminal.file,
                                expires_at: terminal.expires_at,
                                answered_locally: terminal.answered_locally,
                            }
                        }
                        board_proto::SecretPromptStatus::Declined => {
                            tasks::SecretTaskResolution::Declined
                        }
                        board_proto::SecretPromptStatus::TimedOut => {
                            tasks::SecretTaskResolution::TimedOut
                        }
                        board_proto::SecretPromptStatus::Cancelled
                        | board_proto::SecretPromptStatus::Pending
                        | board_proto::SecretPromptStatus::Unknown => {
                            tasks::SecretTaskResolution::Cancelled
                        }
                    };
                    let res_id = id.clone();
                    let res_label = meta.label.clone();
                    let res_device = meta.device.clone();
                    let res_agent = meta.agent.clone();
                    if let Err(err) = state
                        .write(move |cx| {
                            tasks::resolve_parked_secret_task(
                                cx,
                                &task_id,
                                &res_id,
                                &res_label,
                                &res_device,
                                res_agent.as_ref(),
                                resolution,
                            )
                        })
                        .await
                    {
                        tracing::warn!(
                            request_id = %id,
                            "resolving concurrently settled parked secret task failed: {err:#}"
                        );
                    }
                    resp.parked_task = None;
                } else {
                    resp.parked_task = Some(task_id);
                }
            } else {
                resp.parked_task = None;
            }
        }
    }

    Ok(Json(resp))
}

struct ZeroizeOnDrop(std::collections::BTreeMap<String, String>);

impl Drop for ZeroizeOnDrop {
    fn drop(&mut self) {
        secret_broker::zeroize_values(&mut self.0);
    }
}

async fn submit_secret(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    Body(req): Body<SubmitSecretPrompt>,
) -> Result<Json<SecretPromptView>> {
    let mut raw_values = ZeroizeOnDrop(req.values);
    caller.require_user()?;
    let id = board_proto::validate_secret_request_id(&id)
        .map_err(|msg| not_found(msg, "check the secret request id in the path"))?;
    let (meta, submit_guard) = state.secret_broker().begin_submit(&id, state.now())?;
    let mut values = ZeroizeOnDrop(secret_broker::validate_submission(
        &meta.fields,
        SubmitSecretPrompt {
            values: std::mem::take(&mut raw_values.0),
        },
    )?);

    // Primary path: deliver directly over Tailscale to the target host's `board watch` daemon
    // via in-memory `device_rpc`, so secrets never touch `board-server` SQLite and work even after the
    // originating MCP call detached past 45s.
    if state.device_rpc().has_active_poller(&meta.device) {
        let rpc_params = serde_json::json!({
            "request_id": meta.request_id,
            "session": meta.session,
            "agent": meta.agent,
            "label": meta.label,
            "fields_count": meta.fields.len(),
            "values": &values.0,
            "ttl_secs": meta.ttl_secs,
            "sudo_scope": meta.sudo_scope,
            "idempotency_key": meta.idempotency_key,
            "wake": meta.detached && meta.parked_task.is_none(),
        });
        let rpc_req = device_rpc::ValidatedRpcRequest {
            method: "secret.deliver".to_owned(),
            params: rpc_params,
            timeout_secs: 10,
        };
        match state
            .device_rpc()
            .call(&meta.device, rpc_req, state.stopped())
            .await
        {
            Ok(resp) if resp.ok => {
                secret_broker::zeroize_values(&mut values.0);
                let result = resp.result.unwrap_or(serde_json::Value::Null);
                let file = result["file"].as_str().unwrap_or("").to_owned();
                let file_expires_at = result["expires_at"]
                    .as_str()
                    .and_then(|s| s.parse::<Timestamp>().ok())
                    .unwrap_or_else(|| {
                        state.now() + chrono::TimeDelta::seconds(meta.ttl_secs as i64)
                    });
                let woken = result["woken"].as_bool().unwrap_or(false);
                if file.is_empty() {
                    return Err(Error::Internal(
                        "target host daemon saved secret without returning file path".into(),
                    ));
                }
                let (view, parked_task) = submit_guard.complete_daemon_delivery(
                    file.clone(),
                    file_expires_at,
                    woken,
                    state.now(),
                    state.public_url(),
                )?;
                if let Some(task_id) = parked_task {
                    let res_id = meta.request_id.clone();
                    let res_label = meta.label.clone();
                    let res_device = meta.device.clone();
                    let res_agent = meta.agent.clone();
                    if let Err(err) = state
                        .write(move |cx| {
                            tasks::resolve_parked_secret_task(
                                cx,
                                &task_id,
                                &res_id,
                                &res_label,
                                &res_device,
                                res_agent.as_ref(),
                                tasks::SecretTaskResolution::Saved {
                                    file: Some(file),
                                    expires_at: Some(file_expires_at),
                                    answered_locally: false,
                                },
                            )
                        })
                        .await
                    {
                        tracing::warn!(
                            request_id = %meta.request_id,
                            "unblocking task after secret delivery failed: {err:#}"
                        );
                    }
                }
                return Ok(Json(view));
            }
            Ok(resp) => {
                // If daemon failed (e.g. older daemon without secret.deliver), fall through
                // to a live `/wait` caller when present; otherwise surface the error.
                if !state.secret_broker().has_waiter(&id) {
                    secret_broker::zeroize_values(&mut values.0);
                    return Err(refused(
                        format!(
                            "delivering secret to {} failed: {}",
                            meta.device,
                            resp.error.unwrap_or_else(|| "unknown daemon error".into())
                        ),
                        format!(
                            "upgrade or restart `board watch` on {} and retry",
                            meta.device
                        ),
                    ));
                }
            }
            Err(err) => {
                if !state.secret_broker().has_waiter(&id) {
                    secret_broker::zeroize_values(&mut values.0);
                    return Err(err);
                }
            }
        }
    }

    // Fallback when `board watch` is offline or predates `secret.deliver`: hand off strictly
    // in memory to an actively connected `GET /v1/secrets/{id}/wait` caller.
    let handoff = std::mem::take(&mut values.0);
    let now = state.now();
    let (view, parked_task) =
        submit_guard.complete_direct_waiter_delivery(handoff, now, state.public_url())?;
    if let Some(task_id) = parked_task {
        let res_id = meta.request_id.clone();
        let res_label = meta.label.clone();
        let res_device = meta.device.clone();
        let res_agent = meta.agent.clone();
        let expires_at = now + chrono::TimeDelta::seconds(meta.ttl_secs as i64);
        if let Err(err) = state
            .write(move |cx| {
                tasks::resolve_parked_secret_task(
                    cx,
                    &task_id,
                    &res_id,
                    &res_label,
                    &res_device,
                    res_agent.as_ref(),
                    tasks::SecretTaskResolution::Saved {
                        file: None,
                        expires_at: Some(expires_at),
                        answered_locally: false,
                    },
                )
            })
            .await
        {
            tracing::warn!(
                request_id = %meta.request_id,
                "unblocking task after direct secret delivery failed: {err:#}"
            );
        }
    }
    Ok(Json(view))
}

async fn decline_secret(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
) -> Result<Json<SecretPromptView>> {
    caller.require_user()?;
    let id = board_proto::validate_secret_request_id(&id)
        .map_err(|msg| not_found(msg, "check the secret request id in the path"))?;
    let (view, meta, decline_guard) =
        state
            .secret_broker()
            .begin_decline(&id, state.now(), state.public_url())?;
    if state.device_rpc().has_active_poller(&meta.device) {
        let rpc_req = device_rpc::ValidatedRpcRequest {
            method: "secret.cancel".to_owned(),
            params: serde_json::json!({
                "request_id": meta.request_id,
                "agent": meta.agent,
                "label": meta.label,
                "status": "declined",
                "wake": meta.detached && meta.parked_task.is_none(),
            }),
            timeout_secs: 5,
        };
        if meta.detached {
            // Await the daemon's `secret.cancel` wake result before releasing `/wait`
            // callers so `board mcp` sees `woken = true` when `board watch` already woke
            // the session, and still falls back to waking if the daemon failed or did not wake.
            let woken = match state
                .device_rpc()
                .call(&meta.device, rpc_req, state.stopped())
                .await
            {
                Ok(resp) if resp.ok => resp
                    .result
                    .as_ref()
                    .and_then(|r| r["woken"].as_bool())
                    .unwrap_or(false),
                _ => false,
            };
            decline_guard.finish(woken);
        } else {
            decline_guard.finish(false);
            let st = state.clone();
            let rpc_device = meta.device.clone();
            tokio::spawn(async move {
                let _ = st
                    .device_rpc()
                    .call(&rpc_device, rpc_req, st.stopped())
                    .await;
            });
        }
    } else {
        decline_guard.finish(false);
    }
    if let Some(task_id) = meta.parked_task {
        let res_id = meta.request_id.clone();
        let res_label = meta.label.clone();
        let res_device = meta.device.clone();
        let res_agent = meta.agent.clone();
        if let Err(err) = state
            .write(move |cx| {
                tasks::resolve_parked_secret_task(
                    cx,
                    &task_id,
                    &res_id,
                    &res_label,
                    &res_device,
                    res_agent.as_ref(),
                    tasks::SecretTaskResolution::Declined,
                )
            })
            .await
        {
            tracing::warn!(
                request_id = %meta.request_id,
                "updating parked task after secret decline failed: {err:#}"
            );
        }
    }
    Ok(Json(view))
}

/// Maximum request body size accepted by `POST /v1/secrets/{id}/cancel` (16 KiB).
const MAX_CANCEL_SECRET_BODY_BYTES: usize = 16 * 1024;

async fn cancel_secret(
    State(state): State<AppState>,
    caller: Caller,
    Path(id): Path<String>,
    body: axum::body::Body,
) -> Result<Json<SecretPromptView>> {
    let id = board_proto::validate_secret_request_id(&id)
        .map_err(|msg| not_found(msg, "check the secret request id in the path"))?;
    let (_, owner_device, owner_agent) =
        state
            .secret_broker()
            .get(&id, state.now(), state.public_url())?;
    require_secret_owner_or_user(&caller, &owner_device, owner_agent.as_ref())?;
    let bytes = axum::body::to_bytes(body, MAX_CANCEL_SECRET_BODY_BYTES)
        .await
        .map_err(|e| {
            invalid(
                format!(
                    "cancel body exceeds {MAX_CANCEL_SECRET_BODY_BYTES} bytes or could not be read: {e}"
                ),
                "send a JSON object under 16 KiB or an empty body",
            )
        })?;
    let parsed: CancelSecretPrompt = if bytes.is_empty() {
        CancelSecretPrompt::default()
    } else {
        Json::<CancelSecretPrompt>::from_bytes(&bytes)
            .map(|Json(v)| v)
            .map_err(|e| invalid(format!("invalid cancel body: {e}"), "send valid JSON"))?
    };
    let res = state.secret_broker().cancel(
        &id,
        parsed.answered_locally,
        state.now(),
        state.public_url(),
    )?;
    if res.changed
        && let Some(task_id) = res.parked_task
    {
        let resolution = if parsed.answered_locally {
            tasks::SecretTaskResolution::Saved {
                file: None,
                expires_at: None,
                answered_locally: true,
            }
        } else {
            tasks::SecretTaskResolution::Cancelled
        };
        let res_id = id.clone();
        let res_label = res.label;
        let res_device = owner_device;
        let res_agent = owner_agent;
        if let Err(err) = state
            .write(move |cx| {
                tasks::resolve_parked_secret_task(
                    cx,
                    &task_id,
                    &res_id,
                    &res_label,
                    &res_device,
                    res_agent.as_ref(),
                    resolution,
                )
            })
            .await
        {
            tracing::warn!(
                request_id = %id,
                "updating parked task after secret cancel failed: {err:#}"
            );
        }
    }
    Ok(Json(res.view))
}
