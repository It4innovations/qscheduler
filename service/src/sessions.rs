use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use runner::error::RunnerError;
use runner::reactor::{
    cancel_session, check_new_session, create_session, get_or_create_user, get_project_id_by_name,
    get_session_info, resolve_notifier,
};
use runner::{
    SessionConfig, SessionId, SessionInfo, SessionShare, SessionShareInfo, SessionShareType,
};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;

use crate::machines::find_machine;
use crate::{AppState, client_error, client_warn, internal_error};

#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct CreateSessionParams {
    /// Name of the target machine.
    machine: String,
    /// Name of the project the session's fee and its tasks are billed to.
    project: String,
    /// Name of the user owning the session, who is billed the session's fee.
    owner: String,
    /// Session lifetime in milliseconds, from the machine's `min_session_time_ms` to its
    /// `max_session_time_ms`.
    time_limit_ms: u64,
    /// How the session holds the machine. `exclusive` (the default): the whole machine, and
    /// nothing else runs while the session is open, even when it has no work. A number: a
    /// shared session reserving that many thousandths of the machine (1000 = all of it), which
    /// others use while the session has no work. The machine's `allow_exclusive_sessions`,
    /// `allow_shared_sessions` and `shared_sessions` settings say which are allowed.
    #[param(value_type = Option<SessionShareInfo>)]
    share: Option<String>,
    /// Name of the notifier to send the session's open/close events to. No notification is
    /// sent when omitted.
    notify: Option<String>,
}

/// Get a session's current info (state, timings, and its machine/project). Closed sessions
/// remain available after a service restart.
#[utoipa::path(
    get,
    path = "/sessions/{id}",
    params(("id" = u64, Path, description = "Session ID")),
    responses(
        (status = 200, description = "Session info", body = SessionInfo),
        (status = 404, description = "Session not found")
    )
)]
pub(crate) async fn get_session(
    State(state): State<Arc<AppState>>,
    Path(id): Path<u64>,
) -> Result<Json<SessionInfo>, (StatusCode, String)> {
    let session_id = SessionId::try_from(id)
        .map_err(|_| client_error(StatusCode::NOT_FOUND, "invalid session id"))?;
    let info = get_session_info(&state.core_ref, session_id)
        .await
        .map_err(|e| internal_error(&e))?
        .ok_or_else(|| client_error(StatusCode::NOT_FOUND, format!("session '{id}' not found")))?;
    Ok(Json(info))
}

/// Create a session — a time-bounded reservation of one machine, or of a share of it, for one
/// project. The session waits in the machine's queue until it opens; while it is open, tasks are
/// submitted into it with `POST /tasks?session_id=…`. Tasks in the session are cancelled when
/// the session closes.
///
/// Billing: every task in the session is billed its own execution time to the project and to
/// the task's user, like a task outside a session. On top of that, the project and the owner are
/// billed the session's fee for the capacity it reserved but didn't use,
/// `alpha * max(0, share * open_time - task_time)` (`fee_ms` in the session's info; `share` is 1
/// for an exclusive session, `alpha` a machine setting). Time a task spends running counts as
/// used, so it's never billed both as the task's time and as fee. The project must have room
/// for `max(1, alpha) * share * time_limit` when the session is created: what the session costs
/// if its tasks use at most its share.
#[utoipa::path(
    post,
    path = "/sessions",
    params(CreateSessionParams),
    responses(
        (status = 201, description = "Session created", body = u64),
        (status = 402, description = "The project has less time left than `max(1, alpha) * share * time_limit` (the session's cost if its tasks use at most its share; `share` is 1 for an exclusive session, `alpha` the machine's setting for the session's kind), or the project is not active."),
        (status = 404, description = "Unknown `machine`."),
        (status = 409, description = "The machine is suspended (the body contains the suspension message), or is being reconfigured or removed."),
        (status = 422, description = "Unknown `project` or `notify`, `owner` longer than 250 characters, `time_limit_ms` is below the machine's `min_session_time_ms` or exceeds its `max_session_time_ms`, or `share` is invalid or not allowed by the machine's `allow_exclusive_sessions` / `allow_shared_sessions` / `shared_sessions`."),
        (status = 429, description = "The owner has reached the service's limit of active items: tasks not yet finished, failed, or cancelled, plus sessions not yet closed. Try again once some of them have ended.")
    )
)]
pub(crate) async fn create_session_handler(
    State(state): State<Arc<AppState>>,
    Query(params): Query<CreateSessionParams>,
) -> Result<(StatusCode, Json<u64>), (StatusCode, String)> {
    if params.owner.chars().count() > 250 {
        return Err(client_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "'owner' must be at most 250 characters long",
        ));
    }
    let (machine_id, notifier) = {
        let core = state.core_ref.lock().unwrap();
        let machine_id = find_machine(&core, &params.machine)?;
        let notifier = resolve_notifier(&core, params.notify.as_deref())
            .map_err(|e| client_error(StatusCode::UNPROCESSABLE_ENTITY, e))?;
        (machine_id, notifier)
    };
    let project_id = get_project_id_by_name(&state.core_ref, &params.project)
        .await
        .map_err(|e| client_error(StatusCode::UNPROCESSABLE_ENTITY, e))?;
    let time_limit = Duration::from_millis(params.time_limit_ms);
    let share_type = parse_share(params.share.as_deref())?;
    // Before the owner gets created, so a rejected request doesn't create it.
    check_new_session(
        &state.core_ref.lock().unwrap(),
        &params.owner,
        machine_id,
        project_id,
        time_limit,
        share_type,
    )
    .map_err(create_session_error)?;
    let owner_id = get_or_create_user(&state.core_ref, &params.owner)
        .await
        .map_err(|e| internal_error(&e))?;
    let config = SessionConfig {
        machine_id,
        project_id,
        owner_id,
        share_type,
        time_limit,
        notifier,
    };
    let session_id = create_session(&state.core_ref, config)
        .await
        .map_err(create_session_error)?;
    tracing::info!(session_id = session_id.as_u64(), "session created");
    Ok((StatusCode::CREATED, Json(session_id.as_u64())))
}

/// Parses the `share` parameter: `exclusive` (also when omitted) or thousandths of the machine.
fn parse_share(share: Option<&str>) -> Result<SessionShareType, (StatusCode, String)> {
    match share {
        None | Some("exclusive") => Ok(SessionShareType::Exclusive),
        Some(share) => match share.parse::<u16>() {
            Ok(share) if (1..=1000).contains(&share) => {
                Ok(SessionShareType::Shared(SessionShare::new(share)))
            }
            _ => Err(client_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "'share' must be 'exclusive' or thousandths of the machine, from 1 to 1000",
            )),
        },
    }
}

/// Maps a rejected session creation to its HTTP status.
fn create_session_error(e: RunnerError) -> (StatusCode, String) {
    match &e {
        RunnerError::ProjectLimitExceeded(_) | RunnerError::ProjectNotActive(_) => {
            client_warn(StatusCode::PAYMENT_REQUIRED, e)
        }
        RunnerError::SessionDurationExceedsLimit { .. }
        | RunnerError::SessionDurationBelowLimit { .. }
        | RunnerError::ExclusiveSessionsNotAllowed(_)
        | RunnerError::SharedSessionsNotAllowed(_)
        | RunnerError::SessionShareNotAllowed { .. } => {
            client_error(StatusCode::UNPROCESSABLE_ENTITY, e)
        }
        RunnerError::UserActiveItemLimitExceeded { .. } => {
            client_warn(StatusCode::TOO_MANY_REQUESTS, e)
        }
        RunnerError::MachineSuspended { .. } | RunnerError::MachineUnavailable(_) => {
            client_error(StatusCode::CONFLICT, e)
        }
        _ => internal_error(&e),
    }
}

/// Request cancellation of a session. Cancellation is asynchronous: a queued (`"waiting"`)
/// session is removed from the queue, while an `"open"` session is closed and its tasks are
/// cancelled (both those already submitted to the backend and those still queued); in both
/// cases the session eventually reaches the `"closed"` state.
#[utoipa::path(
    delete,
    path = "/sessions/{id}",
    params(("id" = u64, Path, description = "Session ID")),
    responses(
        (status = 202, description = "Cancellation requested"),
        (status = 404, description = "Session not found"),
        (status = 409, description = "Session already closed")
    )
)]
pub(crate) async fn cancel_session_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<u64>,
) -> Result<StatusCode, (StatusCode, String)> {
    let session_id = SessionId::try_from(id)
        .map_err(|_| client_error(StatusCode::NOT_FOUND, "invalid session id"))?;
    cancel_session(&state.core_ref, session_id)
        .await
        .map_err(|e| match &e {
            RunnerError::InvalidSession(_) => client_error(StatusCode::NOT_FOUND, e),
            RunnerError::SessionAlreadyClosed(_) => client_error(StatusCode::CONFLICT, e),
            _ => internal_error(&e),
        })?;
    tracing::info!(
        session_id = session_id.as_u64(),
        "session cancellation requested"
    );
    Ok(StatusCode::ACCEPTED)
}
