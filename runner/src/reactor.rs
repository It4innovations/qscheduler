use crate::backend::BackendStream;
use crate::callback::{NotifierId, NotifierInfo};
use crate::config::{MachineConfiguration, NotifierConfiguration};
use crate::core::{Core, CoreRef, CoreSplitMut};
use crate::error::RunnerError;
use crate::machine::{DebugSchedulerState, MachineConfig, MachineInfo};
use crate::project::{Project, ProjectId};
use crate::session::{SessionConfig, SessionId, SessionInfo, SessionShareType, SessionState};
use crate::stats::{
    MachineStats, MachineStatsEntry, STATS_BUCKET, STATS_WINDOW, StatsSession, StatsTask,
    compute_buckets, window_start,
};
use crate::suspension::{
    MAX_SUSPENSION_MESSAGE_LEN, SuspendCancel, Suspension, suspension_task_error,
};
use crate::task::{TaskConfig, TaskId, TaskInfo};
use crate::user::{UserConsumption, UserId};
use crate::{MachineId, db};
use jiff::Timestamp;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

pub async fn check_db_health(core_ref: &CoreRef) -> bool {
    let pool = core_ref.lock().unwrap().pool().clone();
    db::ping(&pool).await
}

/// Stops all launchers and waits until each has written its pending DB updates.
///
/// Call after the HTTP server has stopped accepting requests, so no new work arrives meanwhile.
/// Cancel requests already accepted are still applied; no new tasks are submitted to backends.
pub async fn shutdown(core_ref: &CoreRef) {
    let handles = core_ref.lock().unwrap().begin_shutdown();
    for handle in handles {
        if let Err(e) = handle.await {
            tracing::error!(error = %e, "launcher task failed during shutdown");
        }
    }
}

#[tracing::instrument(skip_all, fields(task_id = tracing::field::Empty))]
pub async fn submit_task(core_ref: &CoreRef, config: TaskConfig) -> crate::Result<TaskId> {
    tracing::debug!("Submitting task");
    let pool = {
        let core = core_ref.lock().unwrap();
        core.validate_task_config(&config)?;
        core.pool().clone()
    };
    let (task_id, created_at) = db::insert_task(&pool, &config).await?;
    tracing::Span::current().record("task_id", tracing::field::display(task_id));
    tracing::debug!("New task");
    let result = core_ref
        .lock()
        .unwrap()
        .add_task(task_id, created_at, config);
    if result.is_err() {
        tracing::debug!("Deleting task after failed submit");
        db::delete_task(&pool, task_id).await;
    }
    result
}

/// Checks that the user named `name` may submit a task with a payload of `payload_size` bytes,
/// e.g. before an upload is read. Doesn't create the user. Only a hint for tasks being uploaded:
/// `submit_task` makes the decision.
pub fn check_user_upload(core: &Core, name: &str, payload_size: u64) -> crate::Result<()> {
    core.check_user_upload(name, payload_size)
}

/// Resolves a user name to its id, creating the user in the DB on first use. The user stays in
/// memory at least until a task submitted right after this call is added.
pub async fn get_or_create_user(core_ref: &CoreRef, name: &str) -> crate::Result<UserId> {
    let pool = {
        let mut core = core_ref.lock().unwrap();
        if let Some(user_id) = core.split_mut().user_map.touch_by_name(name) {
            return Ok(user_id);
        }
        core.pool().clone()
    };
    let user_id = db::get_or_create_user(&pool, name).await?;
    core_ref
        .lock()
        .unwrap()
        .split_mut()
        .user_map
        .insert(user_id, name);
    Ok(user_id)
}

/// Names of all known users, sorted.
pub async fn list_users(core_ref: &CoreRef) -> crate::Result<Vec<String>> {
    let pool = core_ref.lock().unwrap().pool().clone();
    db::list_user_names(&pool).await
}

/// Time consumed by the user named `name` per project and machine, or `None` if there is no such
/// user.
pub async fn get_user_consumption(
    core_ref: &CoreRef,
    name: &str,
) -> crate::Result<Option<Vec<UserConsumption>>> {
    let pool = core_ref.lock().unwrap().pool().clone();
    db::find_user_consumption(&pool, name).await
}

/// A snapshot of the scheduler's state, for debugging. Changes nothing. Idle users may have left
/// memory while a machine still holds their usage, so their names come from the DB.
pub async fn get_debug_state(core_ref: &CoreRef) -> crate::Result<DebugSchedulerState> {
    let (snapshots, pool) = {
        let core = core_ref.lock().unwrap();
        let split = core.split();
        let snapshots: Vec<_> = split
            .machine_map
            .iter()
            .map(|m| m.debug_state(split.user_map))
            .collect();
        (snapshots, core.pool().clone())
    };
    let unknown_ids: Vec<i32> = snapshots
        .iter()
        .flat_map(|(_, unknown_users)| unknown_users.iter().map(|(_, id)| id.as_i32()))
        .collect();
    let names: HashMap<i32, String> = if unknown_ids.is_empty() {
        HashMap::new()
    } else {
        db::find_user_names(&pool, &unknown_ids)
            .await?
            .into_iter()
            .collect()
    };
    let mut machines: Vec<_> = snapshots
        .into_iter()
        .map(|(mut machine, unknown_users)| {
            for (index, user_id) in unknown_users {
                machine.users[index].user = names
                    .get(&user_id.as_i32())
                    .cloned()
                    .unwrap_or_else(|| format!("<unknown user {user_id}>"));
            }
            machine.users.sort_by(|a, b| a.user.cmp(&b.user));
            machine
        })
        .collect();
    machines.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(DebugSchedulerState { machines })
}

/// Looks up a task's public info, preferring `Core`'s in-memory state and falling back to the
/// DB for terminal tasks evicted from memory across a restart.
pub async fn get_task_info(core_ref: &CoreRef, task_id: TaskId) -> crate::Result<Option<TaskInfo>> {
    let (found, pool) = {
        let core = core_ref.lock().unwrap();
        (core.task_info(task_id), core.pool().clone())
    };
    if found.is_some() {
        return Ok(found);
    }
    db::find_task_info(&pool, task_id).await
}

/// Looks up a session's public info, preferring `Core`'s in-memory state and falling back to
/// the DB for closed sessions evicted from memory.
pub async fn get_session_info(
    core_ref: &CoreRef,
    session_id: SessionId,
) -> crate::Result<Option<SessionInfo>> {
    let (found, pool) = {
        let core = core_ref.lock().unwrap();
        (core.session_info(session_id), core.pool().clone())
    };
    if found.is_some() {
        return Ok(found);
    }
    db::find_session_info(&pool, session_id).await
}

#[tracing::instrument(skip(core_ref), fields(%task_id))]
pub async fn cancel_task(core_ref: &CoreRef, task_id: TaskId) -> crate::Result<()> {
    let pool = {
        let mut core = core_ref.lock().unwrap();
        let pool = core.pool().clone();
        let CoreSplitMut {
            task_map,
            machine_map,
            ..
        } = core.split_mut();
        if let Some(task) = task_map.find_task(task_id) {
            if task.state().is_final() {
                return Err(RunnerError::TaskAlreadyFinished(task_id));
            }
            let machine_id = task.config().machine_id;
            let machine = machine_map.get_machine_mut(machine_id);
            machine.request_task_cancel(task_id);
            machine.wake_launcher();
            return Ok(());
        }
        pool
    };
    // Every non-terminal task is in memory, so a task found only in the DB is terminal.
    match db::find_task_backend_ref(&pool, task_id).await? {
        Some(_) => Err(RunnerError::TaskAlreadyFinished(task_id)),
        None => Err(RunnerError::InvalidTask(task_id)),
    }
}

/// Resolves the machine and backend job id of a submitted task, preferring `Core`'s in-memory
/// state and falling back to the DB for terminal tasks evicted from memory.
async fn resolve_task_backend_ref(
    core_ref: &CoreRef,
    task_id: TaskId,
) -> crate::Result<(MachineId, String)> {
    let (found, pool) = {
        let core = core_ref.lock().unwrap();
        (core.task_backend_ref(task_id), core.pool().clone())
    };
    let (machine_id, backend_id) = match found {
        Some(found) => found,
        None => db::find_task_backend_ref(&pool, task_id)
            .await?
            .ok_or(RunnerError::InvalidTask(task_id))?,
    };
    let backend_id = backend_id.ok_or(RunnerError::TaskNotSubmitted(task_id))?;
    Ok((machine_id, backend_id))
}

/// Fetches a task's raw result from the backend that ran it.
pub async fn get_task_result(core_ref: &CoreRef, task_id: TaskId) -> crate::Result<BackendStream> {
    let (machine_id, backend_id) = resolve_task_backend_ref(core_ref, task_id).await?;
    let future = core_ref
        .lock()
        .unwrap()
        .get_task_result(machine_id, &backend_id)?;
    future.await
}

/// Fetches a named artifact of a task from the backend that ran it.
pub async fn get_task_artifact(
    core_ref: &CoreRef,
    task_id: TaskId,
    name: &str,
    accept: Option<&str>,
) -> crate::Result<BackendStream> {
    let (machine_id, backend_id) = resolve_task_backend_ref(core_ref, task_id).await?;
    let future =
        core_ref
            .lock()
            .unwrap()
            .get_task_artifact(machine_id, &backend_id, name, accept)?;
    future.await
}

#[tracing::instrument(skip(core_ref), fields(%session_id))]
pub async fn cancel_session(core_ref: &CoreRef, session_id: SessionId) -> crate::Result<()> {
    let pool = {
        let mut core = core_ref.lock().unwrap();
        let pool = core.pool().clone();
        let CoreSplitMut {
            session_map,
            machine_map,
            ..
        } = core.split_mut();
        if let Some(session) = session_map.find_session(session_id) {
            if matches!(session.state, SessionState::Closed { .. }) {
                return Err(RunnerError::SessionAlreadyClosed(session_id));
            }
            let machine_id = session.config.machine_id;
            let machine = machine_map.get_machine_mut(machine_id);
            machine.request_session_cancel(session_id);
            machine.wake_launcher();
            return Ok(());
        }
        pool
    };
    // Every session that isn't closed is in memory, so one found only in the DB is closed.
    match db::find_session_info(&pool, session_id).await? {
        Some(_) => Err(RunnerError::SessionAlreadyClosed(session_id)),
        None => Err(RunnerError::InvalidSession(session_id)),
    }
}

/// Fails if a session with these parameters would be rejected. It lets a request be rejected
/// before its owner, named `owner`, gets created; `create_session` makes the decision.
pub fn check_new_session(
    core: &Core,
    owner: &str,
    machine_id: MachineId,
    project_id: ProjectId,
    time_limit: Duration,
    share_type: SessionShareType,
) -> crate::Result<()> {
    core.check_new_session(owner, machine_id, project_id, time_limit, share_type)
}

#[tracing::instrument(skip_all, fields(session_id = tracing::field::Empty))]
pub async fn create_session(core_ref: &CoreRef, config: SessionConfig) -> crate::Result<SessionId> {
    let pool = {
        let core = core_ref.lock().unwrap();
        core.validate_session_config(&config)?;
        core.pool().clone()
    };
    let (session_id, created_at) = db::insert_session(&pool, &config).await?;
    tracing::Span::current().record("session_id", tracing::field::display(session_id));
    tracing::debug!("New session");
    let result = core_ref
        .lock()
        .unwrap()
        .add_session(session_id, created_at, config);
    if result.is_err() {
        tracing::debug!("Deleting session after failed submit");
        db::delete_session(&pool, session_id).await;
    }
    result
}

#[tracing::instrument(skip(core_ref))]
pub async fn create_project(
    core_ref: &CoreRef,
    name: String,
    active: bool,
    limit: Duration,
) -> crate::Result<ProjectId> {
    let pool = core_ref.lock().unwrap().pool().clone();
    tracing::debug!(
        name,
        active_ms = active,
        limit_ms = limit.as_millis(),
        "New project"
    );
    let id = db::insert_project(&pool, name.as_str(), active, limit).await?;
    let mut core = core_ref.lock().unwrap();
    if core
        .split()
        .project_map
        .find_project_by_name(&name)
        .is_none()
    {
        core.split_mut().project_map.add_project(Project {
            id,
            name,
            active,
            consumed: Duration::ZERO,
            limit,
            in_flight: Duration::ZERO,
        });
    }
    Ok(id)
}

#[tracing::instrument(skip(core_ref))]
pub async fn update_project(
    core_ref: &CoreRef,
    name: &str,
    active: Option<bool>,
    limit: Option<Duration>,
) -> crate::Result<Project> {
    tracing::debug!(name, ?active, ?limit, "Updating project");
    let pool = core_ref.lock().unwrap().pool().clone();
    let limit_ms = limit.map(|d| d.as_millis() as i64);
    db::update_project(&pool, name, active, limit_ms)
        .await?
        .ok_or_else(|| RunnerError::ProjectNotFound(name.to_string()))?;

    // Apply to the cached entry rather than the DB snapshot, so a `consumed` value
    // updated concurrently by in-memory accounting isn't clobbered.
    let cached = {
        let mut core = core_ref.lock().unwrap();
        let id = core.split().project_map.find_project_id_by_name(name);
        id.map(|id| {
            let project = core.split_mut().project_map.get_project_mut(id);
            if let Some(active) = active {
                project.active = active;
            }
            if let Some(limit) = limit {
                project.limit = limit;
            }
            project.clone()
        })
    };
    match cached {
        Some(project) => Ok(project),
        None => get_project_by_name(core_ref, name)
            .await?
            .ok_or_else(|| RunnerError::ProjectNotFound(name.to_string())),
    }
}

pub async fn list_projects(core_ref: &CoreRef) -> crate::Result<Vec<Project>> {
    tracing::debug!("Listing projects");
    let pool = core_ref.lock().unwrap().pool().clone();
    db::list_projects(&pool).await
}

pub async fn get_project_by_name(core_ref: &CoreRef, name: &str) -> crate::Result<Option<Project>> {
    let cached = {
        let core = core_ref.lock().unwrap();
        let map = &core.split().project_map;
        map.find_project_by_name(name).cloned()
    };
    if let Some(project) = cached {
        return Ok(Some(project));
    }
    let pool = core_ref.lock().unwrap().pool().clone();
    let project = db::find_project_by_name(&pool, name).await?;
    if let Some(p) = &project {
        let mut core = core_ref.lock().unwrap();
        // Re-check under lock: project may have been cached (and updated) while we
        // were fetching from DB. Prefer the cached version to avoid overwriting a
        // more recent consumed value with a stale one from the DB read.
        if let Some(cached) = core.split().project_map.find_project_by_name(name).cloned() {
            return Ok(Some(cached));
        }
        core.split_mut().project_map.add_project(p.clone());
    }
    Ok(project)
}

pub fn get_machine_id_by_name(core: &Core, name: &str) -> crate::Result<MachineId> {
    core.split().machine_map.find_machine_by_name(name)
}

/// Translates the optional notifier name of a task or session into its id; `None` means no
/// notification. An unknown name is an error.
pub fn resolve_notifier(core: &Core, name: Option<&str>) -> crate::Result<Option<NotifierId>> {
    name.map(|name| core.notifiers().find_notifier_by_name(name))
        .transpose()
}

/// The time limit of a task asking for `requested`: the machine's default if it asks for none, an
/// error if it asks for more than the machine's maximum.
pub fn resolve_task_time_limit(
    core: &Core,
    machine_id: MachineId,
    requested: Option<Duration>,
) -> crate::Result<Duration> {
    let split = core.split();
    let config = split.machine_map.get_machine(machine_id).config();
    let Some(requested) = requested else {
        return Ok(config.default_task_time_limit);
    };
    if requested > config.max_task_time_limit {
        return Err(RunnerError::TaskTimeLimitExceedsMax {
            machine: config.name.clone(),
            limit: config.max_task_time_limit,
            requested,
        });
    }
    Ok(requested)
}

pub async fn get_project_id_by_name(core_ref: &CoreRef, name: &str) -> crate::Result<ProjectId> {
    let cached = core_ref
        .lock()
        .unwrap()
        .split()
        .project_map
        .find_project_id_by_name(name);
    match cached {
        Some(id) => Ok(id),
        None => {
            let pool = core_ref.lock().unwrap().pool().clone();
            let project = db::find_project_by_name(&pool, name)
                .await?
                .ok_or_else(|| crate::error::RunnerError::ProjectNotFound(name.to_string()))?;
            let id = project.id;
            let mut core = core_ref.lock().unwrap();
            if core
                .split()
                .project_map
                .find_project_id_by_name(name)
                .is_none()
            {
                core.split_mut().project_map.add_project(project);
            }
            Ok(id)
        }
    }
}

/// Suspends a machine: from now on it rejects new tasks and sessions with `message`. The
/// `cancel` policy is applied to its existing work asynchronously, by the machine's launcher.
#[tracing::instrument(skip(core_ref, message))]
pub async fn suspend_machine(
    core_ref: &CoreRef,
    machine_id: MachineId,
    message: String,
    cancel: SuspendCancel,
) -> crate::Result<Suspension> {
    if message.trim().is_empty() {
        return Err(RunnerError::InvalidSuspensionMessage(
            "message must not be empty".to_string(),
        ));
    }
    let len = message.chars().count();
    if len > MAX_SUSPENSION_MESSAGE_LEN {
        return Err(RunnerError::InvalidSuspensionMessage(format!(
            "message has {len} characters, at most {MAX_SUSPENSION_MESSAGE_LEN} are allowed"
        )));
    }
    let (lock, pool) = {
        let core = core_ref.lock().unwrap();
        (core.suspension_lock(), core.pool().clone())
    };
    let _guard = lock.lock().await;
    let name = {
        let core = core_ref.lock().unwrap();
        let machine = core.split().machine_map.find_machine(machine_id)?;
        if machine.suspension().is_some() {
            return Err(RunnerError::MachineAlreadySuspended(
                machine.config().name.clone(),
            ));
        }
        machine.config().name.clone()
    };
    let suspension = db::insert_suspension(&pool, machine_id, &name, &message, cancel).await?;
    tracing::info!(machine = name, ?cancel, message, "Machine suspended");
    let mut core = core_ref.lock().unwrap();
    let machine = core.split_mut().machine_map.get_machine_mut(machine_id);
    machine.set_suspension(Some(suspension.clone()));
    if cancel != SuspendCancel::None {
        machine.request_suspend_cancel(cancel, suspension_task_error(&message));
        machine.wake_launcher();
    }
    Ok(suspension)
}

/// Ends a machine's active suspension, so it accepts new tasks and sessions again. Returns the
/// ended suspension.
#[tracing::instrument(skip(core_ref))]
pub async fn resume_machine(
    core_ref: &CoreRef,
    machine_id: MachineId,
) -> crate::Result<Suspension> {
    let (lock, pool, name) = {
        let core = core_ref.lock().unwrap();
        let machine = core.split().machine_map.find_machine(machine_id)?;
        (
            core.suspension_lock(),
            core.pool().clone(),
            machine.config().name.clone(),
        )
    };
    let _guard = lock.lock().await;
    let suspension = db::end_suspension(&pool, machine_id)
        .await?
        .ok_or_else(|| RunnerError::MachineNotSuspended(name.clone()))?;
    tracing::info!(machine = name, "Machine suspension ended");
    core_ref
        .lock()
        .unwrap()
        .split_mut()
        .machine_map
        .get_machine_mut(machine_id)
        .set_suspension(None);
    Ok(suspension)
}

/// The machine's suspension history (including the active suspension, if any), newest first.
pub async fn list_machine_suspensions(
    core_ref: &CoreRef,
    machine_id: MachineId,
) -> crate::Result<Vec<Suspension>> {
    let pool = core_ref.lock().unwrap().pool().clone();
    db::list_suspensions(&pool, machine_id).await
}

/// Anonymized statistics of all machines over the last [`STATS_WINDOW`]. Changes nothing.
pub async fn get_machine_stats(core_ref: &CoreRef) -> crate::Result<MachineStats> {
    let (pool, mut machines) = {
        let core = core_ref.lock().unwrap();
        let machines: Vec<(MachineId, String)> = core
            .split()
            .machine_map
            .names()
            .map(|(id, name)| (id, name.to_string()))
            .collect();
        (core.pool().clone(), machines)
    };
    machines.sort_by(|a, b| a.1.cmp(&b.1));
    let now = Timestamp::now();
    let since = window_start(now, STATS_WINDOW, STATS_BUCKET);
    let tasks = db::load_stats_tasks(&pool, since, now).await?;
    let sessions = db::load_stats_sessions(&pool, since, now).await?;
    let mut tasks_by_machine: HashMap<MachineId, Vec<StatsTask>> = HashMap::new();
    for task in tasks {
        tasks_by_machine
            .entry(task.machine_id)
            .or_default()
            .push(task);
    }
    let mut sessions_by_machine: HashMap<MachineId, Vec<StatsSession>> = HashMap::new();
    for (machine_id, session) in sessions {
        sessions_by_machine
            .entry(machine_id)
            .or_default()
            .push(session);
    }
    let machines = machines
        .into_iter()
        .map(|(machine_id, name)| {
            let tasks = tasks_by_machine.remove(&machine_id).unwrap_or_default();
            let sessions = sessions_by_machine.remove(&machine_id).unwrap_or_default();
            MachineStatsEntry {
                name,
                buckets: compute_buckets(now, STATS_WINDOW, STATS_BUCKET, &tasks, &sessions),
                sessions,
            }
        })
        .collect();
    Ok(MachineStats {
        generated_at: now,
        bucket_secs: STATS_BUCKET.as_secs(),
        machines,
    })
}

/// All machines, sorted by name.
pub fn list_machines(core: &Core) -> Vec<MachineInfo> {
    let mut machines: Vec<MachineInfo> =
        core.split().machine_map.iter().map(|m| m.info()).collect();
    machines.sort_by(|a, b| a.config.name.cmp(&b.config.name));
    machines
}

pub fn get_machine_info(core: &Core, machine_id: MachineId) -> crate::Result<MachineInfo> {
    Ok(core.split().machine_map.find_machine(machine_id)?.info())
}

/// Registers a new machine and starts it right away.
#[tracing::instrument(skip_all, fields(machine = %config.name))]
pub async fn add_machine(
    core_ref: &CoreRef,
    config: MachineConfiguration,
) -> crate::Result<MachineInfo> {
    config.validate()?;
    let (lock, pool) = {
        let core = core_ref.lock().unwrap();
        (core.admin_lock(), core.pool().clone())
    };
    let _guard = lock.lock().await;
    if get_machine_id_by_name(&core_ref.lock().unwrap(), &config.name).is_ok() {
        return Err(RunnerError::MachineAlreadyExists(config.name));
    }
    let machine_id = MachineId::from_db(db::insert_machine(&pool, &config).await?);
    tracing::info!(%machine_id, "Machine added");
    let mut core = core_ref.lock().unwrap();
    let backend_receiver = core.insert_machine(machine_id, config.resolve());
    core.start_launcher(machine_id, backend_receiver, Vec::new());
    get_machine_info(&core, machine_id)
}

/// Replaces the configuration of the machine named `config.name`. The machine's launcher is
/// stopped and its state rebuilt from the DB with the new configuration, as on a service
/// restart: queued work is kept, an open session is closed.
#[tracing::instrument(skip_all, fields(machine = %config.name))]
pub async fn update_machine(
    core_ref: &CoreRef,
    config: MachineConfiguration,
) -> crate::Result<MachineInfo> {
    config.validate()?;
    let (lock, pool) = {
        let core = core_ref.lock().unwrap();
        (core.admin_lock(), core.pool().clone())
    };
    let _guard = lock.lock().await;
    let machine_id = set_machine_unavailable(core_ref, &config.name)?;
    match db::update_machine(&pool, &config).await {
        Ok(true) => {}
        Ok(false) => {
            set_machine_available(core_ref, machine_id);
            return Err(RunnerError::InvalidMachineName(config.name));
        }
        Err(e) => {
            set_machine_available(core_ref, machine_id);
            return Err(e);
        }
    }
    tracing::info!("Machine configuration updated, restarting its launcher");
    stop_machine_launcher(core_ref, machine_id).await;
    restart_machine(core_ref, machine_id, config.resolve()).await?;
    get_machine_info(&core_ref.lock().unwrap(), machine_id)
}

/// Removes a machine. Without `force` only a machine without tasks and sessions is removed;
/// with `force` its tasks and sessions are deleted as well (jobs already handed to the backend
/// get a best-effort cancel request). Returns the number of removed `(tasks, sessions)`.
#[tracing::instrument(skip(core_ref))]
pub async fn remove_machine(
    core_ref: &CoreRef,
    name: &str,
    force: bool,
) -> crate::Result<(i64, i64)> {
    let (lock, pool) = {
        let core = core_ref.lock().unwrap();
        (core.admin_lock(), core.pool().clone())
    };
    let _guard = lock.lock().await;
    let machine_id = set_machine_unavailable(core_ref, name)?;
    // No new tasks or sessions can be created while the machine is unavailable, so the counts
    // stay valid until the removal.
    let (tasks, sessions) = match db::count_machine_dependents(&pool, machine_id).await {
        Ok(counts) => counts,
        Err(e) => {
            set_machine_available(core_ref, machine_id);
            return Err(e);
        }
    };
    if (tasks > 0 || sessions > 0) && !force {
        set_machine_available(core_ref, machine_id);
        return Err(RunnerError::MachineHasDependents {
            name: name.to_string(),
            tasks,
            sessions,
        });
    }
    if force {
        let core = core_ref.lock().unwrap();
        let split = core.split();
        let backend = split.machine_map.get_machine(machine_id).backend();
        for task in split.task_map.iter() {
            if task.config().machine_id == machine_id
                && !task.state().is_final()
                && let Some(backend_id) = task.backend_id()
            {
                Arc::clone(backend).cancel_task(task.id(), backend_id);
            }
        }
    }
    stop_machine_launcher(core_ref, machine_id).await;
    match db::remove_machine(&pool, name, true).await {
        Ok(_) => {
            let machine = core_ref.lock().unwrap().purge_machine(machine_id);
            if let Some(machine) = machine {
                machine.backend().stop();
            }
            tracing::info!(tasks, sessions, "Machine removed");
            Ok((tasks, sessions))
        }
        Err(e) => {
            tracing::error!(error = %e, "failed to remove machine, restarting it");
            let config = core_ref
                .lock()
                .unwrap()
                .split()
                .machine_map
                .get_machine(machine_id)
                .config()
                .clone();
            restart_machine(core_ref, machine_id, config).await?;
            Err(e)
        }
    }
}

/// Marks a machine as unavailable (rejecting new work) and returns its id.
fn set_machine_unavailable(core_ref: &CoreRef, name: &str) -> crate::Result<MachineId> {
    let mut core = core_ref.lock().unwrap();
    let machine_id = get_machine_id_by_name(&core, name)?;
    core.split_mut()
        .machine_map
        .get_machine_mut(machine_id)
        .set_unavailable(true);
    Ok(machine_id)
}

fn set_machine_available(core_ref: &CoreRef, machine_id: MachineId) {
    if let Ok(machine) = core_ref
        .lock()
        .unwrap()
        .split_mut()
        .machine_map
        .find_machine_mut(machine_id)
    {
        machine.set_unavailable(false);
    }
}

/// Stops a machine's launcher and waits until it has written its pending DB updates.
async fn stop_machine_launcher(core_ref: &CoreRef, machine_id: MachineId) {
    let handle = core_ref.lock().unwrap().stop_launcher(machine_id);
    if let Some(handle) = handle
        && let Err(e) = handle.await
    {
        tracing::error!(%machine_id, error = %e, "launcher task failed while stopping");
    }
}

/// Replaces a machine whose launcher is stopped with a fresh one built from `config`, restores
/// its state from the DB and starts its launcher. The machine stays unavailable until then; if
/// the restoration fails, it stays unavailable (a service restart recovers it).
async fn restart_machine(
    core_ref: &CoreRef,
    machine_id: MachineId,
    config: MachineConfig,
) -> crate::Result<()> {
    let (backend_receiver, frozen_session_usages) = {
        let mut core = core_ref.lock().unwrap();
        let old = core.purge_machine(machine_id);
        let backend_receiver = core.insert_machine(machine_id, config);
        let machine = core.split_mut().machine_map.get_machine_mut(machine_id);
        machine.set_unavailable(true);
        let mut frozen_session_usages = Vec::new();
        if let Some(mut old) = old {
            old.backend().stop();
            machine.inherit_cancel_requests(&mut old);
            machine.inherit_usage(&mut old);
            frozen_session_usages = old.frozen_session_usages();
        }
        (backend_receiver, frozen_session_usages)
    };
    let mut resume_tasks = Core::restore(core_ref, Some(machine_id)).await?;
    let mut core = core_ref.lock().unwrap();
    let machine = core.split_mut().machine_map.get_machine_mut(machine_id);
    machine.restore_frozen_session_usages(frozen_session_usages);
    machine.set_unavailable(false);
    core.start_launcher(
        machine_id,
        backend_receiver,
        resume_tasks.remove(&machine_id).unwrap_or_default(),
    );
    Ok(())
}

/// All notifiers, sorted by name.
pub fn list_notifiers(core: &Core) -> Vec<NotifierInfo> {
    core.notifiers().list()
}

/// Registers a new notifier; tasks and sessions can select it right away.
#[tracing::instrument(skip_all, fields(notifier = %config.name))]
pub async fn add_notifier(
    core_ref: &CoreRef,
    config: NotifierConfiguration,
) -> crate::Result<NotifierInfo> {
    if !(config.url.starts_with("http://") || config.url.starts_with("https://")) {
        return Err(RunnerError::InvalidNotifierUrl(config.url));
    }
    let (lock, pool) = {
        let core = core_ref.lock().unwrap();
        (core.admin_lock(), core.pool().clone())
    };
    let _guard = lock.lock().await;
    let notifier_id = db::insert_notifier(&pool, &config).await?;
    tracing::info!(%notifier_id, name = %config.name, "Notifier added");
    let info = NotifierInfo {
        name: config.name.clone(),
        url: config.url.clone(),
        has_token: config.token.is_some(),
    };
    let mut core = core_ref.lock().unwrap();
    // A notifier CLI-added and CLI-removed while the service runs may still be loaded.
    core.notifiers_mut().remove(&config.name);
    core.notifiers_mut().add(notifier_id, config);
    Ok(info)
}

/// Removes a notifier. Events already queued for it are still delivered; tasks and sessions
/// that use it stop sending notifications.
#[tracing::instrument(skip(core_ref))]
pub async fn remove_notifier(core_ref: &CoreRef, name: &str) -> crate::Result<()> {
    let (lock, pool) = {
        let core = core_ref.lock().unwrap();
        (core.admin_lock(), core.pool().clone())
    };
    let _guard = lock.lock().await;
    let removed_from_db = db::remove_notifier(&pool, name).await?;
    let removed_from_memory = core_ref
        .lock()
        .unwrap()
        .notifiers_mut()
        .remove(name)
        .is_some();
    if !removed_from_db && !removed_from_memory {
        return Err(RunnerError::NotifierNotFound(name.to_string()));
    }
    tracing::info!("Notifier removed");
    Ok(())
}
