use crate::backend::{Backend, FromBackendMessage};
use crate::callback::{Notifier, NotifierMap, NotifyEvent};
use crate::core::{CoreRef, CoreSplitMut};
use crate::db;
use crate::machine::{Machine, ResumeTask, RunningSession, SessionBill};
use crate::project::{ProjectId, ProjectMap};
use crate::session::{Session, SessionInfo, SessionMap, SessionState};
use crate::suspension::SuspendCancel;
use crate::task::{CompletedState, Task, TaskInfo, TaskMap, TaskState};
use crate::timestamp::trunc_to_micros;
use crate::user::UserMap;
use crate::{MachineId, SessionId, TaskId};
use jiff::Timestamp;
use std::collections::HashMap;
use std::future::pending;
use std::sync::Arc;
use std::time::Duration;
use tokio::select;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, sleep_until};
use tracing::{debug, warn};

pub fn start_launcher(
    core_ref: &CoreRef,
    machine_id: MachineId,
    backend: Arc<dyn Backend>,
    backend_receiver: UnboundedReceiver<FromBackendMessage>,
    restore_tasks: Vec<ResumeTask>,
    shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let core_ref = core_ref.clone();
    tokio::spawn(async move {
        launcher_main(
            core_ref,
            machine_id,
            backend,
            backend_receiver,
            restore_tasks,
            shutdown,
        )
        .await
    })
}

/// Error recorded on a task cancelled because it exceeded its time limit.
const TASK_TIME_LIMIT_ERROR: &str = "Task time limit exceeded";
/// Error recorded on a task failed because its project ran out of time.
const PROJECT_LIMIT_ERROR: &str = "Project time limit exceeded";

/// A task the backend reported as executing, tracked until its terminal state.
///
/// Its running time is an estimate that must never exceed the true time (so a task is never
/// failed early), kept as "at least `elapsed` had passed at local `elapsed_at`" and advanced by
/// our monotonic clock; wall-clock time is only used once, to map the backend's start time.
struct RunningTask {
    elapsed: Duration,
    elapsed_at: Instant,
    time_limit: Duration,
    /// Project billed for the task's time (a session task's is its session's).
    project_id: ProjectId,
    /// The session of a session task: its running time counts as used for the session's fee.
    session_id: Option<SessionId>,
    /// Estimate already added to the project's `in_flight`. Never persisted or reported: on
    /// completion it's replaced by the backend's exact exec time (see `settle_in_flight`).
    charged: Duration,
}

impl RunningTask {
    fn new(
        elapsed: Duration,
        time_limit: Duration,
        project_id: ProjectId,
        session_id: Option<SessionId>,
    ) -> Self {
        RunningTask {
            elapsed,
            elapsed_at: Instant::now(),
            time_limit,
            project_id,
            session_id,
            charged: Duration::ZERO,
        }
    }

    /// Estimated running time now (never more than the true time).
    fn elapsed(&self) -> Duration {
        self.elapsed + self.elapsed_at.elapsed()
    }

    /// Raises the estimate to another lower bound of the running time, if it's larger. Taking
    /// the larger of two lower bounds keeps it a lower bound.
    fn raise_elapsed(&mut self, elapsed: Duration) {
        let current = self.elapsed();
        self.elapsed = current.max(elapsed);
        self.elapsed_at = Instant::now();
    }

    fn is_over_time_limit(&self) -> bool {
        self.elapsed() >= self.time_limit
    }

    /// The running time charged for the task so far: capped at its own limit (see
    /// `check_running_tasks`).
    fn charged_elapsed(&self) -> Duration {
        self.elapsed().min(self.time_limit)
    }
}

/// The time each session's running tasks have run so far, by the same estimate their projects
/// are charged in `in_flight`: it counts as used for the session's fee, so the fee doesn't grow
/// for it while the task's own time is on its way to being billed.
fn running_time_by_session(
    running_tasks: &HashMap<TaskId, RunningTask>,
) -> HashMap<SessionId, Duration> {
    let mut by_session = HashMap::new();
    for rt in running_tasks.values() {
        if let Some(session_id) = rt.session_id {
            *by_session.entry(session_id).or_default() += rt.charged_elapsed();
        }
    }
    by_session
}

/// The time session `session_id`'s running tasks other than `except` have run so far.
fn session_running_time(
    running_tasks: &HashMap<TaskId, RunningTask>,
    session_id: SessionId,
    except: Option<TaskId>,
) -> Duration {
    running_tasks
        .iter()
        .filter(|(task_id, rt)| rt.session_id == Some(session_id) && Some(**task_id) != except)
        .map(|(_, rt)| rt.charged_elapsed())
        .sum()
}

/// Lower bound of a task's running time from the backend's reported start, assuming the
/// backend's clock lags ours by at most `max_clock_skew`: time since `started_at + skew`.
fn elapsed_since_backend_start(started_at: Timestamp, max_clock_skew: Duration) -> Duration {
    let since_start = Timestamp::now().duration_since(started_at);
    // Negative, so not convertible, if the start is in our future.
    Duration::try_from(since_start)
        .unwrap_or_default()
        .saturating_sub(max_clock_skew)
}

enum DbUpdate {
    TaskSubmitted {
        task_id: TaskId,
        backend_id: String,
    },
    TaskStarted {
        task_id: TaskId,
        timestamp: Timestamp,
    },
    TaskFinished {
        task_id: TaskId,
        completed: CompletedState,
        session_fee: Option<db::SessionFee>,
    },
    TaskFailed {
        task_id: TaskId,
        completed: CompletedState,
        error: String,
        session_fee: Option<db::SessionFee>,
    },
    TaskCancelled {
        task_id: TaskId,
        completed: CompletedState,
        session_fee: Option<db::SessionFee>,
    },
    SessionOpened {
        session_id: SessionId,
        timestamp: Timestamp,
    },
    SessionClosed {
        session_id: SessionId,
        exec_time: Duration,
        fee: Duration,
        timestamp: Timestamp,
        cancelled_tasks: Vec<TaskId>,
    },
    SessionCheckpoint {
        session_id: SessionId,
        exec_time: Duration,
        fee: Duration,
    },
}

impl DbUpdate {
    /// Attaches the checkpoint of the task's session to an update ending a task.
    fn set_session_fee(&mut self, fee: db::SessionFee) {
        match self {
            DbUpdate::TaskFinished { session_fee, .. }
            | DbUpdate::TaskFailed { session_fee, .. }
            | DbUpdate::TaskCancelled { session_fee, .. } => *session_fee = Some(fee),
            _ => unreachable!("not an update ending a task"),
        }
    }
}

/// Resolves a project's name for embedding in a `TaskInfo`/`SessionInfo` notify payload.
fn project_name(project_map: &ProjectMap, project_id: ProjectId) -> Option<String> {
    project_map.find_project(project_id).map(|p| p.name.clone())
}

/// Sends a notify event, warning if the notify worker's channel has already closed instead of
/// silently dropping the event.
fn send_notify(notifier: &Notifier, event: NotifyEvent) {
    if notifier.sender.send(event).is_err() {
        warn!(notifier = %notifier.name, "failed to send notify event, notify worker channel closed");
    }
}

/// Sends the completion event of `task` (in `state`, which may be about to be applied) to the
/// task's notifier, if it has one.
fn notify_task(
    notifiers: &NotifierMap,
    task: &Task,
    state: &TaskState,
    machine_name: &str,
    project_map: &ProjectMap,
    user_map: &UserMap,
) {
    let Some(notifier) = notifiers.get(task.config().notifier) else {
        return;
    };
    let project = task
        .config()
        .parent
        .pool_project_id()
        .and_then(|pid| project_name(project_map, pid));
    let info = TaskInfo::build(
        task,
        state,
        machine_name.to_string(),
        project,
        user_map,
        notifiers,
    );
    send_notify(notifier, NotifyEvent::Task { task: info });
}

/// Sends the current state of `session` to the session's notifier, if it has one.
fn notify_session(
    notifiers: &NotifierMap,
    session: &Session,
    machine_name: &str,
    project_map: &ProjectMap,
    user_map: &UserMap,
) {
    let Some(notifier) = notifiers.get(session.config.notifier) else {
        return;
    };
    let project = project_name(project_map, session.config.project_id).unwrap_or_default();
    let owner = user_map.get_user(session.config.owner_id).name.clone();
    let info = SessionInfo::build(session, machine_name.to_string(), project, owner, notifiers);
    send_notify(notifier, NotifyEvent::Session { session: info });
}

/// Opens waiting sessions while they fit. `backend_empty`: no task is in the backend.
#[allow(clippy::too_many_arguments)]
fn try_start_sessions(
    task_map: &TaskMap,
    session_map: &mut SessionMap,
    project_map: &mut ProjectMap,
    user_map: &mut UserMap,
    notifiers: &NotifierMap,
    machine: &mut Machine,
    backend_empty: bool,
    db_updates: &mut Vec<DbUpdate>,
) {
    machine.set_pool_blocked(false);
    loop {
        let current_free = machine.current_session_share().complement();
        if current_free.is_zero() {
            break;
        }
        // Strict head-of-line: the highest-priority waiting session starts if it fits, otherwise
        // no session starts. Letting a smaller session that fits go first would starve large
        // ones (an exclusive session may never see the machine free). The capacity left unused
        // meanwhile isn't idle: the pool's weight takes it.
        // TODO (sessions): a reservation t0 for the top session, with backfilling of sessions
        // that don't delay it.
        let best_pool_usage = machine.best_pool_usage();
        let Some((uq, session_id)) = machine
            .user_queues_mut()
            .filter_map(|uq| uq.top_session().map(|session_id| (uq, session_id)))
            .min_by_key(|(uq, session_id)| (uq.effective_session_usage(), session_id.as_u64()))
        else {
            break;
        };
        let Some(session) = session_map.find_session_mut(session_id) else {
            uq.pop_session();
            continue;
        };
        if session.config.share_type.share() > current_free {
            break;
        }
        if session.config.share_type.is_exclusive() {
            // An exclusive session competes with the pool by usage, as it takes the whole
            // machine: it waits while a pool task of a user with less usage is queued (the task
            // wins a tie). Once it's next, no pool task is sent and it opens on an empty
            // backend, so its time starts when it can use the machine.
            // Within one user, submission order holds: when the pool's next task is the
            // owner's own and older than the session, it goes first. (The frozen usage only
            // keeps the owner's later pool work from delaying the session.)
            if let Some((pool_usage, pool_task)) = best_pool_usage {
                if pool_usage <= uq.effective_session_usage() {
                    break;
                }
                if uq.head_task() == Some(pool_task)
                    && task_map
                        .find_task(pool_task)
                        .is_some_and(|t| t.created_at() < session.created_at)
                {
                    break;
                }
            }
            if !backend_empty {
                machine.set_pool_blocked(true);
                break;
            }
        }
        uq.pop_session();
        // TODO (sessions): Check that are still time on project.
        let now = Instant::now();
        let opened_at = Timestamp::now();
        session.state = SessionState::Open { opened_at };
        machine.start_session(now, session);
        notify_session(
            notifiers,
            session,
            &machine.config().name,
            project_map,
            user_map,
        );
        db_updates.push(DbUpdate::SessionOpened {
            session_id,
            timestamp: opened_at,
        });
    }
}

/// Marks a submitted task as cancelling and asks the backend to cancel it. A task whose
/// submission the backend hasn't confirmed yet (no `backend_id`) is cancelled once its
/// `TaskSubmitted` message arrives.
fn request_backend_cancel(
    task_map: &TaskMap,
    backend: &Arc<dyn Backend>,
    task_id: TaskId,
    cancelling: &mut bool,
) {
    if *cancelling {
        return;
    }
    *cancelling = true;
    if let Some(backend_id) = task_map.find_task(task_id).and_then(|t| t.backend_id()) {
        debug!(%task_id, "Cancelling submitted task");
        Arc::clone(backend).cancel_task(task_id, backend_id);
    } else {
        debug!(%task_id, "Cancelling not fully submitted task; will be cancelled later");
    }
}

/// Periodic check of submitted tasks: adds running tasks' estimated time to their projects'
/// `in_flight`, then cancels every task that exceeded its own time limit or whose project is
/// over its limit (`consumed + in_flight`). Project charging and the project limit apply only
/// to project-parented tasks; a session task is accounted through its session (see the session
/// branch of the periodic check).
/// The reason is remembered in `fail_reasons` so that the backend's cancellation confirmation
/// is recorded as a failure.
fn check_running_tasks(
    running_tasks: &mut HashMap<TaskId, RunningTask>,
    fail_reasons: &mut HashMap<TaskId, &'static str>,
    submitted_tasks: &mut HashMap<TaskId, bool>,
    task_map: &TaskMap,
    project_map: &mut ProjectMap,
    backend: &Arc<dyn Backend>,
) {
    for rt in running_tasks.values_mut() {
        // Capped at the task's own limit: past it the task is being cancelled, and if the
        // backend can't confirm that (e.g. unreachable), the estimate mustn't grow without
        // bound. The exact exec time replaces it once the task's final state arrives.
        let elapsed = rt.charged_elapsed();
        project_map
            .get_project_mut(rt.project_id)
            .add_in_flight(elapsed.saturating_sub(rt.charged));
        rt.charged = rt.charged.max(elapsed);
    }
    for (&task_id, cancelling) in submitted_tasks.iter_mut() {
        if *cancelling {
            continue;
        }
        let reason = if running_tasks
            .get(&task_id)
            .is_some_and(|rt| rt.is_over_time_limit())
        {
            TASK_TIME_LIMIT_ERROR
        } else if task_map
            .find_task(task_id)
            .and_then(|t| project_map.find_project(t.config().parent.project_id()))
            .is_some_and(|p| p.is_over_limit())
        {
            PROJECT_LIMIT_ERROR
        } else {
            continue;
        };
        debug!(%task_id, reason, "Failing submitted task");
        fail_reasons.insert(task_id, reason);
        request_backend_cancel(task_map, backend, task_id, cancelling);
    }
}

/// Applies a session's bill in memory: bills the change of its fee to its project and records
/// its open time and fee on the session.
fn apply_session_bill(
    bill: &SessionBill,
    project_map: &mut ProjectMap,
    session_map: &mut SessionMap,
) {
    project_map
        .get_project_mut(bill.project_id)
        .bill_fee_change(bill.old_fee, bill.fee);
    let session = session_map.get_session_mut(bill.session_id);
    session.consumed = bill.exec_time;
    session.fee = bill.fee;
}

/// Applies a session's bill in memory and records it in the DB.
fn record_session_bill(
    bill: &SessionBill,
    project_map: &mut ProjectMap,
    session_map: &mut SessionMap,
    db_updates: &mut Vec<DbUpdate>,
) {
    apply_session_bill(bill, project_map, session_map);
    db_updates.push(DbUpdate::SessionCheckpoint {
        session_id: bill.session_id,
        exec_time: bill.exec_time,
        fee: bill.fee,
    });
}

/// Closes an open session, already removed from the machine: charges it up to now, asks the
/// backend to cancel its submitted tasks and cancels its queued ones. `running` is the time its
/// running tasks have run so far, taken before any of them was failed: it's used, not idle,
/// time for the final fee, and is billed as those tasks' own time when they end. Shared by every way a
/// running session ends (deadline, project limit, cancel request, machine suspension).
#[allow(clippy::too_many_arguments)]
fn close_running_session(
    mut s: RunningSession,
    task_map: &mut TaskMap,
    session_map: &mut SessionMap,
    project_map: &mut ProjectMap,
    user_map: &mut UserMap,
    machine: &mut Machine,
    backend: &Arc<dyn Backend>,
    submitted_tasks: &mut HashMap<TaskId, bool>,
    notifiers: &NotifierMap,
    db_updates: &mut Vec<DbUpdate>,
    running: Duration,
) {
    let bill = machine.checkpoint_closing_session(&mut s, Instant::now(), running);
    apply_session_bill(&bill, project_map, session_map);
    // Only this session's tasks: tasks of other sessions and of the pool may share the backend.
    for (task_id, cancelling) in submitted_tasks.iter_mut() {
        if task_map
            .find_task(*task_id)
            .is_some_and(|t| t.config().parent.session_id() == Some(s.session_id))
        {
            request_backend_cancel(task_map, backend, *task_id, cancelling);
        }
    }
    let session = session_map.get_session_mut(s.session_id);
    let now = Timestamp::now();
    session.close(now, user_map);
    let mut cancelled_tasks = Vec::new();
    while let Some(task_id) = s.queue.pop_front() {
        debug!(%task_id, "Cancelling unsubmitted task");
        let task = task_map.get_task_mut(task_id);
        task.set_state(
            TaskState::Cancelled {
                completed: CompletedState {
                    consumed: Duration::ZERO,
                    timestamp: now,
                },
            },
            user_map,
        );
        notify_task(
            notifiers,
            task,
            task.state(),
            &machine.config().name,
            project_map,
            user_map,
        );
        cancelled_tasks.push(task_id);
    }
    notify_session(
        notifiers,
        session,
        &machine.config().name,
        project_map,
        user_map,
    );
    db_updates.push(DbUpdate::SessionClosed {
        session_id: s.session_id,
        exec_time: bill.exec_time,
        fee: bill.fee,
        timestamp: now,
        cancelled_tasks,
    });
}

/// Closes a session that never opened, already removed from the machine's queue.
fn close_queued_session(
    session: &mut Session,
    machine: &Machine,
    project_map: &ProjectMap,
    user_map: &mut UserMap,
    notifiers: &NotifierMap,
    db_updates: &mut Vec<DbUpdate>,
) {
    let now = Timestamp::now();
    session.close(now, user_map);
    notify_session(
        notifiers,
        session,
        &machine.config().name,
        project_map,
        user_map,
    );
    db_updates.push(DbUpdate::SessionClosed {
        session_id: session.id,
        exec_time: Duration::ZERO,
        fee: Duration::ZERO,
        timestamp: now,
        cancelled_tasks: Vec::new(),
    });
}

/// Everything needed to fail tasks with one error (a machine suspension's).
struct FailContext<'a> {
    task_map: &'a mut TaskMap,
    project_map: &'a mut ProjectMap,
    user_map: &'a mut UserMap,
    machine_name: String,
    notifiers: &'a NotifierMap,
    db_updates: &'a mut Vec<DbUpdate>,
    error: &'a str,
}

impl FailContext<'_> {
    /// Fails a task that was never handed to the backend (already removed from its queue).
    fn fail_queued_task(&mut self, task_id: TaskId) {
        debug!(%task_id, "Failing queued task");
        self.fail(task_id, CompletedState::new_zero_now(), Duration::ZERO);
    }

    /// Fails a task handed to the backend right away, without waiting for the backend to
    /// confirm its cancellation (it may be unreachable), and asks the backend to cancel it. The
    /// task stops being tracked, so the backend's later reports about it are ignored. A project
    /// task is charged the estimated running time (a lower bound of the true time). The same
    /// estimate settles the fair share usage of a task outside a session.
    fn fail_submitted_task(
        &mut self,
        task_id: TaskId,
        machine: &mut Machine,
        backend: &Arc<dyn Backend>,
        submitted_tasks: &mut HashMap<TaskId, bool>,
        running_tasks: &mut HashMap<TaskId, RunningTask>,
        fail_reasons: &mut HashMap<TaskId, &'static str>,
    ) {
        debug!(%task_id, "Failing submitted task");
        let Some(cancelling) = submitted_tasks.remove(&task_id) else {
            return;
        };
        fail_reasons.remove(&task_id);
        let (consumed, charged) = running_tasks
            .remove(&task_id)
            .map(|rt| (rt.elapsed().min(rt.time_limit), rt.charged))
            .unwrap_or_default();
        // Without a backend id yet, the late `TaskSubmitted` message cancels the job.
        if !cancelling && let Some(backend_id) = self.task_map.get_task_mut(task_id).backend_id() {
            Arc::clone(backend).cancel_task(task_id, backend_id);
        }
        let config = self.task_map.get_task_mut(task_id).config();
        machine.decay_update(Instant::now());
        let bill =
            machine.record_finished_task_in_backend(task_id, config, consumed, Duration::ZERO);
        // Submitted tasks are failed only after their session has closed.
        debug_assert!(bill.is_none());
        let completed = CompletedState {
            consumed,
            timestamp: Timestamp::now(),
        };
        self.fail(task_id, completed, charged);
    }

    fn fail(&mut self, task_id: TaskId, completed: CompletedState, charged: Duration) {
        let task = self.task_map.get_task_mut(task_id);
        task.set_state(
            TaskState::Failed {
                completed,
                error: self.error.to_string(),
            },
            self.user_map,
        );
        let project_id = task.config().parent.project_id();
        if !completed.consumed.is_zero() || !charged.is_zero() {
            self.project_map
                .get_project_mut(project_id)
                .settle_in_flight(charged, completed.consumed);
        }
        notify_task(
            self.notifiers,
            task,
            task.state(),
            &self.machine_name,
            self.project_map,
            self.user_map,
        );
        self.db_updates.push(DbUpdate::TaskFailed {
            task_id,
            completed,
            error: self.error.to_string(),
            session_fee: None,
        });
    }
}

enum LauncherEvent {
    Notified,
    SessionEnd,
    /// Periodic session quota checkpoint, task time limit and project limit check.
    PeriodicCheck,
    BackendMessage(FromBackendMessage),
    /// Service shutdown: run one last iteration that persists pending state, then exit.
    Shutdown,
}

#[tracing::instrument(skip_all, fields(%machine_id))]
async fn launcher_main(
    core_ref: CoreRef,
    machine_id: MachineId,
    backend: Arc<dyn Backend>,
    mut backend_receiver: UnboundedReceiver<FromBackendMessage>,
    resume_tasks: Vec<ResumeTask>,
    mut shutdown: watch::Receiver<bool>,
) {
    debug!(%machine_id, "Starting launcher");
    let (notifier, queue_size, max_clock_skew, mut limit_check_interval) = {
        let core = core_ref.lock().unwrap();
        let machine = core.split().machine_map.get_machine(machine_id);
        let period = machine.config().limit_check_interval;
        // No immediate first tick: the first check comes one full period after start.
        let mut limit_check_interval = tokio::time::interval_at(Instant::now() + period, period);
        limit_check_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let queue_size = machine.config().queue_size;
        (
            machine.notifier().clone(),
            queue_size,
            machine.config().max_clock_skew,
            limit_check_interval,
        )
    };
    let pool = core_ref.lock().unwrap().pool().clone();
    assert!(queue_size > 0);
    let mut submitted_tasks: HashMap<TaskId, bool> = HashMap::new();
    // Tasks the backend reported as executing, until their terminal state.
    let mut running_tasks: HashMap<TaskId, RunningTask> = HashMap::new();
    // Tasks cancelled for exceeding a limit (with the error to record), awaiting the backend's
    // confirmation.
    let mut fail_reasons: HashMap<TaskId, &'static str> = HashMap::new();

    for rt in resume_tasks {
        debug!(task_id = %rt.task_id, "Re-attaching submitted task to backend");
        // resume_task re-registers the task with the backend before acting on `cancel`,
        // so cancel_task can't be called separately here: the backend wouldn't know the
        // task yet and would panic (or error) looking it up.
        backend
            .clone()
            .resume_task(rt.task_id, rt.backend_id, rt.payload, rt.cancel);
        submitted_tasks.insert(rt.task_id, rt.cancel);
        // Restored projects start with `in_flight` at zero (it's never persisted) and their
        // `consumed` from the DB excludes unfinished tasks, so the task starts uncharged here and
        // is charged exactly once by the next periodic check. The local observation time didn't
        // survive the restart, so the estimate comes from the backend's start alone.
        if !rt.cancel
            && let Some(started_at) = rt.started_at
        {
            running_tasks.insert(
                rt.task_id,
                // Resumed session tasks are cancelled (restore closes their sessions), so only
                // pool tasks get here.
                RunningTask::new(
                    elapsed_since_backend_start(started_at, max_clock_skew),
                    rt.time_limit,
                    rt.project_id,
                    None,
                ),
            );
        }
    }

    let mut shutting_down = false;
    // Copied from the machine's open sessions at the end of each iteration, for the `select!`,
    // which runs without the core lock. Restore never leaves a session open.
    let mut next_session_deadline: Option<Instant> = None;
    let mut has_running_sessions = false;

    loop {
        let event = select! {
            // An error means the sender was dropped, which is a shutdown as well.
            _ = shutdown.changed(), if !shutting_down =>
                LauncherEvent::Shutdown,
            _ = notifier.notified() =>
                LauncherEvent::Notified,
            _ = async {
                if let Some(deadline) = next_session_deadline {
                    sleep_until(deadline).await;
                } else {
                    pending().await
                }
            } =>
                LauncherEvent::SessionEnd,
            _ = async {
                if has_running_sessions || !submitted_tasks.is_empty() {
                    limit_check_interval.tick().await;
                } else {
                    pending().await
                }
            } =>
                LauncherEvent::PeriodicCheck,
            msg = backend_receiver.recv() => {
                if msg.is_none() {
                    tracing::error!(%machine_id, "backend channel closed unexpectedly");
                }
                LauncherEvent::BackendMessage(msg.unwrap())
            }
        };

        let mut db_updates: Vec<DbUpdate> = Vec::new();
        {
            let mut core = core_ref.lock().unwrap();
            let CoreSplitMut {
                task_map,
                session_map,
                machine_map,
                project_map,
                user_map,
                notifiers,
                ..
            } = core.split_mut();
            let notifiers = &*notifiers;
            match event {
                LauncherEvent::Notified => { /* Do nothing */ }
                LauncherEvent::Shutdown => {
                    debug!(%machine_id, "Launcher shutting down");
                    shutting_down = true;
                    // Drop the in-flight estimates of running tasks: when only this launcher
                    // stops (machine reconfiguration), the projects stay in memory and the
                    // restored tasks are charged again from scratch.
                    for rt in running_tasks.values() {
                        if let Some(project) = project_map.find_project_mut(rt.project_id) {
                            project.settle_in_flight(rt.charged, Duration::ZERO);
                        }
                    }
                    // Checkpoint the open sessions so their time since the last periodic
                    // checkpoint is not lost; restore closes them at this checkpoint.
                    let running = running_time_by_session(&running_tasks);
                    let bills = machine_map
                        .get_machine_mut(machine_id)
                        .checkpoint_sessions(Instant::now(), &running);
                    for bill in &bills {
                        record_session_bill(bill, project_map, session_map, &mut db_updates);
                    }
                }
                LauncherEvent::SessionEnd | LauncherEvent::PeriodicCheck => {
                    let machine = machine_map.get_machine_mut(machine_id);
                    let now = Instant::now();
                    let running = running_time_by_session(&running_tasks);
                    for bill in machine.checkpoint_sessions(now, &running) {
                        debug!(session_id = %bill.session_id, fee_ms = bill.fee.as_millis(), "Session checkpoint");
                        record_session_bill(&bill, project_map, session_map, &mut db_updates);
                    }
                    let to_close: Vec<SessionId> = machine
                        .running_sessions_mut()
                        .filter(|s| {
                            now >= s.deadline
                                || project_map
                                    .find_project(s.project_id)
                                    .is_some_and(|p| p.is_over_limit())
                        })
                        .map(|s| s.session_id)
                        .collect();
                    for session_id in to_close {
                        debug!(%session_id, "Session overtime/end of session");
                        let s = machine.close_session(session_id).unwrap();
                        let running = session_running_time(&running_tasks, session_id, None);
                        close_running_session(
                            s,
                            task_map,
                            session_map,
                            project_map,
                            user_map,
                            machine,
                            &backend,
                            &mut submitted_tasks,
                            notifiers,
                            &mut db_updates,
                            running,
                        );
                    }
                    if matches!(event, LauncherEvent::PeriodicCheck) {
                        check_running_tasks(
                            &mut running_tasks,
                            &mut fail_reasons,
                            &mut submitted_tasks,
                            task_map,
                            project_map,
                            &backend,
                        );
                    }
                }
                LauncherEvent::BackendMessage(msg) => match msg {
                    FromBackendMessage::TaskSubmitted {
                        task_id,
                        backend_task_id,
                    } => {
                        if submitted_tasks.get(&task_id).copied() == Some(false) {
                            let task = task_map.get_task_mut(task_id);
                            task.set_backend_id(backend_task_id.clone());
                            db_updates.push(DbUpdate::TaskSubmitted {
                                task_id,
                                backend_id: backend_task_id,
                            });
                        } else {
                            // Either not in map (already finished/cancelled) or cancelling=true
                            // (session ended before backend confirmed submission)
                            debug!(%task_id, "Cancelling task on late backend submission");
                            Arc::clone(&backend).cancel_task(task_id, &backend_task_id);
                        }
                    }
                    FromBackendMessage::ExecutionStarted {
                        task_id,
                        started_at,
                        observed_at,
                    } => {
                        if let Some(&cancelling) = submitted_tasks.get(&task_id) {
                            let task = task_map.get_task_mut(task_id);
                            // Truncated to the DB's precision so the value is stable across a
                            // restart.
                            let started_at = trunc_to_micros(started_at);
                            // The larger of two lower bounds of the running time: since our own
                            // observation (the execution started before it), and since the
                            // backend's start shifted by the maximum clock skew.
                            let elapsed = observed_at
                                .elapsed()
                                .max(elapsed_since_backend_start(started_at, max_clock_skew));
                            match running_tasks.get_mut(&task_id) {
                                // Already tracked (e.g. restored, then re-reported): only ever
                                // raised, so it's never reset or charged twice.
                                Some(rt) => rt.raise_elapsed(elapsed),
                                None if !cancelling => {
                                    running_tasks.insert(
                                        task_id,
                                        RunningTask::new(
                                            elapsed,
                                            task.config().time_limit,
                                            task.config().parent.project_id(),
                                            task.config().parent.session_id(),
                                        ),
                                    );
                                }
                                None => {}
                            }
                            if task.started_at().is_none() && !cancelling {
                                task.set_started_at(started_at);
                                db_updates.push(DbUpdate::TaskStarted {
                                    task_id,
                                    timestamp: started_at,
                                });
                            }
                        }
                    }
                    FromBackendMessage::TaskStateChange { task_id, .. }
                        if !submitted_tasks.contains_key(&task_id) =>
                    {
                        // Already terminal on our side (failed by a machine suspension, or a
                        // duplicate report); the backend's late view of it is irrelevant.
                        debug!(%task_id, "Ignoring state change of no longer tracked task");
                    }
                    FromBackendMessage::TaskStateChange { task_id, mut state } => {
                        if state.is_final()
                            && let Some(reason) = fail_reasons.remove(&task_id)
                            && let TaskState::Cancelled { completed } = state
                        {
                            state = TaskState::Failed {
                                completed,
                                error: reason.to_string(),
                            };
                        }
                        let (mut db_update, exec_time) = match &state {
                            TaskState::Waiting => unreachable!(),
                            TaskState::Running => {
                                let task = task_map.get_task_mut(task_id);
                                task.set_state(state, user_map);
                                continue;
                            }
                            TaskState::Finished { completed } => {
                                assert!(submitted_tasks.remove(&task_id).is_some());
                                (
                                    DbUpdate::TaskFinished {
                                        task_id,
                                        completed: *completed,
                                        session_fee: None,
                                    },
                                    completed.consumed,
                                )
                            }
                            TaskState::Failed { completed, error } => {
                                assert!(submitted_tasks.remove(&task_id).is_some());
                                (
                                    DbUpdate::TaskFailed {
                                        task_id,
                                        completed: *completed,
                                        error: error.clone(),
                                        session_fee: None,
                                    },
                                    completed.consumed,
                                )
                            }
                            TaskState::Cancelled { completed } => {
                                if submitted_tasks.remove(&task_id).is_none() {
                                    debug!(%task_id, "Ignoring cancel of already-finished task");
                                    continue;
                                } else {
                                    (
                                        DbUpdate::TaskCancelled {
                                            task_id,
                                            completed: *completed,
                                            session_fee: None,
                                        },
                                        completed.consumed,
                                    )
                                }
                            }
                        };
                        let task = task_map.get_task_mut(task_id);
                        let machine = machine_map.get_machine_mut(machine_id);
                        machine.decay_update(Instant::now());
                        let running = task
                            .config()
                            .parent
                            .session_id()
                            .map(|session_id| {
                                session_running_time(&running_tasks, session_id, Some(task_id))
                            })
                            .unwrap_or_default();
                        let bill = machine.record_finished_task_in_backend(
                            task_id,
                            task.config(),
                            exec_time,
                            running,
                        );
                        notify_task(
                            notifiers,
                            task,
                            &state,
                            &machine.config().name,
                            project_map,
                            user_map,
                        );
                        task.set_state(state, user_map);
                        let charged = running_tasks
                            .remove(&task_id)
                            .map(|rt| rt.charged)
                            .unwrap_or(Duration::ZERO);
                        if !exec_time.is_zero() || !charged.is_zero() {
                            project_map
                                .get_project_mut(task.config().parent.project_id())
                                .settle_in_flight(charged, exec_time);
                        }
                        // In the DB, the fee is written in the same transaction as the task's
                        // time, so the project's consumption never decreases.
                        if let Some(bill) = bill {
                            apply_session_bill(&bill, project_map, session_map);
                            db_update.set_session_fee(db::SessionFee {
                                session_id: bill.session_id,
                                exec_time: bill.exec_time,
                                fee: bill.fee,
                            });
                        }
                        db_updates.push(db_update);
                    }
                },
            }

            let machine = machine_map.get_machine_mut(machine_id);
            let session_cancels = machine.take_session_cancel_requests();
            let task_cancels = machine.take_task_cancel_requests();

            for session_id in session_cancels {
                if let Some(s) = machine.close_session(session_id) {
                    debug!(%session_id, "Cancelling running session on request");
                    let running = session_running_time(&running_tasks, session_id, None);
                    close_running_session(
                        s,
                        task_map,
                        session_map,
                        project_map,
                        user_map,
                        machine,
                        &backend,
                        &mut submitted_tasks,
                        notifiers,
                        &mut db_updates,
                        running,
                    );
                } else {
                    let session = session_map.get_session_mut(session_id);
                    if machine.remove_queued_session(session_id, session.config.owner_id) {
                        debug!(%session_id, "Cancelling queued session on request");
                        close_queued_session(
                            session,
                            machine,
                            project_map,
                            user_map,
                            notifiers,
                            &mut db_updates,
                        );
                    }
                }
            }

            for task_id in task_cancels {
                if let Some(cancelling) = submitted_tasks.get_mut(&task_id) {
                    debug!(%task_id, "Task cancel requested");
                    request_backend_cancel(task_map, &backend, task_id, cancelling);
                } else {
                    let task = task_map.get_task_mut(task_id);
                    if machine.remove_queued_task(task_id, task.config().user_id) {
                        debug!(%task_id, "Cancelling queued task on request");
                        task.set_state(TaskState::simple_cancelled(), user_map);
                        notify_task(
                            notifiers,
                            task,
                            task.state(),
                            &machine.config().name,
                            project_map,
                            user_map,
                        );
                        db_updates.push(DbUpdate::TaskCancelled {
                            task_id,
                            completed: CompletedState::new_zero_now(),
                            session_fee: None,
                        });
                    }
                }
            }

            let suspend_cancels = machine.take_suspend_cancel_requests();
            for (cancel, error) in suspend_cancels {
                debug!(?cancel, "Applying machine suspension to existing work");
                let mut ctx = FailContext {
                    task_map,
                    project_map,
                    user_map,
                    machine_name: machine.config().name.clone(),
                    notifiers,
                    db_updates: &mut db_updates,
                    error: &error,
                };
                match cancel {
                    SuspendCancel::None => {}
                    SuspendCancel::Waiting | SuspendCancel::All => {
                        for session_id in machine.take_queued_sessions() {
                            let session = session_map.get_session_mut(session_id);
                            close_queued_session(
                                session,
                                machine,
                                ctx.project_map,
                                ctx.user_map,
                                notifiers,
                                ctx.db_updates,
                            );
                        }
                        for task_id in machine.take_queued_tasks() {
                            ctx.fail_queued_task(task_id);
                        }
                        let session_ids: Vec<SessionId> = machine
                            .running_sessions_mut()
                            .map(|s| s.session_id)
                            .collect();
                        for session_id in session_ids {
                            let mut s = machine.close_session(session_id).unwrap();
                            // Before its running tasks are failed below and stop being tracked.
                            let running = session_running_time(&running_tasks, session_id, None);
                            while let Some(task_id) = s.queue.pop_front() {
                                ctx.fail_queued_task(task_id);
                            }
                            // Its submitted tasks fail as well: closing the session would cancel
                            // them anyway.
                            let session_tasks: Vec<TaskId> = submitted_tasks
                                .keys()
                                .copied()
                                .filter(|t| {
                                    ctx.task_map.find_task(*t).is_some_and(|t| {
                                        t.config().parent.session_id() == Some(session_id)
                                    })
                                })
                                .collect();
                            for task_id in session_tasks {
                                ctx.fail_submitted_task(
                                    task_id,
                                    machine,
                                    &backend,
                                    &mut submitted_tasks,
                                    &mut running_tasks,
                                    &mut fail_reasons,
                                );
                            }
                            debug!(%session_id, "Closing running session on machine suspension");
                            close_running_session(
                                s,
                                ctx.task_map,
                                session_map,
                                ctx.project_map,
                                ctx.user_map,
                                machine,
                                &backend,
                                &mut submitted_tasks,
                                notifiers,
                                ctx.db_updates,
                                running,
                            );
                        }
                        if cancel == SuspendCancel::All {
                            let task_ids: Vec<TaskId> = submitted_tasks.keys().copied().collect();
                            for task_id in task_ids {
                                ctx.fail_submitted_task(
                                    task_id,
                                    machine,
                                    &backend,
                                    &mut submitted_tasks,
                                    &mut running_tasks,
                                    &mut fail_reasons,
                                );
                            }
                        }
                    }
                }
            }

            try_start_sessions(
                task_map,
                session_map,
                project_map,
                user_map,
                notifiers,
                machine,
                submitted_tasks.is_empty(),
                &mut db_updates,
            );

            // No new submissions while shutting down: the backend id of a task submitted now
            // would not be recorded before exit.
            while submitted_tasks.len() < queue_size
                && !shutting_down
                && let Some(task_id) = machine.pick_task()
            {
                let task = task_map.get_task_mut(task_id);
                let project_limit_exceeded = project_map
                    .find_project(task.config().parent.project_id())
                    .is_some_and(|p| p.is_over_limit());
                if project_limit_exceeded {
                    let error = PROJECT_LIMIT_ERROR.to_string();
                    let state = TaskState::simple_error(error.clone());
                    let completed = *state.completed().unwrap();
                    notify_task(
                        notifiers,
                        task,
                        &state,
                        machine.config().name.as_str(),
                        project_map,
                        user_map,
                    );
                    task.set_state(state, user_map);
                    db_updates.push(DbUpdate::TaskFailed {
                        task_id,
                        completed,
                        error,
                        session_fee: None,
                    });
                } else {
                    machine.record_new_task_in_backend(task_id, task.config());
                    backend.clone().submit_task(
                        task_id,
                        task.config().kind,
                        task.config().payload.clone(),
                    );
                    submitted_tasks.insert(task_id, false);
                }
            }

            next_session_deadline = machine.next_session_deadline();
            has_running_sessions = machine.has_running_sessions();
        }

        for update in db_updates {
            match update {
                DbUpdate::TaskSubmitted {
                    task_id,
                    backend_id,
                } => db::update_task_backend_id(&pool, task_id, &backend_id).await,
                DbUpdate::TaskStarted { task_id, timestamp } => {
                    db::update_task_started(&pool, task_id, timestamp).await
                }
                DbUpdate::TaskFinished {
                    task_id,
                    completed,
                    session_fee,
                } => {
                    db::update_task_finished(&pool, task_id, completed, session_fee.as_ref()).await;
                }
                DbUpdate::TaskFailed {
                    task_id,
                    completed,
                    error,
                    session_fee,
                } => {
                    db::update_task_failed(&pool, task_id, completed, &error, session_fee.as_ref())
                        .await;
                }
                DbUpdate::TaskCancelled {
                    task_id,
                    completed,
                    session_fee,
                } => {
                    db::update_task_cancelled(&pool, task_id, completed, session_fee.as_ref())
                        .await;
                }
                DbUpdate::SessionOpened {
                    session_id,
                    timestamp,
                } => db::update_session_opened(&pool, session_id, timestamp).await,
                DbUpdate::SessionClosed {
                    session_id,
                    exec_time,
                    fee,
                    timestamp,
                    cancelled_tasks,
                } => {
                    db::close_session_with_tasks(
                        &pool,
                        session_id,
                        exec_time,
                        fee,
                        timestamp,
                        &cancelled_tasks,
                    )
                    .await
                }
                DbUpdate::SessionCheckpoint {
                    session_id,
                    exec_time,
                    fee,
                } => db::update_session_checkpoint(&pool, session_id, exec_time, fee).await,
            }
        }

        if shutting_down {
            debug!(%machine_id, "Launcher stopped, pending DB updates flushed");
            break;
        }
    }
}
