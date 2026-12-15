use crate::UserId;
use crate::backend::{Backend, BackendConfig};
use crate::config::SharedSessionsConfig;
use crate::error::RunnerError;
use crate::id::define_id;
use crate::project::ProjectId;
use crate::session::{Session, SessionId, SessionShare, SessionShareInfo, SessionShareType};
use crate::suspension::{SuspendCancel, Suspension};
use crate::task::{Task, TaskConfig, TaskId};
use crate::user::UserMap;
use bytes::Bytes;
use jiff::Timestamp;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::time::{Duration, Instant};

define_id!(MachineId);

/// A task average moves by `1 / TASK_AVERAGE_DIVISOR` of the gap to each new execution time.
const TASK_AVERAGE_DIVISOR: u32 = 10;
/// Predicted execution time of a task before its user (or session) has any finished task.
const TASK_AVERAGE_PLACEHOLDER: Duration = Duration::from_secs(10);
/// Usage decays in steps at least this long apart: decaying a whole number of microseconds by
/// the tiny factor of a millisecond would round to no decay at all.
const DECAY_STEP: Duration = Duration::from_secs(1);
/// A user whose usage has decayed below this (and with nothing queued or running) is forgotten.
const NEGLIGIBLE_USAGE: Usage = Usage(100);

/// A machine's settings in effect (see `MachineConfiguration::resolve`).
#[derive(Clone)]
pub struct MachineConfig {
    pub name: String,
    pub queue_size: usize,
    pub decay_half_time: Duration,
    pub limit_check_interval: Duration,
    pub min_session_time: Duration,
    pub max_session_time: Duration,
    pub default_task_time_limit: Duration,
    pub max_task_time_limit: Duration,
    pub max_clock_skew: Duration,
    pub pulse_access: bool,
    pub allow_exclusive_sessions: bool,
    pub exclusive_session_alpha: f64,
    pub allow_shared_sessions: bool,
    pub shared_sessions: SharedSessionsConfig,
    pub backend: BackendConfig,
}

impl MachineConfig {
    /// The fraction of its reserved but unused capacity a session of `share_type` pays for.
    pub fn session_alpha(&self, share_type: SessionShareType) -> f64 {
        match share_type {
            SessionShareType::Exclusive => self.exclusive_session_alpha,
            SessionShareType::Shared(_) => self.shared_sessions.alpha,
        }
    }

    /// The most a session of `share_type` open for `time_limit` costs its project as long as
    /// its tasks use at most its share: `max(1, alpha) * share * time_limit`. Idle, it pays
    /// `alpha * share * time_limit`; using exactly its share, its tasks cost
    /// `share * time_limit` and the fee is zero. Using more than its share (capacity nobody
    /// else wanted) costs more; the project limit is enforced while the session is open.
    pub fn session_budget(&self, share_type: SessionShareType, time_limit: Duration) -> Duration {
        time_limit.mul_f64(self.session_alpha(share_type).max(1.0) * share_type.share().as_f64())
    }
}

/// An open session on a machine.
pub(crate) struct RunningSession {
    pub(crate) session_id: SessionId,
    pub(crate) project_id: ProjectId,
    owner_id: UserId,
    share_type: SessionShareType,
    /// Fraction of the reserved but unused capacity the session pays for (see `fee_formula`).
    alpha: f64,
    /// Execution time of the session's finished tasks (`u_s`).
    task_time: Duration,
    /// The fee billed so far, in whole milliseconds like the DB's `sessions.fee_ms`.
    pub(crate) fee: Duration,
    /// Backend time received per unit of share; the candidate with the lowest goes next.
    vtime: VRunTime,
    /// The part of `vtime` that is predictions for tasks still in the backend.
    vtime_pending: i64,
    /// Moving average of the session's task execution time: the prediction its dispatches
    /// advance `vtime` by. Starts from the owner's pool task average.
    average_task_time: Duration,
    pub(crate) opened_at: Instant,
    pub(crate) deadline: Instant,
    /// Time since opening as of the last checkpoint.
    pub(crate) exec_time: Duration,
    /// The session's tasks waiting to be handed to the backend, in order.
    pub(crate) queue: VecDeque<TaskId>,
    /// The session's tasks handed to the backend and not yet finished.
    in_backend: u32,
}

/// The result of billing an open session: its fee went from `old_fee` to its current `fee`.
pub(crate) struct SessionBill {
    pub session_id: SessionId,
    pub project_id: ProjectId,
    pub exec_time: Duration,
    pub old_fee: Duration,
    pub fee: Duration,
}

impl RunningSession {
    /// The fee as the formula gives it at `now`: `alpha * max(0, share * open_time - used)`,
    /// the part of the capacity the session reserved but its tasks didn't use, rounded to whole
    /// milliseconds. `used` is the time of the finished tasks plus `running`, the time the
    /// session's running tasks have run so far: the session isn't idle while a task runs.
    fn fee_formula(&self, now: Instant, running: Duration) -> Duration {
        let open_time = now.saturating_duration_since(self.opened_at).as_secs_f64();
        let used = (self.task_time + running).as_secs_f64();
        let unused = (self.share_type.share().as_f64() * open_time - used).max(0.0);
        Duration::from_millis((self.alpha * unused * 1000.0).round() as u64)
    }

    /// Advances the checkpoint to `now`, with the session's running tasks having run `running`
    /// so far. The fee never drops here, even when the running tasks use more than the share:
    /// their time isn't billed yet, and the fee drops only together with it (see
    /// `record_task_time`). So while a task runs, the fee stays flat, or grows only by the share
    /// the running tasks leave unused.
    fn checkpoint(&mut self, now: Instant, running: Duration) -> SessionBill {
        self.exec_time = now.saturating_duration_since(self.opened_at);
        let old_fee = self.fee;
        self.fee = old_fee.max(self.fee_formula(now, running));
        self.bill(old_fee)
    }

    /// Adds a finished task's `exec_time` to the session's task time, with the session's other
    /// running tasks having run `running` so far. The fee drops only here, by at most the task's
    /// time (in whole milliseconds, as it's billed in the same DB transaction), so the task's
    /// time plus the change of the fee is never negative: the project's consumption never
    /// decreases.
    fn record_task_time(
        &mut self,
        now: Instant,
        exec_time: Duration,
        running: Duration,
    ) -> SessionBill {
        self.task_time += exec_time;
        let old_fee = self.fee;
        let floor = old_fee.saturating_sub(Duration::from_millis(exec_time.as_millis() as u64));
        self.fee = floor.max(self.fee_formula(now, running));
        self.bill(old_fee)
    }

    fn bill(&self, old_fee: Duration) -> SessionBill {
        SessionBill {
            session_id: self.session_id,
            project_id: self.project_id,
            exec_time: self.exec_time,
            old_fee,
            fee: self.fee,
        }
    }

    /// A session competes for the machine while it has work, queued or in the backend: a session
    /// waiting for its task's result stays a candidate, so the pool doesn't fill the backend in
    /// front of its next task.
    fn is_candidate(&self) -> bool {
        !self.queue.is_empty() || self.in_backend > 0
    }
}

/// A task that was already submitted to the backend before a restart and must be
/// re-attached to the launcher's backend on startup instead of being re-queued.
pub(crate) struct ResumeTask {
    pub task_id: TaskId,
    pub backend_id: String,
    pub payload: Bytes,
    pub cancel: bool,
    /// When the backend first reported the task running, if it did before the restart;
    /// the time limit deadline is rebuilt from it.
    pub started_at: Option<Timestamp>,
    pub time_limit: Duration,
    /// Project billed for the task's time.
    pub project_id: ProjectId,
}

/// Scheduler state returned by `GET /debug/scheduler`. For internal debugging only: the format can
/// change between versions.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct DebugSchedulerState {
    /// All machines, sorted by name.
    pub machines: Vec<DebugMachineState>,
}

/// Scheduling state of one machine.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct DebugMachineState {
    pub name: String,
    /// Maximum number of tasks handed to the backend at once.
    pub queue_size: usize,
    /// Seconds since usage was last decayed; the usage values are as of that moment.
    pub secs_since_decay: f64,
    /// The machine has an active suspension.
    pub suspended: bool,
    /// The machine is being reconfigured or removed.
    pub unavailable: bool,
    /// The open sessions, oldest first.
    pub running_sessions: Vec<DebugRunningSession>,
    /// The pool (tasks outside sessions) as a candidate for the machine next to the open
    /// sessions.
    pub pool: DebugPoolState,
    /// Users the machine holds fair-share state for, sorted by name.
    pub users: Vec<DebugUserState>,
}

/// A session open on a machine.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct DebugRunningSession {
    pub id: u64,
    /// Thousandths of the machine for a shared session, or `"exclusive"`.
    pub share: SessionShareInfo,
    /// Virtual runtime: backend time received over the share, in seconds of the whole machine.
    /// Of the candidates with work, the lowest goes next.
    pub vtime_s: f64,
    /// The part of `vtime_s` that is predictions for tasks still in the backend.
    pub vtime_pending_s: f64,
    /// Predicted execution time of the session's next task, in seconds.
    pub average_task_time_s: f64,
    /// Number of the session's tasks in the backend.
    pub tasks_in_backend: u32,
    /// IDs of the session's tasks waiting to be handed to the backend, in order.
    pub queue: Vec<u64>,
}

/// The pool as a candidate for the machine.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct DebugPoolState {
    /// Thousandths of the machine not taken by open sessions with work.
    pub weight: u16,
    /// Virtual runtime, like a session's; stays 0 while no session is open.
    pub vtime_s: f64,
    /// The part of `vtime_s` that is predictions for tasks still in the backend.
    pub vtime_pending_s: f64,
    /// Number of pool tasks in the backend.
    pub tasks_in_backend: u32,
    /// Number of queued pool tasks.
    pub queued_tasks: usize,
    /// No pool task is sent: the backend drains for the exclusive session next in line.
    pub blocked: bool,
}

/// Fair-share state of one user on one machine.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct DebugUserState {
    pub user: String,
    /// Decayed time charged to the user, in seconds.
    pub usage_s: f64,
    /// Moving average of the user's task execution time, in seconds; `null` before the first
    /// task with an execution time finishes.
    pub average_task_time_s: Option<f64>,
    /// Number of the user's tasks in the backend, not counting tasks of a session.
    pub tasks_in_backend: u32,
    /// The value the scheduler orders users by: `usage_s` plus the expected time of the tasks in
    /// the backend. The user with the lowest value and a non-empty queue goes next.
    pub effective_usage_s: f64,
    /// The user's queued items, in order. Tasks of an open session are not included.
    pub queue: Vec<DebugQueueItem>,
}

/// An item waiting in a user's queue.
#[derive(serde::Serialize, utoipa::ToSchema)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum DebugQueueItem {
    Task { id: u64 },
    Session { id: u64 },
}

/// Fair-share usage: backend time charged to a user, decayed over time, in whole microseconds.
/// Lower goes first. Not comparable with a `VRunTime`, which is backend time over a weight.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Usage(u64);

impl Usage {
    fn from_duration(d: Duration) -> Self {
        Usage(u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
    }

    fn as_secs(self) -> f64 {
        self.0 as f64 / 1e6
    }

    /// Multiplied by a decay `factor` (below 1), rounded down: a nonzero usage always
    /// decreases, so it eventually reaches zero.
    fn decayed(self, factor: f64) -> Self {
        Usage((self.0 as f64 * factor) as u64)
    }

    fn saturating_sub(self, other: Usage) -> Usage {
        Usage(self.0.saturating_sub(other.0))
    }
}

impl std::ops::Add for Usage {
    type Output = Usage;

    fn add(self, other: Usage) -> Usage {
        Usage(self.0.saturating_add(other.0))
    }
}

impl std::ops::AddAssign for Usage {
    fn add_assign(&mut self, other: Usage) {
        *self = *self + other;
    }
}

#[derive(Default)]
pub(crate) struct UserQueue {
    usage: Usage,
    /// Moving average of the user's pool task execution time.
    average_usage: Option<Duration>,
    submitted_tasks: u32,
    task_queue: VecDeque<TaskId>,
    session_frozen_usage: Usage, // Frozen `usage` when a session in the `session_queue` get into the first position.
    session_queue: VecDeque<SessionId>,
}

impl UserQueue {
    /// The usage that orders users for fair share: the time already charged, plus the expected
    /// time of the user's tasks in the backend, which are charged only when they finish.
    fn effective_usage(&self) -> Usage {
        let average = self.average_usage.unwrap_or(TASK_AVERAGE_PLACEHOLDER);
        self.usage + Usage::from_duration(average.saturating_mul(self.submitted_tasks))
    }

    /// The usage that orders the user's waiting session: the usage frozen when the session got
    /// to the front of the user's queue (or the current one, if lower, e.g. after decay). The
    /// user's own pool work doesn't push the session back, neither once charged nor while in
    /// the backend, so unlike `effective_usage` there is no term for tasks in the backend.
    pub fn effective_session_usage(&self) -> Usage {
        self.usage.min(self.session_frozen_usage)
    }

    /// The user's oldest queued pool task.
    pub(crate) fn head_task(&self) -> Option<TaskId> {
        self.task_queue.front().copied()
    }

    pub fn top_session(&self) -> Option<SessionId> {
        self.session_queue.front().cloned()
    }

    pub fn pop_session(&mut self) -> Option<SessionId> {
        self.session_frozen_usage = self.usage;
        self.session_queue.pop_front()
    }

    pub fn is_active(&self) -> bool {
        self.submitted_tasks > 0
            || !self.task_queue.is_empty()
            || !self.session_queue.is_empty()
            || self.usage >= NEGLIGIBLE_USAGE
    }
}

/// Virtual runtime of a candidate for the machine (an open session, or the pool): backend time
/// received divided by the candidate's weight, in microseconds per whole machine. Dispatching
/// to the candidate with the lowest one gives each candidate backend time in proportion to its
/// weight (non-preemptive CFS). Signed: a completion correction can take it below its value at
/// dispatch.
#[derive(Debug, Copy, Clone, Default, PartialOrd, PartialEq, Eq, Ord, Hash)]
pub(crate) struct VRunTime(i64);

impl VRunTime {
    /// In seconds of the whole machine.
    fn as_secs(self) -> f64 {
        self.0 as f64 / 1e6
    }

    /// The amount `time` of backend time at `weight` thousandths of the machine adds.
    fn increment(time: Duration, weight: u16) -> i64 {
        debug_assert!(weight > 0);
        let micros = i64::try_from(time.as_micros()).unwrap_or(i64::MAX / 1_000);
        micros.saturating_mul(1_000) / i64::from(weight)
    }
}

/// A task in the backend whose dispatch advanced a vruntime by its predicted length; corrected
/// by the actual length when it finishes.
struct Dispatch {
    /// The session the task belongs to, or `None` for the pool.
    session_id: Option<SessionId>,
    /// What the dispatch added to the vruntime: the predicted length over `weight`.
    increment: i64,
    /// The candidate's weight at dispatch, in thousandths of the machine.
    weight: u16,
    /// `Machine::vtime_epoch` at dispatch: vruntimes reset since then aren't corrected.
    epoch: u64,
}

/// `d` truncated to whole microseconds, the resolution of fair-share times.
fn whole_micros(d: Duration) -> Duration {
    Duration::from_micros(u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
}

/// Moves a task average by a tenth of the way to a new `exec_time`, in whole microseconds.
fn update_average(average: Duration, exec_time: Duration) -> Duration {
    let moved = if exec_time >= average {
        average + (exec_time - average) / TASK_AVERAGE_DIVISOR
    } else {
        average - (average - exec_time) / TASK_AVERAGE_DIVISOR
    };
    whole_micros(moved)
}

pub(crate) struct Machine {
    machine_id: MachineId,
    queues: HashMap<UserId, UserQueue>,
    last_decay_update: Instant,
    pool_vtime: VRunTime,
    /// The part of `pool_vtime` that is predictions for tasks still in the backend.
    pool_vtime_pending: i64,
    pool_queue_size: usize,
    /// Pool tasks (outside sessions) in the backend.
    pool_in_backend: u32,
    /// Tasks in the backend to correct the vruntime for when they finish.
    dispatches: HashMap<TaskId, Dispatch>,
    /// Bumped when the vruntimes reset (no session left open).
    vtime_epoch: u64,
    /// No pool task is handed to the backend: it drains for the exclusive session next in line.
    pool_blocked: bool,
    running_sessions: Vec<RunningSession>,
    config: MachineConfig,
    notifier: Arc<Notify>,
    backend: Arc<dyn Backend>,
    task_cancel_requests: Vec<TaskId>,
    session_cancel_requests: Vec<SessionId>,
    /// The active suspension, if any; new tasks and sessions are rejected while it is set.
    suspension: Option<Suspension>,
    /// Suspensions whose `cancel` policy the launcher has yet to apply to existing work, with
    /// the error to record on the failed tasks.
    suspend_cancel_requests: Vec<(SuspendCancel, String)>,
    /// Set while the machine is being reconfigured or removed; new tasks and sessions are
    /// rejected meanwhile.
    unavailable: bool,
}

/// A machine's configuration and state as reported by the API.
#[derive(Clone)]
pub struct MachineInfo {
    pub config: MachineConfig,
    pub suspension: Option<Suspension>,
}

impl Machine {
    pub fn new(machine_id: MachineId, config: MachineConfig, backend: Arc<dyn Backend>) -> Self {
        Machine {
            machine_id,
            queues: HashMap::new(),
            last_decay_update: Instant::now(),
            pool_vtime: Default::default(),
            pool_vtime_pending: 0,
            pool_queue_size: 0,
            pool_in_backend: 0,
            dispatches: HashMap::new(),
            vtime_epoch: 0,
            pool_blocked: false,
            running_sessions: Vec::new(),
            config,
            notifier: Arc::new(Notify::new()),
            backend,
            task_cancel_requests: Vec::new(),
            session_cancel_requests: Vec::new(),
            suspension: None,
            suspend_cancel_requests: Vec::new(),
            unavailable: false,
        }
    }

    pub fn current_session_share(&self) -> SessionShare {
        let mut s = SessionShare::new(0);
        for session in &self.running_sessions {
            s += session.share_type.share()
        }
        s
    }

    pub fn info(&self) -> MachineInfo {
        MachineInfo {
            config: self.config.clone(),
            suspension: self.suspension.clone(),
        }
    }

    /// Decays the usages for the time since the last decay, once it's at least `DECAY_STEP`:
    /// in between, every usage is equally undecayed, so their order is kept.
    pub fn decay_update(&mut self, now: Instant) {
        let diff = now.saturating_duration_since(self.last_decay_update);
        if diff < DECAY_STEP {
            return;
        }
        self.last_decay_update = now;
        let decay_factor = (-diff.as_secs_f64() / self.config.decay_half_time.as_secs_f64()).exp2();
        self.queues.retain(|_, qu| {
            qu.usage = qu.usage.decayed(decay_factor);
            // Same decay for the frozen usage, so it stays on the scale of `usage`: the freeze
            // keeps hiding the user's pool work for as long as their session waits.
            qu.session_frozen_usage = qu.session_frozen_usage.decayed(decay_factor);
            qu.is_active()
        })
    }

    pub(crate) fn set_unavailable(&mut self, unavailable: bool) {
        self.unavailable = unavailable;
    }

    /// Takes over the users' decayed usage and task averages from `old`, a previous incarnation of
    /// this machine, so a reconfiguration doesn't reset fair share. Queues and counts of tasks in
    /// the backend are not inherited: `Core::restore` rebuilds them.
    /// For each user's head waiting session, the pool usage its freeze hides (`usage − frozen`),
    /// to carry over a reconfiguration (see `restore_frozen_session_usages`).
    pub(crate) fn frozen_session_usages(&self) -> Vec<(UserId, SessionId, Usage)> {
        self.queues
            .iter()
            .filter_map(|(user_id, qu)| {
                qu.top_session().map(|session_id| {
                    let hidden = qu.usage.saturating_sub(qu.session_frozen_usage);
                    (*user_id, session_id, hidden)
                })
            })
            .collect()
    }

    /// Puts back freezes saved by `frozen_session_usages` on a previous incarnation of this
    /// machine, after `Core::restore` has queued the sessions again (which freezes the current
    /// usage). Only for users whose head session is still the same one: for a new head, the
    /// fresh freeze is right. The hidden pool usage is restored rather than the frozen value, so
    /// sessions charged by the restore itself (the ones open at the reconfiguration) still count.
    pub(crate) fn restore_frozen_session_usages(&mut self, saved: Vec<(UserId, SessionId, Usage)>) {
        for (user_id, session_id, hidden) in saved {
            if let Some(qu) = self.queues.get_mut(&user_id)
                && qu.top_session() == Some(session_id)
            {
                qu.session_frozen_usage = qu.usage.saturating_sub(hidden);
            }
        }
    }

    pub(crate) fn inherit_usage(&mut self, old: &mut Machine) {
        old.decay_update(Instant::now());
        self.last_decay_update = old.last_decay_update;
        for (user_id, old_qu) in &old.queues {
            let new_qu = self.queues.entry(*user_id).or_default();
            new_qu.usage = old_qu.usage;
            new_qu.average_usage = old_qu.average_usage;
        }
    }

    /// Moves the not yet processed cancel requests of `old`, a previous incarnation of this
    /// machine, to this one, so cancels accepted during a reconfiguration are not lost.
    pub(crate) fn inherit_cancel_requests(&mut self, old: &mut Machine) {
        self.task_cancel_requests
            .append(&mut old.task_cancel_requests);
        self.session_cancel_requests
            .append(&mut old.session_cancel_requests);
    }

    pub fn config(&self) -> &MachineConfig {
        &self.config
    }

    pub fn backend(&self) -> &Arc<dyn Backend> {
        &self.backend
    }

    pub fn suspension(&self) -> Option<&Suspension> {
        self.suspension.as_ref()
    }

    pub(crate) fn set_suspension(&mut self, suspension: Option<Suspension>) {
        self.suspension = suspension;
    }

    /// Fails with [`RunnerError::MachineSuspended`] if the machine is suspended, or with
    /// [`RunnerError::MachineUnavailable`] while it is being reconfigured or removed.
    pub fn check_not_suspended(&self) -> crate::Result<()> {
        if self.unavailable {
            return Err(RunnerError::MachineUnavailable(self.config.name.clone()));
        }
        match &self.suspension {
            Some(s) => Err(RunnerError::MachineSuspended {
                machine: self.config.name.clone(),
                message: s.message.clone(),
            }),
            None => Ok(()),
        }
    }

    pub(crate) fn get_running_session_mut(
        &mut self,
        session_id: SessionId,
    ) -> Option<&mut RunningSession> {
        self.running_sessions
            .iter_mut()
            .find(|s| s.session_id == session_id)
    }

    pub fn queue_task(&mut self, task: &Task) -> crate::Result<()> {
        let min_vtime = self.min_candidate_vtime();
        if min_vtime.is_none() {
            // Nobody competes for the machine and the backend holds no task of a candidate: start
            // everyone afresh, as when the last session closes. Otherwise a candidate returning
            // first would have no level to catch up to and could keep a vruntime from before the
            // others ran alone, turning its idle time into credit.
            self.reset_vtimes();
        }
        if let Some(s_id) = task.config().parent.session_id() {
            match self.get_running_session_mut(s_id) {
                Some(s) if s_id == s.session_id => {
                    // Catch-up: a session (re)joining the candidates starts from the lowest
                    // vruntime among them. Time it spent idle (or not open yet) is no credit to
                    // spend later; a lead it took is kept.
                    if !s.is_candidate()
                        && let Some(min_vtime) = min_vtime
                    {
                        s.vtime = s.vtime.max(min_vtime);
                    }
                    s.queue.push_back(task.id());
                }
                _ => return Err(RunnerError::NonRunningSession(s_id)),
            }
        } else {
            if !self.pool_is_candidate()
                && let Some(min_vtime) = min_vtime
            {
                self.pool_vtime = self.pool_vtime.max(min_vtime);
            }
            self.pool_queue_size += 1;
            self.queues
                .entry(task.config().user_id)
                .or_default()
                .task_queue
                .push_back(task.id());
        }
        Ok(())
    }

    pub fn queue_session(&mut self, session: &Session) -> crate::Result<()> {
        let uq = self.queues.entry(session.config.owner_id).or_default();
        if uq.session_queue.is_empty() {
            uq.session_frozen_usage = uq.usage;
        }
        uq.session_queue.push_back(session.id());
        Ok(())
    }

    pub fn wake_launcher(&self) {
        self.notifier.notify_one();
    }

    pub fn start_session(&mut self, now: Instant, session: &Session) {
        let alpha = self.config.session_alpha(session.config.share_type);
        self.running_sessions.push(RunningSession {
            session_id: session.id(),
            project_id: session.config.project_id,
            owner_id: session.config.owner_id,
            share_type: session.config.share_type,
            alpha,
            task_time: Duration::ZERO,
            fee: Duration::ZERO,
            vtime: VRunTime::default(),
            vtime_pending: 0,
            average_task_time: self
                .queues
                .get(&session.config.owner_id)
                .and_then(|qu| qu.average_usage)
                .unwrap_or(TASK_AVERAGE_PLACEHOLDER),
            opened_at: now,
            deadline: now + session.config.time_limit,
            exec_time: Duration::ZERO,
            queue: Default::default(),
            in_backend: 0,
        })
    }

    pub fn has_running_sessions(&self) -> bool {
        !self.running_sessions.is_empty()
    }

    /// The earliest deadline of the open sessions.
    pub fn next_session_deadline(&self) -> Option<Instant> {
        self.running_sessions.iter().map(|rs| rs.deadline).min()
    }

    pub(crate) fn running_sessions_mut(&mut self) -> impl Iterator<Item = &mut RunningSession> {
        self.running_sessions.iter_mut()
    }

    /// The pool's weight: the share of the machine not taken by sessions with work. The share
    /// of an idle session goes to the pool.
    fn pool_weight(&self) -> u16 {
        let mut active_share = SessionShare::new(0);
        for rs in self.running_sessions.iter().filter(|rs| rs.is_candidate()) {
            active_share += rs.share_type.share();
        }
        active_share.complement().per_mille()
    }

    /// The pool competes for the machine while it has work, queued or in the backend.
    fn pool_is_candidate(&self) -> bool {
        self.pool_queue_size > 0 || self.pool_in_backend > 0
    }

    /// The lowest settled vruntime among the candidates (sessions and the pool with work), if
    /// any. Settled: without the predictions for tasks still in the backend. A candidate
    /// catching up with a prediction would keep the error of it once the task finishes and the
    /// other's vruntime is corrected (e.g. a 10 s placeholder for a task taking 50 ms).
    fn min_candidate_vtime(&self) -> Option<VRunTime> {
        let pool = self
            .pool_is_candidate()
            .then_some(VRunTime(self.pool_vtime.0 - self.pool_vtime_pending));
        self.running_sessions
            .iter()
            .filter(|rs| rs.is_candidate())
            .map(|rs| VRunTime(rs.vtime.0 - rs.vtime_pending))
            .chain(pool)
            .min()
    }

    /// The next task to hand to the backend: of the open sessions with queued tasks and the
    /// pool, the one with the lowest vruntime goes (ties: the session first, then the lower
    /// session id). Within the pool, fair share picks the user.
    pub fn pick_task(&mut self) -> Option<TaskId> {
        // An exclusive session keeps the machine to itself while open, idle gaps included, and
        // while the backend drains before it opens (`pool_blocked`). A pool with weight 0 (the
        // sessions with work take the whole machine) isn't a candidate either.
        let pool_allowed = self.pool_queue_size > 0
            && self.pool_weight() > 0
            && !self.pool_blocked
            && !self
                .running_sessions
                .iter()
                .any(|rs| rs.share_type.is_exclusive());
        // Only a session with queued tasks has something to dispatch; one with work only in the
        // backend still counts in the pool's weight.
        let rs = self
            .running_sessions
            .iter_mut()
            .filter(|rs| !rs.queue.is_empty())
            .min_by_key(|rs| (rs.vtime, rs.session_id.as_u64()));
        if let Some(rs) = rs
            && (!pool_allowed || self.pool_vtime >= rs.vtime)
        {
            return rs.queue.pop_front();
        }
        if !pool_allowed {
            return None;
        }
        self.pool_queue_size -= 1;
        // Ordered by usage including the expected time of the tasks already in the backend, which
        // are charged only when they finish; ties go to the oldest task.
        let uq = self
            .queues
            .values_mut()
            .filter(|uq| !uq.task_queue.is_empty())
            .min_by_key(|uq| {
                (
                    uq.effective_usage(),
                    uq.task_queue.front().unwrap().as_u64(),
                )
            })
            .unwrap();
        uq.task_queue.pop_front()
    }

    /// The effective usage of the user whose pool task goes next, and that task, if any is
    /// queued.
    pub(crate) fn best_pool_usage(&self) -> Option<(Usage, TaskId)> {
        self.queues
            .values()
            .filter_map(|uq| {
                uq.task_queue
                    .front()
                    .map(|&task_id| (uq.effective_usage(), task_id))
            })
            .min_by_key(|&(usage, task_id)| (usage, task_id.as_u64()))
    }

    /// Stops (or resumes) handing pool tasks to the backend: set while it drains for an
    /// exclusive session that is next in line.
    pub(crate) fn set_pool_blocked(&mut self, blocked: bool) {
        self.pool_blocked = blocked;
    }

    /// Removes an open session from the machine and returns it, with its still queued tasks.
    /// With the last one gone, the vruntimes reset: the pool alone needs none, and debts
    /// shouldn't carry over to the next sessions.
    pub(crate) fn close_session(&mut self, session_id: SessionId) -> Option<RunningSession> {
        let pos = self
            .running_sessions
            .iter()
            .position(|rs| rs.session_id == session_id)?;
        let rs = self.running_sessions.swap_remove(pos);
        if self.running_sessions.is_empty() {
            self.reset_vtimes();
        }
        Some(rs)
    }

    /// Resets every vruntime to zero. Tasks dispatched before aren't corrected when they finish.
    fn reset_vtimes(&mut self) {
        self.pool_vtime = VRunTime::default();
        self.pool_vtime_pending = 0;
        for rs in &mut self.running_sessions {
            rs.vtime = VRunTime::default();
            rs.vtime_pending = 0;
        }
        self.vtime_epoch += 1;
    }

    pub fn is_running_session_id(&self, session_id: SessionId) -> bool {
        self.running_sessions
            .iter()
            .any(|rs| rs.session_id == session_id)
    }

    pub fn user_queues_mut(&mut self) -> impl Iterator<Item = &mut UserQueue> {
        self.queues.values_mut()
    }

    /// A read-only snapshot of the machine's scheduling state; decays nothing. Also returns the
    /// users missing from `user_map`, as indexes into `users`: their names are left empty.
    pub(crate) fn debug_state(
        &self,
        user_map: &UserMap,
    ) -> (DebugMachineState, Vec<(usize, UserId)>) {
        let mut unknown_users = Vec::new();
        let users = self
            .queues
            .iter()
            .enumerate()
            .map(|(index, (user_id, qu))| {
                let user = match user_map.find_user(*user_id) {
                    Some(user) => user.name.clone(),
                    None => {
                        unknown_users.push((index, *user_id));
                        String::new()
                    }
                };
                DebugUserState {
                    user,
                    usage_s: qu.usage.as_secs(),
                    average_task_time_s: qu.average_usage.map(|a| a.as_secs_f64()),
                    tasks_in_backend: qu.submitted_tasks,
                    effective_usage_s: qu.effective_usage().as_secs(),
                    queue: qu
                        .task_queue
                        .iter()
                        .map(|t| DebugQueueItem::Task { id: t.as_u64() })
                        .chain(
                            qu.session_queue
                                .iter()
                                .map(|s| DebugQueueItem::Session { id: s.as_u64() }),
                        )
                        .collect(),
                }
            })
            .collect();
        let mut running_sessions: Vec<_> = self.running_sessions.iter().collect();
        running_sessions.sort_by_key(|rs| (rs.opened_at, rs.session_id.as_u64()));
        let running_sessions = running_sessions
            .into_iter()
            .map(|rs| DebugRunningSession {
                id: rs.session_id.as_u64(),
                share: rs.share_type.into(),
                vtime_s: rs.vtime.as_secs(),
                vtime_pending_s: VRunTime(rs.vtime_pending).as_secs(),
                average_task_time_s: rs.average_task_time.as_secs_f64(),
                tasks_in_backend: rs.in_backend,
                queue: rs.queue.iter().map(|t| t.as_u64()).collect(),
            })
            .collect();
        let state = DebugMachineState {
            name: self.config.name.clone(),
            queue_size: self.config.queue_size,
            secs_since_decay: Instant::now()
                .saturating_duration_since(self.last_decay_update)
                .as_secs_f64(),
            suspended: self.suspension.is_some(),
            unavailable: self.unavailable,
            running_sessions,
            pool: DebugPoolState {
                weight: self.pool_weight(),
                vtime_s: self.pool_vtime.as_secs(),
                vtime_pending_s: VRunTime(self.pool_vtime_pending).as_secs(),
                tasks_in_backend: self.pool_in_backend,
                queued_tasks: self.pool_queue_size,
                blocked: self.pool_blocked,
            },
            users,
        };
        (state, unknown_users)
    }

    pub fn notifier(&self) -> &Arc<Notify> {
        &self.notifier
    }

    pub(crate) fn request_task_cancel(&mut self, task_id: TaskId) {
        self.task_cancel_requests.push(task_id);
    }

    pub(crate) fn request_session_cancel(&mut self, session_id: SessionId) {
        self.session_cancel_requests.push(session_id);
    }

    pub(crate) fn request_suspend_cancel(&mut self, cancel: SuspendCancel, error: String) {
        self.suspend_cancel_requests.push((cancel, error));
    }

    pub(crate) fn take_suspend_cancel_requests(&mut self) -> Vec<(SuspendCancel, String)> {
        std::mem::take(&mut self.suspend_cancel_requests)
    }

    /// Removes all queued tasks outside sessions; users' fair share state is kept.
    pub(crate) fn take_queued_tasks(&mut self) -> Vec<TaskId> {
        self.pool_queue_size = 0;
        self.queues
            .values_mut()
            .flat_map(|qu| qu.task_queue.drain(..))
            .collect()
    }

    pub(crate) fn take_queued_sessions(&mut self) -> Vec<SessionId> {
        self.queues
            .values_mut()
            .flat_map(|qu| qu.session_queue.drain(..))
            .collect()
    }

    pub(crate) fn take_task_cancel_requests(&mut self) -> Vec<TaskId> {
        std::mem::take(&mut self.task_cancel_requests)
    }

    pub(crate) fn take_session_cancel_requests(&mut self) -> Vec<SessionId> {
        std::mem::take(&mut self.session_cancel_requests)
    }

    /// Removes a task waiting in an open session's queue or in its user's queue.
    pub(crate) fn remove_queued_task(&mut self, task_id: TaskId, user_id: UserId) -> bool {
        for rs in &mut self.running_sessions {
            if let Some(pos) = rs.queue.iter().position(|t| *t == task_id) {
                rs.queue.remove(pos);
                return true;
            }
        }
        if let Some(qu) = self.queues.get_mut(&user_id)
            && let Some(pos) = qu.task_queue.iter().position(|t| *t == task_id)
        {
            qu.task_queue.remove(pos);
            self.pool_queue_size -= 1;
            return true;
        }
        false
    }

    pub(crate) fn remove_queued_session(&mut self, session_id: SessionId, user_id: UserId) -> bool {
        let Some(qu) = self.queues.get_mut(&user_id) else {
            return false;
        };
        let Some(pos) = qu.session_queue.iter().position(|s| *s == session_id) else {
            return false;
        };
        qu.session_queue.remove(pos);
        if pos == 0 {
            // The next session, if any, has just reached the head of the queue.
            qu.session_frozen_usage = qu.usage;
        }
        true
    }

    /// Charges the owner of a session `charge` of fair share usage. A session costs its owner
    /// `task_time + fee`: the time its tasks used plus the fee for the capacity it reserved
    /// but didn't use, charged continuously as it grows (see `checkpoint_sessions` and
    /// `record_finished_task_in_backend`). This goes to the usage only: the task average
    /// predicts the cost of individual tasks.
    ///
    /// The charge goes to the frozen usage as well: only the user's pool work is hidden from the
    /// order of their waiting session, their session charges count. With `usage = S + P`
    /// (session and pool charges), the frozen usage is `S + P_frozen`, so the session's rank
    /// `min(usage, frozen)` is `S + min(P, P_frozen)`.
    pub fn charge_session_owner(&mut self, owner_id: UserId, charge: Duration) {
        if charge.is_zero() {
            return;
        }
        let qu = self.queues.entry(owner_id).or_default();
        let charge = Usage::from_duration(charge);
        qu.usage += charge;
        qu.session_frozen_usage += charge;
    }

    /// Checkpoints every open session at `now`, charging their owners the growth of their fees.
    /// `running` holds, per session, the time its running tasks have run so far.
    pub(crate) fn checkpoint_sessions(
        &mut self,
        now: Instant,
        running: &HashMap<SessionId, Duration>,
    ) -> Vec<SessionBill> {
        self.decay_update(now);
        let mut bills = Vec::with_capacity(self.running_sessions.len());
        for i in 0..self.running_sessions.len() {
            let session_running = running
                .get(&self.running_sessions[i].session_id)
                .copied()
                .unwrap_or_default();
            let bill = self.running_sessions[i].checkpoint(now, session_running);
            let owner_id = self.running_sessions[i].owner_id;
            self.charge_session_owner(owner_id, bill.fee - bill.old_fee);
            bills.push(bill);
        }
        bills
    }

    /// Checkpoints session `s`, already removed from the machine because it's closing, at `now`,
    /// with its running tasks having run `running` so far. Its fee is final: the time of those
    /// tasks counts as used, and is billed to the project when they end.
    ///
    /// The owner's fair-share usage is charged that running time here, with the fee's growth:
    /// those tasks end after the session left the machine, so their ends charge nobody (see
    /// `record_finished_task_in_backend`).
    pub(crate) fn checkpoint_closing_session(
        &mut self,
        s: &mut RunningSession,
        now: Instant,
        running: Duration,
    ) -> SessionBill {
        self.decay_update(now);
        let bill = s.checkpoint(now, running);
        self.charge_session_owner(s.owner_id, bill.fee - bill.old_fee + running);
        bill
    }

    /// Records a task handed to the backend. Only tasks outside a session are under fair share;
    /// a session task counts towards its running session's work in the backend.
    ///
    /// The dispatching candidate's vruntime advances by the task's predicted length over its
    /// weight (the session's share, or the pool's weight); the task's actual length corrects it
    /// when it finishes. While no session is open, the pool's vruntime stays at 0.
    pub fn record_new_task_in_backend(&mut self, task_id: TaskId, config: &TaskConfig) {
        let epoch = self.vtime_epoch;
        if let Some(session_id) = config.parent.session_id() {
            // A session task restored from the DB has no running session: restore closes it.
            if let Some(rs) = self.get_running_session_mut(session_id) {
                rs.in_backend += 1;
                let weight = rs.share_type.share().per_mille();
                let increment = VRunTime::increment(rs.average_task_time, weight);
                rs.vtime.0 += increment;
                rs.vtime_pending += increment;
                self.dispatches.insert(
                    task_id,
                    Dispatch {
                        session_id: Some(session_id),
                        increment,
                        weight,
                        epoch,
                    },
                );
            }
            return;
        }
        let pool_weight = self.pool_weight();
        let has_sessions = self.has_running_sessions();
        let qu = self.queues.entry(config.user_id).or_default();
        let prediction = qu.average_usage.unwrap_or(TASK_AVERAGE_PLACEHOLDER);
        qu.submitted_tasks += 1;
        self.pool_in_backend += 1;
        if has_sessions && pool_weight > 0 {
            let increment = VRunTime::increment(prediction, pool_weight);
            self.pool_vtime.0 += increment;
            self.pool_vtime_pending += increment;
            self.dispatches.insert(
                task_id,
                Dispatch {
                    session_id: None,
                    increment,
                    weight: pool_weight,
                    epoch,
                },
            );
        }
    }

    /// Corrects the vruntime advanced at the task's dispatch by the task's actual length, with
    /// the weight at dispatch. Skipped if the session closed or the vruntimes reset since.
    fn correct_vtime(&mut self, task_id: TaskId, exec_time: Duration) {
        let Some(dispatch) = self.dispatches.remove(&task_id) else {
            return;
        };
        if dispatch.epoch != self.vtime_epoch {
            return;
        }
        let actual = VRunTime::increment(exec_time, dispatch.weight);
        let (vtime, pending) = match dispatch.session_id {
            Some(session_id) => match self.get_running_session_mut(session_id) {
                Some(rs) => (&mut rs.vtime, &mut rs.vtime_pending),
                None => return,
            },
            None => (&mut self.pool_vtime, &mut self.pool_vtime_pending),
        };
        vtime.0 += actual - dispatch.increment;
        *pending -= dispatch.increment;
    }

    /// Records a task leaving the backend. Only tasks outside a session are under fair share, so
    /// a session task changes neither the user's usage nor their task average; the session's own
    /// task average learns from it instead (it predicts the session's next tasks).
    ///
    /// A task of an open session adds its time to the session's task time, which may lower the
    /// session's fee; the returned bill says how. Its owner is charged the task's time plus the
    /// change of the fee, never negative. `running` is the time the session's other running
    /// tasks have run so far. The caller must have called `decay_update`.
    pub fn record_finished_task_in_backend(
        &mut self,
        task_id: TaskId,
        config: &TaskConfig,
        exec_time: Duration,
        running: Duration,
    ) -> Option<SessionBill> {
        self.correct_vtime(task_id, exec_time);
        if let Some(session_id) = config.parent.session_id() {
            // The session may be closed already (its remaining tasks are being cancelled); its
            // fee is final then.
            let rs = self.get_running_session_mut(session_id)?;
            debug_assert!(rs.in_backend > 0);
            rs.in_backend = rs.in_backend.saturating_sub(1);
            if exec_time.is_zero() {
                return None;
            }
            rs.average_task_time = update_average(rs.average_task_time, exec_time);
            let bill = rs.record_task_time(Instant::now(), exec_time, running);
            let owner_id = rs.owner_id;
            // `fee >= old_fee - exec_time`, so the charge is never negative.
            let charge = (exec_time + bill.fee).saturating_sub(bill.old_fee);
            self.charge_session_owner(owner_id, charge);
            return Some(bill);
        }
        debug_assert!(self.pool_in_backend > 0);
        self.pool_in_backend = self.pool_in_backend.saturating_sub(1);
        let qu = self.queues.get_mut(&config.user_id).unwrap();
        qu.submitted_tasks -= 1;
        if !exec_time.is_zero() {
            qu.average_usage = Some(
                qu.average_usage
                    .map_or(whole_micros(exec_time), |a| update_average(a, exec_time)),
            );
            qu.usage += Usage::from_duration(exec_time);
        }
        None
    }
}

#[derive(Default)]
pub(crate) struct MachineMap {
    machines: HashMap<MachineId, Machine>,
    machines_by_name: HashMap<String, MachineId>,
}

impl MachineMap {
    pub fn find_machine(&self, machine_id: MachineId) -> crate::Result<&Machine> {
        self.machines
            .get(&machine_id)
            .ok_or_else(|| RunnerError::InvalidMachineId(machine_id))
    }
    pub fn find_machine_mut(&mut self, machine_id: MachineId) -> crate::Result<&mut Machine> {
        self.machines
            .get_mut(&machine_id)
            .ok_or_else(|| RunnerError::InvalidMachineId(machine_id))
    }
    pub fn get_machine(&self, machine_id: MachineId) -> &Machine {
        self.machines.get(&machine_id).unwrap()
    }
    pub fn get_machine_mut(&mut self, machine_id: MachineId) -> &mut Machine {
        self.machines.get_mut(&machine_id).unwrap()
    }

    pub fn insert(&mut self, machine: Machine) {
        let machine_id = machine.machine_id;
        self.machines_by_name
            .insert(machine.config.name.clone(), machine_id);
        self.machines.insert(machine_id, machine);
    }

    pub fn remove(&mut self, machine_id: MachineId) -> Option<Machine> {
        let machine = self.machines.remove(&machine_id)?;
        self.machines_by_name.remove(&machine.config.name);
        Some(machine)
    }

    pub fn find_machine_by_name(&self, name: &str) -> crate::Result<MachineId> {
        self.machines_by_name
            .get(name)
            .copied()
            .ok_or_else(|| RunnerError::InvalidMachineName(name.to_string()))
    }

    pub fn iter(&self) -> impl Iterator<Item = &Machine> {
        self.machines.values()
    }

    /// Ids and names of all machines.
    pub fn names(&self) -> impl Iterator<Item = (MachineId, &str)> {
        self.machines_by_name
            .iter()
            .map(|(name, id)| (*id, name.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend_test::start_test_backend;
    use crate::config::MachineConfiguration;
    use crate::session::SessionConfig;
    use crate::task::{TaskKind, TaskParent};

    const HALF_TIME: Duration = Duration::from_secs(100);

    fn machine_with_half_time(decay_half_time: Duration) -> Machine {
        let (backend, _receiver) = start_test_backend();
        Machine::new(
            MachineId::try_from(1u32).unwrap(),
            MachineConfig {
                queue_size: 1,
                decay_half_time,
                max_clock_skew: Duration::ZERO,
                ..MachineConfiguration::new("m".to_string(), BackendConfig::Test).resolve()
            },
            backend,
        )
    }

    fn machine() -> Machine {
        machine_with_half_time(HALF_TIME)
    }

    fn user(id: u32) -> UserId {
        UserId::try_from(id).unwrap()
    }

    fn task_id(id: u64) -> TaskId {
        TaskId::try_from(id).unwrap()
    }

    fn session_id(id: u64) -> SessionId {
        SessionId::try_from(id).unwrap()
    }

    fn task_config(u: UserId, parent: TaskParent) -> TaskConfig {
        TaskConfig {
            machine_id: MachineId::try_from(1u32).unwrap(),
            parent,
            user_id: u,
            kind: TaskKind::default(),
            payload: Bytes::new(),
            time_limit: Duration::from_secs(1),
            notifier: None,
        }
    }

    fn project_task(u: UserId) -> TaskConfig {
        task_config(u, TaskParent::Project(ProjectId::try_from(1u32).unwrap()))
    }

    fn session_task(u: UserId) -> TaskConfig {
        task_in_session(u, 1)
    }

    fn task_in_session(u: UserId, session: u64) -> TaskConfig {
        task_config(
            u,
            TaskParent::Session {
                session_id: session_id(session),
                project_id: ProjectId::try_from(1u32).unwrap(),
            },
        )
    }

    /// Queues task `id` of user `u` outside a session.
    fn enqueue_task(m: &mut Machine, u: UserId, id: u64) {
        m.queue_task(&Task::new(task_id(id), Timestamp::now(), project_task(u)))
            .unwrap();
    }

    /// Queues task `id` of user `u` in open session `session`.
    fn enqueue_session_task(m: &mut Machine, u: UserId, session: u64, id: u64) {
        m.queue_task(&Task::new(
            task_id(id),
            Timestamp::now(),
            task_in_session(u, session),
        ))
        .unwrap();
    }

    fn new_session(id: u64, owner: UserId, share_type: SessionShareType) -> Session {
        Session::new(
            session_id(id),
            Timestamp::now(),
            SessionConfig {
                machine_id: MachineId::try_from(1u32).unwrap(),
                project_id: ProjectId::try_from(1u32).unwrap(),
                owner_id: owner,
                share_type,
                time_limit: Duration::from_secs(60),
                notifier: None,
            },
        )
    }

    /// Queues exclusive session `id` of user `owner` to wait for the machine.
    fn enqueue_session(m: &mut Machine, owner: UserId, id: u64) {
        m.queue_session(&new_session(id, owner, SessionShareType::Exclusive))
            .unwrap();
    }

    /// Opens session `id` of user `owner` with `share` thousandths of the machine.
    fn open_shared(m: &mut Machine, owner: UserId, id: u64, share: u16) {
        let share_type = SessionShareType::Shared(SessionShare::new(share));
        m.start_session(Instant::now(), &new_session(id, owner, share_type));
    }

    fn open_exclusive(m: &mut Machine, owner: UserId, id: u64) {
        m.start_session(
            Instant::now(),
            &new_session(id, owner, SessionShareType::Exclusive),
        );
    }

    fn running(m: &mut Machine, id: u64) -> &mut RunningSession {
        m.get_running_session_mut(session_id(id)).unwrap()
    }

    /// Hands a task outside a session to the backend.
    fn submit(m: &mut Machine, u: UserId) {
        m.record_new_task_in_backend(TaskId::default(), &project_task(u));
    }

    /// Finishes a task outside a session that is in the backend.
    fn finish(m: &mut Machine, u: UserId, seconds: f64) {
        m.record_finished_task_in_backend(
            TaskId::default(),
            &project_task(u),
            Duration::from_secs_f64(seconds),
            Duration::ZERO,
        );
    }

    /// Runs a whole task outside a session, charging `seconds` to the user.
    fn charge(m: &mut Machine, u: UserId, seconds: f64) {
        submit(m, u);
        finish(m, u, seconds);
    }

    fn usage(m: &Machine, u: UserId) -> f64 {
        m.queues[&u].usage.as_secs()
    }

    fn in_backend(m: &Machine, u: UserId) -> u32 {
        m.queues[&u].submitted_tasks
    }

    fn average(m: &Machine, u: UserId) -> Option<f64> {
        m.queues[&u].average_usage.map(|a| a.as_secs_f64())
    }

    fn effective(m: &Machine, u: UserId) -> f64 {
        m.queues[&u].effective_usage().as_secs()
    }

    fn effective_session(m: &Machine, u: UserId) -> f64 {
        m.queues[&u].effective_session_usage().as_secs()
    }

    fn pick(m: &mut Machine) -> Option<u64> {
        m.pick_task().map(|t| t.as_u64())
    }

    #[track_caller]
    /// Equal up to the whole microsecond a decay step may round down by.
    fn assert_close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 2e-6,
            "{actual} is not close to {expected}"
        );
    }

    // Decay

    #[test]
    fn decay_halves_usage_after_half_time() {
        let mut m = machine();
        charge(&mut m, user(1), 8.0);
        m.decay_update(m.last_decay_update + HALF_TIME);
        assert_close(usage(&m, user(1)), 4.0);
    }

    #[test]
    fn decay_follows_elapsed_half_times() {
        for (half_times, expected) in [(0.5, 8.0 / 2f64.sqrt()), (2.0, 2.0), (3.0, 1.0)] {
            let mut m = machine();
            charge(&mut m, user(1), 8.0);
            m.decay_update(m.last_decay_update + HALF_TIME.mul_f64(half_times));
            assert_close(usage(&m, user(1)), expected);
        }
    }

    #[test]
    fn decay_steps_compose() {
        let mut m = machine();
        charge(&mut m, user(1), 8.0);
        for _ in 0..4 {
            m.decay_update(m.last_decay_update + HALF_TIME / 2);
        }
        assert_close(usage(&m, user(1)), 2.0);
    }

    #[test]
    fn decay_uses_configured_half_time() {
        for (half_time, expected) in [
            (Duration::from_millis(1), 0.0),
            (Duration::from_secs(10), 4.0),
            (Duration::from_secs(5), 2.0),
            (Duration::from_secs(5400), 8.0 * (-10.0f64 / 5400.0).exp2()),
        ] {
            let mut m = machine_with_half_time(half_time);
            enqueue_task(&mut m, user(1), 1);
            charge(&mut m, user(1), 8.0);
            m.decay_update(m.last_decay_update + Duration::from_secs(10));
            assert_close(usage(&m, user(1)), expected);
        }
    }

    #[test]
    fn decay_applies_to_all_users() {
        let mut m = machine();
        charge(&mut m, user(1), 8.0);
        charge(&mut m, user(2), 2.0);
        m.decay_update(m.last_decay_update + HALF_TIME);
        assert_close(usage(&m, user(1)), 4.0);
        assert_close(usage(&m, user(2)), 1.0);
    }

    #[test]
    fn decay_keeps_order_of_users() {
        let mut m = machine();
        charge(&mut m, user(1), 8.0);
        charge(&mut m, user(2), 2.0);
        enqueue_task(&mut m, user(1), 1);
        enqueue_task(&mut m, user(2), 2);
        m.decay_update(m.last_decay_update + HALF_TIME * 5);
        assert_eq!(pick(&mut m), Some(2));
    }

    #[test]
    fn decay_ignores_tiny_time_steps() {
        let mut m = machine();
        charge(&mut m, user(1), 8.0);
        let before = m.last_decay_update;
        m.decay_update(before + Duration::from_micros(1));
        assert_eq!(m.last_decay_update, before);
        assert_eq!(usage(&m, user(1)), 8.0);
    }

    #[test]
    fn decay_does_not_lose_time_of_ignored_steps() {
        let mut m = machine();
        charge(&mut m, user(1), 8.0);
        let start = m.last_decay_update;
        m.decay_update(start + Duration::from_micros(1));
        m.decay_update(start + HALF_TIME);
        assert_close(usage(&m, user(1)), 4.0);
    }

    #[test]
    fn decay_moves_last_update() {
        let mut m = machine();
        let now = m.last_decay_update + HALF_TIME;
        m.decay_update(now);
        assert_eq!(m.last_decay_update, now);
    }

    #[test]
    fn decay_leaves_tasks_in_backend_and_average_alone() {
        let mut m = machine();
        charge(&mut m, user(1), 8.0);
        submit(&mut m, user(1));
        m.decay_update(m.last_decay_update + HALF_TIME * 10);
        assert_eq!(in_backend(&m, user(1)), 1);
        assert_eq!(average(&m, user(1)), Some(8.0));
    }

    #[test]
    fn decay_survives_very_long_idle_time() {
        let mut m = machine_with_half_time(Duration::from_millis(1));
        enqueue_task(&mut m, user(1), 1);
        charge(&mut m, user(1), 1e12);
        // 2^-(10^10): the factor underflows to zero rather than panicking.
        m.decay_update(m.last_decay_update + Duration::from_secs(10_000_000));
        assert_eq!(usage(&m, user(1)), 0.0);
    }

    #[test]
    fn decay_waits_for_a_whole_step() {
        let mut m = machine();
        charge(&mut m, user(1), 8.0);
        let start = m.last_decay_update;
        m.decay_update(start + DECAY_STEP / 2);
        assert_eq!(usage(&m, user(1)), 8.0);
        assert_eq!(m.last_decay_update, start);
        // The next step decays for the whole time since the last one.
        m.decay_update(start + HALF_TIME);
        assert_close(usage(&m, user(1)), 4.0);
        assert_eq!(m.last_decay_update, start + HALF_TIME);
    }

    #[test]
    fn decayed_usage_always_decreases_to_zero() {
        assert_eq!(Usage(1).decayed(0.999_999), Usage(0));
        assert_eq!(Usage(1_000_000).decayed(1.0 - 1e-12), Usage(999_999));
        assert_eq!(Usage(8_000_000).decayed(0.5), Usage(4_000_000));
    }

    #[test]
    fn decay_handles_largest_half_time() {
        let mut m = machine_with_half_time(Duration::from_millis(u64::MAX));
        charge(&mut m, user(1), 8.0);
        m.decay_update(m.last_decay_update + HALF_TIME);
        assert_close(usage(&m, user(1)), 8.0);
    }

    #[test]
    fn decay_drops_idle_user_with_no_usage_left() {
        let mut m = machine();
        charge(&mut m, user(1), 0.001);
        m.decay_update(m.last_decay_update + HALF_TIME * 10);
        assert!(!m.queues.contains_key(&user(1)));
    }

    #[test]
    fn decay_keeps_idle_user_with_usage_left() {
        let mut m = machine();
        charge(&mut m, user(1), 100.0);
        m.decay_update(m.last_decay_update + HALF_TIME);
        assert!(m.queues.contains_key(&user(1)));
    }

    #[test]
    fn decay_keeps_user_with_queued_items() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        m.decay_update(m.last_decay_update + HALF_TIME * 100);
        assert_eq!(pick(&mut m), Some(1));
    }

    #[test]
    fn decay_keeps_user_with_running_task() {
        let mut m = machine();
        submit(&mut m, user(1));
        m.decay_update(m.last_decay_update + HALF_TIME * 100);
        assert!(m.queues.contains_key(&user(1)));
    }

    #[test]
    fn decay_drops_user_after_last_task_left_backend() {
        let mut m = machine();
        submit(&mut m, user(1));
        finish(&mut m, user(1), 0.0);
        m.decay_update(m.last_decay_update + HALF_TIME);
        assert!(!m.queues.contains_key(&user(1)));
    }

    // Picking the next pool task

    #[test]
    fn pick_from_empty_machine_returns_nothing() {
        assert!(pick(&mut machine()).is_none());
    }

    #[test]
    fn pick_prefers_lowest_usage() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        charge(&mut m, user(2), 3.0);
        charge(&mut m, user(3), 4.0);
        enqueue_task(&mut m, user(1), 1);
        enqueue_task(&mut m, user(2), 2);
        enqueue_task(&mut m, user(3), 3);
        assert_eq!(pick(&mut m), Some(2));
        assert_eq!(pick(&mut m), Some(3));
        assert_eq!(pick(&mut m), Some(1));
        assert_eq!(pick(&mut m), None);
    }

    #[test]
    fn pick_counts_tasks_in_backend_like_usage() {
        let mut m = machine();
        charge(
            &mut m,
            user(1),
            TASK_AVERAGE_PLACEHOLDER.as_secs_f64() - 1.0,
        );
        submit(&mut m, user(2));
        enqueue_task(&mut m, user(1), 2);
        enqueue_task(&mut m, user(2), 1);
        assert_eq!(pick(&mut m), Some(2));
    }

    #[test]
    fn pick_adds_usage_and_tasks_in_backend_of_a_user() {
        let mut m = machine();
        charge(&mut m, user(1), 3.0);
        submit(&mut m, user(1));
        charge(&mut m, user(2), 5.0);
        enqueue_task(&mut m, user(1), 1);
        enqueue_task(&mut m, user(2), 2);
        assert_eq!(pick(&mut m), Some(2));
    }

    #[test]
    fn pick_resolves_equal_usage_by_oldest_task() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 2);
        enqueue_task(&mut m, user(2), 1);
        assert_eq!(pick(&mut m), Some(1));
        assert_eq!(pick(&mut m), Some(2));
    }

    #[test]
    fn pick_keeps_queue_order_of_a_user() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 3);
        enqueue_task(&mut m, user(1), 1);
        assert_eq!(pick(&mut m), Some(3));
        assert_eq!(pick(&mut m), Some(1));
    }

    #[test]
    fn pick_skips_users_with_empty_queue() {
        let mut m = machine();
        // Lowest usage, but nothing queued.
        charge(&mut m, user(1), 0.5);
        charge(&mut m, user(2), 5.0);
        enqueue_task(&mut m, user(2), 1);
        assert_eq!(pick(&mut m), Some(1));
    }

    #[test]
    fn pick_ignores_waiting_sessions() {
        let mut m = machine();
        enqueue_session(&mut m, user(1), 1);
        assert_eq!(pick(&mut m), None);
        enqueue_task(&mut m, user(2), 1);
        assert_eq!(pick(&mut m), Some(1));
        assert_eq!(m.queues[&user(1)].top_session(), Some(session_id(1)));
    }

    #[test]
    fn pick_does_not_change_fair_share_state() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        submit(&mut m, user(1));
        enqueue_task(&mut m, user(1), 1);
        pick(&mut m);
        assert_eq!(usage(&m, user(1)), 5.0);
        assert_eq!(in_backend(&m, user(1)), 1);
        assert_eq!(average(&m, user(1)), Some(5.0));
    }

    #[test]
    fn best_pool_usage_is_the_next_pick() {
        let mut m = machine();
        assert!(m.best_pool_usage().is_none());
        charge(&mut m, user(1), 5.0);
        charge(&mut m, user(2), 3.0);
        enqueue_task(&mut m, user(1), 1);
        enqueue_task(&mut m, user(2), 2);
        let (usage, task) = m.best_pool_usage().unwrap();
        assert_eq!((usage.as_secs(), task.as_u64()), (3.0, 2));
        assert_eq!(pick(&mut m), Some(2));
    }

    #[test]
    fn blocked_pool_sends_nothing() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        m.set_pool_blocked(true);
        assert_eq!(pick(&mut m), None);
        m.set_pool_blocked(false);
        assert_eq!(pick(&mut m), Some(1));
    }

    #[test]
    fn open_exclusive_session_blocks_pool_even_when_idle() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        open_exclusive(&mut m, user(2), 1);
        assert_eq!(pick(&mut m), None);
        enqueue_session_task(&mut m, user(2), 1, 2);
        assert_eq!(pick(&mut m), Some(2));
        assert_eq!(pick(&mut m), None);
        m.close_session(session_id(1));
        assert_eq!(pick(&mut m), Some(1));
    }

    // Order of waiting sessions: the owner's usage frozen when the session got to the head of
    // their queue hides their pool work, but not their session charges

    #[test]
    fn session_rank_is_usage_when_queued() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        enqueue_session(&mut m, user(1), 1);
        assert_eq!(effective_session(&m, user(1)), 5.0);
    }

    #[test]
    fn session_rank_ignores_later_pool_usage() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        enqueue_session(&mut m, user(1), 1);
        charge(&mut m, user(1), 3.0);
        assert_eq!(effective_session(&m, user(1)), 5.0);
    }

    #[test]
    fn session_rank_ignores_pool_tasks_in_backend() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        enqueue_session(&mut m, user(1), 1);
        submit(&mut m, user(1));
        submit(&mut m, user(1));
        assert_eq!(effective_session(&m, user(1)), 5.0);
    }

    #[test]
    fn session_rank_counts_session_charges() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        enqueue_session(&mut m, user(1), 1);
        charge(&mut m, user(1), 3.0);
        m.charge_session_owner(user(1), Duration::from_secs(10));
        assert_eq!(effective_session(&m, user(1)), 15.0);
        assert_eq!(usage(&m, user(1)), 18.0);
    }

    #[test]
    fn frozen_usage_decays_with_usage() {
        let mut m = machine();
        charge(&mut m, user(1), 8.0);
        enqueue_session(&mut m, user(1), 1);
        m.decay_update(m.last_decay_update + HALF_TIME);
        // Usage 4, frozen 4: pool work after the decay is still hidden.
        charge(&mut m, user(1), 3.0);
        assert_close(effective_session(&m, user(1)), 4.0);
    }

    #[test]
    fn next_session_freezes_when_head_is_popped() {
        let mut m = machine();
        enqueue_session(&mut m, user(1), 1);
        enqueue_session(&mut m, user(1), 2);
        charge(&mut m, user(1), 3.0);
        assert_eq!(effective_session(&m, user(1)), 0.0);
        assert_eq!(
            m.queues.get_mut(&user(1)).unwrap().pop_session(),
            Some(session_id(1))
        );
        assert_eq!(effective_session(&m, user(1)), 3.0);
    }

    #[test]
    fn next_session_freezes_when_head_is_removed() {
        let mut m = machine();
        enqueue_session(&mut m, user(1), 1);
        enqueue_session(&mut m, user(1), 2);
        charge(&mut m, user(1), 3.0);
        assert!(m.remove_queued_session(session_id(2), user(1)));
        assert_eq!(effective_session(&m, user(1)), 0.0);
        enqueue_session(&mut m, user(1), 2);
        assert!(m.remove_queued_session(session_id(1), user(1)));
        assert_eq!(effective_session(&m, user(1)), 3.0);
    }

    // Tasks in the backend and usage

    #[test]
    fn new_task_creates_user() {
        let mut m = machine();
        submit(&mut m, user(1));
        assert_eq!(in_backend(&m, user(1)), 1);
        assert_eq!(usage(&m, user(1)), 0.0);
        assert_eq!(average(&m, user(1)), None);
    }

    #[test]
    fn tasks_in_backend_add_up() {
        let mut m = machine();
        submit(&mut m, user(1));
        submit(&mut m, user(1));
        assert_eq!(in_backend(&m, user(1)), 2);
    }

    #[test]
    fn finished_task_leaves_backend_and_charges_time() {
        let mut m = machine();
        submit(&mut m, user(1));
        submit(&mut m, user(1));
        finish(&mut m, user(1), 2.0);
        assert_eq!(in_backend(&m, user(1)), 1);
        assert_eq!(usage(&m, user(1)), 2.0);
    }

    #[test]
    fn finished_tasks_add_to_earlier_usage() {
        let mut m = machine();
        charge(&mut m, user(1), 2.0);
        charge(&mut m, user(1), 3.0);
        assert_eq!(usage(&m, user(1)), 5.0);
    }

    #[test]
    fn users_do_not_affect_each_other() {
        let mut m = machine();
        submit(&mut m, user(1));
        charge(&mut m, user(2), 1.0);
        assert_eq!(in_backend(&m, user(1)), 1);
        assert_eq!(usage(&m, user(1)), 0.0);
        assert_eq!(average(&m, user(1)), None);
    }

    // Task average

    #[test]
    fn first_finished_task_sets_average() {
        let mut m = machine();
        charge(&mut m, user(1), 10.0);
        assert_eq!(average(&m, user(1)), Some(10.0));
    }

    #[test]
    fn later_finished_tasks_blend_into_average() {
        let mut m = machine();
        charge(&mut m, user(1), 10.0);
        charge(&mut m, user(1), 20.0);
        // A tenth of the way from 10 s to 20 s.
        assert_eq!(average(&m, user(1)), Some(11.0));
    }

    #[test]
    fn task_without_exec_time_changes_neither_average_nor_usage() {
        let mut m = machine();
        charge(&mut m, user(1), 0.0);
        assert_eq!(average(&m, user(1)), None);
        charge(&mut m, user(1), 10.0);
        charge(&mut m, user(1), 0.0);
        assert_eq!(average(&m, user(1)), Some(10.0));
        assert_eq!(usage(&m, user(1)), 10.0);
        assert_eq!(in_backend(&m, user(1)), 0);
    }

    // Effective usage

    #[test]
    fn effective_usage_of_idle_user_is_usage() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        assert_eq!(effective(&m, user(1)), 5.0);
    }

    #[test]
    fn effective_usage_prices_tasks_with_placeholder_before_any_average() {
        let mut m = machine();
        submit(&mut m, user(1));
        submit(&mut m, user(1));
        assert_eq!(
            effective(&m, user(1)),
            2.0 * TASK_AVERAGE_PLACEHOLDER.as_secs_f64()
        );
    }

    #[test]
    fn effective_usage_prices_tasks_with_average() {
        let mut m = machine();
        charge(&mut m, user(1), 3.0);
        submit(&mut m, user(1));
        submit(&mut m, user(1));
        assert_eq!(effective(&m, user(1)), 3.0 + 2.0 * 3.0);
    }

    // Sessions

    #[test]
    fn session_task_does_not_create_user() {
        let mut m = machine();
        m.record_new_task_in_backend(TaskId::default(), &session_task(user(1)));
        m.record_finished_task_in_backend(
            TaskId::default(),
            &session_task(user(1)),
            Duration::from_secs(2),
            Duration::ZERO,
        );
        assert!(!m.queues.contains_key(&user(1)));
    }

    #[test]
    fn session_task_leaves_fair_share_state_alone() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        submit(&mut m, user(1));
        m.record_new_task_in_backend(TaskId::default(), &session_task(user(1)));
        assert_eq!(in_backend(&m, user(1)), 1);
        m.record_finished_task_in_backend(
            TaskId::default(),
            &session_task(user(1)),
            Duration::from_secs(2),
            Duration::ZERO,
        );
        assert_eq!(in_backend(&m, user(1)), 1);
        assert_eq!(usage(&m, user(1)), 5.0);
        assert_eq!(average(&m, user(1)), Some(5.0));
    }

    #[test]
    fn session_charge_goes_to_usage_but_not_average() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        m.charge_session_owner(user(1), Duration::from_secs(100));
        assert_eq!(usage(&m, user(1)), 105.0);
        assert_eq!(average(&m, user(1)), Some(5.0));
        assert_eq!(in_backend(&m, user(1)), 0);
    }

    #[test]
    fn session_charge_of_unknown_user_creates_entry() {
        let mut m = machine();
        m.charge_session_owner(user(1), Duration::from_secs(2));
        assert_eq!(usage(&m, user(1)), 2.0);
        assert_eq!(average(&m, user(1)), None);
    }

    // Removing queued items

    #[test]
    fn take_queued_tasks_and_sessions() {
        let mut m = machine();
        enqueue_session(&mut m, user(1), 5);
        enqueue_task(&mut m, user(1), 4);
        enqueue_task(&mut m, user(2), 1);
        enqueue_session(&mut m, user(2), 2);
        enqueue_task(&mut m, user(3), 3);
        let mut tasks: Vec<_> = m.take_queued_tasks().iter().map(|t| t.as_u64()).collect();
        tasks.sort();
        assert_eq!(tasks, [1, 3, 4]);
        let mut sessions: Vec<_> = m
            .take_queued_sessions()
            .iter()
            .map(|s| s.as_u64())
            .collect();
        sessions.sort();
        assert_eq!(sessions, [2, 5]);
    }

    #[test]
    fn take_queued_tasks_leaves_queues_empty() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        assert_eq!(m.take_queued_tasks().len(), 1);
        assert!(m.take_queued_tasks().is_empty());
        assert!(pick(&mut m).is_none());
        // The pool's count of queued tasks starts over.
        enqueue_task(&mut m, user(1), 2);
        assert_eq!(pick(&mut m), Some(2));
    }

    #[test]
    fn take_queued_tasks_keeps_fair_share_state() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        submit(&mut m, user(1));
        enqueue_task(&mut m, user(1), 1);
        m.take_queued_tasks();
        assert_eq!(usage(&m, user(1)), 5.0);
        assert_eq!(in_backend(&m, user(1)), 1);
    }

    #[test]
    fn take_queued_tasks_keeps_users_without_items() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        assert!(m.take_queued_tasks().is_empty());
        assert_eq!(usage(&m, user(1)), 5.0);
    }

    #[test]
    fn removing_queued_items_keeps_fair_share_state() {
        let mut m = machine();
        charge(&mut m, user(1), 5.0);
        enqueue_task(&mut m, user(1), 1);
        enqueue_session(&mut m, user(1), 1);
        assert!(m.remove_queued_task(task_id(1), user(1)));
        assert!(m.remove_queued_session(session_id(1), user(1)));
        assert_eq!(usage(&m, user(1)), 5.0);
        assert!(pick(&mut m).is_none());
        assert!(m.queues[&user(1)].top_session().is_none());
    }

    #[test]
    fn removing_unknown_queued_items_finds_nothing() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        assert!(!m.remove_queued_task(task_id(2), user(1)));
        assert!(!m.remove_queued_task(task_id(1), user(2)));
        assert!(!m.remove_queued_session(session_id(1), user(1)));
        assert_eq!(pick(&mut m), Some(1));
    }

    #[test]
    fn removing_task_of_open_session() {
        let mut m = machine();
        open_shared(&mut m, user(1), 1, 500);
        enqueue_session_task(&mut m, user(1), 1, 1);
        assert!(m.remove_queued_task(task_id(1), user(1)));
        assert!(running(&mut m, 1).queue.is_empty());
    }

    // Reconfiguration

    #[test]
    fn inherit_usage_takes_over_usage() {
        let mut old = machine();
        charge(&mut old, user(1), 5.0);
        charge(&mut old, user(2), 3.0);
        let mut new = machine();
        new.inherit_usage(&mut old);
        assert!((usage(&new, user(1)) - 5.0).abs() < 0.01);
        assert!((usage(&new, user(2)) - 3.0).abs() < 0.01);
    }

    #[test]
    fn inherit_usage_decays_with_old_half_time_first() {
        let mut old = machine_with_half_time(Duration::from_secs(10));
        charge(&mut old, user(1), 8.0);
        old.last_decay_update = Instant::now() - Duration::from_secs(10);
        let mut new = machine_with_half_time(Duration::from_secs(1000));
        new.inherit_usage(&mut old);
        assert!((usage(&new, user(1)) - 4.0).abs() < 0.01);
        assert_eq!(new.last_decay_update, old.last_decay_update);
    }

    #[test]
    fn inherit_usage_then_decays_with_new_half_time() {
        let mut old = machine_with_half_time(Duration::from_secs(1000));
        charge(&mut old, user(1), 8.0);
        let mut new = machine_with_half_time(Duration::from_secs(1));
        new.inherit_usage(&mut old);
        let before = usage(&new, user(1));
        new.decay_update(new.last_decay_update + Duration::from_secs(1));
        assert_close(usage(&new, user(1)), before / 2.0);
    }

    #[test]
    fn inherit_usage_takes_over_task_average() {
        let mut old = machine();
        charge(&mut old, user(1), 5.0);
        let mut new = machine();
        new.inherit_usage(&mut old);
        assert_eq!(average(&new, user(1)), Some(5.0));
    }

    #[test]
    fn inherit_usage_skips_tasks_in_backend_and_queues() {
        let mut old = machine();
        charge(&mut old, user(1), 5.0);
        submit(&mut old, user(1));
        enqueue_task(&mut old, user(1), 1);
        let mut new = machine();
        new.inherit_usage(&mut old);
        assert_eq!(in_backend(&new, user(1)), 0);
        assert!(pick(&mut new).is_none());
    }

    #[test]
    fn inherit_usage_keeps_what_restore_rebuilds_afterwards() {
        let mut old = machine();
        charge(&mut old, user(1), 5.0);
        let mut new = machine();
        new.inherit_usage(&mut old);
        submit(&mut new, user(1));
        enqueue_task(&mut new, user(1), 1);
        assert!((usage(&new, user(1)) - 5.0).abs() < 0.01);
        assert_eq!(in_backend(&new, user(1)), 1);
        assert_eq!(pick(&mut new), Some(1));
    }

    #[test]
    fn inherit_usage_does_not_create_users_with_nothing_left() {
        let mut old = machine_with_half_time(Duration::from_secs(1));
        charge(&mut old, user(1), 0.001);
        old.last_decay_update = Instant::now() - Duration::from_secs(100);
        let mut new = machine();
        new.inherit_usage(&mut old);
        assert!(!new.queues.contains_key(&user(1)));
    }

    /// A reconfiguration as `restart_machine` does it: inherit, `Core::restore` queues the
    /// session again, then the freeze is put back.
    fn reconfigure(old: &mut Machine, restore: impl FnOnce(&mut Machine)) -> Machine {
        let mut new = machine();
        new.inherit_usage(old);
        let saved = old.frozen_session_usages();
        restore(&mut new);
        new.restore_frozen_session_usages(saved);
        new
    }

    #[test]
    fn reconfiguration_keeps_freeze_of_waiting_session() {
        let mut old = machine();
        charge(&mut old, user(1), 5.0);
        enqueue_session(&mut old, user(1), 1);
        charge(&mut old, user(1), 3.0);
        let new = reconfigure(&mut old, |m| enqueue_session(m, user(1), 1));
        assert!((effective_session(&new, user(1)) - 5.0).abs() < 0.01);
    }

    #[test]
    fn reconfiguration_keeps_charges_of_sessions_closed_by_restore() {
        let mut old = machine();
        charge(&mut old, user(1), 5.0);
        enqueue_session(&mut old, user(1), 1);
        charge(&mut old, user(1), 3.0);
        let new = reconfigure(&mut old, |m| {
            enqueue_session(m, user(1), 1);
            m.charge_session_owner(user(1), Duration::from_secs(2));
        });
        assert!((effective_session(&new, user(1)) - 7.0).abs() < 0.01);
    }

    #[test]
    fn reconfiguration_freezes_anew_for_new_head() {
        let mut old = machine();
        charge(&mut old, user(1), 5.0);
        enqueue_session(&mut old, user(1), 1);
        charge(&mut old, user(1), 3.0);
        // Session 1 was cancelled meanwhile; session 2 reaches the head at the restore.
        let new = reconfigure(&mut old, |m| enqueue_session(m, user(1), 2));
        assert!((effective_session(&new, user(1)) - 8.0).abs() < 0.01);
    }

    // Open sessions and the pool share the backend by vruntime

    /// Hands `n` tasks to the backend one by one, each finishing after `seconds` before the
    /// next is picked, and returns the picked task ids.
    fn run_tasks(
        m: &mut Machine,
        configs: &HashMap<u64, TaskConfig>,
        n: usize,
        seconds: f64,
    ) -> Vec<u64> {
        let mut picked = Vec::new();
        for _ in 0..n {
            let Some(id) = pick(m) else { break };
            let config = &configs[&id];
            m.record_new_task_in_backend(task_id(id), config);
            m.record_finished_task_in_backend(
                task_id(id),
                config,
                Duration::from_secs_f64(seconds),
                Duration::ZERO,
            );
            picked.push(id);
        }
        picked
    }

    /// Queues `count` tasks of user `u` from id `first`, in the pool or in a session.
    fn enqueue_many(
        m: &mut Machine,
        configs: &mut HashMap<u64, TaskConfig>,
        u: UserId,
        session: Option<u64>,
        first: u64,
        count: u64,
    ) {
        for id in first..first + count {
            match session {
                Some(s) => {
                    enqueue_session_task(m, u, s, id);
                    configs.insert(id, task_in_session(u, s));
                }
                None => {
                    enqueue_task(m, u, id);
                    configs.insert(id, project_task(u));
                }
            }
        }
    }

    #[test]
    fn shared_session_and_pool_split_backend_by_share() {
        let mut m = machine();
        let mut configs = HashMap::new();
        // Both predict 1s tasks: the pool from the user's average, the session from its owner's.
        charge(&mut m, user(1), 1.0);
        charge(&mut m, user(2), 1.0);
        enqueue_many(&mut m, &mut configs, user(1), None, 1, 200);
        open_shared(&mut m, user(2), 1, 300);
        enqueue_many(&mut m, &mut configs, user(2), Some(1), 1001, 200);
        let picked = run_tasks(&mut m, &configs, 100, 1.0);
        let in_session = picked.iter().filter(|id| **id > 1000).count();
        assert!(
            (29..=31).contains(&in_session),
            "{in_session} of 100 in the session"
        );
    }

    #[test]
    fn shared_sessions_split_backend_by_shares() {
        let mut m = machine();
        let mut configs = HashMap::new();
        charge(&mut m, user(1), 1.0);
        open_shared(&mut m, user(1), 1, 200);
        open_shared(&mut m, user(1), 2, 600);
        enqueue_many(&mut m, &mut configs, user(1), Some(1), 1, 100);
        enqueue_many(&mut m, &mut configs, user(1), Some(2), 1001, 100);
        let picked = run_tasks(&mut m, &configs, 80, 1.0);
        let in_first = picked.iter().filter(|id| **id < 1000).count();
        assert!(
            (19..=21).contains(&in_first),
            "{in_first} of 80 in the first session"
        );
    }

    fn secs(s: f64) -> Duration {
        Duration::from_secs_f64(s)
    }

    /// Opens session 1 of user 1 with `share_type`, backdated so it has been open `open_for`
    /// as of the returned instant.
    fn opened_session(m: &mut Machine, share_type: SessionShareType, open_for: f64) -> Instant {
        let opened_at = Instant::now();
        m.start_session(opened_at, &new_session(1, user(1), share_type));
        opened_at + secs(open_for)
    }

    #[test]
    fn session_budget_covers_use_up_to_the_share() {
        let mut m = machine();
        let shared = |share| SessionShareType::Shared(SessionShare::new(share));
        let hour = Duration::from_secs(3600);
        assert_eq!(
            m.config().session_budget(SessionShareType::Exclusive, hour),
            hour
        );
        // Alpha below 1: the tasks using the whole share cost more than the idle fee.
        assert_eq!(m.config().session_budget(shared(200), hour), hour / 5);
        // Alpha above 1: the idle fee costs more.
        m.config.exclusive_session_alpha = 1.5;
        assert_eq!(
            m.config().session_budget(SessionShareType::Exclusive, hour),
            hour * 3 / 2
        );
    }

    #[test]
    fn session_fee_bills_alpha_of_unused_share() {
        let mut m = machine();
        let share = SessionShareType::Shared(SessionShare::new(300));
        let t10 = opened_session(&mut m, share, 10.0);
        // The default alpha of shared sessions: 0.3 * 0.3 * 10s.
        let bill = running(&mut m, 1).checkpoint(t10, Duration::ZERO);
        assert_eq!(bill.old_fee, Duration::ZERO);
        assert_eq!(bill.fee, secs(0.9));
        assert_eq!(bill.exec_time, secs(10.0));
    }

    #[test]
    fn session_fee_drops_when_a_task_finishes_by_at_most_its_time() {
        let mut m = machine();
        let share = SessionShareType::Shared(SessionShare::new(300));
        let t0 = opened_session(&mut m, share, 0.0);
        let rs = running(&mut m, 1);
        assert_eq!(
            rs.checkpoint(t0 + secs(10.0), Duration::ZERO).fee,
            secs(0.9)
        );
        // A 3s task finished at 13s: 0.3 * (0.3 * 13s - 3s).
        let bill = rs.record_task_time(t0 + secs(13.0), secs(3.0), Duration::ZERO);
        assert_eq!((bill.old_fee, bill.fee), (secs(0.9), secs(0.27)));
    }

    #[test]
    fn session_fee_never_drops_by_more_than_the_task_time() {
        let mut m = machine();
        let t0 = opened_session(&mut m, SessionShareType::Exclusive, 0.0);
        let rs = running(&mut m, 1);
        rs.alpha = 2.0;
        assert_eq!(
            rs.checkpoint(t0 + secs(10.0), Duration::ZERO).fee,
            secs(20.0)
        );
        // The formula gives 2 * (10s - 5s) = 10s, but the fee drops by at most 5s.
        assert_eq!(
            rs.record_task_time(t0 + secs(10.0), secs(5.0), Duration::ZERO)
                .fee,
            secs(15.0)
        );
        // A checkpoint never lowers the fee: the formula is 11s here.
        assert_eq!(
            rs.checkpoint(t0 + secs(10.5), Duration::ZERO).fee,
            secs(15.0)
        );
        // Once the formula catches up, the fee grows again.
        assert_eq!(
            rs.checkpoint(t0 + secs(13.0), Duration::ZERO).fee,
            secs(16.0)
        );
    }

    #[test]
    fn session_fee_is_zero_while_the_session_uses_more_than_its_share() {
        let mut m = machine();
        let share = SessionShareType::Shared(SessionShare::new(200));
        let t0 = opened_session(&mut m, share, 0.0);
        let rs = running(&mut m, 1);
        assert_eq!(
            rs.record_task_time(t0 + secs(5.0), secs(4.0), Duration::ZERO)
                .fee,
            Duration::ZERO
        );
        assert_eq!(
            rs.checkpoint(t0 + secs(10.0), Duration::ZERO).fee,
            Duration::ZERO
        );
        // 0.3 * (0.2 * 30s - 4s).
        assert_eq!(
            rs.checkpoint(t0 + secs(30.0), Duration::ZERO).fee,
            secs(0.6)
        );
    }

    #[test]
    fn exclusive_fee_stays_flat_while_a_task_runs() {
        let mut m = machine();
        let t0 = opened_session(&mut m, SessionShareType::Exclusive, 0.0);
        let rs = running(&mut m, 1);
        rs.alpha = 1.0;
        assert_eq!(
            rs.checkpoint(t0 + secs(10.0), Duration::ZERO).fee,
            secs(10.0)
        );
        // A task started at 10s: its running time is used, not idle.
        assert_eq!(rs.checkpoint(t0 + secs(15.0), secs(5.0)).fee, secs(10.0));
        assert_eq!(rs.checkpoint(t0 + secs(20.0), secs(10.0)).fee, secs(10.0));
        // It finishes after 10s: billed its own 10s, the fee unchanged. 20s in total.
        let bill = rs.record_task_time(t0 + secs(20.0), secs(10.0), Duration::ZERO);
        assert_eq!((bill.old_fee, bill.fee), (secs(10.0), secs(10.0)));
    }

    #[test]
    fn fee_never_drops_at_a_checkpoint_while_tasks_use_more_than_the_share() {
        let mut m = machine();
        let share = SessionShareType::Shared(SessionShare::new(300));
        let t0 = opened_session(&mut m, share, 0.0);
        let rs = running(&mut m, 1);
        assert_eq!(
            rs.checkpoint(t0 + secs(10.0), Duration::ZERO).fee,
            secs(0.9)
        );
        // A task running for 10s uses more than 0.3 of 20s: the formula gives 0, but the task
        // isn't billed yet, so the fee stays.
        assert_eq!(rs.checkpoint(t0 + secs(20.0), secs(10.0)).fee, secs(0.9));
        // Once it's billed, the fee drops: 0.3 * max(0, 0.3 * 20s - 10s) = 0.
        let bill = rs.record_task_time(t0 + secs(20.0), secs(10.0), Duration::ZERO);
        assert_eq!(bill.fee, Duration::ZERO);
    }

    #[test]
    fn closing_counts_running_tasks_as_used() {
        let mut m = machine();
        let t30 = opened_session(&mut m, SessionShareType::Exclusive, 30.0);
        running(&mut m, 1).alpha = 1.0;
        let task = task_id(1);
        let config = session_task(user(2));
        m.record_new_task_in_backend(task, &config);
        let mut s = m.close_session(session_id(1)).unwrap();
        // A task ran all 30s and is still in the backend: no fee, the task is billed its time.
        let bill = m.checkpoint_closing_session(&mut s, t30, secs(30.0));
        assert_eq!(bill.fee, Duration::ZERO);
        // The owner is charged the 30s the session held the machine, at the close...
        assert_close(usage(&m, user(1)), 30.0);
        // ...and not again when the task ends, after the session left the machine.
        assert!(
            m.record_finished_task_in_backend(task, &config, secs(31.0), Duration::ZERO)
                .is_none()
        );
        assert_close(usage(&m, user(1)), 30.0);
        assert!(!m.queues.contains_key(&user(2)));
    }

    #[test]
    fn finished_task_counts_other_running_tasks_as_used() {
        let mut m = machine();
        let t0 = opened_session(&mut m, SessionShareType::Exclusive, 0.0);
        let rs = running(&mut m, 1);
        rs.alpha = 1.0;
        // Idle for 10s, then task A runs 10s-20s and task B 15s-25s.
        assert_eq!(
            rs.checkpoint(t0 + secs(10.0), Duration::ZERO).fee,
            secs(10.0)
        );
        assert_eq!(rs.checkpoint(t0 + secs(20.0), secs(15.0)).fee, secs(10.0));
        // A finishes while B has run 5s: 20s - 10s - 5s = 5s (10s without B's time).
        let bill = rs.record_task_time(t0 + secs(20.0), secs(10.0), secs(5.0));
        assert_eq!(bill.fee, secs(5.0));
        // B finishes: 25s - 20s = 5s. Tasks 20s + fee 5s = the 25s the session was open.
        let bill = rs.record_task_time(t0 + secs(25.0), secs(10.0), Duration::ZERO);
        assert_eq!(bill.fee, secs(5.0));
    }

    #[test]
    fn checkpoint_sessions_counts_each_sessions_running_time() {
        let mut m = machine();
        m.config.exclusive_session_alpha = 1.0;
        let opened_at = Instant::now() - secs(10.0);
        let share = SessionShareType::Shared(SessionShare::new(500));
        m.start_session(opened_at, &new_session(1, user(1), share));
        m.start_session(opened_at, &new_session(2, user(2), share));
        let running = HashMap::from([(session_id(1), secs(5.0))]);
        let bills = m.checkpoint_sessions(opened_at + secs(10.0), &running);
        let fee = |id| {
            bills
                .iter()
                .find(|b| b.session_id == session_id(id))
                .unwrap()
                .fee
        };
        // 0.3 * (0.5 * 10s - 5s) and 0.3 * 0.5 * 10s.
        assert_eq!(fee(1), Duration::ZERO);
        assert_eq!(fee(2), secs(1.5));
    }

    #[test]
    fn session_owner_is_charged_task_time_plus_fee_change() {
        let mut m = machine();
        let config = task_in_session(user(2), 1);
        m.start_session(
            Instant::now() - secs(10.0),
            &new_session(1, user(1), SessionShareType::Exclusive),
        );
        let bills = m.checkpoint_sessions(Instant::now(), &HashMap::new());
        assert!((bills[0].fee.as_secs_f64() - 10.0).abs() < 0.1);
        assert!((usage(&m, user(1)) - 10.0).abs() < 0.1);
        m.record_new_task_in_backend(task_id(1), &config);
        // With alpha 1 the session costs its open time, however it's used: the fee drops by the
        // task's 4s, which are charged instead.
        let bill = m
            .record_finished_task_in_backend(task_id(1), &config, secs(4.0), Duration::ZERO)
            .unwrap();
        assert!((bill.old_fee - bill.fee).as_secs_f64() > 3.9);
        assert!((usage(&m, user(1)) - 10.0).abs() < 0.1);
        // The task's user isn't charged: the session's owner pays.
        assert!(!m.queues.contains_key(&user(2)));
    }

    #[test]
    fn closing_session_checkpoint_charges_its_owner() {
        let mut m = machine();
        let share = SessionShareType::Shared(SessionShare::new(500));
        let t10 = opened_session(&mut m, share, 10.0);
        let mut s = m.close_session(session_id(1)).unwrap();
        // 0.3 * 0.5 * 10s.
        assert_eq!(
            m.checkpoint_closing_session(&mut s, t10, Duration::ZERO)
                .fee,
            secs(1.5)
        );
        assert!((usage(&m, user(1)) - 1.5).abs() < 0.01);
    }

    #[test]
    fn idle_session_share_goes_to_pool() {
        let mut m = machine();
        let mut configs = HashMap::new();
        enqueue_many(&mut m, &mut configs, user(1), None, 1, 10);
        open_shared(&mut m, user(2), 1, 700);
        assert_eq!(m.pool_weight(), 1000);
        enqueue_many(&mut m, &mut configs, user(2), Some(1), 1001, 1);
        assert_eq!(m.pool_weight(), 300);
    }

    #[test]
    fn session_with_task_in_backend_keeps_its_share() {
        let mut m = machine();
        open_shared(&mut m, user(2), 1, 700);
        running(&mut m, 1).in_backend = 1;
        assert_eq!(m.pool_weight(), 300);
    }

    #[test]
    fn pool_without_weight_is_not_picked() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        open_shared(&mut m, user(2), 1, 500);
        open_shared(&mut m, user(2), 2, 500);
        // Both sessions wait for results of their tasks: they take the whole machine.
        running(&mut m, 1).in_backend = 1;
        running(&mut m, 2).in_backend = 1;
        assert_eq!(pick(&mut m), None);
        running(&mut m, 2).in_backend = 0;
        assert_eq!(pick(&mut m), Some(1));
    }

    #[test]
    fn dispatch_advances_vtime_by_prediction_over_share() {
        let mut m = machine();
        charge(&mut m, user(1), 2.0);
        open_shared(&mut m, user(1), 1, 250);
        let config = task_in_session(user(1), 1);
        m.record_new_task_in_backend(task_id(1), &config);
        // 2s at a quarter of the machine.
        assert_eq!(running(&mut m, 1).vtime, VRunTime(8_000_000));
    }

    #[test]
    fn completion_corrects_vtime_by_actual_time_at_weight_of_dispatch() {
        let mut m = machine();
        charge(&mut m, user(1), 2.0);
        enqueue_task(&mut m, user(1), 1);
        open_shared(&mut m, user(2), 1, 500);
        running(&mut m, 1).in_backend = 1;
        // The pool, at weight 0.5, predicts 2s.
        m.record_new_task_in_backend(task_id(1), &project_task(user(1)));
        assert_eq!(m.pool_vtime, VRunTime(4_000_000));
        // The weight changes before the task finishes; the correction still uses 0.5.
        running(&mut m, 1).in_backend = 0;
        m.record_finished_task_in_backend(
            task_id(1),
            &project_task(user(1)),
            Duration::from_secs(5),
            Duration::ZERO,
        );
        assert_eq!(m.pool_vtime, VRunTime(10_000_000));
    }

    #[test]
    fn task_finishing_early_moves_vtime_back() {
        let mut m = machine();
        open_shared(&mut m, user(1), 1, 500);
        let config = task_in_session(user(1), 1);
        m.record_new_task_in_backend(task_id(1), &config);
        m.record_finished_task_in_backend(task_id(1), &config, Duration::ZERO, Duration::ZERO);
        assert_eq!(running(&mut m, 1).vtime, VRunTime(0));
    }

    #[test]
    fn rejoining_session_catches_up_with_lowest_vtime() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        open_shared(&mut m, user(2), 1, 500);
        open_shared(&mut m, user(2), 2, 500);
        m.pool_vtime = VRunTime(50);
        running(&mut m, 2).vtime = VRunTime(70);
        running(&mut m, 2).in_backend = 1;
        // Session 1 was idle at 10: no credit for the idle time.
        running(&mut m, 1).vtime = VRunTime(10);
        enqueue_session_task(&mut m, user(2), 1, 2);
        assert_eq!(running(&mut m, 1).vtime, VRunTime(50));
    }

    #[test]
    fn catch_up_ignores_predictions_of_tasks_in_backend() {
        let mut m = machine();
        open_shared(&mut m, user(2), 1, 500);
        enqueue_task(&mut m, user(1), 1);
        assert_eq!(pick(&mut m), Some(1));
        // The pool, alone with weight 1, predicts the placeholder for a user without an average.
        m.record_new_task_in_backend(task_id(1), &project_task(user(1)));
        assert_eq!(
            m.pool_vtime,
            VRunTime(TASK_AVERAGE_PLACEHOLDER.as_micros() as i64)
        );
        enqueue_session_task(&mut m, user(2), 1, 2);
        assert_eq!(running(&mut m, 1).vtime, VRunTime(0));
        // Once the task finishes after 50 ms, the two are where their backend time puts them.
        m.record_finished_task_in_backend(
            task_id(1),
            &project_task(user(1)),
            Duration::from_millis(50),
            Duration::ZERO,
        );
        assert_eq!(m.pool_vtime, VRunTime(50_000));
    }

    #[test]
    fn rejoining_session_keeps_its_lead() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        open_shared(&mut m, user(2), 1, 500);
        m.pool_vtime = VRunTime(50);
        running(&mut m, 1).vtime = VRunTime(80);
        enqueue_session_task(&mut m, user(2), 1, 2);
        assert_eq!(running(&mut m, 1).vtime, VRunTime(80));
    }

    #[test]
    fn session_with_work_does_not_catch_up() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        open_shared(&mut m, user(2), 1, 500);
        enqueue_session_task(&mut m, user(2), 1, 2);
        m.pool_vtime = VRunTime(50);
        enqueue_session_task(&mut m, user(2), 1, 3);
        assert_eq!(running(&mut m, 1).vtime, VRunTime(0));
    }

    #[test]
    fn rejoining_pool_catches_up_with_lowest_vtime() {
        let mut m = machine();
        open_shared(&mut m, user(2), 1, 500);
        enqueue_session_task(&mut m, user(2), 1, 1);
        running(&mut m, 1).vtime = VRunTime(40);
        enqueue_task(&mut m, user(1), 2);
        assert_eq!(m.pool_vtime, VRunTime(40));
    }

    #[test]
    fn pool_vtime_stays_zero_without_sessions() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        assert_eq!(pick(&mut m), Some(1));
        m.record_new_task_in_backend(task_id(1), &project_task(user(1)));
        assert_eq!(m.pool_vtime, VRunTime(0));
        m.record_finished_task_in_backend(
            task_id(1),
            &project_task(user(1)),
            Duration::from_secs(3),
            Duration::ZERO,
        );
        assert_eq!(m.pool_vtime, VRunTime(0));
    }

    #[test]
    fn vtimes_reset_when_work_returns_to_an_idle_machine() {
        let mut m = machine();
        open_shared(&mut m, user(2), 1, 500);
        // The session went idle at 100, then the pool ran alone up to 500 and went idle too.
        running(&mut m, 1).vtime = VRunTime(100);
        m.pool_vtime = VRunTime(500);
        let epoch = m.vtime_epoch;
        // The session gets work first: nobody to catch up to, so everyone starts afresh rather
        // than the session keeping a lead of 400 from its idle time.
        enqueue_session_task(&mut m, user(2), 1, 1);
        assert_eq!(running(&mut m, 1).vtime, VRunTime(0));
        assert_eq!(m.pool_vtime, VRunTime(0));
        assert_eq!(m.vtime_epoch, epoch + 1);
        // The pool joins a candidate: the usual catch-up, no reset.
        enqueue_task(&mut m, user(1), 2);
        assert_eq!(m.pool_vtime, VRunTime(0));
        assert_eq!(m.vtime_epoch, epoch + 1);
    }

    #[test]
    fn vtimes_kept_while_another_candidate_has_work() {
        let mut m = machine();
        open_shared(&mut m, user(2), 1, 500);
        enqueue_task(&mut m, user(1), 1);
        // The session went idle at 100 while the pool, still with work, got to 500.
        running(&mut m, 1).vtime = VRunTime(100);
        m.pool_vtime = VRunTime(500);
        let epoch = m.vtime_epoch;
        // The pool has work: the returning session catches up to it.
        enqueue_session_task(&mut m, user(2), 1, 2);
        assert_eq!(running(&mut m, 1).vtime, VRunTime(500));
        assert_eq!(m.vtime_epoch, epoch);
    }

    #[test]
    fn closing_last_session_resets_vtime_and_drops_pending_corrections() {
        let mut m = machine();
        open_shared(&mut m, user(2), 1, 500);
        running(&mut m, 1).in_backend = 1;
        m.record_new_task_in_backend(task_id(1), &project_task(user(1)));
        assert!(m.pool_vtime > VRunTime(0));
        m.close_session(session_id(1));
        assert_eq!(m.pool_vtime, VRunTime(0));
        m.record_finished_task_in_backend(
            task_id(1),
            &project_task(user(1)),
            Duration::from_secs(30),
            Duration::ZERO,
        );
        assert_eq!(m.pool_vtime, VRunTime(0));
    }

    #[test]
    fn closing_one_of_several_sessions_keeps_vtime() {
        let mut m = machine();
        open_shared(&mut m, user(2), 1, 500);
        open_shared(&mut m, user(2), 2, 300);
        m.pool_vtime = VRunTime(40);
        m.close_session(session_id(1));
        assert_eq!(m.pool_vtime, VRunTime(40));
    }

    #[test]
    fn equal_vtime_goes_to_session_with_lower_id_then_pool() {
        let mut m = machine();
        enqueue_task(&mut m, user(1), 1);
        open_shared(&mut m, user(2), 2, 300);
        open_shared(&mut m, user(2), 1, 300);
        enqueue_session_task(&mut m, user(2), 2, 2);
        enqueue_session_task(&mut m, user(2), 1, 3);
        assert_eq!(pick(&mut m), Some(3));
        assert_eq!(pick(&mut m), Some(2));
        assert_eq!(pick(&mut m), Some(1));
    }

    #[test]
    fn session_predicts_from_owner_average_then_its_own() {
        let mut m = machine();
        charge(&mut m, user(1), 4.0);
        open_shared(&mut m, user(1), 1, 500);
        assert_eq!(running(&mut m, 1).average_task_time, Duration::from_secs(4));
        let config = task_in_session(user(1), 1);
        m.record_new_task_in_backend(task_id(1), &config);
        m.record_finished_task_in_backend(
            task_id(1),
            &config,
            Duration::from_secs(14),
            Duration::ZERO,
        );
        assert_eq!(running(&mut m, 1).average_task_time, Duration::from_secs(5));
        // The owner's average is for pool tasks only.
        assert_eq!(average(&m, user(1)), Some(4.0));
    }

    #[test]
    fn session_without_owner_average_predicts_placeholder() {
        let mut m = machine();
        open_shared(&mut m, user(1), 1, 500);
        assert_eq!(
            running(&mut m, 1).average_task_time,
            TASK_AVERAGE_PLACEHOLDER
        );
    }

    // Debug state

    #[test]
    fn debug_state_reports_fair_share_state_without_changing_it() {
        let mut m = machine();
        let mut user_map = UserMap::default();
        user_map.insert(user(1), "alice");
        charge(&mut m, user(1), 4.0);
        submit(&mut m, user(1));
        enqueue_task(&mut m, user(1), 7);
        enqueue_session(&mut m, user(1), 8);
        let last_decay_update = m.last_decay_update;

        let (state, unknown_users) = m.debug_state(&user_map);

        assert!(unknown_users.is_empty());
        let alice = &state.users[0];
        assert_eq!(alice.user, "alice");
        assert_eq!(alice.usage_s, 4.0);
        assert_eq!(alice.average_task_time_s, Some(4.0));
        assert_eq!(alice.tasks_in_backend, 1);
        assert_eq!(alice.effective_usage_s, 8.0);
        assert!(matches!(
            alice.queue[..],
            [
                DebugQueueItem::Task { id: 7 },
                DebugQueueItem::Session { id: 8 }
            ]
        ));
        assert_eq!(m.last_decay_update, last_decay_update);
    }

    #[test]
    fn debug_state_reports_open_sessions_and_pool() {
        let mut m = machine();
        charge(&mut m, user(1), 2.0);
        open_shared(&mut m, user(1), 1, 500);
        enqueue_session_task(&mut m, user(1), 1, 1);
        enqueue_session_task(&mut m, user(1), 1, 2);
        assert_eq!(pick(&mut m), Some(1));
        m.record_new_task_in_backend(task_id(1), &task_in_session(user(1), 1));
        enqueue_task(&mut m, user(2), 3);

        let (state, _) = m.debug_state(&UserMap::default());

        let [session] = &state.running_sessions[..] else {
            panic!("one open session expected");
        };
        assert_eq!(session.id, 1);
        assert_eq!(session.share, SessionShareInfo::Shared(500));
        // 2s predicted at half the machine.
        assert_close(session.vtime_s, 4.0);
        assert_close(session.vtime_pending_s, 4.0);
        assert_eq!(session.average_task_time_s, 2.0);
        assert_eq!(session.tasks_in_backend, 1);
        assert_eq!(session.queue, [2]);
        assert_eq!(state.pool.weight, 500);
        assert_eq!(state.pool.queued_tasks, 1);
        assert_eq!(state.pool.tasks_in_backend, 0);
        assert!(!state.pool.blocked);
    }

    #[test]
    fn debug_state_reports_users_missing_from_user_map() {
        let mut m = machine();
        charge(&mut m, user(1), 4.0);
        let (state, unknown_users) = m.debug_state(&UserMap::default());
        assert_eq!(state.users[0].user, "");
        assert_eq!(unknown_users, [(0, user(1))]);
    }
}
