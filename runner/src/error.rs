use crate::machine::MachineId;
use crate::session::SessionId;
use crate::task::TaskId;
use std::time::Duration;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum RunnerError {
    #[error("Invalid machine name {0:?}")]
    InvalidMachineName(String),
    #[error("Invalid machine id {0:?}")]
    InvalidMachineId(MachineId),
    #[error("Invalid session {0:?}")]
    InvalidSession(SessionId),
    #[error("Invalid task {0:?}")]
    InvalidTask(TaskId),
    #[error("Session {0:?} is not running")]
    NonRunningSession(SessionId),
    #[error("Task {0:?} already finished")]
    TaskAlreadyFinished(TaskId),
    #[error("Task {0:?} has not been submitted to a backend yet")]
    TaskNotSubmitted(TaskId),
    #[error("Unknown artifact {0:?}")]
    UnknownArtifact(String),
    #[error("Session {0:?} already closed")]
    SessionAlreadyClosed(SessionId),
    #[error("Task fails with: {0}")]
    TaskFail(String),
    #[error("Machine '{0}' already exists")]
    MachineAlreadyExists(String),
    #[error("Invalid machine configuration: {0}")]
    InvalidMachineConfig(String),
    #[error("Machine '{0}' is being reconfigured or removed")]
    MachineUnavailable(String),
    #[error(
        "Machine '{name}' has {tasks} task(s) and {sessions} session(s); remove it with force to delete them as well"
    )]
    MachineHasDependents {
        name: String,
        tasks: i64,
        sessions: i64,
    },
    #[error("Project '{0}' already exists")]
    ProjectAlreadyExists(String),
    #[error("Project '{0}' not found")]
    ProjectNotFound(String),
    #[error("Project '{0}' has exceeded its time limit")]
    ProjectLimitExceeded(String),
    #[error("Project '{0}' is not active")]
    ProjectNotActive(String),
    #[error(
        "Session duration {requested:?} exceeds machine '{machine}' maximum session duration of {limit:?}"
    )]
    SessionDurationExceedsLimit {
        machine: String,
        limit: Duration,
        requested: Duration,
    },
    #[error(
        "Session duration {requested:?} is below machine '{machine}' minimum session duration of {limit:?}"
    )]
    SessionDurationBelowLimit {
        machine: String,
        limit: Duration,
        requested: Duration,
    },
    #[error("Machine '{0}' does not allow exclusive sessions")]
    ExclusiveSessionsNotAllowed(String),
    #[error("Machine '{0}' does not allow shared sessions")]
    SharedSessionsNotAllowed(String),
    #[error(
        "Session share {share} is not allowed on machine '{machine}': it must be from {} to {} \
         thousandths, in steps of {}",
        allowed.min_share,
        allowed.max_share,
        allowed.share_step
    )]
    SessionShareNotAllowed {
        machine: String,
        share: u16,
        allowed: crate::config::SharedSessionsConfig,
    },
    #[error(
        "Task time limit {}ms exceeds the maximum of {}ms on machine '{machine}'",
        requested.as_millis(),
        limit.as_millis()
    )]
    TaskTimeLimitExceedsMax {
        machine: String,
        limit: Duration,
        requested: Duration,
    },
    #[error("Machine '{machine}' is suspended: {message}")]
    MachineSuspended { machine: String, message: String },
    #[error("Machine '{0}' does not allow pulse-level tasks")]
    PulseAccessDenied(String),
    #[error("Machine '{0}' is already suspended")]
    MachineAlreadySuspended(String),
    #[error("Machine '{0}' is not suspended")]
    MachineNotSuspended(String),
    #[error("Invalid suspension message: {0}")]
    InvalidSuspensionMessage(String),
    #[error("Unknown notifier {0:?}")]
    UnknownNotifier(String),
    #[error("Notifier '{0}' already exists")]
    NotifierAlreadyExists(String),
    #[error("Invalid notifier name: {0}")]
    InvalidNotifierName(String),
    #[error("Invalid notifier URL {0:?}: must start with http:// or https://")]
    InvalidNotifierUrl(String),
    #[error("Notifier '{0}' not found")]
    NotifierNotFound(String),
    #[error("User '{user}' has reached the limit of {limit} active tasks and sessions")]
    UserActiveItemLimitExceeded { user: String, limit: u32 },
    #[error(
        "Payload of {requested} bytes rejected for user '{user}': active tasks use {active} of the {limit} bytes allowed"
    )]
    UserPayloadLimitExceeded {
        user: String,
        requested: u64,
        active: u64,
        limit: u64,
    },
    #[error("Database error: {0}")]
    Sqlx(#[from] sqlx::Error),

    #[error("Error: {0}")]
    GenericError(String),
}
