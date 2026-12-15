mod backend;
mod backend_iqm;
mod backend_test;
mod callback;
pub mod config;
pub mod core;
pub mod db;
pub mod error;
mod id;
mod launcher;
pub mod machine;
mod project;
pub mod reactor;
mod session;
pub mod stats;
pub mod suspension;
pub mod task;
mod timestamp;
mod user;

use crate::error::RunnerError;

pub use backend::{BackendConfig, BackendStream, BackendVersion};
pub use backend_iqm::{IqmBackendConfig, IqmVersion};
pub use callback::{MAX_NOTIFIER_NAME_LEN, NotifierId, NotifierInfo};
pub use machine::{
    DebugMachineState, DebugPoolState, DebugQueueItem, DebugRunningSession, DebugSchedulerState,
    DebugUserState, MachineConfig, MachineId, MachineInfo,
};
pub use project::Project;
pub use session::{
    ExclusiveShare, SessionConfig, SessionId, SessionInfo, SessionShare, SessionShareInfo,
    SessionShareType, SessionState,
};
pub use suspension::{SuspendCancel, Suspension};
pub use task::TaskId;
pub use user::{UserConsumption, UserId};

pub type Result<T> = std::result::Result<T, RunnerError>;
