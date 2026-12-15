use crate::callback::{NotifierId, NotifierMap};
use crate::machine::MachineId;
use crate::project::ProjectId;
use crate::timestamp::trunc_to_micros;
use crate::user::{UserId, UserMap};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::Display;
use std::num::NonZeroU64;
use std::ops::{Add, AddAssign};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, Deserialize, Serialize)]
pub struct SessionId(NonZeroU64);

impl Default for SessionId {
    fn default() -> Self {
        Self(NonZeroU64::MIN)
    }
}

impl Display for SessionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl SessionId {
    pub fn bump(&mut self) -> SessionId {
        let result = SessionId(self.0);
        self.0 = NonZeroU64::new(self.0.get() + 1).unwrap();
        result
    }

    #[inline]
    pub fn as_u64(&self) -> u64 {
        self.0.get()
    }

    #[inline]
    pub fn as_i64(&self) -> i64 {
        self.0.get() as i64
    }
}

impl TryFrom<u64> for SessionId {
    type Error = ();
    fn try_from(v: u64) -> Result<Self, Self::Error> {
        NonZeroU64::new(v).map(SessionId).ok_or(())
    }
}

impl TryFrom<i64> for SessionId {
    type Error = ();
    fn try_from(v: i64) -> Result<Self, Self::Error> {
        let v = u64::try_from(v).map_err(|_| ())?;
        NonZeroU64::new(v).map(SessionId).ok_or(())
    }
}

impl From<NonZeroU64> for SessionId {
    fn from(v: NonZeroU64) -> Self {
        SessionId(v)
    }
}

#[derive(Clone, Copy)]
pub enum SessionState {
    Waiting,
    Open {
        opened_at: Timestamp,
    },
    Closed {
        opened_at: Option<Timestamp>,
        closed_at: Timestamp,
    },
}

impl SessionState {
    fn close(&mut self, closed_at: Timestamp) {
        let opened_at = match self {
            SessionState::Waiting => None,
            SessionState::Open { opened_at } => Some(*opened_at),
            SessionState::Closed { .. } => unreachable!(),
        };
        *self = SessionState::Closed {
            opened_at,
            closed_at,
        };
    }
}

/// The current state of a session, as a plain string (no embedded data).
#[derive(Clone, Copy, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum SessionStateKind {
    /// Session is queued and waiting for the machine to become available.
    Waiting,
    /// Session is open and ready to accept tasks.
    Open,
    /// Session has ended and no longer accepts tasks.
    Closed,
}

impl From<&SessionState> for SessionStateKind {
    fn from(s: &SessionState) -> Self {
        match s {
            SessionState::Waiting => Self::Waiting,
            SessionState::Open { .. } => Self::Open,
            SessionState::Closed { .. } => Self::Closed,
        }
    }
}

/// A part of a machine, in thousandths: 1000 is the whole machine.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord)]
pub struct SessionShare(u16);

impl Add for SessionShare {
    type Output = SessionShare;
    fn add(self, rhs: Self) -> Self {
        SessionShare(self.0 + rhs.0)
    }
}

impl AddAssign for SessionShare {
    fn add_assign(&mut self, rhs: Self) {
        self.0 += rhs.0;
    }
}

impl SessionShare {
    const ALL: SessionShare = SessionShare(1_000);

    /// Panics above 1000 (more than the whole machine).
    pub fn new(share: u16) -> Self {
        assert!(share <= 1_000);
        SessionShare(share)
    }

    #[inline]
    pub fn complement(&self) -> Self {
        SessionShare(1_000 - self.0)
    }

    #[inline]
    pub fn is_zero(&self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub fn is_saturated(&self) -> bool {
        self.0 == 1_000
    }

    /// The share in thousandths of the machine.
    pub fn per_mille(&self) -> u16 {
        self.0
    }

    pub fn as_f64(&self) -> f64 {
        (self.0 as f64) / 1_000.0
    }
}

/// How a session holds its machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionShareType {
    /// The whole machine, and nothing else runs while the session is open, even when it has no
    /// work: pool tasks are held back, and the backend is drained before the session opens.
    Exclusive,
    /// A share of the machine (up to all of it), which others use while the session has no
    /// work.
    Shared(SessionShare),
}

impl SessionShareType {
    /// From the DB's `sessions.share_per_mille`: NULL means exclusive.
    pub(crate) fn from_db(share_per_mille: Option<i16>) -> Self {
        match share_per_mille {
            None => SessionShareType::Exclusive,
            Some(share) => SessionShareType::Shared(SessionShare::new(share as u16)),
        }
    }

    /// The value of the DB's `sessions.share_per_mille`.
    pub(crate) fn to_db(self) -> Option<i16> {
        match self {
            SessionShareType::Exclusive => None,
            SessionShareType::Shared(share) => Some(share.per_mille() as i16),
        }
    }

    pub fn is_exclusive(&self) -> bool {
        matches!(self, SessionShareType::Exclusive)
    }

    pub fn share(&self) -> SessionShare {
        match self {
            SessionShareType::Exclusive => SessionShare::ALL,
            SessionShareType::Shared(s) => *s,
        }
    }
}

pub struct SessionConfig {
    pub machine_id: MachineId,
    pub project_id: ProjectId,
    pub owner_id: UserId,
    pub share_type: SessionShareType,
    pub time_limit: Duration,

    /// Notifier that receives the session's open/close events, if any.
    pub notifier: Option<NotifierId>,
}

pub struct Session {
    pub id: SessionId,
    pub state: SessionState,
    /// How long the session has been open, as of its last checkpoint. Not billed.
    pub consumed: Duration,
    /// The fee billed to the session's project and owner for the capacity it reserved but
    /// didn't use, as of its last checkpoint.
    pub fee: Duration,
    pub created_at: Timestamp,
    /// When the session closed (monotonic clock); drives its eviction from memory.
    closed: Option<Instant>,
    pub config: SessionConfig,
}

impl Session {
    pub fn new(id: SessionId, created_at: Timestamp, config: SessionConfig) -> Self {
        Self {
            id,
            state: SessionState::Waiting,
            consumed: Duration::ZERO,
            fee: Duration::ZERO,
            created_at,
            closed: None,
            config,
        }
    }

    pub fn id(&self) -> SessionId {
        self.id
    }

    /// Closes the session, which stops counting as its owner's active item.
    pub(crate) fn close(&mut self, closed_at: Timestamp, user_map: &mut UserMap) {
        self.state.close(closed_at);
        // Before the owner goes idle: see `UserMap::evict_idle`.
        self.closed = Some(Instant::now());
        user_map.session_deactivated(self.config.owner_id);
    }

    /// Marks a session being restored as closed. It was never counted as its owner's active item,
    /// but the owner has to be loaded after this, as for any session in memory.
    pub(crate) fn set_restored_closed(
        &mut self,
        opened_at: Timestamp,
        closed_at: Timestamp,
        owner_name: &str,
        user_map: &mut UserMap,
    ) {
        self.state = SessionState::Closed {
            opened_at: Some(opened_at),
            closed_at,
        };
        self.closed = Some(Instant::now());
        user_map.insert(self.config.owner_id, owner_name);
    }
}

/// A session's `share` as the API reports it: thousandths of the machine for a shared session
/// (1000 = the whole machine), or `"exclusive"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(untagged)]
pub enum SessionShareInfo {
    /// A shared session: thousandths of the machine, 1 to 1000.
    #[schema(title = "Shared")]
    Shared(u16),
    /// An exclusive session.
    #[schema(title = "Exclusive")]
    Exclusive(ExclusiveShare),
}

/// The `share` of an exclusive session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum ExclusiveShare {
    Exclusive,
}

impl From<SessionShareType> for SessionShareInfo {
    fn from(share_type: SessionShareType) -> Self {
        match share_type {
            SessionShareType::Exclusive => SessionShareInfo::Exclusive(ExclusiveShare::Exclusive),
            SessionShareType::Shared(share) => SessionShareInfo::Shared(share.per_mille()),
        }
    }
}

/// A snapshot of a session's public-facing data, resolved names and all — the shape returned
/// by `GET /sessions/{id}` and embedded in the session open/close callback.
#[derive(Clone, Serialize, utoipa::ToSchema)]
pub struct SessionInfo {
    pub id: u64,
    pub state: SessionStateKind,
    /// Name of the reserved machine.
    pub machine: String,
    /// Name of the project the session's fee and its tasks are billed to.
    pub project: String,
    /// Name of the user owning the session, who is billed the session's fee.
    pub owner: String,
    /// Session lifetime in milliseconds.
    pub time_limit_ms: i64,
    /// How the session holds the machine: thousandths of the machine for a shared session, or
    /// `"exclusive"`.
    pub share: SessionShareInfo,
    #[serde(serialize_with = "crate::timestamp::serialize")]
    pub created_at: Timestamp,
    /// Absent if the session never opened (still waiting, or closed while still queued).
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::timestamp::serialize_opt"
    )]
    pub opened_at: Option<Timestamp>,
    /// Absent unless the session has closed.
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::timestamp::serialize_opt"
    )]
    pub closed_at: Option<Timestamp>,
    /// Milliseconds the session has been open. Not billed: see `fee_ms`. Updated periodically
    /// while the session is open, so it may appear before `closed_at`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exectime_ms: Option<i64>,
    /// Milliseconds billed to the session's project and owner for the capacity the session
    /// reserved but didn't use: `alpha * max(0, share * open_time - task_time)`, where `alpha`
    /// is a machine setting. The session's tasks are billed their own time on top of it. Updated
    /// periodically while the session is open; it may drop when one of the session's tasks
    /// finishes, by at most that task's time. Absent while zero.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_ms: Option<i64>,
    /// Name of the notifier that receives the session's open/close events. Absent if the
    /// session was created without `notify`, or its notifier has since been removed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notify: Option<String>,
}

impl SessionInfo {
    pub(crate) fn build(
        session: &Session,
        machine: String,
        project: String,
        owner: String,
        notifiers: &NotifierMap,
    ) -> SessionInfo {
        let (opened_at, closed_at) = match session.state {
            SessionState::Waiting => (None, None),
            SessionState::Open { opened_at } => (Some(opened_at), None),
            SessionState::Closed {
                opened_at,
                closed_at,
            } => (opened_at, Some(closed_at)),
        };
        // Truncated to the DB's precision, so the values don't change once the session is evicted
        // from memory and served from the DB.
        let opened_at = opened_at.map(trunc_to_micros);
        let closed_at = closed_at.map(trunc_to_micros);
        SessionInfo {
            id: session.id().as_u64(),
            state: SessionStateKind::from(&session.state),
            machine,
            project,
            owner,
            time_limit_ms: session.config.time_limit.as_millis() as i64,
            share: session.config.share_type.into(),
            created_at: session.created_at,
            opened_at,
            closed_at,
            exectime_ms: crate::task::duration_ms(session.consumed),
            fee_ms: crate::task::duration_ms(session.fee),
            notify: notifiers.name(session.config.notifier),
        }
    }
}

#[derive(Default)]
pub(crate) struct SessionMap(HashMap<SessionId, Session>);

impl SessionMap {
    #[inline]
    pub fn get_session_mut(&mut self, session_id: SessionId) -> &mut Session {
        self.0.get_mut(&session_id).unwrap()
    }

    #[inline]
    pub fn find_session(&self, session_id: SessionId) -> Option<&Session> {
        self.0.get(&session_id)
    }

    #[inline]
    pub fn find_session_mut(&mut self, session_id: SessionId) -> Option<&mut Session> {
        self.0.get_mut(&session_id)
    }

    #[inline]
    pub fn insert(&mut self, session: Session) {
        let session_id = session.id;
        self.0.insert(session_id, session);
    }

    /// Removes sessions that have been closed for at least `retention` as of `now`. They remain
    /// available from the DB.
    pub fn evict_closed(&mut self, now: Instant, retention: Duration) -> usize {
        let before = self.0.len();
        self.0.retain(|_, s| {
            s.closed
                .is_none_or(|c| now.saturating_duration_since(c) < retention)
        });
        before - self.0.len()
    }

    /// Removes every entry for which `keep` returns `false`.
    pub fn retain(&mut self, mut keep: impl FnMut(&Session) -> bool) {
        self.0.retain(|_, v| keep(v));
    }
}
