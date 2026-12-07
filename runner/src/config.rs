use crate::MachineId;
use crate::backend::BackendConfig;
use crate::callback::NotifierId;
use crate::error::RunnerError;
use crate::machine::MachineConfig;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Default maximum number of tasks a machine submits to its backend at once.
pub const DEFAULT_QUEUE_SIZE: usize = 4;
/// Default period of session checkpoints and task time limit checks (2 seconds).
pub const DEFAULT_LIMIT_CHECK_INTERVAL_MS: u32 = 2 * 1000;
/// Default maximum session duration (2 hours).
pub const DEFAULT_MAX_SESSION_TIME_MS: u64 = 2 * 60 * 60 * 1000;
/// Default minimum session duration (10 minutes).
pub const DEFAULT_MIN_SESSION_TIME_MS: u64 = 10 * 60 * 1000;
/// Default time limit of tasks submitted without one (3 minutes).
pub const DEFAULT_TASK_TIME_LIMIT_MS: u64 = 3 * 60 * 1000;
/// Default maximum time limit a task may ask for (3 minutes).
pub const DEFAULT_MAX_TASK_TIME_LIMIT_MS: u64 = 3 * 60 * 1000;
/// Default maximum clock skew between this host and a backend (4 seconds).
pub const DEFAULT_MAX_CLOCK_SKEW_MS: u64 = 4 * 1000;
/// Default half-time of the decay of users' fair share usage (90 minutes).
pub const DEFAULT_DECAY_HALF_TIME_MS: u64 = 90 * 60 * 1000;
/// Default maximum number of non-final tasks a single user may have.
pub const DEFAULT_MAX_USER_ACTIVE_ITEMS: u32 = 2000;
/// Whether pulse-level tasks are allowed by default.
pub const DEFAULT_PULSE_ACCESS: bool = false;
/// Whether exclusive sessions are allowed by default.
pub const DEFAULT_ALLOW_EXCLUSIVE_SESSIONS: bool = false;
/// Whether shared sessions are allowed by default.
pub const DEFAULT_ALLOW_SHARED_SESSIONS: bool = false;
/// Default `exclusive_session_alpha`: an idle exclusive session pays its full time.
pub const DEFAULT_EXCLUSIVE_SESSION_ALPHA: f64 = 1.0;
/// Default `shared_sessions.min_share`: no minimum besides `share_step`.
pub const DEFAULT_MIN_SESSION_SHARE: u16 = 0;
/// Default `shared_sessions.max_share`: the whole machine.
pub const DEFAULT_MAX_SESSION_SHARE: u16 = 1000;
/// Default `shared_sessions.share_step`.
pub const DEFAULT_SESSION_SHARE_STEP: u16 = 100;
/// Default `shared_sessions.alpha`.
pub const DEFAULT_SHARED_SESSION_ALPHA: f64 = 0.3;

/// Format of the machine configurations written to the DB. Since version 2, only the settings
/// given explicitly are stored; the others follow the defaults of the running version. Older
/// formats stored every setting, so explicit values can't be told from old defaults, and all of
/// them are dropped when loaded (see `MachineConfiguration::from_stored`).
pub const MACHINE_CONFIG_VERSION: u32 = 2;

/// Largest accepted session alpha.
const MAX_SESSION_ALPHA: f64 = 10.0;

fn validate_alpha(alpha: f64, msg: &'static str) -> Result<(), &'static str> {
    if (0.0..=MAX_SESSION_ALPHA).contains(&alpha) {
        Ok(())
    } else {
        Err(msg)
    }
}

/// The shares a shared session on a machine may ask for, in thousandths of the machine (1000 =
/// the whole machine): from `min_share` to `max_share`, in steps of `share_step`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, utoipa::ToSchema)]
pub struct SharedSessionsConfig {
    pub min_share: u16,
    pub max_share: u16,
    pub share_step: u16,
    pub alpha: f64,
}

impl SharedSessionsConfig {
    /// Whether a shared session may ask for `share` thousandths of the machine.
    pub fn allows(&self, share: u16) -> bool {
        share > 0
            && (self.min_share..=self.max_share).contains(&share)
            && share.is_multiple_of(self.share_step)
    }

    fn validate(&self) -> Result<(), &'static str> {
        if self.share_step == 0 {
            return Err("shared_sessions.share_step must be at least 1");
        }
        if self.min_share > self.max_share || !(1..=1000).contains(&self.max_share) {
            return Err(
                "shared_sessions must satisfy min_share <= max_share and 1 <= max_share <= 1000",
            );
        }
        if !self.min_share.is_multiple_of(self.share_step)
            || !self.max_share.is_multiple_of(self.share_step)
        {
            return Err("shared_sessions.min_share and max_share must be multiples of share_step");
        }
        validate_alpha(self.alpha, "shared_sessions.alpha must be between 0 and 10")
    }
}

/// Which shares shared sessions may ask for, in thousandths of the machine (1000 = the whole
/// machine), and what they pay. They apply only if the machine allows shared sessions. Omitted
/// or `null` fields follow the service's defaults.
#[derive(Debug, Default, Clone, Copy, PartialEq, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SharedSessionsSettings {
    /// Smallest share a shared session may ask for; 0 means no minimum besides `share_step`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 0, maximum = 1000, default = 0)]
    pub min_share: Option<u16>,
    /// Largest share a shared session may ask for. Below 1000, the rest of the machine is never
    /// reserved by a single shared session.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 1, maximum = 1000, default = 1000)]
    pub max_share: Option<u16>,
    /// A share must be a multiple of this; `min_share` and `max_share` must be too. 1 allows any
    /// share in the range.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 1, maximum = 1000, default = 100)]
    pub share_step: Option<u16>,
    /// Fraction of its reserved but unused capacity a shared session pays for: it's billed
    /// `alpha * max(0, share * open_time - task_time)` on top of its tasks' own time, and charged
    /// the same in fair share.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 0.0, maximum = 10.0, default = 0.3)]
    pub alpha: Option<f64>,
}

impl SharedSessionsSettings {
    fn is_unset(&self) -> bool {
        *self == Self::default()
    }

    fn resolve(&self) -> SharedSessionsConfig {
        SharedSessionsConfig {
            min_share: self.min_share.unwrap_or(DEFAULT_MIN_SESSION_SHARE),
            max_share: self.max_share.unwrap_or(DEFAULT_MAX_SESSION_SHARE),
            share_step: self.share_step.unwrap_or(DEFAULT_SESSION_SHARE_STEP),
            alpha: self.alpha.unwrap_or(DEFAULT_SHARED_SESSION_ALPHA),
        }
    }
}

/// A machine's settings as given by the user and stored in the DB. `None` means not set
/// explicitly: the machine follows the default of the running version, so it picks up new
/// defaults on an upgrade. `resolve` gives the values in effect.
#[derive(Debug, Deserialize, Serialize)]
pub struct MachineConfiguration {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_size: Option<usize>,
    /// How often session consumption is checkpointed and task time limits are checked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_check_interval_ms: Option<u32>,
    /// Minimum duration a session on this machine may request. Sessions requesting shorter than
    /// this are rejected at submit time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_session_time_ms: Option<u64>,
    /// Maximum duration a session on this machine may request. Sessions requesting
    /// longer than this are rejected at submit time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_session_time_ms: Option<u64>,
    /// Time limit applied to tasks submitted without an explicit `time_limit_ms`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_task_time_limit_ms: Option<u64>,
    /// Maximum `time_limit_ms` a task may ask for; tasks asking for more are rejected at submit
    /// time. `default_task_time_limit_ms` must not exceed it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_task_time_limit_ms: Option<u64>,
    /// Assumed upper bound of how far the backend's clock may lag behind ours; used to keep the
    /// running-time estimate of tasks from ever exceeding the true time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_clock_skew_ms: Option<u64>,
    /// Time after which a user's accumulated fair share usage drops to half.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decay_half_time_ms: Option<u64>,
    /// Whether pulse-level tasks (`kind=pulse`) may be submitted to this machine.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pulse_access: Option<bool>,
    /// Whether exclusive sessions may be created on this machine.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_exclusive_sessions: Option<bool>,
    /// Fraction of its unused time an exclusive session pays for: it's billed
    /// `alpha * max(0, open_time - task_time)` on top of its tasks' own time, and charged the
    /// same in fair share. 1 bills the whole time the session is open.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exclusive_session_alpha: Option<f64>,
    /// Whether shared sessions may be created on this machine.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_shared_sessions: Option<bool>,
    /// The shares shared sessions may ask for, if they are allowed.
    #[serde(default, skip_serializing_if = "SharedSessionsSettings::is_unset")]
    pub shared_sessions: SharedSessionsSettings,
    pub backend: BackendConfig,
}

/// A machine configuration as written to the DB.
#[derive(Serialize)]
struct StoredMachineConfiguration<'a> {
    version: u32,
    #[serde(flatten)]
    config: &'a MachineConfiguration,
}

/// The part of a stored machine configuration that decides how to read the rest.
#[derive(Deserialize)]
struct StoredVersion {
    version: Option<u32>,
}

/// The part of a configuration stored before version 2 that is kept: what has no default.
#[derive(Deserialize)]
struct LegacyMachineConfiguration {
    name: String,
    backend: BackendConfig,
}

impl MachineConfiguration {
    /// A configuration with every setting left at its default.
    pub fn new(name: String, backend: BackendConfig) -> Self {
        MachineConfiguration {
            name,
            queue_size: None,
            limit_check_interval_ms: None,
            min_session_time_ms: None,
            max_session_time_ms: None,
            default_task_time_limit_ms: None,
            max_task_time_limit_ms: None,
            max_clock_skew_ms: None,
            decay_half_time_ms: None,
            pulse_access: None,
            allow_exclusive_sessions: None,
            exclusive_session_alpha: None,
            allow_shared_sessions: None,
            shared_sessions: SharedSessionsSettings::default(),
            backend,
        }
    }

    /// The JSON to store in the DB.
    pub(crate) fn to_stored(&self) -> crate::Result<String> {
        serde_json::to_string(&StoredMachineConfiguration {
            version: MACHINE_CONFIG_VERSION,
            config: self,
        })
        .map_err(|e| RunnerError::GenericError(e.to_string()))
    }

    /// Reads a configuration stored in the DB. The returned flag is set if it was in an older
    /// format and got upgraded, so it should be stored again.
    pub(crate) fn from_stored(stored: &str) -> crate::Result<(Self, bool)> {
        // Serde errors may quote the stored values, which include the backend token.
        let invalid =
            |_| RunnerError::GenericError("Cannot parse machine configuration from DB".into());
        let StoredVersion { version } = serde_json::from_str(stored).map_err(invalid)?;
        match version {
            None | Some(1) => {
                let LegacyMachineConfiguration { name, backend } =
                    serde_json::from_str(stored).map_err(invalid)?;
                tracing::warn!(
                    machine = %name,
                    dropped = %legacy_settings(stored),
                    "machine configuration in an old format: all settings but the backend's are \
                     reset to the current defaults"
                );
                Ok((Self::new(name, backend), true))
            }
            Some(MACHINE_CONFIG_VERSION) => {
                Ok((serde_json::from_str(stored).map_err(invalid)?, false))
            }
            Some(version) => Err(RunnerError::GenericError(format!(
                "Unsupported machine configuration version {version}"
            ))),
        }
    }

    /// The settings in effect: the explicit ones, and defaults for the others.
    ///
    /// An explicit setting valid when it was given may conflict with a default changed since.
    /// The machine has to keep working then, so the lower limit gives way to the upper one.
    pub(crate) fn resolve(self) -> MachineConfig {
        let mut config = self.resolve_unchecked();
        config.min_session_time = config.min_session_time.min(config.max_session_time);
        config.default_task_time_limit = config
            .default_task_time_limit
            .min(config.max_task_time_limit);
        config
    }

    fn resolve_unchecked(&self) -> MachineConfig {
        let ms = |value: Option<u64>, default| Duration::from_millis(value.unwrap_or(default));
        MachineConfig {
            name: self.name.clone(),
            queue_size: self.queue_size.unwrap_or(DEFAULT_QUEUE_SIZE),
            decay_half_time: ms(self.decay_half_time_ms, DEFAULT_DECAY_HALF_TIME_MS),
            limit_check_interval: Duration::from_millis(
                self.limit_check_interval_ms
                    .unwrap_or(DEFAULT_LIMIT_CHECK_INTERVAL_MS)
                    .into(),
            ),
            min_session_time: ms(self.min_session_time_ms, DEFAULT_MIN_SESSION_TIME_MS),
            max_session_time: ms(self.max_session_time_ms, DEFAULT_MAX_SESSION_TIME_MS),
            default_task_time_limit: ms(
                self.default_task_time_limit_ms,
                DEFAULT_TASK_TIME_LIMIT_MS,
            ),
            max_task_time_limit: ms(self.max_task_time_limit_ms, DEFAULT_MAX_TASK_TIME_LIMIT_MS),
            max_clock_skew: ms(self.max_clock_skew_ms, DEFAULT_MAX_CLOCK_SKEW_MS),
            pulse_access: self.pulse_access.unwrap_or(DEFAULT_PULSE_ACCESS),
            allow_exclusive_sessions: self
                .allow_exclusive_sessions
                .unwrap_or(DEFAULT_ALLOW_EXCLUSIVE_SESSIONS),
            exclusive_session_alpha: self
                .exclusive_session_alpha
                .unwrap_or(DEFAULT_EXCLUSIVE_SESSION_ALPHA),
            allow_shared_sessions: self
                .allow_shared_sessions
                .unwrap_or(DEFAULT_ALLOW_SHARED_SESSIONS),
            shared_sessions: self.shared_sessions.resolve(),
            backend: self.backend.clone(),
        }
    }

    /// Rejects settings that can't work, also together with the defaults of those not given: an
    /// empty name, a zero queue size, a zero check/poll interval, a decay half-time below 1 ms,
    /// a minimum session time or a default task time limit above the maximum one, or an invalid
    /// range of shared session shares.
    pub fn validate(&self) -> crate::Result<()> {
        let invalid = |msg: &str| Err(RunnerError::InvalidMachineConfig(msg.to_string()));
        let config = self.resolve_unchecked();
        if config.name.trim().is_empty() {
            return invalid("name must not be empty");
        }
        if config.queue_size == 0 {
            return invalid("queue_size must be at least 1");
        }
        if config.limit_check_interval.is_zero() {
            return invalid("limit_check_interval must be positive");
        }
        if config.decay_half_time.is_zero() {
            return invalid("decay_half_time must be at least 1 ms");
        }
        if config.min_session_time > config.max_session_time {
            return invalid(&format!(
                "min_session_time ({:?}) must not exceed max_session_time ({:?})",
                config.min_session_time, config.max_session_time
            ));
        }
        if config.default_task_time_limit > config.max_task_time_limit {
            return invalid(&format!(
                "default_task_time_limit ({:?}) must not exceed max_task_time_limit ({:?})",
                config.default_task_time_limit, config.max_task_time_limit
            ));
        }
        if let BackendConfig::Iqm(iqm) = &config.backend
            && iqm.poll_interval.is_zero()
        {
            return invalid("poll_interval must be positive");
        }
        if let Err(msg) = validate_alpha(
            config.exclusive_session_alpha,
            "exclusive_session_alpha must be between 0 and 10",
        ) {
            return invalid(msg);
        }
        if let Err(msg) = config.shared_sessions.validate() {
            return invalid(msg);
        }
        Ok(())
    }
}

/// The settings dropped from a configuration in an old format, for the log, so that they can be
/// set again. Only numbers and booleans are listed (plus those in `shared_sessions`), never
/// strings, and nothing of the backend, which is kept and includes the token.
fn legacy_settings(stored: &str) -> String {
    let Ok(serde_json::Value::Object(mut fields)) = serde_json::from_str(stored) else {
        return String::new();
    };
    fields.retain(|key, value| {
        key != "version" && (value.is_number() || value.is_boolean() || key == "shared_sessions")
    });
    serde_json::Value::Object(fields).to_string()
}

/// An HTTP callback target. Tasks and sessions select it by `name`.
#[derive(Clone)]
pub struct NotifierConfiguration {
    pub name: String,
    /// URL to POST task/session events to.
    pub url: String,
    /// Included in every payload, if set.
    pub token: Option<String>,
}

// Written by hand so the token never reaches a log through `{:?}`. The URL is redacted as well:
// webhook URLs commonly embed a secret.
impl std::fmt::Debug for NotifierConfiguration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NotifierConfiguration")
            .field("name", &self.name)
            .field("url", &"<redacted>")
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

#[derive(Debug)]
pub struct RunnerConfiguration {
    pub machines: Vec<(MachineId, MachineConfiguration)>,
    pub notifiers: Vec<(NotifierId, NotifierConfiguration)>,
    /// How long a terminal task or a closed session stays in memory; afterwards it is served from
    /// the DB.
    pub task_retention: std::time::Duration,
    /// Maximum number of non-final tasks plus unclosed owned sessions a single user may have;
    /// further tasks and sessions are rejected.
    pub max_user_active_items: u32,
    /// Maximum total size of the payloads of a single user's non-final tasks, in bytes; submits
    /// that would exceed it are rejected.
    pub max_user_active_payload: u64,
}

#[cfg(test)]
mod tests {
    use super::MachineConfiguration;
    use super::NotifierConfiguration;
    use super::{SharedSessionsConfig, SharedSessionsSettings};
    use crate::IqmBackendConfig;
    use crate::backend::BackendConfig;
    use std::time::Duration;

    fn test_config() -> MachineConfiguration {
        MachineConfiguration::new("m".to_string(), BackendConfig::Test)
    }

    fn iqm_config(poll_interval: Duration) -> BackendConfig {
        BackendConfig::Iqm(IqmBackendConfig {
            url: "u".to_string(),
            token: "t".to_string(),
            machine_name: "n".to_string(),
            poll_interval,
        })
    }

    fn shared(min_share: u16, max_share: u16, share_step: u16) -> SharedSessionsSettings {
        SharedSessionsSettings {
            min_share: Some(min_share),
            max_share: Some(max_share),
            share_step: Some(share_step),
            alpha: None,
        }
    }

    fn assert_invalid(change: impl FnOnce(&mut MachineConfiguration), expected: &str) {
        let mut c = test_config();
        change(&mut c);
        let error = c.validate().unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
    }

    #[test]
    fn unset_settings_resolve_to_defaults() {
        assert!(test_config().validate().is_ok());
        let c = test_config().resolve();
        assert_eq!(c.queue_size, 4);
        assert_eq!(c.limit_check_interval, Duration::from_secs(2));
        assert_eq!(c.min_session_time, Duration::from_secs(10 * 60));
        assert_eq!(c.max_session_time, Duration::from_secs(2 * 60 * 60));
        assert_eq!(c.default_task_time_limit, Duration::from_secs(3 * 60));
        assert_eq!(c.max_task_time_limit, Duration::from_secs(3 * 60));
        assert_eq!(c.max_clock_skew, Duration::from_secs(4));
        assert_eq!(c.decay_half_time, Duration::from_secs(90 * 60));
        assert!(!c.pulse_access);
        assert!(!c.allow_exclusive_sessions);
        assert_eq!(c.exclusive_session_alpha, 1.0);
        assert!(!c.allow_shared_sessions);
        assert_eq!(
            c.shared_sessions,
            SharedSessionsConfig {
                min_share: 0,
                max_share: 1000,
                share_step: 100,
                alpha: 0.3,
            }
        );
    }

    #[test]
    fn only_explicit_settings_are_stored() {
        let stored = |c: &MachineConfiguration| -> serde_json::Value {
            serde_json::from_str(&c.to_stored().unwrap()).unwrap()
        };
        let mut c = test_config();
        assert_eq!(
            stored(&c),
            serde_json::json!({"version": 2, "name": "m", "backend": {"type": "test"}})
        );
        // A value equal to the default is still explicit.
        c.max_task_time_limit_ms = Some(super::DEFAULT_MAX_TASK_TIME_LIMIT_MS);
        c.allow_exclusive_sessions = Some(false);
        c.shared_sessions.max_share = Some(500);
        assert_eq!(
            stored(&c),
            serde_json::json!({
                "version": 2, "name": "m", "backend": {"type": "test"},
                "max_task_time_limit_ms": 180_000, "allow_exclusive_sessions": false,
                "shared_sessions": {"max_share": 500},
            })
        );
    }

    #[test]
    fn stored_settings_round_trip() {
        let mut c = test_config();
        c.queue_size = Some(7);
        c.limit_check_interval_ms = Some(1);
        c.min_session_time_ms = Some(2);
        c.max_session_time_ms = Some(3);
        c.default_task_time_limit_ms = Some(4);
        c.max_task_time_limit_ms = Some(5);
        c.max_clock_skew_ms = Some(6);
        c.decay_half_time_ms = Some(7);
        c.pulse_access = Some(true);
        c.allow_exclusive_sessions = Some(true);
        c.exclusive_session_alpha = Some(0.5);
        c.allow_shared_sessions = Some(true);
        c.shared_sessions = SharedSessionsSettings {
            alpha: Some(1.5),
            ..shared(200, 600, 200)
        };
        let stored = c.to_stored().unwrap();
        let (parsed, upgraded) = MachineConfiguration::from_stored(&stored).unwrap();
        assert!(!upgraded);
        assert_eq!(format!("{parsed:?}"), format!("{c:?}"));
    }

    #[test]
    fn null_settings_are_unset() {
        let (c, upgraded) = MachineConfiguration::from_stored(
            r#"{"version": 2, "name": "m", "queue_size": null, "backend": {"type": "test"},
                "shared_sessions": {"min_share": null}}"#,
        )
        .unwrap();
        assert!(!upgraded);
        assert_eq!(format!("{c:?}"), format!("{:?}", test_config()));
    }

    #[test]
    fn old_formats_keep_only_name_and_backend() {
        for version in ["", r#""version": 1,"#] {
            let stored = format!(
                r#"{{{version} "name": "m", "queue_size": 1, "session_check_interval_ms": 5000,
                    "max_task_time_limit_ms": 7200000, "pulse_access": true,
                    "allow_exclusive_sessions": true,
                    "shared_sessions": {{"min_share": 1, "max_share": 2, "share_step": 1}},
                    "notify": null, "backend": {{"type": "iqm", "url": "u", "token": "t",
                    "machine_name": "n", "check_interval": {{"secs": 1, "nanos": 0}}}}}}"#
            );
            let (parsed, upgraded) = MachineConfiguration::from_stored(&stored).unwrap();
            assert!(upgraded);
            let expected =
                MachineConfiguration::new("m".into(), iqm_config(Duration::from_secs(1)));
            // Compared as stored: the debug output hides the token.
            assert_eq!(parsed.to_stored().unwrap(), expected.to_stored().unwrap());
        }
    }

    #[test]
    fn dropped_settings_are_logged_without_secrets() {
        let dropped = super::legacy_settings(
            r#"{"version": 1, "name": "m", "queue_size": 7, "pulse_access": true,
                "notify": "https://secret", "backend": {"type": "iqm", "token": "secret"}}"#,
        );
        assert_eq!(dropped, r#"{"pulse_access":true,"queue_size":7}"#);
    }

    #[test]
    fn unsupported_config_version_is_rejected() {
        let stored = r#"{"version": 3, "name": "m", "backend": {"type": "test"}}"#;
        let error = MachineConfiguration::from_stored(stored)
            .unwrap_err()
            .to_string();
        assert!(error.contains("version 3"), "{error}");
    }

    #[test]
    fn invalid_stored_config_error_hides_values() {
        let stored = r#"{"version": 2, "name": "secret-value", "queue_size": "secret-value"}"#;
        let error = MachineConfiguration::from_stored(stored)
            .unwrap_err()
            .to_string();
        assert!(!error.contains("secret-value"), "{error}");
    }

    #[test]
    fn explicit_setting_conflicting_with_changed_default_still_resolves() {
        // Such settings are rejected when given, but the default may change afterwards.
        let mut c = test_config();
        c.min_session_time_ms = Some(super::DEFAULT_MAX_SESSION_TIME_MS + 1);
        c.default_task_time_limit_ms = Some(super::DEFAULT_MAX_TASK_TIME_LIMIT_MS + 1);
        assert!(c.validate().is_err());
        let c = c.resolve();
        assert_eq!(c.min_session_time, c.max_session_time);
        assert_eq!(c.default_task_time_limit, c.max_task_time_limit);
    }

    #[test]
    fn validate_shared_sessions() {
        for config in [
            shared(0, 1000, 100),
            shared(0, 500, 1),
            shared(1, 1000, 1),
            shared(200, 600, 100),
            shared(300, 900, 300),
        ] {
            let mut c = test_config();
            c.shared_sessions = config;
            assert!(c.validate().is_ok(), "{config:?}");
        }
        for config in [
            shared(0, 0, 100),
            shared(600, 500, 100),
            shared(100, 1100, 100),
            shared(100, 500, 0),
            shared(150, 500, 100),
            shared(100, 550, 100),
        ] {
            assert_invalid(|c| c.shared_sessions = config, "shared_sessions");
        }
        // Checked against the default step.
        assert_invalid(|c| c.shared_sessions.min_share = Some(150), "share_step");
    }

    #[test]
    fn shared_sessions_allow_shares_in_range_and_on_step() {
        let config = shared(200, 600, 100).resolve();
        for share in [200, 300, 600] {
            assert!(config.allows(share), "{share}");
        }
        for share in [0, 100, 250, 700, 1000] {
            assert!(!config.allows(share), "{share}");
        }
        let config = SharedSessionsSettings::default().resolve();
        assert!(config.allows(100) && config.allows(1000));
        assert!(!config.allows(0) && !config.allows(50));
    }

    #[test]
    fn validate_rejects_invalid_alpha() {
        for alpha in [-0.1, 10.5, f64::NAN, f64::INFINITY] {
            assert_invalid(|c| c.exclusive_session_alpha = Some(alpha), "alpha");
            assert_invalid(|c| c.shared_sessions.alpha = Some(alpha), "alpha");
        }
        let mut c = test_config();
        c.exclusive_session_alpha = Some(0.0);
        c.shared_sessions.alpha = Some(1.2);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validate_rejects_invalid_config() {
        assert_invalid(|c| c.name = " ".to_string(), "name");
        assert_invalid(|c| c.queue_size = Some(0), "queue_size");
        assert_invalid(|c| c.limit_check_interval_ms = Some(0), "limit_check");
        assert_invalid(|c| c.decay_half_time_ms = Some(0), "at least 1 ms");
        assert_invalid(|c| c.backend = iqm_config(Duration::ZERO), "poll_interval");
    }

    #[test]
    fn validate_time_limit_order() {
        let mut c = test_config();
        c.default_task_time_limit_ms = Some(1000);
        c.max_task_time_limit_ms = Some(1000);
        c.min_session_time_ms = Some(1000);
        c.max_session_time_ms = Some(1000);
        assert!(c.validate().is_ok());
        c.max_task_time_limit_ms = Some(999);
        let error = c.validate().unwrap_err().to_string();
        assert!(error.contains("max_task_time_limit"), "{error}");
        c.max_task_time_limit_ms = None;
        c.max_session_time_ms = Some(999);
        let error = c.validate().unwrap_err().to_string();
        assert!(error.contains("max_session_time"), "{error}");
        // Against the default minimum.
        assert_invalid(|c| c.max_session_time_ms = Some(1000), "min_session_time");
    }

    #[test]
    fn debug_output_hides_secrets() {
        let mut config = test_config();
        config.backend = BackendConfig::Iqm(IqmBackendConfig {
            url: "https://iqm.example".to_string(),
            token: "iqm-secret-token".to_string(),
            machine_name: "m".to_string(),
            poll_interval: Duration::from_secs(1),
        });
        let notifier = NotifierConfiguration {
            name: "n".to_string(),
            url: "https://hooks.example/secret-path".to_string(),
            token: Some("notifier-secret-token".to_string()),
        };
        let output = format!("{config:?} {:?} {notifier:?}", config.backend);
        for secret in ["iqm-secret-token", "notifier-secret-token", "secret-path"] {
            assert!(!output.contains(secret), "{output}");
        }
    }
}
