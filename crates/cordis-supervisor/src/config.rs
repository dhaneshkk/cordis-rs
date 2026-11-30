//! Supervision settings for one plugin.

use ash_flare::RestartStrategy;
use std::time::Duration;

/// How a plugin's tasks are supervised.
///
/// Two levels, as in OTP:
///
/// 1. **Task level** (ash-flare): a failed or panicking task is restarted
///    according to [`strategy`](Self::strategy), with exponential backoff.
///    More than [`max_restarts`](Self::max_restarts) restarts within
///    [`restart_window`](Self::restart_window) makes the plugin's supervisor
///    give up (escalate).
/// 2. **Plugin level** (Cordis): an escalation restarts the plugin — the
///    attached [`FiberHandle`](cordis_core::FiberHandle) re-applies it, which
///    starts a fresh supervisor. More than
///    [`plugin_max_restarts`](Self::plugin_max_restarts) escalations within
///    [`plugin_restart_window`](Self::plugin_restart_window) make the next
///    [`PluginSupervisor::start`](crate::PluginSupervisor::start) fail, which
///    parks the Fiber `Failed`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisionConfig {
    /// Which tasks restart when one fails.
    pub strategy: RestartStrategy,
    /// Task restarts allowed within [`restart_window`](Self::restart_window).
    pub max_restarts: usize,
    /// Sliding window for [`max_restarts`](Self::max_restarts); whole seconds
    /// (ash-flare's resolution).
    pub restart_window: Duration,
    /// Delay before the first restart of a failing task.
    pub backoff_initial: Duration,
    /// Upper bound of the doubling restart delay.
    pub backoff_max: Duration,
    /// Time each task gets to stop (including its `on_stop` hook) before it
    /// is aborted.
    pub shutdown_timeout: Duration,
    /// Worker threads of the plugin's own Tokio runtime.
    pub worker_threads: usize,
    /// Plugin restarts (escalations) allowed within
    /// [`plugin_restart_window`](Self::plugin_restart_window).
    pub plugin_max_restarts: usize,
    /// Sliding window for [`plugin_max_restarts`](Self::plugin_max_restarts).
    pub plugin_restart_window: Duration,
}

impl Default for SupervisionConfig {
    fn default() -> Self {
        Self {
            strategy: RestartStrategy::OneForOne,
            max_restarts: 3,
            restart_window: Duration::from_secs(5),
            backoff_initial: Duration::from_millis(100),
            backoff_max: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
            worker_threads: 2,
            plugin_max_restarts: 3,
            plugin_restart_window: Duration::from_secs(60),
        }
    }
}

/// A rejected supervision setting.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid supervision config: {0}")]
pub struct InvalidSupervisionConfig(pub String);

#[cfg(feature = "json")]
mod json {
    use super::{InvalidSupervisionConfig, SupervisionConfig};
    use ash_flare::RestartStrategy;
    use serde_json::Value;
    use std::time::Duration;

    const KEYS: [&str; 9] = [
        "strategy",
        "max_restarts",
        "restart_window_secs",
        "backoff_initial_ms",
        "backoff_max_ms",
        "shutdown_timeout_ms",
        "worker_threads",
        "plugin_max_restarts",
        "plugin_restart_window_secs",
    ];

    fn invalid(message: impl Into<String>) -> InvalidSupervisionConfig {
        InvalidSupervisionConfig(message.into())
    }

    fn count(
        map: &serde_json::Map<String, Value>,
        key: &str,
    ) -> Result<Option<u64>, InvalidSupervisionConfig> {
        match map.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => value.as_u64().map(Some).ok_or_else(|| {
                invalid(format!("supervision.{key} must be a non-negative integer"))
            }),
        }
    }

    fn usize_of(value: u64, key: &str) -> Result<usize, InvalidSupervisionConfig> {
        usize::try_from(value).map_err(|_| invalid(format!("supervision.{key} is too large")))
    }

    impl SupervisionConfig {
        /// Read settings from a JSON value, typically the `supervision` key of
        /// a Loader entry's config:
        ///
        /// ```json
        /// { "supervision": {
        ///     "strategy": "one_for_one",
        ///     "max_restarts": 5, "restart_window_secs": 10,
        ///     "backoff_initial_ms": 100, "backoff_max_ms": 5000,
        ///     "shutdown_timeout_ms": 2000, "worker_threads": 2,
        ///     "plugin_max_restarts": 3, "plugin_restart_window_secs": 60 } }
        /// ```
        ///
        /// `null` yields the defaults; missing keys keep theirs.
        ///
        /// # Errors
        ///
        /// A non-object value, an unknown key (to catch typos), a negative or
        /// non-integer number, an unknown strategy, or zero `worker_threads`.
        pub fn from_json(value: &Value) -> Result<Self, InvalidSupervisionConfig> {
            let mut config = Self::default();
            let map = match value {
                Value::Null => return Ok(config),
                Value::Object(map) => map,
                _ => return Err(invalid("supervision must be an object")),
            };
            if let Some(unknown) = map.keys().find(|key| !KEYS.contains(&key.as_str())) {
                return Err(invalid(format!(
                    "unknown supervision key `{unknown}` (expected one of: {})",
                    KEYS.join(", ")
                )));
            }
            match map.get("strategy") {
                None | Some(Value::Null) => {}
                Some(Value::String(strategy)) => {
                    config.strategy = match strategy.as_str() {
                        "one_for_one" => RestartStrategy::OneForOne,
                        "one_for_all" => RestartStrategy::OneForAll,
                        "rest_for_one" => RestartStrategy::RestForOne,
                        other => {
                            return Err(invalid(format!(
                                "unknown supervision.strategy `{other}` \
                                 (expected one_for_one, one_for_all or rest_for_one)"
                            )));
                        }
                    };
                }
                Some(_) => return Err(invalid("supervision.strategy must be a string")),
            }
            if let Some(value) = count(map, "max_restarts")? {
                config.max_restarts = usize_of(value, "max_restarts")?;
            }
            if let Some(value) = count(map, "restart_window_secs")? {
                config.restart_window = Duration::from_secs(value);
            }
            if let Some(value) = count(map, "backoff_initial_ms")? {
                config.backoff_initial = Duration::from_millis(value);
            }
            if let Some(value) = count(map, "backoff_max_ms")? {
                config.backoff_max = Duration::from_millis(value);
            }
            if let Some(value) = count(map, "shutdown_timeout_ms")? {
                config.shutdown_timeout = Duration::from_millis(value);
            }
            if let Some(value) = count(map, "worker_threads")? {
                config.worker_threads = usize_of(value, "worker_threads")?;
                if config.worker_threads == 0 {
                    return Err(invalid("supervision.worker_threads must be at least 1"));
                }
            }
            if let Some(value) = count(map, "plugin_max_restarts")? {
                config.plugin_max_restarts = usize_of(value, "plugin_max_restarts")?;
            }
            if let Some(value) = count(map, "plugin_restart_window_secs")? {
                config.plugin_restart_window = Duration::from_secs(value);
            }
            Ok(config)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::SupervisionConfig;
        use ash_flare::RestartStrategy;
        use serde_json::json;
        use std::time::Duration;

        #[test]
        fn null_is_default() {
            assert_eq!(
                SupervisionConfig::from_json(&json!(null)).unwrap(),
                SupervisionConfig::default()
            );
        }

        #[test]
        fn reads_every_key() {
            let config = SupervisionConfig::from_json(&json!({
                "strategy": "rest_for_one", "max_restarts": 5, "restart_window_secs": 10,
                "backoff_initial_ms": 50, "backoff_max_ms": 900, "shutdown_timeout_ms": 700,
                "worker_threads": 1, "plugin_max_restarts": 2, "plugin_restart_window_secs": 30
            }))
            .unwrap();
            assert_eq!(config.strategy, RestartStrategy::RestForOne);
            assert_eq!(config.max_restarts, 5);
            assert_eq!(config.restart_window, Duration::from_secs(10));
            assert_eq!(config.backoff_initial, Duration::from_millis(50));
            assert_eq!(config.backoff_max, Duration::from_millis(900));
            assert_eq!(config.shutdown_timeout, Duration::from_millis(700));
            assert_eq!(config.worker_threads, 1);
            assert_eq!(config.plugin_max_restarts, 2);
            assert_eq!(config.plugin_restart_window, Duration::from_secs(30));
        }

        #[test]
        fn rejects_typos_bad_values_and_zero_threads() {
            assert!(SupervisionConfig::from_json(&json!({"max_restart": 1})).is_err());
            assert!(SupervisionConfig::from_json(&json!({"max_restarts": -1})).is_err());
            assert!(SupervisionConfig::from_json(&json!({"strategy": "one_for_none"})).is_err());
            assert!(SupervisionConfig::from_json(&json!({"worker_threads": 0})).is_err());
            assert!(SupervisionConfig::from_json(&json!([1])).is_err());
        }
    }
}
