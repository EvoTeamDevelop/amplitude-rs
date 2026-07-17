use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::event::BaseEvent;
use crate::timeline::{Plugin, PluginType};

/// Default gap between events after which a new session starts
/// (5 minutes, matching Amplitude-Swift's `minTimeBetweenSessionsMillis`).
pub const DEFAULT_SESSION_TIMEOUT: Duration = Duration::from_secs(300);

/// Creates the session plugin plus a handle for app-lifecycle callbacks.
/// Register the plugin on the client builder; keep the handle to call
/// [`SessionHandle::on_foreground`] / [`SessionHandle::on_background`].
pub fn session(timeout: Duration) -> (SessionPlugin, SessionHandle) {
    let state = Arc::new(Mutex::new(SessionState {
        session_id: -1,
        last_activity_ms: 0,
        timeout_ms: timeout.as_millis() as i64,
    }));
    (
        SessionPlugin {
            state: state.clone(),
        },
        SessionHandle { state },
    )
}

struct SessionState {
    /// Millisecond timestamp of the session start; -1 before the first event.
    session_id: i64,
    last_activity_ms: i64,
    timeout_ms: i64,
}

impl SessionState {
    /// Returns the current session id, starting a new session when the gap
    /// since the last activity exceeds the timeout.
    fn touch(&mut self, now_ms: i64) -> i64 {
        if self.session_id < 0 || now_ms.saturating_sub(self.last_activity_ms) >= self.timeout_ms {
            self.session_id = now_ms;
        }
        self.last_activity_ms = now_ms;
        self.session_id
    }
}

/// Stamps `session_id` on events that don't set one explicitly.
pub struct SessionPlugin {
    state: Arc<Mutex<SessionState>>,
}

impl Plugin for SessionPlugin {
    fn plugin_type(&self) -> PluginType {
        PluginType::Before
    }

    fn execute(&self, mut event: BaseEvent) -> Option<BaseEvent> {
        if event.session_id.is_none() {
            // The client stamps `time` before plugins run.
            let now_ms = event.time.unwrap_or_else(crate::client::now_ms);
            let session_id = self
                .state
                .lock()
                .expect("amplitude session lock poisoned")
                .touch(now_ms);
            event.session_id = Some(session_id);
        }
        Some(event)
    }
}

/// App-lifecycle hook for session tracking; cheap to clone.
#[derive(Clone)]
pub struct SessionHandle {
    state: Arc<Mutex<SessionState>>,
}

impl SessionHandle {
    /// Call when the app enters the foreground; extends or renews the session.
    pub fn on_foreground(&self) {
        self.foreground_at(crate::client::now_ms());
    }

    /// Call when the app goes to the background so the timeout counts from
    /// the moment the user left, not from the last tracked event.
    pub fn on_background(&self) {
        self.background_at(crate::client::now_ms());
    }

    fn foreground_at(&self, now_ms: i64) {
        self.state
            .lock()
            .expect("amplitude session lock poisoned")
            .touch(now_ms);
    }

    fn background_at(&self, now_ms: i64) {
        self.state
            .lock()
            .expect("amplitude session lock poisoned")
            .last_activity_ms = now_ms;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plugin_with_timeout_ms(timeout_ms: u64) -> SessionPlugin {
        session(Duration::from_millis(timeout_ms)).0
    }

    fn event_at(time_ms: i64) -> BaseEvent {
        BaseEvent::new("test")
            .device_id("device-12345")
            .time(time_ms)
    }

    #[test]
    fn events_within_timeout_share_a_session() {
        let plugin = plugin_with_timeout_ms(1_000);
        let first = plugin.execute(event_at(10_000)).unwrap();
        let second = plugin.execute(event_at(10_500)).unwrap();
        assert_eq!(first.session_id, Some(10_000));
        assert_eq!(second.session_id, Some(10_000));
    }

    #[test]
    fn gap_beyond_timeout_starts_new_session() {
        let plugin = plugin_with_timeout_ms(1_000);
        plugin.execute(event_at(10_000)).unwrap();
        let later = plugin.execute(event_at(12_000)).unwrap();
        assert_eq!(later.session_id, Some(12_000));
    }

    #[test]
    fn explicit_session_id_is_kept() {
        let plugin = plugin_with_timeout_ms(1_000);
        let event = plugin.execute(event_at(10_000).session_id(42)).unwrap();
        assert_eq!(event.session_id, Some(42));
    }

    #[test]
    fn foreground_after_long_background_renews_session() {
        let (plugin, handle) = session(Duration::from_millis(1_000));
        let first = plugin.execute(event_at(10_000)).unwrap();
        assert_eq!(first.session_id, Some(10_000));

        handle.background_at(10_100);
        handle.foreground_at(12_000);

        let second = plugin.execute(event_at(12_500)).unwrap();
        assert_eq!(second.session_id, Some(12_000));
    }

    #[test]
    fn short_background_keeps_session() {
        let (plugin, handle) = session(Duration::from_millis(1_000));
        plugin.execute(event_at(10_000)).unwrap();

        handle.background_at(10_100);
        handle.foreground_at(10_500);

        let event = plugin.execute(event_at(10_600)).unwrap();
        assert_eq!(event.session_id, Some(10_000));
    }
}
