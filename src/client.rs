use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, oneshot};

use crate::LIBRARY;
use crate::config::Config;
use crate::event::{BaseEvent, Identify, Revenue};
use crate::flusher::{Command, Worker};
use crate::storage::{InMemoryStorage, Storage};
use crate::timeline::{Plugin, Timeline};
use crate::transport::{HttpTransport, ReqwestTransport, TransportError};
use crate::uploader::Uploader;

/// Amplitude client. Cheap to clone; all clones share one queue and flusher.
///
/// `track` is synchronous and safe to call from any thread (including Dioxus
/// event handlers); uploads happen on a dedicated background thread.
/// Dropping the last clone triggers a final flush without blocking; call
/// [`Amplitude::shutdown`] to wait for it.
#[derive(Clone)]
pub struct Amplitude {
    inner: Arc<Inner>,
}

struct Inner {
    opt_out: bool,
    flush_queue_size: usize,
    timeline: Timeline,
    storage: Arc<dyn Storage>,
    commands: mpsc::UnboundedSender<Command>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::Shutdown(None));
    }
}

pub struct AmplitudeBuilder {
    config: Config,
    timeline: Timeline,
    storage: Option<Arc<dyn Storage>>,
}

impl AmplitudeBuilder {
    pub fn plugin(mut self, plugin: impl Plugin + 'static) -> Self {
        self.timeline.add(Box::new(plugin));
        self
    }

    /// Replaces the default in-memory storage (e.g. with file-backed storage).
    pub fn storage(mut self, storage: Arc<dyn Storage>) -> Self {
        self.storage = Some(storage);
        self
    }

    pub fn build(self) -> Result<Amplitude, TransportError> {
        let transport = ReqwestTransport::new(&self.config)?;
        Ok(Amplitude::start(
            self.config,
            self.timeline,
            self.storage,
            transport,
        ))
    }
}

impl Amplitude {
    pub fn new(config: Config) -> Result<Self, TransportError> {
        Self::builder(config).build()
    }

    pub fn builder(config: Config) -> AmplitudeBuilder {
        AmplitudeBuilder {
            config,
            timeline: Timeline::default(),
            storage: None,
        }
    }

    fn start<T: HttpTransport + 'static>(
        config: Config,
        timeline: Timeline,
        storage: Option<Arc<dyn Storage>>,
        transport: T,
    ) -> Self {
        let storage =
            storage.unwrap_or_else(|| Arc::new(InMemoryStorage::new(config.max_storage_capacity)));
        let (commands, receiver) = mpsc::unbounded_channel();
        Worker {
            storage: storage.clone(),
            uploader: Uploader::new(transport, &config),
            flush_interval: config.flush_interval,
            flush_queue_size: config.flush_queue_size,
        }
        .spawn(receiver);
        Self {
            inner: Arc::new(Inner {
                opt_out: config.opt_out,
                flush_queue_size: config.flush_queue_size,
                timeline,
                storage,
                commands,
            }),
        }
    }

    /// Queues an event for upload. Invalid events (no `user_id`/`device_id`
    /// or empty `event_type`) are dropped with a warning.
    pub fn track(&self, event: BaseEvent) {
        if self.inner.opt_out {
            return;
        }
        let mut event = event;
        stamp_defaults(&mut event);
        let Some(event) = self.inner.timeline.process(event) else {
            return;
        };
        if !event.is_valid() {
            tracing::warn!(
                "dropping invalid amplitude event '{}': needs a non-empty event_type and a user_id or device_id",
                event.event_type
            );
            return;
        }
        self.inner.storage.push(event);
        if self.inner.storage.len() >= self.inner.flush_queue_size {
            let _ = self.inner.commands.send(Command::CheckQueue);
        }
    }

    /// Applies user-property operations for a user.
    pub fn identify(&self, user_id: impl Into<String>, identify: Identify) {
        if identify.is_empty() {
            tracing::warn!("skipping empty amplitude identify");
            return;
        }
        self.track(identify.into_event().user_id(user_id));
    }

    /// Tracks a revenue event for a user.
    pub fn revenue(&self, user_id: impl Into<String>, revenue: Revenue) {
        if !revenue.is_valid() {
            tracing::warn!("skipping invalid amplitude revenue event: needs a price or revenue");
            return;
        }
        self.track(revenue.into_event().user_id(user_id));
    }

    /// Uploads everything queued and waits for completion.
    pub async fn flush(&self) {
        let (ack, done) = oneshot::channel();
        if self.inner.commands.send(Command::Flush(Some(ack))).is_ok() {
            let _ = done.await;
        }
    }

    /// Fire-and-forget flush for sync contexts (e.g. an app-lifecycle
    /// callback when the app goes to the background).
    pub fn flush_nowait(&self) {
        let _ = self.inner.commands.send(Command::Flush(None));
    }

    /// Final flush and worker stop, waiting for completion. Events tracked
    /// after this are never uploaded.
    pub async fn shutdown(&self) {
        let (ack, done) = oneshot::channel();
        if self
            .inner
            .commands
            .send(Command::Shutdown(Some(ack)))
            .is_ok()
        {
            let _ = done.await;
        }
    }
}

/// Milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

fn stamp_defaults(event: &mut BaseEvent) {
    if event.time.is_none() {
        event.time = Some(now_ms());
    }
    if event.insert_id.is_none() {
        event.insert_id = Some(uuid::Uuid::new_v4().to_string());
    }
    if event.library.is_none() {
        event.library = Some(LIBRARY.to_string());
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::*;
    use crate::test_support::{Received, spawn_mock_server};
    use crate::timeline::PluginType;

    fn test_client(server_url: &str) -> Amplitude {
        test_builder(server_url).build().unwrap()
    }

    fn test_builder(server_url: &str) -> AmplitudeBuilder {
        let mut config = Config::new("test-api-key").server_url(server_url);
        config.flush_interval = Duration::from_millis(20);
        config.flush_queue_size = 100;
        Amplitude::builder(config)
    }

    async fn wait_for_requests(received: &Received, count: usize) -> Vec<Value> {
        for _ in 0..400 {
            if received.lock().unwrap().len() >= count {
                return received.lock().unwrap().clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("mock server never received {count} request(s)");
    }

    #[tokio::test]
    async fn track_and_flush_delivers_stamped_events() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let client = test_client(&url);

        client.track(BaseEvent::new("word_learned").user_id("user-12345"));
        client.flush().await;

        let requests = wait_for_requests(&received, 1).await;
        let event = &requests[0]["events"][0];
        assert_eq!(event["event_type"], "word_learned");
        assert_eq!(event["library"], crate::LIBRARY);
        assert!(event["time"].as_i64().unwrap() > 0);
        assert!(!event["insert_id"].as_str().unwrap().is_empty());
    }

    #[tokio::test]
    async fn flushes_automatically_when_queue_threshold_reached() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let mut config = Config::new("test-api-key").server_url(&url);
        config.flush_interval = Duration::from_secs(3600);
        config.flush_queue_size = 3;
        let client = Amplitude::new(config).unwrap();

        for index in 0..3 {
            client.track(BaseEvent::new(format!("event_{index}")).user_id("user-12345"));
        }

        let requests = wait_for_requests(&received, 1).await;
        assert_eq!(requests[0]["events"].as_array().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn interval_flushes_without_manual_flush() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let client = test_client(&url);

        client.track(BaseEvent::new("tick").user_id("user-12345"));

        let requests = wait_for_requests(&received, 1).await;
        assert_eq!(requests[0]["events"][0]["event_type"], "tick");
    }

    #[tokio::test]
    async fn opt_out_drops_everything() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let mut config = Config::new("test-api-key").server_url(&url).opt_out(true);
        config.flush_interval = Duration::from_millis(20);
        let client = Amplitude::new(config).unwrap();

        client.track(BaseEvent::new("secret").user_id("user-12345"));
        client.flush().await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(received.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn invalid_events_are_dropped() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let client = test_client(&url);

        client.track(BaseEvent::new("no_identity"));
        client.flush().await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(received.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn identify_and_revenue_produce_reserved_events() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let client = test_client(&url);

        client.identify("user-12345", Identify::new().set("plan", "premium"));
        client.revenue(
            "user-12345",
            Revenue::new(4.99).product_id("premium_monthly"),
        );
        client.flush().await;

        let requests = wait_for_requests(&received, 1).await;
        let events = requests[0]["events"].as_array().unwrap();
        assert_eq!(events[0]["event_type"], "$identify");
        assert_eq!(
            events[0]["user_properties"],
            json!({ "$set": { "plan": "premium" } })
        );
        assert_eq!(events[1]["event_type"], "revenue_amount");
        assert_eq!(events[1]["event_properties"]["$price"], 4.99);
    }

    struct StampPlatform;
    impl Plugin for StampPlatform {
        fn execute(&self, mut event: BaseEvent) -> Option<BaseEvent> {
            event.platform = Some("test-platform".to_string());
            Some(event)
        }
    }

    struct DropSecrets;
    impl Plugin for DropSecrets {
        fn plugin_type(&self) -> PluginType {
            PluginType::Before
        }
        fn execute(&self, event: BaseEvent) -> Option<BaseEvent> {
            (event.event_type != "secret").then_some(event)
        }
    }

    #[tokio::test]
    async fn plugins_enrich_and_filter() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let client = test_builder(&url)
            .plugin(DropSecrets)
            .plugin(StampPlatform)
            .build()
            .unwrap();

        client.track(BaseEvent::new("secret").user_id("user-12345"));
        client.track(BaseEvent::new("kept").user_id("user-12345"));
        client.flush().await;

        let requests = wait_for_requests(&received, 1).await;
        let events = requests[0]["events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["event_type"], "kept");
        assert_eq!(events[0]["platform"], "test-platform");
    }

    #[tokio::test]
    async fn flush_nowait_triggers_upload() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let mut config = Config::new("test-api-key").server_url(&url);
        config.flush_interval = Duration::from_secs(3600);
        let client = Amplitude::new(config).unwrap();

        client.track(BaseEvent::new("background_event").user_id("user-12345"));
        client.flush_nowait();

        let requests = wait_for_requests(&received, 1).await;
        assert_eq!(requests[0]["events"][0]["event_type"], "background_event");
    }

    #[tokio::test]
    async fn shutdown_flushes_pending_events() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let mut config = Config::new("test-api-key").server_url(&url);
        config.flush_interval = Duration::from_secs(3600);
        let client = Amplitude::new(config).unwrap();

        client.track(BaseEvent::new("last_event").user_id("user-12345"));
        client.shutdown().await;

        let requests = wait_for_requests(&received, 1).await;
        assert_eq!(requests[0]["events"][0]["event_type"], "last_event");
    }
}
