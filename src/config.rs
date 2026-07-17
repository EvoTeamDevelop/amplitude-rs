use std::time::Duration;

const US_SERVER_URL: &str = "https://api2.amplitude.com/2/httpapi";
const US_BATCH_URL: &str = "https://api2.amplitude.com/batch";
const EU_SERVER_URL: &str = "https://api.eu.amplitude.com/2/httpapi";
const EU_BATCH_URL: &str = "https://api.eu.amplitude.com/batch";

/// Amplitude data-residency zone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ServerZone {
    #[default]
    Us,
    Eu,
}

/// Client configuration. Defaults mirror the official Go SDK.
#[derive(Clone, Debug)]
pub struct Config {
    pub api_key: String,
    pub server_zone: ServerZone,
    /// Overrides the zone-derived endpoint when set (e.g. a proxy).
    pub server_url: Option<String>,
    /// Use the batch API endpoint (higher throughput, relaxed rate limits).
    pub use_batch: bool,
    /// Flush when this many events are queued.
    pub flush_queue_size: usize,
    /// Flush at least this often.
    pub flush_interval: Duration,
    /// Max upload attempts per batch before dropping it.
    pub flush_max_retries: u32,
    /// Base delay for exponential backoff between retries.
    pub retry_base_interval: Duration,
    /// Delay after a 429 (throttled) response.
    pub retry_throttled_interval: Duration,
    /// Max pending events held in storage; oldest are evicted beyond this.
    pub max_storage_capacity: usize,
    pub connection_timeout: Duration,
    /// When true, all events are silently discarded.
    pub opt_out: bool,
    /// Overrides Amplitude's minimum length (5) for `user_id` / `device_id`.
    pub min_id_length: Option<usize>,
}

impl Config {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            server_zone: ServerZone::Us,
            server_url: None,
            use_batch: false,
            flush_queue_size: 200,
            flush_interval: Duration::from_secs(10),
            flush_max_retries: 12,
            retry_base_interval: Duration::from_millis(100),
            retry_throttled_interval: Duration::from_secs(30),
            max_storage_capacity: 20_000,
            connection_timeout: Duration::from_secs(10),
            opt_out: false,
            min_id_length: None,
        }
    }

    pub fn min_id_length(mut self, length: usize) -> Self {
        self.min_id_length = Some(length);
        self
    }

    pub fn server_zone(mut self, zone: ServerZone) -> Self {
        self.server_zone = zone;
        self
    }

    pub fn server_url(mut self, url: impl Into<String>) -> Self {
        self.server_url = Some(url.into());
        self
    }

    pub fn use_batch(mut self, use_batch: bool) -> Self {
        self.use_batch = use_batch;
        self
    }

    pub fn flush_queue_size(mut self, size: usize) -> Self {
        self.flush_queue_size = size;
        self
    }

    pub fn flush_interval(mut self, interval: Duration) -> Self {
        self.flush_interval = interval;
        self
    }

    pub fn opt_out(mut self, opt_out: bool) -> Self {
        self.opt_out = opt_out;
        self
    }

    /// Resolved upload endpoint for this configuration.
    pub fn endpoint(&self) -> &str {
        if let Some(url) = &self.server_url {
            return url;
        }
        match (self.server_zone, self.use_batch) {
            (ServerZone::Us, false) => US_SERVER_URL,
            (ServerZone::Us, true) => US_BATCH_URL,
            (ServerZone::Eu, false) => EU_SERVER_URL,
            (ServerZone::Eu, true) => EU_BATCH_URL,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_go_sdk() {
        let config = Config::new("test-key");
        assert_eq!(config.flush_queue_size, 200);
        assert_eq!(config.flush_interval, Duration::from_secs(10));
        assert_eq!(config.flush_max_retries, 12);
        assert_eq!(config.retry_base_interval, Duration::from_millis(100));
        assert_eq!(config.retry_throttled_interval, Duration::from_secs(30));
        assert_eq!(config.max_storage_capacity, 20_000);
        assert_eq!(config.connection_timeout, Duration::from_secs(10));
        assert!(!config.use_batch);
        assert!(!config.opt_out);
    }

    #[test]
    fn endpoint_per_zone_and_mode() {
        let config = Config::new("k");
        assert_eq!(config.endpoint(), "https://api2.amplitude.com/2/httpapi");

        let config = Config::new("k").use_batch(true);
        assert_eq!(config.endpoint(), "https://api2.amplitude.com/batch");

        let config = Config::new("k").server_zone(ServerZone::Eu);
        assert_eq!(config.endpoint(), "https://api.eu.amplitude.com/2/httpapi");

        let config = Config::new("k").server_zone(ServerZone::Eu).use_batch(true);
        assert_eq!(config.endpoint(), "https://api.eu.amplitude.com/batch");
    }

    #[test]
    fn custom_server_url_wins() {
        let config = Config::new("k")
            .server_zone(ServerZone::Eu)
            .use_batch(true)
            .server_url("http://localhost:8080/events");
        assert_eq!(config.endpoint(), "http://localhost:8080/events");
    }
}
