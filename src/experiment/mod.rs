//! Amplitude Experiment: feature flags and A/B tests via remote evaluation.
//!
//! Two usage modes on one client:
//! - **Client profile** (mobile/desktop apps): [`ExperimentClient::fetch`]
//!   once per launch/login refreshes a single-user cache;
//!   [`ExperimentClient::variant`] is a sync cache read that never blocks,
//!   with `$exposure` events tracked through the analytics client. Attach a
//!   [`VariantStore`] to persist variants for offline launches.
//! - **Server profile** (backends): [`ExperimentClient::variants_for`]
//!   evaluates any user with a per-user TTL cache and stale-on-error
//!   fallback, so an Amplitude outage can never break a request path.

mod fetch;
mod store;
mod user;
mod variant;

pub use fetch::FetchError;
#[cfg(feature = "client")]
pub use store::FileVariantStore;
pub use store::VariantStore;
pub use user::ExperimentUser;
pub use variant::Variant;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::client::Amplitude;
use crate::config::ServerZone;
use crate::event::BaseEvent;
use crate::transport::TransportError;
use fetch::Fetcher;

const US_VARDATA_URL: &str = "https://api.lab.amplitude.com/v1/vardata";
const EU_VARDATA_URL: &str = "https://api.lab.eu.amplitude.com/v1/vardata";

/// Reserved event type for experiment exposure tracking.
pub const EXPOSURE_EVENT: &str = "$exposure";

/// Variants for one user plus when they were fetched.
type CachedVariants = (Instant, HashMap<String, Variant>);

#[derive(Clone, Debug)]
pub struct ExperimentConfig {
    /// Deployment key ("client" deployment for apps, "server" for backends).
    /// An empty key disables the client (no requests, `None` variants).
    pub deployment_key: String,
    pub server_zone: ServerZone,
    /// Overrides the zone-derived endpoint when set (e.g. tests/proxy).
    pub server_url: Option<String>,
    pub fetch_timeout: Duration,
    /// Retries per fetch on transient failures (5xx/429/network).
    pub fetch_retries: u32,
    pub retry_base_interval: Duration,
    /// How long per-user results from `variants_for` stay fresh.
    pub user_cache_ttl: Duration,
    pub user_cache_capacity: usize,
}

impl ExperimentConfig {
    pub fn new(deployment_key: impl Into<String>) -> Self {
        Self {
            deployment_key: deployment_key.into(),
            server_zone: ServerZone::Us,
            server_url: None,
            fetch_timeout: Duration::from_secs(10),
            fetch_retries: 4,
            retry_base_interval: Duration::from_millis(500),
            user_cache_ttl: Duration::from_secs(300),
            user_cache_capacity: 10_000,
        }
    }

    pub fn server_zone(mut self, zone: ServerZone) -> Self {
        self.server_zone = zone;
        self
    }

    pub fn server_url(mut self, url: impl Into<String>) -> Self {
        self.server_url = Some(url.into());
        self
    }

    pub fn user_cache_ttl(mut self, ttl: Duration) -> Self {
        self.user_cache_ttl = ttl;
        self
    }

    pub fn endpoint(&self) -> &str {
        if let Some(url) = &self.server_url {
            return url;
        }
        match self.server_zone {
            ServerZone::Us => US_VARDATA_URL,
            ServerZone::Eu => EU_VARDATA_URL,
        }
    }
}

/// Experiment client; cheap to clone, all clones share the caches.
#[derive(Clone)]
pub struct ExperimentClient {
    inner: Arc<Inner>,
}

struct Inner {
    disabled: bool,
    fetcher: Fetcher,
    user_cache_ttl: Duration,
    user_cache_capacity: usize,
    /// Single-user cache (client profile), refreshed by `fetch`.
    current: Mutex<HashMap<String, Variant>>,
    current_user: Mutex<Option<ExperimentUser>>,
    /// Per-user cache (server profile), used by `variants_for`.
    user_cache: Mutex<HashMap<String, CachedVariants>>,
    store: Option<Box<dyn VariantStore>>,
    analytics: Option<Amplitude>,
    /// flag:variant pairs already exposed since the last fetch.
    exposed: Mutex<HashSet<String>>,
}

pub struct ExperimentBuilder {
    config: ExperimentConfig,
    store: Option<Box<dyn VariantStore>>,
    analytics: Option<Amplitude>,
}

impl ExperimentBuilder {
    /// Analytics client used to track `$exposure` events (client profile).
    pub fn analytics(mut self, client: Amplitude) -> Self {
        self.analytics = Some(client);
        self
    }

    /// Persistence for the single-user cache (client profile).
    pub fn store(mut self, store: impl VariantStore + 'static) -> Self {
        self.store = Some(Box::new(store));
        self
    }

    pub fn build(self) -> Result<ExperimentClient, TransportError> {
        let http = reqwest::Client::builder()
            .timeout(self.config.fetch_timeout)
            .build()
            .map_err(TransportError::ClientBuild)?;
        let current = self
            .store
            .as_ref()
            .map(|store| store.load())
            .unwrap_or_default();
        Ok(ExperimentClient {
            inner: Arc::new(Inner {
                disabled: self.config.deployment_key.is_empty(),
                fetcher: Fetcher::new(
                    http,
                    self.config.endpoint().to_string(),
                    self.config.deployment_key.clone(),
                    self.config.fetch_retries,
                    self.config.retry_base_interval,
                ),
                user_cache_ttl: self.config.user_cache_ttl,
                user_cache_capacity: self.config.user_cache_capacity,
                current: Mutex::new(current),
                current_user: Mutex::new(None),
                user_cache: Mutex::new(HashMap::new()),
                store: self.store,
                analytics: self.analytics,
                exposed: Mutex::new(HashSet::new()),
            }),
        })
    }
}

impl ExperimentClient {
    pub fn new(config: ExperimentConfig) -> Result<Self, TransportError> {
        Self::builder(config).build()
    }

    pub fn builder(config: ExperimentConfig) -> ExperimentBuilder {
        ExperimentBuilder {
            config,
            store: None,
            analytics: None,
        }
    }

    /// Client profile: refresh the single-user cache from the server.
    /// On failure the previous (possibly persisted) cache stays in place.
    pub async fn fetch(&self, user: &ExperimentUser) -> Result<(), FetchError> {
        if self.inner.disabled {
            return Ok(());
        }
        let variants = self.inner.fetcher.fetch(user).await?;
        tracing::debug!("fetched {} experiment variants", variants.len());
        if let Some(store) = &self.inner.store {
            store.save(&variants);
        }
        *lock(&self.inner.current) = variants;
        *lock(&self.inner.current_user) = Some(user.clone());
        lock(&self.inner.exposed).clear();
        Ok(())
    }

    /// Cached variant lookup; tracks `$exposure` (once per assignment)
    /// when an analytics client is attached.
    pub fn variant(&self, flag_key: &str) -> Option<Variant> {
        let variant = self.peek(flag_key)?;
        self.track_exposure(flag_key, &variant);
        Some(variant)
    }

    /// Cached variant lookup without exposure tracking.
    pub fn peek(&self, flag_key: &str) -> Option<Variant> {
        lock(&self.inner.current).get(flag_key).cloned()
    }

    /// True when the flag resolves to an enabled variant. Tracks exposure.
    pub fn is_on(&self, flag_key: &str) -> bool {
        self.variant(flag_key)
            .is_some_and(|variant| variant.is_on())
    }

    /// All currently cached variants (no exposure tracking).
    pub fn all(&self) -> HashMap<String, Variant> {
        lock(&self.inner.current).clone()
    }

    /// Explicitly track an exposure for a cached flag.
    pub fn exposure(&self, flag_key: &str) {
        if let Some(variant) = self.peek(flag_key) {
            self.track_exposure(flag_key, &variant);
        }
    }

    /// Server profile: variants for an arbitrary user, cached per user for
    /// `user_cache_ttl`. Falls back to the last known (stale) result on
    /// fetch failure, or an empty map — never an error.
    pub async fn variants_for(&self, user: &ExperimentUser) -> HashMap<String, Variant> {
        if self.inner.disabled {
            return HashMap::new();
        }
        let key = user.cache_key();
        let stale = {
            let cache = lock(&self.inner.user_cache);
            if let Some((fetched_at, variants)) = cache.get(&key) {
                if fetched_at.elapsed() < self.inner.user_cache_ttl {
                    return variants.clone();
                }
                Some(variants.clone())
            } else {
                None
            }
        };
        match self.inner.fetcher.fetch(user).await {
            Ok(variants) => {
                let mut cache = lock(&self.inner.user_cache);
                if cache.len() >= self.inner.user_cache_capacity {
                    evict(
                        &mut cache,
                        self.inner.user_cache_ttl,
                        self.inner.user_cache_capacity,
                    );
                }
                cache.insert(key, (Instant::now(), variants.clone()));
                variants
            }
            Err(error) => {
                tracing::warn!("variant fetch failed, serving cached/default: {error}");
                stale.unwrap_or_default()
            }
        }
    }

    /// Server convenience: one flag for one user id.
    pub async fn variant_for_user(&self, user_id: &str, flag_key: &str) -> Option<Variant> {
        self.variants_for(&ExperimentUser::with_user_id(user_id))
            .await
            .get(flag_key)
            .cloned()
    }

    fn track_exposure(&self, flag_key: &str, variant: &Variant) {
        let Some(analytics) = &self.inner.analytics else {
            return;
        };
        if !lock(&self.inner.exposed).insert(format!("{flag_key}:{}", variant.key)) {
            return;
        }
        let mut properties = serde_json::Map::new();
        properties.insert("flag_key".to_string(), flag_key.into());
        properties.insert("variant".to_string(), variant.key.clone().into());
        if let Some(exp_key) = &variant.exp_key {
            properties.insert("experiment_key".to_string(), exp_key.clone().into());
        }
        let mut event = BaseEvent::new(EXPOSURE_EVENT);
        event.event_properties = Some(properties);
        if let Some(user) = lock(&self.inner.current_user).as_ref() {
            event.user_id = user.user_id.clone();
            event.device_id = user.device_id.clone();
        }
        analytics.track(event);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().expect("amplitude experiment lock poisoned")
}

/// Drop expired entries; if still at capacity, drop the oldest one.
fn evict(cache: &mut HashMap<String, CachedVariants>, ttl: Duration, capacity: usize) {
    cache.retain(|_, (fetched_at, _)| fetched_at.elapsed() < ttl);
    if cache.len() >= capacity
        && let Some(oldest) = cache
            .iter()
            .min_by_key(|(_, (fetched_at, _))| *fetched_at)
            .map(|(key, _)| key.clone())
    {
        cache.remove(&oldest);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::test_support::spawn_vardata_server;

    fn test_config(url: &str) -> ExperimentConfig {
        let mut config = ExperimentConfig::new("test-deployment-key").server_url(url);
        config.retry_base_interval = Duration::from_millis(1);
        config
    }

    #[tokio::test]
    async fn fetch_populates_cache_and_authenticates() {
        let (url, received) = spawn_vardata_server(vec![(
            200,
            json!({ "test-flag": { "key": "treatment", "payload": { "x": 1 } } }),
        )])
        .await;
        let client = ExperimentClient::new(test_config(&url)).unwrap();

        let user = ExperimentUser::with_user_id("user-12345").user_property("premium", true);
        client.fetch(&user).await.unwrap();

        let variant = client.variant("test-flag").unwrap();
        assert_eq!(variant.key, "treatment");
        assert_eq!(variant.payload.unwrap()["x"], 1);
        assert!(client.is_on("test-flag"));
        assert!(client.variant("missing-flag").is_none());

        let requests = received.lock().unwrap();
        assert_eq!(requests[0]["authorization"], "Api-Key test-deployment-key");
        let query = requests[0]["query"].as_str().unwrap();
        assert!(query.contains("user_id=user-12345"));
        assert!(query.contains("context="));
    }

    #[tokio::test]
    async fn retries_transient_errors() {
        let (url, received) = spawn_vardata_server(vec![
            (500, json!({})),
            (429, json!({})),
            (200, json!({ "flag": { "key": "on" } })),
        ])
        .await;
        let client = ExperimentClient::new(test_config(&url)).unwrap();

        client
            .fetch(&ExperimentUser::with_user_id("user-12345"))
            .await
            .unwrap();

        assert!(client.is_on("flag"));
        assert_eq!(received.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn failed_fetch_keeps_previous_cache() {
        let (url, _received) = spawn_vardata_server(vec![
            (200, json!({ "flag": { "key": "on" } })),
            (400, json!({ "error": "bad deployment" })),
        ])
        .await;
        let client = ExperimentClient::new(test_config(&url)).unwrap();
        let user = ExperimentUser::with_user_id("user-12345");

        client.fetch(&user).await.unwrap();
        let result = client.fetch(&user).await;

        assert!(matches!(result, Err(FetchError::Rejected { status: 400 })));
        assert!(client.is_on("flag"));
    }

    #[tokio::test]
    async fn variants_for_uses_ttl_cache_per_user() {
        let (url, received) = spawn_vardata_server(vec![
            (200, json!({ "flag": { "key": "on" } })),
            (200, json!({ "flag": { "key": "off" } })),
        ])
        .await;
        let client = ExperimentClient::new(test_config(&url)).unwrap();

        let first_user = ExperimentUser::with_user_id("user-11111");
        let variants = client.variants_for(&first_user).await;
        assert_eq!(variants["flag"].key, "on");
        // Same user again: served from cache, no second request.
        client.variants_for(&first_user).await;
        assert_eq!(received.lock().unwrap().len(), 1);

        // Different user: fetched separately.
        let second = client
            .variants_for(&ExperimentUser::with_user_id("user-22222"))
            .await;
        assert_eq!(second["flag"].key, "off");
        assert_eq!(received.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn variants_for_serves_stale_on_failure() {
        let (url, _received) = spawn_vardata_server(vec![
            (200, json!({ "flag": { "key": "on" } })),
            (400, json!({})),
        ])
        .await;
        let mut config = test_config(&url);
        config.user_cache_ttl = Duration::from_millis(0);
        let client = ExperimentClient::new(config).unwrap();
        let user = ExperimentUser::with_user_id("user-12345");

        let fresh = client.variants_for(&user).await;
        assert_eq!(fresh["flag"].key, "on");
        // TTL expired; refetch fails; the stale result is served.
        let stale = client.variants_for(&user).await;
        assert_eq!(stale["flag"].key, "on");
    }

    #[tokio::test]
    async fn disabled_client_makes_no_requests() {
        let (url, received) = spawn_vardata_server(vec![]).await;
        let client = ExperimentClient::new(ExperimentConfig::new("").server_url(&url)).unwrap();

        client
            .fetch(&ExperimentUser::with_user_id("user-12345"))
            .await
            .unwrap();
        let variants = client
            .variants_for(&ExperimentUser::with_user_id("user-12345"))
            .await;

        assert!(variants.is_empty());
        assert!(client.variant("flag").is_none());
        assert!(received.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn exposure_tracked_once_per_assignment() {
        use crate::test_support::spawn_mock_server;
        use crate::{Amplitude, Config};

        let (vardata_url, _) = spawn_vardata_server(vec![(
            200,
            json!({ "flag": { "key": "treatment", "expKey": "exp-1" } }),
        )])
        .await;
        let (events_url, events_received) = spawn_mock_server(vec![]).await;

        let analytics =
            Amplitude::new(Config::new("test-api-key").server_url(&events_url)).unwrap();
        let client = ExperimentClient::builder(test_config(&vardata_url))
            .analytics(analytics.clone())
            .build()
            .unwrap();

        client
            .fetch(&ExperimentUser::with_user_id("user-12345"))
            .await
            .unwrap();
        client.variant("flag");
        client.variant("flag");
        client.is_on("flag");
        analytics.flush().await;

        let requests = events_received.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let events = requests[0]["events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["event_type"], "$exposure");
        assert_eq!(events[0]["user_id"], "user-12345");
        assert_eq!(events[0]["event_properties"]["flag_key"], "flag");
        assert_eq!(events[0]["event_properties"]["variant"], "treatment");
        assert_eq!(events[0]["event_properties"]["experiment_key"], "exp-1");
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn store_persists_variants_across_clients() {
        let path =
            std::env::temp_dir().join(format!("amplitude-exp-{}.json", uuid::Uuid::new_v4()));
        let (url, _) = spawn_vardata_server(vec![(200, json!({ "flag": { "key": "on" } }))]).await;

        let client = ExperimentClient::builder(test_config(&url))
            .store(FileVariantStore::new(&path))
            .build()
            .unwrap();
        client
            .fetch(&ExperimentUser::with_device_id("device-12345"))
            .await
            .unwrap();

        // New client (fresh launch), no fetch: variants come from the store.
        let reloaded = ExperimentClient::builder(test_config(&url))
            .store(FileVariantStore::new(&path))
            .build()
            .unwrap();
        assert!(reloaded.is_on("flag"));
        std::fs::remove_file(&path).ok();
    }
}
