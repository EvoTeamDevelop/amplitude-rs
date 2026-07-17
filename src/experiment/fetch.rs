use std::collections::HashMap;
use std::time::Duration;

use serde_json::json;

use super::user::ExperimentUser;
use super::variant::Variant;

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error("network error fetching variants: {0}")]
    Network(String),
    #[error("variant fetch rejected with status {status}")]
    Rejected { status: u16 },
}

impl FetchError {
    fn retryable(&self) -> bool {
        match self {
            FetchError::Network(_) => true,
            FetchError::Rejected { status } => {
                matches!(status, 408 | 429) || (500..=599).contains(status)
            }
        }
    }
}

/// Remote evaluation: one `GET /v1/vardata` per call with short retries.
pub(crate) struct Fetcher {
    http: reqwest::Client,
    endpoint: String,
    deployment_key: String,
    retries: u32,
    retry_base_interval: Duration,
}

impl Fetcher {
    pub(crate) fn new(
        http: reqwest::Client,
        endpoint: String,
        deployment_key: String,
        retries: u32,
        retry_base_interval: Duration,
    ) -> Self {
        Self {
            http,
            endpoint,
            deployment_key,
            retries,
            retry_base_interval,
        }
    }

    pub(crate) async fn fetch(
        &self,
        user: &ExperimentUser,
    ) -> Result<HashMap<String, Variant>, FetchError> {
        let mut attempt: u32 = 0;
        loop {
            match self.fetch_once(user).await {
                Ok(variants) => return Ok(variants),
                Err(error) if error.retryable() && attempt < self.retries => {
                    tracing::debug!("variant fetch attempt {attempt} failed, will retry: {error}");
                    tokio::time::sleep(self.retry_base_interval * 2u32.pow(attempt.min(6))).await;
                    attempt += 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn fetch_once(
        &self,
        user: &ExperimentUser,
    ) -> Result<HashMap<String, Variant>, FetchError> {
        let mut query: Vec<(&str, String)> = Vec::new();
        if let Some(user_id) = &user.user_id {
            query.push(("user_id", user_id.clone()));
        }
        if let Some(device_id) = &user.device_id {
            query.push(("device_id", device_id.clone()));
        }
        if !user.user_properties.is_empty() {
            query.push((
                "context",
                json!({ "user_properties": user.user_properties }).to_string(),
            ));
        }

        let response = self
            .http
            .get(&self.endpoint)
            .header("Authorization", format!("Api-Key {}", self.deployment_key))
            .query(&query)
            .send()
            .await
            .map_err(|error| FetchError::Network(error.to_string()))?;

        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(FetchError::Rejected { status });
        }
        response
            .json()
            .await
            .map_err(|error| FetchError::Network(error.to_string()))
    }
}
