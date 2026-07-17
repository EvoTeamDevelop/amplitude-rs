use std::collections::{BTreeSet, HashMap};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::event::BaseEvent;

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("failed to build http client: {0}")]
    ClientBuild(#[source] reqwest::Error),
}

/// Result of a single upload attempt, mapped from the HTTP V2 response codes.
/// Retry decisions are made by the caller ([`crate::uploader::Uploader`]).
#[derive(Debug)]
pub enum SendOutcome {
    /// 2xx — all events accepted.
    Success,
    /// 400 — request rejected. `invalid_indices` points at events that can
    /// never be accepted (missing/invalid fields); empty means the whole
    /// request is bad (e.g. invalid API key).
    Invalid {
        message: String,
        invalid_indices: BTreeSet<usize>,
    },
    /// 413 — batch too large, must be split.
    PayloadTooLarge,
    /// 429 — device/user throttled, back off longer.
    Throttled,
    /// Network errors, timeouts, 408 and 5xx — worth retrying as-is.
    Retryable { message: String },
}

/// One HTTP call to Amplitude, no retry logic.
#[async_trait]
pub trait HttpTransport: Send + Sync {
    async fn send(&self, events: &[BaseEvent]) -> SendOutcome;
}

#[derive(Serialize)]
struct Payload<'a> {
    api_key: &'a str,
    events: &'a [BaseEvent],
    #[serde(skip_serializing_if = "Option::is_none")]
    options: Option<PayloadOptions>,
}

#[derive(Serialize, Clone, Copy)]
struct PayloadOptions {
    min_id_length: usize,
}

/// Subset of the HTTP V2 error body needed to decide what to drop.
#[derive(Deserialize, Default)]
struct ErrorBody {
    #[serde(default)]
    error: String,
    #[serde(default)]
    events_with_invalid_fields: HashMap<String, Vec<usize>>,
    #[serde(default)]
    events_with_missing_fields: HashMap<String, Vec<usize>>,
    #[serde(default)]
    events_with_invalid_ids: HashMap<String, Vec<usize>>,
}

impl ErrorBody {
    fn invalid_indices(&self) -> BTreeSet<usize> {
        self.events_with_invalid_fields
            .values()
            .chain(self.events_with_missing_fields.values())
            .chain(self.events_with_invalid_ids.values())
            .flatten()
            .copied()
            .collect()
    }
}

pub struct ReqwestTransport {
    client: reqwest::Client,
    endpoint: String,
    api_key: String,
    options: Option<PayloadOptions>,
}

impl ReqwestTransport {
    pub fn new(config: &Config) -> Result<Self, TransportError> {
        let client = reqwest::Client::builder()
            .timeout(config.connection_timeout)
            .build()
            .map_err(TransportError::ClientBuild)?;
        Ok(Self {
            client,
            endpoint: config.endpoint().to_string(),
            api_key: config.api_key.clone(),
            options: config
                .min_id_length
                .map(|min_id_length| PayloadOptions { min_id_length }),
        })
    }
}

#[async_trait]
impl HttpTransport for ReqwestTransport {
    async fn send(&self, events: &[BaseEvent]) -> SendOutcome {
        let payload = Payload {
            api_key: &self.api_key,
            events,
            options: self.options,
        };
        let response = match self.client.post(&self.endpoint).json(&payload).send().await {
            Ok(response) => response,
            Err(error) => {
                return SendOutcome::Retryable {
                    message: error.to_string(),
                };
            }
        };

        let status = response.status().as_u16();
        match status {
            200..=299 => SendOutcome::Success,
            400 => {
                let body: ErrorBody = response.json().await.unwrap_or_default();
                SendOutcome::Invalid {
                    invalid_indices: body.invalid_indices(),
                    message: body.error,
                }
            }
            413 => SendOutcome::PayloadTooLarge,
            429 => SendOutcome::Throttled,
            408 | 500..=599 => SendOutcome::Retryable {
                message: format!("server responded with status {status}"),
            },
            other => SendOutcome::Invalid {
                message: format!("unexpected status {other}"),
                invalid_indices: BTreeSet::new(),
            },
        }
    }
}
