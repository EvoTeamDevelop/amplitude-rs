use std::time::Duration;

use crate::config::Config;
use crate::event::BaseEvent;
use crate::transport::{HttpTransport, SendOutcome};

/// How an upload ended up: every event is either delivered or dropped.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UploadSummary {
    pub delivered: usize,
    pub dropped: usize,
}

impl UploadSummary {
    fn merge(self, other: Self) -> Self {
        Self {
            delivered: self.delivered + other.delivered,
            dropped: self.dropped + other.dropped,
        }
    }
}

/// Retry policy around an [`HttpTransport`]:
/// - 5xx / network errors → exponential backoff from `retry_base_interval`
/// - 429 → wait `retry_throttled_interval`
/// - 400 with invalid indices → drop only those events, resend the rest
/// - 413 → split the batch in half and upload each half
/// - retries exhausted or unrecoverable 400 → drop the batch
pub(crate) struct Uploader<T> {
    transport: T,
    max_retries: u32,
    retry_base_interval: Duration,
    retry_throttled_interval: Duration,
}

impl<T: HttpTransport> Uploader<T> {
    pub(crate) fn new(transport: T, config: &Config) -> Self {
        Self {
            transport,
            max_retries: config.flush_max_retries,
            retry_base_interval: config.retry_base_interval,
            retry_throttled_interval: config.retry_throttled_interval,
        }
    }

    pub(crate) async fn upload(&self, events: Vec<BaseEvent>) -> UploadSummary {
        if events.is_empty() {
            return UploadSummary::default();
        }
        self.upload_batch(events).await
    }

    async fn upload_batch(&self, mut events: Vec<BaseEvent>) -> UploadSummary {
        let mut dropped = 0;
        let mut attempt: u32 = 0;
        loop {
            match self.transport.send(&events).await {
                SendOutcome::Success => {
                    return UploadSummary {
                        delivered: events.len(),
                        dropped,
                    };
                }
                SendOutcome::Invalid {
                    message,
                    invalid_indices,
                } => {
                    if invalid_indices.is_empty() || invalid_indices.len() >= events.len() {
                        tracing::error!(
                            "dropping batch of {} events, request rejected: {message}",
                            events.len()
                        );
                        return UploadSummary {
                            delivered: 0,
                            dropped: dropped + events.len(),
                        };
                    }
                    tracing::warn!(
                        "dropping {} invalid events, resending the rest: {message}",
                        invalid_indices.len()
                    );
                    dropped += invalid_indices.len();
                    let mut index = 0;
                    events.retain(|_| {
                        let keep = !invalid_indices.contains(&index);
                        index += 1;
                        keep
                    });
                }
                SendOutcome::PayloadTooLarge => {
                    if events.len() <= 1 {
                        tracing::error!("dropping event: payload too large even as a single event");
                        return UploadSummary {
                            delivered: 0,
                            dropped: dropped + events.len(),
                        };
                    }
                    let second_half = events.split_off(events.len() / 2);
                    let first = Box::pin(self.upload_batch(events)).await;
                    let second = Box::pin(self.upload_batch(second_half)).await;
                    let mut summary = first.merge(second);
                    summary.dropped += dropped;
                    return summary;
                }
                SendOutcome::Throttled => {
                    if !self
                        .wait_before_retry(&mut attempt, self.retry_throttled_interval)
                        .await
                    {
                        break;
                    }
                }
                SendOutcome::Retryable { message } => {
                    tracing::debug!("upload attempt {attempt} failed, will retry: {message}");
                    let delay = self.retry_base_interval * 2u32.pow(attempt.min(10));
                    if !self.wait_before_retry(&mut attempt, delay).await {
                        break;
                    }
                }
            }
        }
        tracing::error!(
            "dropping batch of {} events after {} retries",
            events.len(),
            self.max_retries
        );
        UploadSummary {
            delivered: 0,
            dropped: dropped + events.len(),
        }
    }

    /// Returns false when the retry budget is exhausted.
    async fn wait_before_retry(&self, attempt: &mut u32, delay: Duration) -> bool {
        if *attempt >= self.max_retries {
            return false;
        }
        *attempt += 1;
        tokio::time::sleep(delay).await;
        true
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::test_support::spawn_mock_server;
    use crate::transport::ReqwestTransport;

    fn test_config(server_url: &str) -> Config {
        let mut config = Config::new("test-api-key").server_url(server_url);
        config.retry_base_interval = Duration::from_millis(1);
        config.retry_throttled_interval = Duration::from_millis(1);
        config
    }

    fn uploader_for(config: &Config) -> Uploader<ReqwestTransport> {
        Uploader::new(ReqwestTransport::new(config).unwrap(), config)
    }

    fn events(count: usize) -> Vec<BaseEvent> {
        (0..count)
            .map(|index| BaseEvent::new(format!("event_{index}")).user_id("user-12345"))
            .collect()
    }

    #[tokio::test]
    async fn payload_contains_api_key_events_and_options() {
        let (url, received) = spawn_mock_server(vec![]).await;
        let config = test_config(&url).min_id_length(3);
        let summary = uploader_for(&config).upload(events(2)).await;

        assert_eq!(
            summary,
            UploadSummary {
                delivered: 2,
                dropped: 0
            }
        );
        let requests = received.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["api_key"], "test-api-key");
        assert_eq!(requests[0]["options"], json!({ "min_id_length": 3 }));
        assert_eq!(requests[0]["events"][0]["event_type"], "event_0");
        assert_eq!(requests[0]["events"][1]["user_id"], "user-12345");
    }

    #[tokio::test]
    async fn retries_through_throttle_and_server_errors() {
        let (url, received) = spawn_mock_server(vec![
            (429, json!({ "code": 429, "error": "throttled" })),
            (500, json!({ "code": 500 })),
            (200, json!({ "code": 200 })),
        ])
        .await;
        let config = test_config(&url);
        let summary = uploader_for(&config).upload(events(3)).await;

        assert_eq!(
            summary,
            UploadSummary {
                delivered: 3,
                dropped: 0
            }
        );
        assert_eq!(received.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn drops_only_invalid_events_and_resends_rest() {
        let (url, received) = spawn_mock_server(vec![(
            400,
            json!({
                "code": 400,
                "error": "Request contains invalid events",
                "events_with_invalid_fields": { "time": [1] },
                "events_with_missing_fields": { "event_type": [2] }
            }),
        )])
        .await;
        let config = test_config(&url);
        let summary = uploader_for(&config).upload(events(4)).await;

        assert_eq!(
            summary,
            UploadSummary {
                delivered: 2,
                dropped: 2
            }
        );
        let requests = received.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let resent: Vec<&Value> = requests[1]["events"].as_array().unwrap().iter().collect();
        assert_eq!(resent.len(), 2);
        assert_eq!(resent[0]["event_type"], "event_0");
        assert_eq!(resent[1]["event_type"], "event_3");
    }

    #[tokio::test]
    async fn unrecoverable_400_drops_whole_batch() {
        let (url, received) = spawn_mock_server(vec![(
            400,
            json!({ "code": 400, "error": "Invalid API key" }),
        )])
        .await;
        let config = test_config(&url);
        let summary = uploader_for(&config).upload(events(3)).await;

        assert_eq!(
            summary,
            UploadSummary {
                delivered: 0,
                dropped: 3
            }
        );
        assert_eq!(received.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn splits_batch_on_payload_too_large() {
        let (url, received) = spawn_mock_server(vec![(
            413,
            json!({ "code": 413, "error": "Payload too large" }),
        )])
        .await;
        let config = test_config(&url);
        let summary = uploader_for(&config).upload(events(4)).await;

        assert_eq!(
            summary,
            UploadSummary {
                delivered: 4,
                dropped: 0
            }
        );
        let requests = received.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[1]["events"].as_array().unwrap().len(), 2);
        assert_eq!(requests[2]["events"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn exhausted_retries_drop_the_batch() {
        let (url, received) = spawn_mock_server(vec![
            (500, json!({ "code": 500 })),
            (500, json!({ "code": 500 })),
            (500, json!({ "code": 500 })),
        ])
        .await;
        let mut config = test_config(&url);
        config.flush_max_retries = 2;
        let summary = uploader_for(&config).upload(events(2)).await;

        assert_eq!(
            summary,
            UploadSummary {
                delivered: 0,
                dropped: 2
            }
        );
        assert_eq!(received.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn network_error_is_retried_then_dropped() {
        // No server listening on this port.
        let mut config = test_config("http://127.0.0.1:1/events");
        config.flush_max_retries = 1;
        let summary = uploader_for(&config).upload(events(1)).await;

        assert_eq!(
            summary,
            UploadSummary {
                delivered: 0,
                dropped: 1
            }
        );
    }

    #[tokio::test]
    async fn empty_upload_is_a_no_op() {
        let config = test_config("http://127.0.0.1:1/events");
        let summary = uploader_for(&config).upload(Vec::new()).await;
        assert_eq!(summary, UploadSummary::default());
    }
}
