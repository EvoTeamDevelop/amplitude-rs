use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use crate::storage::Storage;
use crate::transport::HttpTransport;
use crate::uploader::Uploader;

pub(crate) enum Command {
    /// Queue-size threshold may have been reached; flush if it actually was.
    CheckQueue,
    /// Flush everything; the ack (when present) fires on completion.
    Flush(Option<oneshot::Sender<()>>),
    Shutdown(Option<oneshot::Sender<()>>),
}

/// Flush engine, run on a dedicated thread with its own current-thread tokio
/// runtime so `track` stays synchronous and no host runtime is assumed
/// (works identically under Axum and Dioxus).
pub(crate) struct Worker<T> {
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) uploader: Uploader<T>,
    pub(crate) flush_interval: Duration,
    pub(crate) flush_queue_size: usize,
}

impl<T: HttpTransport> Worker<T> {
    pub(crate) fn spawn(self, commands: mpsc::UnboundedReceiver<Command>)
    where
        T: 'static,
    {
        std::thread::Builder::new()
            .name("amplitude-flusher".to_string())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("failed to build amplitude flusher runtime");
                runtime.block_on(self.run(commands));
            })
            .expect("failed to spawn amplitude flusher thread");
    }

    async fn run(self, mut commands: mpsc::UnboundedReceiver<Command>) {
        let mut interval = tokio::time::interval(self.flush_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    self.flush_all().await;
                }
                command = commands.recv() => match command {
                    Some(Command::CheckQueue) => {
                        if self.storage.len() >= self.flush_queue_size {
                            self.flush_all().await;
                        }
                    }
                    Some(Command::Flush(ack)) => {
                        self.flush_all().await;
                        if let Some(ack) = ack {
                            let _ = ack.send(());
                        }
                    }
                    Some(Command::Shutdown(ack)) => {
                        self.flush_all().await;
                        if let Some(ack) = ack {
                            let _ = ack.send(());
                        }
                        break;
                    }
                    // All senders dropped: final flush, then exit.
                    None => {
                        self.flush_all().await;
                        break;
                    }
                }
            }
        }
    }

    async fn flush_all(&self) {
        loop {
            let batch = self.storage.pull(self.flush_queue_size);
            if batch.is_empty() {
                break;
            }
            let summary = self.uploader.upload(batch).await;
            tracing::debug!(
                "amplitude flush: delivered {}, dropped {}",
                summary.delivered,
                summary.dropped
            );
        }
    }
}
