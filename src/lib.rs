//! Unofficial Amplitude analytics SDK for Rust.
//!
//! One crate, two profiles:
//! - default features → server-side usage, modeled on the official Go SDK
//! - `client` feature → mobile/desktop app usage, modeled on Amplitude-Swift/Kotlin
//!
//! The optional `experiment` feature adds Amplitude Experiment (feature flags
//! and A/B tests) via remote evaluation — see the [`experiment`] module.
//!
//! Wire protocol: Amplitude HTTP V2 API
//! (<https://amplitude.com/docs/apis/analytics/http-v2>).

mod client;
mod config;
#[cfg(feature = "client")]
mod context;
mod event;
#[cfg(feature = "experiment")]
pub mod experiment;
mod flusher;
#[cfg(feature = "client")]
mod session;
mod storage;
mod timeline;
mod transport;
mod uploader;

#[cfg(test)]
mod test_support;

pub use client::{Amplitude, AmplitudeBuilder};
pub use config::{Config, ServerZone};
#[cfg(feature = "client")]
pub use context::{ContextPlugin, DeviceContext};
pub use event::{BaseEvent, IDENTIFY_EVENT, Identify, REVENUE_EVENT, Revenue};
#[cfg(feature = "client")]
pub use session::{DEFAULT_SESSION_TIMEOUT, SessionHandle, SessionPlugin, session};
#[cfg(feature = "client")]
pub use storage::FileStorage;
pub use storage::{InMemoryStorage, Storage};
pub use timeline::{Plugin, PluginType};
pub use transport::{HttpTransport, ReqwestTransport, SendOutcome, TransportError};
pub use uploader::UploadSummary;

/// Value of the `library` field stamped on events by the client.
pub const LIBRARY: &str = concat!("amplitude-rs/", env!("CARGO_PKG_VERSION"));
