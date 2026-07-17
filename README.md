# amplitude-rs

Unofficial [Amplitude](https://amplitude.com) analytics SDK for Rust,
implementing the [HTTP V2 API](https://amplitude.com/docs/apis/analytics/http-v2).
One crate, two profiles:

| Profile | Features    | Modeled on                    | Typical host        |
|---------|-------------|-------------------------------|---------------------|
| Server  | *(default)* | official Go SDK               | backends (e.g. Axum)|
| Client  | `client`    | Amplitude-Swift / Kotlin core | apps (e.g. Dioxus)  |

Both share the same core: event/identify/revenue types, a plugin timeline
(Before → Enrichment → Destination), batching with retry/backoff, and a flush
engine. The `client` feature adds file-backed offline storage, session
tracking, and device-context enrichment. The `experiment` feature adds
Amplitude Experiment (feature flags / A-B tests) via remote evaluation.

```toml
[dependencies]
amplitude-rs = "0.1"                                             # server profile
amplitude-rs = { version = "0.1", features = ["client"] }        # client profile
amplitude-rs = { version = "0.1", features = ["experiment"] }    # + feature flags
```

## Server usage

```rust
use amplitude_rs::{Amplitude, BaseEvent, Config, Identify, Revenue};

let client = Amplitude::new(Config::new(api_key))?; // spawns the flusher thread

client.track(
    BaseEvent::new("game_created")
        .user_id("user-id")
        .event_properties(serde_json::json!({ "game_mode": "Selection" })),
);
client.identify("user-id", Identify::new().set("plan", "premium"));
client.revenue("user-id", Revenue::new(4.99).product_id("premium_monthly"));

client.flush().await;    // wait until everything queued is uploaded
client.shutdown().await; // final flush + stop (call on graceful shutdown)
```

Local dev / tests: `Config::new("").opt_out(true)` gives a no-op client.

## Client usage (`client` feature)

```rust
use amplitude_rs::{
    Amplitude, Config, ContextPlugin, DeviceContext, FileStorage, session,
    DEFAULT_SESSION_TIMEOUT,
};

let (session_plugin, session_handle) = session(DEFAULT_SESSION_TIMEOUT);
let client = Amplitude::builder(Config::new(api_key))
    .plugin(session_plugin)                       // stamps session_id
    .plugin(ContextPlugin::new(DeviceContext {    // stamps device/os/app fields
        platform: Some("iOS".into()),
        device_id: Some(device_id),
        ..DeviceContext::default()
    }))
    .storage(std::sync::Arc::new(FileStorage::new(path, 2_000)?)) // offline queue
    .build()?;

// From app lifecycle callbacks:
session_handle.on_foreground();
session_handle.on_background();
client.flush_nowait(); // fire-and-forget flush from sync contexts
```

## Feature flags / A-B tests (`experiment` feature)

Amplitude Experiment via **remote evaluation** (`GET /v1/vardata`, deployment
key auth). No flag rules are downloaded — Amplitude evaluates targeting
server-side and the SDK caches the resulting variants.

```rust
use amplitude_rs::experiment::{ExperimentClient, ExperimentConfig, ExperimentUser, FileVariantStore};

// Client profile: fetch once per launch, sync cached lookups.
// (FileVariantStore requires the "client" feature.)
let client = ExperimentClient::builder(ExperimentConfig::new(client_deployment_key))
    .store(FileVariantStore::new(path))   // offline last-known variants
    .analytics(amplitude)                 // $exposure events for A/B results
    .build()?;
client.fetch(&ExperimentUser::with_device_id(device_id)).await?;
client.is_on("new-onboarding");           // cache read + exposure, never blocks

// Server profile: per-user TTL cache (5 min), stale-on-error.
client.variant_for_user(&user_id, "flag").await; // Option<Variant>
```

- Empty deployment key → disabled no-op client (no requests, `None` variants).
- Fetch failures keep serving last-known variants; there is no error path
  that can break the app — always code the `None`/default branch.

## Design notes

- **Threading**: the flush engine runs on a dedicated thread with its own
  current-thread tokio runtime, so `track()` is synchronous and no host
  runtime is assumed (works identically under Axum and Dioxus).
- **Retry policy** (per HTTP V2 semantics): 5xx/network → exponential backoff
  from 100ms; 429 → 30s throttle wait; 400 with invalid indices → drop only
  those events, resend the rest; 413 → split the batch in half; budget of 12
  retries, then the batch is dropped with an error log.
- **Validation**: events need a non-empty `event_type` and a `user_id` or
  `device_id`; invalid events are dropped with a warning.
- **Defaults** mirror the Go SDK (flush at 200 events / 10s, 20k storage cap);
  mobile apps typically override (e.g. 30 events / 30s, 2k file cap).
- **Extension point**: `HttpTransport` is a trait — a wasm transport can be
  added later without touching the engine.

## Development

```bash
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo fmt
```

Tests run against a local axum mock server (no network, no API key needed).

## License

MIT
