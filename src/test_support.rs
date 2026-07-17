use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use serde_json::{Value, json};

pub(crate) type Script = Arc<Mutex<VecDeque<(u16, Value)>>>;
pub(crate) type Received = Arc<Mutex<Vec<Value>>>;

/// Serves scripted (status, body) responses in order (200 once exhausted)
/// and records every request body.
pub(crate) async fn spawn_mock_server(script: Vec<(u16, Value)>) -> (String, Received) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let received: Received = Arc::new(Mutex::new(Vec::new()));
    let script: Script = Arc::new(Mutex::new(VecDeque::from(script)));
    let app = axum::Router::new()
        .route("/events", post(handle))
        .with_state((script, received.clone()));
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}/events"), received)
}

async fn handle(
    State((script, received)): State<(Script, Received)>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    received.lock().unwrap().push(body);
    let (status, body) = script
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or((200, json!({ "code": 200 })));
    (StatusCode::from_u16(status).unwrap(), Json(body))
}

/// Vardata (Experiment remote evaluation) mock: serves scripted responses to
/// GET requests and records each request's query string + Authorization header.
#[cfg(feature = "experiment")]
pub(crate) async fn spawn_vardata_server(script: Vec<(u16, Value)>) -> (String, Received) {
    use axum::extract::RawQuery;
    use axum::http::HeaderMap;
    use axum::routing::get;

    async fn handle_vardata(
        State((script, received)): State<(Script, Received)>,
        headers: HeaderMap,
        RawQuery(query): RawQuery,
    ) -> impl IntoResponse {
        received.lock().unwrap().push(json!({
            "query": query.unwrap_or_default(),
            "authorization": headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default(),
        }));
        let (status, body) = script
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or((200, json!({})));
        (StatusCode::from_u16(status).unwrap(), Json(body))
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let received: Received = Arc::new(Mutex::new(Vec::new()));
    let script: Script = Arc::new(Mutex::new(VecDeque::from(script)));
    let app = axum::Router::new()
        .route("/vardata", get(handle_vardata))
        .with_state((script, received.clone()));
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}/vardata"), received)
}
