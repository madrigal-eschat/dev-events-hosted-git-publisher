//! HTTP entry point for authenticated repository wakeups.

use std::sync::Arc;

use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    routing::post,
};

use crate::{
    providers::HookError,
    worker::{Registry, Running, Wake},
};

const MAX_BODY_SIZE: usize = 2 * 1024 * 1024;

pub fn router(running: &Running) -> Router {
    Router::new()
        .route("/webhooks/{instance}", post(receive))
        .layer(DefaultBodyLimit::max(MAX_BODY_SIZE))
        .with_state(running.registry.clone())
}

async fn receive(
    Path(instance): Path<String>,
    State(registry): State<Arc<Registry>>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let Some(adapter) = registry.adapter(&instance) else {
        return StatusCode::NOT_FOUND;
    };
    match adapter.verify_hook(&headers, &body) {
        Ok(Some(key)) => match registry.wake(&key) {
            Wake::Queued => StatusCode::ACCEPTED,
            Wake::Unknown => StatusCode::NOT_FOUND,
            Wake::Closed => StatusCode::SERVICE_UNAVAILABLE,
        },
        Ok(None) => StatusCode::NO_CONTENT,
        Err(HookError::Unavailable | HookError::Unauthorized) => StatusCode::UNAUTHORIZED,
        Err(HookError::Malformed) => StatusCode::BAD_REQUEST,
    }
}
