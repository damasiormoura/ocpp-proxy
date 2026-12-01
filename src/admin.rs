//! Loopback-only admin endpoint.
//!
//! `POST /admin/chargers/{charge_point_id}/command` takes the same JSON as the
//! MQTT command topic (`{"command": "trigger_message", ...}`) and hands it to
//! the charger's session with [`CommandSource::Admin`]. It exists for the one
//! command too consequential for MQTT — `stop_orphan_transaction`, which sends
//! a billing message to the Central System — and is bound to 127.0.0.1 only,
//! so using it takes a shell on the proxy's host. The outcome is logged by
//! the session and published on `ocpp/{id}/command/result` like any other.

use std::net::SocketAddr;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::post,
    Json, Router,
};
use chrono::Utc;
use serde_json::json;
use tracing::info;

use crate::command::{CommandRequest, CommandRouter, CommandSource, DispatchError, ProxyCommand};

/// Build the admin router.
pub fn admin_router(router: CommandRouter) -> Router {
    Router::new()
        .route(
            "/admin/chargers/{charge_point_id}/command",
            post(command_handler),
        )
        .with_state(router)
}

async fn command_handler(
    State(router): State<CommandRouter>,
    Path(charge_point_id): Path<String>,
    Json(command): Json<ProxyCommand>,
) -> impl IntoResponse {
    let id = format!("admin-{}", Utc::now().timestamp_millis());
    info!(
        component = "admin",
        charge_point_id = %charge_point_id,
        command_id = %id,
        action = command.action(),
        "Admin command received"
    );
    let request = CommandRequest::new(id.clone(), command, CommandSource::Admin);
    match router.dispatch(&charge_point_id, request) {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(json!({ "id": id, "status": "dispatched" })),
        ),
        Err(DispatchError::NotConnected) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "id": id, "status": "not_connected" })),
        ),
        Err(DispatchError::QueueFull) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "id": id, "status": "queue_full" })),
        ),
    }
}

/// Serve the admin router on 127.0.0.1:`port`.
pub async fn serve_admin(port: u16, router: CommandRouter) -> std::io::Result<()> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(component = "main", addr = %addr, "Admin endpoint listening (loopback only)");
    axum::serve(listener, admin_router(router)).await
}
