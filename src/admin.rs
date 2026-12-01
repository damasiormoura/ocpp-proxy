//! Loopback-only admin endpoint.
//!
//! `POST /admin/chargers/{charge_point_id}/command` takes the same JSON as the
//! MQTT command topic (`{"command": "trigger_message", ...}`) and hands it to
//! the charger's session with [`CommandSource::Admin`]. It exists for the one
//! command too consequential for MQTT — `stop_orphan_transaction`, which sends
//! a billing message to the Central System — and is bound to 127.0.0.1 only,
//! so using it takes a shell on the proxy's host. The outcome is logged by
//! the session and published on `ocpp/{id}/command/result` like any other.
//!
//! A `stop_orphan_transaction` for a charger that is *not* connected is sent
//! over a short-lived connection of the endpoint's own, opened in the
//! charger's name, and the Central System's answer is returned in the HTTP
//! response. A charger that has gone silent for days is exactly when the
//! orphan needs closing, so this cannot wait for it. It needs an explicit
//! `meter_stop_wh`: with no charger there is no reading to default to.

use std::sync::Arc;
use std::time::Duration;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::post,
    Json, Router,
};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::{mpsc, Mutex};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message as TungMessage;
use tracing::{info, warn};

use crate::command::{
    self, CommandRequest, CommandRouter, CommandSource, DispatchError, ProxyCommand,
};
use crate::config::ChargingConfig;
use crate::forwarder::MqttEvent;
use crate::models::{Direction, OcppFrame, OcppMessageType};
use crate::session::SessionConfig;
use crate::trace::{Destination, Origin};
use crate::upstream::{build_upstream_url, connect_upstream};

/// How long a direct Call waits for the Central System's answer.
const DIRECT_CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// What the admin handlers share.
#[derive(Clone)]
pub struct AdminState {
    pub router: CommandRouter,
    pub session_config: Arc<SessionConfig>,
    pub mqtt_tx: mpsc::Sender<MqttEvent>,
    /// One direct connection at a time: two would displace each other at
    /// the Central System.
    pub direct_lock: Arc<Mutex<()>>,
}

/// Build the admin router.
pub fn admin_router(state: AdminState) -> Router {
    Router::new()
        .route(
            "/admin/chargers/{charge_point_id}/command",
            post(command_handler),
        )
        .with_state(state)
}

async fn command_handler(
    State(state): State<AdminState>,
    Path(charge_point_id): Path<String>,
    Json(command): Json<ProxyCommand>,
) -> (StatusCode, Json<Value>) {
    let id = format!("admin-{}", Utc::now().timestamp_millis());
    info!(
        component = "admin",
        charge_point_id = %charge_point_id,
        command_id = %id,
        action = command.action(),
        "Admin command received"
    );
    let request = CommandRequest::new(id.clone(), command, CommandSource::Admin);
    match state.router.dispatch(&charge_point_id, request.clone()) {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(json!({ "id": id, "status": "dispatched" })),
        ),
        Err(DispatchError::NotConnected) if request.command.is_central_system_call() => {
            direct_central_call(&state, &charge_point_id, request).await
        }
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

/// Send a Central System Call over a connection of our own, for a charger
/// that is not connected, and return the answer.
async fn direct_central_call(
    state: &AdminState,
    charge_point_id: &str,
    request: CommandRequest,
) -> (StatusCode, Json<Value>) {
    let id = request.id.clone();
    let fail = |code: StatusCode, status: &str, detail: String| {
        warn!(
            component = "admin",
            charge_point_id = %charge_point_id,
            command_id = %id,
            detail = %detail,
            "Direct Call to the Central System did not complete"
        );
        (
            code,
            Json(json!({ "id": id, "status": status, "detail": detail })),
        )
    };

    let Ok(_guard) = state.direct_lock.try_lock() else {
        return fail(
            StatusCode::CONFLICT,
            "busy",
            "another direct Call is in progress".to_string(),
        );
    };

    let now = Utc::now();
    let prepared = match command::prepare_call(
        &ChargingConfig::default(),
        &request,
        format!("proxy-cs-{}", now.timestamp_millis()),
        now,
    ) {
        Ok(p) => p,
        Err(detail) => return fail(StatusCode::BAD_REQUEST, "invalid", detail),
    };

    let cfg = &state.session_config;
    let url = build_upstream_url(&cfg.central_system_url, charge_point_id);
    info!(
        component = "admin",
        charge_point_id = %charge_point_id,
        command_id = %id,
        url = %url,
        "Charger not connected; opening a direct connection to the Central System"
    );
    let ws = match connect_upstream(
        &url,
        &cfg.subprotocol,
        cfg.upstream_bind_address,
        cfg.connect_timeout,
    )
    .await
    {
        Ok(ws) => ws,
        Err(e) => {
            return fail(
                StatusCode::BAD_GATEWAY,
                "upstream_unreachable",
                e.to_string(),
            )
        }
    };
    let (mut sink, mut stream) = ws.split();

    info!(
        component = "admin",
        charge_point_id = %charge_point_id,
        command_id = %id,
        unique_id = %prepared.unique_id,
        frame = %prepared.raw,
        "Sending proxy-originated Call to the Central System (direct)"
    );
    cfg.trace.record(
        charge_point_id,
        Origin::Proxy,
        Destination::CentralSystem,
        &prepared.raw,
    );
    if let Err(e) = sink
        .send(TungMessage::Text(prepared.raw.clone().into()))
        .await
    {
        return fail(StatusCode::BAD_GATEWAY, "send_failed", e.to_string());
    }
    if let Ok(frame) = OcppFrame::parse(&prepared.raw) {
        let _ = state.mqtt_tx.try_send(MqttEvent::MessageForwarded {
            charge_point_id: charge_point_id.to_string(),
            frame,
            direction: Direction::ChargerToCentral,
            action: prepared.action.to_string(),
        });
    }

    let answer = tokio::time::timeout(DIRECT_CALL_TIMEOUT, async {
        while let Some(msg) = stream.next().await {
            match msg {
                Ok(TungMessage::Text(text)) => {
                    cfg.trace.record(
                        charge_point_id,
                        Origin::CentralSystem,
                        Destination::Proxy,
                        &text,
                    );
                    match OcppFrame::parse(&text) {
                        Ok(frame)
                            if frame.unique_id == prepared.unique_id
                                && !matches!(frame.message_type, OcppMessageType::Call { .. }) =>
                        {
                            return Some(frame);
                        }
                        _ => {
                            // Anything else is the Central System talking to a
                            // charger that is not here; it will ask again when
                            // the real one connects.
                            info!(
                                component = "admin",
                                charge_point_id = %charge_point_id,
                                frame = %text,
                                "Ignoring Central System frame on the direct connection"
                            );
                        }
                    }
                }
                Ok(TungMessage::Ping(data)) => {
                    let _ = sink.send(TungMessage::Pong(data)).await;
                }
                Ok(TungMessage::Close(_)) | Err(_) => return None,
                Ok(_) => {}
            }
        }
        None
    })
    .await;

    let _ = sink
        .send(TungMessage::Close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "proxy admin call complete".into(),
        })))
        .await;

    let frame = match answer {
        Ok(Some(frame)) => frame,
        Ok(None) => {
            return fail(
                StatusCode::BAD_GATEWAY,
                "connection_closed",
                "the Central System closed the connection before answering".to_string(),
            )
        }
        Err(_) => {
            return fail(
                StatusCode::GATEWAY_TIMEOUT,
                "timeout",
                format!(
                    "no answer within {} s; the Call may still have been taken",
                    DIRECT_CALL_TIMEOUT.as_secs()
                ),
            )
        }
    };

    let accepted = frame.message_type == OcppMessageType::CallResult;
    info!(
        component = "admin",
        charge_point_id = %charge_point_id,
        command_id = %id,
        unique_id = %prepared.unique_id,
        accepted,
        response = %frame.raw,
        "Central System answered the proxy's Call (direct)"
    );
    let response: Value = serde_json::from_str(&frame.raw).unwrap_or(Value::Null);
    let _ = state.mqtt_tx.try_send(MqttEvent::MessageForwarded {
        charge_point_id: charge_point_id.to_string(),
        frame,
        direction: Direction::CentralToCharger,
        action: prepared.action.to_string(),
    });
    let request_json: Value = serde_json::from_str(&prepared.raw).unwrap_or(Value::Null);
    (
        StatusCode::OK,
        Json(json!({
            "id": id,
            "status": if accepted { "accepted" } else { "error" },
            "ocpp_request": request_json,
            "central_system_response": response,
        })),
    )
}

/// Serve the admin router on 127.0.0.1:`port`.
pub async fn serve_admin(port: u16, state: AdminState) -> std::io::Result<()> {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(component = "main", addr = %addr, "Admin endpoint listening (loopback only)");
    axum::serve(listener, admin_router(state)).await
}
