//! Alexa Smart Home skill endpoint (POST-only).
//!
//! Routes (all under /alexa):
//!   POST /alexa/discovery  -> {"event":{"header":{"namespace":"Alexa","name":"Discover"},"payload":{"devices":[...]}}}
//!   POST /alexa/execute    -> parses a TurnOn/TurnOff/Toggle directive, routes through Entities::Set
//!   POST /alexa/report     -> returns current state for the device
//!
//! GET/OPTIONS on these routes return 405 (the shared catch-all in api.rs
//! enforces this because non-POST requests never reach the handlers).

use axum::{
    extract::{State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde_json::{json, Value};

use crate::api::AppState;
use std::sync::Arc;

/// Alexa Smart Home discovery response: advertise every entity that is
/// exposed via the homekit expose filter (reused as the "visible" filter).
pub async fn discovery(State(state): State<Arc<AppState>>) -> Json<Value> {
    let devices: Vec<Value> = state
        .entities
        .list()
        .iter()
        .filter(|e| state.config.homekit_exposes(&e.id))
        .map(|e| {
            json!({
                "type": "Light",
                "manufacturerName": "Hearthwise",
                "friendlyName": e.display_name,
                "deviceId": e.id,
                "additionalData": {"capabilities": ["Action.OnOff"]}
            })
        })
        .collect();
    Json(json!({
        "event": {
            "header": {"namespace": "Alexa", "name": "Discover"},
            "payload": {"devices": devices}
        }
    }))
}

/// Alexa Execute: handle TurnOn/TurnOff/Toggle directives.
pub async fn execute(State(state): State<Arc<AppState>>, Json(body): Json<Value>) -> Response {
    let device_id = body
        .pointer("/event/directive/payload/devices/0/deviceId")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_default();
    let directive_name = body
        .pointer("/event/directive/header/name")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if device_id.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({"error":"missing deviceId"}))).into_response();
    }
    let action = match directive_name.as_str() {
        "TurnOn" => "on",
        "TurnOff" => "off",
        "Toggle" => {
            let cur = state.entities.get(&device_id).map(|e| e.state.to_string());
            if cur.as_deref() == Some("on") {
                "off"
            } else {
                "on"
            }
        }
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": format!("unsupported directive: {directive_name}")})),
            )
                .into_response()
        }
    };
    match state.entities.set(&device_id, action) {
        Ok(e) => Json(json!({
            "event": {
                "header": {"namespace": "Alexa", "name": "Response"},
                "payload": {"devices": [{
                    "deviceId": e.id,
                    "on": e.state.to_string() == "on",
                    "reported": e.state.to_string() == "on",
                    "value": e.attributes.get("raw").and_then(|v| v.as_str()).unwrap_or("unknown"),
                }]}
            }
        }))
        .into_response(),
        Err(crate::entities::EntityError::UnknownEntity(_)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": format!("unknown device: {device_id}")})),
        )
            .into_response(),
    }
}

/// Alexa Report: return the current state for the device.
pub async fn report(State(state): State<Arc<AppState>>, Json(body): Json<Value>) -> Response {
    let device_id = body
        .pointer("/event/envelope/request")
        .and_then(|p| p["devices"][0]["deviceId"].as_str())
        .or_else(|| {
            body.pointer("/event/directive/payload/devices/0/deviceId")
                .and_then(|v| v.as_str())
        })
        .unwrap_or_default()
        .to_string();
    if device_id.is_empty() {
        return Json(json!({
            "event": {
                "header": {"namespace": "Alexa", "name": "Response"},
                "payload": {"devices": []}
            }
        }))
        .into_response();
    }
    match state.entities.get(&device_id) {
        Some(e) => Json(json!({
            "event": {
                "header": {"namespace": "Alexa", "name": "Report"},
                "payload": {"devices": [{
                    "deviceId": e.id,
                    "on": e.state.to_string() == "on",
                    "reported": e.state.to_string() == "on",
                    "value": e.attributes.get("raw").and_then(|v| v.as_str()).unwrap_or("unknown"),
                }]}
            }
        }))
        .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": format!("unknown device: {device_id}")})),
        )
            .into_response(),
    }
}

/// POST-only Alexa router (GET/OPTIONS fall through to the shared 405 fallback).
pub fn router() -> Router<Arc<crate::api::AppState>> {
        Router::new()
            .route("/alexa/discovery", post(discovery))
            .route("/alexa/execute", post(execute))
            .route("/alexa/report", post(report))
}
