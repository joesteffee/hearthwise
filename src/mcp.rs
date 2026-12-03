//! MCP streamable-HTTP server (rmcp 3.12).
//!
//! Tools are thin wrappers around [`Entities`], [`Automations`], [`Db`] and
//! [`AppState`] with JSON in/out. Auth is handled inside [`router`] by the
//! same agents-token-only middleware used elsewhere (never the local tokens).

use std::sync::Arc;

use axum::{
    http::{Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    extract::State,
    Json, Router,
};
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::{Json as McpJson, Parameters};
use rmcp::schemars::{self, JsonSchema};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::tower::{
    StreamableHttpServerConfig, StreamableHttpService,
};
use rmcp::{ServerHandler, tool, tool_router};
use rmcp::model::{InitializeResult, ServerCapabilities};
use serde::{Deserialize, Serialize};

use crate::api::AppState;

#[derive(Clone)]
pub struct HearthwiseMcp {
    tool_router: ToolRouter<Self>,
    state: Arc<AppState>,
}

impl HearthwiseMcp {
    pub fn new(state: Arc<AppState>) -> Self {
        let tool_router = Self::tool_router();
        Self { tool_router, state }
    }

    fn homekit_status(&self) -> String {
        self.state.homekit_status
            .read()
            .map(|s| s.clone())
            .unwrap_or_else(|_| "unknown".into())
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct EntityIdArgs {
    entity_id: String,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct SetEntityArgs {
    entity_id: String,
    value: String,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Default, Clone)]
struct HistoryArgs {
    entity_id: String,
    /// ISO-8601 lower bound ("" = no bound).
    #[serde(default)]
    from: String,
    /// ISO-8601 upper bound ("~" = no bound).
    #[serde(default)]
    to: String,
    /// Max rows to return (0 = all).
    #[serde(default)]
    limit: usize,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct RunAutomationArgs {
    name: String,
}

#[derive(Debug, Serialize, JsonSchema)]
struct EntitySummaryOut {
    entity_id: String,
    display_name: String,
    platform: String,
    state: String,
    unit: Option<String>,
    updated_at: String,
}

#[derive(Debug, Serialize, JsonSchema)]
struct ListEntitiesOut {
    entities: Vec<EntitySummaryOut>,
}

#[derive(Debug, Serialize, JsonSchema)]
struct EntityDetailOut {
    entity_id: String,
    display_name: String,
    platform: String,
    state: String,
    unit: Option<String>,
    updated_at: String,
    device_id: Option<String>,
    room: Option<String>,
    value: String,
    attributes: serde_json::Value,
}

#[derive(Debug, Serialize, JsonSchema)]
struct SetEntityOut {
    entity_id: String,
    state: String,
    value: String,
}

#[derive(Debug, Serialize, JsonSchema)]
struct HistoryRowOut {
    ts: String,
    value: String,
    unit: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
struct HistoryOut {
    entity_id: String,
    from: String,
    to: String,
    rows: Vec<HistoryRowOut>,
}

#[derive(Debug, Serialize, JsonSchema)]
struct AutomationSummaryOut {
    name: String,
    enabled: bool,
    trigger_type: String,
    condition_count: usize,
    action_count: usize,
}

#[derive(Debug, Serialize, JsonSchema)]
struct AutomationListOut {
    automations: Vec<AutomationSummaryOut>,
}

#[derive(Debug, Serialize, JsonSchema)]
struct RunAutomationOut {
    name: String,
    trigger: String,
    outcome: String,
    detail: String,
    actions_run: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
struct SystemStatusOut {
    status: String,
    uptime_sec: u64,
    entities: usize,
    automations: usize,
    homekit: String,
}

#[tool_router]
impl HearthwiseMcp {
    #[tool(name = "list_entities", description = "List all entities in the registry")]
    fn list_entities(&self) -> McpJson<ListEntitiesOut> {
        let mut entities: Vec<EntitySummaryOut> = Vec::new();
        for e in self.state.entities.list() {
            entities.push(EntitySummaryOut {
                entity_id: e.id.clone(),
                display_name: e.display_name.clone(),
                platform: format!("{:?}", e.platform),
                state: e.state.to_string(),
                unit: e.unit.clone(),
                updated_at: e.updated_at.clone(),
            });
        }
        McpJson(ListEntitiesOut { entities })
    }

    #[tool(name = "get_entity", description = "Get one entity by id")]
    fn get_entity(
        &self,
        Parameters(args): Parameters<EntityIdArgs>,
    ) -> Result<McpJson<EntityDetailOut>, String> {
        let e = self.state.entities.get(&args.entity_id)
            .ok_or_else(|| format!("unknown entity: {}", args.entity_id))?;
        Ok(McpJson(EntityDetailOut {
            entity_id: e.id.clone(),
            display_name: e.display_name.clone(),
            platform: format!("{:?}", e.platform),
            state: e.state.to_string(),
            unit: e.unit.clone(),
            updated_at: e.updated_at.clone(),
            device_id: e.device_id.clone(),
            room: e.room.clone(),
            value: e.value_display(),
            attributes: e.attributes.clone(),
        }))
    }

    #[tool(name = "set_entity", description = "Set an entity to a value (on/off/true/false/number)")]
    fn set_entity(
        &self,
        Parameters(args): Parameters<SetEntityArgs>,
    ) -> Result<McpJson<SetEntityOut>, String> {
        let e = self.state.entities.set(&args.entity_id, &args.value)
            .map_err(|err| format!("{err:?}"))?;
        Ok(McpJson(SetEntityOut {
            entity_id: e.id.clone(),
            state: e.state.to_string(),
            value: e.value_display(),
        }))
    }

    #[tool(name = "list_history", description = "List history rows for an entity (oldest first)")]
    fn list_history(
        &self,
        Parameters(args): Parameters<HistoryArgs>,
    ) -> Result<McpJson<HistoryOut>, String> {
        let from = args.from.clone();
        let to = if args.to.is_empty() { "~".to_string() } else { args.to.clone() };
        let db = self.state.db.lock().map_err(|_| "db lock poisoned".to_string())?;
        let rows = db.query_history(&args.entity_id, &from, &to)
            .map_err(|e| e.to_string())?;
        let mut out: Vec<HistoryRowOut> = rows.into_iter().map(|row| HistoryRowOut {
            ts: row.ts,
            value: row.value,
            unit: row.unit,
        }).collect();
        if args.limit > 0 && out.len() > args.limit {
            let skip = out.len() - args.limit;
            out.drain(..skip);
        }
        Ok(McpJson(HistoryOut {
            entity_id: args.entity_id.clone(),
            from,
            to,
            rows: out,
        }))
    }

    #[tool(name = "list_automations", description = "List parsed automations")]
    fn list_automations(&self) -> McpJson<AutomationListOut> {
        let mut automations: Vec<AutomationSummaryOut> = Vec::new();
        for a in self.state.automations.list() {
            let trigger_type = match &a.trigger {
                crate::automations::Trigger::StateChange { .. } => "state_change",
                crate::automations::Trigger::Time { .. } => "time",
                crate::automations::Trigger::Command { .. } => "command",
            };
            automations.push(AutomationSummaryOut {
                name: a.name.clone(),
                enabled: a.enabled,
                trigger_type: trigger_type.to_string(),
                condition_count: a.condition.len(),
                action_count: a.action.len(),
            });
        }
        McpJson(AutomationListOut { automations })
    }

    #[tool(name = "run_automation", description = "Run an automation by name now")]
    async fn run_automation(
        &self,
        Parameters(args): Parameters<RunAutomationArgs>,
    ) -> Result<McpJson<RunAutomationOut>, String> {
        let outcome = self.state.automations.run(&args.name, "command").await;
        Ok(McpJson(RunAutomationOut {
            name: outcome.name,
            trigger: outcome.trigger,
            outcome: outcome.outcome,
            detail: outcome.detail,
            actions_run: outcome.actions_run,
        }))
    }

    #[tool(name = "system_status", description = "Full system status")]
    fn system_status(&self) -> McpJson<SystemStatusOut> {
        McpJson(SystemStatusOut {
            status: "ok".to_string(),
            uptime_sec: self.state.uptime_sec(),
            entities: self.state.entities.list().len(),
            automations: self.state.automations.list().len(),
            homekit: self.homekit_status(),
        })
    }
}

impl ServerHandler for HearthwiseMcp {
    fn get_info(&self) -> InitializeResult {
        InitializeResult::new(ServerCapabilities::builder().enable_tools().build())
            .with_instructions(
                "Hearthwise home-automation tools — list/set entities, list history, run automations, system status.",
            )
    }
}

/// Build the /mcp router. Auth is agents-token-only (same constant-time
/// Bearer check as the /v1 API, but ONLY agent tokens — never the local
/// tokens, which stay on the /v1 API surface).
pub fn router(state: Arc<AppState>) -> Router<Arc<AppState>> {
    let path = if state.config.mcp.path.starts_with('/') {
        state.config.mcp.path.clone()
    } else {
        format!("/{}", state.config.mcp.path)
    };

    let config = StreamableHttpServerConfig::default()
        // Internal LAN service; the bearer token is the guard, so the default
        // loopback-only allowed hosts would reject legit LAN agents.
        .disable_allowed_hosts()
        .with_legacy_session_mode(true);

    let service = StreamableHttpService::new(
        {
            let service_state = state.clone();
            move || Ok(HearthwiseMcp::new(service_state.clone()))
        },
        Arc::new(LocalSessionManager::default()),
        config,
    );

    Router::new()
        .route_service(&path, service)
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_agents_auth,
        ))
}

/// Agents-token-only Bearer middleware for /mcp. Identical constant-time
/// comparison (SHA-256) against the configured agent tokens.
async fn require_agents_auth(
    State(state): State<Arc<AppState>>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let headers = req.headers().clone();
    let token = match extract_bearer(&headers) {
        Some(t) => t,
        None => return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({"error":"missing Authorization header"}))).into_response(),
    };
    let cfg = state.config.clone();
    let ok = cfg.agent_tokens().iter().any(|t| crate::api::constant_time_eq(t, &token));
    if !ok {
        return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({"error":"unauthorized"}))).into_response();
    }
    next.run(req).await
}

fn extract_bearer(headers: &axum::http::HeaderMap) -> Option<String> {
    let auth = headers.get("authorization")?.to_str().ok()?;
    let token = auth.strip_prefix("Bearer ").or_else(|| auth.strip_prefix("bearer "))?;
    Some(token.trim().to_string())
}
