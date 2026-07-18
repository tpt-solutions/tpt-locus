//! gRPC service definitions for strict typed service-to-service calls (task
//! submission, agent control), generated from `proto/locus.proto`.
//!
//! This complements the NATS pub/sub wiring in [`crate`]: NATS remains the
//! fan-out transport for task/status/result events between agents, while
//! these services give callers (e.g. the future API gateway, Phase 9) a
//! synchronous, strongly typed request/response contract for submitting
//! work and controlling agent lifecycle.

pub mod pb {
    tonic::include_proto!("locus.v1");
}

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use tpt_locus_core::agent::RetryPolicy;
use tpt_locus_core::agent::{AgentId, AgentInfo, AgentRegistry, AgentState as CoreAgentState};
use tokio::sync::Mutex;
use tonic::{transport::Server, Request, Response, Status};
use uuid::Uuid;

use crate::{subject, Bus, BusMessage};

use pb::agent_control_service_client::AgentControlServiceClient;
use pb::agent_control_service_server::{AgentControlService, AgentControlServiceServer};
use pb::task_service_client::TaskServiceClient;
use pb::task_service_server::{TaskService, TaskServiceServer};
use pb::{
    AgentState as PbAgentState, DeregisterAgentRequest, DeregisterAgentResponse,
    GetTaskStatusRequest, GetTaskStatusResponse, RegisterAgentRequest, RegisterAgentResponse,
    SubmitTaskRequest, SubmitTaskResponse, TransitionStateRequest, TransitionStateResponse,
};

impl From<CoreAgentState> for PbAgentState {
    fn from(s: CoreAgentState) -> Self {
        match s {
            CoreAgentState::Idle => PbAgentState::Idle,
            CoreAgentState::Thinking => PbAgentState::Thinking,
            CoreAgentState::ToolUsing => PbAgentState::ToolUsing,
            CoreAgentState::Blocked => PbAgentState::Blocked,
            CoreAgentState::Completed => PbAgentState::Completed,
            CoreAgentState::Failed => PbAgentState::Failed,
        }
    }
}

#[allow(clippy::result_large_err)]
fn pb_to_core_state(raw: i32) -> Result<CoreAgentState, Status> {
    match PbAgentState::try_from(raw).unwrap_or(PbAgentState::Unspecified) {
        PbAgentState::Idle => Ok(CoreAgentState::Idle),
        PbAgentState::Thinking => Ok(CoreAgentState::Thinking),
        PbAgentState::ToolUsing => Ok(CoreAgentState::ToolUsing),
        PbAgentState::Blocked => Ok(CoreAgentState::Blocked),
        PbAgentState::Completed => Ok(CoreAgentState::Completed),
        PbAgentState::Failed => Ok(CoreAgentState::Failed),
        PbAgentState::Unspecified => Err(Status::invalid_argument("agent state must be specified")),
    }
}

#[allow(clippy::result_large_err)]
fn parse_agent_id(raw: &str) -> Result<AgentId, Status> {
    Uuid::parse_str(raw)
        .map(AgentId)
        .map_err(|_| Status::invalid_argument(format!("invalid agent_id: {raw}")))
}

/// Shared, lock-guarded registry handle used by both services.
pub type SharedRegistry = Arc<Mutex<AgentRegistry>>;

/// [`AgentControlService`] implementation backed by an [`AgentRegistry`].
pub struct AgentControlServer {
    registry: SharedRegistry,
}

impl AgentControlServer {
    pub fn new(registry: SharedRegistry) -> Self {
        Self { registry }
    }
}

#[tonic::async_trait]
impl AgentControlService for AgentControlServer {
    async fn register_agent(
        &self,
        request: Request<RegisterAgentRequest>,
    ) -> Result<Response<RegisterAgentResponse>, Status> {
        let req = request.into_inner();
        let info = AgentInfo {
            name: req.name,
            capabilities: req.capabilities.into_iter().collect(),
            retry_policy: RetryPolicy::default(),
        };
        let id = self.registry.lock().await.register(info);
        Ok(Response::new(RegisterAgentResponse {
            agent_id: id.to_string(),
        }))
    }

    async fn deregister_agent(
        &self,
        request: Request<DeregisterAgentRequest>,
    ) -> Result<Response<DeregisterAgentResponse>, Status> {
        let id = parse_agent_id(&request.into_inner().agent_id)?;
        self.registry.lock().await.deregister(id);
        Ok(Response::new(DeregisterAgentResponse {}))
    }

    async fn transition_state(
        &self,
        request: Request<TransitionStateRequest>,
    ) -> Result<Response<TransitionStateResponse>, Status> {
        let req = request.into_inner();
        let id = parse_agent_id(&req.agent_id)?;
        let to = pb_to_core_state(req.to)?;
        let state = self
            .registry
            .lock()
            .await
            .transition(id, to)
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        Ok(Response::new(TransitionStateResponse {
            state: PbAgentState::from(state) as i32,
        }))
    }
}

struct TaskRecord {
    agent_id: AgentId,
    state: CoreAgentState,
    detail: Option<String>,
}

/// [`TaskService`] implementation: matches a task against a capable,
/// available agent in the [`AgentRegistry`] and publishes the assignment
/// onto the [`Bus`] (`subject::task_assigned`).
pub struct TaskServer {
    registry: SharedRegistry,
    bus: Arc<Bus>,
    tasks: Mutex<HashMap<String, TaskRecord>>,
}

impl TaskServer {
    pub fn new(registry: SharedRegistry, bus: Arc<Bus>) -> Self {
        Self {
            registry,
            bus,
            tasks: Mutex::new(HashMap::new()),
        }
    }
}

#[tonic::async_trait]
impl TaskService for TaskServer {
    async fn submit_task(
        &self,
        request: Request<SubmitTaskRequest>,
    ) -> Result<Response<SubmitTaskResponse>, Status> {
        let req = request.into_inner();

        let agent_id = self
            .registry
            .lock()
            .await
            .find_available(&req.capability)
            .into_iter()
            .next()
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "no available agent for capability '{}'",
                    req.capability
                ))
            })?;

        let task_id = Uuid::new_v4().to_string();

        self.bus
            .publish(
                &subject::task_assigned(agent_id),
                &BusMessage::TaskAssigned {
                    agent_id,
                    task_id: task_id.clone(),
                    goal: req.goal.clone(),
                    traceparent: None,
                },
            )
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;

        self.tasks.lock().await.insert(
            task_id.clone(),
            TaskRecord {
                agent_id,
                state: CoreAgentState::Idle,
                detail: Some(req.goal),
            },
        );

        Ok(Response::new(SubmitTaskResponse {
            task_id,
            agent_id: agent_id.to_string(),
        }))
    }

    async fn get_task_status(
        &self,
        request: Request<GetTaskStatusRequest>,
    ) -> Result<Response<GetTaskStatusResponse>, Status> {
        let task_id = request.into_inner().task_id;
        let tasks = self.tasks.lock().await;
        let record = tasks
            .get(&task_id)
            .ok_or_else(|| Status::not_found(format!("unknown task_id: {task_id}")))?;
        Ok(Response::new(GetTaskStatusResponse {
            task_id,
            agent_id: record.agent_id.to_string(),
            state: PbAgentState::from(record.state) as i32,
            detail: record.detail.clone(),
        }))
    }
}

/// Serve [`TaskService`] and [`AgentControlService`] on `addr` until the
/// returned future completes (typically driven to completion by a shutdown
/// signal from the caller).
pub async fn serve(
    addr: SocketAddr,
    registry: SharedRegistry,
    bus: Arc<Bus>,
) -> Result<(), tonic::transport::Error> {
    let task_service = TaskServiceServer::new(TaskServer::new(registry.clone(), bus));
    let control_service = AgentControlServiceServer::new(AgentControlServer::new(registry));

    Server::builder()
        .add_service(task_service)
        .add_service(control_service)
        .serve(addr)
        .await
}

/// Connect to a Locus gRPC endpoint (e.g. `http://127.0.0.1:50051`) and
/// return typed clients for both services over a single shared channel.
pub async fn connect(
    endpoint: impl Into<String>,
) -> Result<
    (
        TaskServiceClient<tonic::transport::Channel>,
        AgentControlServiceClient<tonic::transport::Channel>,
    ),
    tonic::transport::Error,
> {
    let channel = tonic::transport::Endpoint::from_shared(endpoint.into())?
        .connect()
        .await?;
    Ok((
        TaskServiceClient::new(channel.clone()),
        AgentControlServiceClient::new(channel),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_registry() -> SharedRegistry {
        Arc::new(Mutex::new(AgentRegistry::new()))
    }

    #[tokio::test]
    async fn register_transition_deregister_roundtrip() {
        let server = AgentControlServer::new(empty_registry());

        let reg = server
            .register_agent(Request::new(RegisterAgentRequest {
                name: "researcher".into(),
                capabilities: vec!["web_search".into()],
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(Uuid::parse_str(&reg.agent_id).is_ok());

        let transitioned = server
            .transition_state(Request::new(TransitionStateRequest {
                agent_id: reg.agent_id.clone(),
                to: PbAgentState::Thinking as i32,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(transitioned.state, PbAgentState::Thinking as i32);

        // Idle -> Idle is illegal per the FSM (tpt-locus-core/src/agent/state.rs).
        let err = server
            .transition_state(Request::new(TransitionStateRequest {
                agent_id: reg.agent_id.clone(),
                to: PbAgentState::Idle as i32,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);

        server
            .deregister_agent(Request::new(DeregisterAgentRequest {
                agent_id: reg.agent_id,
            }))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn transition_rejects_unknown_agent() {
        let server = AgentControlServer::new(empty_registry());
        let err = server
            .transition_state(Request::new(TransitionStateRequest {
                agent_id: Uuid::new_v4().to_string(),
                to: PbAgentState::Thinking as i32,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn transition_rejects_malformed_agent_id() {
        let server = AgentControlServer::new(empty_registry());
        let err = server
            .transition_state(Request::new(TransitionStateRequest {
                agent_id: "not-a-uuid".into(),
                to: PbAgentState::Thinking as i32,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    // Exercises SubmitTask end-to-end over the real NATS bus, so it needs a
    // broker on DEFAULT_NATS_URL (see docker-compose.yml). Ignored by
    // default so `cargo test --workspace` stays hermetic in CI; run with
    // `cargo test -p tpt-locus-bus -- --ignored` against a live `nats` service.
    #[tokio::test]
    #[ignore = "requires a live NATS broker on DEFAULT_NATS_URL"]
    async fn submit_task_assigns_and_reports_status() {
        let registry = empty_registry();
        registry.lock().await.register(AgentInfo {
            name: "searcher".into(),
            capabilities: ["web_search".to_string()].into_iter().collect(),
            retry_policy: RetryPolicy::default(),
        });
        let bus = Arc::new(Bus::connect(crate::DEFAULT_NATS_URL, 0).await.unwrap());
        let server = TaskServer::new(registry, bus);

        let submitted = server
            .submit_task(Request::new(SubmitTaskRequest {
                capability: "web_search".into(),
                goal: "find the answer".into(),
                payload_json: "{}".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(Uuid::parse_str(&submitted.agent_id).is_ok());

        let status = server
            .get_task_status(Request::new(GetTaskStatusRequest {
                task_id: submitted.task_id,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(status.agent_id, submitted.agent_id);
        assert_eq!(status.detail.as_deref(), Some("find the answer"));
    }
}
