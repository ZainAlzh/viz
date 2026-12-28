// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::rpc::{self, RpcError, RpcRequest, RpcResponse, RpcWriter, error_response, ok_response};
use anyhow::Result;
use serde_json::{Value, json};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use viz_core::VizService;
use viz_core::models::{
    AgentIdParams, CapsuleGetParams, CapsulePreviewParams, McpClaimParams, McpPostParams,
    McpStatusParams, MergeParams, OpenProjectParams, ProjectIdParams, RelaySyncParams,
    SendAgentParams, SpawnAgentParams,
};

const WORKER_COUNT: usize = 4;
const JOB_QUEUE_CAPACITY: usize = 256;

#[derive(Clone, Default)]
pub struct ShutdownSignal {
    inner: Arc<(Mutex<bool>, Condvar)>,
}

impl ShutdownSignal {
    pub fn trigger(&self) {
        let (lock, cvar) = &*self.inner;
        let mut stopped = lock.lock().unwrap_or_else(|p| p.into_inner());
        *stopped = true;
        cvar.notify_all();
    }

    pub fn wait(&self) {
        let (lock, cvar) = &*self.inner;
        let mut stopped = lock.lock().unwrap_or_else(|p| p.into_inner());
        while !*stopped {
            stopped = cvar.wait(stopped).unwrap_or_else(|p| p.into_inner());
        }
    }
}

pub struct Job {
    pub request: RpcRequest,
    pub writer: RpcWriter,
}

/// Starts the bounded worker pool. Requests from every transport funnel through
/// the returned sender; slow calls (worktree creation on big repositories) no
/// longer block client polling.
pub fn start_worker_pool(service: VizService, shutdown: ShutdownSignal) -> SyncSender<Job> {
    let (sender, receiver) = sync_channel::<Job>(JOB_QUEUE_CAPACITY);
    let receiver = Arc::new(Mutex::new(receiver));
    for index in 0..WORKER_COUNT {
        let receiver: Arc<Mutex<Receiver<Job>>> = receiver.clone();
        let service = service.clone();
        let shutdown = shutdown.clone();
        let _ = thread::Builder::new()
            .name(format!("viz-rpc-{index}"))
            .spawn(move || {
                loop {
                    let job = {
                        let guard = receiver.lock().unwrap_or_else(|p| p.into_inner());
                        guard.recv()
                    };
                    let Ok(job) = job else {
                        return;
                    };
                    if job.request.method == "daemon.shutdown" {
                        let _ = job
                            .writer
                            .send(&ok_response(job.request.id, json!({ "stopping": true })));
                        service.shutdown();
                        shutdown.trigger();
                        return;
                    }
                    let response = dispatch(&service, job.request);
                    let _ = job.writer.send(&response);
                }
            });
    }
    sender
}

pub fn dispatch(service: &VizService, request: RpcRequest) -> RpcResponse {
    if request.jsonrpc != "2.0" {
        return error_response(
            request.id,
            rpc::INVALID_REQUEST,
            "jsonrpc must be 2.0".to_string(),
        );
    }
    match dispatch_method(service, &request.method, request.params) {
        Ok(value) => ok_response(request.id, value),
        Err(error) => RpcResponse {
            jsonrpc: "2.0",
            id: request.id,
            result: None,
            error: Some(error),
        },
    }
}

fn dispatch_method(
    service: &VizService,
    method: &str,
    parameters: Value,
) -> Result<Value, RpcError> {
    match method {
        "health" => domain(serde_json::to_value(service.health()).map_err(anyhow::Error::from)),
        "project.open" => {
            let parameters: OpenProjectParams = parse(parameters)?;
            domain(
                service
                    .open_project(&parameters.root_path)
                    .and_then(|value| Ok(serde_json::to_value(value)?)),
            )
        }
        "graph.get" => {
            let parameters: ProjectIdParams = parse(parameters)?;
            domain(
                service
                    .graph(&parameters.project_id)
                    .and_then(|value| Ok(serde_json::to_value(value)?)),
            )
        }
        "agent.spawn" => {
            let parameters: SpawnAgentParams = parse(parameters)?;
            domain(
                service
                    .spawn_agent(parameters)
                    .and_then(|value| Ok(serde_json::to_value(value)?)),
            )
        }
        "agent.send" => {
            let parameters: SendAgentParams = parse(parameters)?;
            domain(
                service
                    .send_agent(parameters)
                    .and_then(|value| Ok(serde_json::to_value(value)?)),
            )
        }
        "agent.stop" => {
            let parameters: AgentIdParams = parse(parameters)?;
            domain(
                service
                    .stop_agent(&parameters)
                    .and_then(|value| Ok(serde_json::to_value(value)?)),
            )
        }
        "capsule.preview" => {
            let parameters: CapsulePreviewParams = parse(parameters)?;
            domain(
                service
                    .preview_capsule(&parameters)
                    .and_then(|value| Ok(serde_json::to_value(value)?)),
            )
        }
        "capsule.get" => {
            let parameters: CapsuleGetParams = parse(parameters)?;
            domain(service.capsule(&parameters.capsule_id))
        }
        "merge.list" => {
            let parameters: ProjectIdParams = parse(parameters)?;
            domain(service.merge_list(&parameters.project_id))
        }
        "merge.accept" => {
            let parameters: MergeParams = parse(parameters)?;
            domain(service.merge_accept(&parameters))
        }
        "merge.discard" => {
            let parameters: MergeParams = parse(parameters)?;
            domain(service.merge_discard(&parameters))
        }
        "mcp.status" => {
            let parameters: McpStatusParams = parse(parameters)?;
            domain(service.mcp_status(&parameters))
        }
        "mcp.claim" => {
            let parameters: McpClaimParams = parse(parameters)?;
            domain(service.mcp_claim(&parameters))
        }
        "mcp.post" => {
            let parameters: McpPostParams = parse(parameters)?;
            domain(service.mcp_post(&parameters))
        }
        "relay.sync" => {
            let parameters: RelaySyncParams = parse(parameters)?;
            domain(
                service
                    .relay_sync(&parameters.project_id, parameters.after_sequence)
                    .and_then(|value| Ok(serde_json::to_value(value)?)),
            )
        }
        "claim.list" => {
            let parameters: ProjectIdParams = parse(parameters)?;
            domain(
                service
                    .graph(&parameters.project_id)
                    .map(|graph| json!({ "claims": graph.claims })),
            )
        }
        _ => Err(RpcError {
            code: rpc::METHOD_NOT_FOUND,
            message: format!("method not found: {method}"),
        }),
    }
}

fn parse<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, RpcError> {
    serde_json::from_value(value).map_err(|error| RpcError {
        code: rpc::INVALID_PARAMS,
        message: format!("invalid method parameters: {error}"),
    })
}

fn domain(result: Result<Value>) -> Result<Value, RpcError> {
    result.map_err(|error| {
        let message = format!("{error:#}");
        let code = if message.contains("overlaps") {
            rpc::CLAIM_CONFLICT
        } else if message.contains("active-agent limit") {
            rpc::LIMIT_REACHED
        } else {
            rpc::DOMAIN_ERROR
        };
        RpcError { code, message }
    })
}
