// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::claims::{CLAIM_LEASE_MINUTES, normalize_pattern, patterns_overlap};
use crate::db::{Db, Transition};
use crate::distill::{DistillJob, DistillerConfig, start_distiller};
use crate::exec::{
    ProcessRegistry, RuntimeConfig, WatchdogConfiguration, run_agent, sweep_stale_turns,
};
use crate::git::{
    ahead_behind, changed_files_between, create_isolated_worktree, inspect_repository, is_dirty,
    merge_branch, prune_worktrees, remove_worktree,
};
use crate::models::{
    Agent, AgentIdParams, AgentStatus, ApprovalPolicy, CapsulePreviewParams, Claim, ContextCapsule,
    GraphSnapshot, HealthResult, HexCoordinate, Message, OpenProjectResult, Project,
    RelaySyncResult, RuntimeId, SendAgentParams, SpawnAgentParams, SpawnMode,
};
use anyhow::{Context, Result, bail};
use chrono::{Duration, Utc};
use serde_json::json;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use uuid::Uuid;

const DIRECTIONS: [(i64, i64); 6] = [(1, 0), (1, -1), (0, -1), (-1, 0), (-1, 1), (0, 1)];
const ROOT_PLACEHOLDER_TASK: &str = "Send a message to start this project.";

/// Statuses from which a new turn may start.
const SENDABLE: [AgentStatus; 5] = [
    AgentStatus::Waiting,
    AgentStatus::Blocked,
    AgentStatus::Complete,
    AgentStatus::Stopped,
    AgentStatus::Failed,
];

/// Statuses that a user stop applies to.
const STOPPABLE: [AgentStatus; 4] = [
    AgentStatus::Starting,
    AgentStatus::Working,
    AgentStatus::Review,
    AgentStatus::Blocked,
];

#[derive(Clone, Debug)]
pub struct ServiceConfiguration {
    pub data_directory: PathBuf,
    pub codex_executable: String,
    pub claude_executable: String,
    pub gemini_executable: String,
    pub stdio_executable: Option<String>,
    pub max_active: usize,
    pub supervision: SupervisionConfiguration,
    pub distiller: DistillerConfig,
    /// The daemon's local-socket name; when set, turns get Viz MCP
    /// coordination tools wired into their runtimes.
    pub mcp_pipe: Option<String>,
}

impl ServiceConfiguration {
    fn runtime_config(&self) -> RuntimeConfig {
        let mut executables = std::collections::HashMap::new();
        executables.insert("codex".to_string(), self.codex_executable.clone());
        executables.insert("claude-code".to_string(), self.claude_executable.clone());
        executables.insert("gemini".to_string(), self.gemini_executable.clone());
        if let Some(stdio) = &self.stdio_executable {
            executables.insert("stdio".to_string(), stdio.clone());
        }
        RuntimeConfig {
            executables,
            mcp_pipe: self.mcp_pipe.clone(),
        }
    }
}

/// Controls the daemon-only supervision duties: sweeping stale turns on start
/// and running the watchdog. Embedders that open the database alongside a live
/// daemon must keep this disabled so only one supervisor owns child processes.
#[derive(Clone, Debug)]
pub struct SupervisionConfiguration {
    pub enabled: bool,
    pub turn_timeout: std::time::Duration,
    pub idle_timeout: std::time::Duration,
    pub tick: std::time::Duration,
}

impl SupervisionConfiguration {
    pub fn daemon() -> Self {
        Self {
            enabled: true,
            turn_timeout: std::time::Duration::from_secs(3_600),
            idle_timeout: std::time::Duration::from_secs(900),
            tick: std::time::Duration::from_secs(15),
        }
    }

    pub fn disabled() -> Self {
        Self {
            enabled: false,
            ..Self::daemon()
        }
    }
}

#[derive(Clone)]
pub struct VizService {
    db: Db,
    configuration: ServiceConfiguration,
    registry: Arc<ProcessRegistry>,
    distiller: Option<std::sync::mpsc::SyncSender<DistillJob>>,
}

impl std::fmt::Debug for VizService {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("VizService")
            .field("configuration", &self.configuration)
            .finish()
    }
}

impl VizService {
    pub fn new(configuration: ServiceConfiguration) -> Result<Self> {
        let db = Db::new(&configuration.data_directory)?;
        let registry = ProcessRegistry::new()?;
        if configuration.supervision.enabled {
            db.prune_events()?;
            sweep_stale_turns(&db)?;
            registry.start_watchdog(
                db.clone(),
                WatchdogConfiguration {
                    turn_timeout: configuration.supervision.turn_timeout,
                    idle_timeout: configuration.supervision.idle_timeout,
                    tick: configuration.supervision.tick,
                },
            );
        }
        let distiller = start_distiller(db.clone(), configuration.distiller.clone());
        let service = Self {
            db,
            configuration,
            registry,
            distiller,
        };
        if service.configuration.supervision.enabled {
            service.collect_worktree_garbage();
        }
        Ok(service)
    }

    /// Prunes stale worktree bookkeeping and removes checkouts of failed or
    /// stopped agents that have been terminal for more than 14 days. Merged
    /// and discarded branches are already cleaned at decision time; completed
    /// but undecided branches are preserved for the merge lane.
    fn collect_worktree_garbage(&self) {
        let Ok(projects) = self.db.projects() else {
            return;
        };
        let cutoff = (Utc::now() - Duration::days(14)).to_rfc3339();
        for project in projects {
            let root = PathBuf::from(&project.root_path);
            if !root.is_dir() {
                continue;
            }
            prune_worktrees(&root);
            let Ok(agents) = self.db.agents(&project.id) else {
                continue;
            };
            for agent in agents {
                let terminal = matches!(agent.status, AgentStatus::Failed | AgentStatus::Stopped);
                let stale = agent.updated_at.as_str() < cutoff.as_str();
                let isolated = agent.worktree_path != project.root_path;
                if terminal && stale && isolated && Path::new(&agent.worktree_path).is_dir() {
                    remove_worktree(
                        &root,
                        Path::new(&agent.worktree_path),
                        agent.branch.as_deref(),
                    );
                }
            }
        }
    }

    /// Cancels every live turn; call on orderly daemon shutdown.
    pub fn shutdown(&self) {
        self.registry.shutdown_all();
    }

    /// Registers a listener invoked (with the project id) after committed
    /// transactions that recorded relay events.
    pub fn set_event_listener(&self, listener: crate::db::EventListener) {
        self.db.set_event_listener(listener);
    }

    /// The newest relay event sequence for a project.
    pub fn last_sequence(&self, project_id: &str) -> Result<i64> {
        self.db.last_sequence(project_id)
    }

    pub fn health(&self) -> HealthResult {
        HealthResult {
            version: env!("CARGO_PKG_VERSION").to_string(),
            database_path: self.db.database_path().to_string_lossy().into_owned(),
            codex_executable: self.configuration.codex_executable.clone(),
            max_active: self.configuration.max_active,
        }
    }

    pub fn open_project(&self, root_path: &str) -> Result<OpenProjectResult> {
        let canonical_root = fs::canonicalize(root_path)
            .with_context(|| format!("project folder does not exist: {root_path}"))?;
        if !canonical_root.is_dir() {
            bail!(
                "project path is not a directory: {}",
                canonical_root.display()
            );
        }
        let root_text = portable_path_text(&canonical_root);
        let root = PathBuf::from(&root_text);
        let orientation = inspect_repository(&root)?;
        let orientation_json = serde_json::to_string(&orientation)?;
        let now = Utc::now().to_rfc3339();

        let project = self.db.write_tx(|tx| {
            let project = if let Some(existing) = tx.project_by_root(&root_text)? {
                tx.update_project_snapshot(
                    &existing.id,
                    &orientation.branch,
                    orientation.dirty,
                    &orientation_json,
                    &now,
                )?;
                tx.project(&existing.id)?
            } else {
                let project = Project {
                    id: Uuid::new_v4().to_string(),
                    name: root
                        .file_name()
                        .and_then(|name| name.to_str())
                        .unwrap_or("Project")
                        .to_string(),
                    root_path: root_text.clone(),
                    git_branch: orientation.branch.clone(),
                    dirty: orientation.dirty,
                };
                tx.insert_project(&project, &orientation_json, &now)?;
                project
            };

            if tx.root_agent(&project.id)?.is_none() {
                let root_agent = Agent {
                    id: Uuid::new_v4().to_string(),
                    project_id: project.id.clone(),
                    parent_id: None,
                    label: "Origin".to_string(),
                    role: "Lead agent".to_string(),
                    task: ROOT_PLACEHOLDER_TASK.to_string(),
                    status: AgentStatus::Waiting,
                    spawn_mode: SpawnMode::Root,
                    runtime: RuntimeId::codex(),
                    approval_policy: ApprovalPolicy::Auto,
                    model: "default".to_string(),
                    worktree_path: project.root_path.clone(),
                    branch: Some(project.git_branch.clone()),
                    coordinate: HexCoordinate { q: 0, r: 0 },
                    summary: "Project context is ready.".to_string(),
                    context_items: (orientation.instruction_files.len()
                        + orientation.manifests.len()
                        + 3) as i64,
                    capsule_id: None,
                    merge_status: None,
                    session_id: None,
                    created_at: now.clone(),
                    updated_at: now.clone(),
                };
                tx.insert_agent(&root_agent)?;
                tx.record_event(
                    &project.id,
                    "project.opened",
                    &json!({ "project": project, "rootAgentId": root_agent.id }),
                    &now,
                )?;
            }
            Ok(project)
        })?;

        Ok(OpenProjectResult { project })
    }

    pub fn graph(&self, project_id: &str) -> Result<GraphSnapshot> {
        Ok(GraphSnapshot {
            project: self.db.project(project_id)?,
            agents: self.db.agents(project_id)?,
            edges: self.db.edges(project_id)?,
            claims: self.db.claims(project_id)?,
            messages: self.db.messages(project_id)?,
            metrics: self.db.project_metrics(project_id)?,
            last_sequence: self.db.last_sequence(project_id)?,
        })
    }

    pub fn preview_capsule(&self, parameters: &CapsulePreviewParams) -> Result<ContextCapsule> {
        let parent = self.db.agent(&parameters.parent_id)?;
        if parent.project_id != parameters.project_id {
            bail!("parent agent does not belong to this project");
        }
        self.assemble_capsule(&parent, &parameters.assignment)
    }

    pub fn spawn_agent(&self, parameters: SpawnAgentParams) -> Result<Agent> {
        if parameters.mode == SpawnMode::Root {
            bail!("root agents cannot be spawned from a map port");
        }
        if parameters.task.trim().is_empty() {
            bail!("an agent assignment is required");
        }
        let existing_agents = self.db.agents(&parameters.project_id)?;
        if existing_agents.len() >= 1_000 {
            bail!("this project has reached the 1,000 persisted-node limit");
        }
        let parent = self.db.agent(&parameters.parent_id)?;
        if parent.project_id != parameters.project_id {
            bail!("parent agent does not belong to this project");
        }
        let direction = DIRECTIONS
            .get(parameters.direction)
            .context("direction must be between 0 and 5")?;

        // Early claim validation for a fast error before any expensive work.
        // The authoritative re-check happens inside the insert transaction.
        let now = Utc::now().to_rfc3339();
        if let Err(error) = validate_claims(
            &self.db.claims(&parameters.project_id)?,
            &parameters.parent_id,
            &parameters.claims,
        ) {
            self.db.write_tx(|tx| {
                tx.record_collision(
                    &parameters.project_id,
                    &json!({
                        "parentId": parameters.parent_id,
                        "claims": parameters.claims,
                        "message": error.to_string()
                    }),
                    &now,
                )
            })?;
            return Err(error);
        }

        let project = self.db.project(&parameters.project_id)?;
        let id = Uuid::new_v4().to_string();
        let capsule = if parameters.mode == SpawnMode::SameTask {
            Some(self.assemble_capsule(&parent, &parameters.task)?)
        } else {
            None
        };

        let (worktree_path, branch, snapshot_commit) = if parameters.writable {
            let directory = self
                .configuration
                .data_directory
                .join("worktrees")
                .join(&project.id);
            let result = create_isolated_worktree(Path::new(&project.root_path), &directory, &id)?;
            (
                result.path.to_string_lossy().into_owned(),
                Some(result.branch),
                Some(result.snapshot_commit),
            )
        } else {
            (project.root_path.clone(), None, None)
        };

        let mut agent = Agent {
            id: id.clone(),
            project_id: project.id.clone(),
            parent_id: Some(parent.id.clone()),
            label: String::new(),
            role: parameters.role.trim().to_string(),
            task: parameters.task.trim().to_string(),
            status: AgentStatus::Waiting,
            spawn_mode: parameters.mode,
            runtime: parameters.runtime,
            approval_policy: parameters.approval_policy,
            model: parameters.model,
            worktree_path,
            branch: branch.clone(),
            coordinate: HexCoordinate { q: 0, r: 0 },
            summary: if capsule.is_some() {
                "Handoff capsule is ready."
            } else {
                "Fresh project orientation is ready."
            }
            .to_string(),
            context_items: capsule
                .as_ref()
                .map(|value| value.evidence.len() as i64 + 4)
                .unwrap_or(5),
            capsule_id: capsule.as_ref().map(|value| value.id.clone()),
            merge_status: None,
            session_id: None,
            created_at: now.clone(),
            updated_at: now.clone(),
        };

        let inserted = self.db.write_tx(|tx| {
            // Authoritative node cap, coordinate/label allocation, and claim
            // validation all run atomically against committed state so
            // concurrent spawn RPCs never collide on coordinates or labels.
            let committed_agents = tx.agents(&parameters.project_id)?;
            if committed_agents.len() >= 1_000 {
                bail!("this project has reached the 1,000 persisted-node limit");
            }
            let occupied = committed_agents
                .iter()
                .map(|existing| (existing.coordinate.q, existing.coordinate.r))
                .collect::<HashSet<_>>();
            let mut distance = 1_i64;
            agent.coordinate = loop {
                let candidate = (
                    parent.coordinate.q + direction.0 * distance,
                    parent.coordinate.r + direction.1 * distance,
                );
                if !occupied.contains(&candidate) {
                    break HexCoordinate {
                        q: candidate.0,
                        r: candidate.1,
                    };
                }
                distance += 1;
            };
            agent.label = format!("Node {:02}", committed_agents.len() + 1);

            let normalized_claims = validate_claims(
                &tx.claims(&parameters.project_id)?,
                &parameters.parent_id,
                &parameters.claims,
            )?;
            if let Some(capsule) = &capsule {
                tx.insert_capsule(&capsule.id, &project.id, &parent.id, capsule, &now)?;
            }
            tx.insert_agent(&agent)?;
            for pattern in normalized_claims {
                let claim = Claim {
                    id: Uuid::new_v4().to_string(),
                    agent_id: id.clone(),
                    pattern,
                    kind: "write".to_string(),
                    expires_at: (Utc::now() + Duration::minutes(CLAIM_LEASE_MINUTES)).to_rfc3339(),
                };
                tx.insert_claim(&project.id, &claim, &now)?;
            }
            tx.record_event(
				&project.id,
				"agent.spawned",
				&json!({ "agent": agent, "snapshotCommit": snapshot_commit, "capsuleId": agent.capsule_id }),
				&now,
			)?;
            Ok(())
        });
        if let Err(error) = inserted {
            if parameters.writable {
                remove_worktree(
                    Path::new(&project.root_path),
                    Path::new(&agent.worktree_path),
                    branch.as_deref(),
                );
            }
            return Err(error);
        }
        if let (Some(distiller), Some(capsule_id)) = (&self.distiller, &agent.capsule_id) {
            let _ = distiller.try_send(DistillJob {
                capsule_id: capsule_id.clone(),
                project_id: project.id.clone(),
                parent_agent_id: parent.id.clone(),
            });
        }
        Ok(agent)
    }

    pub fn send_agent(&self, parameters: SendAgentParams) -> Result<Agent> {
        if parameters.prompt.trim().is_empty() {
            bail!("message cannot be empty");
        }
        let max_active = self.configuration.max_active;
        let now = Utc::now().to_rfc3339();
        let agent = self.db.write_tx(|tx| {
            let mut agent = tx.agent(&parameters.agent_id)?;
            if agent.project_id != parameters.project_id {
                bail!("agent does not belong to this project");
            }
            if matches!(
                agent.status,
                AgentStatus::Starting | AgentStatus::Working | AgentStatus::Review
            ) {
                bail!("agent is already processing a turn");
            }
            if tx.active_agent_count(&parameters.project_id)? >= max_active {
                bail!("the project active-agent limit ({max_active}) has been reached");
            }
            if agent.spawn_mode == SpawnMode::Root
                && agent.status == AgentStatus::Waiting
                && agent.task == ROOT_PLACEHOLDER_TASK
            {
                tx.update_agent_task(&agent.id, parameters.prompt.trim(), &now)?;
            }
            let message = Message {
                id: Uuid::new_v4().to_string(),
                agent_id: agent.id.clone(),
                role: "user".to_string(),
                body: parameters.prompt.trim().to_string(),
                created_at: now.clone(),
            };
            tx.insert_message(&parameters.project_id, &message)?;
            if let Transition::Rejected { current } = tx.transition_agent(
                &agent.id,
                &SENDABLE,
                AgentStatus::Starting,
                "Preparing live context…",
                &now,
            )? {
                bail!("agent cannot start a turn from status {}", current.as_str());
            }
            tx.renew_agent_claims(
                &agent.id,
                &(Utc::now() + Duration::minutes(CLAIM_LEASE_MINUTES)).to_rfc3339(),
            )?;
            tx.record_event(
                &parameters.project_id,
                "agent.message",
                &json!({ "agentId": agent.id, "messageId": message.id }),
                &now,
            )?;
            agent = tx.agent(&parameters.agent_id)?;
            Ok(agent)
        })?;

        let launched = self.launch_turn(&agent, parameters.prompt.trim());
        if let Err(error) = launched {
            let failure = format!("The turn could not start: {error:#}");
            let fail_now = Utc::now().to_rfc3339();
            self.db.write_tx(|tx| {
                tx.transition_agent(
                    &agent.id,
                    &[AgentStatus::Starting],
                    AgentStatus::Failed,
                    &truncate(&failure, 180),
                    &fail_now,
                )?;
                tx.release_agent_claims(&agent.id, &fail_now)?;
                tx.record_event(
                    &agent.project_id,
                    "agent.failed",
                    &json!({ "agentId": agent.id, "error": failure }),
                    &fail_now,
                )?;
                Ok(())
            })?;
            return Err(error);
        }
        self.db.agent(&parameters.agent_id)
    }

    fn launch_turn(&self, agent: &Agent, prompt: &str) -> Result<()> {
        let prompt = self.live_prompt(agent, prompt)?;
        let db = self.db.clone();
        let registry = self.registry.clone();
        let runtime = self.configuration.runtime_config();
        let runner_agent = agent.clone();
        thread::Builder::new()
            .name(format!("viz-agent-{}", &agent.id[..agent.id.len().min(8)]))
            .spawn(move || run_agent(db, registry, runtime, runner_agent, prompt))?;
        Ok(())
    }

    pub fn stop_agent(&self, parameters: &AgentIdParams) -> Result<Agent> {
        let now = Utc::now().to_rfc3339();
        let agent = self.db.write_tx(|tx| {
            let agent = tx.agent(&parameters.agent_id)?;
            if agent.project_id != parameters.project_id {
                bail!("agent does not belong to this project");
            }
            if let Transition::Rejected { current } = tx.transition_agent(
                &agent.id,
                &STOPPABLE,
                AgentStatus::Stopped,
                "Stopped by user.",
                &now,
            )? {
                bail!(
                    "agent is not processing a turn (status: {})",
                    current.as_str()
                );
            }
            tx.release_agent_claims(&agent.id, &now)?;
            tx.record_event(
                &parameters.project_id,
                "agent.stopped",
                &json!({ "agentId": agent.id }),
                &now,
            )?;
            let cursor = tx.last_sequence(&parameters.project_id)?;
            tx.set_agent_last_seen(&agent.id, cursor)?;
            tx.agent(&parameters.agent_id)
        })?;
        // Kill the live process tree after the stop outcome is durable.
        self.registry.cancel(&parameters.agent_id);
        Ok(agent)
    }

    fn authorize_mcp(&self, agent_id: &str, token: &str) -> Result<Agent> {
        if !self.registry.validate_token(agent_id, token) {
            bail!("invalid or expired turn token");
        }
        self.db.agent(agent_id)
    }

    /// MCP tool: the live coordination picture from one agent's seat.
    pub fn mcp_status(
        &self,
        parameters: &crate::models::McpStatusParams,
    ) -> Result<serde_json::Value> {
        let agent = self.authorize_mcp(&parameters.agent_id, &parameters.token)?;
        let agents = self.db.agents(&agent.project_id)?;
        let claims = self.db.claims(&agent.project_id)?;
        let last_seen = self.db.agent_last_seen(&agent.id)?;
        let notable = self
            .db
            .events_after(&agent.project_id, last_seen)?
            .into_iter()
            .filter(|event| event.kind != "runtime.event")
            .collect::<Vec<_>>();
        let events = notable[notable.len().saturating_sub(20)..]
            .iter()
            .map(|event| json!({ "kind": event.kind, "payload": event.payload, "at": event.created_at }))
            .collect::<Vec<_>>();
        Ok(json!({
            "self": {
                "id": agent.id,
                "label": agent.label,
                "task": agent.task,
                "status": agent.status.as_str(),
                "worktree": agent.worktree_path,
            },
            "neighbors": agents
                .iter()
                .filter(|candidate| candidate.id != agent.id)
                .map(|candidate| json!({
                    "label": candidate.label,
                    "role": candidate.role,
                    "status": candidate.status.as_str(),
                    "task": truncate(&candidate.task, 200),
                }))
                .collect::<Vec<_>>(),
            "claims": claims
                .iter()
                .map(|claim| json!({
                    "agentId": claim.agent_id,
                    "mine": claim.agent_id == agent.id,
                    "pattern": claim.pattern,
                    "kind": claim.kind,
                    "expiresAt": claim.expires_at,
                }))
                .collect::<Vec<_>>(),
            "recentEvents": events,
        }))
    }

    /// MCP tool: take or release write claims mid-turn.
    pub fn mcp_claim(
        &self,
        parameters: &crate::models::McpClaimParams,
    ) -> Result<serde_json::Value> {
        let agent = self.authorize_mcp(&parameters.agent_id, &parameters.token)?;
        let now = Utc::now().to_rfc3339();
        match parameters.action.as_str() {
            "take" => {
                let taken = self.db.write_tx(|tx| {
                    let normalized_claims = validate_claims(
                        &tx.claims(&agent.project_id)?,
                        &agent.id,
                        &parameters.patterns,
                    )?;
                    let mut taken = Vec::new();
                    for pattern in normalized_claims {
                        let claim = Claim {
                            id: Uuid::new_v4().to_string(),
                            agent_id: agent.id.clone(),
                            pattern,
                            kind: "write".to_string(),
                            expires_at: (Utc::now() + Duration::minutes(CLAIM_LEASE_MINUTES))
                                .to_rfc3339(),
                        };
                        tx.insert_claim(&agent.project_id, &claim, &now)?;
                        taken.push(claim.pattern);
                    }
                    tx.record_event(
                        &agent.project_id,
                        "claim.taken",
                        &json!({ "agentId": agent.id, "patterns": taken }),
                        &now,
                    )?;
                    Ok(taken)
                });
                match taken {
                    Ok(taken) => Ok(json!({ "taken": taken })),
                    Err(error) => {
                        self.db.write_tx(|tx| {
                            tx.record_collision(
                                &agent.project_id,
                                &json!({
                                    "agentId": agent.id,
                                    "claims": parameters.patterns,
                                    "message": error.to_string()
                                }),
                                &now,
                            )
                        })?;
                        Err(error)
                    }
                }
            }
            "release" => {
                let released = self.db.write_tx(|tx| {
                    if parameters.patterns.is_empty() {
                        tx.release_agent_claims(&agent.id, &now)
                    } else {
                        let mut released = 0;
                        for pattern in &parameters.patterns {
                            released += tx.release_agent_claim_pattern(
                                &agent.id,
                                &normalize_pattern(pattern),
                                &now,
                            )?;
                        }
                        Ok(released)
                    }
                })?;
                Ok(json!({ "released": released }))
            }
            other => bail!("unknown claim action: {other} (use \"take\" or \"release\")"),
        }
    }

    /// MCP tool: broadcast progress, or mark this agent blocked.
    pub fn mcp_post(&self, parameters: &crate::models::McpPostParams) -> Result<serde_json::Value> {
        let agent = self.authorize_mcp(&parameters.agent_id, &parameters.token)?;
        if !matches!(
            parameters.kind.as_str(),
            "progress" | "blocked" | "question"
        ) {
            bail!(
                "unknown post kind: {} (use progress, blocked, or question)",
                parameters.kind
            );
        }
        let now = Utc::now().to_rfc3339();
        self.db.write_tx(|tx| {
            tx.update_agent_summary(&agent.id, &truncate(&parameters.message, 180), &now)?;
            if parameters.kind == "blocked" {
                tx.transition_agent(
                    &agent.id,
                    &[AgentStatus::Working, AgentStatus::Review],
                    AgentStatus::Blocked,
                    &truncate(&parameters.message, 180),
                    &now,
                )?;
            }
            tx.record_event(
                &agent.project_id,
                "agent.progress",
                &json!({
                    "agentId": agent.id,
                    "kind": parameters.kind,
                    "message": parameters.message
                }),
                &now,
            )?;
            Ok(())
        })?;
        Ok(json!({ "posted": true }))
    }

    /// Completed agent branches awaiting a merge-lane decision, with
    /// ahead/behind counts and changed files against the project branch.
    pub fn merge_list(&self, project_id: &str) -> Result<serde_json::Value> {
        let project = self.db.project(project_id)?;
        let root = PathBuf::from(&project.root_path);
        let mut candidates = Vec::new();
        for agent in self.db.agents(project_id)? {
            let Some(branch) = &agent.branch else {
                continue;
            };
            if agent.status != AgentStatus::Complete
                || agent.spawn_mode == SpawnMode::Root
                || self.db.merge_status(&agent.id)?.is_some()
            {
                continue;
            }
            let (ahead, behind) = ahead_behind(&root, "HEAD", branch).unwrap_or((0, 0));
            candidates.push(json!({
                "agentId": agent.id,
                "label": agent.label,
                "task": truncate(&agent.task, 200),
                "branch": branch,
                "ahead": ahead,
                "behind": behind,
                "changedFiles": changed_files_between(&root, "HEAD", branch),
            }));
        }
        Ok(json!({ "candidates": candidates }))
    }

    /// Merges a completed agent branch into the project checkout. Refuses on
    /// a dirty tree; on conflict the merge is aborted and the conflicting
    /// files are reported. Success removes the worktree and branch.
    pub fn merge_accept(
        &self,
        parameters: &crate::models::MergeParams,
    ) -> Result<serde_json::Value> {
        let (project, agent, branch) = self.merge_candidate(parameters)?;
        let root = PathBuf::from(&project.root_path);
        if is_dirty(&root)? {
            bail!(
                "the project checkout has uncommitted changes; commit or stash them before merging"
            );
        }
        merge_branch(
            &root,
            &branch,
            &format!(
                "Merge Viz agent {} ({})",
                agent.label,
                truncate(&agent.task, 60)
            ),
        )?;
        let now = Utc::now().to_rfc3339();
        self.db.write_tx(|tx| {
            tx.set_agent_merge_status(&agent.id, "merged", &now)?;
            tx.record_event(
                &project.id,
                "merge.accepted",
                &json!({ "agentId": agent.id, "branch": branch }),
                &now,
            )?;
            Ok(())
        })?;
        remove_worktree(&root, Path::new(&agent.worktree_path), Some(&branch));
        Ok(json!({ "merged": true, "branch": branch }))
    }

    /// Discards a completed agent branch: the worktree and branch are
    /// removed without merging.
    pub fn merge_discard(
        &self,
        parameters: &crate::models::MergeParams,
    ) -> Result<serde_json::Value> {
        let (project, agent, branch) = self.merge_candidate(parameters)?;
        let root = PathBuf::from(&project.root_path);
        let now = Utc::now().to_rfc3339();
        self.db.write_tx(|tx| {
            tx.set_agent_merge_status(&agent.id, "discarded", &now)?;
            tx.record_event(
                &project.id,
                "merge.discarded",
                &json!({ "agentId": agent.id, "branch": branch }),
                &now,
            )?;
            Ok(())
        })?;
        remove_worktree(&root, Path::new(&agent.worktree_path), Some(&branch));
        Ok(json!({ "discarded": true, "branch": branch }))
    }

    fn merge_candidate(
        &self,
        parameters: &crate::models::MergeParams,
    ) -> Result<(Project, Agent, String)> {
        let project = self.db.project(&parameters.project_id)?;
        let agent = self.db.agent(&parameters.agent_id)?;
        if agent.project_id != parameters.project_id {
            bail!("agent does not belong to this project");
        }
        if agent.status != AgentStatus::Complete {
            bail!(
                "only completed agents can enter the merge lane (status: {})",
                agent.status.as_str()
            );
        }
        if let Some(decided) = self.db.merge_status(&agent.id)? {
            bail!("this agent branch was already {decided}");
        }
        let branch = agent
            .branch
            .clone()
            .context("this agent has no isolated branch to merge")?;
        Ok((project, agent, branch))
    }

    /// Current state of a persisted capsule, including its distillation.
    pub fn capsule(&self, capsule_id: &str) -> Result<serde_json::Value> {
        let (body, distilled, status) = self
            .db
            .capsule_with_status(capsule_id)?
            .with_context(|| format!("capsule {capsule_id} was not found"))?;
        Ok(json!({
            "capsuleId": capsule_id,
            "body": serde_json::from_str::<serde_json::Value>(&body).unwrap_or(serde_json::Value::Null),
            "distilled": distilled
                .and_then(|value| serde_json::from_str::<serde_json::Value>(&value).ok()),
            "distillStatus": status,
        }))
    }

    pub fn relay_sync(&self, project_id: &str, after_sequence: i64) -> Result<RelaySyncResult> {
        let events = self.db.events_after(project_id, after_sequence)?;
        let last_sequence = events
            .last()
            .map(|event| event.sequence)
            .unwrap_or(after_sequence);
        Ok(RelaySyncResult {
            events,
            last_sequence,
        })
    }

    fn assemble_capsule(
        &self,
        parent: &Agent,
        requested_assignment: &str,
    ) -> Result<ContextCapsule> {
        let project = self.db.project(&parent.project_id)?;
        let agents = self.db.agents(&parent.project_id)?;
        let claims = self.db.claims(&parent.project_id)?;
        let recent_messages = self.db.recent_messages(&parent.id, 8)?;
        let repository = inspect_repository(Path::new(&parent.worktree_path))?;
        let assignment = if requested_assignment.trim().is_empty() {
            &parent.task
        } else {
            requested_assignment.trim()
        };
        let latest_assistant = recent_messages
            .iter()
            .rev()
            .find(|message| message.role == "assistant")
            .map(|message| truncate(&message.body, 600));
        let neighboring_work = agents
            .iter()
            .filter(|agent| {
                agent.id != parent.id
                    && matches!(
                        agent.status,
                        AgentStatus::Starting | AgentStatus::Working | AgentStatus::Review
                    )
            })
            .take(20)
            .map(|agent| {
                format!(
                    "{} ({}) — {}",
                    agent.label,
                    agent.status.as_str(),
                    truncate(&agent.task, 180)
                )
            })
            .collect::<Vec<_>>();
        let parent_claims = claims
            .iter()
            .filter(|claim| claim.agent_id == parent.id)
            .map(|claim| format!("{} {}", claim.kind, claim.pattern))
            .collect::<Vec<_>>();

        let mut evidence = vec![
            format!("Assignment: {}", truncate(assignment, 400)),
            format!("Parent task: {}", truncate(&parent.task, 400)),
            format!(
                "Repository: {} on {} at {}",
                project.name,
                repository.branch,
                truncate(&repository.head, 12)
            ),
        ];
        if let Some(latest) = latest_assistant {
            evidence.push(format!("Latest parent result: {latest}"));
        } else {
            evidence.push("The parent has no assistant result yet; use its assignment and current repository state.".to_string());
        }
        if !repository.status.is_empty() {
            evidence.push(format!(
                "Current changes: {}",
                repository
                    .status
                    .iter()
                    .take(20)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if !parent_claims.is_empty() {
            evidence.push(format!("Parent claims: {}", parent_claims.join(", ")));
        }
        let mut risks = Vec::new();
        if repository.dirty {
            risks.push("The parent worktree contains uncommitted changes; the child starts from a private snapshot commit.".to_string());
        }
        if !neighboring_work.is_empty() {
            risks.push("Other agents are active. Read the live relay map again before expanding file scope.".to_string());
        }
        let summary = format!(
            "Continue the parent’s work on “{}”. The capsule was assembled from relay events, current Git state, recent parent results, and active claims; it is not a copied conversation transcript.",
            truncate(assignment, 180)
        );
        let token_estimate = (summary.len()
            + evidence.iter().map(String::len).sum::<usize>()
            + neighboring_work.iter().map(String::len).sum::<usize>()
            + risks.iter().map(String::len).sum::<usize>())
        .div_ceil(4);
        Ok(ContextCapsule {
            id: Uuid::new_v4().to_string(),
            parent_agent_id: parent.id.clone(),
            title: format!("Handoff from {}", parent.label),
            assignment: assignment.to_string(),
            summary,
            evidence,
            neighboring_work,
            risks,
            token_estimate,
        })
    }

    fn live_prompt(&self, agent: &Agent, user_prompt: &str) -> Result<String> {
        let project = self.db.project(&agent.project_id)?;
        let repository = inspect_repository(Path::new(&agent.worktree_path))?;
        let orientation = serde_json::to_string_pretty(&repository)?;
        let agents = self.db.agents(&agent.project_id)?;
        let claims = self.db.claims(&agent.project_id)?;
        // On resume turns, digest what happened on the map since this agent's
        // previous turn ended.
        let last_seen = self.db.agent_last_seen(&agent.id)?;
        let digest = if agent.session_id.is_some() && last_seen > 0 {
            let lines = self
                .db
                .events_after(&agent.project_id, last_seen)?
                .into_iter()
                .filter(|event| event.kind != "runtime.event")
                .take(20)
                .map(|event| {
                    format!(
                        "- {} {}",
                        event.kind,
                        truncate(&event.payload.to_string(), 220)
                    )
                })
                .collect::<Vec<_>>();
            if lines.is_empty() {
                "Nothing notable happened on the map since your last turn.".to_string()
            } else {
                lines.join("\n")
            }
        } else {
            "This is your first turn; the sections below are the current state.".to_string()
        };
        let neighbors = agents
            .iter()
            .filter(|candidate| candidate.id != agent.id)
            .take(24)
            .map(|candidate| {
                format!(
                    "- {} [{}] {} — {}",
                    candidate.label,
                    candidate.status.as_str(),
                    candidate.role,
                    truncate(&candidate.task, 220)
                )
            })
            .collect::<Vec<_>>();
        let claim_map = claims
            .iter()
            .take(50)
            .map(|claim| {
                format!(
                    "- agent {}: {} {} (lease {})",
                    &claim.agent_id[..claim.agent_id.len().min(8)],
                    claim.kind,
                    claim.pattern,
                    claim.expires_at
                )
            })
            .collect::<Vec<_>>();
        let capsule = agent
            .capsule_id
            .as_deref()
            .map(|id| self.db.capsule_with_status(id))
            .transpose()?
            .flatten()
            .map(|(body, distilled, status)| {
                // Prefer the distilled brief once the background distiller has
                // produced one; the deterministic capsule is always available.
                match (status.as_str(), distilled) {
                    ("ready", Some(distilled)) => {
                        serde_json::from_str::<serde_json::Value>(&distilled)
                            .ok()
                            .and_then(|value| {
                                value
                                    .get("brief")
                                    .and_then(serde_json::Value::as_str)
                                    .map(str::to_string)
                            })
                            .map(|brief| format!("{brief}\n\n(Structured capsule data: {body})"))
                            .unwrap_or(body)
                    }
                    _ => body,
                }
            })
            .unwrap_or_else(|| {
                "None. This is a fresh task with project orientation only.".to_string()
            });

        Ok(format!(
            r#"# Viz relay context

You are `{label}`, a coding agent coordinated by Viz. Work only toward the assignment below.
Other agents may be working concurrently. The relay snapshot is authoritative for coordination;
do not create or update a shared AGENTS.md progress log. Before touching files outside your
assignment or write claims, inspect the repository and avoid overlapping active work. Your Git
worktree is isolated, but semantic collisions are still possible.

## Assignment
{task}

## Isolation
- Project: {project_name}
- Worktree: {worktree}
- Branch: {branch}
- Spawn mode: {spawn_mode}
- Runtime: {runtime}

## Since your last turn
{digest}

## Same-task handoff capsule
{capsule}

## Active neighboring agents
{neighbors}

## Active claims
{claims}

## Current repository orientation
```json
{orientation}
```

## User message
{user_prompt}

When you finish, report the outcome, validation performed, files changed, and any remaining risk.
"#,
            label = agent.label,
            task = agent.task,
            project_name = project.name,
            worktree = agent.worktree_path,
            branch = agent.branch.as_deref().unwrap_or(&project.git_branch),
            spawn_mode = agent.spawn_mode.as_str(),
            runtime = agent.runtime.as_str(),
            digest = digest,
            capsule = capsule,
            neighbors = if neighbors.is_empty() {
                "None.".to_string()
            } else {
                neighbors.join("\n")
            },
            claims = if claim_map.is_empty() {
                "None.".to_string()
            } else {
                claim_map.join("\n")
            },
            orientation = orientation,
            user_prompt = user_prompt.trim(),
        ))
    }
}

fn validate_claims(claims: &[Claim], parent_id: &str, requested: &[String]) -> Result<Vec<String>> {
    let mut normalized_all = Vec::with_capacity(requested.len());
    for pattern in requested {
        let normalized = normalize_pattern(pattern);
        if normalized.is_empty() {
            bail!(
                "claim pattern '{pattern}' normalizes to empty; specify a path or use '**' to explicitly claim the whole repository"
            );
        }
        if let Some(conflict) = claims.iter().find(|claim| {
            claim.agent_id != parent_id
                && claim.kind == "write"
                && patterns_overlap(&normalized, &claim.pattern)
        }) {
            bail!(
                "write claim {normalized} overlaps {} held by agent {} until {}",
                conflict.pattern,
                &conflict.agent_id[..conflict.agent_id.len().min(8)],
                conflict.expires_at
            );
        }
        normalized_all.push(normalized);
    }
    Ok(normalized_all)
}

fn truncate(value: &str, maximum: usize) -> String {
    if value.chars().count() <= maximum {
        return value.to_string();
    }
    let mut result = value
        .chars()
        .take(maximum.saturating_sub(1))
        .collect::<String>();
    result.push('…');
    result
}

fn portable_path_text(path: &Path) -> String {
    let text = path.to_string_lossy();
    if let Some(unc) = text.strip_prefix(r"\\?\UNC\") {
        return format!(r"\\{unc}");
    }
    text.strip_prefix(r"\\?\").unwrap_or(&text).to_string()
}

#[cfg(test)]
mod tests {
    use super::{ServiceConfiguration, VizService, portable_path_text};
    use crate::models::{AgentIdParams, ApprovalPolicy, RuntimeId, SpawnAgentParams, SpawnMode};
    use std::fs;
    use std::path::Path;
    use std::process::Command;
    use tempfile::TempDir;

    #[test]
    fn same_task_uses_capsule_and_private_dirty_snapshot() {
        let fixture = repository_fixture();
        fs::write(
            fixture.path().join("working.txt"),
            "uncommitted parent state\n",
        )
        .unwrap();
        let data = TempDir::new().unwrap();
        let service = service(&data);
        let opened = service
            .open_project(fixture.path().to_str().unwrap())
            .unwrap();
        let root = service.graph(&opened.project.id).unwrap().agents.remove(0);
        let child = service
            .spawn_agent(SpawnAgentParams {
                project_id: opened.project.id,
                parent_id: root.id,
                direction: 0,
                mode: SpawnMode::SameTask,
                task: "Continue the implementation".to_string(),
                role: "Implementation agent".to_string(),
                runtime: RuntimeId::codex(),
                approval_policy: ApprovalPolicy::Auto,
                model: "default".to_string(),
                writable: true,
                claims: vec!["src/auth/**".to_string()],
            })
            .unwrap();

        assert!(child.capsule_id.is_some());
        assert!(child.branch.as_deref().unwrap().starts_with("viz/agent/"));
        assert!(
            Path::new(&child.worktree_path)
                .join("working.txt")
                .is_file()
        );
    }

    #[test]
    fn new_task_has_no_parent_capsule_and_overlapping_claim_is_rejected() {
        let fixture = repository_fixture();
        let data = TempDir::new().unwrap();
        let service = service(&data);
        let opened = service
            .open_project(fixture.path().to_str().unwrap())
            .unwrap();
        let root = service.graph(&opened.project.id).unwrap().agents.remove(0);
        let first = service
            .spawn_agent(SpawnAgentParams {
                project_id: opened.project.id.clone(),
                parent_id: root.id.clone(),
                direction: 0,
                mode: SpawnMode::NewTask,
                task: "Build authentication".to_string(),
                role: "Implementation agent".to_string(),
                runtime: RuntimeId::codex(),
                approval_policy: ApprovalPolicy::Auto,
                model: "default".to_string(),
                writable: false,
                claims: vec!["src/auth/**".to_string()],
            })
            .unwrap();
        assert!(first.capsule_id.is_none());

        let conflict = service.spawn_agent(SpawnAgentParams {
            project_id: opened.project.id,
            parent_id: root.id,
            direction: 1,
            mode: SpawnMode::NewTask,
            task: "Edit the session code".to_string(),
            role: "Review agent".to_string(),
            runtime: RuntimeId::codex(),
            approval_policy: ApprovalPolicy::Auto,
            model: "default".to_string(),
            writable: false,
            claims: vec!["src/auth/session.ts".to_string()],
        });
        assert!(conflict.unwrap_err().to_string().contains("overlaps"));
        let graph = service.graph(&first.project_id).unwrap();
        assert_eq!(graph.metrics.collision_warnings, 1);
    }

    #[test]
    fn stopping_an_idle_agent_is_rejected_without_destroying_state() {
        let fixture = repository_fixture();
        let data = TempDir::new().unwrap();
        let service = service(&data);
        let opened = service
            .open_project(fixture.path().to_str().unwrap())
            .unwrap();
        let root = service.graph(&opened.project.id).unwrap().agents.remove(0);
        let stopped = service.stop_agent(&AgentIdParams {
            project_id: opened.project.id.clone(),
            agent_id: root.id.clone(),
        });
        assert!(
            stopped
                .unwrap_err()
                .to_string()
                .contains("not processing a turn")
        );
        let graph = service.graph(&opened.project.id).unwrap();
        assert_eq!(graph.agents[0].status.as_str(), "waiting");
    }

    #[test]
    fn windows_extended_paths_are_not_exposed_on_the_wire() {
        let path = Path::new(r"\\?\D:\Workspace\Viz");
        assert_eq!(portable_path_text(path), r"D:\Workspace\Viz");
    }

    #[test]
    fn empty_after_normalization_claims_are_rejected() {
        let data = TempDir::new().unwrap();
        let repository = repository_fixture();
        let service = service(&data);
        let opened = service
            .open_project(repository.path().to_str().unwrap())
            .unwrap();
        let root_id = service.graph(&opened.project.id).unwrap().agents[0]
            .id
            .clone();

        for bad in ["", "/", ".", "../.."] {
            let error = service
                .spawn_agent(SpawnAgentParams {
                    project_id: opened.project.id.clone(),
                    parent_id: root_id.clone(),
                    direction: 0,
                    mode: SpawnMode::NewTask,
                    task: "Invalid root claim".to_string(),
                    role: "worker".to_string(),
                    runtime: RuntimeId::codex(),
                    approval_policy: ApprovalPolicy::Auto,
                    model: "gpt-5.4".to_string(),
                    writable: false,
                    claims: vec![bad.to_string()],
                })
                .unwrap_err();
            assert!(
                error.to_string().contains("normalizes to empty"),
                "unexpected error for '{bad}': {error:#}"
            );
        }
        assert!(service.graph(&opened.project.id).unwrap().claims.is_empty());
    }

    fn service(data: &TempDir) -> VizService {
        VizService::new(ServiceConfiguration {
            data_directory: data.path().to_path_buf(),
            codex_executable: "codex".to_string(),
            claude_executable: "claude".to_string(),
            gemini_executable: "gemini".to_string(),
            stdio_executable: None,
            max_active: 8,
            supervision: crate::service::SupervisionConfiguration::disabled(),
            distiller: crate::distill::DistillerConfig::default(),
            mcp_pipe: None,
        })
        .unwrap()
    }

    fn repository_fixture() -> TempDir {
        let fixture = TempDir::new().unwrap();
        git(fixture.path(), &["init"]);
        git(
            fixture.path(),
            &["config", "user.email", "viz-tests@example.invalid"],
        );
        git(fixture.path(), &["config", "user.name", "Viz Tests"]);
        fs::write(fixture.path().join("README.md"), "# Fixture\n").unwrap();
        git(fixture.path(), &["add", "README.md"]);
        git(fixture.path(), &["commit", "-m", "initial"]);
        fixture
    }

    fn git(root: &Path, arguments: &[&str]) {
        let output = Command::new("git")
            .args(arguments)
            .current_dir(root)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
