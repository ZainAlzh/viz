// SPDX-License-Identifier: MIT OR Apache-2.0

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Project {
    pub id: String,
    pub name: String,
    pub root_path: String,
    pub git_branch: String,
    pub dirty: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatus {
    Waiting,
    Starting,
    Working,
    Blocked,
    Review,
    Complete,
    Stopped,
    Failed,
}

impl AgentStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Starting => "starting",
            Self::Working => "working",
            Self::Blocked => "blocked",
            Self::Review => "review",
            Self::Complete => "complete",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        }
    }
}

impl std::str::FromStr for AgentStatus {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "waiting" => Ok(Self::Waiting),
            "starting" => Ok(Self::Starting),
            "working" => Ok(Self::Working),
            "blocked" => Ok(Self::Blocked),
            "review" => Ok(Self::Review),
            "complete" => Ok(Self::Complete),
            "stopped" => Ok(Self::Stopped),
            "failed" => Ok(Self::Failed),
            _ => anyhow::bail!("unknown agent status: {value}"),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SpawnMode {
    Root,
    NewTask,
    SameTask,
}

impl SpawnMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Root => "root",
            Self::NewTask => "new_task",
            Self::SameTask => "same_task",
        }
    }
}

impl std::str::FromStr for SpawnMode {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "root" => Ok(Self::Root),
            "new_task" => Ok(Self::NewTask),
            "same_task" => Ok(Self::SameTask),
            _ => anyhow::bail!("unknown spawn mode: {value}"),
        }
    }
}

/// Open runtime identifier. Well-known ids have constructors, but the wire
/// type is a plain string so new adapters never break protocol compatibility.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct RuntimeId(pub String);

impl RuntimeId {
    pub fn codex() -> Self {
        Self("codex".to_string())
    }

    pub fn claude_code() -> Self {
        Self("claude-code".to_string())
    }

    pub fn gemini() -> Self {
        Self("gemini".to_string())
    }

    pub fn stdio() -> Self {
        Self("stdio".to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for RuntimeId {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

/// Per-spawn approval policy for the runtime's own permission system.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalPolicy {
    /// The runtime approves its own actions (isolated worktrees only).
    Auto,
    /// Edits are auto-approved; command execution needs approval.
    Guarded,
    /// Every privileged action needs approval (headless: effectively denied).
    ReadOnly,
}

impl ApprovalPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Guarded => "guarded",
            Self::ReadOnly => "read_only",
        }
    }
}

impl std::str::FromStr for ApprovalPolicy {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "auto" => Ok(Self::Auto),
            "guarded" => Ok(Self::Guarded),
            "read_only" => Ok(Self::ReadOnly),
            _ => anyhow::bail!("unknown approval policy: {value}"),
        }
    }
}

fn default_approval_policy() -> ApprovalPolicy {
    ApprovalPolicy::Auto
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HexCoordinate {
    pub q: i64,
    pub r: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Agent {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    pub label: String,
    pub role: String,
    pub task: String,
    pub status: AgentStatus,
    pub spawn_mode: SpawnMode,
    pub runtime: RuntimeId,
    #[serde(default = "default_approval_policy")]
    pub approval_policy: ApprovalPolicy,
    pub model: String,
    pub worktree_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub coordinate: HexCoordinate,
    pub summary: String,
    pub context_items: i64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(skip_serializing, default)]
    pub project_id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub capsule_id: Option<String>,
    /// Merge-lane outcome for this agent's branch ("merged" / "discarded").
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub merge_status: Option<String>,
    #[serde(skip_serializing, default)]
    pub session_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Edge {
    pub source: String,
    pub target: String,
    pub mode: SpawnMode,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Claim {
    pub id: String,
    pub agent_id: String,
    pub pattern: String,
    pub kind: String,
    pub expires_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: String,
    pub agent_id: String,
    pub role: String,
    pub body: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayEvent {
    pub sequence: i64,
    pub project_id: String,
    pub kind: String,
    pub payload: serde_json::Value,
    pub created_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphSnapshot {
    pub project: Project,
    pub agents: Vec<Agent>,
    pub edges: Vec<Edge>,
    pub claims: Vec<Claim>,
    pub messages: Vec<Message>,
    pub metrics: ProjectMetrics,
    pub last_sequence: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectMetrics {
    pub spawned_branches: i64,
    pub completed_branches: i64,
    pub failed_agents: i64,
    pub collision_warnings: i64,
    pub branch_yield: f64,
    pub average_flow_seconds: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextCapsule {
    pub id: String,
    pub parent_agent_id: String,
    pub title: String,
    pub assignment: String,
    pub summary: String,
    pub evidence: Vec<String>,
    pub neighboring_work: Vec<String>,
    pub risks: Vec<String>,
    pub token_estimate: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenProjectParams {
    pub root_path: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectIdParams {
    pub project_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpawnAgentParams {
    pub project_id: String,
    pub parent_id: String,
    pub direction: usize,
    pub mode: SpawnMode,
    pub task: String,
    pub role: String,
    pub runtime: RuntimeId,
    #[serde(default = "default_approval_policy")]
    pub approval_policy: ApprovalPolicy,
    pub model: String,
    pub writable: bool,
    #[serde(default)]
    pub claims: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendAgentParams {
    pub project_id: String,
    pub agent_id: String,
    pub prompt: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentIdParams {
    pub project_id: String,
    pub agent_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapsuleGetParams {
    pub capsule_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeParams {
    pub project_id: String,
    pub agent_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpStatusParams {
    pub agent_id: String,
    pub token: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpClaimParams {
    pub agent_id: String,
    pub token: String,
    /// "take" or "release".
    pub action: String,
    #[serde(default)]
    pub patterns: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpPostParams {
    pub agent_id: String,
    pub token: String,
    /// "progress", "blocked", or "question".
    pub kind: String,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapsulePreviewParams {
    pub project_id: String,
    pub parent_id: String,
    #[serde(default)]
    pub assignment: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelaySyncParams {
    pub project_id: String,
    #[serde(default)]
    pub after_sequence: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelaySyncResult {
    pub events: Vec<RelayEvent>,
    pub last_sequence: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenProjectResult {
    pub project: Project,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthResult {
    pub version: String,
    pub database_path: String,
    pub codex_executable: String,
    pub max_active: usize,
}
