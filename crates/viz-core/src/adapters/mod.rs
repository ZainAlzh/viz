// SPDX-License-Identifier: MIT OR Apache-2.0

//! The runtime adapter layer. One adapter per agent CLI, all equal behind
//! [`RuntimeAdapter`]: the adapter contributes arguments/environment to a
//! pre-resolved [`std::process::Command`] and decodes the runtime's stdout
//! into normalized [`RuntimeEvent`]s. No runtime is privileged.

mod claude;
mod codex;
mod gemini;
pub mod resolve;
mod stdio_json;

use crate::models::{Agent, RuntimeId};
use anyhow::Result;
use serde_json::Value;
use std::process::Command;

/// Normalized decoder output. An empty vector still counts as liveness.
#[derive(Debug, PartialEq)]
pub enum RuntimeEvent {
    /// The runtime announced its resumable session identifier.
    SessionStarted { session_id: String },
    /// A payload worth persisting to the relay event log.
    Record { payload: Value },
}

/// The final result of a completed turn.
#[derive(Debug)]
pub struct TurnOutcome {
    pub final_message: String,
}

/// How a runtime attaches to the Viz coordination MCP server for this turn:
/// the daemon binary is spawned as `vizd mcp` (or reached directly over the
/// pipe by stdio agents), authenticated by a per-turn bearer token.
#[derive(Clone, Debug)]
pub struct McpWiring {
    pub server_executable: std::path::PathBuf,
    pub pipe: String,
    pub token: String,
    pub project_id: String,
    pub agent_id: String,
}

pub trait RuntimeAdapter: Send + Sync {
    /// Canonical runtime id ("codex", "claude-code", "gemini", "stdio").
    fn id(&self) -> &'static str;

    /// Executable name used when the user configured nothing.
    fn default_executable(&self) -> &'static str;

    /// Adds the runtime's arguments and environment to a command whose
    /// program is already resolved. The turn runner sets the working
    /// directory to the agent worktree and delivers the prompt on stdin.
    fn configure(
        &self,
        command: &mut Command,
        agent: &Agent,
        mcp: Option<&McpWiring>,
    ) -> Result<()>;

    /// A fresh decoder for one turn's stdout stream.
    fn decoder(&self) -> Box<dyn TurnDecoder>;
}

pub trait TurnDecoder: Send {
    fn on_stdout_line(&mut self, line: &str) -> Vec<RuntimeEvent>;

    /// Called after a zero exit; produces the turn outcome or an error when
    /// the stream itself reported failure.
    fn finish(&mut self, stderr: &str) -> Result<TurnOutcome>;
}

/// Resolves a runtime id to its adapter. "acp" remains an alias of the
/// generic stdio contract for wire compatibility with older clients.
pub fn adapter_for(runtime: &RuntimeId) -> Option<&'static dyn RuntimeAdapter> {
    match runtime.as_str() {
        "codex" => Some(&codex::CodexAdapter),
        "claude-code" | "claude" => Some(&claude::ClaudeAdapter),
        "gemini" => Some(&gemini::GeminiAdapter),
        "stdio" | "acp" => Some(&stdio_json::StdioAdapter),
        _ => None,
    }
}
