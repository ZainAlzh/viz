// SPDX-License-Identifier: MIT OR Apache-2.0

//! The generic stdio contract (formerly mislabeled "ACP"): Viz writes the
//! full prompt to the runtime's stdin and closes it; the runtime does its
//! work and writes a plain-text result to stdout; a zero exit completes the
//! turn. Identity arrives via environment variables so any custom agent can
//! participate without an SDK.

use crate::adapters::gemini::TextDecoder;
use crate::adapters::{McpWiring, RuntimeAdapter, TurnDecoder};
use crate::models::Agent;
use anyhow::Result;
use std::process::Command;

pub struct StdioAdapter;

impl RuntimeAdapter for StdioAdapter {
    fn id(&self) -> &'static str {
        "stdio"
    }

    fn default_executable(&self) -> &'static str {
        "viz-stdio-agent"
    }

    fn configure(
        &self,
        command: &mut Command,
        agent: &Agent,
        mcp: Option<&McpWiring>,
    ) -> Result<()> {
        command
            .env("VIZ_PROJECT_ROOT", &agent.worktree_path)
            .env("VIZ_AGENT_ID", &agent.id)
            .env("VIZ_PROTOCOL", "stdio-text");
        if let Some(mcp) = mcp {
            // stdio agents talk to the daemon pipe directly; no MCP process.
            command
                .env("VIZ_PIPE", &mcp.pipe)
                .env("VIZ_PROJECT_ID", &mcp.project_id)
                .env("VIZ_TURN_TOKEN", &mcp.token);
        }
        Ok(())
    }

    fn decoder(&self) -> Box<dyn TurnDecoder> {
        Box::new(TextDecoder::default())
    }
}
