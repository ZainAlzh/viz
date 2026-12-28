// SPDX-License-Identifier: MIT OR Apache-2.0

//! Gemini CLI adapter. The Gemini CLI was not installed on the reference
//! machine, so these flags follow its public documentation (prompt on stdin
//! in non-interactive mode, `-m` for the model, `--yolo` /
//! `--approval-mode`) and MUST be re-verified against a real installation
//! before the runtime is offered by default. Output is treated as plain
//! text; there is no session resume until verified.

use crate::adapters::{McpWiring, RuntimeAdapter, RuntimeEvent, TurnDecoder, TurnOutcome};
use crate::models::{Agent, ApprovalPolicy};
use anyhow::Result;
use std::process::Command;

pub struct GeminiAdapter;

impl RuntimeAdapter for GeminiAdapter {
    fn id(&self) -> &'static str {
        "gemini"
    }

    fn default_executable(&self) -> &'static str {
        "gemini"
    }

    fn configure(
        &self,
        command: &mut Command,
        agent: &Agent,
        _mcp: Option<&McpWiring>,
    ) -> Result<()> {
        // MCP wiring is deferred until the Gemini CLI's flag surface is
        // verified against a real installation.
        match agent.approval_policy {
            ApprovalPolicy::Auto => {
                command.arg("--yolo");
            }
            ApprovalPolicy::Guarded => {
                command.arg("--approval-mode").arg("auto_edit");
            }
            ApprovalPolicy::ReadOnly => {
                command.arg("--approval-mode").arg("default");
            }
        }
        if agent.model != "default" && !agent.model.is_empty() {
            command.arg("-m").arg(&agent.model);
        }
        Ok(())
    }

    fn decoder(&self) -> Box<dyn TurnDecoder> {
        Box::new(TextDecoder::default())
    }
}

/// Collects plain-text stdout; the whole output is the final message.
#[derive(Default)]
pub struct TextDecoder {
    collected: String,
}

impl TurnDecoder for TextDecoder {
    fn on_stdout_line(&mut self, line: &str) -> Vec<RuntimeEvent> {
        if !self.collected.is_empty() {
            self.collected.push('\n');
        }
        self.collected.push_str(line);
        Vec::new()
    }

    fn finish(&mut self, _stderr: &str) -> Result<TurnOutcome> {
        let text = std::mem::take(&mut self.collected);
        let final_message = if text.trim().is_empty() {
            "The runtime completed without any output.".to_string()
        } else {
            text.trim().to_string()
        };
        Ok(TurnOutcome { final_message })
    }
}
