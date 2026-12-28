// SPDX-License-Identifier: MIT OR Apache-2.0

//! Claude Code adapter (headless `claude -p --output-format stream-json`).
//! Verified against Claude Code 2.1.225: `--verbose` is required for
//! stream-json output in print mode, sessions resume via `--resume
//! <session-id>`, and the approval policy maps onto `--permission-mode`
//! (bypassPermissions / acceptEdits / manual). MCP wiring attaches through
//! `--mcp-config` with inline JSON pointing back to `vizd mcp`.

use crate::adapters::{McpWiring, RuntimeAdapter, RuntimeEvent, TurnDecoder, TurnOutcome};
use crate::models::{Agent, ApprovalPolicy};
use anyhow::{Result, bail};
use serde_json::{Value, json};
use std::process::Command;

pub struct ClaudeAdapter;

impl RuntimeAdapter for ClaudeAdapter {
    fn id(&self) -> &'static str {
        "claude-code"
    }

    fn default_executable(&self) -> &'static str {
        "claude"
    }

    fn configure(
        &self,
        command: &mut Command,
        agent: &Agent,
        mcp: Option<&McpWiring>,
    ) -> Result<()> {
        command
            .arg("-p")
            .arg("--output-format")
            .arg("stream-json")
            .arg("--verbose");
        if let Some(session_id) = &agent.session_id {
            command.arg("--resume").arg(session_id);
        }
        match agent.approval_policy {
            ApprovalPolicy::Auto => {
                command.arg("--permission-mode").arg("bypassPermissions");
            }
            ApprovalPolicy::Guarded => {
                command.arg("--permission-mode").arg("acceptEdits");
            }
            ApprovalPolicy::ReadOnly => {
                command.arg("--permission-mode").arg("manual");
            }
        }
        if agent.model != "default" && !agent.model.is_empty() {
            command.arg("--model").arg(&agent.model);
        }
        if let Some(mcp) = mcp {
            command
                .arg("--mcp-config")
                .arg(serde_json::to_string(&json!({
                    "mcpServers": {
                        "viz": {
                            "command": mcp.server_executable.to_string_lossy(),
                            "args": ["mcp"],
                            "env": {
                                "VIZ_PIPE": mcp.pipe,
                                "VIZ_AGENT_ID": mcp.agent_id,
                                "VIZ_PROJECT_ID": mcp.project_id,
                                "VIZ_TURN_TOKEN": mcp.token,
                            }
                        }
                    }
                }))?);
        }
        Ok(())
    }

    fn decoder(&self) -> Box<dyn TurnDecoder> {
        Box::new(ClaudeDecoder {
            final_message: String::new(),
            reported_error: None,
            last_assistant_text: String::new(),
        })
    }
}

struct ClaudeDecoder {
    final_message: String,
    reported_error: Option<String>,
    last_assistant_text: String,
}

impl TurnDecoder for ClaudeDecoder {
    fn on_stdout_line(&mut self, line: &str) -> Vec<RuntimeEvent> {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return Vec::new();
        };
        let mut events = Vec::new();
        let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
        if kind == "system"
            && value.get("subtype").and_then(Value::as_str) == Some("init")
            && let Some(session_id) = value.get("session_id").and_then(Value::as_str)
        {
            events.push(RuntimeEvent::SessionStarted {
                session_id: session_id.to_string(),
            });
        }
        if kind == "assistant"
            && let Some(content) = value.pointer("/message/content").and_then(Value::as_array)
        {
            let text = content
                .iter()
                .filter_map(|block| {
                    (block.get("type").and_then(Value::as_str) == Some("text"))
                        .then(|| block.get("text").and_then(Value::as_str))
                        .flatten()
                })
                .collect::<Vec<_>>()
                .join("\n");
            if !text.trim().is_empty() {
                self.last_assistant_text = text;
            }
        }
        if kind == "result" {
            if value.get("is_error").and_then(Value::as_bool) == Some(true) {
                self.reported_error = Some(
                    value
                        .get("result")
                        .and_then(Value::as_str)
                        .unwrap_or("Claude Code reported an error result.")
                        .to_string(),
                );
            } else if let Some(text) = value.get("result").and_then(Value::as_str) {
                self.final_message = text.to_string();
            }
        }
        events.push(RuntimeEvent::Record {
            payload: json!({ "event": value }),
        });
        events
    }

    fn finish(&mut self, _stderr: &str) -> Result<TurnOutcome> {
        if let Some(error) = self.reported_error.take() {
            bail!("Claude Code reported an error: {error}");
        }
        let final_message = if !self.final_message.trim().is_empty() {
            std::mem::take(&mut self.final_message)
        } else if !self.last_assistant_text.trim().is_empty() {
            std::mem::take(&mut self.last_assistant_text)
        } else {
            "Claude Code completed without a final text response.".to_string()
        };
        Ok(TurnOutcome { final_message })
    }
}

#[cfg(test)]
mod tests {
    use super::ClaudeAdapter;
    use crate::adapters::{RuntimeAdapter, RuntimeEvent};
    use crate::models::{Agent, AgentStatus, ApprovalPolicy, HexCoordinate, RuntimeId, SpawnMode};
    use std::process::Command;

    fn agent(session_id: Option<&str>, model: &str) -> Agent {
        Agent {
            id: "agent-1".to_string(),
            project_id: "project-1".to_string(),
            parent_id: None,
            label: "Origin".to_string(),
            role: "Lead agent".to_string(),
            task: "task".to_string(),
            status: AgentStatus::Working,
            spawn_mode: SpawnMode::Root,
            runtime: RuntimeId::claude_code(),
            approval_policy: ApprovalPolicy::Auto,
            model: model.to_string(),
            worktree_path: "C:/work".to_string(),
            branch: None,
            coordinate: HexCoordinate { q: 0, r: 0 },
            summary: String::new(),
            context_items: 0,
            capsule_id: None,
            merge_status: None,
            session_id: session_id.map(str::to_string),
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    fn args(agent: &Agent) -> Vec<String> {
        let mut command = Command::new("claude");
        ClaudeAdapter.configure(&mut command, agent, None).unwrap();
        command
            .get_args()
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn fresh_and_resume_turns_build_the_expected_arguments() {
        assert_eq!(
            args(&agent(None, "default")),
            vec![
                "-p",
                "--output-format",
                "stream-json",
                "--verbose",
                "--permission-mode",
                "bypassPermissions",
            ]
        );
        assert_eq!(
            args(&agent(Some("session-3"), "haiku")),
            vec![
                "-p",
                "--output-format",
                "stream-json",
                "--verbose",
                "--resume",
                "session-3",
                "--permission-mode",
                "bypassPermissions",
                "--model",
                "haiku",
            ]
        );
    }

    #[test]
    fn decoder_captures_session_result_and_error() {
        let mut decoder = ClaudeAdapter.decoder();
        let started = decoder
            .on_stdout_line(r#"{"type":"system","subtype":"init","session_id":"session-42"}"#);
        assert!(matches!(
            started.first(),
            Some(RuntimeEvent::SessionStarted { session_id }) if session_id == "session-42"
        ));
        decoder.on_stdout_line(
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Working on it."}]}}"#,
        );
        decoder.on_stdout_line(r#"{"type":"result","subtype":"success","result":"Shipped."}"#);
        assert_eq!(decoder.finish("").unwrap().final_message, "Shipped.");

        let mut failing = ClaudeAdapter.decoder();
        failing.on_stdout_line(
            r#"{"type":"result","subtype":"error","is_error":true,"result":"credit exhausted"}"#,
        );
        assert!(
            failing
                .finish("")
                .unwrap_err()
                .to_string()
                .contains("credit exhausted")
        );
    }
}
