// SPDX-License-Identifier: MIT OR Apache-2.0

//! Codex CLI adapter (`codex exec --json`). Verified against codex-cli
//! 0.147.0: fresh turns take `--cd`/`-s`/`--approve-for-me` natively, while
//! `exec resume` lacks those flags, so resume turns map the approval policy
//! onto `-c sandbox_mode=…`/`-c approval_policy=…` config overrides and rely
//! on the process working directory.

use crate::adapters::{McpWiring, RuntimeAdapter, RuntimeEvent, TurnDecoder, TurnOutcome};
use crate::models::{Agent, ApprovalPolicy};
use anyhow::Result;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::process::Command;

pub struct CodexAdapter;

impl RuntimeAdapter for CodexAdapter {
    fn id(&self) -> &'static str {
        "codex"
    }

    fn default_executable(&self) -> &'static str {
        "codex"
    }

    fn configure(
        &self,
        command: &mut Command,
        agent: &Agent,
        mcp: Option<&McpWiring>,
    ) -> Result<()> {
        command.arg("exec");
        if let Some(mcp) = mcp {
            // Codex attaches MCP servers via config overrides; TOML values.
            let executable = mcp
                .server_executable
                .to_string_lossy()
                .replace('\\', "\\\\");
            command
                .arg("-c")
                .arg(format!("mcp_servers.viz.command=\"{executable}\""))
                .arg("-c")
                .arg("mcp_servers.viz.args=[\"mcp\"]")
                .arg("-c")
                .arg(format!(
                    "mcp_servers.viz.env={{VIZ_PIPE=\"{}\",VIZ_AGENT_ID=\"{}\",VIZ_PROJECT_ID=\"{}\",VIZ_TURN_TOKEN=\"{}\"}}",
                    mcp.pipe, mcp.agent_id, mcp.project_id, mcp.token
                ));
        }
        if let Some(session_id) = &agent.session_id {
            command
                .arg("resume")
                .arg("--json")
                .arg("--skip-git-repo-check");
            match agent.approval_policy {
                ApprovalPolicy::Auto => {
                    command
                        .arg("-c")
                        .arg("sandbox_mode=\"workspace-write\"")
                        .arg("-c")
                        .arg("approval_policy=\"never\"");
                }
                ApprovalPolicy::Guarded => {
                    command
                        .arg("-c")
                        .arg("sandbox_mode=\"workspace-write\"")
                        .arg("-c")
                        .arg("approval_policy=\"on-request\"");
                }
                ApprovalPolicy::ReadOnly => {
                    command.arg("-c").arg("sandbox_mode=\"read-only\"");
                }
            }
            apply_model(command, agent);
            command.arg(session_id).arg("-");
        } else {
            command
                .arg("--json")
                .arg("--skip-git-repo-check")
                .arg("--cd")
                .arg(&agent.worktree_path);
            match agent.approval_policy {
                ApprovalPolicy::Auto => {
                    command.arg("--approve-for-me");
                }
                ApprovalPolicy::Guarded => {
                    command.arg("-s").arg("workspace-write");
                }
                ApprovalPolicy::ReadOnly => {
                    command.arg("-s").arg("read-only");
                }
            }
            apply_model(command, agent);
            command.arg("-");
        }
        apply_codex_home(command);
        Ok(())
    }

    fn decoder(&self) -> Box<dyn TurnDecoder> {
        Box::new(CodexDecoder {
            final_message: String::new(),
        })
    }
}

fn apply_model(command: &mut Command, agent: &Agent) {
    if agent.model != "default" && !agent.model.is_empty() {
        command.arg("--model").arg(&agent.model);
    }
}

fn apply_codex_home(command: &mut Command) {
    if std::env::var_os("CODEX_HOME").is_some() {
        return;
    }

    #[cfg(windows)]
    let home = std::env::var_os("USERPROFILE");
    #[cfg(not(windows))]
    let home = std::env::var_os("HOME");

    if let Some(home) = home {
        command.env("CODEX_HOME", PathBuf::from(home).join(".codex"));
    }
}

struct CodexDecoder {
    final_message: String,
}

impl TurnDecoder for CodexDecoder {
    fn on_stdout_line(&mut self, line: &str) -> Vec<RuntimeEvent> {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return Vec::new();
        };
        let mut events = Vec::new();
        if value.get("type").and_then(Value::as_str) == Some("thread.started")
            && let Some(session_id) = value.get("thread_id").and_then(Value::as_str)
        {
            events.push(RuntimeEvent::SessionStarted {
                session_id: session_id.to_string(),
            });
        }
        if value.get("type").and_then(Value::as_str) == Some("item.completed")
            && value.pointer("/item/type").and_then(Value::as_str) == Some("agent_message")
            && let Some(text) = value.pointer("/item/text").and_then(Value::as_str)
        {
            self.final_message = text.to_string();
        }
        events.push(RuntimeEvent::Record {
            payload: json!({ "event": value }),
        });
        events
    }

    fn finish(&mut self, _stderr: &str) -> Result<TurnOutcome> {
        let final_message = if self.final_message.trim().is_empty() {
            "Codex completed without a final text response.".to_string()
        } else {
            std::mem::take(&mut self.final_message)
        };
        Ok(TurnOutcome { final_message })
    }
}

#[cfg(test)]
mod tests {
    use super::CodexAdapter;
    use crate::adapters::{RuntimeAdapter, RuntimeEvent};
    use crate::models::{Agent, AgentStatus, ApprovalPolicy, HexCoordinate, RuntimeId, SpawnMode};
    use std::process::Command;

    fn agent(session_id: Option<&str>, approval_policy: ApprovalPolicy) -> Agent {
        Agent {
            id: "agent-1".to_string(),
            project_id: "project-1".to_string(),
            parent_id: None,
            label: "Origin".to_string(),
            role: "Lead agent".to_string(),
            task: "task".to_string(),
            status: AgentStatus::Working,
            spawn_mode: SpawnMode::Root,
            runtime: RuntimeId::codex(),
            approval_policy,
            model: "default".to_string(),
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
        let mut command = Command::new("codex");
        CodexAdapter.configure(&mut command, agent, None).unwrap();
        command
            .get_args()
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn fresh_turns_carry_cd_json_and_approval() {
        assert_eq!(
            args(&agent(None, ApprovalPolicy::Auto)),
            vec![
                "exec",
                "--json",
                "--skip-git-repo-check",
                "--cd",
                "C:/work",
                "--approve-for-me",
                "-",
            ]
        );
        assert_eq!(
            args(&agent(None, ApprovalPolicy::ReadOnly)),
            vec![
                "exec",
                "--json",
                "--skip-git-repo-check",
                "--cd",
                "C:/work",
                "-s",
                "read-only",
                "-",
            ]
        );
    }

    #[test]
    fn resume_turns_keep_approval_via_config_overrides() {
        assert_eq!(
            args(&agent(Some("session-9"), ApprovalPolicy::Auto)),
            vec![
                "exec",
                "resume",
                "--json",
                "--skip-git-repo-check",
                "-c",
                "sandbox_mode=\"workspace-write\"",
                "-c",
                "approval_policy=\"never\"",
                "session-9",
                "-",
            ]
        );
    }

    #[test]
    fn decoder_captures_session_and_final_message() {
        let mut decoder = CodexAdapter.decoder();
        let started = decoder.on_stdout_line(r#"{"type":"thread.started","thread_id":"thread-7"}"#);
        assert!(matches!(
            started.first(),
            Some(RuntimeEvent::SessionStarted { session_id }) if session_id == "thread-7"
        ));
        decoder.on_stdout_line(
            r#"{"type":"item.completed","item":{"type":"agent_message","text":"All done."}}"#,
        );
        assert_eq!(decoder.finish("").unwrap().final_message, "All done.");
    }
}
