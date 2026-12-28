// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::adapters::{self, RuntimeEvent, resolve};
use crate::db::{Db, Transition};
use crate::exec::registry::{ProcessRegistry, TurnGuard};
use crate::git::changed_files;
use crate::models::{Agent, AgentStatus, Message};
use anyhow::{Context, Result, bail};
use chrono::Utc;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use uuid::Uuid;

const EVENT_BATCH_LIMIT: usize = 20;
const EVENT_BATCH_WINDOW: Duration = Duration::from_millis(250);

/// Configured executables per runtime id; adapters supply defaults for
/// anything unset. When `mcp_pipe` is set (the daemon's local socket), every
/// turn gets Viz MCP coordination tools wired into its runtime.
#[derive(Clone, Debug, Default)]
pub struct RuntimeConfig {
    pub executables: HashMap<String, String>,
    pub mcp_pipe: Option<String>,
}

impl RuntimeConfig {
    fn executable_for(&self, adapter: &dyn adapters::RuntimeAdapter) -> String {
        self.executables
            .get(adapter.id())
            .cloned()
            .unwrap_or_else(|| adapter.default_executable().to_string())
    }
}

pub fn run_agent(
    db: Db,
    registry: Arc<ProcessRegistry>,
    configuration: RuntimeConfig,
    agent: Agent,
    prompt: String,
) {
    let started_at = Utc::now().to_rfc3339();
    let started = db.write_tx(|tx| {
        let transition = tx.transition_agent(
            &agent.id,
            &[AgentStatus::Starting],
            AgentStatus::Working,
            "Agent is working…",
            &started_at,
        )?;
        if transition == Transition::Applied {
            tx.record_event(
                &agent.project_id,
                "agent.started",
                &json!({ "agentId": agent.id }),
                &started_at,
            )?;
        }
        Ok(transition)
    });
    match started {
        Ok(Transition::Applied) => {}
        // The user stopped the agent before the runtime launched.
        Ok(Transition::Rejected { .. }) => return,
        Err(error) => {
            eprintln!(
                "viz: failed to start turn for agent {}: {error:#}",
                agent.id
            );
            return;
        }
    }

    if let Err(error) = run_turn(&db, &registry, &configuration, &agent, &prompt) {
        let now = Utc::now().to_rfc3339();
        let message = format!("Agent runtime failed: {error:#}");
        let recorded = db.write_tx(|tx| {
            let transition = tx.transition_agent(
                &agent.id,
                &[
                    AgentStatus::Starting,
                    AgentStatus::Working,
                    AgentStatus::Review,
                    AgentStatus::Blocked,
                ],
                AgentStatus::Failed,
                &truncate(&message, 180),
                &now,
            )?;
            if transition == Transition::Applied {
                tx.insert_message(
                    &agent.project_id,
                    &Message {
                        id: Uuid::new_v4().to_string(),
                        agent_id: agent.id.clone(),
                        role: "system".to_string(),
                        body: message.clone(),
                        created_at: now.clone(),
                    },
                )?;
                tx.release_agent_claims(&agent.id, &now)?;
                tx.record_event(
                    &agent.project_id,
                    "agent.failed",
                    &json!({ "agentId": agent.id, "message": message }),
                    &now,
                )?;
                let cursor = tx.last_sequence(&agent.project_id)?;
                tx.set_agent_last_seen(&agent.id, cursor)?;
            }
            Ok(())
        });
        if let Err(error) = recorded {
            eprintln!(
                "viz: failed to record failure for agent {}: {error:#}",
                agent.id
            );
        }
    }
}

fn run_turn(
    db: &Db,
    registry: &Arc<ProcessRegistry>,
    configuration: &RuntimeConfig,
    agent: &Agent,
    prompt: &str,
) -> Result<()> {
    let adapter = adapters::adapter_for(&agent.runtime).with_context(|| {
        format!(
            "no runtime adapter is registered for '{}'",
            agent.runtime.as_str()
        )
    })?;
    let resolved = resolve::resolve_executable(&configuration.executable_for(adapter))?;
    let mut command = resolved.command();
    command.current_dir(&agent.worktree_path);
    let mcp_wiring = configuration.mcp_pipe.as_ref().and_then(|pipe| {
        std::env::current_exe()
            .ok()
            .map(|server_executable| adapters::McpWiring {
                server_executable,
                pipe: pipe.clone(),
                token: registry.issue_token(&agent.id),
                project_id: agent.project_id.clone(),
                agent_id: agent.id.clone(),
            })
    });
    if let Err(error) = adapter.configure(&mut command, agent, mcp_wiring.as_ref()) {
        registry.revoke_token(&agent.id);
        return Err(error);
    }

    let (mut child, guard, stdout, stderr_thread) =
        match spawn_supervised(command, registry, &agent.id, prompt) {
            Ok(started) => started,
            Err(error) => {
                registry.revoke_token(&agent.id);
                return Err(error);
            }
        };
    let mut decoder = adapter.decoder();
    let mut batcher = EventBatcher::new(db, &agent.project_id);
    for line in BufReader::new(stdout).lines() {
        let line = line?;
        if guard.cancelled() {
            break;
        }
        guard.touch();
        for event in decoder.on_stdout_line(&line) {
            match event {
                RuntimeEvent::SessionStarted { session_id } => {
                    batcher.flush();
                    let now = Utc::now().to_rfc3339();
                    if let Err(error) =
                        db.write_tx(|tx| tx.set_agent_session(&agent.id, &session_id, &now))
                    {
                        eprintln!(
                            "viz: failed to record session for agent {}: {error:#}",
                            agent.id
                        );
                    }
                }
                RuntimeEvent::Record { payload } => {
                    let mut payload = payload;
                    if let Value::Object(fields) = &mut payload {
                        fields.insert("agentId".to_string(), Value::String(agent.id.clone()));
                    }
                    batcher.push(payload);
                }
            }
        }
    }
    batcher.flush();

    let status = child.wait()?;
    let stderr = stderr_thread
        .join()
        .unwrap_or_else(|_| "failed to read runtime stderr".to_string());
    if guard.cancelled() {
        return Ok(());
    }
    if !status.success() {
        bail!(
            "the runtime exited with {status}: {}",
            truncate(&stderr, 2_000)
        );
    }
    let outcome = decoder.finish(&stderr)?;
    complete_agent(db, agent, &outcome.final_message)
}

/// Kills the child on drop unless the turn finished with a `wait`. This keeps
/// early-return error paths from leaking live processes.
struct ChildGuard {
    child: Child,
    finished: bool,
}

impl ChildGuard {
    fn wait(&mut self) -> std::io::Result<ExitStatus> {
        let status = self.child.wait();
        self.finished = true;
        status
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// Spawns the runtime with full I/O discipline: the child is registered with
/// the process registry, the stderr drain thread starts, and the prompt is
/// written from its own thread — all before anyone blocks on stdout. No pipe
/// combination can deadlock regardless of prompt size or child behavior.
fn spawn_supervised(
    mut command: Command,
    registry: &Arc<ProcessRegistry>,
    agent_id: &str,
    prompt: &str,
) -> Result<(ChildGuard, TurnGuard, ChildStdout, JoinHandle<String>)> {
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        #[cfg(target_os = "linux")]
        let parent_pid = unsafe { libc::getpid() };
        unsafe {
            command.pre_exec(move || {
                libc::setpgid(0, 0);
                #[cfg(target_os = "linux")]
                {
                    // Ask the kernel to deliver SIGTERM if the daemon dies
                    // unexpectedly, matching Windows kill-on-close Job Objects.
                    libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
                    if libc::getppid() != parent_pid {
                        libc::_exit(1);
                    }
                }
                Ok(())
            });
        }
    }
    let child = command.spawn().context("failed to start agent runtime")?;
    let mut guarded = ChildGuard {
        child,
        finished: false,
    };
    let turn_guard = registry.register(agent_id, &guarded.child)?;

    let stdout = guarded
        .child
        .stdout
        .take()
        .context("agent stdout was unavailable")?;
    let stderr = guarded
        .child
        .stderr
        .take()
        .context("agent stderr was unavailable")?;
    let stderr_thread = thread::spawn(move || {
        let mut contents = String::new();
        let _ = BufReader::new(stderr).read_to_string(&mut contents);
        contents
    });
    let mut stdin = guarded
        .child
        .stdin
        .take()
        .context("agent stdin was unavailable")?;
    let prompt = prompt.to_string();
    thread::spawn(move || {
        // A failed write means the child exited or never reads stdin; either
        // way the turn outcome is decided by the stdout/exit path.
        let _ = stdin.write_all(prompt.as_bytes());
    });
    Ok((guarded, turn_guard, stdout, stderr_thread))
}

/// Batches high-frequency runtime events into grouped transactions so a
/// streaming turn does not serialize one write per output line.
struct EventBatcher<'a> {
    db: &'a Db,
    project_id: String,
    pending: Vec<(Value, String)>,
    first_pending_at: Option<Instant>,
}

impl<'a> EventBatcher<'a> {
    fn new(db: &'a Db, project_id: &str) -> Self {
        Self {
            db,
            project_id: project_id.to_string(),
            pending: Vec::new(),
            first_pending_at: None,
        }
    }

    fn push(&mut self, payload: Value) {
        self.pending.push((payload, Utc::now().to_rfc3339()));
        self.first_pending_at.get_or_insert_with(Instant::now);
        let window_elapsed = self
            .first_pending_at
            .is_some_and(|first| first.elapsed() >= EVENT_BATCH_WINDOW);
        if self.pending.len() >= EVENT_BATCH_LIMIT || window_elapsed {
            self.flush();
        }
    }

    fn flush(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let batch = std::mem::take(&mut self.pending);
        self.first_pending_at = None;
        let result = self.db.write_tx(|tx| {
            for (payload, created_at) in &batch {
                tx.record_event(&self.project_id, "runtime.event", payload, created_at)?;
            }
            Ok(())
        });
        if let Err(error) = result {
            eprintln!("viz: failed to record runtime events: {error:#}");
        }
    }
}

fn complete_agent(db: &Db, agent: &Agent, final_message: &str) -> Result<()> {
    let now = Utc::now().to_rfc3339();
    let summary = final_message
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("Completed");
    let files = changed_files(Path::new(&agent.worktree_path));
    db.write_tx(|tx| {
        let transition = tx.transition_agent(
            &agent.id,
            &[
                AgentStatus::Working,
                AgentStatus::Review,
                AgentStatus::Blocked,
            ],
            AgentStatus::Complete,
            &truncate(summary, 180),
            &now,
        )?;
        // A rejection means the user stopped the agent while the final message
        // was in flight; the stop outcome wins and nothing else is written.
        if transition == Transition::Applied {
            tx.insert_message(
                &agent.project_id,
                &Message {
                    id: Uuid::new_v4().to_string(),
                    agent_id: agent.id.clone(),
                    role: "assistant".to_string(),
                    body: final_message.to_string(),
                    created_at: now.clone(),
                },
            )?;
            tx.release_agent_claims(&agent.id, &now)?;
            tx.record_event(
                &agent.project_id,
                "agent.completed",
                &json!({ "agentId": agent.id, "summary": summary, "changedFiles": files }),
                &now,
            )?;
            let cursor = tx.last_sequence(&agent.project_id)?;
            tx.set_agent_last_seen(&agent.id, cursor)?;
        }
        Ok(())
    })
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
