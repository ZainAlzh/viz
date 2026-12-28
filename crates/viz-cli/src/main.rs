// SPDX-License-Identifier: MIT OR Apache-2.0

mod client;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use client::DaemonClient;
use directories::ProjectDirs;
use serde_json::json;
use std::collections::HashSet;
use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};
use viz_core::models::{
    AgentStatus, ApprovalPolicy, GraphSnapshot, OpenProjectResult, RuntimeId, SpawnMode,
};

#[derive(Debug, Parser)]
#[command(
    name = "viz",
    version,
    about = "Manage Viz agent maps from the terminal"
)]
struct Arguments {
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[arg(long, global = true, default_value = "codex")]
    codex: String,
    #[arg(long, global = true, default_value = "claude")]
    claude: String,
    #[arg(long, global = true, default_value = "gemini")]
    gemini: String,
    /// Executable for the generic stdio runtime (formerly --acp).
    #[arg(long, global = true, alias = "acp")]
    stdio_agent: Option<String>,
    /// OpenAI-compatible endpoint for background capsule distillation.
    #[arg(long, global = true)]
    distiller_url: Option<String>,
    #[arg(long, global = true, default_value = "default")]
    distiller_model: String,
    /// JSON object forwarded to the distiller as `chat_template_kwargs`.
    #[arg(long, global = true)]
    distiller_chat_template_kwargs: Option<String>,
    #[arg(long, global = true, default_value_t = 8)]
    max_active: usize,
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: VizCommand,
}

#[derive(Debug, Subcommand)]
enum VizCommand {
    /// Open or initialize a project map.
    Open { path: Option<PathBuf> },
    /// Show project and relay status.
    Status { path: Option<PathBuf> },
    /// List agents in a project.
    Agents { path: Option<PathBuf> },
    /// Create a dormant child agent.
    Spawn {
        #[arg(long)]
        path: Option<PathBuf>,
        #[arg(long)]
        parent: Option<String>,
        #[arg(long, default_value_t = 0)]
        direction: usize,
        #[arg(long)]
        same_task: bool,
        #[arg(long)]
        task: String,
        #[arg(long, default_value = "Implementation agent")]
        role: String,
        #[arg(long, value_enum, default_value_t = RuntimeArgument::Codex)]
        runtime: RuntimeArgument,
        #[arg(long, default_value = "default")]
        model: String,
        #[arg(long)]
        shared: bool,
        #[arg(long = "claim")]
        claims: Vec<String>,
    },
    /// Send a message and wait for the turn to finish.
    Send {
        #[arg(long)]
        path: Option<PathBuf>,
        agent: String,
        prompt: String,
        #[arg(long, default_value_t = 1_800)]
        timeout_seconds: u64,
    },
    /// Stop an active agent.
    Stop {
        #[arg(long)]
        path: Option<PathBuf>,
        agent: String,
    },
    /// List active path claims.
    Claims { path: Option<PathBuf> },
    /// Check the daemon, Git, and configured runtimes.
    Doctor,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum RuntimeArgument {
    Codex,
    Claude,
    Gemini,
    Stdio,
}

impl RuntimeArgument {
    fn runtime_id(self) -> RuntimeId {
        match self {
            Self::Codex => RuntimeId::codex(),
            Self::Claude => RuntimeId::claude_code(),
            Self::Gemini => RuntimeId::gemini(),
            Self::Stdio => RuntimeId::stdio(),
        }
    }
}

fn main() -> Result<()> {
    let arguments = Arguments::parse();
    let data_directory = arguments
        .data_dir
        .clone()
        .unwrap_or_else(default_data_directory);
    let mut daemon_arguments = vec![
        "--codex".to_string(),
        arguments.codex.clone(),
        "--claude".to_string(),
        arguments.claude.clone(),
        "--gemini".to_string(),
        arguments.gemini.clone(),
        "--max-active".to_string(),
        arguments.max_active.to_string(),
    ];
    if let Some(stdio_agent) = &arguments.stdio_agent {
        daemon_arguments.push("--stdio-agent".to_string());
        daemon_arguments.push(stdio_agent.clone());
    }
    if let Some(distiller_url) = &arguments.distiller_url {
        daemon_arguments.push("--distiller-url".to_string());
        daemon_arguments.push(distiller_url.clone());
        daemon_arguments.push("--distiller-model".to_string());
        daemon_arguments.push(arguments.distiller_model.clone());
        if let Some(kwargs) = &arguments.distiller_chat_template_kwargs {
            daemon_arguments.push("--distiller-chat-template-kwargs".to_string());
            daemon_arguments.push(kwargs.clone());
        }
    }
    let mut daemon = DaemonClient::connect_or_spawn(&data_directory, &daemon_arguments)?;

    match arguments.command {
        VizCommand::Open { path } => {
            let opened = open(&mut daemon, path)?;
            print_json(&opened)?;
        }
        VizCommand::Status { path } => {
            let opened = open(&mut daemon, path)?;
            let graph = graph(&mut daemon, &opened.project.id)?;
            if arguments.json {
                print_json(&graph)?;
            } else {
                let active = graph
                    .agents
                    .iter()
                    .filter(|agent| {
                        matches!(
                            agent.status,
                            AgentStatus::Starting | AgentStatus::Working | AgentStatus::Review
                        )
                    })
                    .count();
                println!("{}", graph.project.name);
                println!("  root: {}", graph.project.root_path);
                println!(
                    "  branch: {}{}",
                    graph.project.git_branch,
                    if graph.project.dirty { " (dirty)" } else { "" }
                );
                println!(
                    "  agents: {} persisted, {active} active",
                    graph.agents.len()
                );
                println!("  claims: {}", graph.claims.len());
                println!("  relay cursor: {}", graph.last_sequence);
            }
        }
        VizCommand::Agents { path } => {
            let opened = open(&mut daemon, path)?;
            let graph = graph(&mut daemon, &opened.project.id)?;
            if arguments.json {
                print_json(&graph.agents)?;
            } else {
                for agent in graph.agents {
                    println!(
                        "{}  {:<9} {:<18} {}",
                        &agent.id[..agent.id.len().min(8)],
                        agent.status.as_str(),
                        agent.label,
                        agent.task
                    );
                }
            }
        }
        VizCommand::Spawn {
            path,
            parent,
            direction,
            same_task,
            task,
            role,
            runtime,
            model,
            shared,
            claims,
        } => {
            let opened = open(&mut daemon, path)?;
            let graph = graph(&mut daemon, &opened.project.id)?;
            let parent_id = resolve_agent(&graph.agents, parent.as_deref().unwrap_or("Origin"))?;
            let agent = daemon.request(
                "agent.spawn",
                json!({
                    "projectId": opened.project.id,
                    "parentId": parent_id,
                    "direction": direction,
                    "mode": if same_task { "same_task" } else { "new_task" },
                    "task": task,
                    "role": role,
                    "runtime": runtime.runtime_id(),
                    "approvalPolicy": ApprovalPolicy::Auto,
                    "model": model,
                    "writable": !shared,
                    "claims": claims,
                }),
            )?;
            print_json(&agent)?;
        }
        VizCommand::Send {
            path,
            agent,
            prompt,
            timeout_seconds,
        } => {
            let opened = open(&mut daemon, path)?;
            let before = graph(&mut daemon, &opened.project.id)?;
            let agent_id = resolve_agent(&before.agents, &agent)?;
            let seen: HashSet<String> = before
                .messages
                .iter()
                .filter(|message| message.agent_id == agent_id)
                .map(|message| message.id.clone())
                .collect();
            daemon.request(
                "agent.send",
                json!({
                    "projectId": opened.project.id,
                    "agentId": agent_id,
                    "prompt": prompt,
                }),
            )?;
            let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
            loop {
                let graph = graph(&mut daemon, &opened.project.id)?;
                let current = graph
                    .agents
                    .iter()
                    .find(|candidate| candidate.id == agent_id)
                    .context("agent disappeared")?;
                if matches!(
                    current.status,
                    AgentStatus::Complete | AgentStatus::Failed | AgentStatus::Stopped
                ) {
                    let failed = current.status == AgentStatus::Failed;
                    if arguments.json {
                        print_json(&graph)?;
                    } else {
                        // Print only this turn's output, not the whole history.
                        for message in graph.messages.iter().filter(|message| {
                            message.agent_id == agent_id
                                && message.role != "user"
                                && !seen.contains(&message.id)
                        }) {
                            println!("{}", message.body);
                        }
                    }
                    if failed {
                        anyhow::bail!("agent turn failed: {}", current.summary);
                    }
                    break;
                }
                if Instant::now() >= deadline {
                    anyhow::bail!("agent turn did not finish within {timeout_seconds} seconds");
                }
                thread::sleep(Duration::from_secs(1));
            }
        }
        VizCommand::Stop { path, agent } => {
            let opened = open(&mut daemon, path)?;
            let graph = graph(&mut daemon, &opened.project.id)?;
            let agent_id = resolve_agent(&graph.agents, &agent)?;
            let stopped = daemon.request(
                "agent.stop",
                json!({ "projectId": opened.project.id, "agentId": agent_id }),
            )?;
            print_json(&stopped)?;
        }
        VizCommand::Claims { path } => {
            let opened = open(&mut daemon, path)?;
            let graph = graph(&mut daemon, &opened.project.id)?;
            print_json(&graph.claims)?;
        }
        VizCommand::Doctor => {
            let health = daemon.request("health", json!({}))?;
            let git = executable_version("git", &["--version"]);
            let codex_version = executable_version(&arguments.codex, &["--version"]);
            let claude_version = executable_version(&arguments.claude, &["--version"]);
            let gemini_version = executable_version(&arguments.gemini, &["--version"]);
            let stdio_version = arguments
                .stdio_agent
                .as_deref()
                .map(|executable| executable_version(executable, &["--version"]));
            let report = json!({
                "health": health,
                "git": git,
                "codex": codex_version,
                "claude": claude_version,
                "gemini": gemini_version,
                "stdio": stdio_version,
            });
            if arguments.json {
                print_json(&report)?;
            } else {
                println!("Viz doctor");
                println!(
                    "  daemon: v{} ({})",
                    report["health"]["version"].as_str().unwrap_or("unknown"),
                    report["health"]["databasePath"].as_str().unwrap_or("?")
                );
                println!("  git: {}", report["git"].as_str().unwrap_or("unavailable"));
                println!(
                    "  codex: {}",
                    report["codex"].as_str().unwrap_or("unavailable")
                );
                println!(
                    "  claude: {}",
                    report["claude"].as_str().unwrap_or("unavailable")
                );
                println!(
                    "  gemini: {}",
                    report["gemini"].as_str().unwrap_or("unavailable")
                );
                println!(
                    "  stdio: {}",
                    report["stdio"].as_str().unwrap_or("not configured")
                );
            }
        }
    }
    Ok(())
}

fn open(daemon: &mut DaemonClient, path: Option<PathBuf>) -> Result<OpenProjectResult> {
    let path = path.unwrap_or(env::current_dir()?);
    let result = daemon.request(
        "project.open",
        json!({ "rootPath": path.to_string_lossy() }),
    )?;
    Ok(serde_json::from_value(result)?)
}

fn graph(daemon: &mut DaemonClient, project_id: &str) -> Result<GraphSnapshot> {
    let result = daemon.request("graph.get", json!({ "projectId": project_id }))?;
    Ok(serde_json::from_value(result)?)
}

fn resolve_agent(agents: &[viz_core::models::Agent], query: &str) -> Result<String> {
    let lowered = query.to_lowercase();
    let matches = agents
        .iter()
        .filter(|agent| {
            agent.id.starts_with(query)
                || agent.label.to_lowercase() == lowered
                || (lowered == "root" && agent.spawn_mode == SpawnMode::Root)
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [agent] => Ok(agent.id.clone()),
        [] => anyhow::bail!("agent not found: {query}"),
        _ => anyhow::bail!("agent selector is ambiguous: {query}"),
    }
}

fn print_json<T: serde::Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

fn executable_version(executable: &str, arguments: &[&str]) -> String {
    match Command::new(executable).args(arguments).output() {
        Ok(output) if output.status.success() => {
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        }
        Ok(output) => format!(
            "unavailable: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ),
        Err(error) => format!("unavailable: {error}"),
    }
}

fn default_data_directory() -> PathBuf {
    ProjectDirs::from("io", "viz", "viz")
        .map(|directories| directories.data_local_dir().to_path_buf())
        .unwrap_or_else(|| Path::new(".viz-data").to_path_buf())
}
