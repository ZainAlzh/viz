// SPDX-License-Identifier: MIT OR Apache-2.0

mod dispatch;
mod instance;
mod listener;
mod mcp_server;
mod notify;
mod rpc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use rpc::{PARSE_ERROR, RpcRequest, RpcWriter, WriterRegistry, error_response};
use serde_json::Value;
use std::io;
use std::path::PathBuf;
use viz_core::ipc::{MAX_RPC_LINE_BYTES, read_bounded_line};
use viz_core::{DistillerConfig, ServiceConfiguration, SupervisionConfiguration, VizService};

#[derive(Debug, Parser)]
#[command(name = "vizd", version, about = "Viz local agent relay daemon")]
struct Arguments {
    /// Serve JSON-RPC on stdio (supervised client channel). The
    /// local-socket listener is always started as well.
    #[arg(long)]
    stdio: bool,
    /// Serve only the local socket (resident daemon for the CLI).
    #[arg(long)]
    serve: bool,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long, default_value = "codex")]
    codex: String,
    #[arg(long, default_value = "claude")]
    claude: String,
    #[arg(long, default_value = "gemini")]
    gemini: String,
    /// Executable for the generic stdio runtime (formerly --acp).
    #[arg(long, alias = "acp")]
    stdio_agent: Option<String>,
    #[arg(long, default_value_t = 8)]
    max_active: usize,
    /// OpenAI-compatible endpoint (e.g. http://localhost:8000/v1) for
    /// background capsule distillation; distillation is off when unset.
    #[arg(long)]
    distiller_url: Option<String>,
    #[arg(long, default_value = "default")]
    distiller_model: String,
    #[arg(long)]
    distiller_key: Option<String>,
    /// JSON object forwarded to the distiller endpoint as
    /// `chat_template_kwargs`, e.g. '{"thinking": false}' to disable
    /// reasoning on thinking-tuned local models.
    #[arg(long)]
    distiller_chat_template_kwargs: Option<String>,
    #[command(subcommand)]
    command: Option<VizdCommand>,
}

#[derive(Debug, Subcommand)]
enum VizdCommand {
    /// Per-agent MCP stdio server: proxies Viz coordination tools to the
    /// resident daemon (configured entirely via VIZ_* environment variables).
    Mcp,
}

fn main() -> Result<()> {
    let arguments = Arguments::parse();
    if let Some(VizdCommand::Mcp) = arguments.command {
        return mcp_server::run();
    }
    if !arguments.stdio && !arguments.serve {
        anyhow::bail!("vizd requires --stdio (stdio JSON-RPC) or --serve (resident daemon)");
    }
    let data_dir = arguments
        .data_dir
        .context("--data-dir is required to run the daemon")?;
    let distiller_chat_template_kwargs = arguments
        .distiller_chat_template_kwargs
        .as_deref()
        .map(|raw| {
            let parsed: Value = serde_json::from_str(raw)
                .context("--distiller-chat-template-kwargs must be a JSON object")?;
            if !parsed.is_object() {
                anyhow::bail!("--distiller-chat-template-kwargs must be a JSON object");
            }
            Ok(parsed)
        })
        .transpose()?;

    // Exclusive lockfile must precede service construction so two daemons can
    // never race startup recovery or share the SQLite writer. The manifest is
    // published atomically only after the local socket is bound.
    let pipe = instance::pipe_name(&data_dir);
    let mut instance_guard = instance::claim_lock(&data_dir, &pipe)?;

    let service = VizService::new(ServiceConfiguration {
        data_directory: data_dir,
        codex_executable: arguments.codex,
        claude_executable: arguments.claude,
        gemini_executable: arguments.gemini,
        stdio_executable: arguments.stdio_agent,
        max_active: arguments.max_active,
        supervision: SupervisionConfiguration::daemon(),
        distiller: DistillerConfig {
            base_url: arguments.distiller_url,
            model: arguments.distiller_model,
            api_key: arguments.distiller_key,
            timeout_seconds: 60,
            chat_template_kwargs: distiller_chat_template_kwargs,
        },
        mcp_pipe: Some(pipe.clone()),
    })?;

    let writers = WriterRegistry::default();
    notify::start_notifier(&service, writers.clone());
    let shutdown = dispatch::ShutdownSignal::default();
    let jobs = dispatch::start_worker_pool(service.clone(), shutdown.clone());
    listener::serve_pipe(&pipe, jobs.clone(), writers.clone())?;
    instance_guard.publish_manifest()?;

    if arguments.stdio {
        let stdout_writer = RpcWriter::new(Box::new(io::stdout()));
        writers.register(stdout_writer.clone());
        let stdin = io::stdin();
        let mut stdin_lock = stdin.lock();
        let mut line = String::new();
        loop {
            match read_bounded_line(&mut stdin_lock, &mut line, MAX_RPC_LINE_BYTES) {
                Ok(false) => break,
                Ok(true) => {}
                Err(error) => {
                    let _ = stdout_writer.send(&error_response(
                        Value::Null,
                        PARSE_ERROR,
                        format!("invalid RPC frame: {error}"),
                    ));
                    break;
                }
            }
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<RpcRequest>(&line) {
                Ok(request) => {
                    if jobs
                        .send(dispatch::Job {
                            request,
                            writer: stdout_writer.clone(),
                        })
                        .is_err()
                    {
                        break;
                    }
                }
                Err(error) => {
                    let _ = stdout_writer.send(&error_response(
                        Value::Null,
                        PARSE_ERROR,
                        format!("invalid JSON-RPC request: {error}"),
                    ));
                }
            }
        }
        // The client closed stdio: cancel every live turn and unwind cleanly so
        // InstanceGuard::drop removes daemon.json and the Unix socket.
        service.shutdown();
        Ok(())
    } else {
        // Resident daemon: block until `daemon.shutdown` signals exit, then
        // unwind normally so InstanceGuard::drop runs.
        shutdown.wait();
        Ok(())
    }
}
