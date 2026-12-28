// SPDX-License-Identifier: MIT OR Apache-2.0

//! `vizd mcp` — the per-agent MCP stdio server. Agent CLIs spawn one of
//! these per turn (wired by the runtime adapters); it exposes the Viz
//! coordination tools and proxies every call to the resident daemon over the
//! local socket, authenticated by the turn's bearer token. All state changes
//! still flow through the daemon's single writer.

use anyhow::{Context, Result, bail};
use interprocess::local_socket::{Stream, prelude::*};
use serde_json::{Value, json};
use std::io::{BufReader, Write};
use viz_core::ipc::{MAX_RPC_LINE_BYTES, read_bounded_line, to_socket_name};

struct Identity {
    pipe: String,
    agent_id: String,
    token: String,
}

pub fn run() -> Result<()> {
    let identity = Identity {
        pipe: std::env::var("VIZ_PIPE").context("VIZ_PIPE is not set")?,
        agent_id: std::env::var("VIZ_AGENT_ID").context("VIZ_AGENT_ID is not set")?,
        token: std::env::var("VIZ_TURN_TOKEN").context("VIZ_TURN_TOKEN is not set")?,
    };

    let stdin = std::io::stdin();
    let mut stdin_lock = stdin.lock();
    let mut stdout = std::io::stdout();
    let mut daemon: Option<BufReader<Stream>> = None;
    let mut line = String::new();
    while read_bounded_line(&mut stdin_lock, &mut line, MAX_RPC_LINE_BYTES)? {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let method = message.get("method").and_then(Value::as_str).unwrap_or("");
        let id = message.get("id").cloned();
        // Notifications (no id) need no reply.
        let Some(id) = id else {
            continue;
        };
        let result = match method {
            "initialize" => Ok(json!({
                "protocolVersion": message
                    .pointer("/params/protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or("2024-11-05"),
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "viz", "version": env!("CARGO_PKG_VERSION") }
            })),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(tool_catalog()),
            "tools/call" => handle_tool_call(&identity, &mut daemon, &message),
            _ => Err(anyhow::anyhow!("method not found: {method}")),
        };
        let response = match result {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(error) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32000, "message": format!("{error:#}") }
            }),
        };
        let mut text = serde_json::to_string(&response)?;
        text.push('\n');
        stdout.write_all(text.as_bytes())?;
        stdout.flush()?;
    }
    Ok(())
}

fn tool_catalog() -> Value {
    json!({
        "tools": [
            {
                "name": "viz_status",
                "description": "The live Viz coordination map from your seat: your assignment and \
    status, every neighboring agent and what it is working on, all active write claims, and recent \
    map events. Call this before touching files outside your assignment.",
                "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false }
            },
            {
                "name": "viz_claim",
                "description": "Take or release write claims on path patterns (e.g. src/auth/**). \
    Take claims before editing shared areas; conflicting claims are rejected with the holder listed. \
    Release claims you no longer need.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "action": { "type": "string", "enum": ["take", "release"] },
                        "patterns": { "type": "array", "items": { "type": "string" } }
                    },
                    "required": ["action", "patterns"],
                    "additionalProperties": false
                }
            },
            {
                "name": "viz_post",
                "description": "Broadcast a one-line update to the Viz map: kind 'progress' for a \
    status update, 'blocked' when you cannot proceed (marks your node blocked), 'question' to flag \
    something for the user without blocking.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "kind": { "type": "string", "enum": ["progress", "blocked", "question"] },
                        "message": { "type": "string" }
                    },
                    "required": ["kind", "message"],
                    "additionalProperties": false
                }
            }
        ]
    })
}

fn handle_tool_call(
    identity: &Identity,
    daemon: &mut Option<BufReader<Stream>>,
    message: &Value,
) -> Result<Value> {
    let name = message
        .pointer("/params/name")
        .and_then(Value::as_str)
        .context("tools/call without a tool name")?;
    let arguments = message
        .pointer("/params/arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let (method, params) = match name {
        "viz_status" => (
            "mcp.status",
            json!({ "agentId": identity.agent_id, "token": identity.token }),
        ),
        "viz_claim" => (
            "mcp.claim",
            json!({
                "agentId": identity.agent_id,
                "token": identity.token,
                "action": arguments.get("action").cloned().unwrap_or(Value::Null),
                "patterns": arguments.get("patterns").cloned().unwrap_or(json!([])),
            }),
        ),
        "viz_post" => (
            "mcp.post",
            json!({
                "agentId": identity.agent_id,
                "token": identity.token,
                "kind": arguments.get("kind").cloned().unwrap_or(Value::Null),
                "message": arguments.get("message").cloned().unwrap_or(Value::Null),
            }),
        ),
        other => bail!("unknown tool: {other}"),
    };
    match daemon_request(identity, daemon, method, params) {
        Ok(result) => Ok(json!({
            "content": [{ "type": "text", "text": serde_json::to_string_pretty(&result)? }]
        })),
        Err(error) => Ok(json!({
            "content": [{ "type": "text", "text": format!("{error:#}") }],
            "isError": true
        })),
    }
}

fn daemon_request(
    identity: &Identity,
    daemon: &mut Option<BufReader<Stream>>,
    method: &str,
    params: Value,
) -> Result<Value> {
    if daemon.is_none() {
        let name = to_socket_name(&identity.pipe)?;
        let stream = Stream::connect(name)
            .with_context(|| format!("could not reach the Viz daemon at '{}'", identity.pipe))?;
        *daemon = Some(BufReader::new(stream));
    }
    let Some(connection) = daemon.as_mut() else {
        bail!("daemon connection unavailable");
    };
    let mut line = serde_json::to_string(&json!({
        "jsonrpc": "2.0", "id": 1, "method": method, "params": params
    }))?;
    line.push('\n');
    if connection.get_mut().write_all(line.as_bytes()).is_err() {
        // The daemon connection died; drop it so the next call reconnects.
        *daemon = None;
        bail!("lost the connection to the Viz daemon");
    }
    connection.get_mut().flush()?;
    let mut buffer = String::new();
    loop {
        if !read_bounded_line(connection, &mut buffer, MAX_RPC_LINE_BYTES)? {
            *daemon = None;
            bail!("the Viz daemon closed the connection");
        }
        let Ok(message) = serde_json::from_str::<Value>(&buffer) else {
            continue;
        };
        if message.get("method").is_some() {
            continue; // push notification; MCP callers poll via viz_status
        }
        if let Some(error) = message.get("error") {
            bail!(
                "{}",
                error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("the daemon reported an unknown error")
            );
        }
        return Ok(message.get("result").cloned().unwrap_or(Value::Null));
    }
}
