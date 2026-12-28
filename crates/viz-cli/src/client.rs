// SPDX-License-Identifier: MIT OR Apache-2.0

use anyhow::{Context, Result, bail};
use interprocess::local_socket::{Stream, prelude::*};
use serde_json::{Value, json};
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use viz_core::ipc::{MAX_RPC_LINE_BYTES, read_bounded_line, to_socket_name};

/// A blocking JSON-RPC client over the daemon's local socket. Single-threaded:
/// requests and responses never interleave, and push notifications arriving
/// between responses are skipped.
pub struct DaemonClient {
    stream: BufReader<Stream>,
    sequence: u64,
}

impl DaemonClient {
    /// Connects to the daemon advertised in `daemon.json`, spawning a
    /// resident `vizd --serve` when none is running.
    pub fn connect_or_spawn(data_directory: &Path, daemon_arguments: &[String]) -> Result<Self> {
        if let Some(client) = Self::try_connect(data_directory)? {
            return Ok(client);
        }
        let vizd = find_vizd()?;
        let mut command = std::process::Command::new(&vizd);
        command
            .arg("--serve")
            .arg("--data-dir")
            .arg(data_directory)
            .args(daemon_arguments)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        command
            .spawn()
            .with_context(|| format!("failed to start the Viz daemon ({})", vizd.display()))?;
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(client) = Self::try_connect(data_directory)? {
                return Ok(client);
            }
            if Instant::now() >= deadline {
                bail!("the Viz daemon did not become reachable within 5 seconds");
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn try_connect(data_directory: &Path) -> Result<Option<Self>> {
        let manifest = data_directory.join("daemon.json");
        let Ok(contents) = std::fs::read_to_string(&manifest) else {
            return Ok(None);
        };
        let Ok(value) = serde_json::from_str::<Value>(&contents) else {
            return Ok(None);
        };
        let Some(pipe) = value.get("pipe").and_then(Value::as_str) else {
            return Ok(None);
        };
        let Ok(name) = to_socket_name(pipe) else {
            return Ok(None);
        };
        match Stream::connect(name) {
            Ok(stream) => Ok(Some(Self {
                stream: BufReader::new(stream),
                sequence: 0,
            })),
            Err(_) => Ok(None),
        }
    }

    pub fn request(&mut self, method: &str, params: Value) -> Result<Value> {
        self.sequence += 1;
        let id = self.sequence;
        let mut line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))?;
        line.push('\n');
        self.stream.get_mut().write_all(line.as_bytes())?;
        self.stream.get_mut().flush()?;

        let mut buffer = String::new();
        loop {
            if !read_bounded_line(&mut self.stream, &mut buffer, MAX_RPC_LINE_BYTES)? {
                bail!("the Viz daemon closed the connection");
            }
            let Ok(message) = serde_json::from_str::<Value>(&buffer) else {
                continue;
            };
            // Push notifications carry a method and no id.
            if message.get("method").is_some() {
                continue;
            }
            if message.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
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
}

fn find_vizd() -> Result<PathBuf> {
    let name = if cfg!(windows) { "vizd.exe" } else { "vizd" };
    if let Ok(current) = std::env::current_exe()
        && let Some(directory) = current.parent()
    {
        let sibling = directory.join(name);
        if sibling.is_file() {
            return Ok(sibling);
        }
    }
    // Fall back to PATH resolution by the OS.
    Ok(PathBuf::from(name))
}
