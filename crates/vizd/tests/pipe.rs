// SPDX-License-Identifier: MIT OR Apache-2.0

//! End-to-end tests for the resident daemon: local-socket serving, push
//! notifications, single-instance claim, and daemon.shutdown.

use interprocess::local_socket::{Stream, prelude::*};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use viz_core::ipc::to_socket_name;

fn vizd_bin() -> String {
    option_env!("CARGO_BIN_EXE_vizd")
        .map(str::to_string)
        .or_else(|| std::env::var("CARGO_BIN_EXE_vizd").ok())
        .expect("CARGO_BIN_EXE_vizd must be set by cargo test")
}

struct DaemonFixture {
    child: Child,
    data: TempDir,
}

impl Drop for DaemonFixture {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start_daemon() -> DaemonFixture {
    let data = TempDir::new().unwrap();
    let child = Command::new(vizd_bin())
        .arg("--serve")
        .arg("--data-dir")
        .arg(data.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let fixture = DaemonFixture { child, data };
    wait_for_manifest(fixture.data.path());
    fixture
}

fn wait_for_manifest(data: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !data.join("daemon.json").is_file() {
        assert!(Instant::now() < deadline, "daemon.json never appeared");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn connect(data: &Path) -> BufReader<Stream> {
    let manifest = std::fs::read_to_string(data.join("daemon.json")).unwrap();
    let value: Value = serde_json::from_str(&manifest).unwrap();
    let pipe = value["pipe"].as_str().unwrap();
    let name = to_socket_name(pipe).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match Stream::connect(name.clone()) {
            Ok(stream) => return BufReader::new(stream),
            Err(_) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(50)),
            Err(error) => panic!("could not connect to the daemon pipe: {error}"),
        }
    }
}

fn request(stream: &mut BufReader<Stream>, id: u64, method: &str, params: Value) -> Value {
    let mut line = serde_json::to_string(&json!({
        "jsonrpc": "2.0", "id": id, "method": method, "params": params
    }))
    .unwrap();
    line.push('\n');
    stream.get_mut().write_all(line.as_bytes()).unwrap();
    stream.get_mut().flush().unwrap();
    read_until_response(stream, id)
}

fn read_until_response(stream: &mut BufReader<Stream>, id: u64) -> Value {
    let mut buffer = String::new();
    loop {
        buffer.clear();
        assert!(stream.read_line(&mut buffer).unwrap() > 0, "pipe closed");
        let message: Value = serde_json::from_str(&buffer).unwrap();
        if message.get("id").and_then(Value::as_u64) == Some(id) {
            return message;
        }
    }
}

fn read_notification(stream: &mut BufReader<Stream>, method: &str) -> Value {
    let mut buffer = String::new();
    loop {
        buffer.clear();
        assert!(stream.read_line(&mut buffer).unwrap() > 0, "pipe closed");
        let message: Value = serde_json::from_str(&buffer).unwrap();
        if message.get("method").and_then(Value::as_str) == Some(method) {
            return message;
        }
    }
}

fn repository_fixture() -> TempDir {
    let fixture = TempDir::new().unwrap();
    let git = |arguments: &[&str]| {
        let output = Command::new("git")
            .args(arguments)
            .current_dir(fixture.path())
            .output()
            .unwrap();
        assert!(output.status.success());
    };
    git(&["init"]);
    git(&["config", "user.email", "viz-tests@example.invalid"]);
    git(&["config", "user.name", "Viz Tests"]);
    std::fs::write(fixture.path().join("README.md"), "# Fixture\n").unwrap();
    git(&["add", "README.md"]);
    git(&["commit", "-m", "initial"]);
    fixture
}

#[test]
fn pipe_serves_requests_and_pushes_notifications() {
    let daemon = start_daemon();
    let mut stream = connect(daemon.data.path());

    let health = request(&mut stream, 1, "health", json!({}));
    assert!(health["result"]["version"].is_string());

    let fixture = repository_fixture();
    let opened = request(
        &mut stream,
        2,
        "project.open",
        json!({ "rootPath": fixture.path().to_string_lossy() }),
    );
    let project_id = opened["result"]["project"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Opening records a project.opened event; the daemon must push a
    // debounced relay.event notification to this connection.
    let notification = read_notification(&mut stream, "relay.event");
    assert_eq!(
        notification["params"]["projectId"].as_str(),
        Some(project_id.as_str())
    );
    assert!(notification["params"]["lastSequence"].as_i64().unwrap() >= 1);

    let graph = request(
        &mut stream,
        3,
        "graph.get",
        json!({ "projectId": project_id }),
    );
    assert_eq!(graph["result"]["agents"].as_array().unwrap().len(), 1);

    let missing = request(&mut stream, 4, "does.not.exist", json!({}));
    assert_eq!(missing["error"]["code"].as_i64(), Some(-32601));
    let invalid = request(&mut stream, 5, "graph.get", json!({ "bogus": true }));
    assert_eq!(invalid["error"]["code"].as_i64(), Some(-32602));
}

#[test]
fn second_daemon_on_the_same_data_directory_exits() {
    let daemon = start_daemon();
    let output = Command::new(vizd_bin())
        .arg("--serve")
        .arg("--data-dir")
        .arg(daemon.data.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("already serving"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn mcp_server_handshake_and_tool_catalog() {
    let mut child = Command::new(vizd_bin())
        .arg("mcp")
        .env("VIZ_PIPE", "viz-no-such-pipe")
        .env("VIZ_AGENT_ID", "agent-1")
        .env("VIZ_PROJECT_ID", "project-1")
        .env("VIZ_TURN_TOKEN", "token-1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut ask = |line: &str| -> Value {
        stdin.write_all(line.as_bytes()).unwrap();
        stdin.write_all(b"\n").unwrap();
        stdin.flush().unwrap();
        let mut buffer = String::new();
        stdout.read_line(&mut buffer).unwrap();
        serde_json::from_str(&buffer).unwrap()
    };

    let initialized = ask(
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{}}}"#,
    );
    assert_eq!(initialized["result"]["serverInfo"]["name"], "viz");

    let tools = ask(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#);
    let names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["viz_status", "viz_claim", "viz_post"]);

    // With no reachable daemon, a tool call fails soft (isError result).
    let call = ask(
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"viz_status","arguments":{}}}"#,
    );
    assert_eq!(call["result"]["isError"], true);

    drop(stdin);
    let _ = child.wait();
}

#[test]
fn daemon_shutdown_stops_the_process() {
    let mut daemon = start_daemon();
    let mut stream = connect(daemon.data.path());
    let response = request(&mut stream, 1, "daemon.shutdown", json!({}));
    assert_eq!(response["result"]["stopping"].as_bool(), Some(true));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match daemon.child.try_wait().unwrap() {
            Some(_) => break,
            None if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(50)),
            None => panic!("the daemon did not exit after daemon.shutdown"),
        }
    }
}
