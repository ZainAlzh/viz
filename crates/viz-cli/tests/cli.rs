// SPDX-License-Identifier: MIT OR Apache-2.0

use serde_json::Value;
use std::process::Command;
use tempfile::TempDir;

fn viz_bin() -> String {
    option_env!("CARGO_BIN_EXE_viz")
        .map(str::to_string)
        .or_else(|| std::env::var("CARGO_BIN_EXE_viz").ok())
        .expect("CARGO_BIN_EXE_viz must be set by cargo test")
}

#[test]
fn cli_help_and_version_work() {
    let output = Command::new(viz_bin()).arg("--help").output().unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Manage Viz agent maps from the terminal"));
    assert!(stdout.contains("spawn"));
    assert!(stdout.contains("claims"));
}

#[test]
fn cli_open_spawn_claims_and_status_end_to_end() {
    let data = TempDir::new().unwrap();
    let repo = TempDir::new().unwrap();

    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(repo.path())
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?} failed");
    };
    git(&["init"]);
    git(&["config", "user.email", "viz-cli-test@example.invalid"]);
    git(&["config", "user.name", "Viz CLI Test"]);
    std::fs::write(repo.path().join("README.md"), "# Test Repo\n").unwrap();
    git(&["add", "README.md"]);
    git(&["commit", "-m", "initial"]);

    // Start vizd alongside the binary by pointing PATH or sibling target/debug dir
    let open = Command::new(viz_bin())
        .args([
            "--data-dir",
            data.path().to_str().unwrap(),
            "open",
            repo.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        open.status.success(),
        "viz open failed: {}",
        String::from_utf8_lossy(&open.stderr)
    );
    let opened: Value = serde_json::from_slice(&open.stdout).unwrap();
    assert!(opened["project"]["id"].as_str().is_some());

    let spawn = Command::new(viz_bin())
        .args([
            "--data-dir",
            data.path().to_str().unwrap(),
            "spawn",
            "--path",
            repo.path().to_str().unwrap(),
            "--task",
            "Audit auth module",
            "--shared",
            "--claim",
            "src/auth/**",
        ])
        .output()
        .unwrap();
    assert!(
        spawn.status.success(),
        "viz spawn failed: {}",
        String::from_utf8_lossy(&spawn.stderr)
    );
    let spawned: Value = serde_json::from_slice(&spawn.stdout).unwrap();
    assert_eq!(spawned["label"].as_str(), Some("Node 02"));

    let status = Command::new(viz_bin())
        .args([
            "--data-dir",
            data.path().to_str().unwrap(),
            "--json",
            "status",
            repo.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(status.status.success());
    let snap: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(snap["agents"].as_array().unwrap().len(), 2);
    assert_eq!(snap["claims"].as_array().unwrap().len(), 1);

    // Cleanly stop the auto-spawned daemon via daemon.json socket
    let manifest: Value =
        serde_json::from_str(&std::fs::read_to_string(data.path().join("daemon.json")).unwrap())
            .unwrap();
    let pipe = manifest["pipe"].as_str().unwrap();
    let name = viz_core::ipc::to_socket_name(pipe).unwrap();
    use interprocess::local_socket::{Stream, prelude::*};
    use std::io::Write;
    if let Ok(mut s) = Stream::connect(name) {
        let _ = s.write_all(
            b"{\"jsonrpc\":\"2.0\",\"id\":99,\"method\":\"daemon.shutdown\",\"params\":{}}\n",
        );
        let _ = s.flush();
    }
}
