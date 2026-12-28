// SPDX-License-Identifier: MIT OR Apache-2.0

//! End-to-end process-supervision tests driving VizService with the scripted
//! `viz-fake-agent` runtime over the generic stdio path.

use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use viz_core::models::{
    Agent, AgentIdParams, AgentStatus, ApprovalPolicy, RuntimeId, SendAgentParams,
    SpawnAgentParams, SpawnMode,
};
use viz_core::{ServiceConfiguration, SupervisionConfiguration, VizService};

fn fake_agent_bin() -> String {
    option_env!("CARGO_BIN_EXE_viz-fake-agent")
        .map(str::to_string)
        .or_else(|| std::env::var("CARGO_BIN_EXE_viz-fake-agent").ok())
        .expect("CARGO_BIN_EXE_viz-fake-agent must be set by cargo test")
}

fn repository_fixture(fake_config: &serde_json::Value) -> TempDir {
    let fixture = TempDir::new().unwrap();
    git(fixture.path(), &["init"]);
    git(
        fixture.path(),
        &["config", "user.email", "viz-tests@example.invalid"],
    );
    git(fixture.path(), &["config", "user.name", "Viz Tests"]);
    fs::write(fixture.path().join("README.md"), "# Fixture\n").unwrap();
    git(fixture.path(), &["add", "README.md"]);
    git(fixture.path(), &["commit", "-m", "initial"]);
    fs::write(
        fixture.path().join("viz-fake-config.json"),
        serde_json::to_string_pretty(fake_config).unwrap(),
    )
    .unwrap();
    fixture
}

fn git(root: &Path, arguments: &[&str]) {
    let output = Command::new("git")
        .args(arguments)
        .current_dir(root)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn service(data: &TempDir, supervision: SupervisionConfiguration) -> VizService {
    VizService::new(ServiceConfiguration {
        data_directory: data.path().to_path_buf(),
        codex_executable: "codex".to_string(),
        claude_executable: "claude".to_string(),
        gemini_executable: "gemini".to_string(),
        stdio_executable: Some(fake_agent_bin()),
        max_active: 8,
        supervision,
        distiller: viz_core::DistillerConfig::default(),
        mcp_pipe: Some("viz-test-pipe".to_string()),
    })
    .unwrap()
}

/// Opens the fixture and spawns a shared-worktree stdio agent, returning
/// (projectId, agentId).
fn open_and_spawn(
    service: &VizService,
    fixture: &TempDir,
    claims: Vec<String>,
) -> (String, String) {
    let opened = service
        .open_project(fixture.path().to_str().unwrap())
        .unwrap();
    let root = service.graph(&opened.project.id).unwrap().agents.remove(0);
    let child = service
        .spawn_agent(SpawnAgentParams {
            project_id: opened.project.id.clone(),
            parent_id: root.id,
            direction: 0,
            mode: SpawnMode::NewTask,
            task: "Exercise the runtime".to_string(),
            role: "Test agent".to_string(),
            runtime: RuntimeId::stdio(),
            approval_policy: ApprovalPolicy::Auto,
            model: "default".to_string(),
            writable: false,
            claims,
        })
        .unwrap();
    (opened.project.id, child.id)
}

fn wait_for_status(
    service: &VizService,
    project_id: &str,
    agent_id: &str,
    predicate: impl Fn(&AgentStatus) -> bool,
    timeout: Duration,
) -> Agent {
    let deadline = Instant::now() + timeout;
    loop {
        let graph = service.graph(project_id).unwrap();
        let agent = graph
            .agents
            .into_iter()
            .find(|agent| agent.id == agent_id)
            .expect("agent exists");
        if predicate(&agent.status) {
            return agent;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for status; last was {} ({})",
            agent.status.as_str(),
            agent.summary
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn same_task_capsules_get_distilled_in_background() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming().take(2) {
            let Ok(mut stream) = stream else { break };
            let mut buffer = [0_u8; 65536];
            let _ = stream.read(&mut buffer);
            let body = r#"{"choices":[{"message":{"content":"Distilled brief for the child."}}]}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });

    let fixture = repository_fixture(&serde_json::json!({}));
    let data = TempDir::new().unwrap();
    let service = VizService::new(ServiceConfiguration {
        data_directory: data.path().to_path_buf(),
        codex_executable: "codex".to_string(),
        claude_executable: "claude".to_string(),
        gemini_executable: "gemini".to_string(),
        stdio_executable: Some(fake_agent_bin()),
        max_active: 8,
        supervision: SupervisionConfiguration::disabled(),
        distiller: viz_core::DistillerConfig {
            base_url: Some(format!("http://{address}/v1")),
            model: "test".to_string(),
            api_key: None,
            timeout_seconds: 5,
            chat_template_kwargs: None,
        },
        mcp_pipe: None,
    })
    .unwrap();
    let opened = service
        .open_project(fixture.path().to_str().unwrap())
        .unwrap();
    let root = service.graph(&opened.project.id).unwrap().agents.remove(0);
    let child = service
        .spawn_agent(SpawnAgentParams {
            project_id: opened.project.id.clone(),
            parent_id: root.id,
            direction: 0,
            mode: SpawnMode::SameTask,
            task: "Continue the work".to_string(),
            role: "Test agent".to_string(),
            runtime: RuntimeId::stdio(),
            approval_policy: ApprovalPolicy::Auto,
            model: "default".to_string(),
            writable: false,
            claims: vec![],
        })
        .unwrap();
    let capsule_id = child.capsule_id.unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let capsule = service.capsule(&capsule_id).unwrap();
        if capsule["distillStatus"] == "ready" {
            assert_eq!(
                capsule["distilled"]["brief"],
                "Distilled brief for the child."
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "distillation never completed: {capsule}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn huge_prompt_and_noisy_stderr_do_not_deadlock() {
    let fixture = repository_fixture(&serde_json::json!({
        "stderrBytes": 262_144,
        "skipStdin": true,
        "output": "survived the pipes"
    }));
    let data = TempDir::new().unwrap();
    let service = service(&data, SupervisionConfiguration::disabled());
    let (project_id, agent_id) = open_and_spawn(&service, &fixture, vec![]);

    service
        .send_agent(SendAgentParams {
            project_id: project_id.clone(),
            agent_id: agent_id.clone(),
            prompt: "x".repeat(1_048_576),
        })
        .unwrap();
    let agent = wait_for_status(
        &service,
        &project_id,
        &agent_id,
        |status| matches!(status, AgentStatus::Complete | AgentStatus::Failed),
        Duration::from_secs(60),
    );
    assert_eq!(
        (agent.status, agent.summary.as_str()),
        (AgentStatus::Complete, "survived the pipes")
    );
}

#[test]
fn stop_kills_the_child_process_quickly() {
    let fixture = repository_fixture(&serde_json::json!({
        "sleepMs": 60_000,
        "heartbeat": "heartbeat.txt"
    }));
    let heartbeat = fixture.path().join("heartbeat.txt");
    let data = TempDir::new().unwrap();
    let service = service(&data, SupervisionConfiguration::disabled());
    let (project_id, agent_id) = open_and_spawn(&service, &fixture, vec![]);

    service
        .send_agent(SendAgentParams {
            project_id: project_id.clone(),
            agent_id: agent_id.clone(),
            prompt: "run".to_string(),
        })
        .unwrap();
    wait_for_status(
        &service,
        &project_id,
        &agent_id,
        |status| *status == AgentStatus::Working,
        Duration::from_secs(30),
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while !heartbeat.is_file() {
        assert!(
            Instant::now() < deadline,
            "the child never wrote a heartbeat"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    let stopped = service
        .stop_agent(&AgentIdParams {
            project_id: project_id.clone(),
            agent_id: agent_id.clone(),
        })
        .unwrap();
    assert_eq!(stopped.status, AgentStatus::Stopped);

    // The process tree must die promptly: after a grace period the heartbeat
    // file has to stop advancing.
    std::thread::sleep(Duration::from_secs(2));
    let first = fs::read_to_string(&heartbeat).unwrap();
    std::thread::sleep(Duration::from_secs(2));
    let second = fs::read_to_string(&heartbeat).unwrap();
    assert_eq!(first, second, "the child kept writing after stop");
}

#[test]
fn daemon_restart_sweeps_stale_turns_and_releases_claims() {
    let fixture = repository_fixture(&serde_json::json!({ "sleepMs": 60_000 }));
    let data = TempDir::new().unwrap();
    let first = service(&data, SupervisionConfiguration::disabled());
    let (project_id, agent_id) = open_and_spawn(&first, &fixture, vec!["src/auth/**".to_string()]);

    first
        .send_agent(SendAgentParams {
            project_id: project_id.clone(),
            agent_id: agent_id.clone(),
            prompt: "run".to_string(),
        })
        .unwrap();
    wait_for_status(
        &first,
        &project_id,
        &agent_id,
        |status| *status == AgentStatus::Working,
        Duration::from_secs(30),
    );

    // A new supervised service on the same data directory represents a daemon
    // restart: the stale turn is swept and its claims are released.
    let restarted = service(
        &data,
        SupervisionConfiguration {
            enabled: true,
            turn_timeout: Duration::from_secs(3_600),
            idle_timeout: Duration::from_secs(3_600),
            tick: Duration::from_secs(3_600),
        },
    );
    let graph = restarted.graph(&project_id).unwrap();
    let agent = graph
        .agents
        .iter()
        .find(|agent| agent.id == agent_id)
        .unwrap();
    assert_eq!(
        (agent.status.clone(), graph.claims.len()),
        (AgentStatus::Failed, 0)
    );
}

#[test]
fn mcp_tools_authorize_by_turn_token_and_mutate_through_the_service() {
    use viz_core::models::{McpClaimParams, McpPostParams, McpStatusParams};
    let fixture = repository_fixture(&serde_json::json!({
        "sleepMs": 60_000,
        "dumpEnv": "env-dump.json"
    }));
    let data = TempDir::new().unwrap();
    let service = service(&data, SupervisionConfiguration::disabled());
    let (project_id, agent_id) = open_and_spawn(&service, &fixture, vec![]);
    service
        .send_agent(SendAgentParams {
            project_id: project_id.clone(),
            agent_id: agent_id.clone(),
            prompt: "run".to_string(),
        })
        .unwrap();
    wait_for_status(
        &service,
        &project_id,
        &agent_id,
        |status| *status == AgentStatus::Working,
        Duration::from_secs(30),
    );
    let dump_path = fixture.path().join("env-dump.json");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !dump_path.is_file() {
        assert!(Instant::now() < deadline, "the agent never dumped its env");
        std::thread::sleep(Duration::from_millis(100));
    }
    let dump: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&dump_path).unwrap()).unwrap();
    let token = dump["VIZ_TURN_TOKEN"].as_str().unwrap().to_string();
    assert_eq!(dump["VIZ_PIPE"].as_str(), Some("viz-test-pipe"));

    // A wrong token is rejected.
    assert!(
        service
            .mcp_status(&McpStatusParams {
                agent_id: agent_id.clone(),
                token: "wrong".to_string(),
            })
            .is_err()
    );

    let status = service
        .mcp_status(&McpStatusParams {
            agent_id: agent_id.clone(),
            token: token.clone(),
        })
        .unwrap();
    assert_eq!(status["self"]["status"], "working");

    let claimed = service
        .mcp_claim(&McpClaimParams {
            agent_id: agent_id.clone(),
            token: token.clone(),
            action: "take".to_string(),
            patterns: vec!["src/auth/**".to_string()],
        })
        .unwrap();
    assert_eq!(claimed["taken"][0], "src/auth/**");
    assert_eq!(service.graph(&project_id).unwrap().claims.len(), 1);

    service
        .mcp_post(&McpPostParams {
            agent_id: agent_id.clone(),
            token: token.clone(),
            kind: "blocked".to_string(),
            message: "Waiting on the schema decision.".to_string(),
        })
        .unwrap();
    let agent = wait_for_status(
        &service,
        &project_id,
        &agent_id,
        |status| *status == AgentStatus::Blocked,
        Duration::from_secs(10),
    );
    assert_eq!(agent.summary, "Waiting on the schema decision.");

    let released = service
        .mcp_claim(&McpClaimParams {
            agent_id: agent_id.clone(),
            token,
            action: "release".to_string(),
            patterns: vec![],
        })
        .unwrap();
    assert_eq!(released["released"], 1);

    service
        .stop_agent(&AgentIdParams {
            project_id,
            agent_id,
        })
        .unwrap();
}

#[test]
fn merge_lane_accepts_conflicts_and_discards() {
    // The fake-agent config is committed so the fixture is clean at spawn
    // time and merges do not trip over untracked files.
    let fixture = TempDir::new().unwrap();
    git(fixture.path(), &["init"]);
    git(
        fixture.path(),
        &["config", "user.email", "viz-tests@example.invalid"],
    );
    git(fixture.path(), &["config", "user.name", "Viz Tests"]);
    fs::write(fixture.path().join("README.md"), "# Fixture\n").unwrap();
    fs::write(
        fixture.path().join("viz-fake-config.json"),
        serde_json::json!({ "output": "done" }).to_string(),
    )
    .unwrap();
    git(fixture.path(), &["add", "."]);
    git(fixture.path(), &["commit", "-m", "initial"]);

    let data = TempDir::new().unwrap();
    let service = service(&data, SupervisionConfiguration::disabled());
    let opened = service
        .open_project(fixture.path().to_str().unwrap())
        .unwrap();
    let project_id = opened.project.id.clone();
    let root = service.graph(&project_id).unwrap().agents.remove(0);

    let spawn = |direction: usize, task: &str| {
        service
            .spawn_agent(SpawnAgentParams {
                project_id: project_id.clone(),
                parent_id: root.id.clone(),
                direction,
                mode: SpawnMode::NewTask,
                task: task.to_string(),
                role: "Test agent".to_string(),
                runtime: RuntimeId::stdio(),
                approval_policy: ApprovalPolicy::Auto,
                model: "default".to_string(),
                writable: true,
                claims: vec![],
            })
            .unwrap()
    };
    let finish_turn = |agent_id: &str| {
        service
            .send_agent(SendAgentParams {
                project_id: project_id.clone(),
                agent_id: agent_id.to_string(),
                prompt: "run".to_string(),
            })
            .unwrap();
        wait_for_status(
            &service,
            &project_id,
            agent_id,
            |status| *status == AgentStatus::Complete,
            Duration::from_secs(30),
        );
    };

    // Accept path: the agent commits a new file in its worktree.
    let accepted = spawn(0, "Add the feature file");
    fs::write(
        Path::new(&accepted.worktree_path).join("feature.txt"),
        "built by the agent\n",
    )
    .unwrap();
    git(Path::new(&accepted.worktree_path), &["add", "."]);
    git(
        Path::new(&accepted.worktree_path),
        &["commit", "-m", "feature"],
    );
    finish_turn(&accepted.id);

    let candidates = service.merge_list(&project_id).unwrap();
    assert_eq!(candidates["candidates"][0]["agentId"], accepted.id.as_str());
    assert_eq!(candidates["candidates"][0]["ahead"], 1);
    assert_eq!(
        candidates["candidates"][0]["changedFiles"][0],
        "feature.txt"
    );

    // A dirty project checkout refuses the merge.
    fs::write(fixture.path().join("dirty.txt"), "uncommitted\n").unwrap();
    let refused = service.merge_accept(&viz_core::models::MergeParams {
        project_id: project_id.clone(),
        agent_id: accepted.id.clone(),
    });
    assert!(refused.unwrap_err().to_string().contains("uncommitted"));
    fs::remove_file(fixture.path().join("dirty.txt")).unwrap();

    service
        .merge_accept(&viz_core::models::MergeParams {
            project_id: project_id.clone(),
            agent_id: accepted.id.clone(),
        })
        .unwrap();
    assert!(fixture.path().join("feature.txt").is_file());
    assert!(!Path::new(&accepted.worktree_path).exists());
    assert_eq!(
        service.merge_list(&project_id).unwrap()["candidates"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    // Conflict path: both sides change README.md; the merge aborts cleanly.
    let conflicted = spawn(1, "Rewrite the readme");
    fs::write(
        Path::new(&conflicted.worktree_path).join("README.md"),
        "# Agent version\n",
    )
    .unwrap();
    git(Path::new(&conflicted.worktree_path), &["add", "."]);
    git(
        Path::new(&conflicted.worktree_path),
        &["commit", "-m", "agent readme"],
    );
    finish_turn(&conflicted.id);
    fs::write(fixture.path().join("README.md"), "# User version\n").unwrap();
    git(fixture.path(), &["add", "."]);
    git(fixture.path(), &["commit", "-m", "user readme"]);
    let conflict = service.merge_accept(&viz_core::models::MergeParams {
        project_id: project_id.clone(),
        agent_id: conflicted.id.clone(),
    });
    assert!(conflict.unwrap_err().to_string().contains("README.md"));
    assert!(
        !is_dirty_fixture(fixture.path()),
        "the aborted merge left the tree dirty"
    );

    // Discard path: the branch and worktree disappear without merging.
    service
        .merge_discard(&viz_core::models::MergeParams {
            project_id: project_id.clone(),
            agent_id: conflicted.id.clone(),
        })
        .unwrap();
    assert!(!Path::new(&conflicted.worktree_path).exists());
    assert_eq!(
        fs::read_to_string(fixture.path().join("README.md")).unwrap(),
        "# User version\n"
    );
}

fn is_dirty_fixture(root: &Path) -> bool {
    let output = Command::new("git")
        .args(["status", "--short"])
        .current_dir(root)
        .output()
        .unwrap();
    !String::from_utf8_lossy(&output.stdout).trim().is_empty()
}

#[test]
fn watchdog_fails_idle_turns() {
    let fixture = repository_fixture(&serde_json::json!({ "sleepMs": 60_000 }));
    let data = TempDir::new().unwrap();
    let service = service(
        &data,
        SupervisionConfiguration {
            enabled: true,
            turn_timeout: Duration::from_secs(3_600),
            idle_timeout: Duration::from_secs(1),
            tick: Duration::from_millis(200),
        },
    );
    let (project_id, agent_id) = open_and_spawn(&service, &fixture, vec![]);

    service
        .send_agent(SendAgentParams {
            project_id: project_id.clone(),
            agent_id: agent_id.clone(),
            prompt: "run".to_string(),
        })
        .unwrap();
    let agent = wait_for_status(
        &service,
        &project_id,
        &agent_id,
        |status| *status == AgentStatus::Failed,
        Duration::from_secs(30),
    );
    assert!(
        agent.summary.contains("no output"),
        "unexpected summary: {}",
        agent.summary
    );
}

#[test]
fn concurrent_spawns_assign_unique_coordinates_and_labels() {
    let fixture = repository_fixture(&serde_json::json!({}));
    let data = TempDir::new().unwrap();
    let svc = service(&data, SupervisionConfiguration::disabled());
    let opened = svc.open_project(&fixture.path().to_string_lossy()).unwrap();
    let graph = svc.graph(&opened.project.id).unwrap();
    let root_id = graph.agents[0].id.clone();

    let handles: Vec<_> = (0..6)
        .map(|i| {
            let svc = svc.clone();
            let project_id = opened.project.id.clone();
            let parent_id = root_id.clone();
            std::thread::spawn(move || {
                svc.spawn_agent(SpawnAgentParams {
                    project_id,
                    parent_id,
                    direction: 0,
                    mode: viz_core::models::SpawnMode::NewTask,
                    task: format!("Concurrent task {i}"),
                    role: "Worker".to_string(),
                    runtime: viz_core::models::RuntimeId::codex(),
                    approval_policy: viz_core::models::ApprovalPolicy::Auto,
                    model: "default".to_string(),
                    writable: false,
                    claims: vec![],
                })
                .unwrap()
            })
        })
        .collect();

    let spawned: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let coords: std::collections::HashSet<_> = spawned
        .iter()
        .map(|a| (a.coordinate.q, a.coordinate.r))
        .collect();
    let labels: std::collections::HashSet<_> = spawned.iter().map(|a| a.label.clone()).collect();
    assert_eq!(coords.len(), 6, "concurrent spawns collided on coordinates");
    assert_eq!(labels.len(), 6, "concurrent spawns collided on labels");
}
