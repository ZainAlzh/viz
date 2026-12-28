// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::db::{Db, Transition};
use crate::models::AgentStatus;
use anyhow::Result;
use chrono::Utc;
use serde_json::json;
use std::collections::HashMap;
use std::process::Child;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Process-truth for live turns. Every spawned runtime child is registered
/// here so stop, daemon shutdown, and watchdog timeouts can kill the real
/// process tree instead of only flipping a database row.
///
/// On Windows each child joins a daemon-wide Job Object configured with
/// kill-on-close (daemon death reaps every child, even after a crash) plus a
/// per-turn Job whose handle drop kills that turn's whole tree. On Unix each
/// child leads its own process group and cancellation signals the group.
pub struct ProcessRegistry {
    turns: Mutex<HashMap<String, TurnHandle>>,
    /// Per-turn bearer tokens for the MCP coordination tools; issued before
    /// spawn, revoked when the turn deregisters.
    tokens: Mutex<HashMap<String, String>>,
    #[cfg(windows)]
    daemon_job: Mutex<win32job::Job>,
}

struct TurnHandle {
    #[cfg_attr(windows, allow(dead_code))]
    pid: u32,
    cancel: Arc<AtomicBool>,
    last_activity: Arc<AtomicU64>,
    started_at: Instant,
    cancelled_at: Option<Instant>,
    #[cfg(windows)]
    job: Option<win32job::Job>,
}

/// Timeouts and cadence for the supervision watchdog.
#[derive(Clone, Debug)]
pub struct WatchdogConfiguration {
    pub turn_timeout: Duration,
    pub idle_timeout: Duration,
    pub tick: Duration,
}

impl ProcessRegistry {
    pub fn new() -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            turns: Mutex::new(HashMap::new()),
            tokens: Mutex::new(HashMap::new()),
            #[cfg(windows)]
            daemon_job: Mutex::new(kill_on_close_job()?),
        }))
    }

    /// Issues the turn's MCP bearer token (called before the child spawns so
    /// the token can travel in its environment).
    pub fn issue_token(&self, agent_id: &str) -> String {
        let token = uuid::Uuid::new_v4().to_string();
        lock(&self.tokens).insert(agent_id.to_string(), token.clone());
        token
    }

    /// Revokes any outstanding MCP bearer token for `agent_id` (used when turn
    /// setup fails before `TurnGuard` takes ownership).
    pub fn revoke_token(&self, agent_id: &str) {
        lock(&self.tokens).remove(agent_id);
    }

    /// Whether the token is the live turn token for the agent.
    pub fn validate_token(&self, agent_id: &str, token: &str) -> bool {
        lock(&self.tokens)
            .get(agent_id)
            .is_some_and(|current| current == token)
    }

    /// Registers a freshly spawned child for the agent's turn. Must be called
    /// before any blocking I/O on the child so a crash between spawn and
    /// registration cannot orphan it for long.
    pub fn register(self: &Arc<Self>, agent_id: &str, child: &Child) -> Result<TurnGuard> {
        let cancel = Arc::new(AtomicBool::new(false));
        let last_activity = Arc::new(AtomicU64::new(unix_seconds()));
        let handle = TurnHandle {
            pid: child.id(),
            cancel: cancel.clone(),
            last_activity: last_activity.clone(),
            started_at: Instant::now(),
            cancelled_at: None,
            #[cfg(windows)]
            job: Some(self.assign_jobs(child)?),
        };
        lock(&self.turns).insert(agent_id.to_string(), handle);
        Ok(TurnGuard {
            registry: self.clone(),
            agent_id: agent_id.to_string(),
            cancel,
            last_activity,
        })
    }

    #[cfg(windows)]
    fn assign_jobs(&self, child: &Child) -> Result<win32job::Job> {
        use std::os::windows::io::AsRawHandle;
        let handle = child.as_raw_handle() as isize;
        lock(&self.daemon_job)
            .assign_process(handle)
            .map_err(|error| anyhow::anyhow!("failed to join the daemon job object: {error}"))?;
        let turn_job = kill_on_close_job()?;
        turn_job
            .assign_process(handle)
            .map_err(|error| anyhow::anyhow!("failed to join the turn job object: {error}"))?;
        Ok(turn_job)
    }

    /// Sets the turn's cancellation flag and kills the child process tree.
    /// Returns false when the agent has no live turn.
    pub fn cancel(&self, agent_id: &str) -> bool {
        let mut turns = lock(&self.turns);
        let Some(handle) = turns.get_mut(agent_id) else {
            return false;
        };
        handle.cancel.store(true, Ordering::SeqCst);
        handle.cancelled_at = Some(Instant::now());
        #[cfg(windows)]
        {
            // Dropping the only handle to a kill-on-close job terminates every
            // process assigned to it.
            handle.job.take();
        }
        #[cfg(unix)]
        unsafe {
            libc::kill(-(handle.pid as i32), libc::SIGTERM);
        }
        true
    }

    /// Cancels every live turn and waits briefly on Unix before escalating any
    /// remaining process groups from SIGTERM to SIGKILL. Called on orderly
    /// daemon shutdown; on Windows the kill-on-close daemon job (and on Linux
    /// `PR_SET_PDEATHSIG`) also covers disorderly exits.
    pub fn shutdown_all(&self) {
        let agent_ids: Vec<String> = lock(&self.turns).keys().cloned().collect();
        for agent_id in agent_ids {
            self.cancel(&agent_id);
        }
        #[cfg(unix)]
        {
            let deadline = Instant::now() + Duration::from_secs(1);
            while Instant::now() < deadline {
                if lock(&self.turns).is_empty() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            for handle in lock(&self.turns).values() {
                unsafe {
                    libc::kill(-(handle.pid as i32), libc::SIGKILL);
                }
            }
        }
    }

    fn deregister(&self, agent_id: &str) {
        lock(&self.turns).remove(agent_id);
        lock(&self.tokens).remove(agent_id);
    }

    /// Starts the supervision thread: enforces turn/idle timeouts, escalates
    /// Unix SIGTERM to SIGKILL, and periodically prunes relay events.
    pub fn start_watchdog(self: &Arc<Self>, db: Db, configuration: WatchdogConfiguration) {
        let registry = self.clone();
        let _ = std::thread::Builder::new()
            .name("viz-watchdog".to_string())
            .spawn(move || {
                let mut last_prune = Instant::now();
                loop {
                    std::thread::sleep(configuration.tick);
                    registry.watchdog_tick(&db, &configuration);
                    if last_prune.elapsed() >= Duration::from_secs(3_600) {
                        if let Err(error) = db.prune_events() {
                            eprintln!("viz: event retention pass failed: {error:#}");
                        }
                        last_prune = Instant::now();
                    }
                }
            });
    }

    fn watchdog_tick(&self, db: &Db, configuration: &WatchdogConfiguration) {
        let now = unix_seconds();
        let mut expired = Vec::new();
        {
            let mut turns = lock(&self.turns);
            for (agent_id, handle) in turns.iter_mut() {
                if handle.cancel.load(Ordering::SeqCst) {
                    #[cfg(unix)]
                    if let Some(cancelled_at) = handle.cancelled_at
                        && cancelled_at.elapsed() >= Duration::from_secs(5)
                    {
                        unsafe {
                            libc::kill(-(handle.pid as i32), libc::SIGKILL);
                        }
                        handle.cancelled_at = None;
                    }
                    continue;
                }
                let idle = now.saturating_sub(handle.last_activity.load(Ordering::SeqCst));
                let reason = if handle.started_at.elapsed() >= configuration.turn_timeout {
                    Some("The turn exceeded its time limit.")
                } else if Duration::from_secs(idle) >= configuration.idle_timeout {
                    Some("The turn produced no output for too long.")
                } else {
                    None
                };
                if let Some(reason) = reason {
                    expired.push((agent_id.clone(), reason));
                }
            }
        }
        for (agent_id, reason) in expired {
            if let Err(error) = fail_turn(db, &agent_id, reason) {
                eprintln!("viz: watchdog could not fail agent {agent_id}: {error:#}");
            }
            self.cancel(&agent_id);
        }
    }
}

/// RAII handle for a registered turn; deregisters on drop.
pub struct TurnGuard {
    registry: Arc<ProcessRegistry>,
    agent_id: String,
    cancel: Arc<AtomicBool>,
    last_activity: Arc<AtomicU64>,
}

impl TurnGuard {
    pub fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::SeqCst)
    }

    /// Records liveness for the idle-timeout watchdog.
    pub fn touch(&self) {
        self.last_activity.store(unix_seconds(), Ordering::SeqCst);
    }
}

impl Drop for TurnGuard {
    fn drop(&mut self) {
        self.registry.deregister(&self.agent_id);
    }
}

/// Sweeps agents left in an active status by a previous daemon that died
/// without recording an outcome. Safe on Windows because the kill-on-close
/// daemon job guarantees no child of a dead daemon is still running.
pub fn sweep_stale_turns(db: &Db) -> Result<usize> {
    let now = Utc::now().to_rfc3339();
    db.write_tx(|tx| {
        let stale = tx.stale_active_agents()?;
        for agent in &stale {
            tx.transition_agent(
                &agent.id,
                &[
                    AgentStatus::Starting,
                    AgentStatus::Working,
                    AgentStatus::Review,
                ],
                AgentStatus::Failed,
                "Interrupted by a daemon restart.",
                &now,
            )?;
            tx.release_agent_claims(&agent.id, &now)?;
            tx.record_event(
                &agent.project_id,
                "agent.orphaned",
                &json!({ "agentId": agent.id }),
                &now,
            )?;
        }
        Ok(stale.len())
    })
}

fn fail_turn(db: &Db, agent_id: &str, reason: &str) -> Result<()> {
    let now = Utc::now().to_rfc3339();
    db.write_tx(|tx| {
        let agent = tx.agent(agent_id)?;
        if let Transition::Applied = tx.transition_agent(
            agent_id,
            &[
                AgentStatus::Starting,
                AgentStatus::Working,
                AgentStatus::Review,
            ],
            AgentStatus::Failed,
            reason,
            &now,
        )? {
            tx.release_agent_claims(agent_id, &now)?;
            tx.record_event(
                &agent.project_id,
                "agent.failed",
                &json!({ "agentId": agent_id, "message": reason }),
                &now,
            )?;
        }
        Ok(())
    })
}

#[cfg(windows)]
fn kill_on_close_job() -> Result<win32job::Job> {
    let job = win32job::Job::create()
        .map_err(|error| anyhow::anyhow!("failed to create a job object: {error}"))?;
    let mut info = job
        .query_extended_limit_info()
        .map_err(|error| anyhow::anyhow!("failed to query job limits: {error}"))?;
    info.limit_kill_on_job_close();
    job.set_extended_limit_info(&mut info)
        .map_err(|error| anyhow::anyhow!("failed to set job limits: {error}"))?;
    Ok(job)
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}
