// SPDX-License-Identifier: MIT OR Apache-2.0

mod migrations;

use crate::models::{
    Agent, AgentStatus, ApprovalPolicy, Claim, Edge, HexCoordinate, Message, Project,
    ProjectMetrics, RelayEvent, RuntimeId, SpawnMode,
};
use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

const READER_POOL_SIZE: usize = 4;
const EVENT_RETENTION_DAYS: i64 = 7;
const EVENT_RETENTION_ROWS: i64 = 50_000;

/// Called after a committed transaction recorded relay events, once per
/// touched project id. Used by the daemon to push change notifications.
pub type EventListener = Arc<dyn Fn(&str) + Send + Sync>;

/// The single-writer database handle. All mutations go through [`Db::write_tx`],
/// which serializes them on one long-lived connection inside an immediate
/// transaction; reads run on a small pool of long-lived read connections.
#[derive(Clone)]
pub struct Db {
    inner: Arc<DbInner>,
}

struct DbInner {
    writer: Mutex<Connection>,
    readers: Mutex<Vec<Connection>>,
    database_path: PathBuf,
    listener: Mutex<Option<EventListener>>,
}

impl std::fmt::Debug for Db {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Db")
            .field("database_path", &self.inner.database_path)
            .finish()
    }
}

/// The outcome of a guarded status transition.
#[derive(Debug, PartialEq, Eq)]
pub enum Transition {
    Applied,
    Rejected { current: AgentStatus },
}

impl Db {
    pub fn new(data_directory: impl AsRef<Path>) -> Result<Self> {
        fs::create_dir_all(data_directory.as_ref()).with_context(|| {
            format!(
                "failed to create Viz data directory {}",
                data_directory.as_ref().display()
            )
        })?;
        let database_path = data_directory.as_ref().join("viz.sqlite3");
        let mut writer = open_connection(&database_path)?;
        migrations::migrate(&mut writer)?;
        Ok(Self {
            inner: Arc::new(DbInner {
                writer: Mutex::new(writer),
                readers: Mutex::new(Vec::new()),
                database_path,
                listener: Mutex::new(None),
            }),
        })
    }

    pub fn database_path(&self) -> &Path {
        &self.inner.database_path
    }

    /// Registers the listener invoked after committed event writes.
    pub fn set_event_listener(&self, listener: EventListener) {
        *recover_lock(self.inner.listener.lock()) = Some(listener);
    }

    /// Runs `action` inside a `BEGIN IMMEDIATE … COMMIT` transaction on the
    /// single writer connection. An `Err` from the closure rolls back.
    pub fn write_tx<T>(&self, action: impl FnOnce(&StoreTx<'_>) -> Result<T>) -> Result<T> {
        let (result, touched) = {
            let mut writer = recover_lock(self.inner.writer.lock());
            let transaction = writer.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let store_tx = StoreTx {
                transaction: &transaction,
                touched: std::cell::RefCell::new(std::collections::HashSet::new()),
            };
            let result = action(&store_tx)?;
            let touched = store_tx.touched.into_inner();
            transaction.commit()?;
            (result, touched)
        };
        if !touched.is_empty()
            && let Some(listener) = recover_lock(self.inner.listener.lock()).clone()
        {
            for project_id in touched {
                listener(&project_id);
            }
        }
        Ok(result)
    }

    fn read<T>(&self, action: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let checked_out = recover_lock(self.inner.readers.lock()).pop();
        let connection = match checked_out {
            Some(connection) => connection,
            None => open_connection(&self.inner.database_path)?,
        };
        let result = action(&connection);
        let mut pool = recover_lock(self.inner.readers.lock());
        if pool.len() < READER_POOL_SIZE {
            pool.push(connection);
        }
        result
    }

    pub fn project(&self, project_id: &str) -> Result<Project> {
        self.read(|connection| query_project(connection, project_id))
    }

    pub fn projects(&self) -> Result<Vec<Project>> {
        self.read(|connection| {
            let mut statement = connection
                .prepare("SELECT id, name, root_path, git_branch, dirty FROM projects")?;
            let rows = statement.query_map([], project_from_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
    }

    /// The merge-lane outcome per agent for a project (None = undecided).
    pub fn merge_status(&self, agent_id: &str) -> Result<Option<String>> {
        self.read(|connection| {
            Ok(connection.query_row(
                "SELECT merge_status FROM agents WHERE id = ?1",
                [agent_id],
                |row| row.get(0),
            )?)
        })
    }

    pub fn agent(&self, agent_id: &str) -> Result<Agent> {
        self.read(|connection| query_agent(connection, agent_id))
    }

    pub fn agents(&self, project_id: &str) -> Result<Vec<Agent>> {
        self.read(|connection| query_agents(connection, project_id))
    }

    /// The relay cursor the agent saw at the end of its previous turn.
    pub fn agent_last_seen(&self, agent_id: &str) -> Result<i64> {
        self.read(|connection| {
            Ok(connection.query_row(
                "SELECT last_seen_sequence FROM agents WHERE id = ?1",
                [agent_id],
                |row| row.get(0),
            )?)
        })
    }

    pub fn edges(&self, project_id: &str) -> Result<Vec<Edge>> {
        let agents = self.agents(project_id)?;
        Ok(agents
            .into_iter()
            .filter_map(|agent| {
                agent.parent_id.map(|parent_id| Edge {
                    source: parent_id,
                    target: agent.id,
                    mode: agent.spawn_mode,
                })
            })
            .collect())
    }

    pub fn claims(&self, project_id: &str) -> Result<Vec<Claim>> {
        self.read(|connection| query_claims(connection, project_id))
    }

    pub fn capsule_json(&self, capsule_id: &str) -> Result<Option<String>> {
        self.read(|connection| {
            Ok(connection
                .query_row(
                    "SELECT body_json FROM capsules WHERE id = ?1",
                    [capsule_id],
                    |row| row.get(0),
                )
                .optional()?)
        })
    }

    /// Capsule body plus distillation state: (body, distilled, status).
    pub fn capsule_with_status(
        &self,
        capsule_id: &str,
    ) -> Result<Option<(String, Option<String>, String)>> {
        self.read(|connection| {
            Ok(connection
                .query_row(
                    "SELECT body_json, distilled_json, distill_status FROM capsules WHERE id = ?1",
                    [capsule_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?)
        })
    }

    pub fn messages(&self, project_id: &str) -> Result<Vec<Message>> {
        self.read(|connection| {
            let mut statement = connection.prepare(
                "SELECT id, agent_id, role, body, created_at FROM (
					SELECT id, agent_id, role, body, created_at FROM messages
					WHERE project_id = ?1 ORDER BY created_at DESC LIMIT 1000
				) ORDER BY created_at ASC",
            )?;
            let rows = statement.query_map([project_id], message_from_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
    }

    pub fn recent_messages(&self, agent_id: &str, limit: usize) -> Result<Vec<Message>> {
        self.read(|connection| {
            let mut statement = connection.prepare(
                "SELECT id, agent_id, role, body, created_at FROM (
					SELECT id, agent_id, role, body, created_at FROM messages
					WHERE agent_id = ?1 ORDER BY created_at DESC LIMIT ?2
				) ORDER BY created_at ASC",
            )?;
            let rows = statement.query_map(params![agent_id, limit as i64], message_from_row)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
    }

    pub fn last_sequence(&self, project_id: &str) -> Result<i64> {
        self.read(|connection| {
            Ok(connection.query_row(
                "SELECT COALESCE(MAX(sequence), 0) FROM events WHERE project_id = ?1",
                [project_id],
                |row| row.get(0),
            )?)
        })
    }

    pub fn events_after(&self, project_id: &str, after_sequence: i64) -> Result<Vec<RelayEvent>> {
        self.read(|connection| {
            let mut statement = connection.prepare(
                "SELECT sequence, project_id, kind, payload_json, created_at FROM events
				 WHERE project_id = ?1 AND sequence > ?2 ORDER BY sequence ASC LIMIT 1000",
            )?;
            let rows = statement.query_map(params![project_id, after_sequence], |row| {
                let payload: String = row.get(3)?;
                Ok(RelayEvent {
                    sequence: row.get(0)?,
                    project_id: row.get(1)?,
                    kind: row.get(2)?,
                    payload: serde_json::from_str(&payload).unwrap_or(serde_json::Value::Null),
                    created_at: row.get(4)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
    }

    pub fn project_metrics(&self, project_id: &str) -> Result<ProjectMetrics> {
        self.read(|connection| {
            let (spawned_branches, completed_branches, failed_agents, average_flow_seconds): (
                i64,
                i64,
                i64,
                Option<f64>,
            ) = connection.query_row(
                "SELECT
	                COALESCE(SUM(CASE WHEN spawn_mode != 'root' THEN 1 ELSE 0 END), 0),
	                COALESCE(SUM(CASE WHEN spawn_mode != 'root' AND status = 'complete' THEN 1 ELSE 0 END), 0),
	                COALESCE(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), 0),
	                AVG(CASE WHEN status = 'complete' THEN (julianday(updated_at) - julianday(created_at)) * 86400.0 END)
	             FROM agents WHERE project_id = ?1",
                [project_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
            let collision_warnings = connection.query_row(
                "SELECT collision_warnings FROM projects WHERE id = ?1",
                [project_id],
                |row| row.get(0),
            )?;
            Ok(ProjectMetrics {
                spawned_branches,
                completed_branches,
                failed_agents,
                collision_warnings,
                branch_yield: if spawned_branches == 0 {
                    0.0
                } else {
                    completed_branches as f64 / spawned_branches as f64
                },
                average_flow_seconds,
            })
        })
    }

    /// Deletes relay events past the retention window (age and per-project row
    /// cap). Sequences stay monotonic, so replay cursors remain valid.
    pub fn prune_events(&self) -> Result<usize> {
        let cutoff = (Utc::now() - Duration::days(EVENT_RETENTION_DAYS)).to_rfc3339();
        self.write_tx(|tx| {
            let mut removed = tx.connection().execute(
                "DELETE FROM events WHERE created_at < ?1",
                [cutoff.as_str()],
            )?;
            removed += tx.connection().execute(
                "DELETE FROM events WHERE sequence < (
					SELECT COALESCE(MIN(sequence), 0) FROM (
						SELECT sequence FROM events AS newest
						WHERE newest.project_id = events.project_id
						ORDER BY sequence DESC LIMIT ?1
					)
				)",
                [EVENT_RETENTION_ROWS],
            )?;
            Ok(removed)
        })
    }
}

/// Write access inside a [`Db::write_tx`] transaction. Reads through this type
/// see the transaction's own uncommitted state, which makes check-then-act
/// sequences (active limits, guarded transitions) race-free.
pub struct StoreTx<'a> {
    transaction: &'a rusqlite::Transaction<'a>,
    touched: std::cell::RefCell<std::collections::HashSet<String>>,
}

impl StoreTx<'_> {
    fn connection(&self) -> &Connection {
        self.transaction
    }

    pub fn project(&self, project_id: &str) -> Result<Project> {
        query_project(self.connection(), project_id)
    }

    pub fn project_by_root(&self, root_path: &str) -> Result<Option<Project>> {
        query_project_by_root(self.connection(), root_path)
    }

    pub fn agent(&self, agent_id: &str) -> Result<Agent> {
        query_agent(self.connection(), agent_id)
    }

    pub fn agents(&self, project_id: &str) -> Result<Vec<Agent>> {
        query_agents(self.connection(), project_id)
    }

    pub fn root_agent(&self, project_id: &str) -> Result<Option<Agent>> {
        query_root_agent(self.connection(), project_id)
    }

    pub fn active_agent_count(&self, project_id: &str) -> Result<usize> {
        query_active_agent_count(self.connection(), project_id)
    }

    pub fn claims(&self, project_id: &str) -> Result<Vec<Claim>> {
        query_claims(self.connection(), project_id)
    }

    /// Advances the agent's relay cursor (called at turn end so the next
    /// resume prompt can carry a "since your last turn" digest).
    pub fn set_agent_last_seen(&self, agent_id: &str, sequence: i64) -> Result<()> {
        self.connection().execute(
            "UPDATE agents SET last_seen_sequence = ?2 WHERE id = ?1",
            params![agent_id, sequence],
        )?;
        Ok(())
    }

    /// The newest event sequence for the project, as seen inside this
    /// transaction.
    pub fn last_sequence(&self, project_id: &str) -> Result<i64> {
        Ok(self.connection().query_row(
            "SELECT COALESCE(MAX(sequence), 0) FROM events WHERE project_id = ?1",
            [project_id],
            |row| row.get(0),
        )?)
    }

    /// Records the merge-lane outcome for an agent branch.
    pub fn set_agent_merge_status(
        &self,
        agent_id: &str,
        merge_status: &str,
        now: &str,
    ) -> Result<()> {
        self.connection().execute(
            "UPDATE agents SET merge_status = ?2, updated_at = ?3 WHERE id = ?1",
            params![agent_id, merge_status, now],
        )?;
        Ok(())
    }

    /// Updates the agent's one-line summary without touching its status.
    pub fn update_agent_summary(&self, agent_id: &str, summary: &str, now: &str) -> Result<()> {
        self.connection().execute(
            "UPDATE agents SET summary = ?2, updated_at = ?3 WHERE id = ?1",
            params![agent_id, summary, now],
        )?;
        Ok(())
    }

    /// Agents left in an active status across all projects — only a daemon
    /// that just started (and therefore owns no live turns) may sweep these.
    pub fn stale_active_agents(&self) -> Result<Vec<Agent>> {
        let mut statement = self.connection().prepare(&format!(
            "{} WHERE status IN ('starting', 'working', 'review')",
            agent_select()
        ))?;
        let rows = statement.query_map([], agent_from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn insert_project(
        &self,
        project: &Project,
        orientation_json: &str,
        now: &str,
    ) -> Result<()> {
        self.connection().execute(
			"INSERT INTO projects (id, root_path, name, git_branch, dirty, orientation_json, created_at, updated_at)
			 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
			params![project.id, project.root_path, project.name, project.git_branch, project.dirty, orientation_json, now],
		)?;
        Ok(())
    }

    pub fn update_project_snapshot(
        &self,
        project_id: &str,
        git_branch: &str,
        dirty: bool,
        orientation_json: &str,
        now: &str,
    ) -> Result<()> {
        self.connection().execute(
			"UPDATE projects SET git_branch = ?2, dirty = ?3, orientation_json = ?4, updated_at = ?5 WHERE id = ?1",
			params![project_id, git_branch, dirty, orientation_json, now],
		)?;
        Ok(())
    }

    pub fn insert_agent(&self, agent: &Agent) -> Result<()> {
        self.connection().execute(
            r#"INSERT INTO agents (
				id, project_id, parent_id, label, role, task, status, spawn_mode, runtime, model,
				worktree_path, branch, coordinate_q, coordinate_r, summary, context_items,
				capsule_id, session_id, created_at, updated_at, approval_policy
			) VALUES (
				?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
				?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21
			)"#,
            params![
                agent.id,
                agent.project_id,
                agent.parent_id,
                agent.label,
                agent.role,
                agent.task,
                agent.status.as_str(),
                agent.spawn_mode.as_str(),
                agent.runtime.as_str(),
                agent.model,
                agent.worktree_path,
                agent.branch,
                agent.coordinate.q,
                agent.coordinate.r,
                agent.summary,
                agent.context_items,
                agent.capsule_id,
                agent.session_id,
                agent.created_at,
                agent.updated_at,
                agent.approval_policy.as_str(),
            ],
        )?;
        Ok(())
    }

    /// Applies `from -> to` only when the agent's current status is in `from`;
    /// otherwise reports the current status without writing anything.
    pub fn transition_agent(
        &self,
        agent_id: &str,
        from: &[AgentStatus],
        to: AgentStatus,
        summary: &str,
        now: &str,
    ) -> Result<Transition> {
        let placeholders = (0..from.len())
            .map(|index| format!("?{}", index + 5))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "UPDATE agents SET status = ?2, summary = ?3, updated_at = ?4 WHERE id = ?1 AND status IN ({placeholders})"
        );
        let mut values: Vec<&dyn rusqlite::ToSql> =
            vec![&agent_id, &to as &dyn rusqlite::ToSql, &summary, &now];
        let from_text = from
            .iter()
            .map(|status| status.as_str())
            .collect::<Vec<_>>();
        for status in &from_text {
            values.push(status);
        }
        let changed = self
            .connection()
            .execute(&sql, rusqlite::params_from_iter(values))?;
        if changed > 0 {
            return Ok(Transition::Applied);
        }
        let current = self.agent(agent_id)?.status;
        Ok(Transition::Rejected { current })
    }

    pub fn update_agent_task(&self, agent_id: &str, task: &str, now: &str) -> Result<()> {
        self.connection().execute(
            "UPDATE agents SET task = ?2, updated_at = ?3 WHERE id = ?1",
            params![agent_id, task, now],
        )?;
        Ok(())
    }

    pub fn set_agent_session(&self, agent_id: &str, session_id: &str, now: &str) -> Result<()> {
        self.connection().execute(
            "UPDATE agents SET session_id = ?2, updated_at = ?3 WHERE id = ?1",
            params![agent_id, session_id, now],
        )?;
        Ok(())
    }

    pub fn insert_claim(&self, project_id: &str, claim: &Claim, created_at: &str) -> Result<()> {
        self.connection().execute(
            "INSERT INTO claims (id, project_id, agent_id, pattern, kind, expires_at, created_at)
			 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                claim.id,
                project_id,
                claim.agent_id,
                claim.pattern,
                claim.kind,
                claim.expires_at,
                created_at
            ],
        )?;
        Ok(())
    }

    /// Releases every live claim held by the agent (used on terminal
    /// transitions so leases never outlive the work).
    pub fn release_agent_claims(&self, agent_id: &str, now: &str) -> Result<usize> {
        Ok(self.connection().execute(
            "UPDATE claims SET released_at = ?2 WHERE agent_id = ?1 AND released_at IS NULL",
            params![agent_id, now],
        )?)
    }

    /// Releases one live claim pattern held by the agent.
    pub fn release_agent_claim_pattern(
        &self,
        agent_id: &str,
        pattern: &str,
        now: &str,
    ) -> Result<usize> {
        Ok(self.connection().execute(
            "UPDATE claims SET released_at = ?3 WHERE agent_id = ?1 AND pattern = ?2 AND released_at IS NULL",
            params![agent_id, pattern, now],
        )?)
    }

    /// Re-leases the agent's live claims at a new expiry (called when a turn
    /// starts so active work never loses its claims mid-flight).
    pub fn renew_agent_claims(&self, agent_id: &str, expires_at: &str) -> Result<usize> {
        Ok(self.connection().execute(
            "UPDATE claims SET expires_at = ?2 WHERE agent_id = ?1 AND released_at IS NULL",
            params![agent_id, expires_at],
        )?)
    }

    /// Stores the outcome of a background capsule distillation.
    pub fn set_capsule_distilled(
        &self,
        capsule_id: &str,
        distilled_json: Option<&str>,
        status: &str,
        error: Option<&str>,
    ) -> Result<()> {
        self.connection().execute(
            "UPDATE capsules SET distilled_json = ?2, distill_status = ?3, distill_error = ?4 WHERE id = ?1",
            params![capsule_id, distilled_json, status, error],
        )?;
        Ok(())
    }

    pub fn insert_capsule<T: Serialize>(
        &self,
        capsule_id: &str,
        project_id: &str,
        parent_agent_id: &str,
        capsule: &T,
        created_at: &str,
    ) -> Result<()> {
        self.connection().execute(
			"INSERT INTO capsules (id, project_id, parent_agent_id, body_json, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
			params![capsule_id, project_id, parent_agent_id, serde_json::to_string(capsule)?, created_at],
		)?;
        Ok(())
    }

    pub fn insert_message(&self, project_id: &str, message: &Message) -> Result<()> {
        self.connection().execute(
			"INSERT INTO messages (id, project_id, agent_id, role, body, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
			params![message.id, project_id, message.agent_id, message.role, message.body, message.created_at],
		)?;
        Ok(())
    }

    pub fn record_event<T: Serialize>(
        &self,
        project_id: &str,
        kind: &str,
        payload: &T,
        now: &str,
    ) -> Result<i64> {
        self.connection().execute(
			"INSERT INTO events (project_id, kind, payload_json, created_at) VALUES (?1, ?2, ?3, ?4)",
			params![project_id, kind, serde_json::to_string(payload)?, now],
		)?;
        self.touched.borrow_mut().insert(project_id.to_string());
        Ok(self.connection().last_insert_rowid())
    }

    /// Records a `claim.conflict` event and bumps the project's durable
    /// collision counter in the same transaction.
    pub fn record_collision<T: Serialize>(
        &self,
        project_id: &str,
        payload: &T,
        now: &str,
    ) -> Result<()> {
        self.record_event(project_id, "claim.conflict", payload, now)?;
        self.connection().execute(
            "UPDATE projects SET collision_warnings = collision_warnings + 1 WHERE id = ?1",
            [project_id],
        )?;
        Ok(())
    }
}

impl rusqlite::types::ToSql for AgentStatus {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(self.as_str().into())
    }
}

fn recover_lock<T>(result: std::sync::LockResult<MutexGuard<'_, T>>) -> MutexGuard<'_, T> {
    result.unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn open_connection(database_path: &Path) -> Result<Connection> {
    let connection = Connection::open(database_path)
        .with_context(|| format!("failed to open {}", database_path.display()))?;
    connection.pragma_update(None, "journal_mode", "WAL")?;
    connection.pragma_update(None, "foreign_keys", "ON")?;
    connection.busy_timeout(std::time::Duration::from_secs(5))?;
    Ok(connection)
}

fn query_project_by_root(connection: &Connection, root_path: &str) -> Result<Option<Project>> {
    Ok(connection
        .query_row(
            "SELECT id, name, root_path, git_branch, dirty FROM projects WHERE root_path = ?1",
            [root_path],
            project_from_row,
        )
        .optional()?)
}

fn query_project(connection: &Connection, project_id: &str) -> Result<Project> {
    connection
        .query_row(
            "SELECT id, name, root_path, git_branch, dirty FROM projects WHERE id = ?1",
            [project_id],
            project_from_row,
        )
        .with_context(|| format!("project {project_id} was not found"))
}

fn query_root_agent(connection: &Connection, project_id: &str) -> Result<Option<Agent>> {
    Ok(connection
        .query_row(
            &format!(
                "{} WHERE project_id = ?1 AND spawn_mode = 'root' LIMIT 1",
                agent_select()
            ),
            [project_id],
            agent_from_row,
        )
        .optional()?)
}

fn query_agent(connection: &Connection, agent_id: &str) -> Result<Agent> {
    connection
        .query_row(
            &format!("{} WHERE id = ?1", agent_select()),
            [agent_id],
            agent_from_row,
        )
        .with_context(|| format!("agent {agent_id} was not found"))
}

fn query_agents(connection: &Connection, project_id: &str) -> Result<Vec<Agent>> {
    let mut statement = connection.prepare(&format!(
        "{} WHERE project_id = ?1 ORDER BY created_at ASC",
        agent_select()
    ))?;
    let rows = statement.query_map([project_id], agent_from_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn query_active_agent_count(connection: &Connection, project_id: &str) -> Result<usize> {
    let count: i64 = connection.query_row(
		"SELECT COUNT(*) FROM agents WHERE project_id = ?1 AND status IN ('starting', 'working', 'review')",
		[project_id],
		|row| row.get(0),
	)?;
    Ok(count as usize)
}

fn query_claims(connection: &Connection, project_id: &str) -> Result<Vec<Claim>> {
    let mut statement = connection.prepare(
        "SELECT id, agent_id, pattern, kind, expires_at FROM claims
		 WHERE project_id = ?1 AND released_at IS NULL AND expires_at > ?2 ORDER BY created_at ASC",
    )?;
    let rows = statement.query_map(params![project_id, Utc::now().to_rfc3339()], |row| {
        Ok(Claim {
            id: row.get(0)?,
            agent_id: row.get(1)?,
            pattern: row.get(2)?,
            kind: row.get(3)?,
            expires_at: row.get(4)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn project_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Project> {
    Ok(Project {
        id: row.get(0)?,
        name: row.get(1)?,
        root_path: row.get(2)?,
        git_branch: row.get(3)?,
        dirty: row.get(4)?,
    })
}

fn agent_select() -> &'static str {
    "SELECT id, project_id, parent_id, label, role, task, status, spawn_mode, runtime, model,
	 worktree_path, branch, coordinate_q, coordinate_r, summary, context_items, capsule_id,
	 session_id, created_at, updated_at, approval_policy, merge_status FROM agents"
}

fn agent_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Agent> {
    let status: String = row.get(6)?;
    let spawn_mode: String = row.get(7)?;
    let runtime: String = row.get(8)?;
    let approval_policy: String = row.get(20)?;
    Ok(Agent {
        id: row.get(0)?,
        project_id: row.get(1)?,
        parent_id: row.get(2)?,
        label: row.get(3)?,
        role: row.get(4)?,
        task: row.get(5)?,
        status: status.parse().unwrap_or(AgentStatus::Failed),
        spawn_mode: spawn_mode.parse().unwrap_or(SpawnMode::NewTask),
        runtime: RuntimeId(runtime),
        approval_policy: approval_policy.parse().unwrap_or(ApprovalPolicy::Auto),
        model: row.get(9)?,
        worktree_path: row.get(10)?,
        branch: row.get(11)?,
        coordinate: HexCoordinate {
            q: row.get(12)?,
            r: row.get(13)?,
        },
        summary: row.get(14)?,
        context_items: row.get(15)?,
        capsule_id: row.get(16)?,
        session_id: row.get(17)?,
        created_at: row.get(18)?,
        updated_at: row.get(19)?,
        merge_status: row.get(21)?,
    })
}

fn message_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Message> {
    Ok(Message {
        id: row.get(0)?,
        agent_id: row.get(1)?,
        role: row.get(2)?,
        body: row.get(3)?,
        created_at: row.get(4)?,
    })
}

#[cfg(test)]
mod tests {
    use super::{Db, Transition};
    use crate::models::{
        Agent, AgentStatus, ApprovalPolicy, HexCoordinate, Project, RuntimeId, SpawnMode,
    };
    use anyhow::anyhow;
    use chrono::Utc;
    use tempfile::TempDir;

    fn fixture() -> (TempDir, Db, String) {
        let directory = TempDir::new().unwrap();
        let db = Db::new(directory.path()).unwrap();
        let now = Utc::now().to_rfc3339();
        let project = Project {
            id: "project-1".to_string(),
            name: "Fixture".to_string(),
            root_path: "C:/fixture".to_string(),
            git_branch: "main".to_string(),
            dirty: false,
        };
        db.write_tx(|tx| {
            tx.insert_project(&project, "{}", &now)?;
            tx.insert_agent(&agent("agent-1", &project.id, AgentStatus::Working, &now))?;
            Ok(())
        })
        .unwrap();
        (directory, db, now)
    }

    fn agent(id: &str, project_id: &str, status: AgentStatus, now: &str) -> Agent {
        Agent {
            id: id.to_string(),
            project_id: project_id.to_string(),
            parent_id: None,
            label: "Origin".to_string(),
            role: "Lead agent".to_string(),
            task: "task".to_string(),
            status,
            spawn_mode: SpawnMode::Root,
            runtime: RuntimeId::codex(),
            approval_policy: ApprovalPolicy::Auto,
            model: "default".to_string(),
            worktree_path: "C:/fixture".to_string(),
            branch: None,
            coordinate: HexCoordinate { q: 0, r: 0 },
            summary: String::new(),
            context_items: 0,
            capsule_id: None,
            merge_status: None,
            session_id: None,
            created_at: now.to_string(),
            updated_at: now.to_string(),
        }
    }

    #[test]
    fn guarded_transition_applies_only_from_allowed_states() {
        let (_directory, db, now) = fixture();
        let applied = db
            .write_tx(|tx| {
                tx.transition_agent(
                    "agent-1",
                    &[AgentStatus::Working],
                    AgentStatus::Stopped,
                    "Stopped by user.",
                    &now,
                )
            })
            .unwrap();
        let rejected = db
            .write_tx(|tx| {
                tx.transition_agent(
                    "agent-1",
                    &[AgentStatus::Working],
                    AgentStatus::Complete,
                    "Done.",
                    &now,
                )
            })
            .unwrap();
        assert_eq!(
            (applied, rejected, db.agent("agent-1").unwrap().status),
            (
                Transition::Applied,
                Transition::Rejected {
                    current: AgentStatus::Stopped
                },
                AgentStatus::Stopped
            )
        );
    }

    #[test]
    fn failed_transaction_rolls_back_every_write() {
        let (_directory, db, now) = fixture();
        let result: anyhow::Result<()> = db.write_tx(|tx| {
            tx.record_event("project-1", "test.event", &serde_json::json!({}), &now)?;
            tx.transition_agent(
                "agent-1",
                &[AgentStatus::Working],
                AgentStatus::Complete,
                "Done.",
                &now,
            )?;
            Err(anyhow!("boom"))
        });
        assert!(result.is_err());
        assert_eq!(
            (
                db.last_sequence("project-1").unwrap(),
                db.agent("agent-1").unwrap().status
            ),
            (0, AgentStatus::Working)
        );
    }

    #[test]
    fn released_claims_disappear_and_collisions_are_durable() {
        let (_directory, db, now) = fixture();
        db.write_tx(|tx| {
            tx.insert_claim(
                "project-1",
                &crate::models::Claim {
                    id: "claim-1".to_string(),
                    agent_id: "agent-1".to_string(),
                    pattern: "src/**".to_string(),
                    kind: "write".to_string(),
                    expires_at: (Utc::now() + chrono::Duration::hours(1)).to_rfc3339(),
                },
                &now,
            )?;
            tx.record_collision("project-1", &serde_json::json!({}), &now)?;
            Ok(())
        })
        .unwrap();
        assert_eq!(db.claims("project-1").unwrap().len(), 1);
        db.write_tx(|tx| tx.release_agent_claims("agent-1", &now))
            .unwrap();
        assert_eq!(
            (
                db.claims("project-1").unwrap().len(),
                db.project_metrics("project-1").unwrap().collision_warnings
            ),
            (0, 1)
        );
    }
}
