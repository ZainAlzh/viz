// SPDX-License-Identifier: MIT OR Apache-2.0

use anyhow::Result;
use rusqlite::Connection;

/// Schema version 1: the milestone-1 baseline. Idempotent so databases created
/// before versioning land on v1 without changes.
const V1_BASELINE: &str = r#"
CREATE TABLE IF NOT EXISTS projects (
	id TEXT PRIMARY KEY,
	root_path TEXT NOT NULL UNIQUE,
	name TEXT NOT NULL,
	git_branch TEXT NOT NULL,
	dirty INTEGER NOT NULL,
	orientation_json TEXT NOT NULL DEFAULT '{}',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS agents (
	id TEXT PRIMARY KEY,
	project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
	parent_id TEXT REFERENCES agents(id) ON DELETE SET NULL,
	label TEXT NOT NULL,
	role TEXT NOT NULL,
	task TEXT NOT NULL,
	status TEXT NOT NULL,
	spawn_mode TEXT NOT NULL,
	runtime TEXT NOT NULL,
	model TEXT NOT NULL,
	worktree_path TEXT NOT NULL,
	branch TEXT,
	coordinate_q INTEGER NOT NULL,
	coordinate_r INTEGER NOT NULL,
	summary TEXT NOT NULL DEFAULT '',
	context_items INTEGER NOT NULL DEFAULT 0,
	capsule_id TEXT,
	session_id TEXT,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS agents_project_idx ON agents(project_id);
CREATE INDEX IF NOT EXISTS agents_parent_idx ON agents(parent_id);

CREATE TABLE IF NOT EXISTS claims (
	id TEXT PRIMARY KEY,
	project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
	agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
	pattern TEXT NOT NULL,
	kind TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS claims_project_idx ON claims(project_id);

CREATE TABLE IF NOT EXISTS capsules (
	id TEXT PRIMARY KEY,
	project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
	parent_agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
	body_json TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
	id TEXT PRIMARY KEY,
	project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
	agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
	role TEXT NOT NULL,
	body TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS messages_agent_idx ON messages(agent_id, created_at);

CREATE TABLE IF NOT EXISTS events (
	sequence INTEGER PRIMARY KEY AUTOINCREMENT,
	project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
	kind TEXT NOT NULL,
	payload_json TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS events_project_idx ON events(project_id, sequence);
"#;

/// Schema version 2: capsule distillation, per-spawn approval policy, relay
/// cursors on agents, claim releases, and a durable collision counter.
const V2_COORDINATION: &str = r#"
ALTER TABLE capsules ADD COLUMN distilled_json TEXT;
ALTER TABLE capsules ADD COLUMN distill_status TEXT NOT NULL DEFAULT 'none';
ALTER TABLE capsules ADD COLUMN distill_error TEXT;
ALTER TABLE agents ADD COLUMN approval_policy TEXT NOT NULL DEFAULT 'auto';
ALTER TABLE agents ADD COLUMN last_seen_sequence INTEGER NOT NULL DEFAULT 0;
ALTER TABLE claims ADD COLUMN released_at TEXT;
ALTER TABLE projects ADD COLUMN collision_warnings INTEGER NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS events_created_idx ON events(created_at);
"#;

/// Schema version 3: the pseudo-"ACP" runtime becomes the honest generic
/// stdio contract.
const V3_RUNTIME_RENAME: &str = r#"
UPDATE agents SET runtime = 'stdio' WHERE runtime = 'acp';
"#;

/// Schema version 4: merge-lane outcomes.
const V4_MERGE_LANE: &str = r#"
ALTER TABLE agents ADD COLUMN merge_status TEXT;
"#;

const MIGRATIONS: &[&str] = &[
    V1_BASELINE,
    V2_COORDINATION,
    V3_RUNTIME_RENAME,
    V4_MERGE_LANE,
];

/// Applies all pending migrations, one transaction per version, tracked via
/// `PRAGMA user_version`.
pub fn migrate(connection: &mut Connection) -> Result<()> {
    let current: i64 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    for (index, batch) in MIGRATIONS.iter().enumerate() {
        let target = (index + 1) as i64;
        if current >= target {
            continue;
        }
        let transaction = connection.transaction()?;
        transaction.execute_batch(batch)?;
        transaction.pragma_update(None, "user_version", target)?;
        transaction.commit()?;
    }
    Ok(())
}
