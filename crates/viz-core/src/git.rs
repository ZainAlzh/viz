// SPDX-License-Identifier: MIT OR Apache-2.0

use anyhow::{Context, Result, bail};
use serde::Serialize;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepositoryOrientation {
    pub branch: String,
    pub head: String,
    pub dirty: bool,
    pub status: Vec<String>,
    pub tracked_file_count: usize,
    pub top_level_entries: Vec<String>,
    pub instruction_files: Vec<String>,
    pub manifests: Vec<String>,
    pub readme_excerpt: String,
}

#[derive(Clone, Debug)]
pub struct WorktreeResult {
    pub path: PathBuf,
    pub branch: String,
    pub snapshot_commit: String,
}

pub fn inspect_repository(root: &Path) -> Result<RepositoryOrientation> {
    let branch =
        git_optional(root, &["branch", "--show-current"]).unwrap_or_else(|| "detached".to_string());
    let head =
        git_optional(root, &["rev-parse", "HEAD"]).unwrap_or_else(|| "unversioned".to_string());
    let status_text =
        git_optional(root, &["status", "--short", "--untracked-files=all"]).unwrap_or_default();
    let status = status_text
        .lines()
        .take(200)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let tracked_file_count = git_optional(root, &["ls-files"])
        .map(|files| files.lines().count())
        .unwrap_or(0);

    let mut top_level_entries = fs::read_dir(root)
        .with_context(|| format!("failed to read project root {}", root.display()))?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| !matches!(name.as_str(), ".git" | ".viz" | "node_modules" | "target"))
        .collect::<Vec<_>>();
    top_level_entries.sort();
    top_level_entries.truncate(80);

    let instruction_candidates = ["AGENTS.md", "CLAUDE.md", ".github/copilot-instructions.md"];
    let instruction_files = instruction_candidates
        .iter()
        .filter(|relative| root.join(relative).is_file())
        .map(|relative| (*relative).to_string())
        .collect::<Vec<_>>();
    let manifest_candidates = [
        "Cargo.toml",
        "package.json",
        "pyproject.toml",
        "go.mod",
        "pom.xml",
        "build.gradle",
        "Gemfile",
        "composer.json",
    ];
    let manifests = manifest_candidates
        .iter()
        .filter(|relative| root.join(relative).is_file())
        .map(|relative| (*relative).to_string())
        .collect::<Vec<_>>();
    let readme_excerpt = ["README.md", "README", "readme.md"]
        .iter()
        .find_map(|relative| fs::read_to_string(root.join(relative)).ok())
        .map(|contents| contents.chars().take(4_000).collect())
        .unwrap_or_default();

    Ok(RepositoryOrientation {
        branch,
        head,
        dirty: !status.is_empty(),
        status,
        tracked_file_count,
        top_level_entries,
        instruction_files,
        manifests,
        readme_excerpt,
    })
}

pub fn create_isolated_worktree(
    root: &Path,
    worktrees_directory: &Path,
    agent_id: &str,
) -> Result<WorktreeResult> {
    let head = git(root, &["rev-parse", "HEAD"])?;
    let status = git(root, &["status", "--short", "--untracked-files=all"])?;
    let snapshot_commit = if status.trim().is_empty() {
        head
    } else {
        create_snapshot_commit(root, worktrees_directory, agent_id, &head)?
    };

    let short_id = &agent_id[..agent_id.len().min(8)];
    let branch = format!("viz/agent/{short_id}");
    let worktree_path = worktrees_directory.join(agent_id);
    fs::create_dir_all(worktrees_directory).with_context(|| {
        format!(
            "failed to create worktree directory {}",
            worktrees_directory.display()
        )
    })?;
    if worktree_path.exists() {
        bail!("worktree path already exists: {}", worktree_path.display());
    }
    let path_text = worktree_path.to_string_lossy().into_owned();
    git(
        root,
        &[
            "worktree",
            "add",
            "-b",
            &branch,
            &path_text,
            &snapshot_commit,
        ],
    )?;
    Ok(WorktreeResult {
        path: worktree_path,
        branch,
        snapshot_commit,
    })
}

/// Commits in `branch` that `base` lacks (ahead) and commits in `base` that
/// `branch` lacks (behind).
pub fn ahead_behind(root: &Path, base: &str, branch: &str) -> Result<(i64, i64)> {
    let counts = git(
        root,
        &[
            "rev-list",
            "--left-right",
            "--count",
            &format!("{base}...{branch}"),
        ],
    )?;
    let mut parts = counts.split_whitespace();
    let behind: i64 = parts.next().unwrap_or("0").parse().unwrap_or(0);
    let ahead: i64 = parts.next().unwrap_or("0").parse().unwrap_or(0);
    Ok((ahead, behind))
}

/// Files that differ between the merge base and the branch tip.
pub fn changed_files_between(root: &Path, base: &str, branch: &str) -> Vec<String> {
    git(
        root,
        &["diff", "--name-only", &format!("{base}...{branch}")],
    )
    .map(|output| {
        output
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .take(200)
            .map(str::to_string)
            .collect()
    })
    .unwrap_or_default()
}

/// Whether the checkout has uncommitted changes.
pub fn is_dirty(root: &Path) -> Result<bool> {
    Ok(!git(root, &["status", "--short", "--untracked-files=all"])?
        .trim()
        .is_empty())
}

/// Merges `branch` into the current checkout with a merge commit. On
/// conflict the merge is aborted and the conflicting files are returned as
/// the error.
pub fn merge_branch(root: &Path, branch: &str, message: &str) -> Result<()> {
    let Err(merge_error) = git(root, &["merge", "--no-ff", branch, "-m", message]) else {
        return Ok(());
    };
    let conflicts = git(root, &["diff", "--name-only", "--diff-filter=U"])
        .unwrap_or_default()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .take(50)
        .map(str::to_string)
        .collect::<Vec<_>>();
    let _ = git(root, &["merge", "--abort"]);
    if conflicts.is_empty() {
        return Err(merge_error);
    }
    bail!(
        "the merge conflicts with the project branch in: {}",
        conflicts.join(", ")
    )
}

/// Drops worktree bookkeeping for checkouts whose directories are gone.
pub fn prune_worktrees(root: &Path) {
    let _ = git(root, &["worktree", "prune"]);
}

/// Best-effort removal of an agent worktree and its branch. Used to clean up
/// after a failed spawn transaction and by merge-lane accept/discard.
pub fn remove_worktree(root: &Path, worktree_path: &Path, branch: Option<&str>) {
    let path_text = worktree_path.to_string_lossy().into_owned();
    if git(root, &["worktree", "remove", "--force", &path_text]).is_err() {
        let _ = fs::remove_dir_all(worktree_path);
        let _ = git(root, &["worktree", "prune"]);
    }
    if let Some(branch) = branch {
        let _ = git(root, &["branch", "-D", branch]);
    }
}

fn create_snapshot_commit(
    root: &Path,
    data_directory: &Path,
    agent_id: &str,
    head: &str,
) -> Result<String> {
    let snapshots = data_directory.join("snapshots");
    fs::create_dir_all(&snapshots)?;
    let index = snapshots.join(format!("{agent_id}.index"));
    if index.exists() {
        fs::remove_file(&index)?;
    }
    let index_text = index.to_string_lossy().into_owned();
    git_with_index(root, &index_text, &["read-tree", "HEAD"])?;
    git_with_index(root, &index_text, &["add", "-A"])?;
    let tree = git_with_index(root, &index_text, &["write-tree"])?;
    let message = format!(
        "Viz working snapshot for agent {}",
        &agent_id[..agent_id.len().min(8)]
    );
    let commit = git(root, &["commit-tree", &tree, "-p", head, "-m", &message])?;
    let _ = fs::remove_file(index);
    Ok(commit)
}

pub fn changed_files(worktree: &Path) -> Vec<String> {
    git_optional(worktree, &["status", "--short", "--untracked-files=all"])
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.get(3..))
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .take(200)
        .map(str::to_owned)
        .collect()
}

fn git_optional(root: &Path, arguments: &[&str]) -> Option<String> {
    git(root, arguments).ok()
}

fn git(root: &Path, arguments: &[&str]) -> Result<String> {
    let output = Command::new("git")
        .args(arguments)
        .current_dir(root)
        .output()
        .with_context(|| format!("failed to execute git {}", arguments.join(" ")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        bail!("git {} failed: {stderr}", arguments.join(" "));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn git_with_index(root: &Path, index: &str, arguments: &[&str]) -> Result<String> {
    let output = Command::new("git")
        .args(arguments)
        .current_dir(root)
        .env("GIT_INDEX_FILE", index)
        .output()
        .with_context(|| format!("failed to execute git {}", arguments.join(" ")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        bail!(
            "git {} failed while building the private snapshot: {stderr}",
            arguments.join(" ")
        );
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}
