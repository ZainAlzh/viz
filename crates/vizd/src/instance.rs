// SPDX-License-Identifier: MIT OR Apache-2.0

//! Single-instance locking and atomic manifest discovery for `vizd`.
//!
//! Uses an OS-enforced exclusive lockfile (`daemon.lock`) so concurrent `vizd`
//! startups cannot race `daemon.json`, and publishes `daemon.json` via
//! write-and-rename only after the local socket is bound and accepting clients.

use anyhow::{Context, Result, bail};
use serde_json::json;
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use viz_core::ipc;

/// Deterministic per-data-directory socket address (Windows named pipe or
/// short `0600` Unix domain socket).
pub fn pipe_name(data_directory: &Path) -> String {
    ipc::pipe_address(data_directory)
}

/// Exclusive ownership guard for a data directory. Removes `daemon.json` and
/// the Unix socket file on drop before releasing `daemon.lock`.
pub struct InstanceGuard {
    _lock_file: File,
    manifest: PathBuf,
    pipe: String,
    published: bool,
}

impl InstanceGuard {
    /// Atomically publishes `daemon.json` after the local socket is bound.
    pub fn publish_manifest(&mut self) -> Result<()> {
        let payload = serde_json::to_string_pretty(&json!({
            "pipe": self.pipe,
            "pid": std::process::id(),
            "version": env!("CARGO_PKG_VERSION"),
        }))?;
        let tmp = self.manifest.with_extension("json.tmp");
        std::fs::write(&tmp, payload)?;
        std::fs::rename(&tmp, &self.manifest)?;
        self.published = true;
        Ok(())
    }
}

impl Drop for InstanceGuard {
    fn drop(&mut self) {
        if self.published {
            let _ = std::fs::remove_file(&self.manifest);
            ipc::remove_socket_file(&self.pipe);
        }
    }
}

/// Acquires the exclusive lockfile for `data_directory` without publishing
/// `daemon.json` yet. Fails immediately if another `vizd` holds the lock.
pub fn claim_lock(data_directory: &Path, pipe: &str) -> Result<InstanceGuard> {
    std::fs::create_dir_all(data_directory).with_context(|| {
        format!(
            "failed to create Viz data directory {}",
            data_directory.display()
        )
    })?;
    let lock_path = data_directory.join("daemon.lock");
    let lock_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .with_context(|| format!("failed to open lockfile {}", lock_path.display()))?;
    match lock_file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            let pid = std::fs::read_to_string(data_directory.join("daemon.json"))
                .ok()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
                .and_then(|v| v.get("pid").and_then(serde_json::Value::as_u64))
                .unwrap_or(0);
            bail!("another vizd (pid {pid}) is already serving this data directory");
        }
        Err(TryLockError::Error(error)) => {
            return Err(error).with_context(|| format!("failed to lock {}", lock_path.display()));
        }
    }
    // We hold the exclusive lock: any leftover socket file is from a crashed daemon.
    ipc::remove_socket_file(pipe);
    Ok(InstanceGuard {
        _lock_file: lock_file,
        manifest: data_directory.join("daemon.json"),
        pipe: pipe.to_string(),
        published: false,
    })
}
