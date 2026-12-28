// SPDX-License-Identifier: MIT OR Apache-2.0

//! Executable resolution that never routes through `cmd.exe`. npm-style
//! `.cmd`/`.ps1` shims are parsed down to the underlying Node entry script
//! and launched as `node.exe <script>` directly, keeping every argument in
//! argv (no BatBadBut-class argument injection surface).

use anyhow::{Context, Result, bail};
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Clone, Debug, PartialEq)]
pub enum ResolvedRuntime {
    Direct(PathBuf),
    NodeScript { node: PathBuf, script: PathBuf },
}

impl ResolvedRuntime {
    pub fn command(&self) -> Command {
        match self {
            Self::Direct(program) => Command::new(program),
            Self::NodeScript { node, script } => {
                let mut command = Command::new(node);
                command.arg(script);
                command
            }
        }
    }
}

pub fn resolve_executable(configured: &str) -> Result<ResolvedRuntime> {
    let candidate = PathBuf::from(configured);
    if candidate.components().count() > 1 {
        if !candidate.is_file() {
            bail!(
                "the configured runtime executable does not exist: {}",
                candidate.display()
            );
        }
        return resolve_path(&candidate);
    }
    #[cfg(windows)]
    {
        if let Some(found) = where_search(configured)? {
            return resolve_path(&found);
        }
        bail!(
            "'{configured}' was not found on PATH; configure an absolute path to the runtime executable"
        );
    }
    #[cfg(not(windows))]
    Ok(ResolvedRuntime::Direct(candidate))
}

fn resolve_path(path: &Path) -> Result<ResolvedRuntime> {
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    match extension.as_str() {
        "cmd" | "bat" => parse_npm_shim(path),
        "ps1" => {
            // npm installs a .cmd next to every .ps1 shim; parse that.
            let sibling = path.with_extension("cmd");
            if sibling.is_file() {
                parse_npm_shim(&sibling)
            } else {
                bail!(
                    "cannot launch a PowerShell shim directly: {}; configure the underlying executable",
                    path.display()
                )
            }
        }
        _ => Ok(ResolvedRuntime::Direct(path.to_path_buf())),
    }
}

#[cfg(windows)]
fn where_search(name: &str) -> Result<Option<PathBuf>> {
    let Ok(output) = Command::new("where.exe").arg(name).output() else {
        return Ok(None);
    };
    if !output.status.success() {
        return Ok(None);
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let matches: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    // Prefer a native executable over shell shims.
    for line in &matches {
        if line.to_ascii_lowercase().ends_with(".exe") {
            return Ok(Some(PathBuf::from(line)));
        }
    }
    Ok(matches.first().map(PathBuf::from))
}

/// Extracts the Node entry script from an npm `.cmd` shim. The shim's launch
/// line always quotes a `%dp0%`-relative script path ending in a JS extension.
fn parse_npm_shim(shim: &Path) -> Result<ResolvedRuntime> {
    let contents = std::fs::read_to_string(shim)
        .with_context(|| format!("failed to read the launcher shim {}", shim.display()))?;
    let shim_directory = shim.parent().unwrap_or(Path::new("."));
    for segment in contents.split('"') {
        let lowered = segment.to_ascii_lowercase();
        if !(lowered.ends_with(".js") || lowered.ends_with(".cjs") || lowered.ends_with(".mjs")) {
            continue;
        }
        let relative = segment
            .replace("%dp0%", "")
            .replace("%~dp0", "")
            .trim_start_matches(['\\', '/'])
            .to_string();
        let mut script = shim_directory.to_path_buf();
        for component in relative.split(['\\', '/']).filter(|part| !part.is_empty()) {
            script.push(component);
        }
        if script.is_file() {
            let node = find_node()?;
            return Ok(ResolvedRuntime::NodeScript { node, script });
        }
    }
    bail!(
        "could not determine the entry script behind {}; configure an absolute path to the runtime executable instead",
        shim.display()
    )
}

fn find_node() -> Result<PathBuf> {
    #[cfg(windows)]
    {
        if let Ok(output) = Command::new("where.exe").arg("node").output()
            && output.status.success()
            && let Some(line) = String::from_utf8_lossy(&output.stdout)
                .lines()
                .find(|line| line.trim().to_ascii_lowercase().ends_with(".exe"))
        {
            return Ok(PathBuf::from(line.trim()));
        }
        bail!("node.exe is required to launch npm-installed runtimes and was not found on PATH");
    }
    #[cfg(not(windows))]
    Ok(PathBuf::from("node"))
}

#[cfg(test)]
mod tests {
    use super::{ResolvedRuntime, resolve_path};
    use std::fs;

    #[test]
    fn npm_cmd_shims_resolve_to_the_node_entry_script() {
        let directory = tempfile::TempDir::new().unwrap();
        let script_directory = directory
            .path()
            .join("node_modules")
            .join("fake")
            .join("bin");
        fs::create_dir_all(&script_directory).unwrap();
        let script = script_directory.join("cli.js");
        fs::write(&script, "console.log('fake');\n").unwrap();
        let shim = directory.path().join("fake.cmd");
        fs::write(
            &shim,
            "@ECHO off\r\nSETLOCAL\r\nSET \"_prog=node\"\r\nendLocal & goto #_undefined_# 2>NUL || title %COMSPEC% & \"%_prog%\"  \"%dp0%\\node_modules\\fake\\bin\\cli.js\" %*\r\n",
        )
        .unwrap();

        let resolved = resolve_path(&shim).unwrap();
        match resolved {
            ResolvedRuntime::NodeScript { script: parsed, .. } => {
                assert_eq!(parsed, script);
            }
            other => panic!("expected a node script resolution, got {other:?}"),
        }
    }
}
