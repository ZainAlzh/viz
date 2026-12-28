// SPDX-License-Identifier: MIT OR Apache-2.0

//! Cross-platform local-socket addressing, permissions, and bounded line framing.
//!
//! Uses Windows named pipes (`GenericNamespaced`) on Windows and short filesystem
//! Unix domain sockets (`GenericFilePath`, `0600`) on Linux and macOS so socket
//! paths never hit macOS's 104-byte `sun_path` limit and stay private to the owning UID.

use anyhow::{Context, Result};
use interprocess::local_socket::{GenericFilePath, GenericNamespaced, Name, ToFsName, ToNsName};
use std::io::{self, BufRead};
use std::path::Path;

/// Maximum JSON-RPC / MCP frame size accepted on a local socket or stdio line (4 MiB).
pub const MAX_RPC_LINE_BYTES: usize = 4 * 1024 * 1024;

/// Deterministic per-data-directory socket address (FNV-1a over the canonical path).
pub fn pipe_address(data_directory: &Path) -> String {
    let canonical = std::fs::canonicalize(data_directory)
        .unwrap_or_else(|_| data_directory.to_path_buf())
        .to_string_lossy()
        .to_lowercase();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in canonical.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
    }
    #[cfg(windows)]
    {
        format!("viz-{hash:016x}")
    }
    #[cfg(unix)]
    {
        // Prefer `/tmp` when available so macOS's long `$TMPDIR` (`/var/folders/...`)
        // cannot push the socket path past `sun_path`'s 104-byte cap.
        let base = if Path::new("/tmp").is_dir() {
            std::path::PathBuf::from("/tmp")
        } else {
            std::env::temp_dir()
        };
        base.join(format!("viz-{hash:016x}.sock"))
            .to_string_lossy()
            .into_owned()
    }
}

/// Converts a serialized socket address into an `interprocess` `Name`.
pub fn to_socket_name<'a>(address: &'a str) -> Result<Name<'a>> {
    if address.contains('/') || address.contains('\\') {
        Path::new(address)
            .to_fs_name::<GenericFilePath>()
            .with_context(|| format!("invalid filesystem socket path '{address}'"))
    } else {
        address
            .to_ns_name::<GenericNamespaced>()
            .with_context(|| format!("invalid named pipe '{address}'"))
    }
}

/// Removes a stale filesystem Unix socket file before binding or after clean shutdown.
pub fn remove_socket_file(address: &str) {
    #[cfg(unix)]
    if address.contains('/') {
        let _ = std::fs::remove_file(address);
    }
    #[cfg(not(unix))]
    let _ = address;
}

/// Restricts a bound filesystem Unix socket to `0600` (owner read/write only).
pub fn secure_socket_permissions(address: &str) {
    #[cfg(unix)]
    if address.contains('/') {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(address, std::fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    let _ = address;
}

/// Reads a single `\n`-delimited line into `out` while enforcing `max_bytes`.
/// Returns `Ok(false)` on clean EOF, `Ok(true)` when a line was read, or
/// `Err(InvalidData)` if the line exceeds `max_bytes` or is not valid UTF-8.
pub fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    out: &mut String,
    max_bytes: usize,
) -> io::Result<bool> {
    out.clear();
    let mut raw = Vec::new();
    loop {
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            if raw.is_empty() {
                return Ok(false);
            }
            break;
        }
        if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if raw.len() + take > max_bytes {
                reader.consume(take);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("RPC line exceeded {max_bytes}-byte limit"),
                ));
            }
            raw.extend_from_slice(&chunk[..take]);
            reader.consume(take);
            break;
        }
        let len = chunk.len();
        if raw.len() + len > max_bytes {
            reader.consume(len);
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("RPC line exceeded {max_bytes}-byte limit"),
            ));
        }
        raw.extend_from_slice(chunk);
        reader.consume(len);
    }
    let text = String::from_utf8(raw)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "RPC line is not valid UTF-8"))?;
    *out = text;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn bounded_line_accepts_normal_and_rejects_oversized_lines() {
        let mut cursor = Cursor::new(b"hello\nworld\n".to_vec());
        let mut line = String::new();
        assert!(read_bounded_line(&mut cursor, &mut line, 16).unwrap());
        assert_eq!(line, "hello\n");
        assert!(read_bounded_line(&mut cursor, &mut line, 16).unwrap());
        assert_eq!(line, "world\n");
        assert!(!read_bounded_line(&mut cursor, &mut line, 16).unwrap());

        let mut big = Cursor::new(vec![b'a'; 64]);
        let err = read_bounded_line(&mut big, &mut line, 16).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn pipe_address_is_deterministic_and_valid_socket_name() {
        let addr = pipe_address(Path::new("/tmp/viz-test-dir"));
        assert_eq!(addr, pipe_address(Path::new("/tmp/viz-test-dir")));
        #[cfg(unix)]
        assert!(
            addr.len() < 100,
            "socket path too long for macOS sun_path: {addr}"
        );
        assert!(to_socket_name(&addr).is_ok());
    }
}
