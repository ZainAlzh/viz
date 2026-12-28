// SPDX-License-Identifier: MIT OR Apache-2.0

//! A scripted stand-in for an agent runtime, used by the exec integration
//! tests. Behavior is read from `viz-fake-config.json` in the working
//! directory (the agent worktree), so parallel tests never share state:
//!
//! ```json
//! {
//!     "stderrBytes": 0,      // write this many bytes to stderr before anything else
//!     "skipStdin": false,    // when true, never read stdin (deadlock probe)
//!     "sleepMs": 0,          // stay alive this long before finishing
//!     "heartbeat": null,     // file to overwrite with a timestamp every 100ms while sleeping
//!     "output": "done",      // final stdout text
//!     "exitCode": 0
//! }
//! ```

use std::io::{Read, Write};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn main() {
    let config: serde_json::Value = std::fs::read_to_string("viz-fake-config.json")
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_else(|| serde_json::json!({}));

    if let Some(path) = config["dumpEnv"].as_str() {
        let dump = serde_json::json!({
            "VIZ_PIPE": std::env::var("VIZ_PIPE").ok(),
            "VIZ_AGENT_ID": std::env::var("VIZ_AGENT_ID").ok(),
            "VIZ_PROJECT_ID": std::env::var("VIZ_PROJECT_ID").ok(),
            "VIZ_TURN_TOKEN": std::env::var("VIZ_TURN_TOKEN").ok(),
        });
        let _ = std::fs::write(path, dump.to_string());
    }

    let stderr_bytes = config["stderrBytes"].as_u64().unwrap_or(0) as usize;
    if stderr_bytes > 0 {
        let chunk = vec![b'e'; stderr_bytes];
        let mut stderr = std::io::stderr();
        let _ = stderr.write_all(&chunk);
        let _ = stderr.flush();
    }

    if !config["skipStdin"].as_bool().unwrap_or(false) {
        let mut prompt = String::new();
        let _ = std::io::stdin().read_to_string(&mut prompt);
    }

    let sleep_ms = config["sleepMs"].as_u64().unwrap_or(0);
    if sleep_ms > 0 {
        let heartbeat = config["heartbeat"].as_str().map(str::to_string);
        let deadline = Instant::now() + Duration::from_millis(sleep_ms);
        while Instant::now() < deadline {
            if let Some(path) = &heartbeat {
                let stamp = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|duration| duration.as_millis())
                    .unwrap_or(0);
                let _ = std::fs::write(path, stamp.to_string());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    let output = config["output"].as_str().unwrap_or("fake agent done");
    println!("{output}");
    std::process::exit(config["exitCode"].as_i64().unwrap_or(0) as i32);
}
