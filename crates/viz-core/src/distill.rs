// SPDX-License-Identifier: MIT OR Apache-2.0

//! Background capsule distillation. The deterministic capsule is assembled
//! synchronously at spawn; when a distiller endpoint is configured, a worker
//! thread compresses it (plus the parent's recent transcript) into a tight
//! brief via an OpenAI-compatible `/chat/completions` endpoint (such as a local
//! vLLM or llama.cpp server). Spawning never blocks on distillation: until the
//! brief lands, prompts use the deterministic capsule, and a failed
//! distillation simply keeps it.

use crate::db::Db;
use anyhow::{Context, Result, bail};
use chrono::Utc;
use serde_json::json;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread;
use std::time::Duration;

const DISTILL_QUEUE_CAPACITY: usize = 64;

const DISTILL_SYSTEM_PROMPT: &str = "You compress agent handoff capsules. From the JSON capsule \
and parent transcript excerpts, write a brief for a fresh coding agent taking over a slice of \
the work: the objective, confirmed decisions, concrete code landmarks (paths, symbols), current \
repository state, what neighboring agents are doing, and open risks. Cite only facts present in \
the input; never invent file names or decisions. Plain text, at most 250 words.";

#[derive(Clone, Debug)]
pub struct DistillerConfig {
    pub base_url: Option<String>,
    pub model: String,
    pub api_key: Option<String>,
    pub timeout_seconds: u64,
    /// Extra `chat_template_kwargs` forwarded verbatim to the endpoint, e.g.
    /// `{"thinking": false}` to keep reasoning-tuned local models from
    /// spending minutes thinking about a 250-word brief. Omitted when None,
    /// which keeps the request portable to servers that reject the field.
    pub chat_template_kwargs: Option<serde_json::Value>,
}

impl Default for DistillerConfig {
    fn default() -> Self {
        Self {
            base_url: None,
            model: "default".to_string(),
            api_key: None,
            timeout_seconds: 60,
            chat_template_kwargs: None,
        }
    }
}

impl DistillerConfig {
    pub fn enabled(&self) -> bool {
        self.base_url.is_some()
    }
}

#[derive(Clone, Debug)]
pub struct DistillJob {
    pub capsule_id: String,
    pub project_id: String,
    pub parent_agent_id: String,
}

/// Starts the distiller worker and returns its bounded job queue, or None when
/// no endpoint is configured.
pub fn start_distiller(db: Db, config: DistillerConfig) -> Option<SyncSender<DistillJob>> {
    if !config.enabled() {
        return None;
    }
    let (sender, receiver) = sync_channel::<DistillJob>(DISTILL_QUEUE_CAPACITY);
    let _ = thread::Builder::new()
        .name("viz-distiller".to_string())
        .spawn(move || {
            while let Ok(job) = receiver.recv() {
                if let Err(error) = distill_capsule(&db, &config, &job) {
                    let now = Utc::now().to_rfc3339();
                    let _ = db.write_tx(|tx| {
                        tx.set_capsule_distilled(
                            &job.capsule_id,
                            None,
                            "failed",
                            Some(&format!("{error:#}")),
                        )?;
                        tx.record_event(
                            &job.project_id,
                            "capsule.distill_failed",
                            &json!({ "capsuleId": job.capsule_id }),
                            &now,
                        )?;
                        Ok(())
                    });
                }
            }
        });
    Some(sender)
}

fn distill_capsule(db: &Db, config: &DistillerConfig, job: &DistillJob) -> Result<()> {
    let capsule = db
        .capsule_json(&job.capsule_id)?
        .context("the capsule disappeared before distillation")?;
    let transcript = db
        .recent_messages(&job.parent_agent_id, 8)?
        .into_iter()
        .map(|message| format!("[{}] {}", message.role, message.body))
        .collect::<Vec<_>>()
        .join("\n---\n");
    let user_prompt =
        format!("Capsule JSON:\n{capsule}\n\nParent transcript (most recent last):\n{transcript}");

    // One retry on transport-level failures, then fall back to deterministic.
    let mut brief = call_endpoint(config, &user_prompt);
    if brief.is_err() {
        brief = call_endpoint(config, &user_prompt);
    }
    let brief = brief?;
    if brief.trim().is_empty() {
        bail!("the distiller returned an empty brief");
    }

    let now = Utc::now().to_rfc3339();
    db.write_tx(|tx| {
        tx.set_capsule_distilled(
            &job.capsule_id,
            Some(&serde_json::to_string(&json!({ "brief": brief.trim() }))?),
            "ready",
            None,
        )?;
        tx.record_event(
            &job.project_id,
            "capsule.distilled",
            &json!({ "capsuleId": job.capsule_id }),
            &now,
        )?;
        Ok(())
    })
}

fn call_endpoint(config: &DistillerConfig, user_prompt: &str) -> Result<String> {
    let base = config
        .base_url
        .as_deref()
        .context("no distiller endpoint is configured")?;
    let url = format!("{}/chat/completions", base.trim_end_matches('/'));
    let agent = ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(config.timeout_seconds))
        .build();
    let mut request = agent.post(&url).set("content-type", "application/json");
    if let Some(key) = &config.api_key {
        request = request.set("authorization", &format!("Bearer {key}"));
    }
    let mut payload = json!({
        "model": config.model,
        "temperature": 0.2,
        "max_tokens": 600,
        "messages": [
            { "role": "system", "content": DISTILL_SYSTEM_PROMPT },
            { "role": "user", "content": user_prompt }
        ]
    });
    if let Some(kwargs) = &config.chat_template_kwargs {
        payload["chat_template_kwargs"] = kwargs.clone();
    }
    let response = request
        .send_json(payload)
        .map_err(|error| anyhow::anyhow!("the distiller endpoint failed: {error}"))?;
    let body: serde_json::Value = response
        .into_json()
        .context("the distiller endpoint returned invalid JSON")?;
    let content = body
        .pointer("/choices/0/message/content")
        .and_then(serde_json::Value::as_str)
        .context("the distiller response had no message content")?;
    Ok(content.to_string())
}

#[cfg(test)]
mod tests {
    use super::{DistillerConfig, call_endpoint};
    use std::io::{Read, Write};
    use std::net::TcpListener;

    fn stub_server(status_line: &'static str, body: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming().take(2) {
                let Ok(mut stream) = stream else { break };
                let mut buffer = [0_u8; 65536];
                let _ = stream.read(&mut buffer);
                let response = format!(
                    "{status_line}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        format!("http://{address}/v1")
    }

    #[test]
    fn successful_distillation_returns_the_brief() {
        let base = stub_server(
            "HTTP/1.1 200 OK",
            r#"{"choices":[{"message":{"role":"assistant","content":"A tight brief."}}]}"#,
        );
        let config = DistillerConfig {
            base_url: Some(base),
            model: "test".to_string(),
            api_key: None,
            timeout_seconds: 5,
            chat_template_kwargs: Some(serde_json::json!({ "thinking": false })),
        };
        assert_eq!(call_endpoint(&config, "capsule").unwrap(), "A tight brief.");
    }

    #[test]
    fn server_errors_surface_as_failures() {
        let base = stub_server("HTTP/1.1 500 Internal Server Error", r#"{"error":"boom"}"#);
        let config = DistillerConfig {
            base_url: Some(base),
            model: "test".to_string(),
            api_key: None,
            timeout_seconds: 5,
            chat_template_kwargs: None,
        };
        assert!(call_endpoint(&config, "capsule").is_err());
    }
}
