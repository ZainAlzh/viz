// SPDX-License-Identifier: MIT OR Apache-2.0

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::Write;
use std::sync::{Arc, Mutex};

pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;
pub const DOMAIN_ERROR: i64 = -32000;
pub const CLAIM_CONFLICT: i64 = -32001;
pub const LIMIT_REACHED: i64 = -32002;

#[derive(Debug, Deserialize)]
pub struct RpcRequest {
    pub jsonrpc: String,
    pub id: Value,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Serialize)]
pub struct RpcResponse {
    pub jsonrpc: &'static str,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

#[derive(Debug, Serialize)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
}

#[derive(Debug, Serialize)]
pub struct RpcNotification {
    pub jsonrpc: &'static str,
    pub method: &'static str,
    pub params: Value,
}

pub fn ok_response(id: Value, result: Value) -> RpcResponse {
    RpcResponse {
        jsonrpc: "2.0",
        id,
        result: Some(result),
        error: None,
    }
}

pub fn error_response(id: Value, code: i64, message: String) -> RpcResponse {
    RpcResponse {
        jsonrpc: "2.0",
        id,
        result: None,
        error: Some(RpcError { code, message }),
    }
}

/// A shared, line-atomic JSON writer: each message is serialized to one
/// buffer and written+flushed under the lock, so concurrent workers and the
/// notifier can never interleave bytes on the wire.
#[derive(Clone)]
pub struct RpcWriter {
    sink: Arc<Mutex<Box<dyn Write + Send>>>,
}

impl RpcWriter {
    pub fn new(sink: Box<dyn Write + Send>) -> Self {
        Self {
            sink: Arc::new(Mutex::new(sink)),
        }
    }

    pub fn send<T: Serialize>(&self, message: &T) -> std::io::Result<()> {
        let mut line = serde_json::to_string(message).map_err(std::io::Error::other)?;
        line.push('\n');
        let mut sink = self
            .sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sink.write_all(line.as_bytes())?;
        sink.flush()
    }
}

/// Connected clients that should receive push notifications.
#[derive(Clone, Default)]
pub struct WriterRegistry {
    writers: Arc<Mutex<Vec<(u64, RpcWriter)>>>,
    next_id: Arc<Mutex<u64>>,
}

impl WriterRegistry {
    pub fn register(&self, writer: RpcWriter) -> u64 {
        let mut next = self.next_id.lock().unwrap_or_else(|p| p.into_inner());
        *next += 1;
        let id = *next;
        self.writers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((id, writer));
        id
    }

    pub fn deregister(&self, id: u64) {
        self.writers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|(writer_id, _)| *writer_id != id);
    }

    /// Sends to every registered writer, dropping writers whose pipe died.
    pub fn broadcast<T: Serialize>(&self, message: &T) {
        self.writers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|(_, writer)| writer.send(message).is_ok());
    }
}
