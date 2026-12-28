// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::rpc::{RpcNotification, WriterRegistry};
use serde_json::json;
use std::collections::HashSet;
use std::sync::mpsc::sync_channel;
use std::thread;
use std::time::{Duration, Instant};
use viz_core::VizService;

const DEBOUNCE_WINDOW: Duration = Duration::from_millis(100);
const NOTIFY_QUEUE_CAPACITY: usize = 1_024;

/// Starts the notifier thread and wires it as the service's event listener.
/// Committed event writes surface to every connected client as a debounced
/// `relay.event` notification `{ projectId, lastSequence }`; clients react by
/// calling `relay.sync` with their own cursor, and polling stays a valid
/// fallback for clients that ignore notifications.
pub fn start_notifier(service: &VizService, writers: WriterRegistry) {
    let (sender, receiver) = sync_channel::<String>(NOTIFY_QUEUE_CAPACITY);
    let notifier_service = service.clone();
    let _ = thread::Builder::new()
        .name("viz-notifier".to_string())
        .spawn(move || {
            loop {
                let Ok(first) = receiver.recv() else {
                    return;
                };
                let mut touched = HashSet::from([first]);
                let deadline = Instant::now() + DEBOUNCE_WINDOW;
                while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
                    match receiver.recv_timeout(remaining) {
                        Ok(project_id) => {
                            touched.insert(project_id);
                        }
                        Err(_) => break,
                    }
                }
                for project_id in touched {
                    let last_sequence = notifier_service
                        .last_sequence(&project_id)
                        .unwrap_or_default();
                    writers.broadcast(&RpcNotification {
                        jsonrpc: "2.0",
                        method: "relay.event",
                        params: json!({
                            "projectId": project_id,
                            "lastSequence": last_sequence
                        }),
                    });
                }
            }
        });
    service.set_event_listener(std::sync::Arc::new(move |project_id: &str| {
        let _ = sender.try_send(project_id.to_string());
    }));
}
