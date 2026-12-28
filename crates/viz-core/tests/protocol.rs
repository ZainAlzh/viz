// SPDX-License-Identifier: MIT OR Apache-2.0

//! Protocol golden tests: the canonical samples must validate against the
//! schema AND round-trip through the Rust wire models byte-for-byte, so
//! drift between v1.json, the samples, and models.rs fails the build.

use serde_json::Value;
use std::path::PathBuf;
use viz_core::models::{
    ContextCapsule, GraphSnapshot, RelayEvent, SendAgentParams, SpawnAgentParams,
};

fn protocol_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../protocol")
}

fn schema() -> Value {
    let text = std::fs::read_to_string(protocol_directory().join("schema/v1.json")).unwrap();
    serde_json::from_str(&text).unwrap()
}

fn sample(name: &str) -> Value {
    let text = std::fs::read_to_string(protocol_directory().join("samples").join(name)).unwrap();
    serde_json::from_str(&text).unwrap()
}

/// Validates an instance against one named definition in the schema.
fn assert_valid(definition: &str, instance: &Value) {
    let schema = schema();
    let wrapper = serde_json::json!({
        "$defs": schema["$defs"],
        "$ref": format!("#/$defs/{definition}")
    });
    let validator = jsonschema::validator_for(&wrapper).unwrap();
    let errors: Vec<String> = validator
        .iter_errors(instance)
        .map(|error| format!("{} at {}", error, error.instance_path))
        .collect();
    assert!(
        errors.is_empty(),
        "sample does not match #/$defs/{definition}:\n{}",
        errors.join("\n")
    );
}

/// Deserializes into the Rust model and re-serializes; the result must be
/// identical to the sample.
fn assert_round_trip<T: serde::de::DeserializeOwned + serde::Serialize>(instance: &Value) {
    let model: T = serde_json::from_value(instance.clone()).unwrap();
    let round_tripped = serde_json::to_value(&model).unwrap();
    assert_eq!(&round_tripped, instance);
}

#[test]
fn schema_declares_every_daemon_method() {
    let schema = schema();
    let methods = schema["x-viz-methods"].as_object().unwrap();
    for method in [
        "health",
        "project.open",
        "graph.get",
        "agent.spawn",
        "agent.send",
        "agent.stop",
        "capsule.preview",
        "capsule.get",
        "relay.sync",
        "claim.list",
        "merge.list",
        "merge.accept",
        "merge.discard",
        "mcp.status",
        "mcp.claim",
        "mcp.post",
        "daemon.shutdown",
    ] {
        assert!(methods.contains_key(method), "schema is missing {method}");
    }
    assert!(
        schema["x-viz-notifications"]
            .as_object()
            .unwrap()
            .contains_key("relay.event")
    );
}

#[test]
fn graph_snapshot_sample_is_valid_and_round_trips() {
    let instance = sample("graph-snapshot.json");
    assert_valid("graphSnapshot", &instance);
    assert_round_trip::<GraphSnapshot>(&instance);
}

#[test]
fn context_capsule_sample_is_valid_and_round_trips() {
    let instance = sample("context-capsule.json");
    assert_valid("contextCapsule", &instance);
    assert_round_trip::<ContextCapsule>(&instance);
}

#[test]
fn relay_event_sample_is_valid_and_round_trips() {
    let instance = sample("relay-event.json");
    assert_valid("relayEvent", &instance);
    assert_round_trip::<RelayEvent>(&instance);
}

#[test]
fn request_params_samples_are_valid_and_round_trip() {
    let spawn = sample("spawn-agent-params.json");
    assert_valid("spawnAgentParams", &spawn);
    assert_round_trip::<SpawnAgentParams>(&spawn);

    let send = sample("send-agent-params.json");
    assert_valid("sendAgentParams", &send);
    assert_round_trip::<SendAgentParams>(&send);
}
