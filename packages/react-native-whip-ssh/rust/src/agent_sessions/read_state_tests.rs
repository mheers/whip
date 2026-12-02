//! A transcript must keep its durable-log watermark across release and re-bind.
//!
//! `OpenCodeV2ReadState` is what makes each poll incremental. It is derived from
//! `v2_history` and travels in the transcript checkpoint, so a re-bound
//! transcript resumes with `log?follow=false&after=<seq>` and fetches no
//! `/message` pages. A lost watermark demotes every later poll to a full
//! snapshot read, which is the traffic this guards against.

use super::tests::persisted_test_manager;
use super::*;
use crate::agent_transcript::OpenCodeV2ReadState;
use serde_json::json;

const SESSION_ID: &str = "ses_read";

fn snapshot(messages: Vec<serde_json::Value>) -> OpenCodeV2Snapshot {
    OpenCodeV2Snapshot {
        info: json!({ "id": SESSION_ID }),
        messages,
    }
}

fn user(id: &str, text: &str) -> serde_json::Value {
    json!({ "id": id, "type": "user", "text": text })
}

fn assistant(id: &str, text: &str) -> serde_json::Value {
    json!({ "id": id, "type": "assistant", "content": [{ "type": "text", "text": text }] })
}

fn transcript() -> Vec<serde_json::Value> {
    vec![
        user("msg_user", "hello"),
        assistant("msg_assistant", "world"),
    ]
}

/// The durable log frame OpenCode emits for a captured watermark.
fn marker(sequence: u64) -> String {
    frame(json!({ "type": "log.synced", "aggregateID": SESSION_ID, "seq": sequence }))
}

/// One durable session event, including the envelope the adapter validates.
fn event(sequence: u64, kind: &str, data: serde_json::Value) -> String {
    let mut data = data;
    data["sessionID"] = SESSION_ID.into();
    frame(json!({
        "id": format!("evt_{sequence}"),
        "type": kind,
        "created": sequence,
        "durable": { "aggregateID": SESSION_ID, "seq": sequence, "version": 1 },
        "data": data,
    }))
}

fn frame(value: serde_json::Value) -> String {
    format!("data: {value}\n\n")
}

fn read_state(manager: &AgentSessionManager, key: &TranscriptKey) -> Option<OpenCodeV2ReadState> {
    let state = manager.inner.state.lock();
    match &state.sessions.get(key)?.core {
        AgentSessionCore::OpenCode(core) => core.v2_read_state(),
        _ => None,
    }
}

/// One real poll over a recorded transport. `log` sees the requested `after`
/// watermark; `Err` models an unreadable durable log.
fn poll(
    cached: Option<OpenCodeV2ReadState>,
    log: impl Fn(Option<u64>) -> Result<String, AgentSessionError>,
    pages: Vec<(&str, serde_json::Value)>,
) -> (Result<OpenCodeV2Sync, AgentSessionError>, Vec<String>) {
    let mut commands = Vec::new();
    let mut pages = pages
        .into_iter()
        .map(|(query, page)| (query.to_owned(), page))
        .collect::<std::collections::HashMap<_, _>>();
    let sync = futures::executor::block_on(opencode_v2::fetch(SESSION_ID, cached, |command| {
        let log_base = format!("/api/experimental/session/{SESSION_ID}/log?follow=false");
        let after = command
            .split_once("after=")
            .and_then(|(_, value)| value.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|value| (!value.is_empty()).then(|| value.parse::<u64>().ok()))
            .flatten();
        let output = if command.contains(&log_base) {
            commands.push(match after {
                Some(after) => format!("{log_base}&after={after}"),
                None => log_base.clone(),
            });
            log(after)
        } else {
            let path = shlex::split(&command)
                .and_then(|argv| argv.last().cloned())
                .unwrap_or_default();
            commands.push(path.clone());
            if path == format!("/api/session/{SESSION_ID}") {
                Ok(json!({ "data": { "id": SESSION_ID } }).to_string())
            } else if let Some(query) =
                path.strip_prefix(&format!("/api/session/{SESSION_ID}/message?"))
            {
                Ok(pages
                    .remove(query)
                    .unwrap_or_else(|| panic!("unexpected message page: {command}"))
                    .to_string())
            } else {
                panic!("unexpected command: {command}")
            }
        };
        std::future::ready(output)
    }));
    (sync, commands)
}

fn cold_page() -> serde_json::Value {
    json!({ "data": transcript(), "cursor": {} })
}

fn load_checkpoint(manager: &AgentSessionManager, key: &TranscriptKey) -> Option<Vec<u8>> {
    let database = manager.inner.database.as_ref().unwrap();
    futures::executor::block_on(database.load(key.clone().into())).unwrap()
}

fn apply(manager: &AgentSessionManager, key: &TranscriptKey, sync: OpenCodeV2Sync) {
    // Only an explicit operation runs against the (absent) test connection;
    // starting a session while connected would schedule a real retry loop.
    let epoch = {
        let mut state = manager.inner.state.lock();
        state.connected = true;
        state.sessions[key].operation_epoch
    };
    manager
        .finish_opencode_sync(key, epoch, OpenCodeSync::V2(sync))
        .unwrap();
    manager.inner.state.lock().connected = false;
}

/// Bind, read cold, release the core, and re-bind from the durable checkpoint.
fn bind_read_release_rebind(manager: &AgentSessionManager, sequence: Option<u64>) -> TranscriptKey {
    let first = manager
        .bind_opencode("terminal".into(), SESSION_ID.into())
        .unwrap();
    manager.start_restored(&first.binding_token, None).unwrap();
    apply(
        manager,
        &first.transcript_key,
        OpenCodeV2Sync::Full {
            snapshot: snapshot(transcript()),
            sequence,
        },
    );
    let key = first.transcript_key.clone();
    manager.detach_terminal(&"terminal".into()).unwrap();
    assert!(manager.state(&key).is_none(), "release must free the core");

    let second = manager
        .bind_opencode("terminal".into(), SESSION_ID.into())
        .unwrap();
    assert_eq!(second.transcript_key, key);
    assert_ne!(second.binding_token, first.binding_token);
    manager
        .start_restored(&second.binding_token, load_checkpoint(manager, &key))
        .unwrap();
    key
}

#[test]
fn rebound_transcript_resumes_from_its_log_watermark() {
    let (_directory, manager) = persisted_test_manager("read-state");
    let key = bind_read_release_rebind(&manager, Some(42));
    let cached = read_state(&manager, &key).expect("restored watermark");
    assert_eq!(cached.history.sequence, 42);

    let (sync, commands) = poll(Some(cached), |after| Ok(marker(after.unwrap())), vec![]);
    assert_eq!(
        commands[0],
        format!("/api/experimental/session/{SESSION_ID}/log?follow=false&after=42")
    );
    assert!(
        !commands.iter().any(|command| command.contains("/message")),
        "unchanged restored history must fetch no message bodies: {commands:?}"
    );
    assert!(
        matches!(sync.unwrap(), OpenCodeV2Sync::Changes { .. }),
        "an unchanged restored history is an incremental log read"
    );
}

#[test]
fn operation_restart_keeps_the_confirmed_watermark() {
    let (_directory, manager) = persisted_test_manager("read-state-restart");
    let key = bind_read_release_rebind(&manager, Some(42));
    // A status wake restarts the read operation; the transcript, its terminal
    // and its cached history stay. Only release may drop the read state.
    let previous = manager.inner.state.lock().sessions[&key].operation_epoch;
    manager.inner.state.lock().connected = true;
    let restarted = manager
        .prepare_restart(&key, "Agent activity resumed".into(), None)
        .map(|operation| operation.0);
    manager.inner.state.lock().connected = false;
    assert!(restarted.is_some_and(|current| current != previous));

    let cached = read_state(&manager, &key).expect("a restart keeps the watermark");
    let (_sync, commands) = poll(Some(cached), |after| Ok(marker(after.unwrap())), vec![]);
    assert_eq!(
        commands[0],
        format!("/api/experimental/session/{SESSION_ID}/log?follow=false&after=42")
    );
    assert!(!commands.iter().any(|command| command.contains("/message")));
}

#[test]
fn failed_log_read_preserves_the_confirmed_watermark() {
    let (_directory, manager) = persisted_test_manager("read-state-log-failure");
    let key = bind_read_release_rebind(&manager, Some(42));
    let cached = read_state(&manager, &key).expect("restored watermark");

    // A poll whose durable log cannot be read (timeout, truncated SSE, CLI
    // failure) still completes as a snapshot. That is the only durable read
    // state the phone keeps, so it must not demote the transcript to cold
    // reads for the rest of its life.
    let (sync, commands) = poll(
        Some(cached),
        |_| Err(AgentSessionError::ReadFailed("log read timed out".into())),
        vec![("limit=200&order=desc", cold_page())],
    );
    let sync = sync.unwrap();
    assert!(
        matches!(
            &sync,
            OpenCodeV2Sync::Full {
                sequence: Some(42),
                ..
            }
        ),
        "the snapshot carries the last confirmed position: {commands:?}"
    );
    apply(&manager, &key, sync);
    assert_eq!(
        read_state(&manager, &key).map(|state| state.history.sequence),
        Some(42)
    );

    // The next poll replays from that position instead of re-reading pages.
    let cached = read_state(&manager, &key).unwrap();
    let (sync, commands) = poll(Some(cached), |after| Ok(marker(after.unwrap())), vec![]);
    assert_eq!(
        commands[0],
        format!("/api/experimental/session/{SESSION_ID}/log?follow=false&after=42")
    );
    assert!(!commands.iter().any(|command| command.contains("/message")));
    let sync = sync.unwrap();
    assert!(matches!(sync, OpenCodeV2Sync::Changes { .. }));
    apply(&manager, &key, sync);

    // And a release/re-bind still resumes: the checkpoint kept the watermark.
    let cached = read_state(&manager, &key).unwrap();
    manager.detach_terminal(&"terminal".into()).unwrap();
    let reopened = manager
        .bind_opencode("terminal".into(), SESSION_ID.into())
        .unwrap();
    manager
        .start_restored(&reopened.binding_token, load_checkpoint(&manager, &key))
        .unwrap();
    assert_eq!(
        read_state(&manager, &key).map(|state| state.history.sequence),
        Some(cached.history.sequence)
    );
    let (_sync, commands) = poll(
        read_state(&manager, &key),
        |after| Ok(marker(after.unwrap())),
        vec![],
    );
    assert_eq!(
        commands[0],
        format!("/api/experimental/session/{SESSION_ID}/log?follow=false&after=42")
    );
    assert!(!commands.iter().any(|command| command.contains("/message")));
}

#[test]
fn stale_watermark_rebases_a_rollback_the_cache_cannot_apply() {
    let (_directory, manager) = persisted_test_manager("read-state-rollback");
    let key = bind_read_release_rebind(&manager, Some(42));
    let cached = read_state(&manager, &key).unwrap();

    // The rollback boundary is hidden, so the cached window cannot trim to it.
    // A stale watermark must never keep rendering the rolled-back branch.
    let (sync, commands) = poll(
        Some(cached),
        |_| {
            Ok(format!(
                "{}{}",
                event(
                    43,
                    "session.revert.committed",
                    json!({ "to": "msg_hidden" })
                ),
                marker(43)
            ))
        },
        vec![(
            "limit=200&order=desc",
            json!({ "data": [user("msg_kept", "kept")], "cursor": {} }),
        )],
    );
    let sync = sync.unwrap();
    assert!(
        matches!(
            &sync,
            OpenCodeV2Sync::Full {
                sequence: Some(43),
                ..
            }
        ),
        "a rollback outside the cached window rebases: {commands:?}"
    );
    apply(&manager, &key, sync);
    let state = manager.state(&key).unwrap();
    assert_eq!(
        state
            .messages
            .iter()
            .map(|message| message.id.as_str())
            .collect::<Vec<_>>(),
        ["msg_kept"]
    );
    assert_eq!(
        read_state(&manager, &key).map(|state| state.history.sequence),
        Some(43)
    );
}

#[test]
fn log_gap_rebases_to_a_full_snapshot() {
    let (_directory, manager) = persisted_test_manager("read-state-gap");
    let key = bind_read_release_rebind(&manager, Some(42));
    let cached = read_state(&manager, &key).unwrap();

    let (sync, commands) = poll(
        Some(cached),
        |_| {
            Ok(format!(
                "{}{}",
                event(44, "session.renamed", json!({ "title": "renamed" })),
                marker(44)
            ))
        },
        vec![(
            "limit=200&order=desc",
            json!({ "data": [user("msg_gap", "gap")], "cursor": {} }),
        )],
    );
    let sync = sync.unwrap();
    assert!(
        matches!(
            &sync,
            OpenCodeV2Sync::Full {
                sequence: Some(44),
                ..
            }
        ),
        "a missing sequence rebases instead of skipping changes: {commands:?}"
    );
}

#[test]
fn corrupt_checkpoint_cold_reads_instead_of_trusting_a_watermark() {
    let (_directory, manager) = persisted_test_manager("read-state-corrupt");
    let binding = manager
        .bind_opencode("terminal".into(), SESSION_ID.into())
        .unwrap();
    manager
        .start_restored(&binding.binding_token, Some(b"not a checkpoint".to_vec()))
        .unwrap();
    assert!(read_state(&manager, &binding.transcript_key).is_none());

    let (sync, commands) = poll(
        None,
        |_| Ok(marker(7)),
        vec![("limit=200&order=desc", cold_page())],
    );
    assert_eq!(
        commands[0],
        format!("/api/experimental/session/{SESSION_ID}/log?follow=false"),
        "an absent cache captures a watermark without replaying from one"
    );
    assert!(
        commands
            .iter()
            .any(|command| command.contains("/message?limit=200")),
        "an absent cache needs one snapshot: {commands:?}"
    );
    let sync = sync.unwrap();
    assert!(matches!(&sync, OpenCodeV2Sync::Full { .. }));
    apply(&manager, &binding.transcript_key, sync);
    assert_eq!(
        read_state(&manager, &binding.transcript_key).map(|state| state.history.sequence),
        Some(7)
    );
}
