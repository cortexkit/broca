use std::sync::Arc;

use serde_json::{json, Value};
use subc_protocol::{Frame, FrameType};
use tokio::sync::mpsc;

use super::{answer, control_flags, next_request, push, recorded, PendingMap};
use crate::{CatalogEntry, SubcConnection, SubcToolPlane};

const RUNNING: &str =
    include_str!("../../tests/fixtures/catalog-state-v1/catalog-list.running.reply.json");
const ACCEPTING: &str =
    include_str!("../../tests/fixtures/catalog-state-v1/catalog-list.accepting.reply.json");
const WARMING: &str =
    include_str!("../../tests/fixtures/catalog-state-v1/catalog-list.warming.reply.json");
const REPLACED: &str =
    include_str!("../../tests/fixtures/catalog-state-v1/catalog-list.replaced.reply.json");

async fn reply(write_rx: &mut mpsc::Receiver<Frame>, pending: &PendingMap, body: Vec<u8>) {
    let (request, op) = next_request(write_rx).await;
    assert_eq!(op, "catalog.list");
    answer(
        pending,
        &request,
        FrameType::Response,
        control_flags(),
        body,
    );
}

async fn read(
    conn: &SubcConnection,
    write_rx: &mut mpsc::Receiver<Frame>,
    pending: &PendingMap,
    body: Value,
) -> Arc<Vec<CatalogEntry>> {
    let (listed, ()) = tokio::join!(
        conn.catalog_list(),
        reply(write_rx, pending, serde_json::to_vec(&body).unwrap())
    );
    listed.unwrap()
}

fn sample(body: &str) -> Value {
    serde_json::from_str(body).unwrap()
}

fn verified_running() -> Value {
    // The upstream sample is not nonce-verified or first-party; exercise positive marks too.
    let mut body = sample(RUNNING);
    let entry = &mut body["modules"][0];
    entry["nonce_verified"] = json!(true);
    entry["first_party"] = json!(true);
    entry["origin"] = json!("release");
    entry["effective_declarations_digest"] = entry["approved_declarations_digest"].clone();
    body
}

#[tokio::test]
async fn catalog_restart_keeps_the_same_matched_tools_and_declaration_digests() {
    let (conn, mut write_rx, pending) = super::route_open_test_connection();
    let conn = Arc::new(conn);
    let plane = SubcToolPlane::new(Arc::clone(&conn), "sample-reader");
    conn.follow_catalog();
    let (watch, op) = next_request(&mut write_rx).await;
    assert_eq!(op, "catalog.watch");

    let mut before = None;
    for (generation, body) in [(2, RUNNING), (3, ACCEPTING), (4, WARMING), (5, REPLACED)] {
        push(&pending, &watch, generation);
        recorded(&conn, generation).await;
        let (tools, ()) = tokio::join!(
            plane.tools_from_catalog(),
            reply(&mut write_rx, &pending, body.as_bytes().to_vec())
        );
        let tools = tools.unwrap_or_else(|error| {
            panic!("lost tools at catalog generation {generation}: {error}")
        });
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].name, "read");
        let listed = conn.catalog_list().await.unwrap();
        let sample = &listed[0];
        assert_eq!(sample.ready, generation == 2 || generation == 5);
        assert_eq!(
            sample.module_version.as_deref(),
            Some(if generation == 5 { "0.1.1" } else { "0.1.0" })
        );
        let surface = (
            tools,
            sample.requested_declarations_digest.clone(),
            sample.approved_declarations_digest.clone(),
        );
        if let Some(before) = &before {
            assert_eq!(
                before, &surface,
                "tool declarations changed at generation {generation}"
            );
        } else {
            assert!(surface.1.is_some() && surface.2.is_some());
            before = Some(surface);
        }
        assert!(
            write_rx.try_recv().is_err(),
            "reading the held declaration sent another request"
        );
    }
}

#[tokio::test]
async fn catalog_restart_keeps_marks_and_running_declarations_until_replacement() {
    let (conn, mut write_rx, pending) = super::route_open_test_connection();
    let before = read(&conn, &mut write_rx, &pending, verified_running()).await;
    let before = &before[0];
    for (generation, state) in [(3, "restarting"), (4, "starting")] {
        let mut body = sample(ACCEPTING);
        body["generation"] = json!(generation);
        let entry = &mut body["modules"][0];
        entry["state"] = json!(state);
        // The configured manifest can change before the replacement registers.
        entry["roles"] = json!([]);
        entry["capabilities"] = json!({"provides": []});
        let listed = read(&conn, &mut write_rx, &pending, body).await;
        let [during] = listed.as_slice() else {
            panic!("{state} module is not present: {listed:?}");
        };
        assert_eq!(serde_json::to_value(during).unwrap()["state"], state);
        assert!(during.nonce_verified);
        assert_eq!(during.first_party, Some(true));
        assert_eq!(during.origin, before.origin);
        assert_eq!(during.incarnation, before.incarnation);
        assert_eq!(during.roles, before.roles);
        assert_eq!(during.capabilities, before.capabilities);
        assert_eq!(
            during.effective_declarations_digest,
            before.effective_declarations_digest
        );
    }
    let listed = read(&conn, &mut write_rx, &pending, sample(REPLACED)).await;
    assert!(!listed[0].nonce_verified);
    assert_eq!(listed[0].first_party, Some(false));
    assert_eq!(listed[0].effective_declarations_digest, None);
}

fn assert_untrusted(listed: &[CatalogEntry]) {
    let [module] = listed else {
        panic!("a restarting module must still be listed: {listed:?}");
    };
    assert_eq!(module.module_id, "sample-reader");
    assert!(!module.nonce_verified);
    assert_eq!(module.first_party, None);
    assert_eq!(module.origin, None);
    assert_eq!(module.incarnation, None);
    assert_eq!(module.approved_declarations_digest, None);
}

#[tokio::test]
async fn catalog_restart_without_a_running_observation_has_no_trust() {
    let (conn, mut write_rx, pending) = super::route_open_test_connection();
    let listed = read(&conn, &mut write_rx, &pending, sample(ACCEPTING)).await;
    assert_untrusted(&listed);
    assert!(
        !listed[0].roles.is_empty(),
        "the configured tools remain visible"
    );
}

#[tokio::test]
async fn catalog_restart_after_observed_absence_has_no_trust() {
    for gone in [
        None,
        Some("stopped"),
        Some("disabled"),
        Some("failed"),
        Some("future-state"),
    ] {
        let (conn, mut write_rx, pending) = super::route_open_test_connection();
        read(&conn, &mut write_rx, &pending, verified_running()).await;
        let mut absent = sample(ACCEPTING);
        match gone {
            Some(state) => absent["modules"][0]["state"] = json!(state),
            None => absent["modules"] = json!([]),
        }
        assert!(read(&conn, &mut write_rx, &pending, absent)
            .await
            .is_empty());
        let mut next = sample(ACCEPTING);
        next["generation"] = json!(4);
        let listed = read(&conn, &mut write_rx, &pending, next).await;
        assert_untrusted(&listed);
    }
}

#[tokio::test]
async fn catalog_restart_on_a_replacement_socket_has_no_trust() {
    let (conn, _, mut old_daemon) = SubcConnection::in_process_for_test(7, 1);
    read(
        &conn,
        &mut old_daemon.write_rx,
        &old_daemon.pending,
        verified_running(),
    )
    .await;

    let (replacement, _, mut new_daemon) = SubcConnection::in_process_for_test(7, 2);
    conn.deactivate_for_test();
    conn.replace_generation_for_test(&replacement);
    let listed = read(
        &conn,
        &mut new_daemon.write_rx,
        &new_daemon.pending,
        sample(ACCEPTING),
    )
    .await;
    assert_untrusted(&listed);
}

#[tokio::test]
async fn catalog_installation_needs_a_declaration_to_prove_absence() {
    let (conn, mut write_rx, pending) = super::route_open_test_connection();
    let capability = "test-limit-source/v1";
    for (generation, state, enabled, known_provider, complete, expected) in [
        (11, "starting", Some(true), false, Some(true), Some(false)),
        (12, "starting", Some(false), false, Some(true), Some(true)),
        (13, "starting", Some(true), true, Some(true), Some(true)),
        (14, "starting", Some(true), false, None, None),
        (15, "starting", Some(true), false, Some(false), Some(false)),
        (16, "running", Some(true), false, Some(true), Some(true)),
        (17, "restarting", None, false, Some(true), Some(false)),
        (18, "stopped", Some(true), false, Some(true), Some(true)),
        (19, "failed", Some(true), false, Some(true), Some(true)),
        (20, "disabled", Some(false), false, Some(true), Some(true)),
    ] {
        let mut list = verified_running();
        list["generation"] = json!(generation);
        if let Some(flag) = complete {
            list["catalog_complete"] = json!(flag);
        } else {
            list.as_object_mut().unwrap().remove("catalog_complete");
        }
        let entries = list["modules"].as_array_mut().unwrap();
        let mut other = entries[0].clone();
        other["module_id"] = json!("known-provider");
        other["capabilities"]["provides"] = json!([capability]);
        if let Some(enabled) = enabled {
            entries[0]["configured_enabled"] = json!(enabled);
        }
        entries[0]["state"] = json!(state);
        entries[0]["ready"] = json!(state == "running");
        entries[0].as_object_mut().unwrap().remove("capabilities");
        if known_provider {
            entries.push(other);
        }
        let (observed, ()) = tokio::join!(
            conn.catalog_installation(capability),
            reply(&mut write_rx, &pending, serde_json::to_vec(&list).unwrap())
        );
        let (_, installed, received) = observed.unwrap();
        assert_eq!(
            (installed, received),
            (known_provider, expected),
            "generation {generation}"
        );
    }
}

#[tokio::test]
async fn catalog_installation_uses_current_rows_and_their_own_completeness() {
    let (conn, mut write_rx, pending) = super::route_open_test_connection();
    let capability = "test-limit-source/v1";
    let mut list = verified_running();
    for (generation, state, enabled, declares, complete, expected) in [
        (11, "running", true, false, Some(true), false),
        (12, "restarting", true, true, Some(false), true),
        (13, "stopped", true, true, None, true),
        (14, "stopped", false, true, Some(true), false),
    ] {
        list["generation"] = json!(generation);
        list["modules"][0]["state"] = json!(state);
        list["modules"][0]["configured_enabled"] = json!(enabled);
        list["modules"][0]["capabilities"]["provides"] = if declares {
            json!([capability])
        } else {
            json!([])
        };
        if let Some(complete) = complete {
            list["catalog_complete"] = json!(complete);
        } else {
            list.as_object_mut().unwrap().remove("catalog_complete");
        }
        let (observed, ()) = tokio::join!(
            conn.catalog_installation(capability),
            reply(&mut write_rx, &pending, serde_json::to_vec(&list).unwrap())
        );
        let (entries, installed, received) = observed.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!((installed, received), (expected, complete));
    }
    list["generation"] = json!(13);
    let (late, ()) = tokio::join!(
        conn.catalog_installation(capability),
        reply(&mut write_rx, &pending, serde_json::to_vec(&list).unwrap())
    );
    assert!(late.is_err());
    list["generation"] = json!(15);
    list["op"] = json!("catalog.not_list");
    let (wrong, ()) = tokio::join!(
        conn.catalog_installation(capability),
        reply(&mut write_rx, &pending, serde_json::to_vec(&list).unwrap())
    );
    assert!(wrong.is_err());
}

#[tokio::test]
async fn catalog_restart_after_a_newer_roster_read_cannot_use_the_old_watch_snapshot() {
    let (conn, mut write_rx, pending) = super::route_open_test_connection();
    let conn = Arc::new(conn);
    conn.follow_catalog();
    let (watch, op) = next_request(&mut write_rx).await;
    assert_eq!(op, "catalog.watch");
    push(&pending, &watch, 2);
    recorded(&conn, 2).await;
    let running = read(&conn, &mut write_rx, &pending, verified_running()).await;
    assert!(running[0].nonce_verified);

    // Let an uncached roster read see the stop before the watch pushes its generation.
    let mut stopped = sample(ACCEPTING);
    stopped["modules"][0]["state"] = json!("stopped");
    let (roster, ()) = tokio::join!(
        conn.catalog_roster(),
        reply(
            &mut write_rx,
            &pending,
            serde_json::to_vec(&stopped).unwrap()
        )
    );
    assert_eq!(
        roster.unwrap()[0].state,
        Some(subc_control::CatalogState::Stopped)
    );

    let mut starting = sample(WARMING);
    starting["modules"][0]["state"] = json!("starting");
    let listed = read(&conn, &mut write_rx, &pending, starting).await;
    assert_untrusted(&listed);
}
