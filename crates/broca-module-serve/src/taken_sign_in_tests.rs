/// The rig's listing after `change`, where each sign-in has the incarnation `first`.
fn listing_after(change: impl FnOnce(&mut ScopedList)) -> ScopedList {
    let row = |id: &str, account: &str| {
        json!({"id":id, "type":"chatgpt", "categories":["llm"], "serves":[], "state":"active",
            "record_version":1, "operations":["read"], "auth_method":"chatgpt",
            "provider_ids":["openai"], "account_id":account, "incarnation":"first"})
    };
    let mut listing = serde_json::from_value(json!({
        "credentials": [row(CRED_A, A), row(CRED_B, B)],
        "grants": 1, "grant_tuples": [], "view": "fixture"
    }))
    .unwrap();
    change(&mut listing);
    listing
}

fn row_of<'a>(
    listing: &'a mut ScopedList,
    id: &str,
) -> &'a mut broca_subc::vault::ScopedCredential {
    let mut rows = listing.credentials.iter_mut();
    rows.find(|row| row.id == id).unwrap()
}

fn remove(listing: &mut ScopedList, id: &str) {
    listing.credentials.retain(|row| row.id != id);
}

fn vault_of(rig: &SignedOutRig) -> &Arc<VaultAuth> {
    rig.executor.vault.as_ref().unwrap()
}

/// A rig whose token cache follows the vault's listing, as the one in production does.
async fn taken_rig(
    label: &str,
    replies: Vec<broca_module_serve::account_routing::RoutingReply>,
) -> SignedOutRig {
    let mut rig = SignedOutRig::new(label, false, None, replies).await;
    let executor = Arc::get_mut(&mut rig.executor).unwrap();
    let vault = Arc::get_mut(executor.vault.as_mut().unwrap()).unwrap();
    vault.cache = VaultLkgCache::following(Arc::clone(&vault.listing));
    rig
}

fn cached(rig: &SignedOutRig, id: &str) -> bool {
    vault_of(rig).cache.entries.lock().unwrap().contains_key(id)
}

/// The look a run admitted on [`CRED_B`] makes before a request, after the vault's listing became
/// `after`: whether the request may go out.
async fn may_send(
    rig: &SignedOutRig,
    first: Option<ScopedList>,
    after: Option<ScopedList>,
) -> bool {
    let vault = vault_of(rig);
    if let Some(first) = first {
        vault.listing.store(first);
    }
    let mut resolution = rig
        .executor
        .decide_auth("openai", None, true, Some(AuthMethod::Chatgpt), None)
        .await
        .unwrap();
    // The run was admitted on the second account.
    resolution
        .selection
        .as_mut()
        .unwrap()
        .resolved_credential_id = Some(CRED_B.into());
    let token = vault.client.get_scoped(CRED_B, None).await.result.unwrap();
    vault.cache.insert(CRED_B.into(), token);
    let refresher = rig.executor.run_refresher(&resolution).unwrap();
    if let Some(after) = after {
        vault.listing.store(after);
    }
    let reads = rig.daemon.requests().len();
    let answer = refresher.0.refresh_expiring_secret().await;
    assert_eq!(
        rig.daemon.requests().len(),
        reads,
        "the vault is asked nothing"
    );
    match answer {
        ExpiringRefresh::Unavailable => {
            assert!(cached(rig, CRED_B));
            true
        }
        ExpiringRefresh::NeedsReauth { held_expires_at_ms } => {
            assert_eq!(held_expires_at_ms, None, "the held token isn't sent again");
            assert!(!cached(rig, CRED_B), "nor kept");
            false
        }
        ExpiringRefresh::Token(_) => panic!("nothing was renewed"),
    }
}

#[tokio::test]
async fn a_run_stops_sending_when_the_listing_shows_its_sign_in_taken_away() {
    type Change = fn(&mut ScopedList);
    let cases: [(&str, Change, bool); 10] = [
        ("removed", |list| remove(list, CRED_B), false),
        (
            "retired",
            |list| row_of(list, CRED_B).state = "retired".into(),
            false,
        ),
        (
            "another sign-in in its place",
            |list| row_of(list, CRED_B).incarnation = Some("second".into()),
            false,
        ),
        ("the same again", |_| (), true),
        (
            "renewed",
            |list| row_of(list, CRED_B).record_version = 2,
            true,
        ),
        (
            "waits for a sign-in",
            |list| row_of(list, CRED_B).state = "needs_reauth".into(),
            true,
        ),
        (
            "without the vault's name for it",
            |list| row_of(list, CRED_B).incarnation = None,
            true,
        ),
        (
            "another provider's sign-in removed",
            |list| remove(list, CRED_A),
            true,
        ),
        (
            "no visible sign-ins",
            |list| list.credentials.clear(),
            false,
        ),
        (
            "read grant removed",
            |list| row_of(list, CRED_B).operations.clear(),
            false,
        ),
    ];
    for (index, (what, change, sends)) in cases.into_iter().enumerate() {
        let rig = taken_rig(&format!("taken-look-{index}"), Vec::new()).await;
        let first = listing_after(|_| ());
        assert_eq!(
            may_send(&rig, Some(first), Some(listing_after(change))).await,
            sends,
            "{what}"
        );
    }
}

/// What a listing leaves out proves nothing when no listing of this process ever had the sign-in,
/// or when the vault gave the token after that listing.
#[tokio::test]
async fn a_sign_in_that_no_newer_listing_took_away_is_still_used() {
    let mut rig = taken_rig("taken-never-listed", Vec::new()).await;
    let executor = Arc::get_mut(&mut rig.executor).unwrap();
    Arc::get_mut(executor.vault.as_mut().unwrap())
        .unwrap()
        .listing = Arc::default();
    let without = || listing_after(|list| remove(list, CRED_B));
    assert!(may_send(&rig, Some(without()), Some(without())).await);

    let rig = taken_rig("taken-older-listing", Vec::new()).await;
    vault_of(&rig).listing.store(listing_after(|_| ()));
    assert!(may_send(&rig, Some(without()), None).await);
}

/// While the vault can't be listed, the last listing gets old and then says nothing any more.
#[tokio::test]
async fn an_old_or_unread_listing_takes_no_sign_in_away() {
    let rig = taken_rig("taken-unread", Vec::new()).await;
    let vault = vault_of(&rig);
    vault.listing.store(listing_after(|_| ()));
    let auth = rig
        .executor
        .decide_auth("openai", None, true, Some(AuthMethod::Chatgpt), None)
        .await
        .unwrap();
    let refresher = rig.executor.run_refresher(&auth).unwrap();
    rig.daemon.record.lock().unwrap().listing = Some(ListingReply::Locked);
    assert!(refresh_listing(vault).await.is_none());
    let look = || refresher.0.refresh_expiring_secret();
    assert!(matches!(look().await, ExpiringRefresh::Unavailable));

    vault
        .listing
        .store(listing_after(|list| remove(list, CRED_A)));
    tokio::time::pause();
    tokio::time::advance(broca_module_serve::account_routing::LISTING_MAX_AGE).await;
    assert!(matches!(look().await, ExpiringRefresh::Unavailable));
    tokio::time::resume();
}

/// A run on the second account whose sign-in is removed while the provider answers its first
/// request, which calls a tool: the second request would need that sign-in.
async fn run_that_loses_its_sign_in(
    label: &str,
    continuation: broca_module_serve::account_routing::RoutingReply,
) -> (SignedOutRig, StoreSession) {
    let rig = taken_rig(label, vec![continuation]).await;
    rig.status_a.store(200, Ordering::SeqCst);
    rig.routing.replay_b.store(true, Ordering::SeqCst);
    vault_of(&rig).listing.store(listing_after(|_| ()));
    let events = [
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc","call_id":"read-one","name":"read","arguments":""}}),
        json!({"type":"response.function_call_arguments.delta","output_index":0,"delta":"{}"}),
        json!({"type":"response.completed","response":{"id":"response-tool","status":"completed","usage":{"input_tokens":1,"output_tokens":1}}}),
    ];
    rig.scripted_b.lock().unwrap().push_back(
        events
            .iter()
            .map(|event| {
                let kind = event["type"].as_str().unwrap();
                format!("event: {kind}\ndata: {event}\n\n")
            })
            .collect(),
    );
    let listing = vault_of(&rig).listing.clone();
    *rig.on_request.lock().unwrap() = Some(Box::new(move || {
        listing.store(listing_after(|list| remove(list, CRED_B)));
    }));
    let (_, session) = rig.session().await;
    let (commands, task) = rig.actor(session);
    send_steps(&commands, false, "signed-out-run", 2).await;
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    let questions = rig.routing.questions();
    assert_eq!(questions.len(), 1, "{questions:#?}");
    let lost = &questions[0].1["params"]["exhausted"];
    assert_eq!(lost["credential_id"], CRED_B);
    assert_eq!(lost["limit_window"], "signed_out");
    assert!(!cached(&rig, CRED_B));
    rig.daemon.assert_healthy();
    (rig, session)
}

#[tokio::test]
async fn a_run_whose_sign_in_is_removed_goes_on_with_another_account() {
    let offer_a = answer(json!({"kind":"offer", "credential_id":CRED_A, "account":A,
        "decision_id":"decision-a", "valid_until_ms":now_ms() + 60_000}));
    let (rig, session) = run_that_loses_its_sign_in("taken-moves", offer_a).await;
    assert_eq!(*rig.sent.lock().unwrap(), [B, A]);
    assert_eq!(
        session.operations().run.as_ref().unwrap().finished,
        Some(RunFinishReason::Completed)
    );
}

#[tokio::test]
async fn a_run_whose_sign_in_is_removed_waits_for_one_without_another_account() {
    let (rig, session) = run_that_loses_its_sign_in("taken-waits", missing_sign_in_refusal()).await;
    assert_eq!(*rig.sent.lock().unwrap(), [B]);
    assert_keeps_sign_in_pause(&session);
}
