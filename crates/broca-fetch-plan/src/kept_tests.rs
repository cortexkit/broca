//! A refresh while an optional provider gives no answer.

use super::*;

/// How a provider behaves in one round.
#[derive(Clone)]
enum Behaves {
    /// It answers these tools, each with its name as description, and a text about them.
    Answers(Vec<&'static str>),
    Unreadable,
    Fails(FetchError),
}

/// `files` is required and `search` optional. Both bring a tool and a text.
struct Providers {
    search: Behaves,
    search_revision: Option<&'static str>,
    /// The second optional provider, `sketch`, when the plan names it.
    extra: Behaves,
    asked: std::sync::Mutex<Vec<String>>,
}

impl Providers {
    fn with_search(search: Behaves) -> Self {
        Self {
            search,
            search_revision: None,
            extra: Behaves::Answers(vec!["draw"]),
            asked: Default::default(),
        }
    }
}

#[async_trait]
impl Fetcher for Providers {
    async fn catalog(&self, provider: &str, request: &CatalogRequest) -> Result<Value, FetchError> {
        self.asked.lock().unwrap().push(provider.to_owned());
        let names = match provider {
            "files" => vec!["read"],
            "search" => match &self.search {
                Behaves::Answers(names) => names.clone(),
                Behaves::Unreadable => return Ok(json!({"tools": "unreadable"})),
                Behaves::Fails(error) => return Err(error.clone()),
            },
            _ => match &self.extra {
                Behaves::Answers(names) => names.clone(),
                Behaves::Unreadable => return Ok(json!({"tools": "unreadable"})),
                Behaves::Fails(error) => return Err(error.clone()),
            },
        };
        let request = serde_json::to_value(request).unwrap();
        let digest =
            cortexkit_role_tool_provider::catalog::composition_digest(&request["composition"])
                .unwrap();
        let schema = json!({"type": "object", "properties": {}});
        let revision = (provider == "search")
            .then_some(self.search_revision)
            .flatten();
        let tools: Vec<Value> = names
            .iter()
            .map(|name| {
                json!({
                    "name": name, "semantics": 1, "capabilities": [], "description": revision.unwrap_or(name),
                    "schema_digest":
                        cortexkit_role_tool_provider::catalog::schema_digest(&schema).unwrap(),
                    "input_schema": schema,
                })
            })
            .collect();
        let mut answer = json!({"generation": "1", "catalog_digest": revision.map_or_else(|| format!("{provider} catalog"), str::to_owned),
            "composition_digest": digest, "tools": tools});
        if request["system_text"].is_object() {
            let text = format!(
                "{provider}: {}",
                revision.map_or_else(|| names.join(", "), str::to_owned)
            );
            answer["system_text"] = json!({
                "text": text,
                "item_digest": cortexkit_role_tool_provider::catalog::system_text_digest(&text),
                "preflight_digest": "preflight", "composition_digest": digest, "tool_names": names
            });
        }
        Ok(answer)
    }
    async fn declare(&self, _: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
        unreachable!("the plan has no step transforms")
    }
    async fn describe_compaction(&self, _: &str) -> Result<DescribeAnswer, FetchError> {
        unreachable!("the plan has no compaction item")
    }
}

/// A plan whose `search` offers `tools` under `params`, with `sketch` beside it if asked.
fn plan_with(tools: &[&str], params: Value, extra: bool) -> Plan {
    let named = |names: &[&str]| -> Vec<Value> {
        let tools = names.iter();
        tools
            .map(|name| json!({"name": name, "capabilities": []}))
            .collect()
    };
    let mut providers = vec![
        json!({"provider": "files", "tools": named(&["read"])}),
        json!({"provider": "search", "tools": named(tools)}),
    ];
    let mut items = vec![
        json!({"provider": "files", "preset": "head", "params": {}}),
        json!({"provider": "search", "preset": "head", "params": params, "optional": true}),
    ];
    if extra {
        providers.push(json!({"provider": "sketch", "tools": named(&["draw"])}));
        items.push(json!({"provider": "sketch", "params": {}, "optional": true}));
    }
    let composition = json!({"providers": providers, "step_transform_items": []});
    let plan = json!({
        "tool_items": items,
        "system_text_items": [
            {"provider": "files", "preset": "head", "params": {}},
            {"provider": "search", "preset": "head", "params": {}, "optional": true},
        ],
        "step_transform_items": [],
        "composition_digest":
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
    });
    crate::parse_plan(&plan, crate::CompactionSupport::Unsupported).unwrap()
}

fn plan() -> Plan {
    plan_with(&["web_search"], json!({}), false)
}

async fn round(
    plan: &Plan,
    earlier: &[&PlanManifest],
    providers: &Providers,
) -> Result<PlanManifest, Refusal> {
    let session = broca_protocol::BindIdentity::new("/project", "test", "kept");
    let earlier = Earlier {
        plans: earlier,
        refetch: &[],
    };
    admit_over(plan, earlier, providers, &session, ADMISSION_DEADLINE)
        .await
        .map(|admitted| admitted.manifest)
}

/// What a session has after a round in which everybody answered.
async fn healthy(plan: &Plan) -> PlanManifest {
    let answers = Providers::with_search(Behaves::Answers(vec!["web_search"]));
    round(plan, &[], &answers).await.unwrap()
}

fn names(manifest: &PlanManifest) -> Vec<&str> {
    manifest.tools.iter().map(|tool| &*tool.name).collect()
}

fn broken() -> Behaves {
    Behaves::Fails(FetchError::provider_refused(
        "store_damaged".into(),
        None,
        "The database is damaged.",
        false,
    ))
}

fn absent(manifest: &PlanManifest, provider: &str) -> bool {
    let fetch = manifest
        .fetches
        .iter()
        .find(|fetch| fetch.provider == provider);
    matches!(fetch.unwrap().outcome, FetchOutcome::Absent { .. })
}

/// A refusal because of the provider's own trouble, a lost connection and an unreadable answer say
/// nothing about its tools. The plan stays as it was, without another round of texts.
#[tokio::test(start_paused = true)]
async fn a_provider_in_trouble_keeps_its_tools_and_its_text() {
    let before = healthy(&plan()).await;
    for trouble in [
        broken(),
        Behaves::Unreadable,
        Behaves::Fails(FetchError::Lost("the connection closed".into())),
        Behaves::Fails(FetchError::provider_refused(
            "transient".into(),
            None,
            "busy",
            true,
        )),
        // The daemon expects it back, and it isn't there when the time is up.
        Behaves::Fails(FetchError::Refused {
            code: "module_warming".into(),
            detail: None,
            retryable: true,
        }),
    ] {
        let providers = Providers::with_search(trouble);
        let after = round(&plan(), &[&before], &providers).await.unwrap();
        assert_eq!(after, before);
        let asked = providers.asked.lock().unwrap();
        let of_files = asked.iter().filter(|provider| *provider == "files");
        assert_eq!(of_files.count(), 1, "no second round: {asked:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn keeping_an_answer_on_a_changed_plan_touches_no_surface() {
    let before = healthy(&plan()).await;
    let mut next = serde_json::from_str::<Value>(&plan().text).unwrap();
    next["refresh_generation_marker"] = json!(1);
    let next = crate::parse_plan(&next, crate::CompactionSupport::Unsupported).unwrap();
    let after = round(&next, &[&before], &Providers::with_search(broken()))
        .await
        .unwrap();
    assert_ne!(before.plan_identity, after.plan_identity);
    // Neither surface can apply a change at a system-only rebuild. Acceptance therefore
    // requires both surfaces to be unchanged.
    assert_eq!(
        crate::session_change::unsupported_surface(Some(&before), &after, "on_system_rebuild"),
        None,
    );
}

#[tokio::test(start_paused = true)]
async fn a_stopped_or_restarting_provider_expected_back_keeps_its_answer() {
    let before = healthy(&plan()).await;
    for (state, code) in [
        ("stopped", "target_unavailable"),
        ("restarting", "module_warming"),
    ] {
        // The route layer has recognised a readiness refusal, not a permanent removal.
        let trouble = Providers::with_search(Behaves::Fails(FetchError::Refused {
            code: code.into(),
            detail: Some(json!({"expected_back": true, "state": state})),
            retryable: true,
        }));
        let after = round(&plan(), &[&before], &trouble).await.unwrap();
        assert_eq!(after, before, "{state}");
    }
}

/// The daemon or the provider itself says that the provider, or what the plan asks of it, isn't
/// there any more.
#[tokio::test(start_paused = true)]
async fn a_provider_that_is_gone_loses_its_tools() {
    let before = healthy(&plan()).await;
    for gone in [
        FetchError::UnknownModule,
        FetchError::NotReturning {
            code: "target_unavailable".into(),
        },
        FetchError::Refused {
            code: "module_removed".into(),
            detail: None,
            retryable: false,
        },
        FetchError::provider_refused(
            "invalid_params".into(),
            Some(json!({"field": "preset"})),
            "no such preset",
            false,
        ),
    ] {
        let providers = Providers::with_search(Behaves::Fails(gone.clone()));
        let after = round(&plan(), &[&before], &providers).await.unwrap();
        assert_eq!(names(&after), ["read"], "{gone:?}");
        assert!(absent(&after, "search"), "{gone:?}");
        assert_eq!(after.system_text, "files: read", "{gone:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_provider_that_answers_without_its_tool_loses_it() {
    let before = healthy(&plan()).await;
    let providers = Providers::with_search(Behaves::Answers(vec![]));
    let after = round(&plan(), &[&before], &providers).await.unwrap();
    assert_eq!(names(&after), ["read"]);
    assert!(absent(&after, "search"));
}

/// Nothing is made up: a new session, and one whose provider never answered, go without it.
#[tokio::test(start_paused = true)]
async fn without_an_earlier_answer_the_provider_is_absent() {
    let first = round(&plan(), &[], &Providers::with_search(broken()))
        .await
        .unwrap();
    assert!(absent(&first, "search"));
    let second = round(&plan(), &[&first], &Providers::with_search(broken()))
        .await
        .unwrap();
    assert!(absent(&second, "search"));
    assert_eq!(names(&second), ["read"]);
}

/// The old answer was given for another item or other tools, such as before a person took a tool
/// away, so it must not bring them back.
#[tokio::test(start_paused = true)]
async fn an_answer_that_no_longer_fits_the_plan_is_not_kept() {
    let before = healthy(&plan()).await;
    for changed in [
        plan_with(&["web_search"], json!({"region": "eu"}), false),
        plan_with(&["web_fetch"], json!({}), false),
        plan_with(&[], json!({}), false),
    ] {
        let after = round(&changed, &[&before], &Providers::with_search(broken()))
            .await
            .unwrap();
        assert!(absent(&after, "search"), "{}", changed.text);
        assert_eq!(names(&after), ["read"], "{}", changed.text);
    }
}

/// Whether the plan can do without the provider isn't asked of the provider, so the answer that it
/// gave while the plan required it still fits.
#[tokio::test(start_paused = true)]
async fn an_answer_to_a_required_item_fits_the_optional_one() {
    let mut required: Value = serde_json::from_str(&plan().text).unwrap();
    for list in ["tool_items", "system_text_items"] {
        required[list][1]
            .as_object_mut()
            .unwrap()
            .remove("optional");
    }
    let required = crate::parse_plan(&required, crate::CompactionSupport::Unsupported).unwrap();
    let before = healthy(&required).await;
    let after = round(&plan(), &[&before], &Providers::with_search(broken()))
        .await
        .unwrap();
    assert_eq!(names(&after), names(&before));
    assert_eq!(after.system_text, before.system_text);
}

#[tokio::test(start_paused = true)]
async fn an_answer_for_a_different_provider_cannot_be_kept() {
    let before = healthy(&plan()).await;
    let mut renamed = serde_json::from_str::<Value>(&plan().text).unwrap();
    renamed["tool_items"][1]["provider"] = json!("other");
    renamed["system_text_items"][1]["provider"] = json!("other");
    renamed["composition"]["providers"][1]["provider"] = json!("other");
    renamed["composition_digest"] = json!(
        cortexkit_role_tool_provider::catalog::composition_digest(&renamed["composition"]).unwrap()
    );
    let renamed = crate::parse_plan(&renamed, crate::CompactionSupport::Unsupported).unwrap();
    let trouble = Providers {
        extra: broken(),
        ..Providers::with_search(broken())
    };
    let after = round(&renamed, &[&before], &trouble).await.unwrap();
    assert!(absent(&after, "other"));
    assert_eq!(names(&after), ["read"]);
}

#[tokio::test(start_paused = true)]
async fn a_change_to_routes_or_upfront_does_not_fit_the_old_answer() {
    let before = healthy(&plan()).await;
    for (member, value) in [
        (
            "routes",
            json!({"argument": "machine", "description": "Paired computer",
                "values": [{"value": "here", "provider": "search"}]}),
        ),
        ("upfront", json!(["web_search"])),
    ] {
        // Exercise the matching rule independently of the parser's capability gates.
        let mut next = plan();
        let mut raw = serde_json::from_str::<Value>(&next.text).unwrap();
        raw["tool_items"][1][member] = value;
        next.text = raw.to_string();
        assert!(
            Kept::find(&next, &[&before], "search").is_none(),
            "{member}"
        );
    }
}

/// A chat that a shorter trouble already cost the tool finds it in the plan that is still in force.
#[tokio::test(start_paused = true)]
async fn the_plan_in_force_helps_when_the_accepted_one_has_no_answer() {
    let in_force = healthy(&plan()).await;
    let accepted = round(&plan(), &[], &Providers::with_search(broken()))
        .await
        .unwrap();
    let after = round(
        &plan(),
        &[&accepted, &in_force],
        &Providers::with_search(broken()),
    )
    .await
    .unwrap();
    assert_eq!(after, in_force);
}

/// The accepted plan asked for something else meanwhile, so its answer doesn't fit any more. The one
/// in force does.
#[tokio::test(start_paused = true)]
async fn the_plan_in_force_helps_when_the_accepted_answer_does_not_fit() {
    let in_force = healthy(&plan()).await;
    let accepted = healthy(&plan_with(&["web_search"], json!({"region": "eu"}), false)).await;
    let after = round(
        &plan(),
        &[&accepted, &in_force],
        &Providers::with_search(broken()),
    )
    .await
    .unwrap();
    assert_eq!(after, in_force);
}

#[tokio::test(start_paused = true)]
async fn the_latest_accepted_answer_wins_when_both_plans_fit() {
    let plan = plan();
    let in_force = healthy(&plan).await;
    let revised = Providers {
        search_revision: Some("revised search"),
        ..Providers::with_search(Behaves::Answers(vec!["web_search"]))
    };
    let accepted = round(&plan, &[], &revised).await.unwrap();
    assert_ne!(accepted.tools, in_force.tools);
    assert_ne!(accepted.system_text, in_force.system_text);
    let after = round(
        &plan,
        &[&accepted, &in_force],
        &Providers::with_search(broken()),
    )
    .await
    .unwrap();
    assert_eq!(after, accepted);
}

#[tokio::test(start_paused = true)]
async fn a_refresh_that_cannot_restore_an_old_item_text_is_retryable() {
    let plan = plan();
    let mut before = serde_json::to_value(healthy(&plan).await).unwrap();
    let fetch = before["fetches"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|fetch| fetch["provider"] == "search")
        .unwrap();
    // Older manifests knew the provider answered but stored only the joined text.
    assert!(fetch.as_object_mut().unwrap().remove("text").is_some());
    let before: PlanManifest = serde_json::from_value(before).unwrap();
    assert_eq!(before.system_text, "files: read\n\nsearch: web_search");
    let refusal = round(&plan, &[&before], &Providers::with_search(broken()))
        .await
        .unwrap_err();
    assert_eq!(refusal.code(), "fetch_unavailable");
    assert_eq!(refusal.detail()["provider"], "search");
    assert_eq!(refusal.detail()["retryable"], true);
}

/// A refusal of the whole plan's composition says nothing about this provider's item.
#[tokio::test(start_paused = true)]
async fn a_refused_composition_is_no_refusal_of_the_item() {
    let before = healthy(&plan()).await;
    let refused = |field: &str| {
        let detail = Some(json!({ "field": field }));
        Behaves::Fails(FetchError::provider_refused(
            "invalid_params".into(),
            detail,
            "no",
            false,
        ))
    };
    for (field, stays) in [
        ("composition", true),
        ("composition.providers", true),
        ("composition_digest", true),
        ("catalog_store", true),
        ("params.region", false),
        ("system_text.preset", false),
    ] {
        let after = round(&plan(), &[&before], &Providers::with_search(refused(field)))
            .await
            .unwrap();
        assert_eq!(!absent(&after, "search"), stays, "{field}");
    }
}

/// Another provider's absence changes the composition, so the texts are asked for again. The kept
/// provider isn't asked again, and its tools and text stay beside the new ones.
#[tokio::test(start_paused = true)]
async fn a_kept_answer_stays_when_another_provider_goes() {
    let plan = plan_with(&["web_search"], json!({}), true);
    let before = healthy(&plan).await;
    assert_eq!(names(&before), ["read", "web_search", "draw"]);
    let providers = Providers {
        extra: Behaves::Fails(FetchError::UnknownModule),
        ..Providers::with_search(broken())
    };
    let after = round(&plan, &[&before], &providers).await.unwrap();
    assert_eq!(names(&after), ["read", "web_search"]);
    assert!(absent(&after, "sketch"));
    assert_eq!(after.system_text, before.system_text);
    assert!(!absent(&after, "search"));
    let asked = providers.asked.lock().unwrap();
    let count = |name: &str| asked.iter().filter(|provider| *provider == name).count();
    assert_eq!((count("files"), count("search")), (2, 1), "{asked:?}");
}

/// A kept tool counts like any other when two providers offer the same name.
#[tokio::test(start_paused = true)]
async fn a_kept_tool_still_collides_with_a_new_one_of_its_name() {
    let before = healthy(&plan()).await;
    let mut both = plan_with(&["web_search"], json!({}), true);
    both.composed.get_mut("sketch").unwrap()[0].name = "web_search".into();
    let providers = Providers {
        extra: Behaves::Answers(vec!["web_search"]),
        ..Providers::with_search(broken())
    };
    let refusal = round(&both, &[&before], &providers).await.unwrap_err();
    assert!(
        matches!(&refusal, Refusal::ToolNameCollision { name, .. } if name == "web_search"),
        "{refusal:?}"
    );
}

/// A provider that only writes a text, and may leave it out, keeps the text the same way. Without
/// it the beginning of every request would change, and the chat would pay for its cache again.
#[tokio::test(start_paused = true)]
async fn a_provider_of_only_a_text_keeps_it() {
    let mut text = serde_json::from_str::<Value>(&plan().text).unwrap();
    text["tool_items"].as_array_mut().unwrap().truncate(1);
    text["composition"]["providers"][1]["tools"] = json!([]);
    text["composition_digest"] =
        cortexkit_role_tool_provider::catalog::composition_digest(&text["composition"])
            .unwrap()
            .into();
    let plan = crate::parse_plan(&text, crate::CompactionSupport::Unsupported).unwrap();
    let before = round(
        &plan,
        &[],
        &Providers::with_search(Behaves::Answers(vec![])),
    )
    .await
    .unwrap();
    assert_eq!(before.system_text, "files: read\n\nsearch: ");
    let after = round(&plan, &[&before], &Providers::with_search(broken()))
        .await
        .unwrap();
    assert_eq!(after, before);
}

/// Whoever asks for one provider's fresh answer would take the old one for it. So a round that
/// names the provider is refused while it's in trouble, whether or not it ever answered, and goes
/// on without it when it's gone.
#[tokio::test(start_paused = true)]
async fn a_provider_asked_for_by_name_has_to_answer() {
    let before = healthy(&plan()).await;
    let named = ["search".to_owned()];
    let session = broca_protocol::BindIdentity::new("/project", "test", "kept");
    for plans in [&[&before][..], &[]] {
        let earlier = Earlier {
            plans,
            refetch: &named,
        };
        let trouble = Providers::with_search(broken());
        let refusal = admit_over(&plan(), earlier, &trouble, &session, ADMISSION_DEADLINE).await;
        let refusal = refusal.map(|admitted| admitted.manifest).unwrap_err();
        assert_eq!(refusal.code(), "fetch_unavailable");
        let detail = refusal.detail();
        assert_eq!(detail["provider"], "search");
        assert_eq!(detail["retryable"], true, "{detail}");
        let gone = Providers::with_search(Behaves::Fails(FetchError::UnknownModule));
        let admitted = admit_over(&plan(), earlier, &gone, &session, ADMISSION_DEADLINE).await;
        assert!(absent(&admitted.unwrap().manifest, "search"));
    }
}

#[tokio::test(start_paused = true)]
async fn refetch_after_a_lost_connection_has_explicit_retryable_detail() {
    let plan = plan();
    let before = healthy(&plan).await;
    let earlier = Earlier {
        plans: &[&before],
        refetch: &["search".into()],
    };
    let session = broca_protocol::BindIdentity::new("/project", "test", "kept");
    let lost = Providers::with_search(Behaves::Fails(FetchError::Lost("connection closed".into())));
    let refusal = admit_over(&plan, earlier, &lost, &session, ADMISSION_DEADLINE)
        .await
        .map(|admitted| admitted.manifest)
        .unwrap_err();
    assert_eq!(refusal.code(), "fetch_unavailable");
    assert_eq!(refusal.detail()["provider"], "search");
    assert_eq!(refusal.detail()["retryable"], true);
}

#[tokio::test(start_paused = true)]
async fn refetch_does_not_skip_recomposition_by_using_a_kept_answer() {
    let mut text =
        serde_json::from_str::<Value>(&plan_with(&["web_search"], json!({}), true).text).unwrap();
    text["tool_items"].as_array_mut().unwrap().remove(1);
    text["composition"]["providers"][1]["tools"] = json!([]);
    text["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &text["composition"]
    )
    .unwrap());
    let plan = crate::parse_plan(&text, crate::CompactionSupport::Unsupported).unwrap();
    let before = round(
        &plan,
        &[],
        &Providers::with_search(Behaves::Answers(Vec::new())),
    )
    .await
    .unwrap();
    let named = ["search".to_owned()];
    let earlier = Earlier {
        plans: &[&before],
        refetch: &named,
    };
    let providers = Providers {
        extra: Behaves::Fails(FetchError::UnknownModule),
        ..Providers::with_search(broken())
    };
    let session = broca_protocol::BindIdentity::new("/project", "test", "kept");
    let refusal = admit_over(&plan, earlier, &providers, &session, ADMISSION_DEADLINE)
        .await
        .map(|admitted| admitted.manifest)
        .unwrap_err();
    assert_eq!(refusal.code(), "fetch_unavailable");
    assert_eq!(refusal.detail()["provider"], "search");
    assert_eq!(refusal.detail()["retryable"], true);
    // Removing sketch changes the composition. Search supplies only text, so search is
    // asked for fresh text about the remaining tools rather than using its frozen answer.
    let asked = providers.asked.lock().unwrap();
    assert_eq!(asked.iter().filter(|name| *name == "search").count(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_required_provider_cannot_keep_its_old_answer() {
    let mut required =
        serde_json::from_str::<Value>(&plan_with(&["web_search"], json!({}), true).text).unwrap();
    for list in ["tool_items", "system_text_items"] {
        required[list][1]
            .as_object_mut()
            .unwrap()
            .remove("optional");
    }
    let plan = crate::parse_plan(&required, crate::CompactionSupport::Unsupported).unwrap();
    let before = healthy(&plan).await;
    let providers = Providers {
        extra: Behaves::Fails(FetchError::UnknownModule),
        ..Providers::with_search(broken())
    };
    let refusal = round(&plan, &[&before], &providers).await.unwrap_err();
    assert_eq!(refusal.code(), "fetch_unavailable");
    assert_eq!(refusal.detail()["provider"], "search");
    // Required providers are asked for text on the recomposed plan too, even when they
    // answered an earlier plan and refuse this one.
    let asked = providers.asked.lock().unwrap();
    assert_eq!(asked.iter().filter(|name| *name == "search").count(), 2);
}
