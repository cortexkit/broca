use super::*;
use cortexkit_role_llm_runner::tool_routes::{field, ToolRoutes};
use cortexkit_role_tool_provider::catalog::CatalogTool;

pub(super) struct ItemRoutes<'a> {
    index: usize,
    routes: &'a ToolRoutes,
}

pub(super) fn for_provider<'a>(plan: &'a Plan, provider: &str) -> Option<ItemRoutes<'a>> {
    let (index, routes) = plan.routes.get(provider)?;
    Some(ItemRoutes {
        index: *index,
        routes,
    })
}

impl ItemRoutes<'_> {
    pub(super) fn check_tools(&self, tools: &[CatalogTool]) -> Result<(), Refusal> {
        for tool in tools.iter().filter(|tool| self.routes.offered(tool)) {
            self.routes
                .check_schema(&tool.input_schema, self.index)
                .map_err(Refusal::invalid)?;
            // A property cannot be added to a non-object schema or to a non-object properties
            // member. Do not let such a catalog make the schema helper panic.
            if !tool.input_schema.is_object()
                || tool
                    .input_schema
                    .get("properties")
                    .is_some_and(|p| !p.is_object())
            {
                return Err(Refusal::invalid(field(self.index)));
            }
        }
        Ok(())
    }

    pub(super) fn augment(&self, tool: &CatalogTool, offered: &mut Tool) {
        if self.routes.offered(tool) {
            offered.input_schema = self.routes.offer(&tool.input_schema).into();
        }
    }
}

pub(super) fn freeze_marks(
    mut declarations: Option<Box<FrozenProviderDeclarations>>,
    routes: Option<ItemRoutes<'_>>,
    tools: &[CatalogTool],
) -> Option<Box<FrozenProviderDeclarations>> {
    if let Some(routes) = routes {
        let routed_tools: BTreeSet<_> = tools
            .iter()
            .filter(|tool| routes.routes.offered(tool))
            .map(|tool| tool.name.clone())
            .collect();
        if !routed_tools.is_empty() {
            declarations
                .get_or_insert_with(Default::default)
                .routed_tools = Some(routed_tools);
        }
    }
    declarations
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{
        parse_plan_supporting_routes, CacheSource, CompactionSupport, OutputRefsSupport,
    };

    struct Catalog(Value);

    #[async_trait]
    impl Fetcher for Catalog {
        async fn catalog(
            &self,
            provider: &str,
            request: &CatalogRequest,
        ) -> Result<Value, FetchError> {
            assert_eq!(provider, "aft");
            let request = serde_json::to_value(request).unwrap();
            assert!(request.get("routes").is_none(), "{request}");
            assert_eq!(
                request["params"],
                json!({"tools":["inspect", "read"],"arbitrary":[null,1]})
            );
            Ok(self.0.clone())
        }

        async fn declare(&self, _: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
            unreachable!("the fixture has no step item")
        }

        async fn describe_compaction(&self, _: &str) -> Result<DescribeAnswer, FetchError> {
            unreachable!("the fixture has no compaction item")
        }
    }

    fn input() -> (Value, Value, Value) {
        let vectors: Value = serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("tool-routes.json").unwrap(),
        )
        .unwrap();
        let composition = json!({"providers":[{"provider":"aft","tools":[
            {"name":"inspect","capabilities":[]}, {"name":"read","capabilities":[]}
        ]}]});
        let digest =
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap();
        let mut plan = vectors["plan"].clone();
        plan["tool_items"][0]["params"] = json!({"tools":["inspect", "read"],"arbitrary":[null,1]});
        plan["system_text_items"] = json!([]);
        plan["step_transform_items"] = json!([]);
        plan["composition"] = composition;
        plan["composition_digest"] = json!(digest);
        let answer = json!({"generation":"1","catalog_digest":"catalog", "composition_digest":digest,
            "tools":[vectors["unmarked"]["tool"].clone(), vectors["marked"]["tool"].clone()]});
        (vectors, plan, answer)
    }

    fn parse(plan: &Value, declared: bool) -> Result<Plan, Refusal> {
        parse_plan_supporting_routes(
            plan,
            CompactionSupport::Unsupported,
            OutputRefsSupport::Unsupported,
            declared,
            CacheSource::Admission,
        )
    }

    fn session() -> broca_protocol::BindIdentity {
        broca_protocol::BindIdentity::new("/project", "test", "session")
    }

    struct Recompose(Value);

    #[async_trait]
    impl Fetcher for Recompose {
        async fn catalog(
            &self,
            provider: &str,
            request: &CatalogRequest,
        ) -> Result<Value, FetchError> {
            if provider == "optional" {
                return Err(FetchError::UnknownModule);
            }
            let request = serde_json::to_value(request).unwrap();
            let digest =
                cortexkit_role_tool_provider::catalog::composition_digest(&request["composition"])
                    .unwrap();
            if request["composition"]["providers"]
                .as_array()
                .unwrap()
                .len()
                == 2
            {
                return Ok(self.0.clone());
            }
            Ok(
                json!({"generation":"1","catalog_digest":"catalog","composition_digest":digest,"tools":[],
                "system_text":{"text":"recomposed","item_digest":cortexkit_role_tool_provider::catalog::system_text_digest("recomposed"),"preflight_digest":"preflight","composition_digest":digest,"tool_names":[]}}),
            )
        }
        async fn declare(&self, _: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
            unreachable!()
        }
        async fn describe_compaction(&self, _: &str) -> Result<DescribeAnswer, FetchError> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn tool_routes_recomposed_tools_only_answer_cannot_take_over_the_routing_field() {
        let (_, mut plan, mut mixed_answer) = input();
        plan["tool_items"]
            .as_array_mut()
            .unwrap()
            .push(json!({"provider":"optional","params":{},"optional":true}));
        plan["tool_items"][0]["preset"] = json!("head");
        plan["system_text_items"] = json!([{"provider":"aft","params":{},"preset":"head"}]);
        plan["composition"]["providers"]
            .as_array_mut()
            .unwrap()
            .push(json!({"provider":"optional","tools":[]}));
        let digest =
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .unwrap();
        plan["composition_digest"] = json!(digest);
        mixed_answer["composition_digest"] = json!(digest);
        let valid = admit(
            &parse(&plan, true).unwrap(),
            &Recompose(mixed_answer.clone()),
            &session(),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(valid.manifest.tools.len(), 2);
        mixed_answer["tools"][1]["input_schema"]["properties"]["machine"] =
            json!({"type":"integer"});
        let refused = admit(
            &parse(&plan, true).unwrap(),
            &Recompose(mixed_answer),
            &session(),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert_eq!(refused, Refusal::invalid(field(0)));
    }

    #[tokio::test]
    async fn tool_routes_vectors_augment_only_marked_tools_and_preserve_the_provider_pin() {
        let (vectors, plan, answer) = input();
        let manifest = admit(
            &parse(&plan, true).unwrap(),
            &Catalog(answer.clone()),
            &session(),
            Duration::from_secs(1),
        )
        .await
        .unwrap()
        .manifest;
        for (tool, sample) in manifest.tools.iter().zip(["unmarked", "marked"]) {
            assert_eq!(tool.input_schema.parse(), vectors[sample]["offered_schema"]);
        }
        let FetchOutcome::Answered {
            tools,
            declarations_frozen: Some(frozen),
            ..
        } = &manifest.fetches[0].outcome
        else {
            panic!("no frozen answer")
        };
        assert_eq!(
            tools[1].input_schema.parse(),
            vectors["marked"]["tool"]["input_schema"]
        );
        assert_eq!(frozen.routed_tools, Some(BTreeSet::from(["read".into()])));
        let pin = &frozen.schema_pins.as_ref().unwrap()["read"];
        assert_eq!(
            pin.schema_digest,
            vectors["marked"]["tool"]["schema_digest"]
        );
        assert_eq!(pin.semantics, 1);

        let mut updated = plan.clone();
        updated["tool_items"][0]["routes"]["values"][0]["value"] = json!("renamed laptop");
        let updated = admit(
            &parse(&updated, true).unwrap(),
            &Catalog(answer.clone()),
            &session(),
            Duration::from_secs(1),
        )
        .await
        .unwrap()
        .manifest;
        assert_ne!(updated.plan_identity, manifest.plan_identity);
        assert_eq!(
            serde_json::to_vec(&updated.tools).unwrap(),
            serde_json::to_vec(&manifest.tools).unwrap()
        );

        let mut legacy = plan;
        legacy["tool_items"][0]
            .as_object_mut()
            .unwrap()
            .remove("routes");
        let legacy = admit(
            &parse(&legacy, false).unwrap(),
            &Catalog(answer),
            &session(),
            Duration::from_secs(1),
        )
        .await
        .unwrap()
        .manifest;
        assert_eq!(
            serde_json::to_vec(&legacy.tools).unwrap(),
            serde_json::to_vec(tools).unwrap()
        );
    }

    #[tokio::test]
    async fn tool_routes_vectors_refuse_every_bad_shape_and_optional_schema_clash() {
        let (vectors, plan, mut answer) = input();
        let expected = &vectors["shape_error"];
        let assert_refusal = |refusal: Refusal| {
            assert_eq!(refusal.code(), expected["code"]);
            assert_eq!(refusal.detail(), expected["detail"]);
        };
        assert_refusal(parse(&plan, false).unwrap_err());
        for case in vectors["refused"].as_array().unwrap() {
            let mut malformed = plan.clone();
            let routes = malformed["tool_items"][0]["routes"]
                .as_object_mut()
                .unwrap();
            if let Some(patch) = case["patch"].as_object() {
                routes.extend(patch.clone());
            }
            if let Some(remove) = case["remove"].as_str() {
                routes.remove(remove);
            }
            assert_refusal(parse(&malformed, true).unwrap_err());
        }
        let mut optional = plan;
        optional["tool_items"][0]["optional"] = json!(true);
        answer["tools"][0] = vectors["clash"]["tool"].clone();
        assert_refusal(
            admit(
                &parse(&optional, true).unwrap(),
                &Catalog(answer),
                &session(),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err(),
        );
    }
}
