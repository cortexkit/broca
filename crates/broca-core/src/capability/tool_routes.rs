use super::*;
use cortexkit_role_llm_runner::tool_routes::{ToolRoute, ToolRoutes};

pub struct RoutedCall {
    pub target: String,
    pub arguments: serde_json::Value,
    pub fact: Option<ToolRoute>,
}

impl ToolManifest {
    pub fn has_routed_tools(&self) -> bool {
        !self.provider_routes.is_empty()
            && self.provider_routes.keys().any(|provider| {
                self.provider_declarations(provider)
                    .and_then(|d| d.routed_tools.as_ref())
                    .is_some_and(|tools| !tools.is_empty())
            })
    }

    pub fn routed_catalog_params(
        &self,
        provider: &str,
    ) -> serde_json::Map<String, serde_json::Value> {
        self.routed_catalog_params
            .get(provider)
            .cloned()
            .unwrap_or_default()
    }

    /// Only a tool that admission marked can consume the plan item's routing field.
    pub fn tool_routes(&self, tool: &str) -> Option<&ToolRoutes> {
        let provider = self.get(tool)?.module.as_deref()?;
        if !self
            .provider_declarations(provider)?
            .routed_tools
            .as_ref()?
            .contains(tool)
        {
            return None;
        }
        self.provider_routes.get(provider)
    }

    /// Select from the model's original input, before any hooks or approval narrow it.
    pub fn route_call(&self, call: &ToolCall) -> Result<Option<RoutedCall>, String> {
        let Some(routes) = self.tool_routes(&call.tool_name) else {
            return Ok(None);
        };
        let arguments = call.input.parse();
        let Some(value) = arguments.get(&routes.argument) else {
            return Ok(None);
        };
        let default = self
            .get(&call.tool_name)
            .and_then(|tool| tool.module.as_deref())
            .expect("a routed tool has a catalog provider");
        routes
            .dispatch(default, &arguments)
            .map(|(target, arguments, fact)| {
                Some(RoutedCall {
                    target,
                    arguments,
                    fact,
                })
            })
            .map_err(|_| routes.unknown_value_text(value))
    }
}
