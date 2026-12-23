use super::*;

/// The JSON of a tool call's reply. A reply that isn't JSON breaks the route's protocol.
pub(super) fn decode_tool_result(body: &[u8]) -> ConnResult<serde_json::Value> {
    serde_json::from_slice(body)
        .map_err(|error| ConnError::Protocol(format!("decode tool result: {error}")))
}

impl SubcConnection {
    /// [`Self::tool_call`], returning the reply's bytes for the caller to decode. A reply of
    /// several megabytes takes tens of milliseconds to decode and becomes a tree many times its
    /// size, so its caller chooses the thread and the form.
    pub async fn tool_call_body(
        &self,
        route: &RouteHandle,
        name: &str,
        arguments: &serde_json::Value,
    ) -> ConnResult<Vec<u8>> {
        let arguments = arguments.to_string();
        let body = Self::raw_tool_call_body(name, &arguments, None, None, None, None, None)?;
        self.send_tool_call_body(route, TOOL_CALL_TIMEOUT, name, body)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Both forms send the same request; one hands over the reply as it came, the other decoded.
    #[tokio::test]
    async fn a_reply_body_is_returned_unchanged_for_the_same_request() {
        let arguments = serde_json::json!({"paged": true, "fact_prefixes": ["existence"]});
        let reply = br#"{ "z": 1, "a": [2] }"#;
        let (conn, route, mut module) = SubcConnection::in_process_for_test(9, 1);
        let mut requests = Vec::new();
        let mut answer = async || {
            let request = module.next_request().await;
            assert!(module.reply(&request, reply.to_vec()));
            requests.push(decode_tool_result(&request.body).unwrap());
        };
        let (body, ()) = tokio::join!(
            conn.tool_call_body(&route, "catalog.get", &arguments),
            answer()
        );
        assert_eq!(body.unwrap(), reply);
        let (value, ()) = tokio::join!(
            conn.tool_call(&route, "catalog.get", &arguments, None),
            answer()
        );
        assert_eq!(value.unwrap(), serde_json::json!({"z": 1, "a": [2]}));
        assert_eq!(requests[0], requests[1]);
        assert_eq!(requests[0]["arguments"], arguments);
    }

    #[test]
    fn a_reply_that_is_not_json_is_a_protocol_error() {
        assert!(matches!(
            decode_tool_result(b"{"),
            Err(ConnError::Protocol(message)) if message.starts_with("decode tool result: ")
        ));
    }
}
