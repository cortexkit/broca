//! Send a cache refresh and account for its response separately from a model step.

use super::*;

fn warm_payment_proof(
    url: &str,
    context: AccountLimitContext,
    status: u16,
    reply: &failure::ErrorReply,
) -> Option<broca_protocol::provider::EmptyBalanceProof> {
    empty_balance::prove(
        &reqwest::Url::parse(url).ok()?,
        Some(context.family),
        status,
        reply,
        context.subscription_auth,
    )
}

struct WarmRequest {
    http: HttpRequest,
    // The local fake provider supplies these out of band, one for each physical response.
    #[cfg(test)]
    statements: std::vec::IntoIter<Option<bool>>,
}

impl From<HttpRequest> for WarmRequest {
    fn from(http: HttpRequest) -> Self {
        Self {
            http,
            #[cfg(test)]
            statements: Vec::new().into_iter(),
        }
    }
}

/// Send one prepared warm request and read its answer.
///
/// A warm to `api.anthropic.com` has the same wire shape as the step it warms: a compressed
/// body when the step's would be, and one uncompressed re-send if the compression is refused.
pub(super) async fn send_warm(
    client: &ProviderHttpClient,
    clock: &Clock,
    request: HttpRequest,
    family: impl Into<AccountLimitContext>,
    served_account_ref: Option<String>,
    hook: Option<Arc<dyn broca_core::run::AttemptHook>>,
    policy: Option<broca_core::cache_warm::WarmSendPolicy>,
) -> Result<broca_core::WarmSent, broca_core::WarmFailure> {
    let family = family.into();
    match hook {
        None => send_warm_legacy(client, clock, request, family, served_account_ref).await,
        Some(hook) => {
            send_warm_journaled(
                client,
                clock,
                request.into(),
                family,
                served_account_ref,
                Some(hook),
                policy,
            )
            .await
        }
    }
}

/// A refresh without an attempt hook doesn't need a billing record or a usage parse.
pub(super) async fn send_warm_legacy(
    client: &ProviderHttpClient,
    clock: &Clock,
    request: HttpRequest,
    family: impl Into<AccountLimitContext>,
    served_account_ref: Option<String>,
) -> Result<broca_core::WarmSent, broca_core::WarmFailure> {
    send_warm_without_journal(client, clock, request.into(), family, served_account_ref).await
}

async fn send_warm_without_journal(
    client: &ProviderHttpClient,
    clock: &Clock,
    request: WarmRequest,
    family: impl Into<AccountLimitContext>,
    served_account_ref: Option<String>,
) -> Result<broca_core::WarmSent, broca_core::WarmFailure> {
    #[cfg(test)]
    let mut statements = request.statements;
    let request = request.http;
    let classification = family.into();
    let family = classification.family;
    let warm_body_sha256 = lower_hex(&Sha256::digest(&request.body));
    let anthropic_api_host = request_gzip::is_anthropic_api_host(&request.url);
    let identity = Bytes::from(request.body);
    let failed = |message: String| {
        broca_core::WarmFailure::Provider(Box::new(ProviderError {
            provider_details: None,
            cause: None,
            provider_subcode: None,
            refusal: None,
            class: ErrorClass::Transient,
            message,
            status: None,
            retry_after_secs: None,
            provider_code: None,
            resets_at_ms: None,
            resets_at_source: None,
            limit_window: None,
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            account_continue: None,
            media_failure: None,
            pool_reset: None,
        }))
    };
    let exchange = async {
        let mut gzip = encode_request_gzip(client, anthropic_api_host, &identity).await;
        let (sent_at_ms, status, header_map, body, provider_paid_credits) = loop {
            #[cfg(feature = "test-harness")]
            if let Some(body) = &client.warm_reply {
                break (
                    now_millis(),
                    reqwest::StatusCode::OK,
                    reqwest::header::HeaderMap::new(),
                    body.to_vec(),
                    None,
                );
            }
            client.ask_warm_check().await?;
            client.claim_warm_handoff(false).await?;
            let sent_at_ms = now_millis();
            let response = attempt_request_builder(
                client,
                &request.url,
                &request.headers,
                anthropic_api_host,
                gzip.is_some(),
                false,
            )
            .body(gzip.clone().unwrap_or_else(|| identity.clone()))
            .send()
            .await
            .map_err(|error| failed(warm_body::unsent(&error)))?;
            let status = response.status();
            let header_map = response.headers().clone();
            if let Some(observer) = &client.warm_quota_observer {
                observer.headers(&header_map, now_millis());
            }
            let body =
                read_warm_body_legacy(response, &failed, client.warm_quota_observer.as_deref())
                    .await?;
            #[cfg(test)]
            let provider_paid_credits = statements.next().flatten();
            #[cfg(not(test))]
            let provider_paid_credits = None;
            if gzip.is_some() {
                if let Some(rejection) = request_gzip::classify_rejection(
                    status.as_u16(),
                    &header_map,
                    &String::from_utf8_lossy(&body),
                ) {
                    client.request_gzip.latch(status.as_u16(), rejection);
                    gzip = None;
                    continue;
                }
            }
            break (sent_at_ms, status, header_map, body, provider_paid_credits);
        };
        let retry_after_secs = parse_retry_after_header(&header_map);
        let headers = response_headers(&header_map);
        let ratelimit_headers: Vec<(String, String)> = header_map
            .iter()
            .filter(|(name, _)| {
                name.as_str()
                    .starts_with(crate::cache_warm::RATELIMIT_HEADER_PREFIX)
            })
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|value| (name.as_str().to_owned(), value.to_owned()))
            })
            .collect();
        if !status.is_success() {
            let code = status.as_u16();
            let reply = failure::ErrorReply::from_bytes(body);
            let proof = warm_payment_proof(&request.url, classification, code, &reply);
            let text = &reply.text;
            log_opencode_go_refusal(&request.headers, code, &headers, text);
            let error = classify_http_error_in_family(
                code,
                text,
                retry_after_secs,
                None,
                Some(family),
                (family == crate::spec::WireFamilyId::OpenAiResponsesChatgpt).then_some(&headers),
            );
            let error = classify_account_limit_exhausted_with_auth(
                classification,
                code,
                &headers,
                text,
                UNIX_EPOCH + Duration::from_millis(clock.now_ms()),
                error,
            );
            let error = empty_balance::classify(proof, error);
            return Err(broca_core::WarmFailure::Provider(Box::new(error)));
        }
        let usage = match family {
            crate::spec::WireFamilyId::OpenAiResponses
            | crate::spec::WireFamilyId::OpenAiResponsesChatgpt => {
                crate::cache_warm::responses_response_usage(&body)
            }
            _ => crate::cache_warm::anthropic_response_usage(&body),
        };
        if family == crate::spec::WireFamilyId::OpenAiResponsesChatgpt
            && usage.cached_input_tokens == Some(0)
        {
            tracing::info!(
                "Codex cache warm read zero cached tokens; best-effort re-prime, not retried"
            );
        }
        Ok(broca_core::WarmSent {
            request_body_bytes: Some(gzip.as_ref().unwrap_or(&identity).len() as u64),
            warm_body_sha256,
            sent_at_ms,
            usage,
            provider_paid_credits: warm_usage_statement(usage, provider_paid_credits),
            served_account_ref,
            ratelimit_headers,
            http_status: status.as_u16(),
        })
    };
    tokio::time::timeout(WARM_TIMEOUT, exchange)
        .await
        .unwrap_or_else(|_| Err(failed("warm timed out waiting for its answer".into())))
}

async fn send_warm_journaled(
    client: &ProviderHttpClient,
    clock: &Clock,
    request: WarmRequest,
    family: impl Into<AccountLimitContext>,
    served_account_ref: Option<String>,
    hook: Option<Arc<dyn broca_core::run::AttemptHook>>,
    policy: Option<broca_core::cache_warm::WarmSendPolicy>,
) -> Result<broca_core::WarmSent, broca_core::WarmFailure> {
    #[cfg(test)]
    let mut statements = request.statements;
    let request = request.http;
    let classification = family.into();
    let family = classification.family;
    use broca_records::record::{AttemptEnvelope, AttemptSent, BillingAttemptOutcome as Outcome};
    let warm_body_sha256 = lower_hex(&Sha256::digest(&request.body));
    let anthropic_api_host = request_gzip::is_anthropic_api_host(&request.url);
    let identity = Bytes::from(request.body);
    let failed = |message: String| {
        broca_core::WarmFailure::Provider(Box::new(ProviderError {
            provider_details: None,
            cause: None,
            provider_subcode: None,
            refusal: None,
            class: ErrorClass::Transient,
            message,
            status: None,
            retry_after_secs: None,
            provider_code: None,
            resets_at_ms: None,
            resets_at_source: None,
            limit_window: None,
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            account_continue: None,
            media_failure: None,
            pool_reset: None,
        }))
    };
    let mut id = None;
    let mut envelope = AttemptEnvelope::default();
    let mut send_index = 0;
    let model_sent = serde_json::from_slice::<Value>(&identity)
        .ok()
        .and_then(|body| body.get("model").and_then(Value::as_str).map(str::to_owned))
        .unwrap_or_default();
    let exchange = async {
        let mut gzip = encode_request_gzip(client, anthropic_api_host, &identity).await;
        let (sent_at_ms, status, header_map, body, provider_paid_credits) = loop {
            send_index += 1;
            envelope = AttemptEnvelope::default();
            client.ask_warm_check().await?;
            if let Some(hook) = &hook {
                id = Some(
                    tokio::time::timeout(
                        Duration::from_secs(30),
                        hook.before_send(
                            broca_core::run::PhysicalSend {
                                attempt: send_index - 1,
                                send_index,
                                endpoint_host: reqwest::Url::parse(&request.url)
                                    .ok()
                                    .and_then(|url| url.host_str().map(str::to_owned))
                                    .unwrap_or_default(),
                                model_sent: model_sent.clone(),
                                request_body_bytes: gzip.as_ref().unwrap_or(&identity).len() as u64,
                                compressed: gzip.is_some(),
                                account_ref: served_account_ref.clone(),
                                auth_refreshed: policy
                                    .as_ref()
                                    .is_some_and(|policy| policy.auth_refreshed),
                                speed_requested: serde_json::from_slice::<Value>(&identity)
                                    .ok()
                                    .and_then(|body| {
                                        body.get("speed").and_then(Value::as_str).map(str::to_owned)
                                    }),
                                warm: policy.clone(),
                            },
                            tokio_util::sync::CancellationToken::new(),
                        ),
                    )
                    .await
                    .map_err(|_| failed("warm reservation permission deadline expired".into()))?
                    .map_err(|error| broca_core::WarmFailure::Provider(Box::new(error)))?,
                );
            }
            // Until the send is handed off, a refusal or timeout closes the reservation as
            // never sent.
            envelope.sent = AttemptSent::No;
            envelope.outcome = Outcome::Cancelled;
            client.claim_warm_handoff(true).await?;
            envelope.outcome = Outcome::default();
            let sent_at_ms = now_millis();
            envelope.sent_at_ms = Some(sent_at_ms);
            envelope.sent = AttemptSent::Yes;
            let response = attempt_request_builder(
                client,
                &request.url,
                &request.headers,
                anthropic_api_host,
                gzip.is_some(),
                hook.is_some(),
            )
            .body(gzip.clone().unwrap_or_else(|| identity.clone()))
            .send()
            .await
            .map_err(|error| {
                envelope.outcome = if error.is_connect() {
                    envelope.sent = AttemptSent::No;
                    envelope.sent_at_ms = None;
                    Outcome::ConnectFailed
                } else {
                    Outcome::NoStatus
                };
                failed(warm_body::unsent(&error))
            })?;
            let status = response.status();
            envelope.http_status = Some(status.as_u16());
            envelope.vendor_request_id = vendor_request_id(response.headers());
            let header_map = response.headers().clone();
            if let Some(observer) = &client.warm_quota_observer {
                observer.headers(&header_map, now_millis());
            }
            let body = read_warm_body(
                response,
                &failed,
                &mut envelope,
                client.warm_quota_observer.as_deref(),
            )
            .await?;
            warm_billing_usage(&body, family, &mut envelope);
            #[cfg(test)]
            let provider_paid_credits = statements.next().flatten();
            #[cfg(not(test))]
            let provider_paid_credits = None;
            if gzip.is_some() {
                if let Some(rejection) = request_gzip::classify_rejection(
                    status.as_u16(),
                    &header_map,
                    &String::from_utf8_lossy(&body),
                ) {
                    client.request_gzip.latch(status.as_u16(), rejection);
                    envelope.outcome = Outcome::CompressionRefused;
                    envelope.finished_at_ms = Some(now_millis());
                    if let (Some(hook), Some(id)) = (&hook, id.take()) {
                        hook.warm_finished(id, envelope.clone(), None, warm_body_sha256.clone())
                            .await
                            .map_err(|error| broca_core::WarmFailure::Provider(Box::new(error)))?;
                    }
                    gzip = None;
                    continue;
                }
            }
            break (sent_at_ms, status, header_map, body, provider_paid_credits);
        };
        let retry_after_secs = parse_retry_after_header(&header_map);
        let headers = response_headers(&header_map);
        let ratelimit_headers: Vec<(String, String)> = header_map
            .iter()
            .filter(|(name, _)| {
                name.as_str()
                    .starts_with(crate::cache_warm::RATELIMIT_HEADER_PREFIX)
            })
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|value| (name.as_str().to_owned(), value.to_owned()))
            })
            .collect();
        if !status.is_success() {
            envelope.outcome = Outcome::HttpError;
            let code = status.as_u16();
            let reply = failure::ErrorReply::from_bytes(body);
            let proof = warm_payment_proof(&request.url, classification, code, &reply);
            let text = &reply.text;
            log_opencode_go_refusal(&request.headers, code, &headers, text);
            let error = classify_http_error_in_family(
                code,
                text,
                retry_after_secs,
                None,
                Some(family),
                (family == crate::spec::WireFamilyId::OpenAiResponsesChatgpt).then_some(&headers),
            );
            let error = classify_account_limit_exhausted_with_auth(
                classification,
                code,
                &headers,
                text,
                UNIX_EPOCH + Duration::from_millis(clock.now_ms()),
                error,
            );
            let error = empty_balance::classify(proof, error);
            return Err(broca_core::WarmFailure::Provider(Box::new(error)));
        }
        let usage = match family {
            crate::spec::WireFamilyId::OpenAiResponses
            | crate::spec::WireFamilyId::OpenAiResponsesChatgpt => {
                crate::cache_warm::responses_response_usage(&body)
            }
            _ => crate::cache_warm::anthropic_response_usage(&body),
        };
        if family == crate::spec::WireFamilyId::OpenAiResponsesChatgpt
            && usage.cached_input_tokens == Some(0)
        {
            tracing::info!(
                "Codex cache warm read zero cached tokens; best-effort re-prime, not retried"
            );
        }
        envelope.outcome = Outcome::Complete;
        Ok(broca_core::WarmSent {
            request_body_bytes: Some(gzip.as_ref().unwrap_or(&identity).len() as u64),
            warm_body_sha256: warm_body_sha256.clone(),
            sent_at_ms,
            usage,
            provider_paid_credits: warm_usage_statement(usage, provider_paid_credits),
            served_account_ref: served_account_ref.clone(),
            ratelimit_headers,
            http_status: status.as_u16(),
        })
    };
    let result = match tokio::time::timeout(WARM_TIMEOUT, exchange).await {
        Ok(result) => result,
        Err(_) => {
            envelope.outcome = match (envelope.sent, envelope.http_status) {
                (AttemptSent::No, _) => Outcome::Cancelled,
                (_, Some(_)) => Outcome::IdleTimeout,
                (_, None) => Outcome::HeaderTimeout,
            };
            Err(failed("warm timed out waiting for its answer".into()))
        }
    };
    envelope.finished_at_ms = Some(now_millis());
    if let (Some(hook), Some(id)) = (&hook, id.take()) {
        hook.warm_finished(
            id,
            envelope,
            result.as_ref().ok().cloned(),
            warm_body_sha256,
        )
        .await
        .map_err(|error| broca_core::WarmFailure::Provider(Box::new(error)))?;
    }
    result
}

// WarmSent reports only the final response's usage. Any measured refusal in the journal
// is accounted for separately, so its statement must not qualify the retry's usage.
fn warm_usage_statement(usage: broca_protocol::Usage, statement: Option<bool>) -> Option<bool> {
    if usage == broca_protocol::Usage::default() {
        None
    } else {
        statement
    }
}

/// Retain reported usage even on an HTTP refusal. An absent usage object remains unknown,
/// rather than turning a failed warm into a measured zero-token call.
fn warm_billing_usage(
    body: &[u8],
    family: crate::spec::WireFamilyId,
    envelope: &mut AttemptEnvelope,
) {
    let value = serde_json::from_slice::<Value>(body).ok().or_else(|| {
        std::str::from_utf8(body)
            .ok()?
            .lines()
            .filter_map(|line| {
                let value =
                    serde_json::from_str::<Value>(line.strip_prefix("data:")?.trim()).ok()?;
                value
                    .get("response")
                    .cloned()
                    .filter(|response| response.get("usage").is_some())
            })
            .next_back()
    });
    let Some(value) = value else {
        return;
    };
    let mut evidence = crate::normalize::ResponseEvidence::default();
    evidence.observe_response(&value);
    if let Some(raw) = value.get("usage").filter(|usage| usage.is_object()) {
        let usage = match family {
            crate::spec::WireFamilyId::OpenAiResponses
            | crate::spec::WireFamilyId::OpenAiResponsesChatgpt => {
                crate::cache_warm::responses_response_usage(body)
            }
            _ => crate::cache_warm::anthropic_response_usage(body),
        };
        evidence.observe_usage(raw, usage);
    }
    evidence.finish_reason = value
        .get("stop_reason")
        .and_then(Value::as_str)
        .map(crate::normalize::map_stop_reason)
        .or_else(|| {
            value
                .pointer("/incomplete_details/reason")
                .and_then(Value::as_str)
                .map(crate::families::openai_responses::map_incomplete_reason)
        })
        .or_else(|| {
            value
                .get("status")
                .and_then(Value::as_str)
                .map(crate::families::openai_responses::map_response_status)
        });
    *envelope = AttemptEnvelope {
        sent: envelope.sent,
        sent_at_ms: envelope.sent_at_ms,
        finished_at_ms: envelope.finished_at_ms,
        response_bytes: envelope.response_bytes,
        http_status: envelope.http_status,
        outcome: envelope.outcome,
        ..response_envelope(evidence, envelope.vendor_request_id.take())
    };
}

/// Read a whole warm answer, up to its size limit.
async fn read_warm_body(
    response: reqwest::Response,
    failed: &impl Fn(String) -> broca_core::WarmFailure,
    envelope: &mut AttemptEnvelope,
    observer: Option<&dyn crate::quota::QuotaObserver>,
) -> Result<Vec<u8>, broca_core::WarmFailure> {
    let mut quota_sse = crate::quota::SseTap::new(observer);
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| {
            envelope.outcome = BillingAttemptOutcome::ChunkError;
            failed(format!("warm answer unreadable: {error}"))
        })?;
        envelope.response_bytes += chunk.len() as u64;
        let received_at = quota_sse.as_ref().map(|_| now_millis());
        if body.len() + chunk.len() > MAX_WARM_RESPONSE_BYTES {
            envelope.outcome = BillingAttemptOutcome::ByteLimit;
            return Err(failed("warm answer exceeded its size limit".into()));
        }
        body.extend_from_slice(&chunk);
        if let Some(tap) = &mut quota_sse {
            tap.push(&body, received_at.expect("quota tap timestamp"));
        }
    }
    if let Some(tap) = &mut quota_sse {
        tap.finish(&body);
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::super::tests::{send_check::Journal, ScriptResponse, ScriptedServer};
    use super::*;

    async fn assert_retry_statement(journaled: bool) {
        const REFUSED_WITH_USAGE: &[u8] = br#"{"usage":{"input_tokens":7}}"#;
        const RETRY_WITH_USAGE: &[u8] = br#"{"usage":{"input_tokens":1}}"#;
        let body = format!(
            r#"{{"model":"claude-test","prompt":"{}"}}"#,
            "n".repeat(20_000)
        );
        for (refusal, reply, retry_statement, final_tokens, expected_statement) in [
            (b"{}".as_slice(), RETRY_WITH_USAGE, None, Some(1), None),
            (REFUSED_WITH_USAGE, RETRY_WITH_USAGE, None, Some(1), None),
            (
                REFUSED_WITH_USAGE,
                RETRY_WITH_USAGE,
                Some(false),
                Some(1),
                Some(false),
            ),
            (REFUSED_WITH_USAGE, b"{}".as_slice(), Some(true), None, None),
        ] {
            let server = ScriptedServer::start(vec![
                ScriptResponse::Http {
                    status: 415,
                    headers: vec![],
                    body: refusal,
                },
                ScriptResponse::Http {
                    status: 200,
                    headers: vec![],
                    body: reply,
                },
            ])
            .await;
            let address: std::net::SocketAddr =
                server.url.strip_prefix("http://").unwrap().parse().unwrap();
            let client = ProviderHttpClient::resolving_anthropic_api_to(address, true);
            let request = WarmRequest {
                http: HttpRequest {
                    method: crate::wire::HttpMethod::Post,
                    url: format!("http://api.anthropic.com:{}/v1/messages", address.port()),
                    headers: vec![],
                    body: body.as_bytes().to_vec(),
                },
                statements: vec![Some(true), retry_statement].into_iter(),
            };
            let clock = Clock::default();
            let family = crate::spec::WireFamilyId::AnthropicMessages;
            let sent = if journaled {
                let journal = Journal::new(&Default::default());
                let sent = send_warm_journaled(
                    &client,
                    &clock,
                    request,
                    family,
                    None,
                    Some(journal.clone()),
                    None,
                )
                .await
                .unwrap();
                let closes = journal.closes();
                assert_eq!(closes.len(), 2);
                assert_eq!(closes[0].outcome, BillingAttemptOutcome::CompressionRefused);
                assert_eq!(closes[1].outcome, BillingAttemptOutcome::Complete);
                if refusal == REFUSED_WITH_USAGE {
                    assert_eq!(closes[0].usage.unwrap().input_tokens, Some(7));
                }
                sent
            } else {
                send_warm_without_journal(&client, &clock, request, family, None)
                    .await
                    .unwrap()
            };
            let writes = server.request_bodies();
            assert_eq!(writes.len(), 2);
            assert!(
                writes[0].starts_with(&[0x1f, 0x8b]),
                "compressed first send"
            );
            assert_eq!(writes[1], body.as_bytes(), "uncompressed retry");
            assert_eq!(sent.usage.input_tokens, final_tokens);
            assert_eq!(sent.provider_paid_credits, expected_statement);
        }
    }

    #[tokio::test]
    async fn legacy_warm_retry_does_not_inherit_the_refused_statement() {
        assert_retry_statement(false).await;
    }

    #[tokio::test]
    async fn journaled_warm_retry_does_not_inherit_the_refused_statement() {
        assert_retry_statement(true).await;
    }
}
