use super::*;

impl ScriptedProvider {
    pub(super) fn sample_shape(
        &self,
        opts: &CallOptions,
    ) -> Option<broca_core::request_shape::DraftedShape> {
        if !*self.0.record_sample_attempts.lock().unwrap() {
            return None;
        }
        let frozen = self.0.media_frozen.lock().unwrap().clone()?;
        let bytes = self.try_render_request(opts).ok()?;
        let shape =
            broca_provider::cache_evidence::request_shape::from_body(frozen.family_id, &bytes)
                .ok()?;
        Some(broca_core::request_shape::DraftedShape {
            shape: Arc::new(shape),
            routed_model: None,
        })
    }

    pub(super) fn sample_attempt(&self, bytes: &[u8]) -> Option<NormalizedEvent> {
        // The script stands in for the provider. Its attempt proves the bytes produced by
        // the real renderer, including on the preceding step before the refresh was pending.
        if !*self.0.record_sample_attempts.lock().unwrap() {
            return None;
        }
        let attempt = serde_json::from_value(serde_json::json!({
            "attempt":0, "http_status":200, "request_body_len":bytes.len(),
            "request_body_sha256":broca_core::render::request_digest_hex(bytes),
            "response_body_len":0, "response_body_sha256":broca_core::render::request_digest_hex(&[]),
            "outcome":"complete", "ts_ms":1_735_689_700_000_u64, "sent_at_ms":1_735_689_700_000_u64,
        })).unwrap();
        Some(NormalizedEvent::Control(ProviderControl::AttemptFinished {
            attempt,
        }))
    }
}
