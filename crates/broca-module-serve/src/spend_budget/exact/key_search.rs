use broca_protocol::spend_budget::Verdict;
use broca_session_loop::spend_limit::SpendCheckReply;

pub(super) fn keep_refusal(verdict: Verdict, bytes: &[u8]) -> SpendCheckReply {
    if broca_session_loop::key_search::searches_another_key_at_a_limit() {
        if let Verdict::Refuse { limit } = verdict {
            let raw = serde_json::from_slice::<serde_json::Value>(bytes)
                .ok()
                .and_then(|envelope| envelope.get("result")?.get("limit").cloned());
            if let Some(raw) = raw {
                return SpendCheckReply::RefusedLimit {
                    limit: Box::new(limit),
                    raw: raw.into(),
                };
            }
            return SpendCheckReply::Answer(Box::new(Verdict::Refuse { limit }));
        }
    }
    SpendCheckReply::Answer(Box::new(verdict))
}
