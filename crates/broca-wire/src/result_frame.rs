use serde::Serialize;

/// The complete encoded subc frame limit, including its fixed header.
pub const SUBC_MAX_FRAME_BYTES: u64 = 4_194_304;

/// The fixed subc frame header length, matching `subc_protocol::HEADER_LEN`.
pub const SUBC_FRAME_HEADER_BYTES: u64 = 21;

#[derive(Serialize)]
struct ResultEnvelope<'a, T: Serialize> {
    result: &'a T,
}

/// Add the compact JSON result envelope and subc header to an already measured result body.
pub fn result_frame_bytes_from_body_bytes(body_bytes: u64) -> u64 {
    const RESULT_ENVELOPE_BYTES: u64 = (b"{\"result\":".len() + b"}".len()) as u64;
    body_bytes.saturating_add(RESULT_ENVELOPE_BYTES + SUBC_FRAME_HEADER_BYTES)
}

/// Count a unary JSON reply as the full encoded frame, including its result envelope and header.
pub fn serialized_result_frame_bytes(result: &impl Serialize) -> u64 {
    broca_protocol::serialized_json_bytes(&ResultEnvelope { result })
        .saturating_add(SUBC_FRAME_HEADER_BYTES)
}
