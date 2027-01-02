use super::{InvalidRoutingAdmission, RoutingAdmission, ValidatedRoutingAdmission};

impl RoutingAdmission {
    /// Validate the exact other-key request before it is synced as a search question.
    pub fn for_key_search(value: serde_json::Value) -> Result<Self, InvalidRoutingAdmission> {
        let admission = Self(value.into());
        admission.validate_key_search()?;
        Ok(admission)
    }

    /// Read the saved request without renegotiating any member or changing its candidates.
    pub fn validated_key_search(
        &self,
    ) -> Result<ValidatedRoutingAdmission, InvalidRoutingAdmission> {
        let saved = Self::parse_saved(&self.0.parse())?;
        if saved.params.other_key.is_some() {
            Ok(saved)
        } else {
            Err(InvalidRoutingAdmission)
        }
    }
}
