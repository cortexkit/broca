use super::*;

impl SubcToolPlane {
    /// The batch registers all keys together, but a route can reopen before its turn
    /// to send. Only an unsent call may follow a later epoch. Once sent, the route
    /// checks require even a proven-undelivered retry to keep the same stamp.
    pub(super) async fn confirm_registration(
        &self,
        ctx: &BatchCtx,
        module: &str,
        id: &ToolCallId,
        key: &str,
        stamp: Option<&ScopeStamp>,
    ) -> Result<(), String> {
        let batch = Self::batch_route_key(ctx);
        let (original, epoch) = {
            let keys = self.registered_keys.lock().unwrap();
            let registered = keys
                .get(&batch)
                .and_then(|keys| keys.get(id))
                .filter(|call| {
                    broca_protocol::same_module(&call.module, module) && call.call_key == key
                })
                .ok_or("late_results_registration_missing")?;
            match (&registered.scope, stamp) {
                (None, None) => return Ok(()),
                (Some(scope), Some(stamp)) if scope.scope_epoch == stamp.scope_epoch => {
                    return Ok(())
                }
                (Some(scope), Some(stamp)) if scope.scope_epoch < stamp.scope_epoch => {
                    (registered.clone(), stamp.scope_epoch)
                }
                _ => return Err("late-results route lost its registered scope".into()),
            }
        };
        self.provider_held
            .as_ref()
            .ok_or("late_results_registration_missing")?
            .intake
            .advance_unsent(&original, epoch)
            .await?;
        let mut keys = self.registered_keys.lock().unwrap();
        let registered = keys
            .get_mut(&batch)
            .and_then(|keys| keys.get_mut(id))
            .filter(|call| **call == original)
            .ok_or("late-results registration changed before dispatch")?;
        registered
            .scope
            .as_mut()
            .expect("scoped registration")
            .scope_epoch = epoch;
        Ok(())
    }
}
