use super::*;

/// Confirm the upper epoch for an older call from the daemon's live stamp.
/// `None` rules out a later reply. An error leaves it with the provider for retry.
pub async fn confirm_late_scope(
    describer: &dyn ScopeDescriber,
    scope: &SessionScope,
    entry_owner: &str,
) -> Result<Option<u64>, String> {
    let owner = owner_principal(scope).map_err(|_| "invalid late call owner")?;
    let read = async |name: &Principal| {
        describer
            .describe(name, &scope.scope_ref)
            .await
            .map_err(|_| "scope confirmation unavailable")
    };
    let mut answer = read(&owner).await?;
    let mut current = owner.clone();
    // The two names have independent epoch counters. Unlike choosing a route,
    // settling a reply needs to know which name is authoritative, even if the
    // first name answered. A failed second lookup isn't proof of absence.
    if let Principal::Reserved { module_id } = &owner {
        if let Some(other) = broca_protocol::other_module_name(module_id) {
            let twin = Principal::Reserved {
                module_id: other.into(),
            };
            let alternate = read(&twin).await?;
            match (answer.owner_configured, alternate.owner_configured) {
                (true, true) => return Err("two configured names for the late call owner".into()),
                (false, true) => {
                    current = twin;
                    answer = alternate;
                }
                (true, false) | (false, false) => {}
            }
        }
    }
    if !answer.owner_configured {
        return Ok(None);
    }
    // An ended epoch has no stamp. Its owner can still bring the chat back.
    if !answer.owner_synced || answer.status == ScopeStatus::Ended {
        return Err("scope not yet confirmed".into());
    }
    if answer.status == ScopeStatus::NotLive {
        return Ok(None);
    }
    let stamp = answer.stamp.as_ref().ok_or("live scope has no stamp")?;
    if stamp.owner != current
        || stamp.scope_ref != scope.scope_ref
        || answer
            .scope_epoch
            .is_some_and(|epoch| epoch != stamp.scope_epoch)
    {
        return Err("inconsistent scope confirmation".into());
    }
    if let Principal::Reserved { module_id } = &current {
        if entry_owner.strip_prefix("reserved:") != Some(module_id.as_str()) {
            return Ok(None);
        }
    }
    Ok(followable_later_epoch(scope, &current, &answer).map(|live| live.scope_epoch))
}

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
