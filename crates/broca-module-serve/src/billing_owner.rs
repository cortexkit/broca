//! Advertise the service stamp fields only when the runner can enforce linked payers.

use broca_module::billing_owner::bills_linked_chats;

pub(crate) fn manifest_capabilities(mut provides: Vec<String>) -> Vec<String> {
    if bills_linked_chats() {
        // Workdir is already declared independently for scoped session addressing.
        provides.extend([
            "scope-billed-to-parent/v1".into(),
            subc_protocol::scope::SCOPE_ON_BEHALF_OF_CAPABILITY.into(),
        ]);
    }
    provides
}

pub(crate) fn describe(describe: &mut broca_wire::RoleDescribeResponse) {
    if bills_linked_chats() {
        describe
            .role
            .capabilities
            .push(cortexkit_role_llm_runner::capabilities::BILLING_OWNER.into());
    }
}
