//! Explicit User fixtures through the same Organization provisioning seam as login.
use coral_db::Database;
use coral_workspace::{
    AuthenticatedUser, ChangeContext, OrganizationModule, OrganizationRole, TraceId, UserId,
};
use std::sync::Arc;

/// Provisions initial test Membership and returns its current authority snapshot.
/// Existing roles and disablement are never overwritten by repeated fixture setup.
///
/// # Panics
/// Panics when the fixture identity is invalid or provisioning fails.
pub async fn provision_user(
    database: Arc<Database>,
    id: &str,
    initial_role: OrganizationRole,
) -> AuthenticatedUser {
    let user_id = UserId::parse(id).expect("valid fixture User id");
    let initial = AuthenticatedUser::organization_member(user_id.clone(), initial_role);
    let membership = OrganizationModule::new(database)
        .provision_login(&ChangeContext::new(
            initial,
            coral_db::UnixNanos::new(1),
            TraceId::current_or_new(),
        ))
        .await
        .expect("provision test Organization Membership");
    if membership.enabled() {
        AuthenticatedUser::organization_member(user_id, membership.role())
    } else {
        AuthenticatedUser::without_organization_membership(user_id)
    }
}

/// Sets `user_id`'s upstream directory suspension through the same Organization
/// authority seam as inbound directory sync.
///
/// # Panics
/// Panics when `user_id` has no Organization Membership row or persistence fails.
pub async fn set_upstream_disabled(
    database: &Database,
    user_id: &UserId,
    upstream_disabled: bool,
) -> coral_workspace::UpstreamSyncState {
    let mut tx = database
        .begin()
        .await
        .expect("begin upstream suspension tx");
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .expect("hold Organization administration guard");
    let state = OrganizationModule::set_upstream_disabled_in_transaction(
        &mut tx,
        user_id,
        upstream_disabled,
        coral_db::UnixNanos::new(1),
        &TraceId::current_or_new(),
    )
    .await
    .expect("set upstream Organization suspension");
    tx.commit().await.expect("commit upstream suspension tx");
    state
}
