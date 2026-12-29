use crate::Error;
use crate::tests::{TestBase, at_version, change, join_as_owner};
use coral_tools::{
    AuthoredToolDescription, AuthoredToolSource, PrivateToolChangeContext, PrivateToolPath,
    PrivateToolSave,
};
use coral_workspace::{
    AuthenticatedPrincipal, AuthenticatedUser, IfMatch, OrganizationRole, WorkspaceRole,
};

enum StaleCommand {
    Remove,
    Role,
}

#[expect(
    clippy::too_many_lines,
    reason = "one public offboarding and rejoin journey proves stale commands preserve fresh work"
)]
async fn stale_command_preserves_rejoined_membership_and_work(command: StaleCommand) {
    let base = TestBase::new().await;
    let organization = base.organization();
    let administration = base.lifecycle();
    let owner = base.user("user:owner", OrganizationRole::Owner).await;
    let member = base.user("user:member", OrganizationRole::Member).await;
    let original = organization
        .provision_login(&change(&member))
        .await
        .unwrap();
    let workspace = base.create_workspace(&member, "Work").await;
    // A second designated Owner, so removal needs no transfer target.
    join_as_owner(&base.workspaces, &owner, workspace.id()).await;
    administration
        .remove_organization_member(
            &change(&owner),
            member.user_id(),
            &IfMatch::version(original.version()),
            None,
        )
        .await
        .unwrap();
    assert!(
        organization
            .resolve_user_authority(member.user_id())
            .await
            .is_err(),
        "removed Membership must have no current authority"
    );
    assert!(
        base.workspaces
            .list_memberships(&owner, workspace.id())
            .await
            .unwrap()
            .iter()
            .all(|membership| membership.user_id() != member.user_id())
    );
    assert!(matches!(
        administration
            .remove_organization_member(
                &change(&owner),
                member.user_id(),
                &IfMatch::version(original.version()),
                None
            )
            .await,
        Err(Error::Workspace(
            coral_workspace::Error::OrganizationMembershipNotFound
        ))
    ));
    let rejoined = organization
        .provision_login(&change(&member))
        .await
        .unwrap();
    let returned = organization
        .resolve_user_authority(member.user_id())
        .await
        .unwrap();
    base.workspaces
        .set_membership(
            &change(&owner),
            workspace.id(),
            &returned,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let author = AuthenticatedPrincipal::user(returned);
    let private_tools = base.private_tools();
    let path = PrivateToolPath::parse("fresh").unwrap();
    let saved = private_tools
        .save(
            &PrivateToolChangeContext::new(
                author.clone(),
                coral_db::UnixNanos::new(100),
                change(&owner).trace_id().clone(),
            ),
            workspace.id(),
            PrivateToolSave::new(
                path.clone(),
                AuthoredToolDescription::parse("Fresh work after rejoining").unwrap(),
                AuthoredToolSource::parse("export default () => 42;").unwrap(),
            ),
        )
        .await
        .unwrap();
    let events_before = organization
        .list_lifecycle_events(&owner)
        .await
        .unwrap()
        .len();
    let result = match command {
        StaleCommand::Remove => {
            administration
                .remove_organization_member(
                    &change(&owner),
                    member.user_id(),
                    &IfMatch::version(original.version()),
                    None,
                )
                .await
        }
        StaleCommand::Role => organization
            .set_role(
                &change(&owner),
                member.user_id(),
                &IfMatch::version(original.version()),
                OrganizationRole::Owner,
            )
            .await
            .map(|_| ())
            .map_err(Error::Workspace),
    };
    assert!(
        matches!(
            result,
            Err(Error::Workspace(
                coral_workspace::Error::OrganizationAuthorityConflict
            ))
        ),
        "old command must conflict after rejoin: {result:?}"
    );
    assert!(rejoined.version() > original.version());
    assert_eq!(
        organization
            .provision_login(&change(&member))
            .await
            .unwrap(),
        rejoined
    );
    assert_eq!(
        private_tools
            .get(&author, workspace.id(), &path)
            .await
            .unwrap()
            .id(),
        saved.id()
    );
    assert_eq!(
        private_tools
            .list_lifecycle_events(&author, workspace.id())
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        organization
            .list_lifecycle_events(&owner)
            .await
            .unwrap()
            .len(),
        events_before
    );
    assert_eq!(
        private_tools
            .list_lifecycle_events(&AuthenticatedPrincipal::user(owner), workspace.id())
            .await
            .unwrap(),
        [] as [coral_tools::AdministrativeLifecycleEvent; 0]
    );
}

#[tokio::test]
async fn old_removal_cannot_delete_rejoined_membership_or_fresh_private_tools() {
    stale_command_preserves_rejoined_membership_and_work(StaleCommand::Remove).await;
}

#[tokio::test]
async fn old_role_change_cannot_promote_rejoined_membership() {
    stale_command_preserves_rejoined_membership_and_work(StaleCommand::Role).await;
}

#[tokio::test]
async fn removed_owner_is_absent_and_cannot_satisfy_last_owner_protection() {
    let base = TestBase::new().await;
    let organization = base.organization();
    let owner = base.user("user:owner", OrganizationRole::Owner).await;
    let departed = base.user("user:departed", OrganizationRole::Owner).await;
    let workspace = base.create_workspace(&owner, "Work").await;
    let administration = base.lifecycle();
    administration
        .remove_organization_member(&change(&owner), departed.user_id(), &at_version(1), None)
        .await
        .unwrap();
    assert!(organization.check_owner(&departed).await.is_err());
    let owners = base
        .workspaces
        .list_owners(
            &owner,
            workspace.id(),
            &coral_test_support::page_request(None, 100),
        )
        .await
        .unwrap()
        .items;
    assert_eq!(owners.len(), 1);
    assert_eq!(&owners.first().unwrap().profile.user_id, owner.user_id());
    assert!(matches!(
        organization
            .set_role(
                &change(&owner),
                departed.user_id(),
                &at_version(1),
                OrganizationRole::Member
            )
            .await,
        Err(coral_workspace::Error::OrganizationMembershipNotFound)
    ));
    assert!(matches!(
        organization
            .set_role(
                &change(&owner),
                owner.user_id(),
                &at_version(1),
                OrganizationRole::Member
            )
            .await,
        Err(coral_workspace::Error::LastOrganizationOwner)
    ));
    assert!(matches!(
        administration
            .remove_organization_member(&change(&owner), owner.user_id(), &at_version(1), None)
            .await,
        Err(Error::Workspace(
            coral_workspace::Error::LastOrganizationOwner
        ))
    ));
    let rejoined = organization
        .provision_login(&change(&AuthenticatedUser::organization_member(
            departed.user_id().clone(),
            OrganizationRole::Member,
        )))
        .await
        .unwrap();
    assert!(rejoined.version() > coral_db::Version::FIRST);
    assert_eq!(rejoined.role(), OrganizationRole::Member);
    assert!(rejoined.enabled());
    assert!(organization.check_owner(&departed).await.is_err());
}
